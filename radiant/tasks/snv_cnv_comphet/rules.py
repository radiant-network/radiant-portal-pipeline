"""The rules of the SNV x CNV compound hets (RAD-605): which SNV and CNV of a proband pair in a gene, and the status of
the pair.

P1 to Q1 are the eligibility, T0 to T6 the status (first match). Pure functions over the facts of
`sql/radiant/snv_cnv_comphet_*_select.sql`, a dict per row: nothing here reads or writes StarRocks. A NULL frequency
(absent from gnomAD, no non-affected patient for the strategy) passes its rule, like 0.
"""

from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass, field
from typing import NamedTuple

SLIVAR_TASK = "radiant_germline_cnv_annotation"

MAX_FREQUENCY = 0.05
MIN_SPLICEAI_DS = 0.2
# VEP's default distance of `upstream_gene_variant`.
UPSTREAM = 5_000
IMPACTS = {"HIGH", "MODERATE"}
# LOW in VEP.
SPLICE_TERMS = {
    "splice_region_variant",
    "splice_donor_5th_base_variant",
    "splice_donor_region_variant",
    "splice_polypyrimidine_tract_variant",
}

# GRCh38.
CHR_X_LENGTH = 156_040_895
PARS = ((10_001, 2_781_479), (155_701_383, 156_030_895))
X_LOSS_FRACTION = 0.9

PARENTS = {"MOTHER", "FATHER"}
CONFIRMED_RULES = {"T1", "T5"}


@dataclass
class Gene:
    """The region G of a gene: its MANE transcripts and the 5 kb upstream of each, merged."""

    gene_id: str
    chromosome: str
    start: int
    end: int
    transcript_ids: set[str] = field(default_factory=set)
    cds: list[tuple[int, int]] = field(default_factory=list)


class Chromosome(NamedTuple):
    """The genes of a chromosome by start, to find those of a CNV by bisection: a scan of all of them takes 40 ms per
    proband, 40 s per 1 000."""

    genes: list[Gene]
    starts: list[int]
    longest: int

    def overlapping(self, start: int, end: int) -> list[Gene]:
        """The genes that may overlap [start, end]: those that start at most `longest` bases before it."""
        return self.genes[bisect_left(self.starts, start - self.longest) : bisect_right(self.starts, end)]


@dataclass
class Proband:
    """A proband in one case. A sequencing can be in several cases, with other parents in each: a pair never mixes
    the tasks of two cases."""

    case_id: int
    seq_id: int
    part: int
    sex: str | None
    strategy: str
    task_types: dict[int, str] = field(default_factory=dict)


def build_genes(transcripts: list[dict], cds: list[dict]) -> dict[str, Chromosome]:
    """P1, P2: the region of each gene, by chromosome."""
    genes: dict[tuple[str, str], Gene] = {}
    for t in transcripts:
        start = t["start"] - UPSTREAM if t["strand"] == "+" else t["start"]
        end = t["end"] + UPSTREAM if t["strand"] == "-" else t["end"]
        gene = genes.setdefault((t["gene_id"], t["chromosome"]), Gene(t["gene_id"], t["chromosome"], start, end))
        gene.start, gene.end = min(gene.start, start), max(gene.end, end)
        gene.transcript_ids.add(t["transcript_id"])
    for segment in cds:
        if gene := genes.get((segment["gene_id"], segment["chromosome"])):
            gene.cds.append((segment["start"], segment["end"]))

    by_chromosome = defaultdict(list)
    for gene in genes.values():
        by_chromosome[gene.chromosome].append(gene)
    return {
        chromosome: Chromosome(
            sorted(genes, key=lambda g: g.start), sorted(g.start for g in genes), max(g.end - g.start for g in genes)
        )
        for chromosome, genes in by_chromosome.items()
    }


def build_probands(rows: list[dict]) -> list[Proband]:
    """The probands, ordered by part."""
    probands: dict[tuple[int, int], Proband] = {}
    for r in rows:
        proband = probands.setdefault(
            (r["case_id"], r["seq_id"]),
            Proband(r["case_id"], r["seq_id"], r["part"], r["sex"], r["experimental_strategy"]),
        )
        proband.task_types[r["task_id"]] = r["task_type"]
    return sorted(probands.values(), key=lambda p: (p.part, p.seq_id, p.case_id))


def affected_genes(proband: Proband, cnvs: list[dict], genes: dict[str, Chromosome]) -> list[tuple[dict, Gene]]:
    """Each CNV that can be one side of a pair, with each gene it affects. `cnvs` are the calls of all the tasks of
    the proband."""
    cnvs = select_cnv_set(proband, cnvs)
    lost_x = has_one_x(cnvs)
    return [
        (cnv, gene)
        for cnv in cnvs
        if is_eligible_cnv(proband, cnv) and not (lost_x and cnv["chromosome"] == "X")
        if cnv["chromosome"] in genes
        for gene in genes[cnv["chromosome"]].overlapping(cnv["start"], cnv["end"])
        if affects_gene(proband, cnv, gene)
    ]


def find_pairs(proband: Proband, snvs: list[dict], affected: list[tuple[dict, Gene]]) -> set[tuple]:
    """The pairs of a proband: (part, seq_id, snv_task_id, locus_id, cnv_task_id, cnv_id, symbol, status, status_rule),
    the columns of the table. `snvs` has one row per call and MANE transcript, `affected` is from `affected_genes`."""
    by_transcript = defaultdict(list)
    for snv in snvs:
        if is_eligible_snv(proband, snv):
            by_transcript[snv["transcript_id"]].append(snv)

    pairs = set()
    for cnv, gene in affected:
        # One pair per gene, even when the SNV is on both of its MANE transcripts.
        on_gene = {(s["task_id"], s["locus_id"]): s for t in sorted(gene.transcript_ids) for s in by_transcript[t]}
        for snv in on_gene.values():
            rule = status_rule(snv, cnv, gene)
            if rule == "T6":  # cis: not reported
                continue
            status = "HC" if rule in CONFIRMED_RULES else "HC_CANDIDATE"
            snv_side = (snv["part"], snv["seq_id"], snv["task_id"], snv["locus_id"])
            pairs.add((*snv_side, cnv["task_id"], cnv["cnv_id"], snv["symbol"], status, rule))
    return pairs


def select_cnv_set(proband: Proband, cnvs: list[dict]) -> list[dict]:
    """The slivar set (the one with a parental origin) when the case has one, else the DRAGEN set. The latest task when
    there are several."""
    if not cnvs:
        return []
    task_id = max({c["task_id"] for c in cnvs}, key=lambda t: (proband.task_types[t] == SLIVAR_TASK, t))
    return [c for c in cnvs if c["task_id"] == task_id]


def has_one_x(cnvs: list[dict]) -> bool:
    """X1: a 45,X proband has one allele of each chrX gene, PARs included, so no compound het there. Its PASS CN = 1
    calls cover at least 0.9 of chrX; a base under two calls counts once."""
    covered = covered_to = 0
    calls = [c for c in cnvs if c["chromosome"] == "X" and c["filter"] == "PASS" and c["cn"] == 1]
    for call in sorted(calls, key=lambda c: c["start"]):
        covered += max(call["end"] - max(call["start"], covered_to), 0)
        covered_to = max(covered_to, call["end"])
    return covered >= X_LOSS_FRACTION * CHR_X_LENGTH


def is_eligible_cnv(proband: Proband, cnv: dict) -> bool:
    """Q1, C1 and C2 (a loss of one copy, or a gain), C3, C4, and no pair on chrY (X1)."""
    return (
        cnv["filter"] == "PASS"
        and (cnv["cn"] == 1 or _is_gain(cnv))
        and cnv["chromosome"] != "Y"
        and _is_rare(proband, cnv)
    )


def affects_gene(proband: Proband, cnv: dict, gene: Gene) -> bool:
    """P2, X1, and C1 and C2 for a gain: one breakpoint at least inside G. A gain that contains all of G has none."""
    start, end = max(cnv["start"], gene.start), min(cnv["end"], gene.end)
    if start > end:
        return False
    if _needs_par(proband, cnv) and not any(start <= par_end and end >= par_start for par_start, par_end in PARS):
        return False
    return cnv["cn"] == 1 or cnv["start"] > gene.start or cnv["end"] < gene.end


def is_eligible_snv(proband: Proband, snv: dict) -> bool:
    """Q1 (the quality gate of the frequencies), S1, S2, X1."""
    return (
        snv["filter"] == "PASS"
        and (snv["gq"] or 0) >= 20
        and (snv["ad_alt"] or 0) >= 3
        and snv["chromosome"] != "Y"
        and (not _needs_par(proband, snv) or any(start <= snv["start"] <= end for start, end in PARS))
        and _is_rare(proband, snv)
        and _is_damaging(snv)
    )


def status_rule(snv: dict, cnv: dict, gene: Gene) -> str:
    """The first status row that matches an eligible pair."""
    # T0: a CNV off the MANE CDS (promoter, UTR or intron only). Before every other row, cis included.
    if not any(start <= cnv["end"] and end >= cnv["start"] for start, end in gene.cds):
        return "T0"
    # T1, T2: a SNV inside a heterozygous deletion. HC only when the reads prove it alone.
    if cnv["cn"] == 1 and cnv["start"] <= snv["start"] <= cnv["end"]:
        return "T1" if _is_proven_hemizygous(snv, cnv) else "T2"
    # T3: no trio. Only the slivar set has a CNV parental origin, so a DRAGEN set lands here.
    origins = {snv["parental_origin"], cnv["parental_origin"]}
    if None in origins:
        return "T3"
    # T4: one side de novo, or an uncertain origin (AMBIGUOUS, POSSIBLE_*, UNKNOWN, BOTH).
    if not origins <= PARENTS:
        return "T4"
    # T6: both from the same parent (cis).
    if len(origins) == 1:
        return "T6"
    # T5a, T5: from different parents (trans). A gain with one breakpoint only inside G may leave G whole.
    both_breakpoints_in_gene = cnv["start"] > gene.start and cnv["end"] < gene.end
    return "T5a" if _is_gain(cnv) and not both_breakpoints_in_gene else "T5"


def _is_gain(cnv: dict) -> bool:
    return cnv["cn"] is not None and cnv["cn"] >= 3


def _is_rare(proband: Proband, variant: dict) -> bool:
    """C3, C4, S2: in gnomAD, and in the non-affected patients of the proband's strategy."""
    cohort = {"wgs": variant["pf_wgs_not_affected"], "wxs": variant["pf_wxs_not_affected"]}.get(proband.strategy)
    return (variant["gnomad_af"] or 0) < MAX_FREQUENCY and (cohort or 0) < MAX_FREQUENCY


def _needs_par(proband: Proband, variant: dict) -> bool:
    """X1: on chrX, a male or `unknown` sex proband has two alleles in PAR1 and PAR2 only."""
    return variant["chromosome"] == "X" and proband.sex != "female"


def _is_damaging(snv: dict) -> bool:
    """S1. `vep_impact` is the impact of the most severe term. A synonymous variant needs SpliceAI."""
    return (
        snv["vep_impact"] in IMPACTS
        or not SPLICE_TERMS.isdisjoint(snv["consequences"] or ())
        or (snv["spliceai_ds"] or 0) > MIN_SPLICEAI_DS
    )


def _is_proven_hemizygous(snv: dict, cnv: dict) -> bool:
    """Called HOM, VAF and depth high enough, and outside the confidence interval of both breakpoints."""
    return (
        snv["zygosity"] == "HOM"
        and (snv["ad_ratio"] or 0) >= 0.9
        and (snv["ad_total"] or 0) >= 15
        and not _near_breakpoint(snv["start"], cnv["start"], cnv["cipos"])
        and not _near_breakpoint(snv["start"], cnv["end"], cnv["ciend"])
    )


def _near_breakpoint(position: int, breakpoint_: int, interval: list[int] | None) -> bool:
    low, high = interval or (0, 0)
    return breakpoint_ + low <= position <= breakpoint_ + high
