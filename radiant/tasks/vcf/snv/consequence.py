"""
Module for processing variant consequence annotations (VEP CSQ) from VCF records
and transforming them into a structured format compatible with Iceberg tables.

This module defines:
- A schema for consequence data.
- A helper dataclass for exon rank/total.
- Functions to parse CSQ headers, extract CSQ field values, and process consequences.
- Resolution of the transcript catalogue (Ensembl or RefSeq) each annotation came from,
  which is what lets a VEP `--merged` file be told apart from a single-catalogue one.
- The MANE flags and a version-free copy of the MANE cross-reference, which bridges a RefSeq
  annotation to its Ensembl twin.
- The CDS position of each annotation, split out of VEP's `CDS_position` into a start and an end.

Dependencies:
- cyvcf2: for reading VCF records.
- pyiceberg: for defining the Iceberg schema.
- Common metadata and schema merging from internal modules.
"""

import logging
import re
from collections import Counter
from typing import NamedTuple
from urllib.parse import unquote

from cyvcf2 import Variant
from pyiceberg.schema import NestedField, Schema
from pyiceberg.types import BooleanType, IntegerType, ListType, StringType, StructType

from radiant.tasks.iceberg.utils import merge_schemas
from radiant.tasks.vcf.snv.common import SCHEMA as COMMON_SCHEMA
from radiant.tasks.vcf.snv.common import Common

logger = logging.getLogger("airflow.task")

CSQ_FORMAT_FIELD = "CSQ"

# The two transcript catalogues a VEP `--merged` file annotates against. Spelled as VEP
# spells them in its `SOURCE` column, since that value is stored as is.
SOURCE_ENSEMBL = "Ensembl"
SOURCE_REFSEQ = "RefSeq"

# The two values VEP's `MANE` column takes, spelled as VEP spells them. Note that `MANE` and
# `MANE_SELECT` are unrelated columns despite the near-identical names: `MANE` is the flag
# resolved here, while `MANE_SELECT` holds an accession (see `strip_transcript_version`).
# The two labels are mutually exclusive on a given transcript -- MANE Plus Clinical is an
# *additional* transcript for genes the Select one does not cover well enough for clinical
# reporting, so a gene can carry both, on two different transcripts.
MANE_SELECT_FLAG = "MANE_Select"
MANE_PLUS_CLINICAL_FLAG = "MANE_Plus_Clinical"

# Iceberg schema definition for the consequence annotations,
# merged with a common schema shared across VCF processors.
SCHEMA = merge_schemas(
    COMMON_SCHEMA,
    Schema(
        NestedField(201, "variant_class", StringType(), required=False),
        NestedField(202, "hgvsg", StringType(), required=False),
        NestedField(203, "hgvsp", StringType(), required=False),
        NestedField(204, "hgvsc", StringType(), required=False),
        NestedField(205, "symbol", StringType(), required=False),
        NestedField(206, "transcript_id", StringType(), required=False),
        NestedField(207, "source", StringType(), required=False),
        NestedField(208, "biotype", StringType(), required=False),
        NestedField(209, "strand", StringType(), required=False),
        NestedField(
            210,
            "exon",
            StructType(
                NestedField(211, "rank", StringType(), required=False),
                NestedField(212, "total", StringType(), required=False),
            ),
            required=False,
        ),
        NestedField(213, "vep_impact", StringType(), required=False),
        NestedField(
            214,
            "consequences",
            ListType(215, element_type=StringType()),
            required=False,
        ),
        NestedField(216, "mane_select", StringType(), required=False),
        NestedField(217, "is_mane_select", BooleanType(), required=True),
        NestedField(218, "is_mane_plus", BooleanType(), required=True),
        NestedField(219, "is_picked", BooleanType(), required=True),
        NestedField(220, "is_canonical", BooleanType(), required=True),
        NestedField(221, "aa_change", StringType(), required=False),
        NestedField(222, "dna_change", StringType(), required=False),
        NestedField(223, "impact_score", IntegerType(), required=True),
        NestedField(224, "mane_pair_transcript_id", StringType(), required=False),
        NestedField(225, "transcript_version", StringType(), required=False),
        NestedField(226, "cds_start", IntegerType(), required=False),
        NestedField(227, "cds_end", IntegerType(), required=False),
        NestedField(228, "gene_id", StringType(), required=False),
    ),
)


class CsqIndexes(NamedTuple):
    """Column indexes of the CSQ fields `process_consequence` reads, None when absent.

    Names are lowercased, which is what makes the lookup case-insensitive: VEP does not
    spell its CSQ column names consistently across versions and plugins (`SOURCE` vs
    `Source`), and a lookup under the wrong spelling would silently yield None.
    """

    exon: int | None
    impact: int | None
    hgvsg: int | None
    hgvsp: int | None
    hgvsc: int | None
    pick: int | None
    feature: int | None
    gene: int | None
    mane: int | None
    mane_select: int | None
    variant_class: int | None
    symbol: int | None
    source: int | None
    biotype: int | None
    strand: int | None
    consequence: int | None
    canonical: int | None
    cds_position: int | None


def resolve_csq_indexes(csq_fields: dict[str, int]) -> CsqIndexes:
    """Resolve the CSQ column indexes once, from a lowercased name → index mapping."""
    return CsqIndexes(**{name: csq_fields.get(name) for name in CsqIndexes._fields})


class CsqHeader(dict):
    """Mapping of lowercased CSQ column names to indexes, with the columns
    `process_consequence` reads pre-resolved into ``indexes``.

    Resolving once per file is deliberate: the per-annotation-block loop used to repeat a
    case-insensitive name lookup for each of ~20 columns, per block, per record — hundreds
    of millions of redundant lookups over one WGS trio.
    """

    def __init__(self, mapping: dict[str, int]):
        super().__init__(mapping)
        self.indexes = resolve_csq_indexes(self)


def strip_transcript_version(value: str | None) -> str | None:
    """
    Drops the version suffix from a transcript accession, so it can be used as a stable key.

    Two columns need it. `Feature` is versioned on RefSeq rows and not on Ensembl ones, and it
    is part of `snv__consequence`'s primary key -- left raw, a newer RefSeq release would land
    `NM_000546.7` beside `NM_000546.6` instead of replacing it. `MANE_SELECT` is always
    versioned, and stripping it is what lines it up with dbNSFP's and gnomAD constraint's
    unversioned Ensembl transcript ids.

    Args:
        value (str | None): A transcript accession, versioned or not.

    Returns:
        str or None: The accession up to the first `.`, or the input unchanged when it is
            None or empty. An absent CSQ column reads as None and a declared-but-empty one as
            "", and callers rely on that distinction surviving, so neither is collapsed.
    """
    return value.split(".")[0] if value else value


def extract_transcript_version(value: str | None) -> str | None:
    """
    Returns the version suffix of a transcript accession, or None when it carries none.

    The counterpart to `strip_transcript_version`: together they split `Feature` into the
    identifier we key on and the version a clinician cites. Ensembl rows always yield None,
    since VEP emits their accession unversioned.

    Args:
        value (str | None): A transcript accession, versioned or not.

    Returns:
        str or None: Everything after the first `.` (`"6"` for `NM_000546.6`), or None when the
            input is None, empty, or unversioned. Unlike `strip_transcript_version` this does
            collapse "" to None, which no caller distinguishes from an absent version.
    """
    if not value or "." not in value:
        return None
    return value.split(".", 1)[1]


# Both catalogues use disjoint identifier namespaces, so the identifier alone is enough to
# tell them apart. Every pattern is anchored: unanchored matching would misfire on gene
# symbols, some of which contain these substrings.
_ENSEMBL_FEATURE_RE = re.compile(r"^(?:ENST|ENSR|LRG_)")
_REFSEQ_FEATURE_RE = re.compile(r"^[NX][MRP]_")
_ENSEMBL_GENE_RE = re.compile(r"^ENSG\d+$")
_REFSEQ_GENE_RE = re.compile(r"^\d+$")

_KNOWN_SOURCES = {SOURCE_ENSEMBL.lower(): SOURCE_ENSEMBL, SOURCE_REFSEQ.lower(): SOURCE_REFSEQ}

# A merged file carries one SOURCE value per annotation block, so warning per row would emit
# one line per block. Warn once per distinct unexpected value per process instead.
_warned_unknown_sources: set[str] = set()


def resolve_source(source: str | None, transcript_id: str | None, gene_id: str | None) -> str | None:
    """
    Resolves which transcript catalogue an annotation block came from.

    VEP `--merged` files annotate against both Ensembl and RefSeq and carry an explicit
    `SOURCE` column; older single-catalogue files carry no such column. This resolves both
    file types through one path, falling back on the identifier namespaces when VEP does not
    state the source itself.

    Rules, first one that answers wins:

    1. `SOURCE` from the CSQ block, matched case-insensitively. This is VEP's own answer.
    2. The transcript (`Feature`) prefix — `ENST` / `ENSR` (regulatory) / `LRG_` are Ensembl,
       `NM_ / NR_ / NP_ / XM_ / XR_ / XP_` are RefSeq.
    3. The gene (`Gene`) format — `ENSG…` is Ensembl, a bare NCBI numeric id is RefSeq.
    4. Nothing. Intergenic blocks have neither a gene nor a transcript and belong to no
       catalogue, so they resolve to None rather than being forced into one.

    Rules 2 and 3 are both needed because they fail on opposite rows: a regulatory feature
    has an `ENSR…` transcript and an *empty* gene, while a block with a gene but no feature
    id can only be resolved by its gene.

    An unexpected `SOURCE` value falls through to rules 2-3 rather than being stored, keeping
    the column a closed set of `Ensembl` / `RefSeq` / None.

    Args:
        source (str | None): Raw `SOURCE` value, or None when the column is absent.
        transcript_id (str | None): `Feature` value, version stripped, or None when the column
            is absent. The patterns are anchored, so the version makes no difference either way.
        gene_id (str | None): Raw `Gene` value, or None when the column is absent.

    Returns:
        str or None: `SOURCE_ENSEMBL`, `SOURCE_REFSEQ`, or None when no rule applies.
    """
    # A column absent from the CSQ header reads as None, one declared but empty for this
    # block reads as "". Both mean "no value here" and must fall through to the next rule.
    source = (source or "").strip()
    transcript_id = (transcript_id or "").strip()
    gene_id = (gene_id or "").strip()

    if source:
        known = _KNOWN_SOURCES.get(source.lower())
        if known:
            return known
        if source not in _warned_unknown_sources:
            _warned_unknown_sources.add(source)
            logger.warning(
                f"Unexpected CSQ SOURCE value {source!r}: not one of "
                f"{SOURCE_ENSEMBL!r} / {SOURCE_REFSEQ!r}. Falling back to the transcript and "
                f"gene identifiers to resolve the source."
            )

    if transcript_id:
        if _ENSEMBL_FEATURE_RE.match(transcript_id):
            return SOURCE_ENSEMBL
        if _REFSEQ_FEATURE_RE.match(transcript_id):
            return SOURCE_REFSEQ

    if gene_id:
        if _ENSEMBL_GENE_RE.match(gene_id):
            return SOURCE_ENSEMBL
        if _REFSEQ_GENE_RE.match(gene_id):
            return SOURCE_REFSEQ

    return None


# VEP's `CDS_position` shapes: a single base (`123`, an SNV), a range (`123-125`, an indel), and a
# range with one end outside the CDS (`?-125`, `123-?`). An insertion reads as the two bases on each
# side of the insertion point, not as the inserted bases.
_CDS_POSITION_RE = re.compile(r"^(?:(\d+)|(\d+|\?)-(\d+|\?))$")


def parse_cds_position(value: str | None) -> tuple[int | None, int | None]:
    """
    Splits VEP's `CDS_position` into the `cds_start` and `cds_end` of a consequence.

    Args:
        value (str | None): Raw `CDS_position` value, or None when the column is absent.

    Returns:
        tuple: `(cds_start, cds_end)`, either of which is None when VEP gives `?` for that end.
            `(None, None)` when the value is absent or empty, which is the normal case for
            intronic, UTR, non-coding and intergenic annotations.

    Raises:
        ValueError: When the value has no known shape. `process_consequence` counts it and loads
            NULL rather than failing the import.
    """
    if not value:
        return None, None
    match = _CDS_POSITION_RE.match(value)
    if match is None or match.group(2) == match.group(3) == "?":
        raise ValueError(f"Unexpected CDS_position {value!r}")
    single, start, end = match.groups()
    if single is not None:
        return int(single), int(single)
    return (None if start == "?" else int(start)), (None if end == "?" else int(end))


def process_consequence(
    record: Variant, csq_fields: CsqHeader | dict[str, int], common: Common, invalid_cds: Counter | None = None
) -> tuple[dict, list[dict]]:
    """
    Processes VEP CSQ annotations from a VCF record and builds structured consequence data.

    Args:
        record (Variant): A cyvcf2 Variant object.
        csq_fields (CsqHeader | dict[str, int]): Lowercased field name to index mapping, as
            returned by `parse_csq_header`. A plain dict also works, at the cost of
            re-resolving the column indexes on every call.
        common (Common): Shared metadata (e.g. position, allele info).
        invalid_cds (Counter | None): Counts the `CDS_position` values of unknown shape,
            which are loaded as NULL. Shared across the records of one file, so that
            `log_invalid_cds` can report them once.

    Returns:
        tuple:
            - dict: The primary (picked or canonical) consequence.
            - list of dict: All consequence entries for the variant.
    """
    csq = record.INFO.get(CSQ_FORMAT_FIELD, None)
    consequences = []
    pick_consequence = None
    if csq:
        # Column indexes were resolved once per file by `parse_csq_header`; the fallback
        # covers a caller that hands in a plain mapping. Unpacked into locals because this
        # loop runs per annotation block per record — tens of millions of times per VCF.
        indexes = csq_fields.indexes if isinstance(csq_fields, CsqHeader) else resolve_csq_indexes(csq_fields)
        (
            i_exon,
            i_impact,
            i_hgvsg,
            i_hgvsp,
            i_hgvsc,
            i_pick,
            i_feature,
            i_gene,
            i_mane,
            i_mane_select,
            i_variant_class,
            i_symbol,
            i_source,
            i_biotype,
            i_strand,
            i_consequence,
            i_canonical,
            i_cds_position,
        ) = indexes
        csq_data = csq.split(",")
        for c in csq_data:
            fields = c.split("|")
            exon_field = fields[i_exon] if i_exon is not None else None
            exon = exon_field.split("/") if exon_field else []
            vep_impact = fields[i_impact] if i_impact is not None else None
            hgvsg = fields[i_hgvsg] if i_hgvsg is not None else None
            # VEP URL-escapes CSQ values: a synonymous change comes as `p.Ser81%3D`.
            hgvsp = unquote(fields[i_hgvsp]) if i_hgvsp is not None else None
            hgvsc = unquote(fields[i_hgvsc]) if i_hgvsc is not None else None
            picked = (fields[i_pick] if i_pick is not None else None) == "1"
            # Split rather than stored raw: `transcript_id` is a primary-key column and must
            # mean the same thing on both catalogues. See `strip_transcript_version`.
            feature = fields[i_feature] if i_feature is not None else None
            transcript_id = strip_transcript_version(feature)
            # Stored raw: `ENSG…` on Ensembl blocks, the NCBI gene id on RefSeq ones, empty between genes.
            gene_id = fields[i_gene] if i_gene is not None else None
            # `MANE` carries the flag (`MANE_Select` / `MANE_Plus_Clinical`), `MANE_SELECT`
            # carries the paired transcript in the other catalogue. Deliberately kept
            # independent: files that emit `MANE_SELECT` but no `MANE` column still yield a
            # usable pair, which is what the score borrowing downstream joins on.
            mane = fields[i_mane] if i_mane is not None else None
            mane_select = fields[i_mane_select] if i_mane_select is not None else None
            # Empty on most blocks (intronic, UTR, non-coding, intergenic), so the parse is skipped for those.
            cds_position = fields[i_cds_position] if i_cds_position is not None else None
            cds_start = cds_end = None
            if cds_position:
                try:
                    cds_start, cds_end = parse_cds_position(cds_position)
                except ValueError:
                    if invalid_cds is not None:
                        invalid_cds[cds_position] += 1
            consequence = {
                "task_id": common.task_id,
                "locus": common.locus,
                "locus_hash": common.locus_hash,
                "chromosome": common.chromosome,
                "start": common.start,
                "end": common.end,
                "reference": common.reference,
                "alternate": common.alternate,
                "variant_class": fields[i_variant_class] if i_variant_class is not None else None,
                "hgvsg": hgvsg,
                "hgvsp": hgvsp,
                "hgvsc": hgvsc,
                "symbol": fields[i_symbol] if i_symbol is not None else None,
                "transcript_id": transcript_id,
                "transcript_version": extract_transcript_version(feature),
                "source": resolve_source(fields[i_source] if i_source is not None else None, transcript_id, gene_id),
                "biotype": fields[i_biotype] if i_biotype is not None else None,
                "strand": fields[i_strand] if i_strand is not None else None,
                "exon": {"rank": str(exon[0]), "total": str(exon[1])} if len(exon) == 2 else None,
                "vep_impact": vep_impact,
                "consequences": (fields[i_consequence] if i_consequence is not None else None).split("&"),
                "mane_select": mane_select,
                # Null on MANE Plus Clinical rows: VEP only fills `MANE_SELECT` on the Select
                # transcript, so those rows have no 1:1 pointer to borrow scores through.
                "mane_pair_transcript_id": strip_transcript_version(mane_select),
                "is_mane_select": mane == MANE_SELECT_FLAG,
                "is_mane_plus": mane == MANE_PLUS_CLINICAL_FLAG,
                "is_picked": picked,
                "is_canonical": (fields[i_canonical] if i_canonical is not None else None) == "YES",
                "aa_change": hgvsp.split(":")[-1] if hgvsp else None,
                "dna_change": hgvsc.split(":")[-1] if hgvsc else None,
                "impact_score": IMPACT_SCORE.get(vep_impact, 0),
                "cds_start": cds_start,
                "cds_end": cds_end,
                "gene_id": gene_id,
            }
            if picked:
                pick_consequence = consequence
            consequences.append(consequence)
    if pick_consequence is None:
        pick_consequence = next((c for c in consequences if c["is_canonical"]), None)
    return pick_consequence, consequences


def log_source_counts(source_counts: Counter, task_id: int, vcf_filepath: str) -> None:
    """
    Reports the per-source consequence counts accumulated over one VCF file.

    Two things are reported. The breakdown itself, because a merged file should come out
    roughly half Ensembl and half RefSeq and a large skew means the `--merged` annotation was
    lost upstream. And the count of blocks no rule could classify — those are legitimate
    (intergenic annotations belong to no catalogue) but they are loaded with a null source, so
    they are surfaced rather than left to be discovered as unexplained nulls downstream.

    The totals cover the blocks actually ingested. Multi-allelic records and unsupported
    chromosomes are skipped before extraction, so this is deliberately not the raw annotation
    block count of the file.

    Args:
        source_counts (Counter): Counts keyed by resolved source, including None.
        task_id (int): Id of the annotation task being processed, for log correlation.
        vcf_filepath (str): Path of the VCF file being processed.
    """
    counts = Counter(source_counts)
    unclassified = counts.pop(None, 0)
    breakdown = ", ".join(f"{source}={count}" for source, count in sorted(counts.items())) or "none"
    logger.info(f"Consequence sources for task {task_id}: {breakdown}, unclassified={unclassified}")
    if unclassified:
        logger.warning(
            f"⚠️ Task {task_id}: {unclassified} consequence rows in {vcf_filepath} have no resolvable "
            f"transcript source (intergenic annotations, or identifiers matching neither catalogue). "
            f"They are loaded with a null source, not dropped."
        )


def log_invalid_cds(invalid_cds: Counter, task_id: int, vcf_filepath: str) -> None:
    """
    Reports, in one warning per VCF file, the `CDS_position` values that had no known shape.

    Those consequences are loaded with a NULL `cds_start` and `cds_end` rather than failing the
    import, so the warning is the only trace that VEP wrote something unexpected.

    Args:
        invalid_cds (Counter): Counts keyed by raw `CDS_position` value.
        task_id (int): Id of the annotation task being processed, for log correlation.
        vcf_filepath (str): Path of the VCF file being processed.
    """
    total = sum(invalid_cds.values())
    if total:
        examples = ", ".join(repr(value) for value, _ in invalid_cds.most_common(5))
        logger.warning(
            f"⚠️ Task {task_id}: {total} consequence rows in {vcf_filepath} have a CDS_position of unknown "
            f"shape (e.g. {examples}). They are loaded with a null cds_start and cds_end, not dropped."
        )


def parse_csq_header(vcf) -> CsqHeader:
    """
    Parses the CSQ header from a VCF and extracts field name to index mapping.

    Args:
        vcf: A cyvcf2.VCF reader object.

    Returns:
        CsqHeader: Mapping from lowercased CSQ field names to their indexes, with the
            columns `process_consequence` reads pre-resolved.
    """
    info_csq = vcf.get_header_type(CSQ_FORMAT_FIELD)
    csq_meta = info_csq.get("Description", "")
    csq_meta = csq_meta.split("Format:")[-1].strip(' "')
    csq_fields = csq_meta.split("|") if csq_meta else []
    return CsqHeader({f.lower(): i for i, f in enumerate(csq_fields)})


IMPACT_SCORE = {"HIGH": 4, "MODERATE": 3, "LOW": 2, "MODIFIER": 1}
