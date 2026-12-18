"""One test per rule, on the value just inside and just outside its limit. The same rules on StarRocks rows, with the
facts queries: tests/integration/dags/sql/test_germline_snv_cnv_comphet.py."""

import pytest

from radiant.tasks.snv_cnv_comphet.rules import (
    Chromosome,
    Gene,
    Proband,
    affected_genes,
    affects_gene,
    build_genes,
    build_probands,
    find_pairs,
    has_one_x,
    is_eligible_cnv,
    is_eligible_snv,
    select_cnv_set,
    status_rule,
)

SNV_TASK, SLIVAR_TASK, NEW_SLIVAR_TASK, DRAGEN_TASK = 11, 12, 13, 14
GENE = Gene("G1", "7", 95_000, 200_000, {"T1", "T2"}, [(110_000, 110_200)])


def _proband(sex="female", strategy="wgs"):
    task_types = {
        SNV_TASK: "radiant_germline_annotation",
        SLIVAR_TASK: "radiant_germline_cnv_annotation",
        NEW_SLIVAR_TASK: "radiant_germline_cnv_annotation",
        DRAGEN_TASK: "alignment_germline_variant_calling",
    }
    return Proband(1, 2, 0, sex, strategy, task_types)


def _cnv(**kwargs):
    """A deletion that covers the CDS."""
    return {
        "seq_id": 2,
        "task_id": SLIVAR_TASK,
        "cnv_id": 100,
        "chromosome": "7",
        "start": 105_000,
        "end": 150_000,
        "cn": 1,
        "cipos": None,
        "ciend": None,
        "filter": "PASS",
        "gnomad_af": None,
        "parental_origin": "MOTHER",
        "pf_wgs_not_affected": None,
        "pf_wxs_not_affected": None,
    } | kwargs


def _snv(**kwargs):
    """A missense variant of the gene, outside the deletion."""
    return {
        "part": 0,
        "seq_id": 2,
        "task_id": SNV_TASK,
        "locus_id": 1_000,
        "filter": "PASS",
        "gq": 20,
        "ad_alt": 3,
        "ad_total": 30,
        "ad_ratio": 0.5,
        "zygosity": "HET",
        "parental_origin": "FATHER",
        "chromosome": "7",
        "start": 180_000,
        "gnomad_af": None,
        "pf_wgs_not_affected": None,
        "pf_wxs_not_affected": None,
        "symbol": "SYM1",
        "transcript_id": "T1",
        "vep_impact": "MODERATE",
        "consequences": ["missense_variant"],
        "spliceai_ds": None,
    } | kwargs


def test_build_genes_merges_the_transcripts_and_adds_the_upstream_of_each_strand():
    transcript = {"gene_id": "G1", "chromosome": "7", "strand": "+"}
    minus = {"gene_id": "G2", "transcript_id": "T3", "chromosome": "7", "start": 1, "end": 10_000, "strand": "-"}
    segment = {"gene_id": "G1", "chromosome": "7", "start": 110_000, "end": 110_200}
    genes = build_genes(
        [
            transcript | {"transcript_id": "T1", "start": 100_000, "end": 150_000},
            transcript | {"transcript_id": "T2", "start": 120_000, "end": 200_000},
            minus,
        ],
        [segment, segment | {"gene_id": "not MANE"}],
    )
    assert genes["7"].genes == [Gene("G2", "7", 1, 15_000, {"T3"}, []), GENE]
    assert genes["7"].starts == [1, 95_000]
    assert genes["7"].longest == 105_000


def test_overlapping_finds_a_long_gene_that_starts_far_before_the_cnv():
    transcript = {"chromosome": "7", "strand": "-"}
    genes = build_genes(
        [
            transcript | {"gene_id": "LONG", "transcript_id": "T1", "start": 10_000, "end": 2_000_000},
            transcript | {"gene_id": "G2", "transcript_id": "T2", "start": 1_500_000, "end": 1_600_000},
            transcript | {"gene_id": "G3", "transcript_id": "T3", "start": 1_900_001, "end": 1_950_000},
        ],
        [],
    )
    assert [g.gene_id for g in genes["7"].overlapping(1_800_000, 1_900_000)] == ["LONG", "G2"]


def test_build_probands_keeps_the_cases_of_a_sequencing_apart():
    row = {"seq_id": 2, "part": 0, "sex": "female", "experimental_strategy": "wgs", "task_type": "t"}
    probands = build_probands([row | {"case_id": 1, "task_id": 5}, row | {"case_id": 9, "task_id": 6}])
    assert [(p.case_id, p.task_types) for p in probands] == [(1, {5: "t"}), (9, {6: "t"})]


@pytest.mark.parametrize(
    "task_ids, expected",
    [
        ([SLIVAR_TASK, DRAGEN_TASK], SLIVAR_TASK),
        ([SLIVAR_TASK, NEW_SLIVAR_TASK], NEW_SLIVAR_TASK),
        ([DRAGEN_TASK], DRAGEN_TASK),
    ],
)
def test_the_slivar_set_comes_first_then_the_latest_task(task_ids, expected):
    cnvs = select_cnv_set(_proband(), [_cnv(task_id=t) for t in task_ids])
    assert [c["task_id"] for c in cnvs] == [expected]


@pytest.mark.parametrize(
    "calls, expected",
    [
        ([(10_000, 80_000_000), (80_000_000, 145_000_000)], True),
        # 86 %: the 20 Mb under both calls count once. The call inside the first one adds nothing.
        ([(10_000, 80_000_000), (20_000_000, 30_000_000), (60_000_000, 135_000_000)], False),
        ([], False),
    ],
)
def test_one_x_needs_90_percent_of_the_chromosome(calls, expected):
    cnvs = [_cnv(chromosome="X", start=start, end=end) for start, end in calls]
    assert has_one_x(cnvs) is expected
    assert not has_one_x([c | {"filter": "LowQual"} for c in cnvs])
    assert not has_one_x([c | {"cn": 3} for c in cnvs])


def test_an_x_wide_loss_drops_the_chr_x_pairs_only():
    gene_x = Gene("GX", "X", 1_000_000, 1_100_000, {"TX"}, [])
    cnvs = [_cnv(chromosome="X", start=10_000, end=150_000_000), _cnv()]
    genes = {"7": Chromosome([GENE], [GENE.start], 105_000), "X": Chromosome([gene_x], [gene_x.start], 100_000)}
    assert [gene for _, gene in affected_genes(_proband(), cnvs, genes)] == [GENE]


@pytest.mark.parametrize(
    "strategy, cnv, expected",
    [
        ("wgs", {}, True),
        ("wgs", {"cn": 3}, True),
        ("wgs", {"cn": 0}, False),
        ("wgs", {"cn": 2}, False),
        ("wgs", {"cn": None}, False),
        ("wgs", {"filter": "LowQual"}, False),
        ("wgs", {"chromosome": "Y"}, False),
        ("wgs", {"gnomad_af": 0.049}, True),
        ("wgs", {"gnomad_af": 0.05}, False),
        ("wgs", {"pf_wgs_not_affected": 0.05}, False),
        ("wgs", {"pf_wgs_not_affected": 0.049, "pf_wxs_not_affected": 0.9}, True),
        ("wxs", {"pf_wgs_not_affected": 0.9, "pf_wxs_not_affected": 0.049}, True),
        ("wxs", {"pf_wxs_not_affected": 0.05}, False),
    ],
)
def test_eligible_cnv(strategy, cnv, expected):
    assert is_eligible_cnv(_proband(strategy=strategy), _cnv(**cnv)) is expected


@pytest.mark.parametrize(
    "cnv, expected",
    [
        ({"start": 1, "end": 95_000}, True),
        ({"start": 1, "end": 94_999}, False),
        ({"start": 200_000, "end": 300_000}, True),
        ({"start": 200_001, "end": 300_000}, False),
        ({"start": 1, "end": 300_000}, True),  # a deletion of the whole gene
        ({"cn": 3, "start": 95_000, "end": 200_000}, False),  # a gain of the whole gene
        ({"cn": 3, "start": 95_001, "end": 300_000}, True),
        ({"cn": 3, "start": 1, "end": 199_999}, True),
    ],
)
def test_affected_gene(cnv, expected):
    assert affects_gene(_proband(), _cnv(**cnv), GENE) is expected


@pytest.mark.parametrize(
    "sex, start, end, expected",
    [
        ("female", 2_790_000, 2_795_000, True),
        ("male", 2_790_000, 2_795_000, False),
        ("unknown", 2_790_000, 2_795_000, False),
        (None, 2_790_000, 2_795_000, False),
        ("male", 2_781_479, 2_795_000, True),  # the last base of PAR1
        ("male", 2_781_480, 2_795_000, False),
    ],
)
def test_a_male_keeps_a_chr_x_gene_only_when_the_cnv_overlaps_it_in_a_par(sex, start, end, expected):
    gene = Gene("GX", "X", 2_750_000, 2_850_000, {"TX"}, [])
    assert affects_gene(_proband(sex), _cnv(chromosome="X", start=start, end=end), gene) is expected


@pytest.mark.parametrize(
    "sex, snv, expected",
    [
        ("female", {}, True),
        ("female", {"gq": 19}, False),
        ("female", {"gq": None}, False),
        ("female", {"ad_alt": 2}, False),
        ("female", {"filter": "LowQual"}, False),
        ("female", {"chromosome": "Y"}, False),
        ("female", {"chromosome": "X"}, True),
        ("male", {"chromosome": "X", "start": 50_000_000}, False),
        ("male", {"chromosome": "X", "start": 2_781_479}, True),
        ("male", {"chromosome": "X", "start": 2_781_480}, False),
        ("male", {"chromosome": "X", "start": 155_701_383}, True),
        ("female", {"gnomad_af": 0.05}, False),
        ("female", {"pf_wgs_not_affected": 0.05}, False),
        ("female", {"gnomad_af": 0.049, "pf_wxs_not_affected": 0.9}, True),
        ("female", {"vep_impact": "HIGH", "consequences": None}, True),
        ("female", {"vep_impact": "LOW", "consequences": ["synonymous_variant"]}, False),
        ("female", {"vep_impact": "LOW", "consequences": ["splice_region_variant", "intron_variant"]}, True),
        ("female", {"vep_impact": "LOW", "consequences": ["synonymous_variant"], "spliceai_ds": 0.2}, False),
        ("female", {"vep_impact": "LOW", "consequences": ["synonymous_variant"], "spliceai_ds": 0.21}, True),
    ],
)
def test_eligible_snv(sex, snv, expected):
    assert is_eligible_snv(_proband(sex), _snv(**snv)) is expected


HOM = {"start": 120_000, "zygosity": "HOM", "ad_ratio": 0.9, "ad_total": 15}
OFF_CDS = {"start": 120_000, "end": 130_000}
ONE_BREAKPOINT = {"cn": 3, "end": 300_000}


@pytest.mark.parametrize(
    "snv, cnv, expected",
    [
        (HOM | {"start": 125_000}, OFF_CDS, "T0"),
        ({"parental_origin": "MOTHER"}, OFF_CDS, "T0"),
        (HOM, {}, "T1"),
        (HOM | {"parental_origin": "MOTHER"}, {}, "T1"),
        (HOM | {"ad_ratio": 0.89}, {}, "T2"),
        (HOM | {"ad_ratio": None}, {}, "T2"),
        (HOM | {"ad_total": 14}, {}, "T2"),
        (HOM | {"zygosity": "UNK"}, {}, "T2"),
        (HOM | {"start": 105_000}, {}, "T2"),  # on the breakpoint, with no confidence interval
        (HOM | {"start": 105_100}, {"cipos": [-100, 100]}, "T2"),
        (HOM | {"start": 105_101}, {"cipos": [-100, 100]}, "T1"),
        (HOM | {"start": 149_900}, {"ciend": [-100, 100]}, "T2"),
        (HOM | {"start": 149_899}, {"ciend": [-100, 100]}, "T1"),
        ({"parental_origin": None}, {}, "T3"),
        ({}, {"parental_origin": None}, "T3"),
        ({}, {"parental_origin": "DENOVO"}, "T4"),
        ({"parental_origin": "POSSIBLE_FATHER"}, {}, "T4"),
        ({"parental_origin": "AMBIGUOUS"}, {"parental_origin": "AMBIGUOUS"}, "T4"),
        ({}, {}, "T5"),
        (HOM, {"cn": 3}, "T5"),  # inside a gain, not a deletion
        ({}, ONE_BREAKPOINT, "T5a"),
        ({}, {"start": 1}, "T5"),  # a deletion needs no breakpoint in the gene
        ({"parental_origin": "MOTHER"}, {}, "T6"),
        ({"parental_origin": "MOTHER"}, ONE_BREAKPOINT, "T6"),
    ],
)
def test_status_rule(snv, cnv, expected):
    assert status_rule(_snv(**snv), _cnv(**cnv), GENE) == expected


def test_find_pairs_lists_a_snv_of_two_transcripts_once_and_hides_a_cis_pair():
    snvs = [
        _snv(),
        _snv(transcript_id="T2"),
        _snv(locus_id=1_001, parental_origin="MOTHER"),
        _snv(locus_id=1_002, transcript_id="T of another gene"),
        _snv(locus_id=1_003, parental_origin=None),
    ]
    assert find_pairs(_proband(), snvs, [(_cnv(), GENE)]) == {
        (0, 2, SNV_TASK, 1_000, SLIVAR_TASK, 100, "SYM1", "HC", "T5"),
        (0, 2, SNV_TASK, 1_003, SLIVAR_TASK, 100, "SYM1", "HC_CANDIDATE", "T3"),
    }
