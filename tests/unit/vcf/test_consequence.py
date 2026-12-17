import logging
from collections import Counter
from types import SimpleNamespace

import pytest

from radiant.tasks.vcf.experiment import Experiment, RadiantGermlineAnnotationTask
from radiant.tasks.vcf.snv.common import Common
from radiant.tasks.vcf.snv.consequence import (
    extract_transcript_version,
    log_invalid_cds,
    log_source_counts,
    parse_cds_position,
    parse_csq_header,
    process_consequence,
    resolve_source,
    strip_transcript_version,
)
from tests.unit.vcf.vcf_test_utils import variant, vcf

task = RadiantGermlineAnnotationTask(
    task_id=1,
    part=1,
    analysis_type="germline",
    deleted=False,
    experiments=[
        Experiment(
            seq_id=1,
            patient_id=1,
            aliquot="SA0001",
            tenant_code="tenant1",
            family_role="proband",
            affected_status="affected",
            sex="F",
            experimental_strategy="wgs",
            request_priority="routine",
        )
    ],
    vcf_filepath="",
)
common = Common(task.task_id, task.part, "1-1000-AC-A", "hash", "1", 1000, 1000, "AC", "A")


def test_one_sample():
    v = variant("test_consequence_one_sample.vcf")
    with vcf("test_consequence_one_sample.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    expected_picked = {
        "aa_change": "p.Lys76Asn",
        "alternate": "A",
        "biotype": "protein_coding",
        "task_id": 1,
        "cds_end": 227,
        "cds_start": 227,
        "chromosome": "1",
        "consequences": ["missense_variant"],
        "dna_change": "c.227A>T",
        "end": 1000,
        "exon": {"rank": "2-3", "total": "8"},
        "gene_id": "ENSG00000012048",
        "hgvsc": "c.227A>T",
        "hgvsg": "g.12345G>A",
        "hgvsp": "p.Lys76Asn",
        "impact_score": 3,
        "is_canonical": True,
        "is_mane_plus": False,
        "is_mane_select": False,
        "is_picked": True,
        "locus": "1-1000-AC-A",
        "locus_hash": "hash",
        "mane_select": "ENST00000357654.7",
        "mane_pair_transcript_id": "ENST00000357654",
        "reference": "AC",
        "source": "Ensembl",
        "start": 1000,
        "strand": "1",
        "symbol": "BRCA1",
        "transcript_id": "ENST00000357654",
        "transcript_version": None,
        "variant_class": "SNV",
        "vep_impact": "MODERATE",
    }

    picked, consequences = process_consequence(v, csq_header, common)
    assert picked == expected_picked
    assert consequences is not None


def test_one_sample_second_consequence_is_refseq():
    v = variant("test_consequence_one_sample.vcf", row_number=2)
    with vcf("test_consequence_one_sample.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    _, consequences = process_consequence(v, csq_header, common)

    assert len(consequences) == 1
    assert consequences[0]["source"] == "RefSeq"
    # The accession arrives as `NM_000546.5` and is split, so that `transcript_id` means the
    # same thing here as on an Ensembl row.
    assert consequences[0]["transcript_id"] == "NM_000546"
    assert consequences[0]["transcript_version"] == "5"
    # On a RefSeq row the MANE cross-reference points at the Ensembl twin.
    assert consequences[0]["mane_select"] == "ENST00000269305.9"
    # The gene id of a RefSeq block is the NCBI one.
    assert consequences[0]["gene_id"] == "7157"


def test_source_absent_from_header_resolves_from_identifiers():
    # test_somatic_snv.vcf declares MANE_SELECT but no SOURCE, so the source has to come from
    # the identifiers instead — its blocks all carry ENST/ENSG. The mane_select assertion is
    # the absent-vs-empty coverage: an absent column stays null, a declared-but-empty one is "".
    v = variant("test_somatic_snv.vcf")
    with vcf("test_somatic_snv.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    assert "source" not in csq_header

    _, consequences = process_consequence(v, csq_header, common)

    assert consequences
    assert all(c["source"] == "Ensembl" for c in consequences)
    assert all(c["mane_select"] == "" for c in consequences)


def test_a_non_merged_file_extracts_exactly_as_before():
    # Regression guard for the files we already ingest. `test_somatic_snv.vcf` predates merged
    # support: it has no SOURCE column, so the source has to come from the identifiers, and
    # every other field must be untouched by the merged-file work. Asserted as a whole dict so
    # a field changing silently cannot slip through.
    v = variant("test_somatic_snv.vcf", row_number=4)
    with vcf("test_somatic_snv.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    assert "source" not in csq_header

    picked, consequences = process_consequence(v, csq_header, common)

    assert len(consequences) == 3
    assert picked == {
        "aa_change": None,
        "alternate": "A",
        "biotype": "protein_coding",
        # Upstream of the gene: VEP leaves `CDS_position` empty.
        "cds_end": None,
        "cds_start": None,
        "chromosome": "1",
        "consequences": ["upstream_gene_variant"],
        "dna_change": None,
        "end": 1000,
        "exon": None,
        "gene_id": "ENSG00000186092",
        "hgvsc": "",
        "hgvsg": "chr1:g.64976C>T",
        "hgvsp": "",
        "impact_score": 1,
        "is_canonical": True,
        # The `MANE` column exists here but is empty, while `MANE_SELECT` is populated. That is
        # what makes this row worth pinning: the flag stays False and the pair is still derived,
        # which is the independence the merged work relies on.
        "is_mane_plus": False,
        "is_mane_select": False,
        "is_picked": True,
        "locus": "1-1000-AC-A",
        "locus_hash": "hash",
        "mane_pair_transcript_id": "NM_001005484",
        "mane_select": "NM_001005484.2",
        "reference": "AC",
        "source": "Ensembl",
        "start": 1000,
        "strand": "1",
        "symbol": "OR4F5",
        "task_id": 1,
        "transcript_id": "ENST00000641515",
        "transcript_version": None,
        "variant_class": "SNV",
        "vep_impact": "MODIFIER",
    }


def test_source_column_takes_precedence_over_identifiers():
    # Block 1 declares RefSeq while carrying an ENST transcript and an ENSG gene: VEP's own
    # answer wins. Block 2's SOURCE is declared but empty, and block 3's is a value we do not
    # recognise — both fall through to the identifiers rather than short-circuiting to null.
    v = variant("test_consequence_source_precedence.vcf")
    with vcf("test_consequence_source_precedence.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    _, consequences = process_consequence(v, csq_header, common)

    assert [c["source"] for c in consequences] == ["RefSeq", "RefSeq", "Ensembl"]


def test_source_falls_back_to_feature_then_gene_identifiers():
    # No SOURCE column at all — the non-merged file case. One block per rung of the fallback:
    # ENST / LRG / ENSR (regulatory, and the only one with no gene) resolve on the transcript,
    # NM / XR / NP resolve on the accession, the two feature-less blocks resolve on the gene,
    # and the intergenic block has nothing to resolve on.
    v = variant("test_consequence_source_fallback.vcf")
    with vcf("test_consequence_source_fallback.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    _, consequences = process_consequence(v, csq_header, common)

    assert [c["source"] for c in consequences] == [
        "Ensembl",
        "Ensembl",
        "Ensembl",
        "RefSeq",
        "RefSeq",
        "RefSeq",
        "Ensembl",
        "RefSeq",
        None,
    ]


def test_gene_id_is_stored_as_vep_gives_it():
    # ENSG on Ensembl blocks, the NCBI id on RefSeq ones, empty where VEP names no gene
    # (regulatory feature, intergenic).
    v = variant("test_consequence_source_fallback.vcf")
    with vcf("test_consequence_source_fallback.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    _, consequences = process_consequence(v, csq_header, common)

    assert [c["gene_id"] for c in consequences] == [
        "ENSG00000012048",
        "ENSG00000012048",
        "",
        "7157",
        "7157",
        "7157",
        "ENSG00000141510",
        "7157",
        "",
    ]


def test_gene_id_is_null_when_the_column_is_absent_from_the_header():
    v = variant("test_consequence_one_sample.vcf")
    with vcf("test_consequence_one_sample.vcf") as vcf_file:
        csq_header = {k: i for k, i in parse_csq_header(vcf_file).items() if k != "gene"}

    _, consequences = process_consequence(v, csq_header, common)

    assert [c["gene_id"] for c in consequences] == [None]


def test_intergenic_row_is_kept_with_no_source():
    # A block with neither a gene nor a transcript belongs to no catalogue. It must be
    # reported as unclassified, not dropped and not forced into one of the two sources.
    v = variant("test_consequence_source_fallback.vcf")
    with vcf("test_consequence_source_fallback.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    _, consequences = process_consequence(v, csq_header, common)

    intergenic = consequences[-1]
    assert intergenic["source"] is None
    assert intergenic["consequences"] == ["intergenic_variant"]


def test_csq_field_names_are_matched_case_insensitively():
    # VEP spells these columns differently across versions and plugins, so the lookup
    # must not depend on the casing used in the header.
    v = variant("test_consequence_lowercase_csq_no_exon.vcf")
    with vcf("test_consequence_lowercase_csq_no_exon.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    picked, _ = process_consequence(v, csq_header, common)

    assert picked["source"] == "Ensembl"
    assert picked["mane_select"] == "NM_007294.3"


def test_missing_exon_field_does_not_raise():
    # EXON is optional: `.split("/")` on the missing value used to raise AttributeError.
    v = variant("test_consequence_lowercase_csq_no_exon.vcf")
    with vcf("test_consequence_lowercase_csq_no_exon.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    picked, _ = process_consequence(v, csq_header, common)

    assert picked["exon"] is None
    assert picked["symbol"] == "BRCA1"


def mane_consequences():
    v = variant("test_consequence_mane.vcf")
    with vcf("test_consequence_mane.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)
    _, consequences = process_consequence(v, csq_header, common)
    return consequences


def test_mane_flags_are_derived_from_the_mane_column():
    # The flags come from `MANE`, not from `MANE_SELECT` — the two are different columns. The
    # fixture's blocks are, in order: an Ensembl MANE Select transcript, its RefSeq twin, a
    # MANE Plus Clinical transcript, and a transcript that is neither.
    consequences = mane_consequences()

    assert [(c["is_mane_select"], c["is_mane_plus"]) for c in consequences] == [
        (True, False),
        (True, False),
        (False, True),
        (False, False),
    ]


def test_mane_flags_are_absent_when_the_mane_column_is():
    # A file with no `MANE` column cannot claim either flag. Both must still be booleans, since
    # the schema declares them required.
    v = variant("test_consequence_one_sample.vcf")
    with vcf("test_consequence_one_sample.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    assert "mane" not in csq_header

    picked, _ = process_consequence(v, csq_header, common)

    assert picked["is_mane_select"] is False
    assert picked["is_mane_plus"] is False


def test_mane_pair_transcript_id_is_unversioned():
    # `MANE_SELECT` always arrives versioned; the stored pair never is. VEP leaves the column
    # empty on MANE Plus Clinical rows, so those carry no pair to strip.
    consequences = mane_consequences()

    assert [c["mane_select"] for c in consequences] == ["NM_000546.6", "ENST00000269305.9", "", ""]
    assert [c["mane_pair_transcript_id"] for c in consequences] == ["NM_000546", "ENST00000269305", "", ""]


def test_mane_pair_joins_the_twins_transcript_id_in_both_directions():
    # The acceptance criterion. Both sides are version-free because RefSeq `Feature` values
    # arrive versioned while Ensembl ones do not: stripping only the cross-reference would
    # leave the Ensembl→RefSeq direction matching nothing, silently.
    ensembl, refseq = mane_consequences()[:2]

    assert ensembl["mane_pair_transcript_id"] == refseq["transcript_id"] == "NM_000546"
    assert refseq["mane_pair_transcript_id"] == ensembl["transcript_id"] == "ENST00000269305"


def test_transcript_id_is_version_free_on_both_catalogues():
    # `transcript_id` is part of the `snv__consequence` primary key, so it must not carry a
    # version on one catalogue and not the other -- a RefSeq release bump would otherwise
    # insert a second row for the same transcript instead of replacing it.
    ensembl, refseq = mane_consequences()[:2]

    assert (ensembl["source"], refseq["source"]) == ("Ensembl", "RefSeq")
    assert ensembl["transcript_id"] == "ENST00000269305"
    assert refseq["transcript_id"] == "NM_000546"


def test_transcript_version_holds_what_the_identifier_gave_up():
    # The citable form stays recoverable as `transcript_id.transcript_version`. Null on the
    # Ensembl row because VEP emits no version there, not because we dropped one.
    ensembl, refseq = mane_consequences()[:2]

    assert refseq["transcript_version"] == "6"
    assert ensembl["transcript_version"] is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        # An absent CSQ column reads as None and a declared-but-empty one as "". Both are
        # preserved as is, because callers distinguish them.
        (None, None),
        ("", ""),
        # Ensembl `Feature` values arrive unversioned already, so stripping is a no-op...
        ("ENST00000269305", "ENST00000269305"),
        ("LRG_214t1", "LRG_214t1"),
        # ...while RefSeq `Feature` values and every `MANE_SELECT` value are versioned.
        ("ENST00000269305.9", "ENST00000269305"),
        ("NM_000546.6", "NM_000546"),
        ("XR_935622.3", "XR_935622"),
        # Only the first `.` matters, whatever follows it.
        ("NM_000546.6.1", "NM_000546"),
    ],
)
def test_strip_transcript_version(value, expected):
    assert strip_transcript_version(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        # Unlike `strip_transcript_version`, "" collapses to None: an absent version and an
        # empty accession are the same fact for this column.
        (None, None),
        ("", None),
        # Ensembl `Feature` values arrive unversioned, so there is nothing to return...
        ("ENST00000269305", None),
        ("LRG_214t1", None),
        # ...while RefSeq `Feature` values and every `MANE_SELECT` value are versioned.
        ("ENST00000269305.9", "9"),
        ("NM_000546.6", "6"),
        ("XR_935622.3", "3"),
        # Everything after the first `.` is the version, so the two helpers stay exact
        # complements: identifier + "." + version reconstructs the input.
        ("NM_000546.6.1", "6.1"),
    ],
)
def test_extract_transcript_version(value, expected):
    assert extract_transcript_version(value) == expected


@pytest.mark.parametrize(
    ("source", "transcript_id", "gene_id", "expected"),
    [
        # Rule 1 — VEP states the source itself and is believed over the identifiers.
        ("Ensembl", "NM_000546.5", "7157", "Ensembl"),
        ("RefSeq", "ENST00000269305", "ENSG00000141510", "RefSeq"),
        # ... whatever case it is spelled in, since VEP is not consistent across versions.
        ("ensembl", None, None, "Ensembl"),
        ("REFSEQ", None, None, "RefSeq"),
        ("  RefSeq  ", None, None, "RefSeq"),
        # An absent column reads as None and a declared-but-empty one as "". Neither says
        # anything about the catalogue, so both fall through to the identifiers.
        (None, "ENST00000357654", None, "Ensembl"),
        ("", "NM_000546.5", None, "RefSeq"),
        # An unexpected value falls through too, keeping the column a closed set.
        ("Unknown", "ENST00000357654", None, "Ensembl"),
        ("Unknown", None, None, None),
        # Rule 2 — the transcript namespaces are disjoint between the two catalogues.
        (None, "ENST00000357654", "", "Ensembl"),
        (None, "LRG_214t1", "", "Ensembl"),
        (None, "ENSR00000105975", "", "Ensembl"),  # regulatory features carry no gene at all
        (None, "NM_000546.5", "", "RefSeq"),
        (None, "NR_003051.3", "", "RefSeq"),
        (None, "NP_000537.3", "", "RefSeq"),
        (None, "XM_005260958.1", "", "RefSeq"),
        (None, "XR_935622.3", "", "RefSeq"),
        (None, "XP_005261015.1", "", "RefSeq"),
        # Rule 3 — the only signal left when the block carries no feature id.
        (None, "", "ENSG00000141510", "Ensembl"),
        (None, "", "7157", "RefSeq"),
        # Matching is anchored: a gene symbol that merely contains a namespace prefix, or an
        # identifier that merely starts with one, must not be classified.
        (None, "", "BRCA1", None),
        (None, "", "ENSA", None),
        (None, "", "ENSG00000141510.4", None),
        (None, "TENST00000357654", "", None),
        (None, "ENSM00000105975", "", None),
        # Rule 4 — intergenic blocks belong to no catalogue and are not forced into one.
        (None, None, None, None),
        ("", "", "", None),
    ],
)
def test_resolve_source_rules(source, transcript_id, gene_id, expected):
    assert resolve_source(source, transcript_id, gene_id) == expected


def test_log_source_counts_reports_the_breakdown(caplog):
    caplog.set_level(logging.INFO, logger="airflow.task")

    log_source_counts(Counter({"Ensembl": 3, "RefSeq": 2, None: 1}), task_id=1, vcf_filepath="/tmp/merged.vcf.gz")

    assert "Ensembl=3" in caplog.text
    assert "RefSeq=2" in caplog.text
    assert "unclassified=1" in caplog.text


def test_log_source_counts_warns_on_unclassified_rows(caplog):
    caplog.set_level(logging.INFO, logger="airflow.task")

    log_source_counts(Counter({"Ensembl": 3, None: 2}), task_id=1, vcf_filepath="/tmp/merged.vcf.gz")

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "2 consequence rows" in warnings[0].message
    assert "/tmp/merged.vcf.gz" in warnings[0].message


def test_log_source_counts_is_quiet_when_every_row_is_classified(caplog):
    caplog.set_level(logging.INFO, logger="airflow.task")

    log_source_counts(Counter({"Ensembl": 3, "RefSeq": 2}), task_id=1, vcf_filepath="/tmp/merged.vcf.gz")

    assert not [r for r in caplog.records if r.levelno == logging.WARNING]
    assert "unclassified=0" in caplog.text


@pytest.mark.parametrize(
    "value,expected",
    [
        # SNV: one base, both ends.
        ("227", (227, 227)),
        # Deletion of six bases (test_consequence_merged.vcf, chr1:45343095 GCCCCCT>G).
        ("927-932", (927, 932)),
        # Insertion: the two bases on each side of the insertion point, not the inserted bases. A 1-base
        # dup from a VEP 114 merged VCF of NA12878 (chr21:33576378 G>GA).
        ("7235-7236", (7235, 7236)),
        # Indel partly outside the CDS: the known end is kept, the other one is NULL.
        ("?-125", (None, 125)),
        ("123-?", (123, None)),
        # Intronic, UTR, non-coding or intergenic: VEP leaves the value empty.
        ("", (None, None)),
        # The column is absent from the CSQ header.
        (None, (None, None)),
    ],
)
def test_parse_cds_position(value, expected):
    assert parse_cds_position(value) == expected


# Anything else is of unknown shape, reported as such rather than guessed at.
@pytest.mark.parametrize("value", ["?-?", "?", "abc", "12-", "-12", "1.5", "123-125-127", " 123"])
def test_parse_cds_position_rejects_unknown_shapes(value):
    with pytest.raises(ValueError, match="Unexpected CDS_position"):
        parse_cds_position(value)


def test_cds_position_is_read_per_consequence():
    v = variant("test_consequence_one_sample.vcf", row_number=2)
    with vcf("test_consequence_one_sample.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    _, consequences = process_consequence(v, csq_header, common)

    assert [(c["cds_start"], c["cds_end"]) for c in consequences] == [(375, 375)]


def test_cds_position_is_null_when_the_column_is_absent_from_the_header():
    # An older VCF whose CSQ header has no `CDS_position` still loads, with no position.
    v = variant("test_consequence_lowercase_csq_no_exon.vcf")
    with vcf("test_consequence_lowercase_csq_no_exon.vcf") as vcf_file:
        csq_header = parse_csq_header(vcf_file)

    assert "cds_position" not in csq_header

    invalid = Counter()
    _, consequences = process_consequence(v, csq_header, common, invalid)

    assert consequences
    assert all(c["cds_start"] is None and c["cds_end"] is None for c in consequences)
    assert not invalid


# A plain mapping in place of a parsed header: `Consequence` is the one column extraction cannot do without.
_CSQ_FIELDS = {"consequence": 0, "cds_position": 1}


def _csq_record(*cds_positions):
    """A stand-in for a cyvcf2 record with one coding CSQ block per `CDS_position` value."""
    return SimpleNamespace(INFO={"CSQ": ",".join(f"missense_variant|{value}" for value in cds_positions)})


def test_cds_position_of_unknown_shape_is_counted_and_loaded_as_null():
    record = _csq_record("abc", "12", "", "abc")
    invalid = Counter()

    _, consequences = process_consequence(record, _CSQ_FIELDS, common, invalid)

    assert [(c["cds_start"], c["cds_end"]) for c in consequences] == [
        (None, None),
        (12, 12),
        (None, None),
        (None, None),
    ]
    assert invalid == Counter({"abc": 2})


def test_hgvs_values_are_unescaped():
    record = SimpleNamespace(
        INFO={"CSQ": "synonymous_variant|ENSP00000000001.1:p.Ser81%3D|ENST00000000001.1:c.243C>T"}
    )

    _, consequences = process_consequence(record, {"consequence": 0, "hgvsp": 1, "hgvsc": 2}, common)

    assert consequences[0]["hgvsp"] == "ENSP00000000001.1:p.Ser81="
    assert consequences[0]["aa_change"] == "p.Ser81="
    assert consequences[0]["dna_change"] == "c.243C>T"


def test_cds_position_of_unknown_shape_does_not_need_a_counter():
    record = _csq_record("abc")

    _, consequences = process_consequence(record, _CSQ_FIELDS, common)

    assert (consequences[0]["cds_start"], consequences[0]["cds_end"]) == (None, None)


def test_log_invalid_cds_warns_once_per_file(caplog):
    caplog.set_level(logging.INFO, logger="airflow.task")

    log_invalid_cds(Counter({"abc": 3, "?-?": 1}), task_id=1, vcf_filepath="/tmp/merged.vcf.gz")

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "4 consequence rows" in warnings[0].getMessage()
    assert "'abc'" in warnings[0].getMessage()
    assert "/tmp/merged.vcf.gz" in warnings[0].getMessage()


def test_log_invalid_cds_is_quiet_when_every_value_is_known(caplog):
    caplog.set_level(logging.INFO, logger="airflow.task")

    log_invalid_cds(Counter(), task_id=1, vcf_filepath="/tmp/merged.vcf.gz")

    assert not caplog.records
