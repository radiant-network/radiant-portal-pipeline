import io
import json
import zipfile

import pytest
from parse_multiqc import (
    CNV_METRICS_MODULE,
    GENERAL_STATUS_MODULE,
    MultiQCArchiveError,
    _is_module_file,
    parse_multiqc_archive,
)

MAPPING = {"S1": 1, "S2": 2}


def _tsv(columns, rows):
    """A MultiQC data file: tab-separated, header first."""
    return "\n".join("\t".join(str(c) for c in line) for line in [columns, *rows]) + "\n"


STATUS = _tsv(
    ["Sample", "Aln Quality", "Coverage", "Contamination", "Sex Check", "Pedigree Validation", "Mean Coverage"],
    [["S1", "pass", "pass", "na", "pass", "pass", 32.35], ["S2", "pass", "fail", "na", "pass", "pass", 20.1]],
)
PEDIGREE = _tsv(
    [
        "Sample",
        "Sample A",
        "Sample B",
        "Expected Relatedness",
        "Expected Relationship",
        "Relatedness",
        "IBS0",
        "IBS2",
        "Validation",
    ],
    [
        ["S1 | S2 [0]", "S1", "S2", 0.5, "Parent-child", 0.495, 0.0, 10118.0, "pass"],
        ["S1 | OTHER [1]", "S1", "OTHER", -1.0, "Unrelated", -0.02, 1442.0, 7609.0, "pass"],
    ],
)
CNV_COLS = [  # titles of the QC pipeline's CNV table (quality-control-pipeline 4da44c6 CNV_HEADERS)
    "Passing Amplifications",
    "Passing Deletions",
    "Amplifications",
    "Deletions",
    "Segments",
    "Coverage MAD",
]
CNV = _tsv(["Sample", *CNV_COLS], [["S1", 3, 5, 10, 12, 400, 0.12], ["S2", "na", "na", "na", "na", "na", "na"]])
TRIMMER = {"Total input reads": 10, "Total trimmed reads": 0.0, "Average input read length": 150}


def _modules():
    return {
        "dragen_ploidy.txt": _tsv(
            ["Sample", "Ploidy estimation", "X / Autosomal ratio", "Y / Autosomal ratio"],
            [["S1", "XX", 0.97, ""], ["S2", "XY", 0.5, 0.49], ["OTHER", "XY", 0.5, 0.5]],
        ),
        "dragen_trimmer_metrics.txt": _tsv(["Sample", "TRIMMER STATISTICS"], [["S1", repr(TRIMMER)]]),
        "multiqc_somalier.txt": _tsv(
            ["Sample", "sex", "original_pedigree_sex", "relatedness"],
            [["S1", 2.0, "female", ""], ["S1*S2", "", "", 0.5], ["S2", 1.0, "male", ""]],
        ),
        # not in the allowlist: never read
        "dragen_frag_len.txt": _tsv(["Sample", "34", "35"], [["S1", 5, 6]]),
        "multiqc_general_stats.txt": _tsv(["Sample", "x"], [["S1", 1]]),
    }


def _archive(files: dict[str, str], prefix="CA1_multiqc_report_data/", version: str | None = "1.32") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, text in files.items():
            zf.writestr(prefix + name, text)
        if version is not None:
            zf.writestr(prefix + "multiqc_data.json", json.dumps({"config_version": version, "report_plot_data": {}}))
    return buf.getvalue()


@pytest.fixture
def random_names():
    """Current archives: the pipeline tables under random names, swapped on purpose (recognition uses headers)."""
    return {
        **_modules(),
        "table-111.txt": PEDIGREE,
        "table-222.txt": STATUS,
        "table-333.txt": _tsv(["Sample", "Something else"], [["S1", 1]]),
    }


@pytest.fixture
def fixed_names():
    """BIOINFO-243/244 archives: the tables under their fixed names, plus CNV and gene coverage."""
    return {
        **_modules(),
        "qc-pedigree.txt": PEDIGREE,
        "qc-general-status.txt": STATUS,
        "qc-cnv-metrics.txt": CNV,
        "qc-gene-coverage.txt": _tsv(["Sample", "Gene", "Mean Coverage"], [["S1", "BRCA1", 30]]),
    }


def _by_key(result):
    return {(r.seq_id, r.module, r.metric): r for r in result.metrics}


def test_module_files_numeric_and_string_values(random_names):
    result = parse_multiqc_archive(_archive(random_names), MAPPING, case_id=9, task_id=None)
    rows = _by_key(result)

    ploidy = rows[(1, "dragen_ploidy", "Ploidy estimation")]
    assert (ploidy.value_double, ploidy.value_string, ploidy.sample_name, ploidy.case_id) == (None, "XX", "S1", 9)
    ratio = rows[(2, "dragen_ploidy", "X / Autosomal ratio")]
    assert (ratio.value_double, ratio.value_string) == (0.5, None)
    # empty cell: no row
    assert (1, "dragen_ploidy", "Y / Autosomal ratio") not in rows
    assert rows[(2, "dragen_ploidy", "Y / Autosomal ratio")].value_double == 0.49
    assert result.unmapped_samples >= {"OTHER"}
    assert result.multiqc_version == "1.32"
    # files outside the allowlist are not read
    assert not [r for r in result.metrics if r.module in ("dragen_frag_len", "multiqc_general_stats")]


def test_trimmer_nested_column_flattened(random_names):
    result = parse_multiqc_archive(_archive(random_names), MAPPING, case_id=9)
    trimmer = {r.metric: r.value_double for r in result.metrics if r.module == "dragen_trimmer_metrics"}
    assert trimmer == {"Total input reads": 10.0, "Total trimmed reads": 0.0, "Average input read length": 150.0}


def test_trimmer_unparseable_nested_column_reported(random_names):
    random_names["dragen_trimmer_metrics.txt"] = _tsv(
        ["Sample", "TRIMMER STATISTICS"], [["S1", "{'a': __import__('os')}"]]
    )
    result = parse_multiqc_archive(_archive(random_names), MAPPING, case_id=9)
    assert not [r for r in result.metrics if r.module == "dragen_trimmer_metrics"]
    assert "dragen_trimmer_metrics.S1.TRIMMER STATISTICS (unparseable nested value)" in result.skipped


def test_somalier_pairs_excluded(random_names):
    result = parse_multiqc_archive(_archive(random_names), MAPPING, case_id=9)
    rows = _by_key(result)
    assert rows[(1, "multiqc_somalier", "sex")].value_double == 2.0
    assert rows[(2, "multiqc_somalier", "original_pedigree_sex")].value_string == "male"
    assert not [r for r in result.metrics if "*" in r.sample_name]
    assert not [r for r in result.metrics if r.module == "multiqc_somalier" and r.metric == "relatedness"]


def test_tables_found_by_header_on_random_names(random_names):
    result = parse_multiqc_archive(_archive(random_names), MAPPING, case_id=9)
    rows = _by_key(result)

    assert result.table_lookup == {
        "qc-general-status": "header:table-222.txt",
        "qc-pedigree": "header:table-111.txt",
    }
    assert rows[(2, GENERAL_STATUS_MODULE, "Coverage")].value_string == "fail"
    assert rows[(1, GENERAL_STATUS_MODULE, "Mean Coverage")].value_double == 32.35
    assert len([r for r in result.metrics if r.module == GENERAL_STATUS_MODULE]) == 12
    assert not [r for r in result.metrics if r.metric == "Something else"]
    assert not [s for s in result.skipped if s.startswith("custom table")]


def test_pedigree_pairs_from_sample_columns(random_names):
    result = parse_multiqc_archive(_archive(random_names), MAPPING, case_id=9)
    # the pair with an unmapped sample is dropped and the sample reported
    assert len(result.relatedness) == 1
    pair = result.relatedness[0]
    assert (pair.seq_id_a, pair.seq_id_b, pair.sample_a, pair.sample_b) == (1, 2, "S1", "S2")
    assert (pair.expected_relatedness, pair.expected_relationship, pair.relatedness) == (0.5, "Parent-child", 0.495)
    assert (pair.ibs0, pair.ibs2, pair.validation) == (0.0, 10118.0, "pass")
    assert "OTHER" in result.unmapped_samples


def test_tables_found_by_fixed_name(fixed_names):
    result = parse_multiqc_archive(_archive(fixed_names), MAPPING, case_id=9)
    rows = _by_key(result)

    assert result.table_lookup == {
        "qc-general-status": "file:qc-general-status.txt",
        "qc-pedigree": "file:qc-pedigree.txt",
        "qc-cnv-metrics": "file:qc-cnv-metrics.txt",
    }
    assert rows[(2, GENERAL_STATUS_MODULE, "Coverage")].value_string == "fail"
    assert len([r for r in result.metrics if r.module == GENERAL_STATUS_MODULE]) == 12
    assert len(result.relatedness) == 1 and result.relatedness[0].validation == "pass"
    # gene coverage: ignored, reported, never matched by headers ("Mean Coverage")
    assert rows[(1, GENERAL_STATUS_MODULE, "Mean Coverage")].value_double == 32.35
    assert not [r for r in result.metrics if r.value_double == 30]
    assert "custom table 'qc-gene-coverage' (loaded from the gene coverage files)" in result.skipped


def test_fixed_name_wins_over_random_copy(fixed_names):
    # a random-name copy of the status table with other values: must not be loaded
    fixed_names["table-999.txt"] = STATUS.replace("fail", "decoy")
    result = parse_multiqc_archive(_archive(fixed_names), MAPPING, case_id=9)
    assert result.table_lookup["qc-general-status"] == "file:qc-general-status.txt"
    assert _by_key(result)[(2, GENERAL_STATUS_MODULE, "Coverage")].value_string == "fail"
    assert not [r for r in result.metrics if r.value_string == "decoy"]


def test_cnv_metrics_table_with_na(fixed_names):
    result = parse_multiqc_archive(_archive(fixed_names), MAPPING, case_id=9)
    cnv = {(r.seq_id, r.metric): r for r in result.metrics if r.module == CNV_METRICS_MODULE}

    assert len(cnv) == 12
    assert {m for _, m in cnv} == set(CNV_COLS)
    passing = cnv[(1, "Passing Amplifications")]
    assert (passing.value_double, passing.value_string) == (3.0, None)
    assert cnv[(1, "Coverage MAD")].value_double == 0.12
    absent = cnv[(2, "Segments")]
    assert (absent.value_double, absent.value_string) == (None, "na")


def test_missing_json_is_ok(random_names):
    result = parse_multiqc_archive(_archive(random_names, prefix="", version=None), MAPPING, case_id=9)
    assert result.multiqc_version is None
    assert len(result.relatedness) == 1
    assert _by_key(result)[(1, "dragen_ploidy", "Ploidy estimation")].value_string == "XX"


def test_missing_required_table_reported():
    result = parse_multiqc_archive(_archive(_modules()), MAPPING, case_id=9)
    assert "custom table 'qc-general-status' not found" in result.skipped
    assert "custom table 'qc-pedigree' not found" in result.skipped


def test_unique_primary_key(fixed_names):
    result = parse_multiqc_archive(_archive(fixed_names), MAPPING, case_id=9)
    keys = [(r.seq_id, r.module, r.metric) for r in result.metrics]
    assert len(keys) == len(set(keys))


def test_rejects_bad_archives():
    with pytest.raises(MultiQCArchiveError):
        parse_multiqc_archive(b"not a zip", MAPPING, case_id=9)
    with pytest.raises(MultiQCArchiveError):  # nothing usable
        parse_multiqc_archive(_archive({"other.txt": "x\n"}), MAPPING, case_id=9)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:  # the same module file twice
        zf.writestr("a/dragen_ploidy.txt", _modules()["dragen_ploidy.txt"])
        zf.writestr("b/dragen_ploidy.txt", _modules()["dragen_ploidy.txt"])
    with pytest.raises(MultiQCArchiveError):
        parse_multiqc_archive(buf.getvalue(), MAPPING, case_id=9)


def test_module_file_names():
    for stem in (
        "dragen_wgs_cov_metrics",
        "dragen_qc_region_1_coverage_metrics",
        "dragen_target_bed_coverage_metrics",
        "dragen_capture_coverage_metrics",
        "dragen-gc-metrics-summary-table",
        "multiqc_picard_HsMetrics",
    ):
        assert _is_module_file(stem), stem
    for stem in (
        "dragen_coverage_per_contig",
        "dragen_cumulative_coverage_hist",
        "dragen-cov-metrics-own-section-wgs-table",
        "multiqc_picard_AlignmentSummaryMetrics",
    ):
        assert not _is_module_file(stem), stem


# Real CollectHsMetrics values (a WES sample, Roche KAPA HyperExome V2) as MultiQC's picard module writes them:
# "Sample" first, then the file's columns unchanged (fractions stay 0-1); the empty SAMPLE/LIBRARY/READ_GROUP cells
# are dropped.
HSMETRICS_COLUMNS = [
    "BAIT_SET",
    "BAIT_TERRITORY",
    "BAIT_DESIGN_EFFICIENCY",
    "ON_BAIT_BASES",
    "NEAR_BAIT_BASES",
    "OFF_BAIT_BASES",
    "PCT_SELECTED_BASES",
    "PCT_OFF_BAIT",
    "ON_BAIT_VS_SELECTED",
    "MEAN_BAIT_COVERAGE",
    "PCT_USABLE_BASES_ON_BAIT",
    "PCT_USABLE_BASES_ON_TARGET",
    "FOLD_ENRICHMENT",
    "HS_LIBRARY_SIZE",
    "HS_PENALTY_10X",
    "HS_PENALTY_20X",
    "HS_PENALTY_30X",
    "HS_PENALTY_40X",
    "HS_PENALTY_50X",
    "HS_PENALTY_100X",
    "TARGET_TERRITORY",
    "GENOME_SIZE",
    "TOTAL_READS",
    "PF_READS",
    "PF_BASES",
    "PF_UNIQUE_READS",
    "PF_UQ_READS_ALIGNED",
    "PF_BASES_ALIGNED",
    "PF_UQ_BASES_ALIGNED",
    "ON_TARGET_BASES",
    "PCT_PF_READS",
    "PCT_PF_UQ_READS",
    "PCT_PF_UQ_READS_ALIGNED",
    "MEAN_TARGET_COVERAGE",
    "MEDIAN_TARGET_COVERAGE",
    "MAX_TARGET_COVERAGE",
    "MIN_TARGET_COVERAGE",
    "ZERO_CVG_TARGETS_PCT",
    "PCT_EXC_DUPE",
    "PCT_EXC_ADAPTER",
    "PCT_EXC_MAPQ",
    "PCT_EXC_BASEQ",
    "PCT_EXC_OVERLAP",
    "PCT_EXC_OFF_TARGET",
    "FOLD_80_BASE_PENALTY",
    "PCT_TARGET_BASES_1X",
    "PCT_TARGET_BASES_2X",
    "PCT_TARGET_BASES_10X",
    "PCT_TARGET_BASES_20X",
    "PCT_TARGET_BASES_30X",
    "PCT_TARGET_BASES_40X",
    "PCT_TARGET_BASES_50X",
    "PCT_TARGET_BASES_100X",
    "AT_DROPOUT",
    "GC_DROPOUT",
    "HET_SNP_SENSITIVITY",
    "HET_SNP_Q",
    "SAMPLE",
    "LIBRARY",
    "READ_GROUP",
]
HSMETRICS_VALUES = [
    "HyperExomeV2_capture_targets",
    "43181552",
    "0.867924",
    "9029224296",
    "2408216009",
    "2439340505",
    "0.824214",
    "0.175786",
    "0.789444",
    "209.099115",
    "0.586615",
    "0.289795",
    "48.47986",
    "210589223",
    "3.943213",
    "4.005864",
    "4.074482",
    "4.149067",
    "4.222458",
    "4.652066",
    "37478316",
    "3217346917",
    "152396938",
    "152396938",
    "15392090738",
    "130986516",
    "129619441",
    "13876780810",
    "11934448481",
    "4460548848",
    "1",
    "0.859509",
    "0.989563",
    "119.01679",
    "116",
    "1538",
    "0",
    "0.007033",
    "0.13997",
    "0",
    "0.048253",
    "0.003738",
    "0.244481",
    "0.242135",
    "1.451424",
    "0.990023",
    "0.988122",
    "0.98321",
    "0.979259",
    "0.974544",
    "0.966098",
    "0.949646",
    "0.651589",
    "2.373736",
    "0.00394",
    "0.988255",
    "19",
    "",
    "",
    "",
]


def test_picard_hsmetrics_loaded_unscaled(fixed_names):
    files = {
        **fixed_names,
        "multiqc_picard_HsMetrics.txt": _tsv(["Sample", *HSMETRICS_COLUMNS], [["S1", *HSMETRICS_VALUES]]),
    }
    rows = _by_key(parse_multiqc_archive(_archive(files), MAPPING, case_id=9))
    hs = {m: r for (seq, mod, m), r in rows.items() if seq == 1 and mod == "multiqc_picard_HsMetrics"}
    assert hs["PCT_SELECTED_BASES"].value_double == 0.824214
    assert hs["PCT_OFF_BAIT"].value_double == 0.175786
    assert hs["ZERO_CVG_TARGETS_PCT"].value_double == 0.007033
    assert hs["MEAN_TARGET_COVERAGE"].value_double == 119.01679
    assert hs["MEDIAN_TARGET_COVERAGE"].value_double == 116.0
    assert hs["FOLD_80_BASE_PENALTY"].value_double == 1.451424
    assert hs["FOLD_ENRICHMENT"].value_double == 48.47986
    assert (hs["AT_DROPOUT"].value_double, hs["GC_DROPOUT"].value_double) == (2.373736, 0.00394)
    assert hs["BAIT_SET"].value_string == "HyperExomeV2_capture_targets"
    assert not {"SAMPLE", "LIBRARY", "READ_GROUP"} & set(hs)


# A dragen_gvcf_metrics / dragen_vc_metrics row as MultiQC 1.35 writes it: Insertions / Deletions = (Hom) + (Het)
# (haploid dropped), Indels and the pct derived from them. S1 = the CA1225 NA12891 gvcf row (male, Hap > 0).
INDEL_COLUMNS = [
    "Sample",
    "Total",
    "Insertions",
    "Insertions pct",
    "Insertions (Hap)",
    "Insertions (Hom)",
    "Insertions (Het)",
    "Deletions",
    "Deletions pct",
    "Deletions (Hap)",
    "Deletions (Hom)",
    "Deletions (Het)",
    "Indels",
    "Indels pct",
]
NA12891_GVCF = [
    5028739,
    456593,
    9.079671862071187,
    11263,
    164076,
    292517,
    458854,
    9.124633431959781,
    12350,
    169463,
    289391,
    915447,
    18.204305294030966,
]


def _indel_rows(module, rows, columns=INDEL_COLUMNS):
    files = {f"{module}.txt": _tsv(columns, rows), "dragen_ploidy.txt": _modules()["dragen_ploidy.txt"]}
    return _by_key(parse_multiqc_archive(_archive(files), MAPPING, case_id=9))


@pytest.mark.parametrize("module", ["dragen_gvcf_metrics", "dragen_vc_metrics"])
def test_dragen_indel_totals_restored_with_hap(module):
    rows = _indel_rows(module, [["S1", *NA12891_GVCF]])
    v = {m: r.value_double for (s, mod, m), r in rows.items() if s == 1 and mod == module}
    assert v["Insertions"] == 11263 + 164076 + 292517 == 467856
    assert v["Deletions"] == 12350 + 169463 + 289391 == 471204
    assert v["Indels"] == 467856 + 471204
    assert v["Insertions pct"] == pytest.approx(467856 / 5028739 * 100)
    assert v["Deletions pct"] == pytest.approx(471204 / 5028739 * 100)
    assert v["Indels pct"] == pytest.approx((467856 + 471204) / 5028739 * 100)
    assert v["Insertions (Hom)"] == 164076  # the parts are unchanged


def test_dragen_indel_totals_unchanged_without_hap():
    cols = [c for c in INDEL_COLUMNS if "(Hap)" not in c]
    values = [x for c, x in zip(INDEL_COLUMNS[1:], NA12891_GVCF, strict=True) if "(Hap)" not in c]
    rows = _indel_rows("dragen_gvcf_metrics", [["S1", *values], ["S2", *values[:2], "NA", *values[3:]]], cols)
    for seq in (1, 2):
        assert rows[(seq, "dragen_gvcf_metrics", "Insertions")].value_double == 456593
        assert rows[(seq, "dragen_gvcf_metrics", "Indels")].value_double == 915447
    # (Hap) non-numeric: left as MultiQC wrote it
    hap_na = [*NA12891_GVCF[:2], NA12891_GVCF[2], "NA", *NA12891_GVCF[4:]]
    rows = _indel_rows("dragen_gvcf_metrics", [["S1", *hap_na]])
    assert rows[(1, "dragen_gvcf_metrics", "Insertions")].value_double == 456593
    assert rows[(1, "dragen_gvcf_metrics", "Insertions pct")].value_double == 9.079671862071187
    # Deletions (Hap) still numeric: Deletions restored, Indels recomputed from both totals
    assert rows[(1, "dragen_gvcf_metrics", "Deletions")].value_double == 471204
    assert rows[(1, "dragen_gvcf_metrics", "Indels")].value_double == 456593 + 471204


def test_dragen_indel_totals_only_existing_keys():
    cols = ["Sample", "Total", "Insertions", "Insertions (Hap)", "Insertions (Hom)", "Insertions (Het)"]
    rows = _indel_rows("dragen_vc_metrics", [["S1", 100, 5, 1, 2, 3]], cols)
    assert rows[(1, "dragen_vc_metrics", "Insertions")].value_double == 6
    assert {m for (_, mod, m) in rows if mod == "dragen_vc_metrics"} == set(cols[1:])
