"""normalize_qc_metrics: port of the backend's former raw-name mapping tests (sequencing_quality_mapping_test.go,
poc/gene-coverage), on the canonical rows."""


import pytest
from normalize_qc_metrics import (
    CANONICAL_KEYS,
    CUSTOM_TABLE_TITLES,
    MOD_QC_CNV,
    PEDIGREE_TITLES,
    SOURCE_DRAGEN,
    SOURCE_PICARD,
    SOURCE_QC_PIPELINE,
    format_float,
    normalize_qc_metrics,
    normalize_sequencing,
    qc_strategy,
)
from parse_multiqc import (
    CNV_METRICS_HEADERS,
    GENERAL_STATUS_HEADERS,
    PEDIGREE_HEADERS,
    SUMMARY_ALIGNMENT_HEADERS,
    SUMMARY_VARIANTS_HEADERS,
    QcMetricRow,
    parse_multiqc_archive,
    split_value,
)
from test_parse_multiqc import _archive, _modules, _tsv

ENRICHMENT_KEYS = [
    "mean_target_coverage",
    "median_target_coverage",
    "fold_80_base_penalty",
    "fold_enrichment",
    "pct_selected_bases",
    "pct_off_bait",
    "zero_cvg_targets_pct",
    "at_dropout",
    "gc_dropout",
    "pct_reads_on_target",
]


def _rows(values: dict[str, dict[str, object]], seq_id=1, source="multiqc") -> list[QcMetricRow]:
    out = []
    for module, metrics in values.items():
        for metric, value in metrics.items():
            vd, vs = split_value(value)
            out.append(QcMetricRow(9, seq_id, None, "S1", module, metric, vd, vs, source))
    return out


def _norm(values, strategy=None, **kw):
    return {r.key: r for r in normalize_sequencing(_rows(values, **kw), strategy)}


def _num(rows, key):
    return rows[key].value_number


def wgs_values():
    return {
        "dragen_map_metrics": {
            "Total input reads": 758135204,
            "Number of duplicate marked reads": 78166326,
            "Number of duplicate marked reads pct": 10.31,
        },
        "dragen_wgs_cov_metrics": {
            "Average alignment coverage over genome": 31.23,
            "PCT of genome with coverage [15x:inf)": 93.25,
            "Uniformity of coverage (PCT > 0.4*mean) over genome": 93.48,
            "Uniformity of coverage (PCT > 0.2*mean) over genome": 94.01,
            "Median chr X coverage (ignore 0x regions) over genome": 32,
        },
        "dragen_ploidy": {"Ploidy estimation": "XX"},
        "dragen_gvcf_metrics": {"Percent Callability": 98.3419},
        "dragen_vc_metrics": {"Percent Callability": "NA", "Percent Autosome Callability": "NA"},
    }


def wes_capture_values(module):
    """Reference values of a real WES DRAGEN report (QLIN, capture coverage metrics)."""
    return {
        module: {
            "Aligned bases": 13463481391,
            "Aligned bases in QC coverage region": 9003719692,
            "Aligned reads": 147548770,
            "Aligned reads in QC coverage region": 116649508,
            "Median autosomal coverage over QC coverage region": 201.0,
            "PCT of QC coverage region with coverage [   1x: inf)": 98.92,
        }
    }


def picard_hs_values():
    """Picard CollectHsMetrics of a WES sample (KAPA HyperExome V2), unchanged: PCT_* as fractions."""
    return {
        "MEAN_TARGET_COVERAGE": 119.01679,
        "MEDIAN_TARGET_COVERAGE": 116,
        "FOLD_80_BASE_PENALTY": 1.451424,
        "FOLD_ENRICHMENT": 48.47986,
        "PCT_SELECTED_BASES": 0.824214,
        "PCT_OFF_BAIT": 0.175786,
        "ZERO_CVG_TARGETS_PCT": 0.007033,
        "AT_DROPOUT": 2.373736,
        "GC_DROPOUT": 0.00394,
        "BAIT_SET": "HyperExomeV2_capture_targets",
    }


def test_canonical_keys_are_the_backend_keys():
    """The backend's display keys (sequencing_quality_mapping.go qcPanels, run panel excepted: clinical), CNV keys
    prefixed cnv_ ("deletions" is a variants key), plus the technical strategy key."""
    assert (
        "strategy",
        *("total_input_reads", "mapped_reads", "unique_reads", "properly_paired_reads", "contamination"),
        *("estimated_read_length", "insert_length_median", "reads_mapq_40", "duplicates_pct"),
        *("mean_coverage", "autosomal_mean_coverage", "autosomal_median_coverage", "mean_median_ratio"),
        *("coverage_15x", "coverage_20x", "coverage_50x", "coverage_100x", "uniformity_02", "uniformity_04"),
        *ENRICHMENT_KEYS,
        *(
            "ploidy_estimation",
            "x_autosomal_ratio",
            "y_autosomal_ratio",
            "median_chrx_coverage",
            "median_chry_coverage",
        ),
        *("total", "snps", "ti_tv_ratio", "het_hom_ratio", "insertions", "deletions", "callability"),
        "autosome_callability",
        *("cnv_passing_amplifications", "cnv_passing_deletions", "cnv_passing", "cnv_amplifications"),
        *("cnv_deletions", "cnv_segments", "cnv_coverage_mad"),
    ) == CANONICAL_KEYS
    assert len(set(CANONICAL_KEYS)) == len(CANONICAL_KEYS)


def test_wgs():
    rows = _norm(wgs_values(), "wgs")
    assert rows["strategy"].value_text == "wgs"
    assert (rows["ploidy_estimation"].value_text, rows["ploidy_estimation"].value_number) == ("XX", None)
    assert _num(rows, "mean_coverage") == 31.23
    assert _num(rows, "coverage_15x") == 93.25
    assert _num(rows, "uniformity_04") == 93.48
    assert _num(rows, "median_chrx_coverage") == 32
    assert "contamination" not in rows and "cnv_passing" not in rows
    # unique reads derived, callability from the gVCF metrics (VC ones are "NA")
    assert _num(rows, "unique_reads") == 758135204 - 78166326
    assert _num(rows, "callability") == 98.3419
    # "NA" -> no row
    assert "autosome_callability" not in rows
    # enrichment: not computed for WGS (genome coverage never used as a capture region)
    assert not set(ENRICHMENT_KEYS) & set(rows)
    assert {r.source for k, r in rows.items() if k != "strategy"} == {SOURCE_DRAGEN}
    assert {r.origin for k, r in rows.items() if k != "strategy"} == {"multiqc"}
    assert rows["strategy"].source is None


def test_wxs_keys_from_coverage_module():
    values = {
        "dragen_qc_region_1_coverage_metrics": {
            "Average alignment coverage over QC coverage region": 120,
            "PCT of QC coverage region with coverage [  15x: inf)": 94,
            "Uniformity of coverage (PCT > 0.4*mean) over QC coverage region": 95,
        },
        # WES runs also have the genome coverage: never used for wxs
        "dragen_wgs_cov_metrics": {"Average alignment coverage over genome": 5},
        "dragen_map_metrics": {"Estimated sample contamination": 0.03},
        MOD_QC_CNV: {"Passing Amplifications": 300, "Passing Deletions": "250", "Coverage MAD": "na"},
        "dragen_cnv_metrics": {"Number of passing amplifications": 1},
    }
    rows = _norm(values)
    assert rows["strategy"].value_text == "wxs"  # from the coverage module
    assert _num(rows, "mean_coverage") == 120.0
    assert _num(rows, "coverage_15x") == 94  # DRAGEN bracket spelling
    assert _num(rows, "uniformity_04") == 95
    assert _num(rows, "contamination") == pytest.approx(3.0)  # fraction -> pct
    assert _num(rows, "contamination") == 0.03 * 100  # the backend's own float product
    # CNV from the QC pipeline table (by title) first
    assert _num(rows, "cnv_passing_amplifications") == 300
    assert _num(rows, "cnv_passing") == 550
    assert rows["cnv_passing"].source == SOURCE_QC_PIPELINE
    assert "cnv_coverage_mad" not in rows
    assert "ploidy_estimation" not in rows


def test_no_metrics():
    assert normalize_sequencing([], "wgs") == []
    assert normalize_qc_metrics([], {1: "wgs"}) == []


def test_qc_strategy():
    assert qc_strategy("wgs", {"dragen_qc_region_1_coverage_metrics"}) == "wgs"
    assert qc_strategy("WXS", ()) == "wxs"
    assert qc_strategy("wes", ()) == "wxs"
    assert qc_strategy("targeted_dna", ()) == "wxs"
    assert qc_strategy(None, {"dragen_target_bed_coverage_metrics"}) == "wxs"
    assert qc_strategy(None, {"dragen_capture_coverage_metrics"}) == "wxs"
    assert qc_strategy("rnaseq", {"dragen_wgs_cov_metrics"}) == "wgs"
    assert qc_strategy(None, ()) == "wgs"


@pytest.mark.parametrize("module", ["dragen_capture_coverage_metrics", "dragen_qc_region_1_coverage_metrics"])
def test_wxs_enrichment_dragen_fallback(module):
    values = wes_capture_values(module)
    values[module]["Average alignment coverage over QC coverage region"] = 187.5
    rows = _norm(values, "wxs")
    assert _num(rows, "mean_target_coverage") == 187.5
    assert _num(rows, "median_target_coverage") == 201.0
    assert _num(rows, "pct_selected_bases") == pytest.approx(66.876, abs=1e-3)
    assert _num(rows, "pct_off_bait") == pytest.approx(33.124, abs=1e-3)
    assert _num(rows, "zero_cvg_targets_pct") == pytest.approx(1.08, abs=1e-9)
    assert _num(rows, "pct_reads_on_target") == pytest.approx(79.058, abs=1e-3)
    for k in ENRICHMENT_KEYS:
        if k in ("fold_80_base_penalty", "fold_enrichment", "at_dropout", "gc_dropout"):
            assert k not in rows, k  # no DRAGEN equivalent, no GC metrics
        else:
            assert rows[k].source == SOURCE_DRAGEN, k


def test_wxs_enrichment_bracket_gc_table_zero_denominator():
    values = wes_capture_values("dragen_capture_coverage_metrics")
    m = values["dragen_capture_coverage_metrics"]
    del m["PCT of QC coverage region with coverage [   1x: inf)"]
    m["PCT of QC coverage region with coverage [1x:inf)"] = 99.5  # MultiQC strips the bracket spaces
    values["dragen-gc-metrics-summary-table"] = {"AT Dropout": 0.58, "GC Dropout": 2.01}
    rows = _norm(values, "wxs")
    assert _num(rows, "zero_cvg_targets_pct") == pytest.approx(0.5, abs=1e-9)
    assert _num(rows, "at_dropout") == 0.58
    assert _num(rows, "gc_dropout") == 2.01
    assert rows["gc_dropout"].source == SOURCE_DRAGEN

    # missing input or zero denominator -> no row
    m["Aligned bases"] = 0
    del m["Aligned reads"]
    rows = _norm(values, "wxs")
    for k in ("pct_selected_bases", "pct_off_bait", "pct_reads_on_target"):
        assert k not in rows, k


def test_wxs_enrichment_picard():
    values = wes_capture_values("dragen_capture_coverage_metrics")
    values["dragen_capture_coverage_metrics"]["Average alignment coverage over QC coverage region"] = 187.5
    values["dragen-gc-metrics-summary-table"] = {"AT Dropout": 0.58, "GC Dropout": 2.01}
    values["multiqc_picard_HsMetrics"] = picard_hs_values()
    rows = _norm(values, "wxs")
    # Picard wins over DRAGEN, PCT_* fractions -> 0-100
    assert _num(rows, "mean_target_coverage") == 119.01679
    assert _num(rows, "median_target_coverage") == 116.0
    assert _num(rows, "fold_80_base_penalty") == 1.451424
    assert _num(rows, "fold_enrichment") == 48.47986
    assert _num(rows, "pct_selected_bases") == pytest.approx(82.4214, abs=1e-9)
    assert _num(rows, "pct_off_bait") == pytest.approx(17.5786, abs=1e-9)
    assert _num(rows, "zero_cvg_targets_pct") == pytest.approx(0.7033, abs=1e-9)
    assert _num(rows, "at_dropout") == 2.373736  # not scaled
    assert _num(rows, "gc_dropout") == 0.00394
    for k in ENRICHMENT_KEYS[:9]:
        assert rows[k].source == SOURCE_PICARD, k
    # no Picard equivalent: still DRAGEN
    assert _num(rows, "pct_reads_on_target") == pytest.approx(79.058, abs=1e-3)
    assert rows["pct_reads_on_target"].source == SOURCE_DRAGEN


def test_wxs_enrichment_mixed():
    values = wes_capture_values("dragen_capture_coverage_metrics")
    hs = picard_hs_values()
    del hs["MEDIAN_TARGET_COVERAGE"], hs["FOLD_80_BASE_PENALTY"]
    hs["PCT_SELECTED_BASES"] = "?"
    hs["FOLD_ENRICHMENT"] = "?"
    values["multiqc_picard_HsMetrics"] = hs
    rows = _norm(values, "wxs")
    # per-key fallback on DRAGEN
    assert (_num(rows, "median_target_coverage"), rows["median_target_coverage"].source) == (201.0, SOURCE_DRAGEN)
    assert _num(rows, "pct_selected_bases") == pytest.approx(66.876, abs=1e-3)
    assert rows["pct_selected_bases"].source == SOURCE_DRAGEN
    # no DRAGEN equivalent: no row
    assert "fold_80_base_penalty" not in rows and "fold_enrichment" not in rows
    # the Picard fields present still win
    assert _num(rows, "pct_off_bait") == pytest.approx(17.5786, abs=1e-9)
    assert rows["pct_off_bait"].source == SOURCE_PICARD
    assert (_num(rows, "mean_target_coverage"), rows["mean_target_coverage"].source) == (119.01679, SOURCE_PICARD)


def test_wgs_ignores_picard():
    values = wgs_values()
    values["multiqc_picard_HsMetrics"] = picard_hs_values()
    rows = _norm(values, "wgs")
    assert not set(ENRICHMENT_KEYS) & set(rows)


def test_text_and_non_finite_values():
    values = {
        "dragen_wgs_cov_metrics": {
            "Mean/Median autosomal coverage ratio over genome": "inf",
            "Average autosomal coverage over genome": "31.5",
        },
        "dragen_ploidy": {"Ploidy estimation": 2.0, "X / Autosomal ratio": "n/a"},
        "dragen_map_metrics": {"Insert length: median": "unknown"},
    }
    rows = _norm(values, "wgs")
    # non-finite: kept as text (JSON has no infinity), never a number
    assert (rows["mean_median_ratio"].value_number, rows["mean_median_ratio"].value_text) == (None, "inf")
    assert _num(rows, "autosomal_mean_coverage") == 31.5  # numeric string
    assert rows["ploidy_estimation"].value_text == "2"  # text key: number formatted like Go's FormatFloat
    assert "x_autosomal_ratio" not in rows
    assert rows["insert_length_median"].value_text == "unknown"
    assert [format_float(x) for x in (2.0, 0.1, 1e22, 1.5e-7)] == ["2", "0.1", "10000000000000000000000", "0.00000015"]


def test_origin_of_merged_sources():
    rows = _rows({"dragen_map_metrics": {"Total input reads": 10}}, source="qc_json") + _rows(
        {"dragen_map_metrics": {"Number of duplicate marked reads": 4}}
    )
    out = {r.key: r for r in normalize_sequencing(rows, "wgs")}
    assert (_num(out, "unique_reads"), out["unique_reads"].origin) == (6, "multiqc,qc_json")


def test_rejects_several_tasks_per_sequencing():
    rows = _rows({"dragen_ploidy": {"Ploidy estimation": "XX"}})
    other = QcMetricRow(9, 1, 5, "S1", "dragen_map_metrics", "Mapped reads", 1.0, None, "multiqc")
    with pytest.raises(ValueError):
        normalize_qc_metrics([*rows, other], {})


# ---------------------------------------------------------------- QC pipeline custom tables

# Titles of quality-control-pipeline 4da44c6, modules/local/multiqc_python/resources/usr/bin/multiqc_report.py
PIPELINE_TITLES = {
    "qc_general_status": [
        "Aln Quality",
        "Coverage",
        "Contamination",
        "Sex Check",
        "Pedigree Validation",
        "Mean Coverage",
    ],
    "qc_summary_alignment": [
        "Yield ≥Q30 (bp)",
        "% Mapped",
        "% Properly Paired",
        "Mean Insert Size",
        "Insert Size SD",
        "Mean Autosome Coverage",
        "% Autosomes ≥15X",
        "Coverage Uniformity (MAD)",
        "Cross-contamination",
        "Total Reads",
        "Mapped Reads",
        "Duplicate Reads",
    ],
    "qc_summary_variants": [
        "SNVs",
        "Het SNVs",
        "Hom SNVs",
        "Insertions",
        "Deletions",
        "Het Indels",
        "Hom Indels",
        "Ti/Tv",
        "Ins/Del",
        "Het/Hom SNV",
        "Het/Hom Indel",
    ],
    "qc_cnv_metrics": [
        "Passing Amplifications",
        "Passing Deletions",
        "Amplifications",
        "Deletions",
        "Segments",
        "Coverage MAD",
    ],
}


def test_custom_table_titles_pinned():
    """A title renamed upstream must be renamed here, consciously."""
    assert {m: list(t) for m, t in CUSTOM_TABLE_TITLES.items()} == PIPELINE_TITLES
    assert PEDIGREE_TITLES == (
        "Sample A",
        "Sample B",
        "Expected Relatedness",
        "Expected Relationship",
        "Relatedness",
        "IBS0",
        "IBS2",
        "Validation",
    )
    assert CUSTOM_TABLE_TITLES["qc_cnv_metrics"] == {
        "Passing Amplifications": "cnv_passing_amplifications",
        "Passing Deletions": "cnv_passing_deletions",
        "Amplifications": "cnv_amplifications",
        "Deletions": "cnv_deletions",
        "Segments": "cnv_segments",
        "Coverage MAD": "cnv_coverage_mad",
    }
    mapped = {k for t in CUSTOM_TABLE_TITLES.values() for k in t.values() if k}
    assert mapped <= set(CANONICAL_KEYS)
    # the headers that recognise a random-name table are pipeline titles
    assert set(PIPELINE_TITLES["qc_general_status"]) >= GENERAL_STATUS_HEADERS
    assert set(PIPELINE_TITLES["qc_summary_alignment"]) >= SUMMARY_ALIGNMENT_HEADERS
    assert set(PIPELINE_TITLES["qc_summary_variants"]) >= SUMMARY_VARIANTS_HEADERS
    assert set(PIPELINE_TITLES["qc_cnv_metrics"]) == CNV_METRICS_HEADERS
    assert set(PEDIGREE_TITLES) == PEDIGREE_HEADERS


CNV_TABLE = _tsv(
    ["Sample", *PIPELINE_TITLES["qc_cnv_metrics"]],
    [["S1", 3, 5, 10, 12, 400, 0.12], ["S2", "na", "na", "na", "na", "na", "na"]],
)


def test_cnv_from_pipeline_table_archive():
    raw = parse_multiqc_archive(
        _archive({**_modules(), "qc-cnv-metrics.txt": CNV_TABLE}), {"S1": 1, "S2": 2}, case_id=9
    )
    rows = {(r.seq_id, r.key): r for r in normalize_qc_metrics(raw.metrics, {1: "wgs", 2: "wgs"})}
    assert [rows[(1, k)].value_number for k in ("cnv_passing_amplifications", "cnv_passing_deletions")] == [3, 5]
    assert rows[(1, "cnv_passing")].value_number == 8
    assert rows[(1, "cnv_segments")].value_number == 400
    assert rows[(1, "cnv_coverage_mad")].value_number == 0.12
    assert (rows[(1, "cnv_passing")].source, rows[(1, "cnv_passing")].origin) == (SOURCE_QC_PIPELINE, "multiqc")
    assert not [k for (s, k) in rows if s == 2 and k.startswith("cnv_")]  # "na" -> no row
    assert raw.table_lookup["qc-cnv-metrics"] == "file:qc-cnv-metrics.txt"
    assert not [s for s in raw.skipped if "unknown column titles" in s]


def test_renamed_title_reported_and_not_normalised():
    renamed = CNV_TABLE.replace("Passing Amplifications", "Passing Amps")
    raw = parse_multiqc_archive(_archive({**_modules(), "qc-cnv-metrics.txt": renamed}), {"S1": 1}, case_id=9)
    assert "custom table 'qc-cnv-metrics' (unknown column titles ['Passing Amps'], not normalised)" in raw.skipped
    assert "custom table 'qc-cnv-metrics' (missing columns ['Passing Amplifications'], loaded anyway)" in raw.skipped
    rows = {r.key: r for r in normalize_qc_metrics(raw.metrics, {1: "wgs"})}
    assert "cnv_passing_amplifications" not in rows and "cnv_passing" not in rows
    assert rows["cnv_passing_deletions"].value_number == 5


def test_cnv_table_found_by_header_on_random_name():
    raw = parse_multiqc_archive(_archive({**_modules(), "table-444.txt": CNV_TABLE}), {"S1": 1}, case_id=9)
    assert raw.table_lookup["qc-cnv-metrics"] == "header:table-444.txt"
    rows = {r.key: r for r in normalize_qc_metrics(raw.metrics, {1: "wgs"})}
    assert rows["cnv_passing"].value_number == 8
