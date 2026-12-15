import json

import pytest

from radiant.tasks.qc_metrics.normalize import (
    CAPTURE_COVERAGE,
    GVCF,
    MAPPING,
    METRICS,
    PICARD_HS,
    PLOIDY,
    SOURCE_DRAGEN,
    SOURCE_PICARD,
    SOURCE_QC_PIPELINE,
    VC,
    WGS_COVERAGE,
    normalize,
    qc_strategy,
)
from radiant.tasks.qc_metrics.parse import parse_metrics_json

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


def _norm(sections: dict[str, dict], strategy: str | None = None) -> dict:
    """Normalise a file holding `sections`, keyed by their JSON path (`dragen_metrics.mapping_metrics`, `pedigree`)."""
    doc = {"schema_version": "1.0", "biosample": {"id": "S1"}}
    for path, values in sections.items():
        group, _, name = path.partition(".")
        if name:
            doc.setdefault(group, {})[name] = values
        else:
            doc[group] = values
    return dict(normalize(parse_metrics_json(json.dumps(doc).encode()).metrics, strategy))


def _num(rows, key):
    return rows[key].number


def wgs_values():
    return {
        MAPPING: {"Total input reads": 758135204, "Number of duplicate marked reads": 78166326},
        WGS_COVERAGE: {
            "Average alignment coverage over genome": 31.23,
            "PCT of genome with coverage [  15x: inf)": 93.25,
            "Uniformity of coverage (PCT > 0.4*mean) over genome": 93.48,
            "Median chr X coverage (ignore 0x regions) over genome": 32,
        },
        PLOIDY: {"Ploidy estimation": "XX"},
        "dragen_metrics.gvcf_metrics": {"Percent Callability": 98.3419},
        "dragen_metrics.vc_metrics": {"Percent Callability": "NA", "Percent Autosome Callability": "NA"},
    }


def wes_capture_values():
    """Reference values of a real WES DRAGEN capture coverage report."""
    return {
        CAPTURE_COVERAGE: {
            "Average alignment coverage over QC coverage region": 187.5,
            "Aligned bases": 13463481391,
            "Aligned bases in QC coverage region": 9003719692,
            "Aligned reads": 147548770,
            "Aligned reads in QC coverage region": 116649508,
            "Median autosomal coverage over QC coverage region": 201.0,
            "PCT of QC coverage region with coverage [   1x: inf)": 98.92,
        }
    }


def picard_hs_values():
    """Picard CollectHsMetrics of a WES sample: PCT_* as fractions."""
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


def test_keys_are_unique():
    keys = [m.key for m in METRICS]
    assert len(set(keys)) == len(keys)


def test_wgs():
    rows = _norm(wgs_values(), "wgs")
    assert rows["strategy"].text == "wgs" and rows["strategy"].source is None
    assert rows["ploidy_estimation"].text == "XX"
    assert _num(rows, "mean_coverage") == 31.23
    assert _num(rows, "coverage_15x") == 93.25
    assert _num(rows, "median_chrx_coverage") == 32
    assert _num(rows, "unique_reads") == 758135204 - 78166326
    assert _num(rows, "duplicates_pct") == pytest.approx(10.31, abs=1e-2)
    # the gVCF callability first; "NA" gives no row
    assert _num(rows, "callability") == 98.3419
    assert "autosome_callability" not in rows
    assert not set(ENRICHMENT_KEYS) & set(rows)
    assert {r.source for k, r in rows.items() if k != "strategy"} == {SOURCE_DRAGEN}


def test_older_dragen_names():
    """Older DRAGEN: no indel totals, other ploidy ratio names, depths right-aligned on 3 characters."""
    rows = _norm(
        {
            WGS_COVERAGE: {
                "PCT of genome with coverage [ 15x: inf)": 91.24,
                "PCT of genome with coverage [100x: inf)": 0.52,
            },
            PLOIDY: {"X median / Autosomal median": 0.49, "Y median / Autosomal median": 0.48},
            VC: {
                "Insertions (Hom)": 158087,
                "Insertions (Het)": 368397,
                "Deletions (Hom)": 155213,
                "Deletions (Het)": 381723,
            },
        },
        "wgs",
    )
    assert (_num(rows, "coverage_15x"), _num(rows, "coverage_100x")) == (91.24, 0.52)
    assert (_num(rows, "x_autosomal_ratio"), _num(rows, "y_autosomal_ratio")) == (0.49, 0.48)
    assert (_num(rows, "insertions"), _num(rows, "deletions")) == (158087 + 368397, 155213 + 381723)
    wxs = _norm({CAPTURE_COVERAGE: {"PCT of QC coverage region with coverage [  1x: inf)": 98.92}}, "wxs")
    assert _num(wxs, "zero_cvg_targets_pct") == pytest.approx(1.08, abs=1e-9)


def test_indel_counts():
    # the total first, then (Hom) + (Het) of one section, the gVCF first; one count alone gives no row
    rows = _norm({VC: {"Insertions": 600000, "Insertions (Hom)": 1, "Insertions (Het)": 2}}, "wgs")
    assert _num(rows, "insertions") == 600000
    rows = _norm(
        {
            GVCF: {"Insertions (Hom)": 10, "Insertions (Het)": 20, "Deletions (Hom)": 5},
            VC: {"Insertions (Hom)": 1, "Insertions (Het)": 2, "Deletions (Het)": 7},
        },
        "wgs",
    )
    assert _num(rows, "insertions") == 30
    assert "deletions" not in rows


def test_a_null_metric_has_no_row():
    rows = _norm({MAPPING: {"Total input reads": None, "Mapped reads": 0}}, "wgs")
    assert "total_input_reads" not in rows
    assert _num(rows, "mapped_reads") == 0


def test_wxs_coverage_contamination_and_cnv():
    rows = _norm(
        {
            CAPTURE_COVERAGE: {"PCT of QC coverage region with coverage [  15x: inf)": 94},
            # WES files also have the genome coverage: never used for wxs
            WGS_COVERAGE: {"Average alignment coverage over genome": 5},
            MAPPING: {"Estimated sample contamination": 0.03},
            "qc_metrics.cnv_metrics": {"cnv_count_passing_amplifications": 300, "cnv_count_passing_deletions": "250"},
            "dragen_metrics.cnv_metrics": {"Number of passing amplifications": 1, "Coverage MAD": 0.12},
        }
    )
    assert rows["strategy"].text == "wxs"  # from the capture coverage
    assert _num(rows, "coverage_15x") == 94
    assert "mean_coverage" not in rows
    assert _num(rows, "contamination") == pytest.approx(3.0)
    # the pipeline's CNV counts first, DRAGEN's as fallback
    assert (_num(rows, "cnv_passing_amplifications"), _num(rows, "cnv_passing")) == (300, 550)
    assert rows["cnv_passing"].source == SOURCE_QC_PIPELINE
    assert (_num(rows, "cnv_coverage_mad"), rows["cnv_coverage_mad"].source) == (0.12, SOURCE_DRAGEN)


def test_the_pipeline_verdicts_are_kept_na_included():
    rows = _norm({"pedigree": {"sex_check": "na", "pedigree_validation": "fail", "inferred_sex": "male"}}, "wgs")
    assert (rows["sex_check"].text, rows["sex_check"].source) == ("na", SOURCE_QC_PIPELINE)
    assert rows["pedigree_validation"].text == "fail"


def test_qc_strategy():
    assert qc_strategy("wgs", {CAPTURE_COVERAGE}) == "wgs"
    assert qc_strategy("WXS", set()) == "wxs"
    assert qc_strategy("wes", set()) == "wxs"
    assert qc_strategy("targeted_dna", set()) == "wxs"
    assert qc_strategy(None, {CAPTURE_COVERAGE}) == "wxs"
    assert qc_strategy("rnaseq", {WGS_COVERAGE}) == "wgs"


def test_wxs_enrichment_dragen_fallback():
    rows = _norm(wes_capture_values(), "wxs")
    assert _num(rows, "mean_target_coverage") == 187.5
    assert _num(rows, "median_target_coverage") == 201.0
    assert _num(rows, "pct_selected_bases") == pytest.approx(66.876, abs=1e-3)
    assert _num(rows, "pct_off_bait") == pytest.approx(33.124, abs=1e-3)
    assert _num(rows, "zero_cvg_targets_pct") == pytest.approx(1.08, abs=1e-9)
    assert _num(rows, "pct_reads_on_target") == pytest.approx(79.058, abs=1e-3)
    # no DRAGEN equivalent
    for k in ("fold_80_base_penalty", "fold_enrichment", "at_dropout", "gc_dropout"):
        assert k not in rows, k


def test_wxs_enrichment_zero_denominator_or_missing_input_gives_no_row():
    values = wes_capture_values()
    values[CAPTURE_COVERAGE]["Aligned bases"] = 0
    del values[CAPTURE_COVERAGE]["Aligned reads"]
    rows = _norm(values, "wxs")
    for k in ("pct_selected_bases", "pct_off_bait", "pct_reads_on_target"):
        assert k not in rows, k


def test_wxs_enrichment_picard_first():
    values = wes_capture_values()
    values[PICARD_HS] = picard_hs_values()
    rows = _norm(values, "wxs")
    assert _num(rows, "mean_target_coverage") == 119.01679
    assert _num(rows, "pct_selected_bases") == pytest.approx(82.4214, abs=1e-9)
    assert _num(rows, "pct_off_bait") == pytest.approx(17.5786, abs=1e-9)
    assert _num(rows, "zero_cvg_targets_pct") == pytest.approx(0.7033, abs=1e-9)
    assert _num(rows, "at_dropout") == 2.373736  # already percentage points
    assert _num(rows, "gc_dropout") == 0.00394
    for k in ENRICHMENT_KEYS[:9]:
        assert rows[k].source == SOURCE_PICARD, k
    assert rows["pct_reads_on_target"].source == SOURCE_DRAGEN


def test_wxs_enrichment_falls_back_per_key():
    values = wes_capture_values()
    hs = picard_hs_values()
    del hs["MEDIAN_TARGET_COVERAGE"], hs["FOLD_80_BASE_PENALTY"]
    hs["PCT_SELECTED_BASES"] = "?"
    values[PICARD_HS] = hs
    rows = _norm(values, "wxs")
    assert (_num(rows, "median_target_coverage"), rows["median_target_coverage"].source) == (201.0, SOURCE_DRAGEN)
    assert rows["pct_selected_bases"].source == SOURCE_DRAGEN
    assert "fold_80_base_penalty" not in rows
    assert rows["pct_off_bait"].source == SOURCE_PICARD


def test_wgs_ignores_picard_hs_metrics():
    values = wgs_values()
    values[PICARD_HS] = picard_hs_values()
    assert not set(ENRICHMENT_KEYS) & set(_norm(values, "wgs"))


def test_text_and_non_finite_values():
    rows = _norm(
        {
            WGS_COVERAGE: {
                "Mean/Median autosomal coverage ratio over genome": "inf",
                "Average autosomal coverage over genome": "31.5",
            },
            PLOIDY: {"Ploidy estimation": 2.0, "X / Autosomal ratio": "n/a"},
            MAPPING: {"Insert length: median": "unknown"},
        },
        "wgs",
    )
    assert (rows["mean_median_ratio"].number, rows["mean_median_ratio"].text) == (None, "inf")
    assert _num(rows, "autosomal_mean_coverage") == 31.5
    assert rows["ploidy_estimation"].text == "2"
    assert "x_autosomal_ratio" not in rows
    assert rows["insert_length_median"].text == "unknown"


def test_no_metrics():
    assert normalize([], "wgs") == []
