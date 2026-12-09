import json

import pytest

from radiant.tasks.qc_metrics.parse import QcMetricsFileError, RawMetric, parse_metrics_json


def _file(**overrides) -> bytes:
    doc = {
        "schema_version": "1.0",
        "biosample": {"id": "S1"},
        "qc_metrics": {"aln_metrics": {"pct_reads_mapped": 99.2, "cross_contamination_rate": None}},
        "pedigree": {
            "sex_check": "pass",
            "relatedness": [{"sample_b": "S2", "relatedness": 0.49, "verdict": "pass"}],
        },
        "dragen_metrics": {"mapping_metrics": {"Total input reads": 812345678}},
        "picard_metrics": {"HsMetrics": {"BAIT_SET": "kit", "PCT_OFF_BAIT": 0.17}},
    }
    return json.dumps({**doc, **overrides}).encode()


def test_every_value_is_a_row_under_its_json_path():
    parsed = parse_metrics_json(_file())
    assert parsed.aliquot == "S1"
    assert parsed.metrics == [
        RawMetric("qc_metrics.aln_metrics", "pct_reads_mapped", 99.2, None),
        RawMetric("qc_metrics.aln_metrics", "cross_contamination_rate", None, None),
        RawMetric("dragen_metrics.mapping_metrics", "Total input reads", 812345678.0, None),
        RawMetric("picard_metrics.HsMetrics", "BAIT_SET", None, "kit"),
        RawMetric("picard_metrics.HsMetrics", "PCT_OFF_BAIT", 0.17, None),
        RawMetric("pedigree", "sex_check", None, "pass"),
    ]
    assert parsed.relatedness == [{"sample_b": "S2", "relatedness": 0.49, "verdict": "pass"}]


def test_values_that_are_not_finite_numbers_are_kept_as_text():
    content = (
        b'{"schema_version": "1.2", "biosample": {"id": "S1"},'
        b' "qc_metrics": {"x": {"inf": Infinity, "b": true, "l": [1]}}}'
    )
    assert parse_metrics_json(content).metrics == [
        RawMetric("qc_metrics.x", "inf", None, "Infinity"),
        RawMetric("qc_metrics.x", "b", None, "true"),
        RawMetric("qc_metrics.x", "l", None, "[1]"),
    ]


@pytest.mark.parametrize(
    "content, error",
    [
        (b"not json", "not a JSON file"),
        (b"[]", "not a JSON object"),
        (json.dumps({"biosample": {"id": "S1"}}).encode(), "schema_version None"),
        (_file(schema_version="2.0"), "schema_version '2.0'"),
        (_file(biosample={}), "no biosample.id"),
        (_file(dragen_metrics=[]), "`dragen_metrics` is not an object"),
        (_file(pedigree={"relatedness": "S2"}), "`pedigree.relatedness`"),
        (_file(picard_metrics={"HsMetrics": {"BAIT_SET": "x" * 1025}}), "longer than its column"),
        (_file(picard_metrics={"HsMetrics": {"x" * 513: 1}}), "longer than its column"),
    ],
)
def test_a_file_that_cannot_be_loaded_says_why(content, error):
    with pytest.raises(QcMetricsFileError, match=error):
        parse_metrics_json(content)
