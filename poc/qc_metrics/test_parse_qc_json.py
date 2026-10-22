import json
from dataclasses import asdict

import pytest
from load_qc_metrics import build
from parse_multiqc import QcMetricRow, parse_multiqc_archive
from parse_qc_json import (
    MAX_QC_JSON_BYTES,
    SOURCE_QC_JSON,
    QcJsonError,
    merge_metrics,
    normalise_coverage_key,
    parse_qc_json,
    time_to_seconds,
)
from test_parse_multiqc import _archive, _modules


def _doc(sample="S1", **groups):
    return json.dumps({"SamplesQC": [{"SampleLabo": sample, **groups}], "SequencingQC": {"runName": "R1"}}).encode()


def _by_key(rows):
    return {(r.module, r.metric): r for r in rows}



@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("PCT of QC coverage region with coverage [  15x: inf)", "PCT of QC coverage region with coverage [15x:inf)"),
        ("PCT of genome with coverage [ 100x: 500x)", "PCT of genome with coverage [100x:500x)"),
        ("PCT of genome with coverage [1000x:1500x)", "PCT of genome with coverage [1000x:1500x)"),
        (
            "Uniformity of coverage (PCT > 0.4*mean) over  genome ",
            "Uniformity of coverage (PCT > 0.4*mean) over genome",
        ),
        ("Average alignment coverage over QC coverage region", "Average alignment coverage over QC coverage region"),
    ],
)
def test_coverage_key_normalised_like_multiqc(raw, expected):
    assert normalise_coverage_key(raw) == expected



@pytest.mark.parametrize(
    ("raw", "seconds"),
    [("00:01:37.838", 97.84), ("00:00:02.097", 2.1), ("00:09:37.506", 577.51), ("01:02:03.005", 3723.01), ("x", None)],
)
def test_time_to_seconds(raw, seconds):
    assert time_to_seconds(raw) == seconds


def test_time_metrics_in_seconds():
    result = parse_qc_json(_doc(DRAGEN_time_metrics={"Total runtime": "soon"}), {"S1": 1}, case_id=1)
    assert not result.metrics
    assert "dragen_time_metrics.S1.Total runtime (not a HH:MM:SS duration)" in result.skipped


def test_duplicate_pct_derived():
    doc = _doc(DRAGEN_mapping_metrics={"Number of duplicate marked reads": 5, "Total input reads": 0})
    keys = _by_key(parse_qc_json(doc, {"S1": 1}, case_id=1).metrics)
    assert ("dragen_map_metrics", "Number of duplicate marked reads pct") not in keys  # no division by 0



def test_sequencing_qc_not_loaded():
    result = parse_qc_json(_doc(DRAGEN_ploidy_estimation_metrics={"Ploidy estimation": "XY"}), {"S1": 7}, case_id=3)
    assert "SequencingQC (run info, taken from the clinical sequencing_experiment)" in result.skipped
    assert not [r for r in result.metrics if r.metric in ("runName", "flowcell", "captureKit")]


def test_rows_carry_mapping_and_source():
    doc = _doc(DRAGEN_ploidy_estimation_metrics={"Ploidy estimation": "XY", "Coverage skewness": 0.1})
    result = parse_qc_json(doc, {"S1": 7}, case_id=3, task_id=11)
    assert {(r.case_id, r.seq_id, r.task_id, r.sample_name, r.source) for r in result.metrics} == {
        (3, 7, 11, "S1", SOURCE_QC_JSON)
    }
    unmapped = parse_qc_json(doc, {"other": 1}, case_id=3)
    assert not unmapped.metrics and unmapped.unmapped_samples == {"S1"}


def test_rejects_bad_files():
    with pytest.raises(QcJsonError):
        parse_qc_json(b"{", {}, case_id=1)
    with pytest.raises(QcJsonError):
        parse_qc_json(b'{"other": 1}', {}, case_id=1)
    with pytest.raises(QcJsonError):
        parse_qc_json(b" " * (MAX_QC_JSON_BYTES + 1), {}, case_id=1)
    with pytest.raises(QcJsonError):  # file of another sample than announced
        parse_qc_json(_doc(), {"S1": 7}, case_id=3, expected_sample="S2")


def test_unknown_group_and_non_scalar_reported():
    doc = _doc(Other_metrics={"a": 1}, DRAGEN_ploidy_estimation_metrics={"Ploidy estimation": "XX", "hist": [1, 2]})
    result = parse_qc_json(doc, {"S1": 1}, case_id=1)
    assert [r.metric for r in result.metrics] == ["Ploidy estimation"]
    assert "Other_metrics (unknown group)" in result.skipped
    assert "dragen_ploidy.S1.hist (non-scalar)" in result.skipped


def _row(module, metric, value, source, seq_id=1, task_id=None):
    return QcMetricRow(1, seq_id, task_id, "S1", module, metric, value, None, source)


def test_merge_json_wins_multiqc_fills():
    json_rows = [_row("dragen_ploidy", "Ploidy estimation", 1.0, "qc_json")]
    multiqc_rows = [
        _row("dragen_ploidy", "Ploidy estimation", 2.0, "multiqc"),
        _row("multiqc_somalier", "sex", 2.0, "multiqc"),
        _row("dragen_ploidy", "Ploidy estimation", 3.0, "multiqc", seq_id=2),
    ]
    merged = {(r.seq_id, r.module, r.metric): r for r in merge_metrics(json_rows, multiqc_rows)}
    assert len(merged) == 3
    assert (
        merged[(1, "dragen_ploidy", "Ploidy estimation")].value_double,
        merged[(1, "dragen_ploidy", "Ploidy estimation")].source,
    ) == (1.0, "qc_json")
    assert merged[(1, "multiqc_somalier", "sex")].source == "multiqc"
    assert merged[(2, "dragen_ploidy", "Ploidy estimation")].value_double == 3.0


def test_merge_rejects_mixed_task_ids():
    with pytest.raises(ValueError):
        merge_metrics([_row("m", "a", 1.0, "qc_json", task_id=None)], [_row("m", "b", 1.0, "multiqc", task_id=5)])


class _Args:
    def __init__(self, archive=None, qc_json=(), mapping="S1=1,S2=2", case_id=9, task_id=None):
        self.archive, self.qc_json, self.mapping, self.case_id, self.task_id = (
            archive,
            list(qc_json),
            mapping,
            case_id,
            task_id,
        )


def test_cli_archive_and_json(tmp_path):
    archive = tmp_path / "a.zip"
    archive.write_bytes(_archive(_modules()))
    qc = tmp_path / "S1.json"
    qc.write_bytes(_doc(DRAGEN_ploidy_estimation_metrics={"Ploidy estimation": "XY", "Coverage skewness": 0.1}))
    metrics, relatedness = build(_Args(archive=str(archive), qc_json=[("S1", str(qc))]))
    rows = {(r.seq_id, r.module, r.metric): r for r in metrics}
    # same key: the JSON wins; MultiQC fills the rest (somalier, the S2 ploidy, S1's other ploidy keys)
    assert (
        rows[(1, "dragen_ploidy", "Ploidy estimation")].value_string,
        rows[(1, "dragen_ploidy", "Ploidy estimation")].source,
    ) == ("XY", "qc_json")
    assert rows[(1, "dragen_ploidy", "Coverage skewness")].source == "qc_json"
    assert rows[(1, "dragen_ploidy", "X / Autosomal ratio")].source == "multiqc"
    assert rows[(1, "multiqc_somalier", "sex")].source == "multiqc"
    assert rows[(2, "dragen_ploidy", "Ploidy estimation")].value_string == "XY"
    assert rows[(2, "dragen_ploidy", "Ploidy estimation")].source == "multiqc"
    assert len(rows) == len(metrics)


def test_cli_json_only(tmp_path):
    doc = _doc(DRAGEN_ploidy_estimation_metrics={"Ploidy estimation": "XY", "Coverage skewness": 0.1})
    qc = tmp_path / "S1.json"
    qc.write_bytes(doc)
    metrics, relatedness = build(_Args(qc_json=[("S1", str(qc))], mapping="S1=7"))
    assert relatedness == []
    assert {r.source for r in metrics} == {SOURCE_QC_JSON}
    assert len(metrics) == len(parse_qc_json(doc, {"S1": 7}, case_id=9).metrics)


def test_cli_without_json_is_the_multiqc_parser(tmp_path):
    data = _archive(_modules())
    archive = tmp_path / "a.zip"
    archive.write_bytes(data)
    metrics, relatedness = build(_Args(archive=str(archive)))
    expected = parse_multiqc_archive(data, {"S1": 1, "S2": 2}, case_id=9)
    assert [asdict(r) for r in metrics] == [asdict(r) for r in expected.metrics]
    assert {r.source for r in metrics} == {"multiqc"}
    assert relatedness == expected.relatedness
