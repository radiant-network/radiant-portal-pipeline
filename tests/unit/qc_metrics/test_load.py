import io
import json
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from radiant.tasks.qc_metrics.load import (
    QcMetricsLoadError,
    build_rows,
    raise_qc_metrics_errors,
    read_file,
)
from radiant.tasks.qc_metrics.parse import QcMetricsFileError

MEMBERS = {
    aliquot: {"task_id": 501, "case_id": 1, "seq_id": seq_id, "aliquot": aliquot, "strategy": "wgs"}
    for aliquot, seq_id in (("S11", 11), ("S12", 12), ("S13", 13))
}


def _file(aliquot: str, partners: list[str]) -> bytes:
    pairs = [
        {
            "sample_b": p,
            "expected_relationship": "Parent-child",
            "expected_relatedness": 0.5,
            "relatedness": 0.49,
            "ibs0": 12,
            "ibs2": 5310.0,
            "verdict": "pass",
        }
        for p in partners
    ]
    return json.dumps(
        {
            "schema_version": "1.0",
            "biosample": {"id": aliquot},
            "qc_metrics": {"aln_metrics": {"cross_contamination_rate": None}},
            "pedigree": {"sex_check": "pass", "relatedness": pairs},
        }
    ).encode()


def test_a_file_goes_to_the_member_named_by_its_biosample_id():
    member, raw, canonical, pairs, outside = build_rows(_file("S12", []), MEMBERS)
    assert member["seq_id"] == 12
    assert raw == [
        (501, 12, "qc_metrics.aln_metrics", "cross_contamination_rate", 1, None, None),
        (501, 12, "pedigree", "sex_check", 1, None, "pass"),
    ]
    assert canonical == [
        (501, 12, "strategy", 1, None, "wgs", None),
        (501, 12, "sex_check", 1, None, "pass", "qc_pipeline"),
    ]
    assert (pairs, outside) == ({}, 0)


def test_a_pair_has_one_row_whichever_file_lists_it_and_a_partner_outside_the_task_is_skipped():
    _, _, _, from_mother, outside = build_rows(_file("S12", ["S11", "OTHER"]), MEMBERS)
    _, _, _, from_proband, _ = build_rows(_file("S11", ["S12"]), MEMBERS)
    assert (
        from_mother == from_proband == {(501, 11, 12): (501, 11, 12, 1, "Parent-child", 0.5, 0.49, 12, 5310, "pass")}
    )
    assert outside == 1


def test_a_pair_value_that_is_not_a_finite_number_or_a_text_is_no_value():
    content = (
        b'{"schema_version": "1.0", "biosample": {"id": "S11"}, "pedigree": {"relatedness": ['
        b'{"sample_b": "S12", "relatedness": NaN, "ibs0": Infinity, "ibs2": "12", "verdict": 1},'
        b'{"sample_b": ["S13"]}]}}'
    )
    _, _, _, pairs, outside = build_rows(content, MEMBERS)
    assert pairs == {(501, 11, 12): (501, 11, 12, 1, None, None, None, None, None, None)}
    assert outside == 1


def test_a_file_of_no_member_is_a_bad_file():
    with pytest.raises(QcMetricsFileError, match="'S99' is not a member"):
        build_rows(_file("S99", []), MEMBERS)


@pytest.mark.parametrize("code", ["NoSuchKey", "AccessDenied", "403"])
def test_a_file_s3_cannot_read_for_good_is_a_bad_file(code):
    s3 = MagicMock()
    s3.get_object.side_effect = ClientError({"Error": {"Code": code}}, "GetObject")
    with pytest.raises(QcMetricsFileError, match=code):
        read_file(s3, "s3://bucket/a.metrics.json")


def test_another_s3_error_fails_the_task():
    s3 = MagicMock()
    s3.get_object.side_effect = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")
    with pytest.raises(ClientError):
        read_file(s3, "s3://bucket/a.metrics.json")


def test_read_file():
    s3 = MagicMock()
    s3.get_object.return_value = {"Body": io.BytesIO(b"{}")}
    assert read_file(s3, "s3://bucket/qc/a.metrics.json") == b"{}"
    s3.get_object.assert_called_once_with(Bucket="bucket", Key="qc/a.metrics.json")
    with pytest.raises(QcMetricsFileError, match="not an S3 object path"):
        read_file(s3, "/local/a.metrics.json")


def test_the_run_fails_naming_each_bad_file():
    raise_qc_metrics_errors([])
    with pytest.raises(QcMetricsLoadError, match=r"1 QC metrics file\(s\)[\s\S]*s3://b/x.json \(task 7\): broken"):
        raise_qc_metrics_errors([{"url": "s3://b/x.json", "task_id": 7, "error": "broken"}])
