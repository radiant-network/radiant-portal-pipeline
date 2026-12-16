import io
import json
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from radiant.tasks.qc_metrics.load import build_rows, load_tasks, raise_unread_tasks, read_file, read_task
from radiant.tasks.qc_metrics.parse import QcMetricsFileError

MEMBERS = {
    aliquot: {
        "task_id": 501,
        "case_id": 1,
        "tenant_code": "radiant",
        "seq_id": seq_id,
        "aliquot": aliquot,
        "strategy": "wgs",
    }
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


def _s3(files: dict[str, bytes]):
    s3 = MagicMock()
    s3.get_object.side_effect = lambda Bucket, Key: {"Body": io.BytesIO(files[f"s3://{Bucket}/{Key}"])}
    return s3


def test_a_file_goes_to_the_member_named_by_its_biosample_id():
    rows = build_rows(_file("S12", []), MEMBERS)
    assert rows.member["seq_id"] == 12
    assert rows.raw == [
        (501, 12, "qc_metrics.aln_metrics", "cross_contamination_rate", "radiant", 1, None, None),
        (501, 12, "pedigree", "sex_check", "radiant", 1, None, "pass"),
    ]
    assert rows.canonical == [
        (501, 12, "strategy", 1, None, "wgs", None),
        (501, 12, "sex_check", 1, None, "pass", "qc_pipeline"),
    ]
    assert rows.pairs == {}


def test_a_pair_has_one_row_whichever_file_lists_it_and_a_partner_outside_the_task_is_skipped():
    from_mother = build_rows(_file("S12", ["S11", "OTHER"]), MEMBERS).pairs
    from_proband = build_rows(_file("S11", ["S12"]), MEMBERS).pairs
    assert (
        from_mother == from_proband == {(501, 11, 12): (501, 11, 12, 1, "Parent-child", 0.5, 0.49, 12, 5310, "pass")}
    )


def test_a_pair_value_that_is_not_a_finite_number_or_a_text_is_no_value():
    content = (
        b'{"schema_version": "1.0", "biosample": {"id": "S11"}, "pedigree": {"relatedness": ['
        b'{"sample_b": "S12", "relatedness": NaN, "ibs0": Infinity, "ibs2": "12", "verdict": 1},'
        b'{"sample_b": ["S13"]}]}}'
    )
    assert build_rows(content, MEMBERS).pairs == {(501, 11, 12): (501, 11, 12, 1, None, None, None, None, None, None)}


def test_a_file_of_no_member_is_a_bad_file():
    with pytest.raises(QcMetricsFileError, match="'S99' is not a member"):
        build_rows(_file("S99", []), MEMBERS)


def test_a_task_reports_each_bad_file_and_a_second_file_for_one_member():
    files = {
        "s3://b/11.json": _file("S11", []),
        "s3://b/again.json": _file("S11", []),
        "s3://b/v2.json": b'{"schema_version": "2.0"}',
        "s3://b/12.json": _file("S12", []),
    }
    rows, errors = read_task(_s3(files), list(files), MEMBERS)
    assert [r.member["seq_id"] for r in rows] == [11, 12]
    assert len(errors) == 2
    assert errors[0].startswith("s3://b/again.json: ") and "a second file" in errors[0]
    assert errors[1].startswith("s3://b/v2.json: ") and "schema_version '2.0'" in errors[1]


@pytest.mark.parametrize("code", ["NoSuchKey", "404"])
def test_a_missing_file_is_a_bad_file(code):
    s3 = MagicMock()
    s3.get_object.side_effect = ClientError({"Error": {"Code": code}}, "GetObject")
    with pytest.raises(QcMetricsFileError, match=code):
        read_file(s3, "s3://bucket/a.metrics.json")


@pytest.mark.parametrize("code", ["AccessDenied", "403", "NoSuchBucket", "SlowDown"])
def test_another_s3_error_fails_the_task(code):
    s3 = MagicMock()
    s3.get_object.side_effect = ClientError({"Error": {"Code": code}}, "GetObject")
    with pytest.raises(ClientError):
        read_file(s3, "s3://bucket/a.metrics.json")


def test_a_task_s3_cannot_read_is_left_to_the_next_run_and_the_tasks_after_it_load():
    members = [{**MEMBERS[a], "task_id": t, "loaded": False} for a, t in (("S11", 501), ("S12", 502))]
    files = [{"task_id": 501, "url": "s3://denied/11.json"}, {"task_id": 502, "url": "s3://b/12.json"}]

    def get_object(Bucket, Key):
        if Bucket == "denied":
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")
        return {"Body": io.BytesIO(_file("S12", []))}

    s3 = MagicMock()
    s3.get_object.side_effect = get_object
    conn = MagicMock()
    mapping = {k: k for k in ("starrocks_qc_metric", "starrocks_qc_relatedness", "starrocks_staging_qc_metric")}
    loaded = load_tasks(conn, s3, members, files, lambda _tenant: mapping)
    assert loaded["errors"] == {"502": []}
    assert list(loaded["unread"]) == ["501"] and "AccessDenied" in loaded["unread"]["501"]
    conn.commit.assert_called_once()
    with pytest.raises(RuntimeError, match="task 501: .*AccessDenied"):
        raise_unread_tasks(loaded["unread"])
    raise_unread_tasks({})


def test_read_file():
    s3 = MagicMock()
    s3.get_object.return_value = {"Body": io.BytesIO(b"{}")}
    assert read_file(s3, "s3://bucket/qc/a.metrics.json") == b"{}"
    s3.get_object.assert_called_once_with(Bucket="bucket", Key="qc/a.metrics.json")
    with pytest.raises(QcMetricsFileError, match="not an S3 object path"):
        read_file(s3, "/local/a.metrics.json")
