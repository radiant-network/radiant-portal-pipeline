"""The QC metrics load end to end on StarRocks, the local S3 store and the clinical seeds, driven the way
`radiant-import-qc-metrics` drives it: the two discovery queries, then `load_qc_metrics`.

Seeds: QC task 71 of case 1, a WGS trio (experiments 1-3), with one `metrics.json` document per member. Test-local,
on ids 94xx, removed after each test: a tumor-only QC task of case 23 (experiment 64) with its file and a file of an
unsupported schema version, a 2.1.0-beta.1 task with that same file, and a second QC task of case 1. Each test starts
with no table: the load creates them.
"""

import json
import os

import boto3
import jinja2
import pytest

from radiant.dags import DAGS_DIR
from radiant.tasks.qc_metrics.load import load_qc_metrics
from tests.integration.fixtures_common import execute_clinical

_SQL_DIR = os.path.join(DAGS_DIR, "sql")
_QC_JSON = "s3://test-vcf/qc/multiqc/CA1/qc_json"
_TRIO = {"NA12878_NA12878": 1, "NA12892_NA12892": 2, "NA12891_NA12891": 3}
_TUMOR = "TCRBOA6_SRX1166091-T"
_TUMOR_URL = "s3://test-vcf/qc/multiqc/CA23/qc_json/tumor.metrics.json"
_V2_URL = "s3://test-vcf/qc/multiqc/CA23/qc_json/v2.metrics.json"
# Never read: the beta task is left out before any read.
_BETA_URL = "s3://test-vcf/qc/beta/CA23/qc_json/v2.metrics.json"
# A document URL is unique: the re-run of case 1 has its own copies of the trio's files.
_RERUN_JSON = "s3://test-vcf/qc/rerun/CA1/qc_json"
_TABLES = ("starrocks_qc_metric_raw", "starrocks_qc_metric", "starrocks_qc_relatedness")


def _metrics_json(aliquot: str, partners: list[str], schema_version: str = "1.0") -> bytes:
    return json.dumps(
        {
            "schema_version": schema_version,
            "biosample": {"id": aliquot},
            "qc_metrics": {"aln_metrics": {"pct_reads_mapped": 99.2, "cross_contamination_rate": None}},
            "pedigree": {
                "sex_check": "na" if not partners else "pass",
                "pedigree_validation": "na" if not partners else "pass",
                "relatedness": [
                    {
                        "sample_b": p,
                        "expected_relationship": "Parent-child",
                        "expected_relatedness": 0.5,
                        "relatedness": 0.49,
                        "ibs0": 12,
                        "ibs2": 5310,
                        "verdict": "pass",
                    }
                    for p in partners
                ],
            },
            "dragen_metrics": {
                "mapping_metrics": {"Total input reads": 1000, "Estimated sample contamination": 0.0012},
                "wgs_coverage_metrics": {"Average alignment coverage over genome": 41.3},
            },
            "picard_metrics": {},
        }
    ).encode()


def _render(path, **context):
    with open(os.path.join(_SQL_DIR, path)) as f_in:
        return jinja2.Template(f_in.read()).render(context)


def _select(cursor, path, mapping):
    cursor.execute(_render(path, mapping=mapping))
    columns = [d[0] for d in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


@pytest.fixture(scope="module")
def qc_metrics_files(starrocks_jdbc_catalog, s3_fs):
    for aliquot in _TRIO:
        partners = [a for a in _TRIO if a != aliquot]
        for directory in (_QC_JSON, _RERUN_JSON):
            s3_fs.pipe(f"{directory}/{aliquot}.metrics.json".removeprefix("s3://"), _metrics_json(aliquot, partners))
    s3_fs.pipe(_TUMOR_URL.removeprefix("s3://"), _metrics_json(_TUMOR, []))
    s3_fs.pipe(_V2_URL.removeprefix("s3://"), _metrics_json(_TUMOR, [], schema_version="2.0"))


@pytest.fixture
def empty_tables(starrocks_session, radiant_mapping, qc_metrics_files):
    with starrocks_session.cursor() as cursor:
        for key in _TABLES:
            cursor.execute(f"DROP TABLE IF EXISTS {radiant_mapping[key]}")


@pytest.fixture
def tumor_only_task(postgres_clinical_seeds, postgres_instance):
    """Case 23's tumor (experiment 64) QC'd alone (task 9401), with its file and a file the load must refuse, and a
    2.1.0-beta.1 QC task (9403) whose file the load must not even read."""
    _add_qc_task(postgres_instance, 9401, "2.1.0", [(23, 64)], [(9401, _TUMOR_URL), (9402, _V2_URL)])
    _add_qc_task(postgres_instance, 9403, "2.1.0-beta.1", [(23, 64)], [(9403, _BETA_URL)])
    yield
    _remove_qc_tasks(postgres_instance, [9401, 9403])


@pytest.fixture
def second_qc_of_case_1(postgres_clinical_seeds, postgres_instance):
    """Case 1's trio QC'd again (task 9402), on the same files."""
    docs = [(9410 + seq_id, f"{_RERUN_JSON}/{aliquot}.metrics.json") for aliquot, seq_id in _TRIO.items()]
    _add_qc_task(postgres_instance, 9402, "v2.1.0", [(1, seq_id) for seq_id in _TRIO.values()], docs)
    yield
    _remove_qc_tasks(postgres_instance, [9402])


def _add_qc_task(postgres_instance, task_id, version, contexts, documents):
    contexts_sql = ", ".join(f"({task_id}, {case_id}, {seq_id})" for case_id, seq_id in contexts)
    documents_sql = ", ".join(
        f"({i}, 'f{i}.metrics.json', 'genomic', 'aggqc', 'json', 1, '{url}', 'h{i}', 'radiant')"
        for i, url in documents
    )
    links_sql = ", ".join(f"({task_id}, {i}, 'output')" for i, _ in documents)
    execute_clinical(
        postgres_instance,
        f"""
        INSERT INTO task (id, task_type_code, pipeline_name, pipeline_version, genome_build, created_on, tenant_code)
        VALUES ({task_id}, 'quality_control_metrics', 'quality-control-pipeline', '{version}', 'GRch38',
                '2026-12-01', 'radiant');
        INSERT INTO task_context (task_id, case_id, sequencing_experiment_id) VALUES {contexts_sql};
        INSERT INTO document (id, name, data_category_code, data_type_code, format_code, size, url, hash, tenant_code)
        VALUES {documents_sql};
        INSERT INTO task_has_document (task_id, document_id, type) VALUES {links_sql};
        """,
    )


def _remove_qc_tasks(postgres_instance, task_ids):
    ids = ", ".join(str(i) for i in task_ids)
    execute_clinical(
        postgres_instance,
        f"""
        CREATE TEMP TABLE qc_documents AS SELECT document_id FROM task_has_document WHERE task_id IN ({ids});
        DELETE FROM task_has_document WHERE task_id IN ({ids});
        DELETE FROM document WHERE id IN (SELECT document_id FROM qc_documents);
        DROP TABLE qc_documents;
        DELETE FROM task_context WHERE task_id IN ({ids});
        DELETE FROM task WHERE id IN ({ids});
        """,
    )


def _load(starrocks_session, radiant_mapping, minio_instance, excluded_tenants=()):
    with starrocks_session.cursor() as cursor:
        members = _select(cursor, "clinical/qc_metrics_member_select.sql", radiant_mapping)
        files = _select(cursor, "clinical/qc_metrics_file_select.sql", radiant_mapping)
    s3 = boto3.client(
        "s3",
        endpoint_url=minio_instance.endpoint,
        aws_access_key_id=minio_instance.access_key,
        aws_secret_access_key=minio_instance.secret_key,
        region_name="us-east-1",
    )
    return load_qc_metrics(
        starrocks_session, s3, members, files, lambda _tenant: radiant_mapping, list(excluded_tenants)
    )


def _rows(starrocks_session, radiant_mapping, key, columns):
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"SELECT {columns} FROM {radiant_mapping[key]} ORDER BY {columns}")
        return cursor.fetchall()


def test_the_trio_loads_its_metrics_verdicts_and_pairs(
    starrocks_session, radiant_mapping, minio_instance, empty_tables
):
    assert _load(starrocks_session, radiant_mapping, minio_instance) == []

    raw = _rows(starrocks_session, radiant_mapping, "starrocks_qc_metric_raw", "task_id, seq_id, section, metric")
    assert {(r[0], r[1]) for r in raw} == {(71, 1), (71, 2), (71, 3)}
    null_metric = _rows(starrocks_session, radiant_mapping, "starrocks_qc_metric_raw", "seq_id, metric, value_number")
    assert (1, "cross_contamination_rate", None) in null_metric

    metric = {
        (r[0], r[1]): r[2:]
        for r in _rows(
            starrocks_session,
            radiant_mapping,
            "starrocks_qc_metric",
            "seq_id, `key`, value_number, value_text, source, case_id",
        )
    }
    assert metric[(1, "contamination")][0] == pytest.approx(0.12)
    assert metric[(1, "mean_coverage")] == (41.3, None, "dragen", 1)
    assert metric[(2, "sex_check")] == (None, "pass", "qc_pipeline", 1)
    assert (1, "cross_contamination_rate") not in metric

    pairs = _rows(
        starrocks_session, radiant_mapping, "starrocks_qc_relatedness", "task_id, seq_id_a, seq_id_b, verdict"
    )
    assert pairs == ((71, 1, 2, "pass"), (71, 1, 3, "pass"), (71, 2, 3, "pass"))


def test_a_second_load_changes_nothing(starrocks_session, radiant_mapping, minio_instance, empty_tables):
    _load(starrocks_session, radiant_mapping, minio_instance)
    before = [_rows(starrocks_session, radiant_mapping, key, "task_id") for key in _TABLES]
    assert _load(starrocks_session, radiant_mapping, minio_instance) == []
    assert [_rows(starrocks_session, radiant_mapping, key, "task_id") for key in _TABLES] == before


def test_a_second_qc_of_the_case_keeps_both_runs(
    starrocks_session, radiant_mapping, minio_instance, empty_tables, second_qc_of_case_1
):
    assert _load(starrocks_session, radiant_mapping, minio_instance) == []
    raw = _rows(starrocks_session, radiant_mapping, "starrocks_qc_metric_raw", "task_id, seq_id")
    assert set(raw) == {(t, s) for t in (71, 9402) for s in _TRIO.values()}
    pairs = _rows(starrocks_session, radiant_mapping, "starrocks_qc_relatedness", "task_id")
    assert pairs == ((71,), (71,), (71,), (9402,), (9402,), (9402,))


def test_a_bad_file_is_named_and_the_others_load(
    starrocks_session, radiant_mapping, minio_instance, empty_tables, tumor_only_task
):
    errors = _load(starrocks_session, radiant_mapping, minio_instance)
    # task 9401 only: the 2.1.0-beta.1 task 9403 is never read
    assert [(e["url"], e["task_id"]) for e in errors] == [(_V2_URL, 9401)]
    assert "schema_version '2.0'" in errors[0]["error"]

    # the tumor-only file loads: `na` verdicts, no pair
    metric = _rows(starrocks_session, radiant_mapping, "starrocks_qc_metric", "task_id, seq_id, `key`, value_text")
    assert (9401, 64, "sex_check", "na") in metric
    assert (9401, 64, "pedigree_validation", "na") in metric
    pairs = _rows(starrocks_session, radiant_mapping, "starrocks_qc_relatedness", "task_id")
    assert (9401,) not in pairs


def test_an_excluded_tenant_is_not_loaded(starrocks_session, radiant_mapping, minio_instance, empty_tables):
    assert _load(starrocks_session, radiant_mapping, minio_instance, excluded_tenants=["radiant"]) == []
    database, table = radiant_mapping["starrocks_qc_metric_raw"].split(".")
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"SHOW TABLES FROM {database} LIKE '{table}'")
        assert cursor.fetchall() == ()
