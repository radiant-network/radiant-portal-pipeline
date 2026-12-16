"""The QC metrics load end to end on StarRocks, the local S3 store and the clinical seeds, driven the way
`radiant-import-qc-metrics` drives it: the facts query, `decide_run`, the journal, `load_tasks`, then the outcomes.

Seeds: QC task 71 of case 1, a WGS trio (experiments 1-3), with one `metrics.json` document per member. Test-local,
on ids 94xx, removed after each test: QC tasks of case 23's tumor (experiment 64) with a good file (9401), a
2.1.0-beta.1 file (9403) and a file of an unsupported schema version (9405), and a second QC task of case 1 (9402).
Each test starts with no per-tenant table: the load creates them.
"""

import json
import os

import boto3
import jinja2
import pytest

from radiant.dags import DAGS_DIR
from radiant.tasks.decision import Decision
from radiant.tasks.journal import Entry, Pipeline, read_state, to_write, write
from radiant.tasks.nextflow.case_status import decide_run
from radiant.tasks.qc_metrics.load import load_tasks
from radiant.tasks.qc_metrics.resolve import outcome_entries
from tests.integration.fixtures_common import execute_clinical

_SQL_DIR = os.path.join(DAGS_DIR, "sql")
_QC_JSON = "s3://test-vcf/qc/multiqc/CA1/qc_json"
# A document URL is unique: the re-run of case 1 has its own copies of the trio's files.
_RERUN_JSON = "s3://test-vcf/qc/rerun/CA1/qc_json"
_TRIO = {"NA12878_NA12878": 1, "NA12892_NA12892": 2, "NA12891_NA12891": 3}
_TUMOR = "TCRBOA6_SRX1166091-T"
_TUMOR_URL = "s3://test-vcf/qc/multiqc/CA23/qc_json/tumor.metrics.json"
_V2_URL = "s3://test-vcf/qc/multiqc/CA23/qc_json/v2.metrics.json"
# Never read: the beta task is never a candidate.
_BETA_URL = "s3://test-vcf/qc/beta/CA23/qc_json/v2.metrics.json"
_TENANT_TABLES = ("starrocks_qc_metric", "starrocks_qc_relatedness")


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


def _select(cursor, path, mapping, task_ids):
    cursor.execute(_render(path, mapping=mapping, params={"task_ids": task_ids}), {"task_ids": task_ids or [-1]})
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
    init_dir = os.path.join(_SQL_DIR, "radiant", "init")
    with starrocks_session.cursor() as cursor:
        for name in ("staging_qc_metric", "pipeline_journal", "pipeline_state"):
            cursor.execute(_render(os.path.join(init_dir, f"{name}_create_table.sql"), mapping=radiant_mapping))
        for key in ("starrocks_staging_qc_metric", "starrocks_pipeline_journal"):
            cursor.execute(f"TRUNCATE TABLE {radiant_mapping[key]}")
        for key in _TENANT_TABLES:
            cursor.execute(f"DROP TABLE IF EXISTS {radiant_mapping[key]}")


@pytest.fixture
def tumor_tasks(postgres_clinical_seeds, postgres_instance):
    """Case 23's tumor (experiment 64) QC'd three times: a good file (9401), a 2.1.0-beta.1 run (9403), and a file of
    an unsupported schema version (9405)."""
    _add_qc_task(postgres_instance, 9401, "2.1.0", [(23, 64)], [(9401, _TUMOR_URL)])
    _add_qc_task(postgres_instance, 9403, "2.1.0-beta.1", [(23, 64)], [(9403, _BETA_URL)])
    _add_qc_task(postgres_instance, 9405, "2.1.0", [(23, 64)], [(9405, _V2_URL)])
    yield
    _remove_qc_tasks(postgres_instance, [9401, 9403, 9405])


@pytest.fixture
def second_qc_of_case_1(postgres_clinical_seeds, postgres_instance):
    """Case 1's trio QC'd again (task 9402), on its own copies of the files."""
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


def _journal(cursor, mapping, entries):
    state = read_state(cursor, mapping, Pipeline.QC_METRICS)
    write(cursor, mapping, to_write(entries, state), "test-run")


def _run(session, mapping, minio_instance, task_ids=(), excluded_tenants=()):
    """One run of the DAG: facts, decide and journal, load the tasks decided `run`, journal their outcomes."""
    task_ids = list(task_ids)
    with session.cursor() as cursor:
        facts = _select(cursor, "clinical/qc_metrics_facts_select.sql", mapping, task_ids)
        decided = decide_run(Pipeline.QC_METRICS, facts, list(excluded_tenants), task_ids)
        _journal(cursor, mapping, [Entry(**e) for e in decided["entries"]])
        run = decided["run_task_ids"]
        files = _select(cursor, "clinical/qc_metrics_file_select.sql", mapping, run) if run else []
    s3 = boto3.client(
        "s3",
        endpoint_url=minio_instance.endpoint,
        aws_access_key_id=minio_instance.access_key,
        aws_secret_access_key=minio_instance.secret_key,
        region_name="us-east-1",
    )
    members = [r for r in facts if r["task_id"] in run]
    errors = load_tasks(session, s3, members, files, lambda _tenant: mapping)["errors"] if run else {}
    with session.cursor() as cursor:
        after = _select(cursor, "clinical/qc_metrics_facts_select.sql", mapping, run) if run else []
        _journal(cursor, mapping, outcome_entries(decided["entries"], after, errors))
    session.commit()
    return decided, errors


def _rows(session, mapping, key, columns):
    with session.cursor() as cursor:
        cursor.execute(f"SELECT {columns} FROM {mapping[key]} ORDER BY {columns}")
        return cursor.fetchall()


def _journal_rows(session, mapping, task_id):
    with session.cursor() as cursor:
        cursor.execute(
            f"SELECT decision, reasons FROM {mapping['starrocks_pipeline_journal']} "
            "WHERE pipeline = 'qc_metrics' AND item_key = %(task)s ORDER BY decided_at",
            {"task": str(task_id)},
        )
        return [(d, [reason["code"] for reason in json.loads(r)] if r else []) for d, r in cursor.fetchall()]


def test_the_trio_loads_its_metrics_verdicts_and_pairs(
    starrocks_session, radiant_mapping, minio_instance, empty_tables
):
    decided, errors = _run(starrocks_session, radiant_mapping, minio_instance)
    assert decided["run_task_ids"] == [71]
    assert errors == {"71": []}
    assert _journal_rows(starrocks_session, radiant_mapping, 71) == [("run", ["first_run"]), ("succeeded", [])]

    raw = _rows(starrocks_session, radiant_mapping, "starrocks_staging_qc_metric", "task_id, seq_id, tenant_code")
    assert set(raw) == {(71, 1, "radiant"), (71, 2, "radiant"), (71, 3, "radiant")}
    nulls = _rows(starrocks_session, radiant_mapping, "starrocks_staging_qc_metric", "seq_id, metric, value_number")
    assert (1, "cross_contamination_rate", None) in nulls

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


def test_a_loaded_task_is_never_loaded_again_named_or_not(
    starrocks_session, radiant_mapping, minio_instance, empty_tables
):
    _run(starrocks_session, radiant_mapping, minio_instance)
    before = _rows(starrocks_session, radiant_mapping, "starrocks_staging_qc_metric", "task_id, seq_id, metric")
    for task_ids in ([], [71]):
        decided, _ = _run(starrocks_session, radiant_mapping, minio_instance, task_ids=task_ids)
        assert decided["entries"] == []
    # A duplicate key: a second write would double the rows.
    assert (
        _rows(starrocks_session, radiant_mapping, "starrocks_staging_qc_metric", "task_id, seq_id, metric") == before
    )


def test_a_task_cut_short_completes_without_doubling_the_members_already_loaded(
    starrocks_session, radiant_mapping, minio_instance, empty_tables
):
    # As if an earlier load of task 71 had stopped after the raw rows of experiment 1.
    with starrocks_session.cursor() as cursor:
        cursor.execute(
            f"INSERT INTO {radiant_mapping['starrocks_staging_qc_metric']} "
            "(task_id, seq_id, section, metric, tenant_code, case_id, value_number, value_text) "
            "VALUES (71, 1, 'pedigree', 'sex_check', 'radiant', 1, NULL, 'pass')"
        )
    decided, errors = _run(starrocks_session, radiant_mapping, minio_instance)
    assert (decided["run_task_ids"], errors) == ([71], {"71": []})

    raw = _rows(starrocks_session, radiant_mapping, "starrocks_staging_qc_metric", "task_id, seq_id")
    assert raw.count((71, 1)) == 1
    assert raw.count((71, 2)) > 1 and raw.count((71, 3)) > 1
    # The canonical rows of experiment 1 are written all the same: a primary key, so an upsert.
    metric = _rows(starrocks_session, radiant_mapping, "starrocks_qc_metric", "seq_id, `key`")
    assert (1, "mean_coverage") in metric


def test_a_second_qc_of_the_case_keeps_both_runs(
    starrocks_session, radiant_mapping, minio_instance, empty_tables, second_qc_of_case_1
):
    _run(starrocks_session, radiant_mapping, minio_instance)
    raw = _rows(starrocks_session, radiant_mapping, "starrocks_staging_qc_metric", "task_id, seq_id")
    assert set(raw) == {(t, s) for t in (71, 9402) for s in _TRIO.values()}
    pairs = _rows(starrocks_session, radiant_mapping, "starrocks_qc_relatedness", "task_id")
    assert pairs == ((71,), (71,), (71,), (9402,), (9402,), (9402,))


def test_a_bad_file_blocks_its_task_once_and_the_others_load(
    starrocks_session, radiant_mapping, minio_instance, empty_tables, tumor_tasks
):
    decided, errors = _run(starrocks_session, radiant_mapping, minio_instance)
    # The 2.1.0-beta.1 task 9403 is never a candidate.
    assert decided["run_task_ids"] == [71, 9401, 9405]
    assert errors["9401"] == [] and len(errors["9405"]) == 1 and _V2_URL in errors["9405"][0]

    # The tumor-only task loads: `na` verdicts, no pair. The bad file writes nothing of its task.
    metric = _rows(starrocks_session, radiant_mapping, "starrocks_qc_metric", "task_id, seq_id, `key`, value_text")
    assert (9401, 64, "sex_check", "na") in metric and (9401, 64, "pedigree_validation", "na") in metric
    assert not [r for r in metric if r[0] == 9405]
    assert not [
        r for r in _rows(starrocks_session, radiant_mapping, "starrocks_qc_relatedness", "task_id") if r[0] > 9400
    ]

    # The next runs decide it blocked, journaled once; naming it runs it again.
    _run(starrocks_session, radiant_mapping, minio_instance)
    _run(starrocks_session, radiant_mapping, minio_instance)
    assert _journal_rows(starrocks_session, radiant_mapping, 9405) == [
        ("run", ["first_run"]),
        ("failed", ["invalid_input"]),
        ("blocked", ["invalid_input"]),
    ]
    decided, _ = _run(starrocks_session, radiant_mapping, minio_instance, task_ids=[9405])
    assert decided["run_task_ids"] == [9405]


def test_an_excluded_tenant_is_skipped(starrocks_session, radiant_mapping, minio_instance, empty_tables):
    decided, _ = _run(starrocks_session, radiant_mapping, minio_instance, excluded_tenants=["radiant"])
    assert [(e["item_key"], e["decision"]) for e in decided["entries"]] == [("71", Decision.SKIP)]
    assert _rows(starrocks_session, radiant_mapping, "starrocks_staging_qc_metric", "task_id") == ()
