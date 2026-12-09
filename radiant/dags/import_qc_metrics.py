"""Load the per-sample `metrics.json` of every QC task into the tenant tables `qc_metric_raw`, `qc_metric` and
`qc_relatedness`.

    acquire_import_lock -> load_qc_metrics -> release_import_lock (teardown)
                                          -> check_qc_metrics_files

Started by `radiant-case-scheduler` after quality control and the import, or by hand. It holds the import mutex
while it writes, so that its inserts never run beside those of `import_part` or `reannotate_open_data`. Each run
loads every file not loaded yet, so the first one is the backfill. `check_qc_metrics_files` fails the run naming
each bad file, after the other files have loaded.
"""

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

from radiant.dags import (
    DAGS_DIR,
    DEFAULT_ARGS,
    EXCLUDED_TENANTS_ENV,
    NAMESPACE,
    RADIANT_LOCK_S3_BUCKET,
    excluded_tenants_from_env,
    load_docs_md,
)
from radiant.tasks.locking import IMPORT_MUTEX_LOCK_NAME, acquire_lock, release_lock

dag_params = {
    "excluded_tenants": Param(
        excluded_tenants_from_env(),
        type="array",
        items={"type": "string"},
        title="Excluded tenants",
        description=(
            f"Tenants whose QC metrics are not loaded. Defaults to ${EXCLUDED_TENANTS_ENV}; empty excludes none. The "
            "case scheduler passes its own."
        ),
    ),
}


@dag(
    dag_id=f"{NAMESPACE}-import-qc-metrics",
    dag_display_name="Radiant - Import QC Metrics",
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["radiant", "qc"],
    params=dag_params,
    doc_md=load_docs_md("import_qc_metrics.md"),
)
def import_qc_metrics():
    def _holder() -> str:
        from airflow.sdk import get_current_context

        context = get_current_context()
        return f"{context['dag'].dag_id}:{context['run_id']}"

    @task(task_id="acquire_import_lock", task_display_name="[PyOp] Acquire Import Lock")
    def acquire_import_lock():
        acquire_lock(bucket=RADIANT_LOCK_S3_BUCKET, name=IMPORT_MUTEX_LOCK_NAME, holder=_holder())

    @task(task_id="release_import_lock", task_display_name="[PyOp] Release Import Lock")
    def release_import_lock():
        release_lock(bucket=RADIANT_LOCK_S3_BUCKET, name=IMPORT_MUTEX_LOCK_NAME, holder=_holder())

    @task(task_id="load_qc_metrics", task_display_name="[PyOp/StarRocks] Load the QC metrics files")
    def load_qc_metrics(params: dict | None = None) -> list[dict]:
        import boto3
        import jinja2
        from airflow.hooks.base import BaseHook
        from airflow.sdk import get_current_context

        from radiant.tasks.data.radiant_tables import get_radiant_mapping
        from radiant.tasks.qc_metrics.load import load_qc_metrics as load

        dag_conf = get_current_context()["dag_run"].conf or {}
        mapping = get_radiant_mapping(dag_conf)
        conn = BaseHook.get_connection("starrocks_conn").get_hook().get_conn()

        def select(filename: str) -> list[dict]:
            sql = (DAGS_DIR / "sql" / "clinical" / filename).read_text()
            with conn.cursor() as cursor:
                cursor.execute(jinja2.Template(sql).render(mapping=mapping))
                columns = [d[0] for d in cursor.description]
                return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

        return load(
            conn,
            boto3.client("s3"),
            select("qc_metrics_member_select.sql"),
            select("qc_metrics_file_select.sql"),
            lambda tenant: get_radiant_mapping(dag_conf, tenant_code=tenant),
            params["excluded_tenants"],
        )

    @task(task_id="check_qc_metrics_files", task_display_name="[PyOp] Fail on the files that could not be loaded")
    def check_qc_metrics_files(errors: list[dict]) -> None:
        from radiant.tasks.qc_metrics.load import raise_qc_metrics_errors

        raise_qc_metrics_errors(errors)

    _acquire = acquire_import_lock()
    _load = load_qc_metrics()
    _release = release_import_lock()
    _acquire >> _load >> _release
    _release.as_teardown(setups=_acquire)
    check_qc_metrics_files(_load)


import_qc_metrics()
