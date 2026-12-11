"""Load the per-sample `metrics.json` of the QC tasks into the shared `raw_qc_metric` and the tenant tables
`qc_metric` and `qc_relatedness`.

    fetch_facts -> decide -> journal
                      +-> has_tasks -> acquire_import_lock -> load_qc_metrics -> release_import_lock (teardown)
                                                                             -> journal_outcomes (teardown)
                                                                             -> check_qc_metrics_files

It decides its own items (`radiant.dags.pipeline_decision`): one per (case, QC task), on
`sql/clinical/qc_metrics_facts_select.sql`, journaled as `qc_metrics`. It moves no status. `task_ids` limits the run
to the QC tasks an operator names, and runs a task blocked on a bad file again. Started by `radiant-case-scheduler`
after quality control and the import, or by hand; it writes under the import mutex.
"""

import datetime
import logging
from typing import Any

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

from radiant.dags import (
    DEFAULT_ARGS,
    EXCLUDED_TENANTS_ENV,
    NAMESPACE,
    RADIANT_LOCK_S3_BUCKET,
    excluded_tenants_from_env,
    load_docs_md,
)
from radiant.dags.pipeline_decision import decision_head
from radiant.tasks.journal import Pipeline
from radiant.tasks.locking import IMPORT_MUTEX_LOCK_NAME, acquire_lock, release_lock

LOGGER = logging.getLogger(__name__)

# The journal write is idempotent (an unchanged marker is not written twice), so a retry is safe.
JOURNAL_RETRIES = 2
JOURNAL_RETRY_DELAY = datetime.timedelta(minutes=1)

dag_params = {
    "task_ids": Param(
        [],
        type="array",
        items={"type": "integer"},
        title="QC task ids",
        description=(
            "Limit the run to these `quality_control_metrics` tasks, e.g. [71]: only they are decided, journaled and "
            "loaded, if not loaded yet, a task blocked on a bad file included. Empty decides every task with a file "
            "not loaded yet."
        ),
    ),
    "excluded_tenants": Param(
        excluded_tenants_from_env(),
        type="array",
        items={"type": "string"},
        title="Excluded tenants",
        description=(
            f"Tenants whose QC metrics are not loaded, as `tenant_excluded`. Defaults to ${EXCLUDED_TENANTS_ENV}; "
            "empty excludes none. The case scheduler passes its own."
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
    render_template_as_native_obj=True,
    template_searchpath=["/opt/airflow/dags/radiant/dags/sql"],
)
def import_qc_metrics():
    decided, _ = decision_head(
        Pipeline.QC_METRICS,
        "./sql/clinical/qc_metrics_facts_select.sql",
        "QC metrics",
        move_to_processing=False,
        parameters={"task_ids": "{{ params.task_ids }}"},
    )

    def _holder() -> str:
        from airflow.sdk import get_current_context

        context = get_current_context()
        return f"{context['dag'].dag_id}:{context['run_id']}"

    @task.short_circuit(task_id="has_tasks", task_display_name="[PyOp] Skip when no QC task is to load")
    def has_tasks(decided: dict) -> bool:
        return bool(decided["run_task_ids"])

    @task(task_id="acquire_import_lock", task_display_name="[PyOp] Acquire Import Lock")
    def acquire_import_lock():
        acquire_lock(bucket=RADIANT_LOCK_S3_BUCKET, name=IMPORT_MUTEX_LOCK_NAME, holder=_holder())

    @task(task_id="release_import_lock", task_display_name="[PyOp] Release Import Lock")
    def release_import_lock():
        release_lock(bucket=RADIANT_LOCK_S3_BUCKET, name=IMPORT_MUTEX_LOCK_NAME, holder=_holder())

    @task(task_id="load_qc_metrics", task_display_name="[PyOp/StarRocks] Load the QC metrics files")
    def load_qc_metrics(decided: dict) -> dict[str, dict[str, Any]]:
        import boto3
        from airflow.hooks.base import BaseHook
        from airflow.sdk import get_current_context

        from radiant.tasks.data.radiant_tables import get_radiant_mapping
        from radiant.tasks.qc_metrics.load import load_tasks
        from radiant.tasks.qc_metrics.resolve import fetch_files

        context = get_current_context()
        dag_conf = context["dag_run"].conf or {}
        task_ids = decided["run_task_ids"]
        members = [r for r in context["ti"].xcom_pull(task_ids="fetch_facts") if r["task_id"] in task_ids]
        return load_tasks(
            BaseHook.get_connection("starrocks_conn").get_hook().get_conn(),
            boto3.client("s3"),
            members,
            fetch_files(task_ids, dag_conf),
            lambda tenant: get_radiant_mapping(dag_conf, tenant_code=tenant),
        )

    # A leaf no task waits on, like `check_gene_coverage_files`: the run goes red, the other tasks still loaded.
    @task(task_id="check_qc_metrics_files", task_display_name="[PyOp] Fail on the QC tasks S3 could not read")
    def check_qc_metrics_files(loaded: dict) -> None:
        from radiant.tasks.qc_metrics.load import raise_unread_tasks

        raise_unread_tasks(loaded["unread"])

    # Retried: the run's state ignores this teardown, so a failed write is only seen on its own task.
    @task(
        task_id="journal_outcomes",
        task_display_name="[PyOp] Journal what the run did with its QC tasks",
        retries=JOURNAL_RETRIES,
        retry_delay=JOURNAL_RETRY_DELAY,
    )
    def journal_outcomes(decided: dict) -> int:
        """`failed` for each QC task decided `run` that the facts still hold after the load, with `invalid_input` on a
        bad file, `succeeded` for the others. Read from the data, as the import does: a load cut short leaves the
        tasks it wrote `succeeded`."""
        from airflow.sdk import get_current_context

        from radiant.tasks.journal import record
        from radiant.tasks.qc_metrics.resolve import fetch_facts, outcome_entries

        context = get_current_context()
        loaded: Any = context["ti"].xcom_pull(task_ids="load_qc_metrics")
        errors = loaded["errors"] if loaded else None
        # No task named reads every candidate: an empty run has nothing to check.
        run = decided["run_task_ids"]
        after = fetch_facts(run, context["dag_run"].conf or {}) if run else []
        written = record(outcome_entries(decided["entries"], after, errors), context["run_id"])
        LOGGER.info("journaled %d outcome(s)", len(written))
        return len(written)

    acquire = acquire_import_lock()
    load = load_qc_metrics(decided)
    release = release_import_lock()
    has_tasks(decided) >> acquire >> load >> release
    release.as_teardown(setups=acquire)
    check_qc_metrics_files(load)
    # A teardown: it runs whatever happened before it, so a load that failed still journals its items `failed`.
    load >> journal_outcomes(decided).as_teardown()


import_qc_metrics()
