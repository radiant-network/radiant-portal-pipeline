"""Slack alert for a failed DAG run, sent by a task of the run itself.

A task and not an `on_failure_callback`: Airflow 3 runs the DAG callbacks in the DAG processor, so their errors never
reach a task log.

Slack is a third party: the message holds Airflow identifiers only, never a conf, a param or an exception text, which
can name a case, a sample or a tenant.
"""

import logging
from collections import defaultdict
from collections.abc import Iterable, Mapping

LOGGER = logging.getLogger(__name__)

# The connection's password is the whole incoming webhook URL. An environment without the connection sends no alert.
SLACK_CONN_ID = "slack_alerts_conn"
SLACK_TIMEOUT_SECONDS = 30


def failed_tasks(breadcrumbs: Iterable[Mapping]) -> dict[str, list[int]]:
    """The failed tasks of a run, with their failed map indexes (none for a task that is not mapped).

    `upstream_failed` tasks are left out: they did not run, and the failed task that blocked them is listed.
    """
    failed: dict[str, list[int]] = defaultdict(list)
    for task in breadcrumbs:
        if task["state"] == "failed":
            indexes = failed[task["task_id"]]
            if task["map_index"] >= 0:
                indexes.append(task["map_index"])
    return {task_id: sorted(indexes) for task_id, indexes in sorted(failed.items())}


def _escape(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _task_label(task_id: str, map_indexes: list[int]) -> str:
    label = f"`{_escape(task_id)}`"
    return f"{label} (map index {', '.join(map(str, map_indexes))})" if map_indexes else label


def build_text(
    run_id: str,
    run_url: str,
    failed: Mapping[str, list[int]],
    children: Mapping[str, tuple[str, str, Mapping[str, list[int]]]],
) -> str:
    """The body of the message. `children` maps a failed step to its child run: DAG id, run id, failed tasks."""
    lines = [
        f"Run: `{_escape(run_id)}`",
        f"<{_escape(run_url)}|Open the run in Airflow>",
        "Failed tasks:",
    ]
    for task_id, map_indexes in failed.items():
        lines.append(f"• {_task_label(task_id, map_indexes)}")
        if task_id not in children:
            continue
        child_dag_id, child_run_id, child_failed = children[task_id]
        lines.append(f"    ◦ child run: `{_escape(child_dag_id)}`, `{_escape(child_run_id)}`")
        if child_failed:
            labels = ", ".join(_task_label(*item) for item in child_failed.items())
            lines.append(f"    ◦ failed in the child run: {labels}")
        else:
            lines.append("    ◦ no failed task in the child run, it may not have started")
    return "\n".join(lines)


def post_to_slack(webhook_url: str, title: str, text: str) -> bool:
    """Post a red attachment, as the Cypress and security alerts do; an error is logged, never raised.

    The log names the kind of error only: the messages of `requests` hold the URL, and the URL is the secret.
    """
    import requests

    payload = {"attachments": [{"title": title, "text": text, "color": "danger"}]}
    try:
        response = requests.post(webhook_url, json=payload, timeout=SLACK_TIMEOUT_SECONDS)
    except (requests.RequestException, ValueError) as e:
        LOGGER.error("Slack alert not sent: %s", type(e).__name__)
        return False
    if response.status_code != 200:
        LOGGER.error("Slack alert not sent: the webhook answered HTTP %s", response.status_code)
        return False
    LOGGER.info("Slack alert sent.")
    return True


def alert_on_failure(
    context: Mapping, child_dag_ids: Mapping[str, str], child_run_id: str, ignored_task_ids: Iterable[str] = ()
) -> None:
    """Send one Slack alert when a task of the current run failed, else skip.

    Call it from an `all_done` leaf task downstream of every step. A leaf, because the state of a run is the state of
    its leaves: downstream of the watcher, this task's success would turn the failed run green.

    Args:
        context: The Airflow context of the calling task.
        child_dag_ids: The DAG started by each task that triggers one.
        child_run_id: The run id shared by the child runs.
        ignored_task_ids: Tasks not worth reporting, such as a watcher that fails because another task did.
    """
    from airflow.exceptions import AirflowNotFoundException, AirflowSkipException
    from airflow.hooks.base import BaseHook

    ti = context["ti"]
    ignored = set(ignored_task_ids)
    try:
        failed = {
            task_id: map_indexes
            for task_id, map_indexes in failed_tasks(ti.get_task_breadcrumbs(ti.dag_id, ti.run_id)).items()
            if task_id not in ignored
        }
        children = {
            task_id: (
                child_dag_ids[task_id],
                child_run_id,
                failed_tasks(ti.get_task_breadcrumbs(child_dag_ids[task_id], child_run_id)),
            )
            for task_id in failed
            if task_id in child_dag_ids
        }
    except Exception:
        # Raising would fail a run whose steps all succeeded.
        LOGGER.exception("Slack alert not sent: the task states could not be read")
        return

    if not failed:
        raise AirflowSkipException("No task failed, no alert to send.")

    try:
        webhook_url = BaseHook.get_connection(SLACK_CONN_ID).password
    except AirflowNotFoundException:
        raise AirflowSkipException(f"Connection '{SLACK_CONN_ID}' not configured, no alert sent.") from None
    if not webhook_url:
        LOGGER.error("Slack alert not sent: connection '%s' has no password (the webhook URL)", SLACK_CONN_ID)
        return

    run_url = ti.log_url.partition("/tasks/")[0]
    title = f"Radiant ETL - {ti.dag_id} failed 🚨"
    post_to_slack(webhook_url, title, build_text(ti.run_id, run_url, failed, children))
