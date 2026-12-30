import logging
from types import SimpleNamespace

import pytest
import requests
from airflow.exceptions import AirflowNotFoundException, AirflowSkipException
from airflow.hooks.base import BaseHook

from radiant.tasks import alerting

WEBHOOK_URL = "https://hooks.slack.com/services/T000/B000/secret"
RUN_ID = "scheduled__2026-12-29T00:00:00+00:00"
CHILD_RUN_ID = "scheduled-2026-12-29T00-00-00-00-00"
RUN_URL = "https://airflow.example/dags/radiant-case-scheduler/runs/scheduled__x"


def _crumb(task_id, state, map_index=-1):
    return {"task_id": task_id, "state": state, "map_index": map_index, "operator": "op", "duration": 1.0}


RED_RUN = [
    _crumb("trigger_import", "failed"),
    _crumb("trigger_quality_control", "success"),
    _crumb("watcher", "failed"),
]
CHILD_RUN = [
    _crumb("fetch", "success"),
    _crumb("import_part", "failed", 3),
    _crumb("import_part", "failed", 0),
    _crumb("import_part", "success", 1),
    _crumb("journal", "upstream_failed"),
]


@pytest.fixture
def posts(monkeypatch):
    sent = []

    def post(url, json, timeout):
        sent.append((url, json))
        return SimpleNamespace(status_code=200)

    monkeypatch.setattr(requests, "post", post)
    return sent


@pytest.fixture
def connection(monkeypatch):
    conn = SimpleNamespace(password=WEBHOOK_URL)
    monkeypatch.setattr(BaseHook, "get_connection", lambda conn_id: conn)
    return conn


def _alert(runs):
    ti = SimpleNamespace(
        dag_id="radiant-case-scheduler",
        run_id=RUN_ID,
        log_url=f"{RUN_URL}/tasks/notify_failure?try_number=1",
        get_task_breadcrumbs=lambda dag_id, run_id: runs[(dag_id, run_id)],
    )
    alerting.alert_on_failure({"ti": ti}, {"trigger_import": "radiant-import"}, CHILD_RUN_ID, ["watcher"])


def _red_runs(child=CHILD_RUN):
    return {("radiant-case-scheduler", RUN_ID): RED_RUN, ("radiant-import", CHILD_RUN_ID): child}


def test_failed_tasks_groups_the_map_indexes_and_leaves_out_upstream_failed():
    assert alerting.failed_tasks([*CHILD_RUN, _crumb("alone", "failed")]) == {"alone": [], "import_part": [0, 3]}


def test_a_failed_run_sends_one_message_naming_the_run_and_the_child_run(connection, posts):
    _alert(_red_runs())
    assert posts == [
        (
            WEBHOOK_URL,
            {
                "attachments": [
                    {
                        "title": "Radiant ETL - radiant-case-scheduler failed 🚨",
                        "text": f"Run: `{RUN_ID}`\n"
                        f"<{RUN_URL}|Open the run in Airflow>\n"
                        "Failed tasks:\n"
                        "• `trigger_import`\n"
                        f"    ◦ child run: `radiant-import`, `{CHILD_RUN_ID}`\n"
                        "    ◦ failed in the child run: `import_part` (map index 0, 3)",
                        "color": "danger",
                    }
                ]
            },
        )
    ]


def test_a_child_run_with_no_failed_task_is_still_named(connection, posts):
    _alert(_red_runs(child=[]))
    text = posts[0][1]["attachments"][0]["text"]
    assert f"`radiant-import`, `{CHILD_RUN_ID}`" in text
    assert "may not have started" in text


def test_a_green_run_sends_nothing(connection, posts):
    with pytest.raises(AirflowSkipException):
        _alert({("radiant-case-scheduler", RUN_ID): [_crumb("trigger_import", "success")]})
    assert posts == []


def test_an_environment_without_the_connection_sends_nothing(monkeypatch, posts):
    def not_found(conn_id):
        raise AirflowNotFoundException(conn_id)

    monkeypatch.setattr(BaseHook, "get_connection", not_found)
    with pytest.raises(AirflowSkipException):
        _alert(_red_runs())
    assert posts == []


def test_unreadable_task_states_do_not_fail_the_task(connection, posts, caplog):
    with caplog.at_level(logging.ERROR):
        _alert({})
    assert posts == []
    assert "could not be read" in caplog.text


@pytest.mark.parametrize("failure", ["outage", "invalid webhook"])
def test_a_slack_error_is_logged_without_the_webhook_and_not_raised(connection, monkeypatch, caplog, failure):
    def post(url, json, timeout):
        if failure == "outage":
            raise requests.ConnectionError(f"Max retries exceeded with url: {url}")
        return SimpleNamespace(status_code=404)

    monkeypatch.setattr(requests, "post", post)
    with caplog.at_level(logging.ERROR):
        _alert(_red_runs())
    assert "Slack alert not sent" in caplog.text
    assert "secret" not in caplog.text


def test_the_message_escapes_the_slack_control_characters():
    text = alerting.build_text("manual <!channel> & co", RUN_URL, {"task": []}, {})
    assert "manual &lt;!channel&gt; &amp; co" in text
