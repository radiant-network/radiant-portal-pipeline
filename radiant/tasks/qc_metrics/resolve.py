"""What `radiant-import-qc-metrics` decides for each (case, QC task) of `qc_metrics_facts_select.sql`, and what came of
it. One journal item per (case, QC task), its `item_key` the QC task.

A file that cannot be loaded fails its item with `invalid_input`. The next runs decide it `blocked` with the same
reasons, journaled once, until an operator names the task (`task_ids`) after fixing the file.
"""

from collections import defaultdict
from pathlib import Path

import jinja2

from radiant.tasks.decision import Decision, Reason, ReasonCode, decision_of
from radiant.tasks.journal import Entry, Pipeline, load_reasons

_CLINICAL_SQL = Path(__file__).parents[2] / "dags" / "sql" / "clinical"

METRICS_JSON = "metrics_json"


def decide_tasks(fact_rows: list[dict], excluded_tenants: list[str]) -> list[Entry]:
    entries = []
    for (task_id, case_id), rows in sorted(_by_item(fact_rows).items()):
        reasons = _reasons(rows, excluded_tenants)
        # An item runs until its files are loaded: every run of it is its first, or a retry after a failure.
        entries.append(
            Entry(
                case_id=case_id,
                pipeline=Pipeline.QC_METRICS,
                item_key=str(task_id),
                decision=decision_of(reasons) if reasons else Decision.RUN,
                reasons=reasons or (Reason(code=ReasonCode.FIRST_RUN),),
            )
        )
    return entries


def outcome_entries(
    entries: list[dict], fact_rows_after: list[dict], errors: dict[str, list[str]] | None
) -> list[Entry]:
    """`failed` for each item decided `run` that the facts still hold after the load, with `invalid_input` when the
    load found a bad file in it, `succeeded` for the others. `errors` is the load's report, None if it did not end."""
    pending = {(r["case_id"], str(r["task_id"])) for r in fact_rows_after}
    outcomes = []
    for e in map(Entry.model_validate, entries):
        if e.decision != Decision.RUN:
            continue
        failed = (e.case_id, e.item_key) in pending
        bad_file = failed and bool((errors or {}).get(e.item_key))
        outcomes.append(
            Entry(
                case_id=e.case_id,
                pipeline=Pipeline.QC_METRICS,
                item_key=e.item_key,
                decision=Decision.FAILED if failed else Decision.SUCCEEDED,
                reasons=(Reason(code=ReasonCode.INVALID_INPUT, detail=METRICS_JSON),) if bad_file else (),
            )
        )
    return outcomes


def fetch_facts(task_ids: list[int], conf: dict | None = None) -> list[dict]:
    """The facts of the named QC tasks still not loaded, over the Airflow StarRocks connection."""
    return _select("qc_metrics_facts_select.sql", task_ids, conf)


def fetch_files(task_ids: list[int], conf: dict | None = None) -> list[dict]:
    """The `metrics.json` documents of the QC tasks, over the Airflow StarRocks connection."""
    return _select("qc_metrics_file_select.sql", task_ids, conf)


def _select(filename: str, task_ids: list[int], conf: dict | None) -> list[dict]:
    from airflow.hooks.base import BaseHook

    from radiant.tasks.data.radiant_tables import get_radiant_mapping

    sql = jinja2.Template((_CLINICAL_SQL / filename).read_text()).render(
        mapping=get_radiant_mapping(conf), params={"task_ids": task_ids}
    )
    connection = BaseHook.get_connection("starrocks_conn").get_hook().get_conn()
    with connection.cursor() as cursor:
        cursor.execute(sql, {"task_ids": task_ids})
        columns = [d[0] for d in cursor.description]
        return [dict(zip(columns, values, strict=True)) for values in cursor.fetchall()]


def _by_item(fact_rows: list[dict]) -> dict[tuple[int, int], list[dict]]:
    by_item: dict[tuple[int, int], list[dict]] = defaultdict(list)
    for row in fact_rows:
        by_item[(row["task_id"], row["case_id"])].append(row)
    return by_item


def _reasons(rows: list[dict], excluded_tenants: list[str]) -> tuple[Reason, ...]:
    first = rows[0]
    reasons = []
    if first["tenant_code"] in excluded_tenants:
        reasons.append(Reason(code=ReasonCode.TENANT_EXCLUDED))
    if first["file_count"] < len(rows):
        reasons.append(Reason(code=ReasonCode.MISSING_INPUT, detail=METRICS_JSON))
    # A file names its member by aliquot: two members with one aliquot cannot be told apart.
    aliquots = [r["aliquot"] for r in rows]
    if None in aliquots or len(set(aliquots)) < len(aliquots):
        reasons.append(Reason(code=ReasonCode.AMBIGUOUS_INPUT, detail="aliquot"))
    if not first["named"] and first["last_decision"] in (Decision.FAILED, Decision.BLOCKED):
        reasons += [r for r in load_reasons(first["last_reasons"]) if r.code == ReasonCode.INVALID_INPUT]
    return tuple(dict.fromkeys(reasons))
