import json

from radiant.tasks.decision import Decision, Reason, ReasonCode
from radiant.tasks.journal import Pipeline
from radiant.tasks.qc_metrics.resolve import decide_tasks, outcome_entries

INVALID = Reason(code=ReasonCode.INVALID_INPUT, detail="metrics_json")


def _row(seq_id, aliquot, task_id=71, case_id=1, file_count=3, **overrides):
    return {
        "task_id": task_id,
        "case_id": case_id,
        "tenant_code": "radiant",
        "seq_id": seq_id,
        "aliquot": aliquot,
        "strategy": "wgs",
        "file_count": file_count,
        "loaded": False,
        "named": False,
        "last_decision": None,
        "last_reasons": None,
        **overrides,
    }


def _trio(**overrides):
    return [_row(s, f"A{s}", **overrides) for s in (1, 2, 3)]


def _decide(rows, excluded=()):
    return [(e.case_id, e.item_key, e.decision, e.reasons) for e in decide_tasks(rows, list(excluded))]


def test_one_item_per_case_and_qc_task_that_runs_until_loaded():
    [entry] = decide_tasks(_trio(), [])
    assert (entry.pipeline, entry.case_id, entry.item_key) == (Pipeline.QC_METRICS, 1, "71")
    assert (entry.decision, entry.reasons) == (Decision.RUN, (Reason(code=ReasonCode.FIRST_RUN),))


def test_a_member_without_file_or_two_members_with_one_aliquot_block_the_task():
    assert _decide(_trio(file_count=2)) == [
        (1, "71", Decision.BLOCKED, (Reason(code=ReasonCode.MISSING_INPUT, detail="metrics_json"),))
    ]
    rows = [_row(1, "A1"), _row(2, "A1"), _row(3, "A3")]
    assert _decide(rows) == [(1, "71", Decision.BLOCKED, (Reason(code=ReasonCode.AMBIGUOUS_INPUT, detail="aliquot"),))]


def test_an_excluded_tenant_is_skipped():
    assert _decide(_trio(), excluded=["radiant"]) == [
        (1, "71", Decision.SKIP, (Reason(code=ReasonCode.TENANT_EXCLUDED),))
    ]


def test_a_bad_file_stays_blocked_until_the_task_is_named():
    last = {"last_reasons": json.dumps([INVALID.model_dump(mode="json")])}
    for last_decision in (Decision.FAILED, Decision.BLOCKED):
        assert _decide(_trio(last_decision=last_decision, **last)) == [(1, "71", Decision.BLOCKED, (INVALID,))]
    assert _decide(_trio(last_decision=Decision.BLOCKED, named=True, **last))[0][2] == Decision.RUN


def test_a_failure_without_a_bad_file_is_retried():
    assert _decide(_trio(last_decision=Decision.FAILED))[0][2] == Decision.RUN


def test_the_outcomes_come_from_the_facts_after_the_load():
    entries = [
        e.model_dump(mode="json")
        for e in decide_tasks(
            [
                *_trio(),
                *_trio(task_id=72, case_id=2),
                *_trio(task_id=73, case_id=3),
                *_trio(task_id=74, case_id=4, file_count=1),
            ],
            [],
        )
    ]
    after = [*_trio(task_id=72, case_id=2), *_trio(task_id=73, case_id=3)]
    errors = {"71": [], "72": ["s3://b/x.json: broken"]}
    # 71 loaded; 72 has a bad file; the load stopped before 73; 74 was blocked, so it has no outcome.
    assert [(o.item_key, o.decision, o.reasons) for o in outcome_entries(entries, after, errors)] == [
        ("71", Decision.SUCCEEDED, ()),
        ("72", Decision.FAILED, (INVALID,)),
        ("73", Decision.FAILED, ()),
    ]
    # A load that crashed after writing 71 reports nothing, but 71 is no longer in the facts.
    assert [(o.item_key, o.decision) for o in outcome_entries(entries, after, None)] == [
        ("71", Decision.SUCCEEDED),
        ("72", Decision.FAILED),
        ("73", Decision.FAILED),
    ]
