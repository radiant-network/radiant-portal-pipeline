import re
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException, AirflowSkipException, TaskDeferred

from radiant.tasks.starrocks.operator import (
    RadiantLoadExomiserOperator,
    RadiantSnvCnvComphetOperator,
    RadiantStarRocksBaseOperator,
    RadiantStarRocksOperator,
    RadiantStarRocksPartitionSwapOperator,
    SubmitTaskOptions,
    SwapPartition,
    rows_output_processor,
)
from radiant.tasks.starrocks.trigger import StarRocksTaskCompleteTrigger

# Pin the shared database so mapping assertions don't depend on the process environment.
_SHARED_CONF = {"RADIANT_TABLES_DATABASE": "radiant"}


def _ctx(conf, ti=None):
    return {"dag_run": SimpleNamespace(conf=conf), "ti": ti}


@pytest.mark.parametrize(
    "sql, submit_task_option, expected_sql, expected_task_name",
    [
        (
            "SELECT * FROM table",
            SubmitTaskOptions(3600, 10, False, "auto"),
            "submit /*+set_var(query_timeout=3600, insert_timeout=3600, enable_spill=False, spill_mode=auto)*/",
            "Radiant_Operator_Task_",
        ),
        (
            "SELECT * FROM table",
            None,
            "SELECT * FROM table",
            None,
        ),
    ],
)
def test_basic_prepare_sql(
    sql,
    submit_task_option,
    expected_sql,
    expected_task_name,
):
    result_sql, result_task_name = RadiantStarRocksBaseOperator._prepare_sql(
        sql=sql,
        submit_task_options=submit_task_option,
    )
    result_sql = re.sub(r"\s+", "", result_sql.strip())
    expected_sql = re.sub(r"\s+", "", expected_sql.strip())
    assert result_sql.startswith(expected_sql)
    if expected_task_name:
        assert result_task_name.startswith(expected_task_name)
    else:
        assert result_task_name is None


def test_prepare_sql_with_extra_args():
    _result = RadiantStarRocksBaseOperator._prepare_sql(
        sql="SELECT * FROM table",
        submit_task_options=SubmitTaskOptions(max_query_timeout=42, enable_spill=False, extra_args={"foo": "bar"}),
    )
    assert re.sub(r"\s+", "", _result[0].strip()) == re.sub(
        r"\s+",
        "",
        f"""
            submit /*+set_var(
            query_timeout=42,
            insert_timeout=42,
            enable_spill=False,
            spill_mode=auto, 
            foo=bar
            )*/ task {_result[1]} as
            SELECT * FROM table
        """.strip(),
    )


@pytest.mark.parametrize(
    "operator_cls, kwargs",
    [
        (RadiantStarRocksBaseOperator, {"task_id": "test_task"}),
        (RadiantStarRocksOperator, {"task_id": "test_task", "sql": "SELECT 1"}),
        (
            RadiantStarRocksPartitionSwapOperator,
            {"task_id": "test_task", "table": "foo", "insert_partition_sql": "bar"},
        ),
    ],
)
def test_operator_retry_configuration(operator_cls, kwargs):
    op = operator_cls(**kwargs)
    assert op.retries == 3
    assert op.retry_delay.total_seconds() == 15


def test_prepare_context_routes_per_tenant_mapping():
    op = RadiantStarRocksOperator(task_id="t", sql="SELECT 1", tenant_code="chop")
    mapping = op.prepare_template_context(_ctx(_SHARED_CONF))["mapping"]
    assert mapping["starrocks_germline_snv_occurrence"] == "chop_tenant.germline__snv__occurrence"
    assert mapping["starrocks_snv_variant"] == "chop_tenant.snv__variant"
    # Base tables stay in the shared database.
    assert mapping["starrocks_snv_staging_variant"] == "radiant.snv__staging_variant"


def test_prepare_context_without_tenant_uses_base_db():
    op = RadiantStarRocksOperator(task_id="t", sql="SELECT 1")
    ctx = op.prepare_template_context(_ctx(_SHARED_CONF))
    assert ctx["mapping"]["starrocks_germline_snv_occurrence"] == "radiant.germline__snv__occurrence"
    assert "tenants" not in ctx


def _native_env():
    from jinja2.nativetypes import NativeEnvironment

    return NativeEnvironment()


# Regression: mapped operators (.expand / .expand_kwargs) bypass render_template_fields and call
# _do_render_template_fields directly, so the Radiant context (mapping/tenant_code) must be injected
# there too — otherwise '{{ mapping.* }}' is undefined when a mapped task renders.
def test_mapped_render_injects_mapping_and_tenant_code():
    op = RadiantStarRocksOperator(
        task_id="t",
        sql="INSERT INTO {{ mapping.starrocks_germline_snv_occurrence }} "
        "SELECT '{{ tenant_code }}' FROM {{ mapping.starrocks_snv_staging_variant }}",
        tenant_code="chop",
    )
    op._do_render_template_fields(op, op.template_fields, _ctx(_SHARED_CONF), _native_env(), set())
    # Per-tenant table routes to <tenant>_db; base table stays in the shared database; tenant_code resolves.
    assert "chop_tenant.germline__snv__occurrence" in op.sql
    assert "radiant.snv__staging_variant" in op.sql
    assert "'chop'" in op.sql


def _deferred(submit_task_options):
    op = RadiantStarRocksOperator(task_id="t", sql="SELECT 1", submit_task_options=submit_task_options)
    with patch.object(op, "get_db_hook", return_value=MagicMock()), pytest.raises(TaskDeferred) as exc:
        op.submit_query({}, sql="SELECT 1", method_name="_is_complete")
    return exc.value


# Regression: poll_interval used to be dropped on the floor — submit_query hardcoded sleep_time=30.
def test_submit_query_uses_configured_poll_interval():
    deferred = _deferred(SubmitTaskOptions(max_query_timeout=3600, poll_interval=10, sync_wait=0))

    assert isinstance(deferred.trigger, StarRocksTaskCompleteTrigger)
    assert deferred.trigger.serialize()[1]["sleep_time"] == 10


# Regression: no defer timeout meant a wedged or restarted triggerer left the task deferred forever.
def test_submit_query_sets_defer_timeout_from_query_timeout():
    deferred = _deferred(SubmitTaskOptions(max_query_timeout=3600, poll_interval=10, sync_wait=0))

    assert deferred.timeout.total_seconds() == 3600 + SubmitTaskOptions.DEFER_TIMEOUT_MARGIN


def test_submit_query_honours_explicit_defer_timeout():
    deferred = _deferred(SubmitTaskOptions(max_query_timeout=3600, poll_interval=10, defer_timeout=120, sync_wait=0))

    assert deferred.timeout.total_seconds() == 120


def _submit_with_task_runs(rows, sync_wait=60):
    """Run submit_query against a fake `task_runs` that returns `rows` in turn, without sleeping."""
    op = RadiantStarRocksOperator(
        task_id="t", sql="SELECT 1", submit_task_options=SubmitTaskOptions(poll_interval=10, sync_wait=sync_wait)
    )
    with (
        patch.object(op, "get_db_hook", return_value=MagicMock()),
        patch.object(StarRocksTaskCompleteTrigger, "_fetch_last_run", side_effect=rows) as fetch,
        patch("radiant.tasks.starrocks.operator.time.sleep"),
    ):
        op.submit_query({}, sql="SELECT 1", method_name="_is_complete")
    return fetch


def test_submit_query_completes_in_the_worker_when_the_task_ends_within_the_wait():
    fetch = _submit_with_task_runs([None, ("RUNNING", None), ("SUCCESS", None)])

    assert fetch.call_count == 3


def test_submit_query_raises_in_the_worker_when_the_task_fails_within_the_wait():
    with pytest.raises(AirflowException, match="boom"):
        _submit_with_task_runs([("FAILED", "boom")])


def test_submit_query_defers_when_the_task_outlives_the_wait():
    with (
        patch("radiant.tasks.starrocks.operator.time.monotonic", side_effect=[0, 0, 61]),
        pytest.raises(TaskDeferred),
    ):
        _submit_with_task_runs([("RUNNING", None)], sync_wait=60)


def test_sync_wait_reads_its_env_var(monkeypatch):
    monkeypatch.setenv("RADIANT_STARROCKS_SYNC_WAIT_SECONDS", "42")
    assert SubmitTaskOptions().sync_wait == 42

    monkeypatch.delenv("RADIANT_STARROCKS_SYNC_WAIT_SECONDS")
    assert SubmitTaskOptions().sync_wait == 300


def test_mapped_render_partition_swap_resolves_table_per_tenant():
    op = RadiantStarRocksPartitionSwapOperator(
        task_id="t",
        table="{{ mapping.starrocks_germline_cnv_occurrence }}",
        tenant_code="chusj",
        parameters={"tenant_code": "chusj", "seq_ids": [1]},
        insert_partition_sql="SELECT 1",
        swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
    )
    op._do_render_template_fields(op, op.template_fields, _ctx(_SHARED_CONF), _native_env(), set())
    assert op.table == "chusj_tenant.germline__cnv__occurrence"


def test_rows_output_processor_keys_each_row_by_column_name():
    results = [[(1, "radiant"), (2, "qlin")]]
    descriptions = [[("case_id", 3, None), ("tenant_code", 253, None)]]
    assert rows_output_processor(results, descriptions) == [
        [{"case_id": 1, "tenant_code": "radiant"}, {"case_id": 2, "tenant_code": "qlin"}]
    ]


def test_rows_output_processor_handles_an_empty_result():
    assert rows_output_processor([[]], [[("case_id", 3, None)]]) == [[]]


def _experiment(seq_id, family_role):
    return {
        "seq_id": seq_id,
        "patient_id": seq_id,
        "aliquot": f"SA{seq_id}",
        "tenant_code": "test",
        "family_role": family_role,
        "affected_status": "affected",
        "sex": "female",
        "experimental_strategy": "wgs",
    }


def _annotation_task(task_id, exomiser_filepath, experiments):
    return {
        "task_id": task_id,
        "task_type": "radiant_germline_annotation",
        "part": 5,
        "analysis_type": "germline",
        "experiments": experiments,
        "deleted": False,
        "vcf_filepath": f"s3://test/{task_id}.vcf.gz",
        "exomiser_filepath": exomiser_filepath,
    }


def _run_exomiser_load(tasks, **kwargs):
    op = RadiantLoadExomiserOperator(
        task_id="t",
        table="radiant.raw_exomiser",
        swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
        parameters={"task_ids": [1], "deleted_task_ids": [-1]},
        tasks=tasks,
        **kwargs,
    )
    hook = MagicMock()
    cursor = hook.get_conn.return_value.cursor.return_value.__enter__.return_value
    with (
        patch.object(op, "get_db_hook", return_value=hook),
        patch.object(op, "render_template", side_effect=lambda content, *_: content),
        patch.object(op, "verify_load_status"),
    ):
        op.run_insert(context={}, partition_exists=False)
    return [call.args[1] for call in cursor.execute.call_args_list]


def test_exomiser_load_reads_the_file_of_the_annotation_task_and_tags_the_proband():
    """The annotation task holds every family member; the Exomiser rows get the proband's
    seq_id and the annotation task id."""
    loads = _run_exomiser_load(
        [
            _annotation_task(
                11,
                "s3://test/CA1.exomiser.variants.tsv",
                [_experiment(102, "mother"), _experiment(101, "proband"), _experiment(103, "father")],
            )
        ]
    )

    assert loads == [
        {
            "part": "5",
            "seq_id_0": 101,
            "task_id_0": 11,
            "tenant_code_0": "test",
            "filepath_0": "s3://test/CA1.exomiser.variants.tsv",
        }
    ]


def test_exomiser_load_skips_tasks_without_exomiser_file():
    loads = _run_exomiser_load(
        [
            _annotation_task(11, None, [_experiment(101, "proband")]),
            {
                "task_id": 12,
                "task_type": "alignment_germline_variant_calling",
                "part": 5,
                "analysis_type": "germline",
                "experiments": [_experiment(101, "proband")],
                "deleted": False,
                "cnv_vcf_filepath": "s3://test/12.cnv.vcf.gz",
            },
        ]
    )

    assert loads == []


def test_exomiser_load_skips_deleted_tasks():
    """A deleted task's file may be gone from S3, and the copy step drops its rows anyway."""
    deleted = _annotation_task(11, "s3://test/CA1.exomiser.variants.tsv", [_experiment(101, "proband")])
    deleted["deleted"] = True

    assert _run_exomiser_load([deleted]) == []


def _run_exomiser_load_swap(tasks, *, partition_exists):
    op = RadiantLoadExomiserOperator(
        task_id="t",
        table="radiant.raw_exomiser",
        swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
        parameters={"task_ids": [11], "deleted_task_ids": [11]},
        tasks=tasks,
    )
    with (
        patch.object(op, "get_db_hook", return_value=MagicMock()),
        patch.object(op, "render_template", side_effect=lambda content, *_: content),
        patch.object(op, "verify_load_status"),
        patch.object(op, "swap_partitions") as swap,
    ):
        op.run_insert(context={}, partition_exists=partition_exists)
    return swap


def test_exomiser_load_without_files_still_swaps_the_copied_partition():
    """The copy step dropped the rows of this run's tasks: without the swap, a deleted task's rows would stay."""
    deleted = _annotation_task(11, "s3://test/CA1.exomiser.variants.tsv", [_experiment(101, "proband")])
    deleted["deleted"] = True

    _run_exomiser_load_swap([deleted], partition_exists=True).assert_called_once()


def test_exomiser_load_without_files_and_without_partition_does_not_swap():
    _run_exomiser_load_swap([], partition_exists=False).assert_not_called()


def test_exomiser_load_without_proband_raises():
    task = _annotation_task(11, "s3://test/CA1.exomiser.variants.tsv", [_experiment(102, "mother")])

    with pytest.raises(ValueError, match=r"No proband found in task \[11\]"):
        _run_exomiser_load([task])


def _cnv_annotation_task(task_id, exomiser_filepath, experiments):
    return {
        "task_id": task_id,
        "task_type": "radiant_germline_cnv_annotation",
        "part": 5,
        "analysis_type": "germline",
        "experiments": experiments,
        "deleted": False,
        "cnv_vcf_filepath": f"s3://test/{task_id}.cnv.slivar.vcf.gz",
        "exomiser_filepath": exomiser_filepath,
    }


def _run_cnv_exomiser_load(tasks):
    op = RadiantLoadExomiserOperator(
        task_id="t",
        table="radiant.raw_exomiser_cnv",
        swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
        parameters={"task_ids": [1], "deleted_task_ids": [-1]},
        tasks=tasks,
        annotation_task_type="radiant_germline_cnv_annotation",
    )
    hook = MagicMock()
    cursor = hook.get_conn.return_value.cursor.return_value.__enter__.return_value
    with (
        patch.object(op, "get_db_hook", return_value=hook),
        patch.object(op, "render_template", side_effect=lambda content, *_: content),
        patch.object(op, "verify_load_status"),
    ):
        op.run_insert(context={}, partition_exists=False)
    return op, [call.args for call in cursor.execute.call_args_list]


def test_cnv_exomiser_load_reads_the_cnv_annotation_task_and_tags_the_proband():
    """RAD-181: the CNV report of the CNV annotation task, tagged with the proband's seq_id and the task id, through
    the CNV load (`raw_exomiser_cnv`)."""
    op, loads = _run_cnv_exomiser_load(
        [
            _cnv_annotation_task(
                21,
                "s3://test/CA1.S1.exomiser.variants.tsv",
                [_experiment(102, "mother"), _experiment(101, "proband"), _experiment(103, "father")],
            )
        ]
    )

    assert op.sql == "sql/radiant/staging_exomiser_cnv_load.sql"
    assert len(loads) == 1
    sql, params = loads[0]
    assert params == {
        "part": "5",
        "seq_id_0": 101,
        "task_id_0": 21,
        "tenant_code_0": "test",
        "filepath_0": "s3://test/CA1.S1.exomiser.variants.tsv",
    }
    assert sql == op.sql


def test_cnv_exomiser_load_never_reads_an_snv_annotation_task():
    _, loads = _run_cnv_exomiser_load(
        [_annotation_task(11, "s3://test/CA1.exomiser.variants.tsv", [_experiment(101, "proband")])]
    )

    assert loads == []


def test_snv_exomiser_load_never_reads_a_cnv_annotation_task():
    loads = _run_exomiser_load(
        [_cnv_annotation_task(21, "s3://test/CA1.S1.exomiser.variants.tsv", [_experiment(101, "proband")])]
    )

    assert loads == []


def test_snv_exomiser_load_keeps_its_sql_and_label():
    op = RadiantLoadExomiserOperator(
        task_id="t",
        table="radiant.raw_exomiser",
        swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
        tasks=[],
    )

    assert (op.sql, op.label_prefix) == ("sql/radiant/staging_exomiser_load.sql", "load_exomiser")


def test_cnv_exomiser_load_skips_deleted_tasks_and_tasks_without_report():
    deleted = _cnv_annotation_task(21, "s3://test/CA1.S1.exomiser.variants.tsv", [_experiment(101, "proband")])
    deleted["deleted"] = True

    _, loads = _run_cnv_exomiser_load(
        [deleted, _cnv_annotation_task(22, None, [_experiment(201, "proband")])],
    )

    assert loads == []


def test_exomiser_load_rejects_a_task_type_without_exomiser_report():
    with pytest.raises(ValueError, match=r"No Exomiser load for task type \[alignment_germline_variant_calling\]"):
        RadiantLoadExomiserOperator(
            task_id="t",
            table="radiant.raw_exomiser",
            swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
            tasks=[],
            annotation_task_type="alignment_germline_variant_calling",
        )


def _run_exomiser_batches(tasks, *, files_per_load, partition_exists):
    op = RadiantLoadExomiserOperator(
        task_id="t",
        table="radiant.raw_exomiser",
        swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
        tasks=tasks,
        files_per_load=files_per_load,
    )
    hook = MagicMock()
    cursor = hook.get_conn.return_value.cursor.return_value.__enter__.return_value
    contexts = []

    def render(content, ctx, *_):
        contexts.append(ctx)
        return content

    with (
        patch.object(op, "get_db_hook", return_value=hook),
        patch.object(op, "render_template", side_effect=render),
        patch.object(op, "verify_load_status") as verify,
        patch.object(op, "swap_partitions") as swap,
    ):
        op.run_insert(context={}, partition_exists=partition_exists)
    # Each job is waited for before the next one starts.
    assert [call.args[0] for call in verify.call_args_list] == [c["load_label"] for c in contexts]
    return contexts, [call.args[1] for call in cursor.execute.call_args_list], swap


def test_exomiser_load_loads_the_reports_in_batches():
    tasks = [
        _annotation_task(10 + i, f"s3://test/CA{i}.exomiser.variants.tsv", [_experiment(100 + i, "proband")])
        for i in range(5)
    ]

    contexts, loads, swap = _run_exomiser_batches(tasks, files_per_load=2, partition_exists=True)

    assert [c["file_count"] for c in contexts] == [2, 2, 1]
    assert {(c["table_name"], c["temporary_partition_clause"]) for c in contexts} == {
        ("raw_exomiser", "TEMPORARY PARTITION (tp5)")
    }
    assert [c["load_label"].rsplit("_", 1)[0] for c in contexts] == [
        "load_exomiser_10_100_2",
        "load_exomiser_12_102_2",
        "load_exomiser_14_104_1",
    ]
    assert loads[1] == {
        "part": "5",
        "seq_id_0": 102,
        "task_id_0": 12,
        "tenant_code_0": "test",
        "filepath_0": "s3://test/CA2.exomiser.variants.tsv",
        "seq_id_1": 103,
        "task_id_1": 13,
        "tenant_code_1": "test",
        "filepath_1": "s3://test/CA3.exomiser.variants.tsv",
    }
    swap.assert_called_once()


def test_exomiser_load_into_a_new_partition_loads_without_temporary_partition_nor_swap():
    tasks = [_annotation_task(11, "s3://test/CA1.exomiser.variants.tsv", [_experiment(101, "proband")])]

    contexts, loads, swap = _run_exomiser_batches(tasks, files_per_load=100, partition_exists=False)

    assert [(c["file_count"], c["temporary_partition_clause"]) for c in contexts] == [(1, "")]
    assert len(loads) == 1
    swap.assert_not_called()


def test_exomiser_load_defaults_to_100_reports_per_load():
    op = RadiantLoadExomiserOperator(
        task_id="t",
        table="radiant.raw_exomiser",
        swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
        tasks=[],
    )

    assert op.files_per_load == 100


def test_exomiser_load_rejects_an_empty_batch_size():
    with pytest.raises(ValueError, match="files_per_load must be at least 1"):
        RadiantLoadExomiserOperator(
            task_id="t",
            table="radiant.raw_exomiser",
            swap_partition=SwapPartition(partition="5", copy_partition_sql="SELECT 1"),
            tasks=[],
            files_per_load=0,
        )


@pytest.mark.parametrize("skip_if", [True, "True"])
def test_snv_cnv_comphet_operator_skips_on_a_closed_gate(skip_if):
    op = RadiantSnvCnvComphetOperator(task_id="t", tenant_code="chop", skip_if=skip_if)
    with patch.object(op, "get_db_hook") as hook, pytest.raises(AirflowSkipException):
        op.execute(_ctx(_SHARED_CONF))
    hook.assert_not_called()


def test_snv_cnv_comphet_operator_rebuilds_the_tables_of_its_tenant():
    op = RadiantSnvCnvComphetOperator(task_id="t", tenant_code="chop", skip_if="False")
    with (
        patch.object(op, "get_db_hook", return_value=MagicMock()) as hook,
        patch("radiant.tasks.starrocks.operator.rebuild_snv_cnv_comphet") as rebuild,
    ):
        op.execute(_ctx(_SHARED_CONF))
    _, mapping, tenant_code = rebuild.call_args.args
    assert tenant_code == "chop"
    assert mapping["starrocks_germline_snv_cnv_comphet"] == "chop_tenant.germline__snv_cnv__comphet"
    hook.return_value.get_conn.return_value.close.assert_called_once()
