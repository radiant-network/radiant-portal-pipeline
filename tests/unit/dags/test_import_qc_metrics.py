DAG_ID = "radiant-import-qc-metrics"


def test_it_decides_and_journals_its_items_like_the_other_pipelines(dag_bag):
    dag = dag_bag.get_dag(DAG_ID)
    assert dag.get_task("decide").upstream_task_ids == {"fetch_facts"}
    assert dag.get_task("journal").upstream_task_ids == {"decide"}
    # QC does not move case statuses.
    assert not [t for t in dag.task_ids if t.startswith("set_processing")]
    assert set(dag.params) == {"task_ids", "excluded_tenants"}


def test_the_load_runs_under_the_import_mutex_released_whatever_happens(dag_bag):
    dag = dag_bag.get_dag(DAG_ID)
    assert dag.get_task("acquire_import_lock").upstream_task_ids == {"has_tasks"}
    assert dag.get_task("load_qc_metrics").upstream_task_ids == {"acquire_import_lock", "decide"}
    release = dag.get_task("release_import_lock")
    assert release.upstream_task_ids == {"acquire_import_lock", "load_qc_metrics"}
    assert release.is_teardown


def test_the_outcomes_are_journaled_whatever_the_load_did(dag_bag):
    dag = dag_bag.get_dag(DAG_ID)
    journal = dag.get_task("journal_outcomes")
    assert journal.upstream_task_ids == {"load_qc_metrics", "decide"}
    assert journal.is_teardown
    # A leaf that is no teardown: an S3 error turns the run red.
    check = dag.get_task("check_qc_metrics_files")
    assert check.upstream_task_ids == {"load_qc_metrics"}
    assert not check.is_teardown and not check.downstream_task_ids
