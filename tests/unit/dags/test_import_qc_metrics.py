DAG_ID = "radiant-import-qc-metrics"


def test_the_load_runs_under_the_import_mutex_released_whatever_happens(dag_bag):
    dag = dag_bag.get_dag(DAG_ID)
    assert dag.get_task("load_qc_metrics").upstream_task_ids == {"acquire_import_lock"}
    release = dag.get_task("release_import_lock")
    assert release.upstream_task_ids == {"acquire_import_lock", "load_qc_metrics"}
    assert release.is_teardown


def test_the_bad_files_fail_the_run_after_the_load(dag_bag):
    dag = dag_bag.get_dag(DAG_ID)
    assert dag.get_task("check_qc_metrics_files").upstream_task_ids == {"load_qc_metrics"}
