import pytest
from airflow.utils.trigger_rule import TriggerRule

from radiant.dags import DAGS_DIR, NAMESPACE
from radiant.dags.import_part import (
    build_seq_ids,
    build_tenant_scoped_params,
    tasks_output_processor,
)

_MULTI_TENANT_TASKS = [
    {
        "task_id": 1,
        "deleted": False,
        "experiments": [{"seq_id": 10, "tenant_code": "chop"}, {"seq_id": 11, "tenant_code": "chop"}],
    },
    {"task_id": 2, "deleted": False, "experiments": [{"seq_id": 20, "tenant_code": "chusj"}]},
    {"task_id": 3, "deleted": True, "experiments": [{"seq_id": 30, "tenant_code": "chop"}]},
]


def _by_tenant(rows):
    return {r["tenant_code"]: r for r in rows}


def test_build_tenant_scoped_params_buckets_ids_per_tenant():
    by_tenant = _by_tenant(build_tenant_scoped_params(_MULTI_TENANT_TASKS))

    # Sorted by tenant_code, one payload each.
    assert list(by_tenant) == ["chop", "chusj"]

    chop = by_tenant["chop"]["parameters"]
    assert chop["tenant_code"] == "chop"
    assert chop["seq_ids"] == [10, 11]  # active seq_ids from task 1
    assert chop["task_ids"] == [1]
    assert chop["deleted_seq_ids"] == [30]  # from deleted task 3
    assert chop["deleted_task_ids"] == [3]

    chusj = by_tenant["chusj"]["parameters"]
    assert chusj["seq_ids"] == [20]
    assert chusj["task_ids"] == [2]
    # No deleted rows for chusj -> [-1] fallback keeps `IN (...)` valid.
    assert chusj["deleted_seq_ids"] == [-1]
    assert chusj["deleted_task_ids"] == [-1]


def test_build_tenant_scoped_params_exposes_tenant_code_as_kwarg():
    # Each payload doubles as .expand_kwargs kwargs: top-level tenant_code drives DB routing.
    for row in build_tenant_scoped_params(_MULTI_TENANT_TASKS):
        assert row["tenant_code"] == row["parameters"]["tenant_code"]


@pytest.mark.parametrize(
    "tasks",
    [
        [],
        [{"task_id": 1, "deleted": False, "experiments": []}],
        [{"task_id": 1, "deleted": False, "experiments": None}],
        [{"task_id": 1, "deleted": False, "experiments": [None]}],
    ],
)
def test_build_tenant_scoped_params_no_experiments(tasks):
    assert build_tenant_scoped_params(tasks) == []


@pytest.fixture
def mock_results():
    return [
        [
            (
                1,
                "radiant_germline_annotation",
                "file_1.vcf",
                1,
                "germline",
                1,
                "cnv_1.vcf",
                "exomiser_1.tsv",
                1,
                "wgs",
                "routine",
                "sample_1",
                "tenant1",
                "proband",
                "M",
                "affected",
                False,
            ),
            (
                1,
                "radiant_germline_annotation",
                "file_1.vcf",
                1,
                "germline",
                2,
                None,
                None,
                2,
                "wgs",
                "routine",
                "sample_2",
                "tenant1",
                "role_2",
                "F",
                "not_affected",
                False,
            ),
            (
                2,
                "alignment_germline_variant_calling",
                "file_2.vcf",
                2,
                "germline",
                3,
                "cnv_2.vcf",
                None,
                3,
                "wgs",
                "routine",
                "sample_3",
                "tenant1",
                "role_3",
                "M",
                "affected",
                False,
            ),
        ]
    ]


@pytest.fixture
def mock_descriptions():
    return [
        [
            ("task_id",),
            ("task_type",),
            ("vcf_filepath",),
            ("part",),
            ("analysis_type",),
            ("seq_id",),
            ("cnv_vcf_filepath",),
            ("exomiser_filepath",),
            ("patient_id",),
            ("experimental_strategy",),
            ("request_priority",),
            ("aliquot",),
            ("tenant_code",),
            ("family_role",),
            ("sex",),
            ("affected_status",),
            ("deleted",),
        ]
    ]


def test_tasks_output_processor_returns_correct_tasks(mock_results, mock_descriptions):
    result = tasks_output_processor(mock_results, mock_descriptions)
    assert len(result[0]) == 2
    assert result[0][0]["task_id"] == 1
    assert result[0][1]["task_id"] == 2


def test_tasks_output_processor_handles_empty_results():
    result = tasks_output_processor([[]], [[]])
    assert result == [[]]


def test_dag_is_importable(dag_bag):
    assert f"{NAMESPACE}-import-part" in dag_bag.dags
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-part")
    assert dag is not None


def test_dag_has_no_import_errors(dag_bag):
    assert len(dag_bag.import_errors) == 0


def test_dag_contains_all_tasks(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-part")
    task_ids = [task.task_id for task in dag.tasks]
    expected_tasks = [
        "start",
        "acquire_import_lock",
        "release_import_lock",
        "get_iceberg_namespace",
        "get_tables_to_refresh",
        "fetch_sequencing_experiment_delta",
        "sanity_check_tasks",
        "store_tasks",
        "cleanup_tasks_files",
        "prepare_config",
        "build_tenant_params",
        "extract_tenants",
        "extract_all_tenants",
        "extract_task_ids",
        "checkpoint_after_setup",
        "import_cnv_vcf_k8s",
        "import_somatic_cnv_vcf_k8s",
        "import_snv_vcf",
        "checkpoint_after_vcf_imports",
        "load_exomiser_files",
        "load_exomiser_cnv_files",
        "refresh_iceberg_tables",
        "germline_cnv_occurrence.sanity_check_cnvs",
        "germline_cnv_occurrence.insert_exomiser_cnv",
        "germline_cnv_occurrence.insert_germline_cnv_occurrences",
        "germline_cnv_occurrence.aggregate_germline_cnv_variant_freq",
        "somatic_cnv_occurrence.sanity_check_somatic_cnvs",
        "somatic_cnv_occurrence.insert_somatic_cnv_occurrences",
        "somatic_cnv_occurrence.aggregate_somatic_cnv_variant_freq",
        "insert_variant_hashes",
        "overwrite_snv_tmp_variant",
        "insert_exomiser",
        "insert_germline_snv_comphet",
        "insert_germline_snv_cnv_comphet",
        "checkpoint_after_exomiser",
        "germline_snv_occurrence.insert_germline_snv_occurrence",
        "germline_snv_occurrence.insert_stg_germline_snv_variant_freq",
        "germline_snv_occurrence.aggregate_germline_snv_variant_freq",
        "germline_snv_occurrence.sanity_check_delta_germline_snv",
        "somatic_snv_occurrence.insert_somatic_snv_occurrences",
        "somatic_snv_occurrence.insert_stg_somatic_snv_variant_freq",
        "somatic_snv_occurrence.aggregate_somatic_snv_variant_freq",
        "somatic_snv_occurrence.sanity_check_delta_somatic_snv",
        "snv_variant.sanity_check_any_snv",
        "snv_variant.insert_snv_staging_variant",
        "snv_variant.insert_snv_variant",
        "snv_variant.compute_parts",
        "snv_variant.insert_snv_variant_part",
        "snv_consequence.sanity_check_any_snv",
        "snv_consequence.render_snv_consequence_filter_part_sql",
        "snv_consequence.import_snv_consequence",
        "snv_consequence.import_snv_consequence_filter",
        "snv_consequence.insert_snv_consequence_filter_part",
        "checkpoint_after_variants",
        "checkpoint_after_cnv",
        "delete_sequencing_experiments",
        "update_sequencing_experiment",
        "extract_seq_ids",
        "fetch_gene_coverage_files",
        "load_gene_coverage_files",
        "insert_gene_coverage",
        "check_gene_coverage_files",
    ]
    assert set(task_ids) == set(expected_tasks)


def test_cnv_exomiser_reports_load_into_their_own_table(dag_bag):
    """RAD-181: one load per report type, chained (one StarRocks write at a time), before the CNV occurrences."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-part")
    snv_load = dag.get_task("load_exomiser_files")
    cnv_load = dag.get_task("load_exomiser_cnv_files")

    assert (snv_load.annotation_task_type, snv_load.table) == (
        "radiant_germline_annotation",
        "{{ mapping.starrocks_staging_exomiser }}",
    )
    assert (cnv_load.annotation_task_type, cnv_load.table) == (
        "radiant_germline_cnv_annotation",
        "{{ mapping.starrocks_staging_exomiser_cnv }}",
    )
    assert cnv_load.upstream_task_ids == {"load_exomiser_files", "extract_task_ids", "sanity_check_tasks"}
    assert "refresh_iceberg_tables" in {t.task_id for t in cnv_load.get_flat_relatives(upstream=False)}
    upstream_of_cnv_insert = {
        t.task_id
        for t in dag.get_task("germline_cnv_occurrence.insert_germline_cnv_occurrences").get_flat_relatives(
            upstream=True
        )
    }
    assert "load_exomiser_cnv_files" in upstream_of_cnv_insert


def test_cnv_exomiser_rows_go_to_the_tenant_table_before_the_occurrences(dag_bag):
    """RAD-181: `exomiser_cnv`, the twin of `exomiser`, filled per tenant between the CNV checks and the CNV
    occurrence insert, which copies its best row."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-part")
    insert = dag.get_task("germline_cnv_occurrence.insert_exomiser_cnv")

    assert insert.partial_kwargs["table"] == "{{ mapping.starrocks_exomiser_cnv }}"
    assert insert.upstream_task_ids >= {"germline_cnv_occurrence.sanity_check_cnvs"}
    assert insert.downstream_task_ids == {"germline_cnv_occurrence.insert_germline_cnv_occurrences"}


def test_dag_task_dependencies_are_valid(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-part")
    assert dag.validate() is None

    namespace_task = dag.get_task("get_iceberg_namespace")
    import_cnv_vcf_k8s_task = dag.get_task("import_cnv_vcf_k8s")
    assert namespace_task in import_cnv_vcf_k8s_task.get_flat_relatives(upstream=True)
    import_somatic_cnv_vcf_k8s_task = dag.get_task("import_somatic_cnv_vcf_k8s")
    assert namespace_task in import_somatic_cnv_vcf_k8s_task.get_flat_relatives(upstream=True)

    # The somatic CNV group is chained after the germline one, so its short-circuit carries
    # `trigger_rule=NONE_FAILED` to survive a germline-only part skipping the germline insert.
    assert (
        "somatic_cnv_occurrence.sanity_check_somatic_cnvs"
        in dag.get_task("germline_cnv_occurrence.aggregate_germline_cnv_variant_freq").downstream_task_ids
    )

    # RAD-120: each CNV frequency recompute runs after its occurrence insert, and is skipped with it.
    for kind in ("germline", "somatic"):
        aggregate = dag.get_task(f"{kind}_cnv_occurrence.aggregate_{kind}_cnv_variant_freq")
        assert aggregate.upstream_task_ids == {
            f"{kind}_cnv_occurrence.insert_{kind}_cnv_occurrences",
            "extract_tenants",
        }
        assert aggregate.trigger_rule == TriggerRule.ALL_SUCCESS
    assert dag.get_task("somatic_cnv_occurrence.sanity_check_somatic_cnvs").trigger_rule == TriggerRule.NONE_FAILED

    # Phase 5 opens once Phase 4 is fully complete, so both CNV groups sit behind every SNV group --
    # `nb_snv` needs the occurrences and `snv__staging_variant`, and the rest is for legibility.
    assert "germline_cnv_occurrence.sanity_check_cnvs" in dag.get_task("checkpoint_after_variants").downstream_task_ids
    upstream_ids = {
        t.task_id for t in dag.get_task("germline_cnv_occurrence.sanity_check_cnvs").get_flat_relatives(upstream=True)
    }
    assert "germline_snv_occurrence.insert_germline_snv_occurrence" in upstream_ids
    assert "somatic_snv_occurrence.insert_somatic_snv_occurrences" in upstream_ids
    assert "snv_variant.insert_snv_staging_variant" in upstream_ids
    assert "snv_consequence.insert_snv_consequence_filter_part" in upstream_ids

    # Defensive here, load-bearing on the somatic side: `checkpoint_after_variants` already absorbs the
    # skips of an SNV-less part, so Phase 5's direct upstream succeeds either way.
    assert dag.get_task("germline_cnv_occurrence.sanity_check_cnvs").trigger_rule == TriggerRule.NONE_FAILED

    # RAD-605: the SNV x CNV pairs are rebuilt after both CNV groups, and run when they skip.
    pairs = dag.get_task("insert_germline_snv_cnv_comphet")
    assert "somatic_cnv_occurrence.aggregate_somatic_cnv_variant_freq" in pairs.upstream_task_ids
    assert pairs.trigger_rule == TriggerRule.NONE_FAILED

    # Phase 5 closes the run: its checkpoint gates the sequencing-experiment updates.
    assert pairs.downstream_task_ids == {"checkpoint_after_cnv"}
    checkpoint_cnv_downstream = dag.get_task("checkpoint_after_cnv").downstream_task_ids
    assert {"delete_sequencing_experiments", "update_sequencing_experiment"} == checkpoint_cnv_downstream

    # What keeps `insert_variant_hashes` alive is an implicit edge: `parameters` is a template field, so the
    # `extract_task_ids` XComArg is a real upstream.
    assert "insert_variant_hashes" in dag.get_task("extract_task_ids").downstream_task_ids

    # `compute_parts` is only referenced through `.partial(parameters=...)`; the edge exists because
    # `parameters` is a template field, so `MappedOperator` applies the XComArg relationship.
    assert "snv_variant.insert_snv_variant_part" in dag.get_task("snv_variant.compute_parts").downstream_task_ids

    # Only the consequence filter is still pooled across every tenant.
    all_tenants_downstream = dag.get_task("extract_all_tenants").downstream_task_ids
    assert "snv_consequence.render_snv_consequence_filter_part_sql" in all_tenants_downstream
    assert not any(task_id.startswith("snv_variant.") for task_id in all_tenants_downstream)

    # S3 mutex lock (design/SJRA-1811-opendatalake-integration.md)
    assert dag.get_task("acquire_import_lock").downstream_task_ids == {"start", "release_import_lock"}
    release_lock_task = dag.get_task("release_import_lock")
    assert release_lock_task.upstream_task_ids == {
        "acquire_import_lock",
        "delete_sequencing_experiments",
        "update_sequencing_experiment",
    }
    # A teardown of the acquire, not a plain ALL_DONE task: it still releases after a failure (this DAG
    # runs once per partition and fails routinely, and holding the mutex through a failure took every
    # partition behind it down too), but Airflow leaves teardowns out of the run state. As a plain
    # ALL_DONE leaf it succeeded after any failure and the run ended in success (RAD-133). The
    # re-annotation DAG is the opposite case and still holds on failure.
    assert release_lock_task.is_teardown
    assert release_lock_task.trigger_rule == TriggerRule.ALL_DONE_SETUP_SUCCESS
    assert dag.get_task("acquire_import_lock").is_setup
    assert "acquire_import_lock" in release_lock_task.upstream_task_ids
    assert release_lock_task.downstream_task_ids == set()


def test_failed_task_fails_the_run(dag_bag):
    """The run state comes from the leaves. The lock release must not be the one deciding it (RAD-133)."""
    from collections import namedtuple

    from airflow.models.dagrun import DagRun

    _TI = namedtuple("_TI", ["task_id", "state"])

    dag = dag_bag.get_dag(f"{NAMESPACE}-import-part")
    tis = [_TI(t.task_id, None) for t in dag.tasks]
    leaves = {ti.task_id for ti in DagRun._tis_for_dagrun_state(None, dag=dag, tis=tis)}
    assert "release_import_lock" not in leaves
    assert {"delete_sequencing_experiments", "update_sequencing_experiment"} <= leaves
    # RAD-315: the gene coverage check is a leaf, so a bad covgene file fails the run.
    assert "check_gene_coverage_files" in leaves


def test_only_one_partition_imports_at_a_time(dag_bag):
    """The `import_mutex` lock is the backstop, not the scheduler -- two concurrent runs race it and the
    loser fails outright.

    Pinned on the DAG rather than left to the caller's `import_part` pool: that pool sits on the mapped
    trigger in `import_radiant`, so it does nothing for a manual or API-triggered run, and nothing at all
    while the trigger is deferred (a deferred task holds no pool slot unless the pool has
    `include_deferred` -- apache/airflow#40528). See `radiant/dags/docs/import_part.md`.
    """
    assert dag_bag.get_dag(f"{NAMESPACE}-import-part").max_active_runs == 1


def test_build_seq_ids_splits_live_and_deleted_experiments_of_all_tenants():
    assert build_seq_ids(_MULTI_TENANT_TASKS) == {"seq_ids": [10, 11, 20], "deleted_seq_ids": [30]}


def test_build_seq_ids_without_experiments_never_renders_an_empty_in_list():
    assert build_seq_ids([{"task_id": 1, "deleted": False, "experiments": []}]) == {
        "seq_ids": [-1],
        "deleted_seq_ids": [-1],
    }


def test_gene_coverage_loads_in_phase_3_like_exomiser(dag_bag):
    """RAD-315: the shared load after the Exomiser loads, the per-tenant insert after insert_exomiser, in the serial
    Phase 3 chain (one StarRocks write at a time). The check that fails the run with the bad files is a leaf."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-part")

    for upstream, downstream in (
        ("load_exomiser_cnv_files", "fetch_gene_coverage_files"),
        ("fetch_gene_coverage_files", "load_gene_coverage_files"),
        ("load_gene_coverage_files", "refresh_iceberg_tables"),
        ("insert_exomiser", "insert_gene_coverage"),
        ("insert_gene_coverage", "insert_germline_snv_comphet"),
        ("insert_gene_coverage", "check_gene_coverage_files"),
        ("load_gene_coverage_files", "check_gene_coverage_files"),
        ("extract_seq_ids", "fetch_gene_coverage_files"),
        ("extract_seq_ids", "load_gene_coverage_files"),
    ):
        assert downstream in dag.get_task(upstream).downstream_task_ids, (upstream, downstream)

    assert dag.get_task("check_gene_coverage_files").downstream_task_ids == set()
    assert "load_gene_coverage_files" not in dag.get_task("checkpoint_after_vcf_imports").downstream_task_ids

    load = dag.get_task("load_gene_coverage_files")
    assert load.table == "{{ mapping.starrocks_staging_gene_coverage }}"
    insert = dag.get_task("insert_gene_coverage")
    assert insert.partial_kwargs["table"] == "{{ mapping.starrocks_gene_coverage }}"
    assert insert.partial_kwargs["max_active_tis_per_dagrun"] == 1


@pytest.mark.parametrize(
    "tasks, expected",
    [
        ([{"task_type": "alignment_somatic_variant_calling", "deleted": False}], True),
        # A part holding only deleted tumor-only runs still runs the swap that purges their CNVs.
        ([{"task_type": "alignment_somatic_variant_calling", "deleted": True}], True),
        ([{"task_type": "radiant_somatic_annotation"}, {"task_type": "alignment_somatic_variant_calling"}], True),
        # RAD-272: the type of the contract before 2026-11-10 no longer loads somatic CNVs.
        ([{"task_type": "tumor_only_variant_calling"}], False),
        ([{"task_type": "radiant_somatic_annotation"}], False),
        ([{"task_type": "alignment_germline_variant_calling"}], False),
        ([], False),
    ],
    ids=[
        "tumor-only-run",
        "deleted-tumor-only-run",
        "with-annotation",
        "old-type",
        "annotation-only",
        "germline-alignment",
        "no-task",
    ],
)
def test_sanity_check_somatic_cnvs_runs_on_the_tumor_only_run_only(dag_bag, tasks, expected):
    check = dag_bag.get_dag(f"{NAMESPACE}-import-part").get_task("somatic_cnv_occurrence.sanity_check_somatic_cnvs")
    assert check.python_callable(tasks) is expected


_GERMLINE_SNV_CHECK = "germline_snv_occurrence.sanity_check_delta_germline_snv"
_SOMATIC_SNV_CHECK = "somatic_snv_occurrence.sanity_check_delta_somatic_snv"
_ANY_SNV_CHECKS = ("snv_variant.sanity_check_any_snv", "snv_consequence.sanity_check_any_snv")


@pytest.mark.parametrize(
    "task_type, checks",
    [
        ("radiant_germline_annotation", (_GERMLINE_SNV_CHECK, *_ANY_SNV_CHECKS)),
        ("radiant_somatic_annotation", (_SOMATIC_SNV_CHECK, *_ANY_SNV_CHECKS)),
    ],
    ids=["germline", "somatic"],
)
@pytest.mark.parametrize("deleted", [False, True], ids=["live", "deleted"])
def test_snv_checks_run_the_swaps_of_a_part_holding_an_snv_task(dag_bag, task_type, checks, deleted):
    """A part holding only deleted SNV tasks still runs the swaps, which purge their rows."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-part")
    tasks = [{"task_type": task_type, "deleted": deleted}]
    for check in (_GERMLINE_SNV_CHECK, _SOMATIC_SNV_CHECK, *_ANY_SNV_CHECKS):
        assert dag.get_task(check).python_callable(tasks) is (check in checks), check


@pytest.mark.parametrize(
    "sql_file, partition",
    [
        ("germline_snv_staging_variant_freq_insert.sql", "PARTITION (tenant_code = %(tenant_code)s, part = %(part)s)"),
        ("somatic_snv_staging_variant_freq_insert.sql", "PARTITION (tenant_code = %(tenant_code)s, part = %(part)s)"),
        ("snv_variant_part_insert_part.sql", "PARTITION (part = %(variant_part)s)"),
        ("snv_consequence_filter_insert_part.sql", "PARTITION (part = %(part)s)"),
    ],
)
def test_per_part_inserts_overwrite_their_named_partition(sql_file, partition):
    """A dynamic overwrite replaces only the partitions the result holds: a part left with no row kept its old
    rows. A named partition is emptied."""
    sql = (DAGS_DIR / "sql" / "radiant" / sql_file).read_text()
    assert partition in sql
    assert "dynamic_overwrite" not in sql
