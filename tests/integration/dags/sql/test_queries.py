import itertools
import os

import jinja2

from radiant.dags import DAGS_DIR
from radiant.tasks.data.radiant_tables import STARROCKS_RADIANT_PER_TENANT_MAPPING, RadiantConfigKeys
from tests.integration.conftest import TENANT_CODE

_SQL_DIR = os.path.join(DAGS_DIR, "sql")

_RADIANT_INIT_DIR = os.path.join(_SQL_DIR, "radiant", "init")
_RADIANT_INSERT_DIR = os.path.join(_SQL_DIR, "radiant")
_OPEN_DATA_INIT_DIR = os.path.join(_SQL_DIR, "open_data", "init")
_OPEN_DATA_INSERT_DIR = os.path.join(_SQL_DIR, "open_data")

_MOCK_PARAMS = {
    "part": 0,
    "variant_part": 1,
    "part_lower": 0,
    "part_upper": 10,
    "case_id": 1,
    "seq_id": 1,
    "seq_ids": [1, 2, 3],
    "task_ids": [1, 2, 3],
    "deleted_task_ids": [4, 5, 6],
    "deleted_seq_ids": [4, 5, 6],
    "family_id": 1,
    "task_type": "radiant_germline_annotation",
    "task_id": 1,
    "analysis_type": "wgs",
    "aliquot": "SA0001",
    "patient_id": 3,
    "experimental_strategy": "wgs",
    "request_priority": "routine",
    "vcf_filepath": "s3+http://vcf/test.vcf.gz",
    "cnv_vcf_filepath": "s3+http://vcf/test.vcf.gz",
    "exomiser_filepath": ["s3+http://tsv/test.tsv.gz"],
    "sex": "male",
    "family_role": "proband",
    "affected_status": "affected",
    "histology_type": "normal",
    "created_at": "2025-10-01 00:00",
    "updated_at": "2025-10-01 00:00",
    "ingested_at": None,
    "tenants": ["chusj", "radiant"],
    "tenant_code": "chusj",
    "pipeline": "germline_snv",
    "item_key": "",
    "decided_at": "2026-11-13 02:00:00",
    "run_id": "scheduled__2026-11-13",
    "decision": "run",
    "reasons": None,
    "output_task_id": None,
    "case_ids": [1],
}

# `open_data_release_insert.sql` builds its VALUES from a row list; with none it renders `VALUES ;`.
_MOCK_RELEASES = [
    {
        "source_name": "clinvar",
        "table_name": "clinvar_v1",
        "catalog_name": "open_data_catalog",
        "database_name": "open_data",
        "iceberg_ref": "main",
        "dataset_version": "2026-09-01",
    },
    # A held-back source: read from the Radiant catalog under its pre-contract name, no ref.
    {
        "source_name": "dbsnp",
        "table_name": "dbsnp",
        "catalog_name": "radiant_iceberg_catalog",
        "database_name": "radiant",
        "iceberg_ref": None,
        "dataset_version": None,
    },
]


def _execute_query(cursor, query, args=None):
    try:
        cursor.execute(query, args=args)
        _result = cursor.fetchall()
        assert _result is not None, f"Query failed: {query}"
    except Exception as e:
        raise Exception(f"Query failed: {query}, with exception: {e}") from e


def _execute_file(cursor, sql_file, args=None, tenant_code=None):
    from radiant.tasks.data.radiant_tables import get_radiant_mapping

    context = {"mapping": get_radiant_mapping(tenant_code=tenant_code)}
    if "udf" in sql_file:
        context["params"] = {"udf_release_version": "v2.0.0"}

    with open(sql_file) as f:
        rendered_sql = jinja2.Template(f.read()).render(context)

    return _execute_query(cursor, rendered_sql, args=args)


def _validate_init(starrocks_session, sql_dir, tables=None, views=None, udfs=None, tenant_code=None):
    with starrocks_session.cursor() as cursor:
        # Create UDFs first because some queries may depend on them
        for udf in udfs or []:
            _execute_file(cursor, os.path.join(sql_dir, udf + "_udf.sql"), tenant_code=tenant_code)

        for filename in itertools.chain(tables or [], views or []):
            _execute_file(cursor, os.path.join(sql_dir, filename + "_create_table.sql"), tenant_code=tenant_code)


def _explain_insert(starrocks_session, sql_dir):
    from radiant.tasks.data.radiant_tables import get_radiant_mapping

    sql_files = [os.path.join(sql_dir, file) for file in os.listdir(sql_dir) if file.endswith(".sql")]
    with starrocks_session.cursor() as cursor:
        for sql_file in sql_files:
            if (
                "staging_exomiser" in sql_file
                or "load" in sql_file.lower()
                or "cnv_occurrence_copy_partition" in sql_file.lower()
                or "snv_occurrence_insert_partition_delta" in sql_file.lower()
                or "snv_occurrence_copy_partition" in sql_file.lower()
                or "exomiser_copy_partition" in sql_file.lower()
                or "exomiser_cnv_copy_partition" in sql_file.lower()
                or "comphet_copy_partition" in sql_file.lower()
                or "gene_coverage_copy_partition" in sql_file.lower()
                or "exomiser_insert_partition_delta" in sql_file.lower()
                or "open_data_release_annotate" in sql_file.lower()
            ):
                # "EXPLAIN" not supported with "LOAD"; the *_copy_partition files select from an explicit
                # `{{ table }} PARTITION (p0)` that only exists once the swap operator has created it.
                # `open_data_release_annotate` is P4's UPDATE, not an insert: StarRocks does not document
                # EXPLAIN for data-modification statements, and this context has no `run_id` to render, so
                # explaining it would check a statement with an empty `dag_run_id` at best.
                continue
            with open(sql_file) as f:
                rendered_sql = jinja2.Template(f.read()).render(
                    {
                        "mapping": get_radiant_mapping(),
                        # Tenant-pooling SQL loops `{% for t in tenants %}` and resolves each via
                        # per_tenant_mapping; point both at the same test DB so EXPLAIN can validate the
                        # rendered per-tenant UNION branches against the tables created above.
                        "tenants": _MOCK_PARAMS["tenants"],
                        "per_tenant_mapping": lambda _t: get_radiant_mapping(),
                        "partition": _MOCK_PARAMS["part"],
                        # `reannotate_open_data.render_release_sql` renders these three Airflow-side.
                        "releases": _MOCK_RELEASES,
                        "dag_run_id": "manual__2026-09-01T00:00:00+00:00",
                    }
                )
            _execute_query(cursor, f"EXPLAIN {rendered_sql}", args=_MOCK_PARAMS)


def _explain_insert_into(starrocks_session, targets):
    """EXPLAIN the delta queries as the positional INSERT the swap operator actually runs.

    `_explain_insert` only EXPLAINs the bare SELECT, which happily passes even when the projection no longer
    lines up with the target table. `RadiantStarRocksPartitionSwapOperator.run_insert` emits
    `INSERT INTO <table> <select>`, so a column added, dropped or reordered on either side is only caught by
    explaining the insert itself.
    """
    from radiant.tasks.data.radiant_tables import get_radiant_mapping

    mapping = get_radiant_mapping()
    with starrocks_session.cursor() as cursor:
        for mapping_key, sql_filename in targets:
            with open(os.path.join(_RADIANT_INSERT_DIR, sql_filename)) as f:
                rendered_sql = jinja2.Template(f.read()).render(
                    {"mapping": mapping, "partition": _MOCK_PARAMS["part"]}
                )
            _execute_query(
                cursor,
                f"EXPLAIN INSERT INTO {mapping[mapping_key]} {rendered_sql.rstrip().rstrip(';')}",
                args=_MOCK_PARAMS,
            )


def _explain_tenant_scoped_insert(starrocks_session, sql_files, tenant_code):
    """EXPLAIN the per-tenant variant catalog SQL against a real second database.

    `_explain_insert` renders without a tenant, so every table collapses onto the base test DB and
    cross-database name resolution is never exercised. These files write to `<tenant>_db` while
    still reading `snv__staging_variant` from the base DB, so they need both.
    """
    from radiant.tasks.data.radiant_tables import get_radiant_mapping

    mapping = get_radiant_mapping(tenant_code=tenant_code)
    with starrocks_session.cursor() as cursor:
        for filename in sql_files:
            with open(os.path.join(_RADIANT_INSERT_DIR, filename)) as f:
                rendered_sql = jinja2.Template(f.read()).render({"mapping": mapping})
            _execute_query(cursor, f"EXPLAIN {rendered_sql}", args=_MOCK_PARAMS)


def test_queries_are_valid(
    monkeypatch,
    iceberg_client,
    starrocks_session,
    setup_iceberg_namespace,
    open_data_iceberg_tables,
    mapping_conf,
    starrocks_tenant_database,
):
    for k, v in mapping_conf.items():
        monkeypatch.setenv(k.upper(), v)
    monkeypatch.setenv(RadiantConfigKeys.RADIANT_TENANT_DB_TEMPLATE.env_key, starrocks_tenant_database)
    # Validate table creation for Open Data & Radiant
    _validate_init(
        starrocks_session,
        sql_dir=_OPEN_DATA_INIT_DIR,
        tables=[
            "1000_genomes",
            "clinvar",
            "dbnsfp",
            "dbsnp",
            "gnomad",
            "spliceai",
            "topmed_bravo",
            "gnomad_constraint",
            "omim_gene_panel",
            "hpo_gene_panel",
            "mondo_term",
            "hpo_term",
            "ensembl_gene",
            "ensembl_exon_by_gene",
            "ensembl_cds",
            "ensembl_mane_transcript",
            "gene_reference_transcript",
            "hgnc_gene_lookup",
            "clingen_dosage_gene",
            "clingen_dosage_region",
            "ucsc_simple_repeat",
            "cytoband",
            "orphanet_gene_panel",
            "ddd_gene_panel",
            "cosmic_gene_set",
            "cosmic_gene_panel",
            "raw_cosmic_mutation_set",
            "cosmic_mutation_set",
            "cosmic_mutation_set_hgvs",
            "raw_clinvar_rcv_summary",
            "clinvar_rcv_summary",
        ],
    )
    _validate_init(
        starrocks_session,
        sql_dir=_RADIANT_INIT_DIR,
        tables=[
            "snv_consequence",
            "snv_consequence_filter",
            "snv_consequence_filter_partitioned",
            "staging_exomiser",
            "staging_exomiser_cnv",
            "exomiser",
            "exomiser_cnv",
            "germline_snv_occurrence",
            "germline_snv_comphet",
            "staging_sequencing_experiment",
            "snv_tmp_variant",
            "snv_staging_variant",
            "variant_lookup",
            "snv_variant",
            "germline_snv_staging_variant_frequency",
            "germline_snv_variant_frequency",
            "snv_variant_partitioned",
            "somatic_snv_occurrence",
            "somatic_snv_variant_frequency",
            "somatic_snv_staging_variant_frequency",
            "germline_cnv_occurrence",
            "somatic_cnv_occurrence",
            "germline_cnv_variant_frequency",
            "somatic_cnv_variant_frequency",
            "open_data_release",
            "staging_gene_coverage",
            "gene_coverage",
            "germline_snv_cnv_comphet",
        ],
        views=[
            # RAD-287: read by importable_task, so created before it.
            "pipeline_case",
            "current_experiment",
            "current_alignment",
            "case_member",
            "importable_task",
            # The SNV x CNV rule chain, in dependency order.
            *[
                key.removeprefix("starrocks_")
                for key in STARROCKS_RADIANT_PER_TENANT_MAPPING
                if key.startswith("starrocks_germline_snv_cnv_comphet_")
            ],
        ],
        udfs=["variant_id", "cnv_id"],
    )

    # Validate table insertion using SQL `EXPLAIN` for Open Data & Radiant (Requires existing tables)
    _explain_insert(starrocks_session, sql_dir=_OPEN_DATA_INSERT_DIR)
    _explain_insert(starrocks_session, sql_dir=_RADIANT_INSERT_DIR)

    _explain_insert_into(
        starrocks_session,
        targets=[
            ("starrocks_germline_cnv_occurrence", "germline_cnv_occurrence_insert_partition_delta.sql"),
            ("starrocks_somatic_cnv_occurrence", "somatic_cnv_occurrence_insert_partition_delta.sql"),
            ("starrocks_germline_snv_comphet", "germline_snv_comphet_insert_partition_delta.sql"),
            ("starrocks_exomiser", "exomiser_insert_partition_delta.sql"),
            ("starrocks_exomiser_cnv", "exomiser_cnv_insert_partition_delta.sql"),
            ("starrocks_germline_snv_occurrence", "germline_snv_occurrence_insert_partition_delta.sql"),
            ("starrocks_gene_coverage", "gene_coverage_insert_partition_delta.sql"),
        ],
    )

    # Same again for the variant catalog, but against a real tenant database.
    _validate_init(
        starrocks_session,
        sql_dir=_RADIANT_INIT_DIR,
        tables=[
            "germline_snv_occurrence",
            "germline_snv_variant_frequency",
            "snv_variant",
            "snv_variant_partitioned",
            "somatic_snv_occurrence",
            "somatic_snv_variant_frequency",
        ],
        tenant_code=TENANT_CODE,
    )
    _explain_tenant_scoped_insert(
        starrocks_session,
        sql_files=["snv_variant_insert.sql", "snv_variant_part_insert_part.sql"],
        tenant_code=TENANT_CODE,
    )
