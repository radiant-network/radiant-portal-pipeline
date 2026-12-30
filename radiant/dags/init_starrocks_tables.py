from airflow import DAG
from airflow.models import Param
from airflow.models.baseoperator import chain

from radiant.dags import DEFAULT_ARGS, NAMESPACE, SQL_DIR
from radiant.tasks.starrocks.operator import RadiantStarRocksOperator

_RADIANT_SQL_INIT_DIR = SQL_DIR / "radiant" / "init"
_OPEN_DATA_SQL_INIT_DIR = SQL_DIR / "open_data" / "init"
_CLINICAL_SQL_INIT_DIR = SQL_DIR / "clinical" / "init"


_BASE_TABLES = [
    "snv_consequence",
    "snv_consequence_filter",
    "snv_consequence_filter_partitioned",
    # RAD-287: read by importable_task below, so created before it, in dependency order.
    "pipeline_case",
    "current_experiment",
    "current_alignment",
    "current_germline_gvcf",
    "current_germline_gcnv",
    "case_member",
    "importable_task",
    "staging_sequencing_experiment",
    "snv_tmp_variant",
    "snv_staging_variant",
    "variant_lookup",
    "staging_exomiser",
    "staging_exomiser_cnv",
    "staging_gene_coverage",
    "staging_qc_metric",
    "germline_snv_staging_variant_frequency",
    "somatic_snv_staging_variant_frequency",
    "open_data_release",
    # The view reads the table, so it comes after it.
    "pipeline_journal",
    "pipeline_state",
]


dag_params = {
    "udf_release_version": Param(
        default="v2.0.0",
        description="Release version of the radiant-starrocks-udf JAR (e.g. v2.0.0).",
        type="string",
    ),
}

with DAG(
    dag_id=f"{NAMESPACE}-init-starrocks-base-tables",
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params=dag_params,
    tags=["radiant", "starrocks", "manual"],
    dag_display_name="Radiant - Init StarRocks Base Tables",
) as dag:
    tasks = []

    for table in _BASE_TABLES:
        tasks.append(
            RadiantStarRocksOperator(
                task_id=f"create_table_{table}",
                sql=str(_RADIANT_SQL_INIT_DIR / f"{table}_create_table.sql"),
            )
        )

    clinical_tables = [
        "patient_access",
        "brim",
    ]
    for table in clinical_tables:
        tasks.append(
            RadiantStarRocksOperator(
                task_id=f"create_table_{table}",
                sql=str(_CLINICAL_SQL_INIT_DIR / f"{table}_create_table.sql"),
            )
        )

    group_ids = [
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
        "ensembl_gene",
        "ensembl_exon_by_gene",
        "gene_reference_transcript",
        "hgnc_gene_lookup",
        "clingen_dosage_gene",
        "clingen_dosage_region",
        "clingen_gene_validity",
        "clingen_variant_classification",
        "ucsc_simple_repeat",
        "cytoband",
        "orphanet_gene_panel",
        "ddd_gene_panel",
        "cosmic_gene_set",
        "cosmic_gene_panel",
        "raw_cosmic_mutation_set",
        "cosmic_mutation_set",
        "cosmic_mutation_set_hgvs",
        "clinvar_rcv_summary",
        "raw_clinvar_rcv_summary",
        "mondo_term",
        "hpo_term",
    ]
    for group in group_ids:
        tasks.append(
            RadiantStarRocksOperator(
                task_id=f"create_{group}",
                sql=str(_OPEN_DATA_SQL_INIT_DIR / f"{group}_create_table.sql"),
            )
        )
    tasks.append(
        RadiantStarRocksOperator(
            task_id="create_variant_id_udf",
            sql=str(_RADIANT_SQL_INIT_DIR / "variant_id_udf.sql"),
        )
    )
    tasks.append(
        RadiantStarRocksOperator(
            task_id="create_cnv_id_udf",
            sql=str(_RADIANT_SQL_INIT_DIR / "cnv_id_udf.sql"),
        )
    )

    chain(*tasks)
