import os

import jinja2
import pandas as pd
import psycopg2
import pytest

from radiant.dags import DAGS_DIR
from radiant.tasks.importing.resolve import decide
from tests.integration.fixtures_common import execute_clinical

_SQL_DIR = os.path.join(DAGS_DIR, "sql")
_RADIANT_SQL_PATH = os.path.join(_SQL_DIR, "radiant")


@pytest.fixture(scope="session")
def sequencing_delta_columns():
    yield [
        "case_id",
        "seq_id",
        "task_id",
        "task_type",
        "analysis_type",
        "aliquot",
        "patient_id",
        "experimental_strategy",
        "tenant_code",
        "request_priority",
        "vcf_filepath",
        "cnv_vcf_filepath",
        "exomiser_filepath",
        "sex",
        "family_id",
        "family_role",
        "affected_status",
        "histology_type",
        "created_at",
        "updated_at",
        "patient_part",
        "seq_part",
        "case_part",
        "family_part",
        "max_part",
        "max_count",
    ]


def _run_radiant_sql(starrocks_session, radiant_mapping, sql_file):
    """
    Helper function to run a SQL file against the StarRocks session.
    """

    with open(sql_file) as f:
        template = jinja2.Template(f.read())
        sql = template.render(mapping=radiant_mapping)
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def _facts_sql(radiant_mapping):
    with open(os.path.join(_SQL_DIR, "clinical", "import_facts_select.sql")) as f:
        return jinja2.Template(f.read()).render(mapping=radiant_mapping)


def _facts(starrocks_session, radiant_mapping):
    """The rows of `import_facts_select.sql`, as dicts."""
    with starrocks_session.cursor() as cursor:
        cursor.execute(_facts_sql(radiant_mapping))
        columns = [d[0] for d in cursor.description]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


@pytest.fixture(scope="session")
def sequencing_experiment_tables(starrocks_session, radiant_mapping, pipeline_views, sequencing_delta_columns):
    """
    Fixture to create the staging table, the importable_task view, and `import_new_row`: the `new` rows of the
    import's facts, with the columns of the staging delta.
    """
    _run_radiant_sql(
        starrocks_session,
        radiant_mapping,
        sql_file=os.path.join(_RADIANT_SQL_PATH, "init", "staging_sequencing_experiment_create_table.sql"),
    )
    _run_radiant_sql(
        starrocks_session,
        radiant_mapping,
        sql_file=os.path.join(_RADIANT_SQL_PATH, "init", "importable_task_create_table.sql"),
    )
    with starrocks_session.cursor() as cursor:
        cursor.execute("DROP VIEW IF EXISTS import_new_row")
        cursor.execute(
            f"CREATE VIEW import_new_row AS SELECT {', '.join(sequencing_delta_columns)} "
            f"FROM ({_facts_sql(radiant_mapping)}) f WHERE f.state = 'new'"
        )
    yield


def test_sequencing_experiment_empty(
    postgres_clinical_seeds, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """
    Test the case where we "start from scratch" with nothing in the sequencing_experiment table.
    """
    with starrocks_session.cursor() as cursor:
        cursor.execute("SELECT * FROM import_new_row;")
        results = cursor.fetchall()

    assert results is not None, "Results should not be None"
    result_df = pd.DataFrame(results, columns=sequencing_delta_columns)
    # Whole-seed baseline: every (case, seq, task) the view emits. It moves whenever seeds.sql gains a
    # document the view's WHERE clause accepts -- an SNV/CNV VCF on an annotation or calling task, or an
    # exomiser tsv on a germline annotation task. SJRA-1928 took it 15 -> 18 by giving the case-16 trio
    # (alignment tasks 44/45/46) their gcnv VCFs. Moving the exomiser tsvs of the legacy `exomiser` tasks 64
    # and 66 onto their annotation tasks 63 and 65 took it 18 -> 16. The slivar VCF of case 1's CNV annotation
    # task 72 (RAD-169) took it 16 -> 18: one row per trio member, less the proband's alignment task 1.
    assert len(result_df) == 18


def test_seeded_trio_takes_the_probands_cnvs_from_the_slivar_vcf(
    postgres_clinical_seeds, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """Proband source rule on the seeds: case 1's CNV annotation task 72 has a slivar VCF, so the proband's
    alignment task 1 stays out. The parents keep their alignment tasks 2 and 3, and every member gets a task-72 row
    with the slivar VCF."""
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")
        # The CNV rows only: the SNV annotation task 63 of case 1 is not part of the rule.
        cursor.execute("SELECT * FROM import_new_row WHERE case_id = 1 AND cnv_vcf_filepath IS NOT NULL;")
        case_1 = pd.DataFrame(cursor.fetchall(), columns=sequencing_delta_columns)

    assert sorted((int(r.seq_id), int(r.task_id), r.family_role) for r in case_1.itertuples()) == [
        (1, 72, "proband"),
        (2, 2, "mother"),
        (2, 72, "mother"),
        (3, 3, "father"),
        (3, 72, "father"),
    ]
    slivar = case_1.query("task_id == 72")
    assert set(slivar["cnv_vcf_filepath"]) == {"s3://test-vcf/CA1000019.reheader.cnv.slivar.vcf.gz"}
    # RAD-181: the CNV Exomiser report, on the proband's row only; the HTML and JSON reports stay out.
    assert slivar.query("family_role == 'proband'")["exomiser_filepath"].tolist() == [
        "s3://test-vcf/CA1000019.NA12878.exomiser.variants.tsv"
    ]
    assert slivar.query("family_role != 'proband'")["exomiser_filepath"].isna().all()


def test_sequencing_experiment_delta_carries_tumor_only_tasks(
    postgres_clinical_seeds, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """Somatic tasks with a single tumoral aliquot reach the delta, in both shapes that exist.

    Nothing upstream flags which analysis is which — a task is tumor-only iff it has exactly one
    'tumoral' aliquot and no 'normal' one. So the view must emit one row per (case, seq, task) and
    leave the aliquot count to say it. The seeds cover all three shapes:

    - task 67: tumor-normal, case 22, experiments 62 (tumoral) + 63 (normal)
    - task 68: tumor-only on the SAME tumor sample as 67 (experiment 62) — so case 22 is
      simultaneously both, which a per-case discriminator could not express
    - task 69: tumor-only on its own case 23 / experiment 64, a tumor sample with no normal at all

    Tasks 68 and 69 belong to different patients, so the tumor-only cohort has two members and its
    frequency denominators are not degenerate.
    """
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")
        cursor.execute("SELECT * FROM import_new_row;")
        results = cursor.fetchall()

    somatic = pd.DataFrame(results, columns=sequencing_delta_columns).query("analysis_type == 'somatic'")
    # Task 76 is the tumor-only *calling* step of case 23 (RAD-272), covered by its own test below.
    annotations = somatic.query("task_type == 'radiant_somatic_annotation'")

    assert {int(task_id): sorted(rows["histology_type"]) for task_id, rows in annotations.groupby("task_id")} == {
        67: ["normal", "tumoral"],
        68: ["tumoral"],
        69: ["tumoral"],
    }

    # Each tumor-only task points at its own single-sample VCF, never the paired one.
    tumor_only = {
        int(row["task_id"]): (int(row["seq_id"]), row["aliquot"], row["patient_id"], row["vcf_filepath"])
        for _, row in somatic.query("task_id in [68, 69]").iterrows()
    }
    assert tumor_only[68][:2] == (62, "TCR002361_SRX1091647-T")
    assert tumor_only[68][3].endswith("variants.SRX1091647-T.snv.vep.vcf.gz")
    assert tumor_only[69][:2] == (64, "TCRBOA6_SRX1166091-T")
    assert tumor_only[69][3].endswith("variants.SRX1166091-T.snv.vep.vcf.gz")

    # Task 68 shares experiment 62 with the tumor-normal task; task 69 is a distinct patient.
    assert 62 in set(somatic.query("task_id == 67")["seq_id"])
    assert tumor_only[68][2] != tumor_only[69][2]

    # Every somatic experiment here is wgs, so the tumor-only cohort lands in the wgs buckets.
    assert set(somatic["experimental_strategy"]) == {"wgs"}


def test_sequencing_experiment_delta_gates_somatic_cnv_documents(
    postgres_clinical_seeds, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """A somatic CNV VCF is discovered by task type + document data type, never by filename.

    Task 76 is the `alignment_somatic_variant_calling` task of case 23, the tumor-only Dragen run (RAD-272), and it
    registers two output documents: the `scnv` CNV VCF and a raw un-annotated `ssnv` SNV VCF. Only the CNV VCF may
    surface — the raw SNV file must not reach `vcf_filepath`, which only ever holds the annotated VCF of a
    `radiant_somatic_annotation` task. Without the `data_type_code = 'scnv'` gate in the view's WHERE clause, it
    would, giving somatic SNV a second ingestion route it must not have.

    Task 70, the same run in the previous contract (`tumor_only_variant_calling`), publishes only its raw `ssnv` VCF
    and never reaches the delta.
    """
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")
        cursor.execute("SELECT * FROM import_new_row;")
        results = cursor.fetchall()

    delta = pd.DataFrame(results, columns=sequencing_delta_columns)
    calling = delta.query("task_id == 76")

    # One row: the task's single tumoral experiment, carrying the CNV VCF and nothing else. The task has no case in
    # task_context: it reaches case 23 through experiment 64.
    assert len(calling) == 1
    row = calling.iloc[0]
    assert row["task_type"] == "alignment_somatic_variant_calling"
    assert (row["case_id"], row["analysis_type"]) == (23, "somatic")
    assert (row["seq_id"], row["aliquot"], row["histology_type"]) == (64, "TCRBOA6_SRX1166091-T", "tumoral")
    assert row["cnv_vcf_filepath"].endswith("TCRBOA6_SRX1166091-T.v2.cnv.vcf.gz")
    assert delta.query("task_id == 70").empty
    # pd.isna, not `is None`: pandas renders a SQL NULL as either None or NaN depending on what else
    # the column holds, and a leak would show up as a URL string either way.
    assert pd.isna(row["vcf_filepath"]), "the raw un-annotated ssnv VCF leaked into vcf_filepath"

    # The annotation task on the same experiment still points at its own annotated VCF.
    annotation = delta.query("task_id == 69").iloc[0]
    assert annotation["vcf_filepath"].endswith("variants.SRX1166091-T.snv.vep.vcf.gz")
    assert pd.isna(annotation["cnv_vcf_filepath"])


def _delta(starrocks_session, sequencing_delta_columns):
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")
        cursor.execute("SELECT * FROM import_new_row;")
        return pd.DataFrame(cursor.fetchall(), columns=sequencing_delta_columns)


def test_sequencing_experiment_delta_sets_exomiser_file_on_the_proband_row_only(
    postgres_clinical_seeds, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """The Exomiser tsv is an output of the germline annotation task, which holds the aliquots of
    every family member. Only the proband's row carries it: the load tags the Exomiser rows with that seq_id.

    Task 63 annotates the case-1 trio (experiments 1, 2 and 3); task 65 the solo case 8 (experiment 22).
    """
    delta = _delta(starrocks_session, sequencing_delta_columns)

    assert "exomiser" not in set(delta["task_type"])

    trio = delta.query("task_id == 63")
    assert sorted(trio["seq_id"]) == [1, 2, 3]
    proband = trio.query("family_role == 'proband'")
    assert list(proband["seq_id"]) == [1]
    assert proband.iloc[0]["exomiser_filepath"].endswith("CEPH-1463.exomiser.variants.tsv")
    assert trio.query("family_role != 'proband'")["exomiser_filepath"].isna().all()

    (solo,) = delta.query("task_id == 65").itertuples()
    assert (solo.seq_id, solo.family_role) == (22, "proband")
    assert solo.exomiser_filepath.endswith("SH032.HG00513.exomiser.variants.tsv")


@pytest.fixture
def cnv_exomiser_reports(postgres_clinical_seeds, postgres_instance):
    """Two CNV Exomiser tsvs on the case-1 proband (experiment 1), on ids far above the seeded range:

    - task 9601, a germline SNV annotation task whose tsv has the `exomiser_cnv` data type;
    - task 9602, a `radiant_germline_cnv_annotation` task, with its slivar VCF and its tsv.
    """
    execute_clinical(
        postgres_instance,
        """
        INSERT INTO task (id, task_type_code, created_on, pipeline_name, pipeline_version, genome_build, tenant_code)
        VALUES (9601, 'radiant_germline_annotation', '2026-01-02', 'snv-post-processing', 'mock', 'GRch38', 'radiant'),
               (9602, 'radiant_germline_cnv_annotation', '2026-01-02', 'cnv-post-processing', 'mock', 'GRch38',
                'radiant');
        INSERT INTO task_context (task_id, case_id, sequencing_experiment_id) VALUES (9601, 1, 1), (9602, 1, 1);
        INSERT INTO document (id, name, data_category_code, data_type_code, format_code, size, url, hash, tenant_code)
        VALUES (9601, 'mock-9601.snv.vcf.gz', 'genomic', 'snv', 'vcf', 1, 's3://test-vcf/mock-9601.snv.vcf.gz',
                'mock9601', 'radiant'),
               (9602, 'mock-9602.exomiser.variants.tsv', 'genomic', 'exomiser_cnv', 'tsv', 1,
                's3://test-vcf/mock-9602.exomiser.variants.tsv', 'mock9602', 'radiant'),
               (9603, 'mock-9603.cnv.slivar.vcf.gz', 'genomic', 'gcnv', 'vcf', 1,
                's3://test-vcf/mock-9603.cnv.slivar.vcf.gz', 'mock9603', 'radiant'),
               (9604, 'mock-9604.exomiser.variants.tsv', 'genomic', 'exomiser_cnv', 'tsv', 1,
                's3://test-vcf/mock-9604.exomiser.variants.tsv', 'mock9604', 'radiant');
        INSERT INTO task_has_document (task_id, document_id, type)
        VALUES (9601, 9601, 'output'), (9601, 9602, 'output'), (9602, 9603, 'output'), (9602, 9604, 'output');
        """,
    )
    yield
    execute_clinical(
        postgres_instance,
        """
        DELETE FROM task_has_document WHERE task_id IN (9601, 9602);
        DELETE FROM task_context WHERE task_id IN (9601, 9602);
        DELETE FROM task WHERE id IN (9601, 9602);
        DELETE FROM document WHERE id IN (9601, 9602, 9603, 9604);
        """,
    )


def test_sequencing_experiment_delta_pairs_each_exomiser_report_with_its_task_type(
    cnv_exomiser_reports, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """Each Exomiser report is admitted on its own task type only (RAD-181): the `exomiser_cnv` report of a germline
    SNV annotation task stays out, so it never reaches the SNV `exomiser` table; the `exomiser_cnv` report of a
    `radiant_germline_cnv_annotation` task comes with its slivar VCF, for the CNV load."""
    delta = _delta(starrocks_session, sequencing_delta_columns)

    (snv_annotation,) = delta.query("task_id == 9601").itertuples()
    assert snv_annotation.vcf_filepath == "s3://test-vcf/mock-9601.snv.vcf.gz"
    assert pd.isna(snv_annotation.exomiser_filepath)

    (cnv_annotation,) = delta.query("task_id == 9602").itertuples()
    assert cnv_annotation.cnv_vcf_filepath == "s3://test-vcf/mock-9603.cnv.slivar.vcf.gz"
    assert cnv_annotation.exomiser_filepath == "s3://test-vcf/mock-9604.exomiser.variants.tsv"
    assert pd.isna(cnv_annotation.vcf_filepath)


@pytest.fixture
def cnv_trio(request, postgres_clinical_seeds, postgres_instance):
    """Trio case 9620 on ids far above the seeded range: proband 9620, father 9621, mother 9622, each with
    the `gcnv` VCF of an alignment task (9620, 9621, 9622: NULL case_id, as in the portal). Task 9623 is the case's
    `radiant_germline_cnv_annotation` task, over the three experiments. Task 9624 is a later alignment task of the
    proband, a new delivery.

    Parametrized by what task 9623 published: "slivar" (its slivar VCF) or "none" (no output). "later": no output
    on task 9623 nor on task 9624 yet; the test publishes them with `_publish_cnv_trio_output`.
    """
    with_slivar = request.param == "slivar"
    with_new_delivery = request.param != "later"
    execute_clinical(
        postgres_instance,
        f"""
        INSERT INTO person (id, tenant_code, sex_code, date_of_birth)
        VALUES (9670, 'radiant', 'female', '2015-01-01'),
               (9671, 'radiant', 'male',   '1985-01-01'),
               (9672, 'radiant', 'female', '1986-01-01');
        INSERT INTO patient (id, submitter_patient_id, organization_code, life_status_code, person_id, tenant_code)
        VALUES (9620, 'PT-9620', 'CQGC', 'alive', 9670, 'radiant'),
               (9621, 'PT-9621', 'CQGC', 'alive', 9671, 'radiant'),
               (9622, 'PT-9622', 'CQGC', 'alive', 9672, 'radiant');
        INSERT INTO cases (id, proband_id, project_id, status_code, primary_condition, created_on, updated_on,
                           case_type_code, submitter_case_id, tenant_code)
        VALUES (9620, 9620, 1, 'in_progress', 'MONDO:0700092', now(), now(), 'germline', 'CNV-TRIO', 'radiant');
        INSERT INTO family (id, case_id, family_member_id, relationship_to_proband_code, affected_status_code,
                            tenant_code)
        VALUES (9620, 9620, 9620, 'proband', 'affected',     'radiant'),
               (9621, 9620, 9621, 'father',  'non_affected', 'radiant'),
               (9622, 9620, 9622, 'mother',  'non_affected', 'radiant');
        INSERT INTO sample (id, type_code, histology_code, submitter_sample_id, patient_id, organization_code,
                            tenant_code)
        VALUES (9620, 'dna', 'normal', 'S9620', 9620, 'CQGC', 'radiant'),
               (9621, 'dna', 'normal', 'S9621', 9621, 'CQGC', 'radiant'),
               (9622, 'dna', 'normal', 'S9622', 9622, 'CQGC', 'radiant');
        INSERT INTO sequencing_experiment (id, sample_id, status_code, aliquot, created_on, updated_on,
                                           experimental_strategy_code, platform_code, tenant_code)
        VALUES (9620, 9620, 'completed', 'A9620', '2026-01-01', '2026-01-01', 'wgs', 'illumina', 'radiant'),
               (9621, 9621, 'completed', 'A9621', '2026-01-01', '2026-01-01', 'wgs', 'illumina', 'radiant'),
               (9622, 9622, 'completed', 'A9622', '2026-01-01', '2026-01-01', 'wgs', 'illumina', 'radiant');
        INSERT INTO case_has_sequencing_experiment (case_id, sequencing_experiment_id)
        VALUES (9620, 9620), (9620, 9621), (9620, 9622);
        INSERT INTO task (id, task_type_code, created_on, pipeline_name, pipeline_version, genome_build, tenant_code)
        VALUES (9620, 'alignment_germline_variant_calling', '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant'),
               (9621, 'alignment_germline_variant_calling', '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant'),
               (9622, 'alignment_germline_variant_calling', '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant'),
               (9623, 'radiant_germline_cnv_annotation', '2026-01-03', 'cnv-post-processing', 'mock', 'GRch38',
                'radiant'),
               (9624, 'alignment_germline_variant_calling', '2026-01-04', 'Dragen', '4.4.4', 'GRch38', 'radiant');
        INSERT INTO task_context (task_id, case_id, sequencing_experiment_id)
        VALUES (9620, null, 9620), (9621, null, 9621), (9622, null, 9622),
               (9623, 9620, 9620), (9623, 9620, 9621), (9623, 9620, 9622),
               (9624, null, 9620);
        INSERT INTO document (id, name, data_category_code, data_type_code, format_code, size, url, hash, tenant_code)
        VALUES (9620, 'a9620.cnv.vcf.gz', 'genomic', 'gcnv', 'vcf', 1, 's3://test-vcf/a9620.cnv.vcf.gz', 'mock9620',
                'radiant'),
               (9621, 'a9621.cnv.vcf.gz', 'genomic', 'gcnv', 'vcf', 1, 's3://test-vcf/a9621.cnv.vcf.gz', 'mock9621',
                'radiant'),
               (9622, 'a9622.cnv.vcf.gz', 'genomic', 'gcnv', 'vcf', 1, 's3://test-vcf/a9622.cnv.vcf.gz', 'mock9622',
                'radiant'),
               (9623, 'CA9620.cnv.slivar.vcf.gz', 'genomic', 'gcnv', 'vcf', 1,
                's3://test-vcf/CA9620.cnv.slivar.vcf.gz', 'mock9623', 'radiant'),
               (9624, 'a9620-v2.cnv.vcf.gz', 'genomic', 'gcnv', 'vcf', 1, 's3://test-vcf/a9620-v2.cnv.vcf.gz',
                'mock9624', 'radiant');
        INSERT INTO task_has_document (task_id, document_id, type)
        VALUES (9620, 9620, 'output'), (9621, 9621, 'output'), (9622, 9622, 'output')
               {", (9624, 9624, 'output')" if with_new_delivery else ""}
               {", (9623, 9623, 'output')" if with_slivar else ""};
        """,
    )
    yield request.param
    execute_clinical(
        postgres_instance,
        """
        DELETE FROM task_has_document WHERE task_id IN (9620, 9621, 9622, 9623, 9624);
        DELETE FROM task_context WHERE task_id IN (9620, 9621, 9622, 9623, 9624);
        DELETE FROM task WHERE id IN (9620, 9621, 9622, 9623, 9624);
        DELETE FROM document WHERE id IN (9620, 9621, 9622, 9623, 9624);
        DELETE FROM case_has_sequencing_experiment WHERE case_id = 9620;
        DELETE FROM sequencing_experiment WHERE id IN (9620, 9621, 9622);
        DELETE FROM sample WHERE id IN (9620, 9621, 9622);
        DELETE FROM family WHERE case_id = 9620;
        DELETE FROM cases WHERE id = 9620;
        DELETE FROM patient WHERE id IN (9620, 9621, 9622);
        DELETE FROM person WHERE id IN (9670, 9671, 9672);
        """,
    )


@pytest.mark.parametrize("cnv_trio", ["slivar"], indirect=True)
def test_sequencing_experiment_delta_takes_the_probands_cnvs_from_the_slivar_vcf(
    cnv_trio, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """Proband source rule: with a slivar VCF on the case, the proband's alignment tasks stay out of the view,
    the first delivery (9620) and the new one (9624) alike. The parents keep theirs. The annotation task gives every
    member a row, each with the slivar VCF. Each row has the sex of its member's person."""
    delta = _delta(starrocks_session, sequencing_delta_columns).query("case_id == 9620")

    assert sorted((int(r.seq_id), int(r.task_id), r.family_role, r.sex) for r in delta.itertuples()) == [
        (9620, 9623, "proband", "female"),
        (9621, 9621, "father", "male"),
        (9621, 9623, "father", "male"),
        (9622, 9622, "mother", "female"),
        (9622, 9623, "mother", "female"),
    ]
    annotation = delta.query("task_id == 9623")
    assert set(annotation["task_type"]) == {"radiant_germline_cnv_annotation"}
    assert set(annotation["cnv_vcf_filepath"]) == {"s3://test-vcf/CA9620.cnv.slivar.vcf.gz"}
    assert annotation["vcf_filepath"].isna().all()


@pytest.mark.parametrize("cnv_trio", ["none"], indirect=True)
def test_sequencing_experiment_delta_keeps_the_probands_dragen_set_without_slivar_vcf(
    cnv_trio, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """An annotation task with no output does not hide the DRAGEN set: the proband's alignment tasks load."""
    delta = _delta(starrocks_session, sequencing_delta_columns).query("case_id == 9620")

    assert sorted((int(r.seq_id), int(r.task_id)) for r in delta.itertuples()) == [
        (9620, 9620),
        (9620, 9624),
        (9621, 9621),
        (9622, 9622),
    ]


def _publish_cnv_trio_output(postgres_instance, task_id):
    """Register the output document of a `cnv_trio` task: the slivar VCF (9623) or the new delivery (9624)."""
    execute_clinical(
        postgres_instance,
        f"INSERT INTO task_has_document (task_id, document_id, type) VALUES ({task_id}, {task_id}, 'output');",
    )


def _stage(starrocks_session, radiant_mapping, case_id):
    """Write the case's delta rows to staging and flag the deleted tasks, as `import_radiant` does. Returns the
    delta's (seq_id, task_id) pairs: the run's tasks."""
    with starrocks_session.cursor() as cursor:
        cursor.execute("SELECT seq_id, task_id FROM import_new_row WHERE case_id = %s", (case_id,))
        run = sorted((int(seq_id), int(task_id)) for seq_id, task_id in cursor.fetchall())
        cursor.execute(
            """
            INSERT INTO staging_sequencing_experiment
            SELECT case_id, seq_id, task_id, task_type, 0 AS part, analysis_type, aliquot, patient_id,
                   experimental_strategy, tenant_code, request_priority, vcf_filepath, cnv_vcf_filepath,
                   exomiser_filepath, sex, family_id, family_role, affected_status, histology_type, created_at,
                   updated_at, now() AS ingested_at, false AS deleted
            FROM import_new_row
            WHERE case_id = %s
            """,
            (case_id,),
        )
    deleted = decide(_facts(starrocks_session, radiant_mapping)).deleted_task_ids
    with (
        open(os.path.join(_RADIANT_SQL_PATH, "sequencing_experiment_update_deleted.sql")) as f,
        starrocks_session.cursor() as cursor,
    ):
        cursor.execute(jinja2.Template(f.read()).render(mapping=radiant_mapping), {"task_ids": deleted or [-1]})
    return run


def _staged(starrocks_session, case_id):
    with starrocks_session.cursor() as cursor:
        cursor.execute(
            "SELECT seq_id, task_id, deleted FROM staging_sequencing_experiment WHERE case_id = %s", (case_id,)
        )
        return sorted((int(seq_id), int(task_id), bool(deleted)) for seq_id, task_id, deleted in cursor.fetchall())


@pytest.fixture
def empty_staging(starrocks_session, sequencing_experiment_tables):
    """An empty staging table, emptied again afterwards: the rows `_stage` writes must not reach other tests."""
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")
    yield
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")


_CNV_TRIO_DRAGEN_ROWS = [(9620, 9620, False), (9621, 9621, False), (9622, 9622, False)]
_CNV_TRIO_SLIVAR_ROWS = [(9620, 9623, False), (9621, 9623, False), (9622, 9623, False)]


@pytest.mark.parametrize("cnv_trio", ["later"], indirect=True)
def test_a_later_slivar_vcf_adds_the_slivar_set_and_keeps_every_dragen_set(
    cnv_trio, empty_staging, postgres_instance, starrocks_session, radiant_mapping
):
    """Proband source rule, slivar VCF in a later import: the run holds the annotation task only. The DRAGEN tasks
    of every member, the proband's included, are not in the run and stay staged, not deleted: the copy step keeps
    their occurrences (`germline_cnv_occurrence_copy_partition.sql` keeps the tasks not in the run)."""
    first_run = _stage(starrocks_session, radiant_mapping, 9620)
    assert first_run == [(9620, 9620), (9621, 9621), (9622, 9622)]

    _publish_cnv_trio_output(postgres_instance, 9623)
    second_run = _stage(starrocks_session, radiant_mapping, 9620)

    assert second_run == [(9620, 9623), (9621, 9623), (9622, 9623)]
    assert _staged(starrocks_session, 9620) == sorted(_CNV_TRIO_DRAGEN_ROWS + _CNV_TRIO_SLIVAR_ROWS)


@pytest.mark.parametrize("cnv_trio", ["later"], indirect=True)
def test_a_new_proband_alignment_task_after_the_slivar_vcf_is_not_imported(
    cnv_trio, empty_staging, postgres_instance, starrocks_session, radiant_mapping
):
    """Proband source rule, new delivery of the proband's alignment task after the slivar VCF: it stays out of the
    view, so no run selects it and no row loads. The proband keeps the sets it has, and the task stays in the
    clinical model."""
    _stage(starrocks_session, radiant_mapping, 9620)
    _publish_cnv_trio_output(postgres_instance, 9623)
    _stage(starrocks_session, radiant_mapping, 9620)
    before = _staged(starrocks_session, 9620)

    _publish_cnv_trio_output(postgres_instance, 9624)

    assert _stage(starrocks_session, radiant_mapping, 9620) == []
    assert _staged(starrocks_session, 9620) == before
    with starrocks_session.cursor() as cursor:
        cursor.execute("SELECT count(1) FROM importable_task WHERE task_id = 9624")
        assert cursor.fetchone() == (0,)
        cursor.execute(f"SELECT count(1) FROM {radiant_mapping['clinical_task']} WHERE id = 9624")
        assert cursor.fetchone() == (1,)


@pytest.fixture
def maf_only_annotation(postgres_clinical_seeds, postgres_instance):
    """RAD-140: task 9620, a `radiant_somatic_annotation` on case 23 / experiment 64 whose only output is
    an `ssnv` MAF (document 9620). With no VCF next to it, the MAF alone decides whether the task gets a row."""
    execute_clinical(
        postgres_instance,
        """
        INSERT INTO task (id, task_type_code, created_on, pipeline_name, pipeline_version, genome_build, tenant_code)
        VALUES (9620, 'radiant_somatic_annotation', '2026-01-02', 'snv-post-processing', 'mock', 'GRch38', 'radiant');
        INSERT INTO task_context (task_id, case_id, sequencing_experiment_id) VALUES (9620, 23, 64);
        INSERT INTO document (id, name, data_category_code, data_type_code, format_code, size, url, hash, tenant_code)
        VALUES (9620, 'mock-9620.somatic.maf', 'genomic', 'ssnv', 'maf', 1, 's3://test-vcf/mock-9620.somatic.maf',
                'mock9620', 'radiant');
        INSERT INTO task_has_document (task_id, document_id, type) VALUES (9620, 9620, 'output');
        """,
    )
    yield
    execute_clinical(
        postgres_instance,
        """
        DELETE FROM task_has_document WHERE task_id = 9620;
        DELETE FROM task_context WHERE task_id = 9620;
        DELETE FROM task WHERE id = 9620;
        DELETE FROM document WHERE id = 9620;
        """,
    )


def test_sequencing_experiment_delta_ignores_maf_documents(
    maf_only_annotation, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """A MAF is never a `vcf_filepath`: the annotation branch of the view's WHERE clause asks for a `vcf`,
    so an annotation task that published only a MAF gets no row (without that gate, it would get one)."""
    delta = _delta(starrocks_session, sequencing_delta_columns)

    assert delta.query("task_id == 9620").empty


@pytest.fixture
def shared_sequencing(postgres_clinical_seeds, postgres_instance):
    """Proband 9610 is sequenced once (experiment 9610) and analysed twice, on ids far above the seeded range:

    - trio case 9610: the proband with father 9611 and mother 9612, annotated by task 9610;
    - solo case 9611: the same proband alone, annotated by task 9611 over the same experiment 9610;
    - alignment task 9612 over experiment 9610, with a NULL case_id: it belongs to the experiment, not to a case.
    """
    execute_clinical(
        postgres_instance,
        """
        INSERT INTO person (id, tenant_code, sex_code, date_of_birth)
        VALUES (9660, 'radiant', 'female', '2015-01-01'),
               (9661, 'radiant', 'male',   '1985-01-01'),
               (9662, 'radiant', 'female', '1986-01-01');
        INSERT INTO patient (id, submitter_patient_id, organization_code, life_status_code, person_id, tenant_code)
        VALUES (9610, 'PT-9610', 'CQGC', 'alive', 9660, 'radiant'),
               (9611, 'PT-9611', 'CQGC', 'alive', 9661, 'radiant'),
               (9612, 'PT-9612', 'CQGC', 'alive', 9662, 'radiant');
        INSERT INTO cases (id, proband_id, project_id, status_code, primary_condition, created_on, updated_on,
                           case_type_code, submitter_case_id, tenant_code)
        VALUES (9610, 9610, 1, 'in_progress', 'MONDO:0700092', now(), now(), 'germline', 'SHARED-TRIO', 'radiant'),
               (9611, 9610, 1, 'in_progress', 'MONDO:0700092', now(), now(), 'germline', 'SHARED-SOLO', 'radiant');
        INSERT INTO family (id, case_id, family_member_id, relationship_to_proband_code, affected_status_code,
                            tenant_code)
        VALUES (9610, 9610, 9610, 'proband', 'affected',     'radiant'),
               (9611, 9610, 9611, 'father',  'non_affected', 'radiant'),
               (9612, 9610, 9612, 'mother',  'non_affected', 'radiant'),
               (9613, 9611, 9610, 'proband', 'affected',     'radiant');
        INSERT INTO sample (id, type_code, histology_code, submitter_sample_id, patient_id, organization_code,
                            tenant_code)
        VALUES (9610, 'dna', 'normal', 'S9610', 9610, 'CQGC', 'radiant'),
               (9611, 'dna', 'normal', 'S9611', 9611, 'CQGC', 'radiant'),
               (9612, 'dna', 'normal', 'S9612', 9612, 'CQGC', 'radiant');
        INSERT INTO sequencing_experiment (id, sample_id, status_code, aliquot, created_on, updated_on,
                                           experimental_strategy_code, platform_code, tenant_code)
        VALUES (9610, 9610, 'completed', 'A9610', '2026-01-01', '2026-01-01', 'wxs', 'illumina', 'radiant'),
               (9611, 9611, 'completed', 'A9611', '2026-01-01', '2026-01-01', 'wxs', 'illumina', 'radiant'),
               (9612, 9612, 'completed', 'A9612', '2026-01-01', '2026-01-01', 'wxs', 'illumina', 'radiant');
        INSERT INTO case_has_sequencing_experiment (case_id, sequencing_experiment_id)
        VALUES (9610, 9610), (9610, 9611), (9610, 9612), (9611, 9610);
        INSERT INTO task (id, task_type_code, created_on, pipeline_name, pipeline_version, genome_build, tenant_code)
        VALUES (9610, 'radiant_germline_annotation', '2026-01-02', 'snv-post-processing', 'mock', 'GRch38', 'radiant'),
               (9611, 'radiant_germline_annotation', '2026-01-02', 'snv-post-processing', 'mock', 'GRch38', 'radiant'),
               (9612, 'alignment_germline_variant_calling', '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant');
        INSERT INTO task_context (task_id, case_id, sequencing_experiment_id)
        VALUES (9610, 9610, 9610), (9610, 9610, 9611), (9610, 9610, 9612),
               (9611, 9611, 9610),
               (9612, null, 9610);
        INSERT INTO document (id, name, data_category_code, data_type_code, format_code, size, url, hash, tenant_code)
        VALUES (9610, 'trio.snv.vcf.gz', 'genomic', 'snv', 'vcf', 1, 's3://test-vcf/trio.snv.vcf.gz', 'mock9610',
                'radiant'),
               (9611, 'solo.snv.vcf.gz', 'genomic', 'snv', 'vcf', 1, 's3://test-vcf/solo.snv.vcf.gz', 'mock9611',
                'radiant'),
               (9612, 'a9610.cnv.vcf.gz', 'genomic', 'gcnv', 'vcf', 1, 's3://test-vcf/a9610.cnv.vcf.gz', 'mock9612',
                'radiant');
        INSERT INTO task_has_document (task_id, document_id, type)
        VALUES (9610, 9610, 'output'), (9611, 9611, 'output'), (9612, 9612, 'output');
        """,
    )
    yield
    execute_clinical(
        postgres_instance,
        """
        DELETE FROM task_has_document WHERE task_id IN (9610, 9611, 9612);
        DELETE FROM task_context WHERE task_id IN (9610, 9611, 9612);
        DELETE FROM task WHERE id IN (9610, 9611, 9612);
        DELETE FROM document WHERE id IN (9610, 9611, 9612);
        DELETE FROM case_has_sequencing_experiment WHERE case_id IN (9610, 9611);
        DELETE FROM sequencing_experiment WHERE id IN (9610, 9611, 9612);
        DELETE FROM sample WHERE id IN (9610, 9611, 9612);
        DELETE FROM family WHERE case_id IN (9610, 9611);
        DELETE FROM cases WHERE id IN (9610, 9611);
        DELETE FROM patient WHERE id IN (9610, 9611, 9612);
        DELETE FROM person WHERE id IN (9660, 9661, 9662);
        """,
    )


def test_sequencing_experiment_delta_keeps_a_shared_experiment_in_its_own_cases_tasks(
    shared_sequencing, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """RAD-171: an experiment in two cases gets, in each case, the annotation task of that case only, once, with that
    case's family. The alignment task, whose case_id is NULL, stays in both cases."""
    delta = _delta(starrocks_session, sequencing_delta_columns).query("case_id in [9610, 9611]")

    assert not delta.duplicated(["case_id", "seq_id", "task_id"]).any()
    assert sorted(
        (int(r.case_id), int(r.seq_id), int(r.task_id), int(r.family_id), r.family_role) for r in delta.itertuples()
    ) == [
        (9610, 9610, 9610, 9610, "proband"),
        (9610, 9610, 9612, 9610, "proband"),
        (9610, 9611, 9610, 9611, "father"),
        (9610, 9612, 9610, 9612, "mother"),
        (9611, 9610, 9611, 9613, "proband"),
        (9611, 9610, 9612, 9613, "proband"),
    ]
    assert set(delta.query("task_id == 9610")["vcf_filepath"]) == {"s3://test-vcf/trio.snv.vcf.gz"}
    assert set(delta.query("task_id == 9611")["vcf_filepath"]) == {"s3://test-vcf/solo.snv.vcf.gz"}


def test_sequencing_experiment_no_delta(
    postgres_clinical_seeds, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """
    Test the case where there's no delta, i.e., the sequencing_experiment table is already fully populated.
    """
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")
        cursor.execute("""
                       INSERT INTO staging_sequencing_experiment
                       SELECT case_id,
                              seq_id,
                              task_id,
                              task_type,
                              0                     AS part,
                              analysis_type,
                              aliquot,
                              patient_id,
                              experimental_strategy,
                              tenant_code,
                              request_priority,
                              vcf_filepath,
                              cnv_vcf_filepath,
                              exomiser_filepath,
                              sex,
                              family_id,
                              family_role,
                              affected_status,
                              histology_type,
                              created_at,
                              updated_at,
                              '1970-01-01 00:00:00' AS ingested_at,
                              false as deleted
                       FROM importable_task
                       """)
        cursor.execute("SELECT * FROM import_new_row;")
        results = cursor.fetchall()

    result_df = pd.DataFrame(results, columns=sequencing_delta_columns)
    assert len(result_df) == 0


def test_sequencing_experiment_existing_wgs_task_partition(
    postgres_clinical_seeds, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """
    Test computing the delta when there's an existing WGS task partition existing.
    """
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")
        cursor.execute("""
                       INSERT INTO staging_sequencing_experiment
                       SELECT case_id,
                              seq_id,
                              task_id,
                              task_type,
                              0                     AS part,
                              analysis_type,
                              aliquot,
                              patient_id,
                              experimental_strategy,
                              tenant_code,
                              request_priority,
                              vcf_filepath,
                              cnv_vcf_filepath,
                              exomiser_filepath,
                              sex,
                              family_id,
                              family_role,
                              affected_status,
                              histology_type,
                              created_at,
                              updated_at,
                              '1970-01-01 00:00:00' AS ingested_at,
                              false as deleted
                       FROM importable_task
                       WHERE seq_id = 22
                         AND task_id = 65
                       """)
        cursor.execute("""
                       INSERT INTO staging_sequencing_experiment
                       SELECT case_id,
                              seq_id,
                              task_id,
                              task_type,
                              1                     AS part,
                              analysis_type,
                              aliquot,
                              patient_id,
                              experimental_strategy,
                              tenant_code,
                              request_priority,
                              vcf_filepath,
                              cnv_vcf_filepath,
                              exomiser_filepath,
                              sex,
                              family_id,
                              family_role,
                              affected_status,
                              histology_type,
                              created_at,
                              updated_at,
                              '1970-01-01 00:00:00' AS ingested_at,
                              false as deleted
                       FROM importable_task
                       WHERE seq_id = 4
                         AND task_id = 4
                       """)
        cursor.execute("SELECT * FROM import_new_row;")
        results = cursor.fetchall()

    result_df = pd.DataFrame(results, columns=sequencing_delta_columns)
    # The 18-row baseline less task 65, the only one of the two inserts that the view actually emits:
    # seq 4 / task 4 matches no row in importable_task, so it subtracts nothing.
    assert len(result_df) == 17


def test_case_status_change_does_not_reimport_case(
    postgres_instance, starrocks_session, radiant_mapping, sequencing_experiment_tables, sequencing_delta_columns
):
    """
    RAD-377: a case status change (PATCH /cases/batch bumps cases.updated_on) brings no data to import. Once the
    case's rows are imported, the change must not put them back in the delta nor make the case pending.
    """
    with starrocks_session.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE staging_sequencing_experiment;")
        cursor.execute("""
                       INSERT INTO staging_sequencing_experiment
                       SELECT case_id,
                              seq_id,
                              task_id,
                              task_type,
                              0                     AS part,
                              analysis_type,
                              aliquot,
                              patient_id,
                              experimental_strategy,
                              tenant_code,
                              request_priority,
                              vcf_filepath,
                              cnv_vcf_filepath,
                              exomiser_filepath,
                              sex,
                              family_id,
                              family_role,
                              affected_status,
                              histology_type,
                              created_at,
                              updated_at,
                              UTC_TIMESTAMP()       AS ingested_at,
                              false as deleted
                       FROM importable_task
                       WHERE case_id = 8
                       """)
        cursor.execute("SELECT COUNT(*) FROM staging_sequencing_experiment;")
        assert cursor.fetchone()[0] > 0

    assert 8 not in {row["case_id"] for row in _facts(starrocks_session, radiant_mapping)}

    with (
        psycopg2.connect(
            host="localhost",
            port=postgres_instance.port,
            database=postgres_instance.radiant_db,
            user=postgres_instance.user,
            password=postgres_instance.password,
        ) as pg_conn,
        pg_conn.cursor() as pg_cursor,
    ):
        pg_cursor.execute(f"SET search_path TO {postgres_instance.radiant_db_schema};")
        pg_cursor.execute("SELECT status_code, updated_on FROM cases WHERE id = 8")
        status_code, updated_on = pg_cursor.fetchone()
        pg_cursor.execute("UPDATE cases SET status_code = 'in_progress', updated_on = NOW() WHERE id = 8")
        pg_conn.commit()
        try:
            with starrocks_session.cursor() as cursor:
                cursor.execute("SELECT * FROM import_new_row;")
                result_df = pd.DataFrame(cursor.fetchall(), columns=sequencing_delta_columns)
            pending = {row["case_id"] for row in _facts(starrocks_session, radiant_mapping)}
        finally:
            pg_cursor.execute(
                "UPDATE cases SET status_code = %s, updated_on = %s WHERE id = 8", (status_code, updated_on)
            )
            pg_conn.commit()

    assert 8 not in set(result_df["case_id"])
    assert 8 not in pending


@pytest.fixture
def normal_shared_with_somatic_case(postgres_clinical_seeds, postgres_instance):
    """RAD-266, the Qlin QA shape: patient 9630's normal experiment 9630 is in germline case 9630 and in the
    tumor-normal somatic case 9631, with the tumor experiment 9631. Task 9630 is the normal's alignment task (no case
    in task_context), task 9631 the germline case's SNV annotation, task 9632 the somatic case's SNV annotation over
    both experiments."""
    execute_clinical(
        postgres_instance,
        """
        INSERT INTO person (id, tenant_code, sex_code, date_of_birth) VALUES (9680, 'radiant', 'female', '2015-01-01');
        INSERT INTO patient (id, submitter_patient_id, organization_code, life_status_code, person_id, tenant_code)
        VALUES (9630, 'PT-9630', 'CQGC', 'alive', 9680, 'radiant');
        INSERT INTO cases (id, proband_id, project_id, status_code, primary_condition, created_on, updated_on,
                           case_type_code, submitter_case_id, tenant_code)
        VALUES (9630, 9630, 1, 'in_progress', 'MONDO:0700092', now(), now(), 'germline', 'RAD266-G', 'radiant'),
               (9631, 9630, 1, 'in_progress', 'MONDO:0700092', now(), now(), 'somatic',  'RAD266-S', 'radiant');
        INSERT INTO family (id, case_id, family_member_id, relationship_to_proband_code, affected_status_code,
                            tenant_code)
        VALUES (9630, 9630, 9630, 'proband', 'affected', 'radiant');
        INSERT INTO sample (id, type_code, histology_code, submitter_sample_id, patient_id, organization_code,
                            tenant_code)
        VALUES (9630, 'dna', 'normal',  'S9630', 9630, 'CQGC', 'radiant'),
               (9631, 'dna', 'tumoral', 'S9631', 9630, 'CQGC', 'radiant');
        INSERT INTO sequencing_experiment (id, sample_id, status_code, aliquot, created_on, updated_on,
                                           experimental_strategy_code, platform_code, tenant_code)
        VALUES (9630, 9630, 'completed', 'A9630', '2026-01-01', '2026-01-01', 'wgs', 'illumina', 'radiant'),
               (9631, 9631, 'completed', 'A9631', '2026-01-01', '2026-01-01', 'wgs', 'illumina', 'radiant');
        INSERT INTO case_has_sequencing_experiment (case_id, sequencing_experiment_id)
        VALUES (9630, 9630), (9631, 9630), (9631, 9631);
        INSERT INTO task (id, task_type_code, created_on, pipeline_name, pipeline_version, genome_build, tenant_code)
        VALUES (9630, 'alignment_germline_variant_calling', '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant'),
               (9631, 'radiant_germline_annotation', '2026-01-03', 'snv-post-processing', 'mock', 'GRch38', 'radiant'),
               (9632, 'radiant_somatic_annotation', '2026-01-03', 'snv-post-processing', 'mock', 'GRch38', 'radiant');
        INSERT INTO task_context (task_id, case_id, sequencing_experiment_id)
        VALUES (9630, null, 9630), (9631, 9630, 9630), (9632, 9631, 9630), (9632, 9631, 9631);
        INSERT INTO document (id, name, data_category_code, data_type_code, format_code, size, url, hash, tenant_code)
        VALUES (9630, 'a9630.cnv.vcf.gz', 'genomic', 'gcnv', 'vcf', 1, 's3://test-vcf/a9630.cnv.vcf.gz', 'mock9630',
                'radiant'),
               (9631, 'a9630.snv.vep.vcf.gz', 'genomic', 'snv', 'vcf', 1, 's3://test-vcf/a9630.snv.vep.vcf.gz',
                'mock9631', 'radiant'),
               (9632, 'a9631.ssnv.vep.vcf.gz', 'genomic', 'ssnv', 'vcf', 1, 's3://test-vcf/a9631.ssnv.vep.vcf.gz',
                'mock9632', 'radiant');
        INSERT INTO task_has_document (task_id, document_id, type)
        VALUES (9630, 9630, 'output'), (9631, 9631, 'output'), (9632, 9632, 'output');
        """,
    )
    yield
    execute_clinical(
        postgres_instance,
        """
        DELETE FROM task_has_document WHERE task_id IN (9630, 9631, 9632);
        DELETE FROM task_context WHERE task_id IN (9630, 9631, 9632);
        DELETE FROM task WHERE id IN (9630, 9631, 9632);
        DELETE FROM document WHERE id IN (9630, 9631, 9632);
        DELETE FROM case_has_sequencing_experiment WHERE case_id IN (9630, 9631);
        DELETE FROM sequencing_experiment WHERE id IN (9630, 9631);
        DELETE FROM sample WHERE id IN (9630, 9631);
        DELETE FROM family WHERE case_id IN (9630, 9631);
        DELETE FROM cases WHERE id IN (9630, 9631);
        DELETE FROM patient WHERE id = 9630;
        DELETE FROM person WHERE id = 9680;
        """,
    )


def test_sequencing_experiment_delta_keeps_germline_tasks_out_of_somatic_cases(
    normal_shared_with_somatic_case, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """RAD-266: the normal's alignment task and the germline annotation task stay in the germline case only, so the
    import gets a single row for each. The somatic case keeps its somatic annotation task, normal included."""
    delta = _delta(starrocks_session, sequencing_delta_columns).query("case_id in [9630, 9631]")

    assert sorted((int(r.case_id), int(r.seq_id), int(r.task_id), r.analysis_type) for r in delta.itertuples()) == [
        (9630, 9630, 9630, "germline"),
        (9630, 9630, 9631, "germline"),
        (9631, 9630, 9632, "somatic"),
        (9631, 9631, 9632, "somatic"),
    ]


@pytest.fixture
def somatic_case_in_the_revised_contract(postgres_clinical_seeds, postgres_instance):
    """RAD-272, the somatic QLIN contract of 2026-11-10: one task per Dragen run. Tumor-normal somatic case 9640 of
    patient 9640, with the normal experiment 9640 and the tumor experiment 9641, and no germline case.

    - task 9640: `alignment_somatic_variant_calling` on the tumor (the tumor-only run, no case in task_context), with
      its raw `ssnv` VCF, its gVCF, its CRAM and its somatic CNV VCF (`scnv`);
    - task 9641: `alignment_germline_variant_calling` on the normal (the germline run, no case in task_context), with
      its `gcnv` VCF and its gVCF;
    - task 9642: `somatic_variant_calling` on both (the tumor-normal run), with its raw `ssnv` VCF;
    - task 9643: `tumor_only_variant_calling` on the tumor, the previous contract, with an `scnv` VCF.
    """
    execute_clinical(
        postgres_instance,
        """
        INSERT INTO person (id, tenant_code, sex_code, date_of_birth) VALUES (9690, 'radiant', 'female', '2015-01-01');
        INSERT INTO patient (id, submitter_patient_id, organization_code, life_status_code, person_id, tenant_code)
        VALUES (9640, 'PT-9640', 'CQGC', 'alive', 9690, 'radiant');
        INSERT INTO cases (id, proband_id, project_id, status_code, primary_condition, created_on, updated_on,
                           case_type_code, submitter_case_id, tenant_code)
        VALUES (9640, 9640, 1, 'in_progress', 'MONDO:0700092', now(), now(), 'somatic', 'RAD272-S', 'radiant');
        INSERT INTO sample (id, type_code, histology_code, submitter_sample_id, patient_id, organization_code,
                            tenant_code)
        VALUES (9640, 'dna', 'normal',  'S9640', 9640, 'CQGC', 'radiant'),
               (9641, 'dna', 'tumoral', 'S9641', 9640, 'CQGC', 'radiant');
        INSERT INTO sequencing_experiment (id, sample_id, status_code, aliquot, created_on, updated_on,
                                           experimental_strategy_code, platform_code, tenant_code)
        VALUES (9640, 9640, 'completed', 'A9640-N', '2026-01-01', '2026-01-01', 'wgs', 'illumina', 'radiant'),
               (9641, 9641, 'completed', 'A9641-T', '2026-01-01', '2026-01-01', 'wgs', 'illumina', 'radiant');
        INSERT INTO case_has_sequencing_experiment (case_id, sequencing_experiment_id)
        VALUES (9640, 9640), (9640, 9641);
        INSERT INTO task (id, task_type_code, created_on, pipeline_name, pipeline_version, genome_build, tenant_code)
        VALUES (9640, 'alignment_somatic_variant_calling',  '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant'),
               (9641, 'alignment_germline_variant_calling', '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant'),
               (9642, 'somatic_variant_calling',            '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant'),
               (9643, 'tumor_only_variant_calling',         '2026-01-02', 'Dragen', '4.4.4', 'GRch38', 'radiant');
        INSERT INTO task_context (task_id, case_id, sequencing_experiment_id)
        VALUES (9640, null, 9641), (9641, null, 9640), (9642, null, 9640), (9642, null, 9641), (9643, 9640, 9641);
        INSERT INTO document (id, name, data_category_code, data_type_code, format_code, size, url, hash, tenant_code)
        VALUES (9640, 'A9641-T.snv.vcf.gz', 'genomic', 'ssnv', 'vcf', 1, 's3://test-vcf/A9641-T.snv.vcf.gz',
                'mock9640', 'radiant'),
               (9641, 'A9641-T.gvcf.gz', 'genomic', 'ssnv', 'gvcf', 1, 's3://test-vcf/A9641-T.gvcf.gz', 'mock9641',
                'radiant'),
               (9642, 'A9641-T.cram', 'genomic', 'alignment', 'cram', 1, 's3://test-vcf/A9641-T.cram', 'mock9642',
                'radiant'),
               (9643, 'A9641-T.cnv.vcf.gz', 'genomic', 'scnv', 'vcf', 1, 's3://test-vcf/A9641-T.cnv.vcf.gz',
                'mock9643', 'radiant'),
               (9644, 'A9640-N.cnv.vcf.gz', 'genomic', 'gcnv', 'vcf', 1, 's3://test-vcf/A9640-N.cnv.vcf.gz',
                'mock9644', 'radiant'),
               (9645, 'A9640-N.gvcf.gz', 'genomic', 'snv', 'gvcf', 1, 's3://test-vcf/A9640-N.gvcf.gz', 'mock9645',
                'radiant'),
               (9646, 'A9641-T_vs_A9640-N.snv.vcf.gz', 'genomic', 'ssnv', 'vcf', 1,
                's3://test-vcf/A9641-T_vs_A9640-N.snv.vcf.gz', 'mock9646', 'radiant'),
               (9647, 'A9641-T.previous.cnv.vcf.gz', 'genomic', 'scnv', 'vcf', 1,
                's3://test-vcf/A9641-T.previous.cnv.vcf.gz', 'mock9647', 'radiant');
        INSERT INTO task_has_document (task_id, document_id, type)
        VALUES (9640, 9640, 'output'), (9640, 9641, 'output'), (9640, 9642, 'output'), (9640, 9643, 'output'),
               (9641, 9644, 'output'), (9641, 9645, 'output'),
               (9642, 9646, 'output'),
               (9643, 9647, 'output');
        """,
    )
    yield
    execute_clinical(
        postgres_instance,
        """
        DELETE FROM task_has_document WHERE task_id IN (9640, 9641, 9642, 9643);
        DELETE FROM task_context WHERE task_id IN (9640, 9641, 9642, 9643);
        DELETE FROM task WHERE id IN (9640, 9641, 9642, 9643);
        DELETE FROM document WHERE id BETWEEN 9640 AND 9647;
        DELETE FROM case_has_sequencing_experiment WHERE case_id = 9640;
        DELETE FROM sequencing_experiment WHERE id IN (9640, 9641);
        DELETE FROM sample WHERE id IN (9640, 9641);
        DELETE FROM cases WHERE id = 9640;
        DELETE FROM patient WHERE id = 9640;
        DELETE FROM person WHERE id = 9690;
        """,
    )


def test_sequencing_experiment_delta_reads_the_somatic_cnv_of_the_tumor_only_run(
    somatic_case_in_the_revised_contract, starrocks_session, sequencing_experiment_tables, sequencing_delta_columns
):
    """RAD-272: the somatic case stages its tumor-only run alone, with its `scnv` VCF and none of its other outputs.

    - the normal's `gcnv` VCF stays out: its `alignment_germline_variant_calling` task gets no row in a somatic case
      (RAD-266), so no germline CNV is loaded for it;
    - the tumor-normal run publishes only a raw `ssnv` VCF, which the annotation reads, not the import;
    - an `scnv` VCF on `tumor_only_variant_calling`, the previous contract, is no longer read.
    """
    delta = _delta(starrocks_session, sequencing_delta_columns).query("case_id == 9640")

    assert len(delta) == 1
    row = delta.iloc[0]
    assert (int(row["task_id"]), row["task_type"], row["analysis_type"]) == (
        9640,
        "alignment_somatic_variant_calling",
        "somatic",
    )
    assert (int(row["seq_id"]), row["histology_type"]) == (9641, "tumoral")
    assert row["cnv_vcf_filepath"] == "s3://test-vcf/A9641-T.cnv.vcf.gz"
    assert pd.isna(row["vcf_filepath"]), "the raw un-annotated ssnv VCF leaked into vcf_filepath"


def _stage_case(starrocks_session, case_id, ingested_at, task_id=None):
    """Copy importable_task rows of `case_id` into staging, part 0, with `ingested_at`; optionally under `task_id`."""
    task = task_id if task_id is not None else "task_id"
    with starrocks_session.cursor() as cursor:
        cursor.execute(
            f"""
            INSERT INTO staging_sequencing_experiment
            SELECT case_id, seq_id, {task}, task_type, 0 AS part, analysis_type, aliquot, patient_id,
                   experimental_strategy, tenant_code, request_priority, vcf_filepath, cnv_vcf_filepath,
                   exomiser_filepath, sex, family_id, family_role, affected_status, histology_type, created_at,
                   updated_at, '{ingested_at}' AS ingested_at, false AS deleted
            FROM importable_task
            WHERE case_id = %s
            """,
            (case_id,),
        )


def _facts_of_case(starrocks_session, radiant_mapping, case_id):
    return sorted(
        (r["state"], int(r["task_id"]), bool(r["deleted"]))
        for r in _facts(starrocks_session, radiant_mapping)
        if r["case_id"] == case_id
    )


def test_a_row_staged_but_not_loaded_is_still_a_fact(empty_staging, starrocks_session, radiant_mapping):
    """Its `import_part` failed: `ingested_at` stays at the epoch, and the next import retries it."""
    _stage_case(starrocks_session, 8, "1970-01-01 00:00:00")
    assert _facts_of_case(starrocks_session, radiant_mapping, 8) == [("staged", 22, False), ("staged", 65, False)]
    entries = [e for e in decide(_facts(starrocks_session, radiant_mapping)).entries if e.case_id == 8]
    assert {str(r) for e in entries for r in e.reasons} == {"retry"}


def test_a_loaded_row_is_no_fact(empty_staging, starrocks_session, radiant_mapping):
    _stage_case(starrocks_session, 8, "2099-01-01 00:00:00")
    assert _facts_of_case(starrocks_session, radiant_mapping, 8) == []


def test_a_staged_row_of_a_task_gone_from_the_clinical_model_is_deleted(
    empty_staging, starrocks_session, radiant_mapping
):
    """Detected on the fly, before any flag: the decision flags it and `import_part` purges its data."""
    _stage_case(starrocks_session, 8, "2099-01-01 00:00:00", task_id=999999)
    facts = _facts_of_case(starrocks_session, radiant_mapping, 8)
    # Task 65 is new again (staged under another id), task 999999 is gone.
    assert ("staged", 999999, True) in facts
    assert decide(_facts(starrocks_session, radiant_mapping)).deleted_task_ids == [999999]
