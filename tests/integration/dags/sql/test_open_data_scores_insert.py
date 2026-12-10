"""dbnsfp_insert.sql, gnomad_constraint_insert.sql and gnomad_insert.sql copy the values of their contract tables
unchanged.

The inserts are positional, so each test compares the new columns with the source columns they come from: a
column out of place gives another value. The tables are test-local copies (the init DDL rendered under other
names), so the shared dbnsfp, gnomad_constraint and gnomad_joint stay untouched.
"""

import os
import uuid

import jinja2
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table


@pytest.fixture
def local_mapping(starrocks_session, open_data_iceberg_tables, radiant_mapping):
    suffix = uuid.uuid4().hex[:8]
    database_name = radiant_mapping["starrocks_dbnsfp"].split(".")[0]
    mapping = {
        **radiant_mapping,
        "starrocks_dbnsfp": f"{database_name}.test_dbnsfp_{suffix}",
        "starrocks_gnomad_constraint": f"{database_name}.test_gnomad_constraint_{suffix}",
        "starrocks_gnomad_joint": f"{database_name}.test_gnomad_joint_{suffix}",
        "local_variant_lookup": f"{database_name}.test_variant_lookup_{suffix}",
    }
    _create_table(starrocks_session, "radiant", "variant_lookup", mapping, truncate=False)
    with open(os.path.join(_SQL_DIR, "radiant", "init", "variant_id_udf.sql")) as f_in:
        udf_sql = jinja2.Template(f_in.read()).render({"params": {"udf_release_version": "v2.0.0"}})
    with starrocks_session.cursor() as cursor:
        # The inserts call GET_VARIANT_ID; without this, the file passes only after a test that creates it.
        cursor.execute(udf_sql)
        for table in ("iceberg_dbnsfp", "iceberg_gnomad_constraint", "iceberg_gnomad_joint"):
            # The mapping value carries the ref clause, which REFRESH does not take.
            cursor.execute(f"REFRESH EXTERNAL TABLE {mapping[table].split(' VERSION AS OF ')[0]}")

    yield mapping

    with starrocks_session.cursor() as cursor:
        for table in (
            "starrocks_dbnsfp",
            "starrocks_gnomad_constraint",
            "starrocks_gnomad_joint",
            "local_variant_lookup",
        ):
            cursor.execute(f"DROP TABLE IF EXISTS {mapping[table]} FORCE")


def _run(starrocks_session, mapping, sql_name):
    with open(os.path.join(_SQL_DIR, "open_data", f"{sql_name}.sql")) as f_in:
        sql = jinja2.Template(f_in.read()).render({"mapping": mapping})
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)


def _insert(starrocks_session, mapping, table_name):
    _create_table(starrocks_session, "open_data", table_name, mapping, truncate=False)
    _run(starrocks_session, mapping, f"{table_name}_insert")


def _fetch(starrocks_session, sql):
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def _sorted(rows):
    return sorted(rows, key=lambda row: (row[0] or "", row[1] is not None, row[1] or 0))


def test_dbnsfp_copies_bayesdel_noaf_score(starrocks_session, local_mapping):
    _insert(starrocks_session, local_mapping, "dbnsfp")

    source = _fetch(
        starrocks_session,
        f"SELECT ensembl_transcript_id, BayesDel_noAF_score FROM {local_mapping['iceberg_dbnsfp']} d",
    )
    target = _fetch(
        starrocks_session,
        f"SELECT ensembl_transcript_id, bayesdel_noaf_score FROM {local_mapping['starrocks_dbnsfp']}",
    )

    assert _sorted(target) == _sorted(source)
    assert any(score is None for _, score in target)
    assert any(score is not None for _, score in target)


def test_gnomad_constraint_copies_cds_length_and_mis_z(starrocks_session, local_mapping):
    _insert(starrocks_session, local_mapping, "gnomad_constraint")

    source = _fetch(
        starrocks_session,
        f"SELECT transcript, cds_length, CAST(mis_z_score AS FLOAT) "
        f"FROM {local_mapping['iceberg_gnomad_constraint']} t",
    )
    target = _fetch(
        starrocks_session,
        f"SELECT transcript_id, cds_length, mis_z FROM {local_mapping['starrocks_gnomad_constraint']}",
    )

    assert source
    assert len(target) == len(source)
    assert {row[0]: row[1:] for row in target} == {row[0]: row[1:] for row in source}


def _nulls_first(row):
    return tuple((value is not None, value if value is not None else 0) for value in row)


def test_gnomad_joint_copies_grpmax_and_faf95(starrocks_session, local_mapping):
    # As the import does: first the hashes of the variants GET_VARIANT_ID cannot encode (long indels), or their
    # locus_id is NULL and the insert filters them. A local lookup keeps those rows out of the shared one.
    mapping = {**local_mapping, "starrocks_variant_lookup": local_mapping["local_variant_lookup"]}
    _create_table(starrocks_session, "radiant", "variant_lookup", mapping, truncate=False)
    _run(starrocks_session, mapping, "gnomad_insert_hashes")
    _insert(starrocks_session, mapping, "gnomad")

    source = _fetch(
        starrocks_session,
        "SELECT af_joint, ac_joint, an_joint, hom_joint, grpmax_joint, af_grpmax_joint, an_grpmax_joint, "
        f"faf95_max_joint, faf95_max_gen_anc_joint FROM {local_mapping['iceberg_gnomad_joint']} t",
    )
    target = _fetch(
        starrocks_session,
        "SELECT af, ac, an, hom, grpmax, af_grpmax, an_grpmax, faf95_max, faf95_max_gen_anc "
        f"FROM {local_mapping['starrocks_gnomad_joint']}",
    )

    assert source
    assert sorted(target, key=_nulls_first) == sorted(source, key=_nulls_first)
    # Rows with AC = 0 have no grpmax and no FAF, and rows with AC = 1 a grpmax and no FAF: both are kept.
    assert any(row[1] == 0 and row[4:] == (None,) * 5 for row in target)
    assert any(row[4] is not None and row[7] is None for row in target)
    assert any(None not in row for row in target)
