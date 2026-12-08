"""dbnsfp_insert.sql and gnomad_constraint_insert.sql copy the scores of their contract tables unchanged.

Both inserts are positional, so each test compares the new columns with the source columns they come from: a
column out of place gives another score. The tables are test-local copies (the init DDL rendered under other
names), so the shared dbnsfp and gnomad_constraint stay untouched.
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
    }
    _create_table(starrocks_session, "radiant", "variant_lookup", mapping, truncate=False)
    with starrocks_session.cursor() as cursor:
        for table in ("iceberg_dbnsfp", "iceberg_gnomad_constraint"):
            # The mapping value carries the ref clause, which REFRESH does not take.
            cursor.execute(f"REFRESH EXTERNAL TABLE {mapping[table].split(' VERSION AS OF ')[0]}")

    yield mapping

    with starrocks_session.cursor() as cursor:
        for table in ("starrocks_dbnsfp", "starrocks_gnomad_constraint"):
            cursor.execute(f"DROP TABLE IF EXISTS {mapping[table]} FORCE")


def _insert(starrocks_session, mapping, table_name):
    _create_table(starrocks_session, "open_data", table_name, mapping, truncate=False)
    with open(os.path.join(_SQL_DIR, "open_data", f"{table_name}_insert.sql")) as f_in:
        sql = jinja2.Template(f_in.read()).render({"mapping": mapping})
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)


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
        f"SELECT ensembl_transcript_id, CAST(BayesDel_noAF_score AS FLOAT) FROM {local_mapping['iceberg_dbnsfp']} d",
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
        f"SELECT transcript, CAST(cds_length AS INT), CAST(mis_z_score AS FLOAT) "
        f"FROM {local_mapping['iceberg_gnomad_constraint']} t",
    )
    target = _fetch(
        starrocks_session,
        f"SELECT transcript_id, cds_length, mis_z FROM {local_mapping['starrocks_gnomad_constraint']}",
    )

    assert source
    assert len(target) == len(source)
    assert {row[0]: row[1:] for row in target} == {row[0]: row[1:] for row in source}
