"""`mondo_term` copies the parents and alternate ids of `mondo_v1` as published.

Fixture `tests/resources/integration/open_data/mondo_v1.tsv`.
"""

import json
import os

import jinja2
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table


@pytest.fixture(scope="module")
def mondo_terms(starrocks_session, open_data_iceberg_tables, radiant_mapping):
    _create_table(starrocks_session, "open_data", "mondo_term", radiant_mapping, truncate=True)
    with open(os.path.join(_SQL_DIR, "open_data", "mondo_term_insert.sql")) as f_in:
        sql = jinja2.Template(f_in.read()).render({"mapping": radiant_mapping})

    target = radiant_mapping["starrocks_mondo_term"]
    with starrocks_session.cursor() as cursor:
        # The mapping value carries the ref clause, which REFRESH does not take.
        cursor.execute(f"REFRESH EXTERNAL TABLE {radiant_mapping['iceberg_mondo_term'].split(' VERSION AS OF ')[0]}")
        cursor.execute(sql)
        cursor.execute(f"SELECT id, term, parents, alt_ids FROM {target}")
        rows = {
            row[0]: {"term": row[1], "parents": json.loads(row[2]), "alt_ids": json.loads(row[3])}
            for row in cursor.fetchall()
        }

    yield rows

    with starrocks_session.cursor() as cursor:
        cursor.execute(f"TRUNCATE TABLE {target}")


def test_a_term_with_several_parents_keeps_them_all(mondo_terms):
    assert mondo_terms["MONDO:0000005"]["parents"] == ["MONDO:0000004", "MONDO:0700096"]


def test_a_term_with_alternate_ids_keeps_them_all(mondo_terms):
    assert mondo_terms["MONDO:0000009"]["alt_ids"] == ["MONDO:0008332", "MONDO:0017922"]


def test_the_root_and_an_obsolete_term_get_empty_arrays_not_null(mondo_terms):
    for term_id in ("MONDO:0000001", "MONDO:0000014"):
        assert mondo_terms[term_id]["parents"] == []
        assert mondo_terms[term_id]["alt_ids"] == []


def test_the_generated_term_is_unchanged(mondo_terms):
    assert mondo_terms["MONDO:0700096"]["term"] == "MONDO:0700096 human disease"
