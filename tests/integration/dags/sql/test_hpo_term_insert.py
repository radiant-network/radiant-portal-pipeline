"""`hpo_term` copies the parents, alternate ids and names of `hpo_terms_v1` as published.

Fixture `tests/resources/integration/open_data/hpo_terms_v1.tsv`.
"""

import json
import os

import jinja2
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table


@pytest.fixture
def hpo_terms(starrocks_session, open_data_iceberg_tables, radiant_mapping):
    _create_table(starrocks_session, "open_data", "hpo_term", radiant_mapping, truncate=True)
    with open(os.path.join(_SQL_DIR, "open_data", "hpo_term_insert.sql")) as f_in:
        sql = jinja2.Template(f_in.read()).render({"mapping": radiant_mapping})

    target = radiant_mapping["starrocks_hpo_term"]
    with starrocks_session.cursor() as cursor:
        # The mapping value carries the ref clause, which REFRESH does not take.
        cursor.execute(f"REFRESH EXTERNAL TABLE {radiant_mapping['iceberg_hpo_term'].split(' VERSION AS OF ')[0]}")
        cursor.execute(sql)
        cursor.execute(f"SELECT id, term, parents, alt_ids, name, name_en, name_fr FROM {target}")
        rows = {
            row[0]: {
                "term": row[1],
                "parents": json.loads(row[2]),
                "alt_ids": json.loads(row[3]),
                "name": row[4],
                "name_en": row[5],
                "name_fr": row[6],
            }
            for row in cursor.fetchall()
        }

    yield rows

    with starrocks_session.cursor() as cursor:
        cursor.execute(f"TRUNCATE TABLE {target}")


def test_a_term_with_several_parents_keeps_them_all(hpo_terms):
    assert hpo_terms["HP:0000003"]["parents"] == ["HP:0000107", "HP:0012210"]
    assert hpo_terms["HP:0000003"]["alt_ids"] == ["HP:0004715"]


def test_a_term_with_several_alternate_ids_keeps_them_all(hpo_terms):
    assert hpo_terms["HP:0000008"]["alt_ids"] == ["HP:0000013", "HP:0000015"]


def test_the_root_and_an_obsolete_term_get_empty_arrays_not_null(hpo_terms):
    for term_id in ("HP:0000001", "HP:0000004"):
        assert hpo_terms[term_id]["parents"] == []
        assert hpo_terms[term_id]["alt_ids"] == []


def test_the_generated_term_is_unchanged(hpo_terms):
    assert hpo_terms["HP:0000118"]["term"] == "HP:0000118 Phenotypic abnormality"
    assert hpo_terms["HP:0000118"]["parents"] == ["HP:0000001"]


def test_name_en_copies_the_english_name_and_name_keeps_it(hpo_terms):
    assert all(row["name_en"] == row["name"] for row in hpo_terms.values())
    assert hpo_terms["HP:0000118"]["name"] == "Phenotypic abnormality"


def test_a_translated_term_gets_its_french_name_and_an_untranslated_one_none(hpo_terms):
    assert hpo_terms["HP:0000118"]["name_fr"] == "Anomalie phénotypique"
    assert hpo_terms["HP:0000008"]["name_fr"] is None


def test_the_french_name_starts_with_a_capital_even_an_accented_one(hpo_terms):
    assert hpo_terms["HP:0001698"]["name_fr"] == "Épanchement péricardique"
