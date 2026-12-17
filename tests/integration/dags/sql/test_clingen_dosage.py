"""The ClinGen dosage tables, copied from `clingen_dosage_gene_v1` and `clingen_dosage_region_v1`.

Fixtures `tests/resources/integration/open_data/clingen_dosage_{gene,region}_v1.tsv`: real ClinGen rows, plus an
invented NCBI id (`99999001`) that no HGNC gene carries.
"""

import os

import jinja2
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table
from tests.integration.dags.sql.test_hgnc_gene_lookup import _build as _build_hgnc_lookup

_TABLES = ("clingen_dosage_gene", "clingen_dosage_region")


def _run_inserts(starrocks_session, radiant_mapping):
    with starrocks_session.cursor() as cursor:
        for table in _TABLES:
            # The mapping value carries the ref clause, which REFRESH does not take.
            cursor.execute(f"REFRESH EXTERNAL TABLE {radiant_mapping[f'iceberg_{table}'].split(' VERSION AS OF ')[0]}")
            with open(os.path.join(_SQL_DIR, "open_data", f"{table}_insert.sql")) as f_in:
                cursor.execute(jinja2.Template(f_in.read()).render({"mapping": radiant_mapping}))


def _fetch(starrocks_session, sql):
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


@pytest.fixture
def clingen_tables(starrocks_session, open_data_iceberg_tables, radiant_mapping):
    _create_table(starrocks_session, "open_data", "hgnc_gene_lookup", radiant_mapping, truncate=True)
    _build_hgnc_lookup(starrocks_session, radiant_mapping)
    for table in _TABLES:
        _create_table(starrocks_session, "open_data", table, radiant_mapping, truncate=True)
    _run_inserts(starrocks_session, radiant_mapping)
    yield {table: radiant_mapping[f"starrocks_{table}"] for table in _TABLES}
    with starrocks_session.cursor() as cursor:
        for table in ("hgnc_gene_lookup", *_TABLES):
            cursor.execute(f"TRUNCATE TABLE {radiant_mapping[f'starrocks_{table}']}")


@pytest.fixture
def genes(clingen_tables, starrocks_session):
    rows = _fetch(
        starrocks_session,
        f"SELECT ncbi_gene_id, symbol, hgnc_id, hi_score, ts_score FROM {clingen_tables['clingen_dosage_gene']}",
    )
    return {ncbi_gene_id: rest for ncbi_gene_id, *rest in rows}


def test_a_known_ncbi_id_gets_its_hgnc_id(genes):
    assert genes[675] == ["BRCA2", "HGNC:1101", 3, 0]
    assert genes[5277] == ["PIGA", "HGNC:8957", 1, 0]


def test_an_unknown_ncbi_id_keeps_its_row_without_hgnc_id(genes):
    assert genes[99999001] == ["NOTINHGNC", None, 0, 0]


def test_scores_are_copied_as_published(genes):
    """-1 and 30 are ClinGen codes, kept as is; a score not yet evaluated stays null, not 0."""
    assert genes[1462][3] == -1
    assert genes[57505][2:] == [30, None]


def test_the_region_list_is_copied_whole(clingen_tables, starrocks_session):
    rows = _fetch(
        starrocks_session,
        f"SELECT isca_id, chromosome, start, `end`, hi_score, ts_score, date_last_evaluated "
        f"FROM {clingen_tables['clingen_dosage_region']} ORDER BY isca_id",
    )
    assert [row[0] for row in rows] == ["ISCA-37446", "ISCA-46294", "ISCA-46304"]
    assert rows[0][1:6] == ("22", 18924718, 21111383, 3, 3)
    assert str(rows[0][6]) == "2025-07-19"


def test_a_second_import_gives_the_same_rows(clingen_tables, starrocks_session, radiant_mapping):
    def counts():
        return [_fetch(starrocks_session, f"SELECT COUNT(*) FROM {table}")[0][0] for table in clingen_tables.values()]

    before = counts()
    _run_inserts(starrocks_session, radiant_mapping)
    assert counts() == before == [6, 3]
