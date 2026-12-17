"""The binned simpleRepeat table, copied from `ucsc_simple_repeat_v1`.

Fixture `tests/resources/integration/open_data/ucsc_simple_repeat_v1.tsv`: one repeat listed twice with two
periods, one that crosses the 20,000 bin boundary, one on X, one on an alt contig.
"""

import os

import jinja2
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table


def _fetch(starrocks_session, sql):
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def _run_insert(starrocks_session, radiant_mapping):
    with starrocks_session.cursor() as cursor:
        # The mapping value carries the ref clause, which REFRESH does not take.
        iceberg_table = radiant_mapping["iceberg_ucsc_simple_repeat"].split(" VERSION AS OF ")[0]
        cursor.execute(f"REFRESH EXTERNAL TABLE {iceberg_table}")
        with open(os.path.join(_SQL_DIR, "open_data", "ucsc_simple_repeat_insert.sql")) as f_in:
            cursor.execute(jinja2.Template(f_in.read()).render({"mapping": radiant_mapping}))


@pytest.fixture
def simple_repeat(starrocks_session, open_data_iceberg_tables, radiant_mapping):
    _create_table(starrocks_session, "open_data", "ucsc_simple_repeat", radiant_mapping, truncate=True)
    _run_insert(starrocks_session, radiant_mapping)
    yield radiant_mapping["starrocks_ucsc_simple_repeat"]
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"TRUNCATE TABLE {radiant_mapping['starrocks_ucsc_simple_repeat']}")


def _repeats_at(starrocks_session, table, chromosome, position):
    """The reader's lookup: equi-join on the position's bin, then the interval check."""
    rows = _fetch(
        starrocks_session,
        f"SELECT `start`, `end`, period FROM {table} "
        f"WHERE chromosome = '{chromosome}' AND bin = {position} DIV 10000 "
        f"AND `start` <= {position} AND `end` >= {position} ORDER BY period",
    )
    return [tuple(row) for row in rows]


def test_one_row_per_bin_the_repeat_touches(simple_repeat, starrocks_session):
    rows = _fetch(starrocks_session, f"SELECT chromosome, bin, `start`, `end` FROM {simple_repeat} ORDER BY 1, 2, 3")
    assert [tuple(row) for row in rows] == [
        ("1", 1, 10001, 10468),
        ("1", 1, 10001, 10468),
        ("1", 1, 19995, 20010),
        ("1", 2, 19995, 20010),
        ("X", 15, 155001, 155050),
    ]


def test_an_alt_contig_is_not_loaded(simple_repeat, starrocks_session):
    sql = f"SELECT COUNT(*) FROM {simple_repeat} WHERE chromosome LIKE '%KI270706%'"
    assert _fetch(starrocks_session, sql)[0][0] == 0


@pytest.mark.parametrize("position", [19995, 19999, 20000, 20010])
def test_every_base_of_a_repeat_across_bins_finds_it_once(simple_repeat, starrocks_session, position):
    assert _repeats_at(starrocks_session, simple_repeat, "1", position) == [(19995, 20010, 2)]


@pytest.mark.parametrize("position", [19994, 20011])
def test_the_bases_just_outside_a_repeat_do_not_find_it(simple_repeat, starrocks_session, position):
    assert _repeats_at(starrocks_session, simple_repeat, "1", position) == []


def test_a_repeat_listed_with_two_periods_keeps_both(simple_repeat, starrocks_session):
    rows = _fetch(
        starrocks_session,
        f"SELECT period, copy_number FROM {simple_repeat} WHERE chromosome = '1' AND `start` = 10001 ORDER BY 1",
    )
    assert [tuple(row) for row in rows] == [(6, 77.2), (12, 38.6)]


def test_a_second_import_gives_the_same_rows(simple_repeat, starrocks_session, radiant_mapping):
    _run_insert(starrocks_session, radiant_mapping)
    assert _fetch(starrocks_session, f"SELECT COUNT(*) FROM {simple_repeat}")[0][0] == 5
