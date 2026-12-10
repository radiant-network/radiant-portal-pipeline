"""RAD-605 -- the MANE CDS segments, loaded from `ensembl_cds_v1`.

Fixture `tests/resources/integration/open_data/ensembl_cds_v1.tsv`: one gene, a MANE Select transcript with two
segments, a MANE Plus Clinical one, a transcript with neither flag and one with no flag at all.
"""

import os

import jinja2
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table


@pytest.fixture
def cds_rows(starrocks_session, open_data_iceberg_tables, radiant_mapping):
    _create_table(starrocks_session, "open_data", "ensembl_cds", radiant_mapping, truncate=True)
    with open(os.path.join(_SQL_DIR, "open_data", "ensembl_cds_insert.sql")) as f_in:
        sql = jinja2.Template(f_in.read()).render({"mapping": radiant_mapping})

    target = radiant_mapping["starrocks_ensembl_cds"]
    with starrocks_session.cursor() as cursor:
        # The mapping value carries the ref clause, which REFRESH does not take.
        cursor.execute(f"REFRESH EXTERNAL TABLE {radiant_mapping['iceberg_ensembl_cds'].split(' VERSION AS OF ')[0]}")
        cursor.execute(sql)
        cursor.execute(
            "SELECT transcript_id, chromosome, `start`, `end`, gene_id, is_mane_select, is_mane_plus_clinical "
            f"FROM {target} ORDER BY transcript_id, `start`"
        )
        rows = cursor.fetchall()

    yield rows

    with starrocks_session.cursor() as cursor:
        cursor.execute(f"TRUNCATE TABLE {target}")


def test_only_the_mane_segments_are_kept_with_their_flags(cds_rows):
    assert [(r[0], r[1], r[2], r[3], r[4], bool(r[5]), bool(r[6])) for r in cds_rows] == [
        ("ENST00000605011", "7", 1010000, 1010200, "ENSG00000605001", True, False),
        ("ENST00000605011", "7", 1020000, 1020150, "ENSG00000605001", True, False),
        ("ENST00000605012", "7", 1010000, 1010200, "ENSG00000605001", False, True),
    ]
