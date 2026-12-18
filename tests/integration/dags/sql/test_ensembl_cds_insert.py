"""The MANE CDS segments and the MANE transcripts, loaded from `ensembl_cds_v1` and `ensembl_transcript_v1`.

CDS fixture `tests/resources/integration/open_data/ensembl_cds_v1.tsv`: one gene, a MANE Select transcript with two
segments, a MANE Plus Clinical one, a transcript with neither flag and one with no flag at all.
"""

import os

import jinja2

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table


def _load(starrocks_session, radiant_mapping, table, source):
    _create_table(starrocks_session, "open_data", table, radiant_mapping, truncate=True)
    with open(os.path.join(_SQL_DIR, "open_data", f"{table}_insert.sql")) as f_in:
        sql = jinja2.Template(f_in.read()).render({"mapping": radiant_mapping})

    target = radiant_mapping[f"starrocks_{table}"]
    with starrocks_session.cursor() as cursor:
        # The mapping value carries the ref clause, which REFRESH does not take.
        cursor.execute(f"REFRESH EXTERNAL TABLE {radiant_mapping[source].split(' VERSION AS OF ')[0]}")
        cursor.execute(sql)
        cursor.execute(
            "SELECT transcript_id, chromosome, `start`, `end`, gene_id, is_mane_select, is_mane_plus_clinical "
            f"FROM {target} ORDER BY transcript_id, `start`"
        )
        rows = cursor.fetchall()
        cursor.execute(f"TRUNCATE TABLE {target}")
    return [(*r[:5], bool(r[5]), bool(r[6])) for r in rows]


def test_only_the_mane_segments_are_kept_with_their_flags(
    starrocks_session, open_data_iceberg_tables, radiant_mapping
):
    assert _load(starrocks_session, radiant_mapping, "ensembl_cds", "iceberg_ensembl_cds") == [
        ("ENST00000605011", "7", 1010000, 1010200, "ENSG00000605001", True, False),
        ("ENST00000605011", "7", 1020000, 1020150, "ENSG00000605001", True, False),
        ("ENST00000605012", "7", 1010000, 1010200, "ENSG00000605001", False, True),
    ]


def test_only_the_mane_transcripts_are_kept_with_their_flags(
    starrocks_session, open_data_iceberg_tables, radiant_mapping
):
    """The canonical-only transcript and those with no flag are dropped."""
    assert _load(starrocks_session, radiant_mapping, "ensembl_mane_transcript", "iceberg_ensembl_transcript") == [
        ("ENST00000259396", "9", 129636000, 129642000, "ENSG00000229314", True, False),
        ("ENST00000900012", "7", 3010000, 3020000, "ENSG00000900001", False, True),
        ("ENST00000900021", "7", 1010000, 1020000, "ENSG00000900002", True, False),
    ]
