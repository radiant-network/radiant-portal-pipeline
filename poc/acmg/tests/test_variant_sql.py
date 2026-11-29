import pytest
from acmg.db import connect, execute, sql
from local.setup import sql as local_sql

DB = "acmg_poc_variant_test"


@pytest.fixture(autouse=True)
def local_starrocks():
    try:
        connect().close()
    except Exception:
        pytest.skip("no local StarRocks")
    execute(f"DROP DATABASE IF EXISTS {DB} FORCE; CREATE DATABASE {DB}")
    execute(sql("create_tables.sql", output_db=DB))
    execute(local_sql("schema.sql", shared_db=DB, tenant_db=DB))
    yield
    execute(f"DROP DATABASE IF EXISTS {DB} FORCE")


def test_exon_3p_nt_follows_the_strand():
    # Exon 1000-1100 on +, exon 2000-2100 on -: both variants sit 30 nt from their exon's 3' end.
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start) VALUES (1, '1', 1070), (2, '1', 2030)")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences)"
            f" VALUES (1, 'G1', 'T1', ['stop_gained']), (2, 'G2', 'T2', ['frameshift_variant'])")
    execute(f"INSERT INTO {DB}.ensembl_exon_by_gene (gene_id, exon_id, chromosome, start, end, transcript_ids, strand)"
            f" VALUES ('g1', 'e1', '1', 1000, 1100, ['T1.3'], '+'), ('g2', 'e2', '1', 2000, 2100, ['T2.1'], '-')")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10)
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, exon_3p_nt FROM ({query}) f ORDER BY locus_id")
        assert cur.fetchall() == ((1, 30), (2, 30))
