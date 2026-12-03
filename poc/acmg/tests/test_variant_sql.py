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
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="g.af")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, exon_3p_nt FROM ({query}) f ORDER BY locus_id")
        assert cur.fetchall() == ((1, 30), (2, 30))


def test_in_repeat_flags_in_frame_indels_overlapping_a_repeat():
    # Repeat 1000-1050; deletion at 995 spans 995-1004 (overlaps), insertion at 1060 does not, missense at 1010 is
    # inside but not in-frame.
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start, reference, alternate) VALUES"
            f" (1, '1', 995, 'ACGTACGTAC', 'A'), (2, '1', 1060, 'A', 'ACGT'), (3, '1', 1010, 'A', 'G')")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences) VALUES"
            f" (1, 'G1', 'T1', ['inframe_deletion']), (2, 'G1', 'T1', ['inframe_insertion']),"
            f" (3, 'G1', 'T1', ['missense_variant'])")
    execute(f"INSERT INTO {DB}.repeat_region (chromosome, bin, start, end) VALUES ('1', 0, 1000, 1050)")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="g.af")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, in_repeat FROM ({query}) f ORDER BY locus_id")
        assert cur.fetchall() == ((1, 1), (2, 0), (3, 0))


def test_stop_codon_splice_exon_critical_region_and_functional_repeat():
    # T1 on +: exons 100-199, 300-399, 500-599 (the last).
    execute(f"INSERT INTO {DB}.ensembl_exon_by_gene (gene_id, exon_id, chromosome, start, end, transcript_ids, strand)"
            f" VALUES ('g', 'e1', '1', 100, 199, ['T1.1'], '+'), ('g', 'e2', '1', 300, 399, ['T1.1'], '+'),"
            f" ('g', 'e3', '1', 500, 599, ['T1.1'], '+')")
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start, reference, alternate) VALUES"
            f" (1, '1', 150, 'A', 'AG'), (2, '1', 350, 'C', 'T'), (3, '1', 401, 'G', 'A'), (4, '1', 1010, 'A', 'AGCC')")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences, aa_change) VALUES"
            f" (1, 'G1', 'T1', ['frameshift_variant'], 'p.Arg10GlyfsTer60'), (2, 'G1', 'T1', ['stop_gained'], 'p.Gln84Ter'),"
            f" (3, 'G1', 'T1', ['splice_donor_variant'], NULL), (4, 'G1', 'T1', ['inframe_insertion'], NULL)")
    execute(f"INSERT INTO {DB}.repeat_region (chromosome, bin, start, end) VALUES ('1', 0, 1000, 1050)")
    # ClinVar: an expert P/LP nonsense 3' of loci 1-3, another 5' of them, a P/LP in-frame deletion in the repeat.
    execute(f"INSERT INTO {DB}.clinvar (locus_id, chromosome, start, clin_sig, mc, geneinfo, name) VALUES"
            f" (10, '1', 550, ['Pathogenic'], ['nonsense'], 'G1:1', '10'),"
            f" (11, '1', 120, ['Pathogenic'], ['nonsense'], 'G1:1', '11'),"
            f" (12, '1', 1020, ['Likely_pathogenic'], ['inframe_deletion'], 'G1:1', '12')")
    execute(f"INSERT INTO {DB}.clinvar_rcv_summary (locus_id, review_status_stars) VALUES (10, 2), (11, 2), (12, 1)")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="g.af")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, ptc_exons_from_end, ptc_3p_nt, splice_exons_from_end, plp_lof_3p, in_repeat,"
                    f" repeat_plp_indel FROM ({query}) f ORDER BY locus_id")
        rows = cur.fetchall()
    # Frameshift at 150: stop 59 codons on (177 nt), in the last exon, 72 nt from its end.
    assert rows[0] == (1, 0, 72, None, 1, 0, 0)
    # Stop at 350: penultimate exon, 49 nt from its end.
    assert rows[1] == (2, 1, 49, None, 1, 0, 0)
    # Donor site next to the penultimate exon's end.
    assert rows[2] == (3, None, None, 1, 1, 0, 0)
    # In-frame insertion in a repeat that holds a ClinVar P/LP in-frame deletion.
    assert rows[3] == (4, None, None, None, 0, 1, 1)


def test_removed_fraction_from_the_first_changed_residue():
    # T1: 300 nt of CDS (100 codons).
    execute(f"INSERT INTO {DB}.gnomad_constraint (transcript, cds_length) VALUES ('T1', 300)")
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start) VALUES (1, '1', 10), (2, '1', 20), (3, '1', 30)")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences, aa_change) VALUES"
            f" (1, 'G1', 'T1', ['stop_gained'], 'p.Gln84Ter'), (2, 'G1', 'T1', ['frameshift_variant'], 'p.Arg10GlyfsTer60'),"
            f" (3, 'G1', 'T1', ['missense_variant'], 'p.Arg10Gly')")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="g.af")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, round(removed_fraction, 2) FROM ({query}) f ORDER BY locus_id")
        assert [(r[0], None if r[1] is None else float(r[1])) for r in cur.fetchall()] == [(1, 0.17), (2, 0.91), (3, None)]


def test_clinvar_plp_submitters_and_pmids():
    # Locus 1: two submitters call it P/LP (one twice), a third VUS; locus 2: one, and a conflict.
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start) VALUES (1, '1', 10), (2, '1', 20)")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences)"
            f" VALUES (1, 'G1', 'T1', ['missense_variant']), (2, 'G1', 'T1', ['missense_variant'])")
    execute(f"INSERT INTO {DB}.clinvar_rcv_summary (locus_id, review_status_stars, submissions) VALUES"
            f" (1, 1, [named_struct('submitter', 'A', 'clinical_significance', 'Pathogenic'),"
            f" named_struct('submitter', 'A', 'clinical_significance', 'Likely pathogenic'),"
            f" named_struct('submitter', 'B', 'clinical_significance', 'Likely pathogenic'),"
            f" named_struct('submitter', 'C', 'clinical_significance', 'Uncertain significance')]),"
            f" (2, 1, [named_struct('submitter', 'A', 'clinical_significance', 'Pathogenic'),"
            f" named_struct('submitter', 'D', 'clinical_significance', 'Conflicting classifications of pathogenicity')])")
    execute(f"INSERT INTO {DB}.clinvar (locus_id, chromosome, start, clin_sig, mc, geneinfo, name) VALUES"
            f" (2, '1', 20, ['Pathogenic'], ['missense_variant'], 'G1:1', '20')")
    execute(f"INSERT INTO {DB}.clinvar_citation (variation_id, pmids) VALUES ('20', [111, 222])")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="g.af")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, clinvar_plp_submitters, clinvar_pmids FROM ({query}) f ORDER BY locus_id")
        assert cur.fetchall() == ((1, 2, 0), (2, 1, 2))


def test_revel_from_another_transcript_of_the_same_gene():
    # Locus 1: T1 (classified, no REVEL), T2 same gene 0.9, T3 another gene 0.99. Locus 2: T1 has its own 0.3.
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start) VALUES (1, '1', 10), (2, '1', 20)")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences, revel_score) VALUES"
            f" (1, 'G1', 'T1', ['missense_variant'], NULL), (1, 'G1', 'T2', ['missense_variant'], NULL),"
            f" (1, 'G2', 'T3', ['missense_variant'], NULL), (2, 'G1', 'T1', ['missense_variant'], 0.3)")
    execute(f"INSERT INTO {DB}.dbnsfp (locus_id, ensembl_transcript_id, revel_score) VALUES"
            f" (1, 'T1', NULL), (1, 'T2', 0.9), (1, 'T3', 0.99), (2, 'T2', 0.8)")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence WHERE transcript_id = 'T1'"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="g.af")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, round(revel_score, 2), revel_other_transcript FROM ({query}) f ORDER BY locus_id")
        assert [(r[0], float(r[1]), r[2]) for r in cur.fetchall()] == [(1, 0.9, 1), (2, 0.3, 0)]


def test_gene_missense_submitted_plp_counts_conflicts_with_a_plp_submission():
    # G1 missense: locus 10 conflicting with one P submission, 11 only VUS, 12 a P nonsense.
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start) VALUES (1, '1', 10)")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences)"
            f" VALUES (1, 'G1', 'T1', ['missense_variant'])")
    execute(f"INSERT INTO {DB}.clinvar (locus_id, chromosome, start, clin_sig, mc, geneinfo, name) VALUES"
            f" (10, '1', 500, ['Conflicting_classifications_of_pathogenicity'], ['missense_variant'], 'G1:1', '10'),"
            f" (11, '1', 600, ['Uncertain_significance'], ['missense_variant'], 'G1:1', '11'),"
            f" (12, '1', 700, ['Pathogenic'], ['nonsense'], 'G1:1', '12')")
    execute(f"INSERT INTO {DB}.clinvar_rcv_summary (locus_id, review_status_stars, submissions) VALUES"
            f" (10, 1, [named_struct('submitter', 'A', 'clinical_significance', 'Pathogenic'),"
            f" named_struct('submitter', 'B', 'clinical_significance', 'Uncertain significance')]),"
            f" (11, 1, [named_struct('submitter', 'A', 'clinical_significance', 'Uncertain significance')]),"
            f" (12, 1, [named_struct('submitter', 'A', 'clinical_significance', 'Pathogenic')])")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="g.af")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT gene_missense_submitted_plp FROM ({query}) f")
        assert cur.fetchall() == ((1,),)


def test_bayesdel_from_dbnsfp_prefers_the_classified_transcript():
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start, reference, alternate) VALUES"
            f" (1, '1', 10, 'A', 'G'), (2, '1', 20, 'C', 'T')")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences) VALUES"
            f" (1, 'G1', 'T1', ['missense_variant']), (2, 'G1', 'T1', ['missense_variant'])")
    execute(f"INSERT INTO {DB}.dbnsfp_v1 (chromosome, start, reference, alternate, ensembl_transcript_id,"
            f" BayesDel_noAF_score) VALUES ('1', 10, 'A', 'G', 'T1', 0.3), ('1', 10, 'A', 'G', 'T9', 0.6),"
            f" ('1', 20, 'C', 'T', 'T9', -0.4)")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="g.af")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, round(bayesdel_score, 2) FROM ({query}) f ORDER BY locus_id")
        assert [(r[0], float(r[1])) for r in cur.fetchall()] == [(1, 0.3), (2, -0.4)]


def test_gnomad_faf_replaces_the_af_and_falls_back_on_it():
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start, reference, alternate) VALUES"
            f" (1, '1', 10, 'A', 'G'), (2, '1', 20, 'C', 'T')")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id, consequences) VALUES"
            f" (1, 'G1', 'T1', ['missense_variant']), (2, 'G1', 'T1', ['missense_variant'])")
    execute(f"INSERT INTO {DB}.gnomad_genomes_v3 (locus_id, af, an) VALUES (1, 0.001, 10000), (2, 0.002, 10000)")
    execute(f"INSERT INTO {DB}.gnomad_joint_v1 (chromosome, start, reference, alternate, faf95_max_joint) VALUES"
            f" ('chr1', 10, 'A', 'G', 0.03), ('chr1', 20, 'C', 'T', NULL)")
    classified = f"SELECT locus_id, transcript_id FROM {DB}.snv__consequence"
    query = sql("variant_facts.sql", shared_db=DB, tenant_db=DB, output_db=DB, classified=classified,
                clinvar_min_stars=0, pm1_window_bp=10, expert_min_stars=2, critical_min_stars=2,
                constraint_table=f"{DB}.gnomad_constraint", dbnsfp_table=f"{DB}.dbnsfp_v1",
                gnomad_joint_table=f"{DB}.gnomad_joint_v1", gnomad_frequency="coalesce(gf.faf, g.af)")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT locus_id, round(gnomad_af, 3) FROM ({query}) f ORDER BY locus_id")
        assert cur.fetchall() == ((1, 0.03), (2, 0.002))
