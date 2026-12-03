from pathlib import Path

import pytest
from acmg.db import connect, execute, sql
from acmg.exchange import de_novo_points
from acmg.models import Ruleset
from local.setup import sql as local_sql

RULESET = Ruleset.load(Path(__file__).parents[1] / "ruleset.yaml")

DB = "acmg_poc_occurrence_test"
DE_NOVO = "'autosomal_dominant_de_novo', 'slivar'"
PARAMS = {
    "shared_db": DB, "tenant_db": DB, "output_db": DB, "tenant_code": "t", "occurrence_part": "",
    "clinvar_min_stars": 0, "pm2_max_af": 0.0001, "pm2_cohort_max_pf": 0.01, "cohort_min_pn": 20,
    "parent_min_relatedness": 0.35, "parent_max_relatedness": 0.75, "parent_max_ibs0_share": 0.002,
    "mosaic_min_ab": 0.1, "mosaic_max_ab": 0.3, "mosaic_parent_min_depth": 20, "mosaic_parent_max_alt": 1,
    "de_novo_confirmed_points": de_novo_points(RULESET, "confirmed"),
    "de_novo_assumed_points": de_novo_points(RULESET, "assumed"),
    "gnomad_joint_table": f"{DB}.gnomad_joint_v1", "gnomad_frequency": "coalesce(gf.faf, g.af)",
}  # fmt: skip


def family(case: int, de_novo_locus: int | None = None, father_carries: int | None = None) -> int:
    """A trio (proband = 10 * case + 1, father +2, mother +3), its occurrence rows and the sequencing rows."""
    proband = 10 * case + 1
    members = [("proband", "affected"), ("father", "unaffected"), ("mother", "unaffected")]
    rows = [f"({case}, {proband + i}, 1, 'germline', 't', '{r}', '{s}', false)" for i, (r, s) in enumerate(members)]
    execute(f"INSERT INTO {DB}.staging_sequencing_experiment (case_id, seq_id, task_id, analysis_type, tenant_code,"
            f" family_role, affected_status, deleted) VALUES {', '.join(rows)}")
    locus = de_novo_locus or father_carries
    mode = DE_NOVO if de_novo_locus else "NULL, NULL"
    father = "[1]" if father_carries else "[0]"
    execute(f"INSERT INTO {DB}.germline__snv__occurrence (part, seq_id, task_id, locus_id, father_calls, mother_calls,"
            f" transmission_mode, transmission_mode_source) VALUES (0, {proband}, 1, {locus}, {father}, [0], {mode})")
    return proband


def relatedness(case: int, relatedness: float = 0.5, ibs0: int = 0, parents: tuple[int, ...] = (2, 3)) -> None:
    pairs = ", ".join(f"('a', 'b', {10 * case + 1}, {10 * case + p}, {relatedness}, {ibs0}, 1000000)" for p in parents)
    execute(f"INSERT INTO {DB}.sample_relatedness (sample_a, sample_b, seq_id_a, seq_id_b, relatedness, ibs0, n)"
            f" VALUES {pairs}")


def not_affected_carriers(locus: int, carriers: int) -> None:
    execute(f"UPDATE {DB}.snv__variant SET germline_pc_wgs_not_affected = {carriers} WHERE locus_id = {locus}")


def phenotype(proband: int, symbol: str = "G1", pp4: int = 0, n_terms: int = 3) -> None:
    """The proband's acmg_phenotype row for a gene: no row at all is a proband without usable phenotype."""
    execute(f"INSERT INTO {DB}.acmg_phenotype (seq_id, symbol, n_terms, score, top, pp4_points, ruleset_version)"
            f" VALUES ({proband}, '{symbol}', {n_terms}, 1, 0.5, {pp4}, 'x')")


def facts(*probands: int, columns: str) -> dict[tuple[int, int], tuple]:
    """`columns` of the occurrence facts per (proband, locus)."""
    cases = " UNION ALL ".join(f"SELECT {p}" for p in probands)
    classified = "SELECT locus_id, 'T1' AS transcript_id FROM " + DB + ".snv__variant"
    query = sql("occurrence_facts.sql", **PARAMS, cases=cases, classified=classified)
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT seq_id, locus_id, {columns} FROM ({query}) f")
        return {(seq_id, locus): tuple(float(v) for v in values) for seq_id, locus, *values in cur.fetchall()}


def denovo(*probands: int) -> dict[tuple[int, int], tuple]:
    """(denovo_confirmed, denovo_assumed) per proband and locus of the facts."""
    return facts(*probands, columns="denovo_confirmed, denovo_assumed")


def denovo_points(*probands: int) -> dict[tuple[int, int], tuple]:
    """(denovo_confirmed_points, denovo_assumed_points) per proband and locus of the facts."""
    return facts(*probands, columns="denovo_confirmed_points, denovo_assumed_points")


@pytest.fixture(autouse=True)
def local_starrocks():
    try:
        connect().close()
    except Exception:
        pytest.skip("no local StarRocks")
    execute(f"DROP DATABASE IF EXISTS {DB} FORCE; DROP DATABASE IF EXISTS {DB}_out FORCE; CREATE DATABASE {DB}")
    execute(sql("create_tables.sql", output_db=DB))
    execute(local_sql("schema.sql", shared_db=DB, tenant_db=DB))
    execute(f"INSERT INTO {DB}.snv__variant (locus_id) VALUES (100), (200), (300)")
    execute(f"INSERT INTO {DB}.snv__consequence (locus_id, symbol, transcript_id)"
            f" VALUES (100, 'G1', 'T1'), (200, 'G1', 'T1'), (300, 'G1', 'T1')")
    yield
    execute(f"DROP DATABASE IF EXISTS {DB} FORCE; DROP DATABASE IF EXISTS {DB}_out FORCE")


def test_cohort_de_novo_is_not_given_to_a_carrier_that_inherited_the_variant():
    de_novo = family(1, de_novo_locus=100)
    inherited = family(2, father_carries=100)
    relatedness(1), relatedness(2)
    not_affected_carriers(100, 1)  # the inherited case's healthy father
    facts = denovo(de_novo, inherited)
    assert facts[(de_novo, 100)] == (1, 0)
    assert facts[(inherited, 100)] == (0, 0)


def test_rejected_parent_gives_no_ps2_and_no_pm6():
    rejected = family(1, de_novo_locus=200)
    confirmed = family(2, de_novo_locus=200)
    relatedness(1, relatedness=0.25, ibs0=60_000, parents=(2,))  # the father is a sibling
    relatedness(1, parents=(3,))
    relatedness(2)
    facts = denovo(rejected, confirmed)
    assert facts[(rejected, 200)] == (0, 0)
    assert facts[(confirmed, 200)] == (1, 0)


def test_parent_that_is_the_proband_gives_no_ps2_and_no_pm6():
    duplicate = family(1, de_novo_locus=200)
    relatedness(1, relatedness=0.98, parents=(3,))  # the mother's sample is the proband's
    relatedness(1, parents=(2,))
    assert denovo(duplicate)[(duplicate, 200)] == (0, 0)


def test_mother_sequenced_twice_does_not_make_a_trio():
    proband = family(1, de_novo_locus=300)
    execute(f"UPDATE {DB}.staging_sequencing_experiment SET family_role = 'mother' WHERE seq_id = 12")
    relatedness(1)  # both mother sequencings are parent-child with the proband, no father
    assert denovo(proband)[(proband, 300)] == (0, 1)


def test_untested_parent_stays_assumed():
    untested = family(1, de_novo_locus=300)
    assert denovo(untested)[(untested, 300)] == (0, 1)


# (phenotype of the proband, confirmed points, assumed points): one row of the ruleset's table each.
PHENOTYPES = {
    "specific": (lambda p: phenotype(p, pp4=3), 2, 1),
    "very_specific": (lambda p: phenotype(p, pp4=4), 2, 1),
    "consistent": (lambda p: phenotype(p, pp4=2), 1, 0.5),
    "weakly_consistent": (lambda p: phenotype(p, pp4=1), 1, 0.5),
    # A rich phenotype (3 terms) the gene does not match; with fewer terms, no evidence against the gene.
    "terms_but_none_fits_the_gene": (lambda p: phenotype(p, pp4=0), 0.5, 0.25),
    "terms_of_another_gene_only": (lambda p: phenotype(p, symbol="G2", pp4=4), 0.5, 0.25),
    "sparse_terms_none_fits": (lambda p: phenotype(p, pp4=0, n_terms=2), 1, 0.5),
    "no_phenotype": (lambda p: None, 1, 0.5),
}


@pytest.mark.parametrize("name", PHENOTYPES)
def test_de_novo_points_follow_the_phenotype_of_the_proband(name):
    set_phenotype, confirmed_points, assumed_points = PHENOTYPES[name]
    confirmed = family(1, de_novo_locus=100)
    assumed = family(2, de_novo_locus=200)
    relatedness(1)  # only the first proband's parents are confirmed
    set_phenotype(confirmed), set_phenotype(assumed)
    points = denovo_points(confirmed, assumed)
    assert points[(confirmed, 100)] == (confirmed_points, 0)
    assert points[(assumed, 200)] == (0, assumed_points)


def test_cohort_de_novo_adds_up_each_probands_own_points():
    specific, weak, unknown = family(1, de_novo_locus=100), family(2, de_novo_locus=100), family(3, de_novo_locus=100)
    for case in (1, 2, 3):
        relatedness(case)
    phenotype(specific, pp4=3)
    phenotype(weak, symbol="G2", pp4=4)  # terms, none for this gene
    points = denovo_points(specific, weak, unknown)
    assert denovo(specific, weak, unknown)[(weak, 100)] == (3, 0)
    # 2 + 0.5 + 1 for each of the three: the cohort's total, whoever is asked.
    assert {points[(p, 100)] for p in (specific, weak, unknown)} == {(3.5, 0)}


def test_rejected_parent_gives_no_points_either():
    rejected = family(1, de_novo_locus=200)
    relatedness(1, relatedness=0.25, ibs0=60_000, parents=(2,))
    relatedness(1, parents=(3,))
    phenotype(rejected, pp4=4)
    assert denovo_points(rejected)[(rejected, 200)] == (0, 0)


def test_phenotype_alone_keeps_the_occurrence_for_pp4():
    inherited = family(1, father_carries=100)  # no case evidence of its own
    assert facts(inherited, columns="phenotype_pp4") == {}
    phenotype(inherited, pp4=3)
    assert facts(inherited, columns="phenotype_pp4") == {(inherited, 100): (3,)}


def test_probable_mosaic_de_novo_is_pm6_with_confirmed_well_covered_parents():
    proband = family(5, father_carries=9)
    relatedness(5)
    execute(f"INSERT INTO {DB}.snv__variant (locus_id, chromosome, start) VALUES (5, '1', 50), (6, '1', 60), (7, '1', 70), (8, '1', 80)")
    # Locus 5: parental origin DENOVO, no de novo mode, allele balance 0.17, parents 30 reads with no alternate read.
    # Locus 6: allele balance 0.45 (a germline het slivar did not call de novo); locus 7: father covered by 12 reads.
    execute(f"INSERT INTO {DB}.germline__snv__occurrence (part, seq_id, task_id, locus_id, father_calls, mother_calls,"
            f" parental_origin, parental_origin_source, ad_ratio, father_ad_alt, father_ad_total, mother_ad_alt,"
            f" mother_ad_total) VALUES (0, {proband}, 1, 5, [0], [0], 'DENOVO', 'slivar', 0.17, 0, 30, 0, 30),"
            f" (0, {proband}, 1, 6, [0], [0], 'DENOVO', 'slivar', 0.45, 0, 30, 0, 30),"
            f" (0, {proband}, 1, 7, [0], [0], 'DENOVO', 'slivar', 0.17, 0, 12, 0, 30),"
            # Locus 8: father without alternate read (stored NULL), mother one read of noise.
            f" (0, {proband}, 1, 8, [0], [0], 'DENOVO', 'slivar', 0.17, NULL, 30, 1, 30)")
    got = facts(proband, columns="denovo_confirmed, denovo_assumed, denovo_mosaic")
    assert got[(proband, 5)] == (0.0, 1.0, 1.0)
    assert got[(proband, 8)] == (0.0, 1.0, 1.0)
    # No evidence: no facts row.
    assert (proband, 6) not in got and (proband, 7) not in got
