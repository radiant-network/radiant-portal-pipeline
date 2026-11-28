import pytest
from acmg.db import connect, execute, sql
from local.setup import sql as local_sql

DB = "acmg_poc_occurrence_test"
DE_NOVO = "'autosomal_dominant_de_novo', 'slivar'"
PARAMS = {
    "shared_db": DB, "tenant_db": DB, "output_db": DB, "tenant_code": "t", "occurrence_part": "",
    "clinvar_min_stars": 0, "pm2_max_af": 0.0001, "pm2_cohort_max_pf": 0.01, "cohort_min_pn": 20,
    "parent_min_relatedness": 0.35, "parent_max_ibs0_share": 0.002,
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


def denovo(*probands: int) -> dict[int, tuple[int, int]]:
    """(denovo_confirmed, denovo_assumed) per proband and locus of the facts."""
    cases = " UNION ALL ".join(f"SELECT {p}" for p in probands)
    classified = "SELECT locus_id, 'T1' AS transcript_id FROM " + DB + ".snv__variant"
    query = sql("occurrence_facts.sql", **PARAMS, cases=cases, classified=classified)
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT seq_id, locus_id, denovo_confirmed, denovo_assumed FROM ({query}) f")
        return {(seq_id, locus): (confirmed, assumed) for seq_id, locus, confirmed, assumed in cur.fetchall()}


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


def test_untested_parent_stays_assumed():
    untested = family(1, de_novo_locus=300)
    assert denovo(untested)[(untested, 300)] == (0, 1)
