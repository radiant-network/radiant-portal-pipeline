"""The ClinGen curation tables, copied from `clingen_gene_validity_v1` and `clingen_variant_classification_v1`.

Fixtures `tests/resources/integration/open_data/clingen_{gene_validity,variant_classification}_v1.tsv`: real ClinGen
rows. ABCA4 (`HGNC:34`) is not in the HGNC fixtures, so its id does not resolve. ClinVar is a test-local table filled
by hand, so that the shared one stays untouched.
"""

import datetime
import json
import os
import uuid

import jinja2
import pyarrow.compute as pc
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table, _insert_rows
from tests.integration.dags.sql.test_hgnc_gene_lookup import _build as _build_hgnc_lookup

_TABLES = ("clingen_gene_validity", "clingen_variant_classification")

_BRCA2_FANCONI = "CGGV:assertion_48faf04b-ffc4-4163-8570-22f5c29c4064-2019-04-19T160000.000Z"
_BRCA2_CANCER = "CGGV:assertion_4e504fdc-d8b1-474e-8f01-d1b1f8267c79-2024-08-29T170000.000Z"
_PIGA = "CGGV:assertion_1fbb591b-eb34-4b73-a741-2f101886c896-2024-04-16T170000.000Z"
_ABCA4 = "CGGV:assertion_38729563-bf36-48ae-929e-fa69a225de39-2022-10-06T160000.000Z"

# Variation 17014, on one ClinVar locus.
_GJB2 = "eda5030c-9ccf-4b14-bada-077b25b2562c"
# Variation 692900, on two ClinVar loci.
_MT_ATP6 = "01525dd6-279a-4cc4-8ed0-9d9186d0bf4f"
# Variation 177859, absent from ClinVar.
_USH2A = "3e2a9116-5417-4772-b792-45d0463dc138"

_CLINVAR_ROWS = [
    (1001, "13", "17014"),
    (1003, "MT", "692900"),
    (1002, "MT", "692900"),
]

# The key of each table, and the row a newer version no longer has.
_REMOVED = {
    "clingen_gene_validity": ("curation_id", _BRCA2_FANCONI),
    "clingen_variant_classification": ("uuid", _USH2A),
}


def _fetch(starrocks_session, sql):
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def _run_insert(starrocks_session, mapping, table):
    with open(os.path.join(_SQL_DIR, "open_data", f"{table}_insert.sql")) as f_in:
        sql = jinja2.Template(f_in.read()).render({"mapping": mapping})
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)


@pytest.fixture(scope="module")
def local(starrocks_session, open_data_iceberg_tables, iceberg_client, iceberg_namespace, radiant_mapping):
    """The HGNC lookup built from its fixtures, a test-local ClinVar, and each contract without one of its rows."""
    suffix = uuid.uuid4().hex[:8]
    database = radiant_mapping["starrocks_hgnc_gene_lookup"].split(".")[0]
    iceberg_prefix = radiant_mapping["iceberg_hgnc"].split(" VERSION AS OF ")[0].rsplit(".", 1)[0]
    mapping = {**radiant_mapping, "starrocks_clinvar": f"{database}.rad722_clinvar_{suffix}"}

    _create_table(starrocks_session, "open_data", "hgnc_gene_lookup", mapping, truncate=True)
    _build_hgnc_lookup(starrocks_session, mapping)
    _create_table(starrocks_session, "open_data", "clinvar", mapping, truncate=False)
    _insert_rows(starrocks_session, mapping["starrocks_clinvar"], ("locus_id", "chromosome", "name"), _CLINVAR_ROWS)

    newer = {}
    with starrocks_session.cursor() as cursor:
        for table in _TABLES:
            _create_table(starrocks_session, "open_data", table, mapping, truncate=True)
            # The mapping value carries the ref clause, which REFRESH does not take.
            cursor.execute(f"REFRESH EXTERNAL TABLE {mapping[f'iceberg_{table}'].split(' VERSION AS OF ')[0]}")
            key, removed = _REMOVED[table]
            content = iceberg_client.load_table(f"{iceberg_namespace}.{table}_v1").scan().to_arrow()
            content = content.filter(pc.not_equal(content[key], removed))
            name = f"rad722_{table}_{suffix}"
            iceberg_client.create_table(f"{iceberg_namespace}.{name}", schema=content.schema).append(content)
            newer[table] = f"{iceberg_prefix}.{name}"

    yield mapping, newer

    with starrocks_session.cursor() as cursor:
        cursor.execute(f"DROP TABLE IF EXISTS {mapping['starrocks_clinvar']} FORCE")
        for table in ("hgnc_gene_lookup", *_TABLES):
            cursor.execute(f"TRUNCATE TABLE {mapping[f'starrocks_{table}']}")
    for table in _TABLES:
        iceberg_client.drop_table(f"{iceberg_namespace}.rad722_{table}_{suffix}")


@pytest.fixture
def loaded(local, starrocks_session):
    mapping, _ = local
    for table in _TABLES:
        _run_insert(starrocks_session, mapping, table)
    return {table: mapping[f"starrocks_{table}"] for table in _TABLES}


@pytest.fixture
def curations(loaded, starrocks_session):
    rows = _fetch(starrocks_session, f"SELECT curation_id, symbol, hgnc_id FROM {loaded['clingen_gene_validity']}")
    return {curation_id: (symbol, hgnc_id) for curation_id, symbol, hgnc_id in rows}


@pytest.fixture
def classifications(loaded, starrocks_session):
    rows = _fetch(
        starrocks_session,
        f"SELECT uuid, locus_id, variation_id FROM {loaded['clingen_variant_classification']}",
    )
    return {key: (locus_id, variation_id) for key, locus_id, variation_id in rows}


def test_each_curation_of_a_gene_keeps_its_row_with_the_hgnc_id_of_the_lookup(curations):
    assert curations[_BRCA2_FANCONI] == ("BRCA2", "HGNC:1101")
    assert curations[_BRCA2_CANCER] == ("BRCA2", "HGNC:1101")
    assert curations[_PIGA] == ("PIGA", "HGNC:8957")


def test_an_hgnc_id_the_lookup_does_not_resolve_keeps_its_row_without_hgnc_id(curations):
    assert curations[_ABCA4] == ("ABCA4", None)
    assert len(curations) == 4


def test_the_gene_validity_columns_are_copied_in_place(loaded, starrocks_session):
    """The insert is positional: a column out of place lands in its neighbour."""
    rows = _fetch(
        starrocks_session,
        "SELECT disease_label, mondo_id, moi, sop, classification, classification_date, expert_panel, report_url "
        f"FROM {loaded['clingen_gene_validity']} WHERE curation_id = '{_BRCA2_FANCONI}'",
    )
    assert rows == (
        (
            "Fanconi anemia complementation group D1",
            "MONDO:0011584",
            "AR",
            "SOP6",
            "Definitive",
            datetime.date(2019, 4, 19),
            "Hereditary Cancer Gene Curation Expert Panel",
            f"https://search.clinicalgenome.org/kb/gene-validity/{_BRCA2_FANCONI}",
        ),
    )


def test_a_variation_id_gets_its_lowest_clinvar_locus_and_an_absent_one_none(classifications):
    assert classifications[_GJB2] == (1001, 17014)
    assert classifications[_MT_ATP6] == (1002, 692900)
    assert classifications[_USH2A] == (None, 177859)
    assert len(classifications) == 3


def test_the_classification_columns_are_copied_in_place(loaded, starrocks_session):
    """The insert is positional: a column out of place lands in its neighbour."""
    rows = _fetch(
        starrocks_session,
        "SELECT uuid, caid, criteria, pmids, hgvs, variation_name, symbol, disease, mondo_id, moi, classification, "
        "expert_panel, approval_date, published_date, retracted, url "
        f"FROM {loaded['clingen_variant_classification']}",
    )
    # The driver returns an array as its JSON text.
    by_uuid = {row[0]: (row[1], json.loads(row[2]), json.loads(row[3]), json.loads(row[4]), *row[5:]) for row in rows}

    caid, criteria, pmids, hgvs, *scalars = by_uuid[_GJB2]
    assert (caid, criteria, pmids) == (
        "CA127025",
        ["BS1", "PVS1", "PM3_Very Strong", "PS3_Moderate"],
        [10633133, 10983956, 12352684],
    )
    assert len(hgvs) == 14 and hgvs[-1] == "NM_004004.5(GJB2):c.235delC (p.Leu79Cysfs)"
    assert scalars == [
        "NM_004004.5(GJB2):c.235delC (p.Leu79Cysfs)",
        "GJB2",
        "nonsyndromic genetic deafness",
        "MONDO:0019497",
        "Autosomal recessive inheritance",
        "Pathogenic",
        "Hearing Loss VCEP",
        datetime.date(2018, 9, 14),
        datetime.date(2019, 7, 17),
        0,
        "https://erepo.genome.network/evrepo/ui/classification/CA127025/MONDO:0019497/005",
    ]
    assert by_uuid[_MT_ATP6][1:3] == (["BS1_Stand Alone"], [])
    assert by_uuid[_USH2A][0] is None


@pytest.mark.parametrize("table", _TABLES)
def test_a_newer_version_drops_the_rows_it_no_longer_has(local, loaded, starrocks_session, table):
    mapping, newer = local
    key, removed = _REMOVED[table]
    before = {row[0] for row in _fetch(starrocks_session, f"SELECT {key} FROM {loaded[table]}")}

    _run_insert(starrocks_session, {**mapping, f"iceberg_{table}": newer[table]}, table)
    after = [row[0] for row in _fetch(starrocks_session, f"SELECT {key} FROM {loaded[table]}")]

    assert removed in before
    assert sorted(after) == sorted(before - {removed})
