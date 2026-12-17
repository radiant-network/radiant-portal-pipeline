"""The `hgnc_id` of the reference tables: the gene panels, `ensembl_gene`, ClinVar and SpliceAI.

Each insert reads `hgnc_gene_lookup` by the gene id of its source first, then by symbol. The lookup here is a
test-local table filled by hand: its build has its own tests (test_hgnc_gene_lookup.py). The panel sources are
test-local Iceberg tables with the contract columns as strings, as OpenDataLake publishes them. Every target is a
test-local copy of the init DDL, so the shared tables stay untouched.
"""

import json
import os
import uuid

import jinja2
import pyarrow as pa
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table, _insert_rows

_MYH16 = "HGNC:31038"
_DDI2 = "HGNC:24578"
_PIGA = "HGNC:8957"
_IFT54 = "HGNC:17861"

_LOOKUP_ROWS = [
    ("entrez", "84176", _MYH16, "MYH16", "current"),
    ("ensembl", "ENSG00000197312", _DDI2, "DDI2", "current"),
    ("hgnc", "8957", _PIGA, "PIGA", "current"),
    ("hgnc", "HGNC:8957", _PIGA, "PIGA", "current"),
    ("symbol", "PIGA", _PIGA, "PIGA", "current"),
    ("symbol", "MYH16", _MYH16, "MYH16", "current"),
    # IFT54 was called TRAF3IP1.
    ("symbol", "TRAF3IP1", _IFT54, "IFT54", "previous"),
    # An alias is in the lookup, and no insert may use it.
    ("symbol", "GPI3", _PIGA, "PIGA", "alias"),
    # Genes of the shared ensembl_gene, clinvar and spliceai fixtures.
    ("ensembl", "ENSG00000223972", "HGNC:37102", "DDX11L1", "current"),
    ("ensembl", "ENSG00000290825", "HGNC:55080", "DDX11L16", "previous"),
    ("symbol", "DDX11L16", "HGNC:99999", "WRONG", "current"),
    ("symbol", "WASH7P", "HGNC:38034", "WASH7P", "current"),
    ("entrez", "4508", "HGNC:7414", "MT-ATP6", "current"),
    ("entrez", "4509", "HGNC:7415", "MT-ATP8", "current"),
    ("symbol", "MT-CO1", "HGNC:7419", "MT-CO1", "current"),
    ("symbol", "MUC2", "HGNC:7512", "MUC2", "current"),
    ("symbol", "SNTG2", "HGNC:13741", "SNTG2", "alias"),
]

_STRING_LIST = pa.list_(pa.string())
_PHENOTYPE = pa.struct(
    [
        ("name", pa.string()),
        ("omim_id", pa.int32()),
        ("inheritance", _STRING_LIST),
        ("inheritance_code", _STRING_LIST),
    ]
)


def _phenotype(name):
    return {"name": name, "omim_id": 100001, "inheritance": ["Autosomal dominant"], "inheritance_code": ["AD"]}


_OMIM = pa.Table.from_pylist(
    [
        # The NCBI id names the gene: every symbol of the row gets it, whatever the symbols are.
        {"symbols": ["OLDNAME", "MYH16ALT"], "entrez_gene_id": "84176", "approved_symbol": "OLDNAME"},
        # No gene for the NCBI id: the Ensembl id is next.
        {"symbols": ["DDI2X"], "entrez_gene_id": "0", "ensembl_gene_id": "ENSG00000197312", "approved_symbol": "X"},
        # No id: the approved symbol of the row, for each of its symbols.
        {"symbols": ["PIGA", "GPI3"], "approved_symbol": "PIGA"},
        {"symbols": ["TRAF3IP1"], "approved_symbol": "TRAF3IP1"},
        {"symbols": ["GPI3"], "approved_symbol": "GPI3"},
        {"symbols": ["NOHGNC"], "approved_symbol": "NOHGNC"},
    ],
    schema=pa.schema(
        [
            ("symbols", _STRING_LIST),
            ("phenotype", _PHENOTYPE),
            ("omim_gene_id", pa.int32()),
            ("entrez_gene_id", pa.string()),
            ("ensembl_gene_id", pa.string()),
            ("approved_symbol", pa.string()),
        ]
    ),
)
_OMIM = _OMIM.set_column(1, "phenotype", pa.array([_phenotype(f"Panel{i}") for i in range(len(_OMIM))], _PHENOTYPE))
# A gene row with no phenotype is not a panel row.
_OMIM = pa.concat_tables(
    [_OMIM, pa.Table.from_pylist([{"symbols": ["PIGA"], "approved_symbol": "PIGA"}], schema=_OMIM.schema)]
)

# The pre-contract table has the contract columns, with the NCBI id as a number.
_OMIM_LEGACY = pa.Table.from_pylist(
    [
        {"symbols": ["OLDNAME", "GPI3"], "phenotype": _phenotype("PanelL"), "entrez_gene_id": 84176},
        {"symbols": ["DDI2X"], "phenotype": _phenotype("PanelM"), "ensembl_gene_id": "ENSG00000197312"},
        {"symbols": ["PIGA", "GPI3"], "phenotype": _phenotype("PanelN"), "approved_symbol": "PIGA"},
        {"symbols": ["GPI3"], "phenotype": _phenotype("PanelO"), "approved_symbol": "GPI3"},
    ],
    schema=pa.schema(
        [
            ("symbols", _STRING_LIST),
            ("phenotype", _PHENOTYPE),
            ("omim_gene_id", pa.int32()),
            ("entrez_gene_id", pa.int32()),
            ("ensembl_gene_id", pa.string()),
            ("approved_symbol", pa.string()),
        ]
    ),
)

_HPO = pa.Table.from_pylist(
    [
        {"ncbi_gene_id": "84176", "gene_symbol": "WRONGSYM", "hpo_id": "HP:0000001", "hpo_name": "A"},
        {"ncbi_gene_id": "NCBIGene:84176", "gene_symbol": "PREFIXED", "hpo_id": "HP:0000002", "hpo_name": "B"},
        {"ncbi_gene_id": "0", "gene_symbol": "PIGA", "hpo_id": "HP:0000003", "hpo_name": "C"},
        {"ncbi_gene_id": "0", "gene_symbol": "GPI3", "hpo_id": "HP:0000004", "hpo_name": "D"},
    ],
    schema=pa.schema([(name, pa.string()) for name in ("ncbi_gene_id", "gene_symbol", "hpo_id", "hpo_name")]),
)

# The pre-contract table names its columns differently, the NCBI id included.
_HPO_LEGACY = pa.Table.from_pylist(
    [
        {"entrez_gene_id": "84176", "symbol": "WRONGSYM", "hpo_term_id": "HP:0000001", "hpo_term_name": "A"},
        {"symbol": "PIGA", "hpo_term_id": "HP:0000003", "hpo_term_name": "C"},
        {"symbol": "GPI3", "hpo_term_id": "HP:0000004", "hpo_term_name": "D"},
    ],
    schema=pa.schema([(name, pa.string()) for name in ("entrez_gene_id", "symbol", "hpo_term_id", "hpo_term_name")]),
)

_ORPHANET = pa.Table.from_pylist(
    [
        {"gene_symbol": "ZZZ", "name": "by hgnc", "HGNC_gene_id": "8957"},
        {"gene_symbol": "ZZZ", "name": "by ensembl", "ensembl_gene_id": "ENSG00000197312"},
        {"gene_symbol": "TRAF3IP1", "name": "by previous symbol", "HGNC_gene_id": "0"},
        {"gene_symbol": "NOHGNC", "name": "nothing"},
    ],
    schema=pa.schema(
        [
            ("gene_symbol", pa.string()),
            ("name", pa.string()),
            ("disorder_id", pa.int64()),
            ("type_of_inheritance", _STRING_LIST),
            ("HGNC_gene_id", pa.string()),
            ("ensembl_gene_id", pa.string()),
        ]
    ),
)

_DDD = pa.Table.from_pylist(
    [
        {"symbol": "ZZZ", "disease_name": "bare number", "hgnc_id": "8957"},
        {"symbol": "ZZZ", "disease_name": "prefixed", "hgnc_id": "HGNC:8957"},
        {"symbol": "PIGA", "disease_name": "by symbol"},
        {"symbol": "NOHGNC", "disease_name": "nothing"},
        {"symbol": "PIGA", "hgnc_id": "8957"},
    ],
    schema=pa.schema([(name, pa.string()) for name in ("symbol", "disease_name", "hgnc_id")]),
)

_ICEBERG_TABLES = {
    "omim": _OMIM,
    "omim_legacy": _OMIM_LEGACY,
    "hpo": _HPO,
    "hpo_legacy": _HPO_LEGACY,
    "orphanet": _ORPHANET,
    "ddd": _DDD,
}

_STARROCKS_TABLES = (
    "hgnc_gene_lookup",
    "omim_gene_panel",
    "hpo_gene_panel",
    "orphanet_gene_panel",
    "ddd_gene_panel",
    "cosmic_gene_set",
    "cosmic_gene_panel",
    "ensembl_gene",
    "clinvar",
    "spliceai",
)


def _render(mapping, sql_name):
    with open(os.path.join(_SQL_DIR, "open_data", f"{sql_name}.sql")) as f_in:
        return jinja2.Template(f_in.read()).render({"mapping": mapping})


def _fetch(starrocks_session, sql):
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


@pytest.fixture(scope="module")
def local(starrocks_session, open_data_iceberg_tables, iceberg_client, iceberg_namespace, radiant_mapping):
    suffix = uuid.uuid4().hex[:8]
    database = radiant_mapping["starrocks_hgnc_gene_lookup"].split(".")[0]
    # `catalog.namespace` as StarRocks names it, taken from a contract relation of the mapping.
    iceberg_prefix = radiant_mapping["iceberg_hgnc"].split(" VERSION AS OF ")[0].rsplit(".", 1)[0]

    mapping = {
        **radiant_mapping,
        **{f"starrocks_{table}": f"{database}.rad581_{table}_{suffix}" for table in _STARROCKS_TABLES},
        "local_variant_lookup": f"{database}.rad581_variant_lookup_{suffix}",
    }
    sources = {}
    for name, content in _ICEBERG_TABLES.items():
        table = f"rad581_{name}_{suffix}"
        iceberg_client.create_table(f"{iceberg_namespace}.{table}", schema=content.schema).append(content)
        sources[name] = f"{iceberg_prefix}.{table}"

    for table in _STARROCKS_TABLES:
        _create_table(starrocks_session, "open_data", table, mapping, truncate=False)
    _create_table(starrocks_session, "radiant", "variant_lookup", mapping, truncate=False)
    with open(os.path.join(_SQL_DIR, "radiant", "init", "variant_id_udf.sql")) as f_in:
        udf_sql = jinja2.Template(f_in.read()).render({"params": {"udf_release_version": "v2.0.0"}})
    with starrocks_session.cursor() as cursor:
        cursor.execute(udf_sql)
        for key in ("iceberg_ensembl_gene", "iceberg_clinvar", "iceberg_spliceai"):
            cursor.execute(f"REFRESH EXTERNAL TABLE {mapping[key].split(' VERSION AS OF ')[0]}")
    _insert_rows(
        starrocks_session,
        mapping["starrocks_hgnc_gene_lookup"],
        ("id_type", "id", "hgnc_id", "symbol", "matched_by"),
        _LOOKUP_ROWS,
    )

    yield mapping, sources

    with starrocks_session.cursor() as cursor:
        for table in (*(f"starrocks_{t}" for t in _STARROCKS_TABLES), "local_variant_lookup"):
            cursor.execute(f"DROP TABLE IF EXISTS {mapping[table]} FORCE")
    for name in _ICEBERG_TABLES:
        iceberg_client.drop_table(f"{iceberg_namespace}.rad581_{name}_{suffix}")


def _panel(starrocks_session, local, panel, source_key, source, contract=True, key="panel"):
    """Run one panel insert on a test-local source and return `{(symbol, <key>): hgnc_id}`."""
    mapping, sources = local
    mapping = {**mapping, source_key: sources[source], f"{source_key}_is_contract": contract}
    with starrocks_session.cursor() as cursor:
        cursor.execute(_render(mapping, f"{panel}_insert"))
    rows = _fetch(starrocks_session, f"SELECT symbol, {key}, hgnc_id FROM {mapping[f'starrocks_{panel}']}")
    by_key = {(symbol, value): hgnc_id for symbol, value, hgnc_id in rows}
    assert len(by_key) == len(rows), "a lookup join duplicated a panel row"
    return by_key


def test_omim_resolves_by_the_gene_ids_of_the_row_then_by_its_approved_symbol(starrocks_session, local):
    rows = _panel(starrocks_session, local, "omim_gene_panel", "iceberg_omim_gene_set", "omim")

    assert rows == {
        ("OLDNAME", "Panel0"): _MYH16,
        ("MYH16ALT", "Panel0"): _MYH16,
        ("DDI2X", "Panel1"): _DDI2,
        ("PIGA", "Panel2"): _PIGA,
        # An OMIM alias of the gene: it gets the gene of its row, not what the lookup says of the alias.
        ("GPI3", "Panel2"): _PIGA,
        ("TRAF3IP1", "Panel3"): _IFT54,
        ("GPI3", "Panel4"): None,
        ("NOHGNC", "Panel5"): None,
    }


def test_omim_keeps_its_other_columns_in_place(starrocks_session, local):
    """The insert is positional: a column out of place lands in its neighbour."""
    _panel(starrocks_session, local, "omim_gene_panel", "iceberg_omim_gene_set", "omim")
    mapping, _ = local
    rows = _fetch(
        starrocks_session,
        "SELECT symbol, panel, inheritance_code, inheritance, omim_phenotype_id, hgnc_id "
        f"FROM {mapping['starrocks_omim_gene_panel']} WHERE symbol = 'OLDNAME'",
    )
    assert [(r[0], r[1], r[4], r[5]) for r in rows] == [("OLDNAME", "Panel0", 100001, _MYH16)]
    assert "AD" in rows[0][2] and "Autosomal dominant" in rows[0][3]


def test_a_pre_contract_omim_table_resolves_by_its_gene_ids_too(starrocks_session, local):
    rows = _panel(starrocks_session, local, "omim_gene_panel", "iceberg_omim_gene_set", "omim_legacy", contract=False)

    assert rows == {
        ("OLDNAME", "PanelL"): _MYH16,
        ("GPI3", "PanelL"): _MYH16,
        ("DDI2X", "PanelM"): _DDI2,
        ("PIGA", "PanelN"): _PIGA,
        ("GPI3", "PanelN"): _PIGA,
        ("GPI3", "PanelO"): None,
    }


def test_hpo_resolves_by_ncbi_gene_id_then_by_symbol(starrocks_session, local):
    rows = _panel(starrocks_session, local, "hpo_gene_panel", "iceberg_hpo_gene_set", "hpo", key="hpo_term_id")

    assert rows == {
        ("WRONGSYM", "HP:0000001"): _MYH16,
        ("PREFIXED", "HP:0000002"): _MYH16,
        ("PIGA", "HP:0000003"): _PIGA,
        ("GPI3", "HP:0000004"): None,
    }


def test_a_pre_contract_hpo_table_resolves_by_its_entrez_gene_id_then_by_symbol(starrocks_session, local):
    rows = _panel(
        starrocks_session,
        local,
        "hpo_gene_panel",
        "iceberg_hpo_gene_set",
        "hpo_legacy",
        contract=False,
        key="hpo_term_id",
    )

    assert rows == {
        ("WRONGSYM", "HP:0000001"): _MYH16,
        ("PIGA", "HP:0000003"): _PIGA,
        ("GPI3", "HP:0000004"): None,
    }


def test_orphanet_resolves_by_hgnc_id_then_ensembl_id_then_symbol(starrocks_session, local):
    rows = _panel(starrocks_session, local, "orphanet_gene_panel", "iceberg_orphanet_gene_set", "orphanet")

    assert rows == {
        ("ZZZ", "by hgnc"): _PIGA,
        ("ZZZ", "by ensembl"): _DDI2,
        ("TRAF3IP1", "by previous symbol"): _IFT54,
        ("NOHGNC", "nothing"): None,
    }


def test_ddd_resolves_by_hgnc_id_in_both_forms_then_by_symbol(starrocks_session, local):
    rows = _panel(starrocks_session, local, "ddd_gene_panel", "iceberg_ddd_gene_set", "ddd")

    assert rows == {
        ("ZZZ", "bare number"): _PIGA,
        ("ZZZ", "prefixed"): _PIGA,
        ("PIGA", "by symbol"): _PIGA,
        ("NOHGNC", "nothing"): None,
    }


def test_cosmic_resolves_by_the_ids_of_its_synonyms_then_by_symbol(starrocks_session, local):
    mapping, _ = local
    genes = [
        # (symbol, germline tumour types, synonyms)
        ("WRONGSYM", "['t1']", "['84176', 'P12345']"),
        # The census gives the versioned Ensembl id.
        ("VERSIONED", "['t1']", "['ALIAS', 'ENSG00000197312.18']"),
        ("BOTHIDS", "['t1']", "['ENSG00000197312.3', '84176']"),
        # Two Entrez ids: none is taken, the Ensembl id is next.
        ("TWOENTREZ", "['t1']", "['84176', '4508', 'ENSG00000197312.3']"),
        ("TWOIDS", "['t1']", "['84176', '4508']"),
        ("PIGA", "['t1', 't2']", "['GPI3']"),
        ("GPI3", "['t1']", "NULL"),
        ("NOGERMLINE", "NULL", "['84176']"),
    ]
    values = ", ".join(
        f"('{symbol}', {panels != 'NULL'}, {panels == 'NULL'}, false, {panels}, {synonyms})"
        for symbol, panels, synonyms in genes
    )
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"TRUNCATE TABLE {mapping['starrocks_cosmic_gene_set']}")
        cursor.execute(
            f"INSERT INTO {mapping['starrocks_cosmic_gene_set']} "
            f"(symbol, germline, somatic, other_germline_mutation, tumour_types_germline, synonyms) VALUES {values}"
        )
        cursor.execute(_render(mapping, "cosmic_gene_panel_insert"))
    rows = _fetch(starrocks_session, f"SELECT symbol, panel, hgnc_id FROM {mapping['starrocks_cosmic_gene_panel']}")

    assert sorted(rows) == [
        ("BOTHIDS", "t1", _MYH16),
        ("GPI3", "t1", None),
        ("PIGA", "t1", _PIGA),
        ("PIGA", "t2", _PIGA),
        ("TWOENTREZ", "t1", _DDI2),
        ("TWOIDS", "t1", None),
        ("VERSIONED", "t1", _DDI2),
        ("WRONGSYM", "t1", _MYH16),
    ]


def test_ensembl_gene_resolves_by_gene_id_then_by_name(starrocks_session, local):
    mapping, _ = local
    with starrocks_session.cursor() as cursor:
        cursor.execute(_render(mapping, "ensembl_gene_insert"))
    target = mapping["starrocks_ensembl_gene"]
    rows = {
        gene_id: (name, hgnc_id)
        for gene_id, name, hgnc_id in _fetch(starrocks_session, f"SELECT gene_id, name, hgnc_id FROM {target}")
    }

    assert rows["ENSG00000223972"] == ("DDX11L1", "HGNC:37102")
    # The id wins over the name, here on purpose in disagreement.
    assert rows["ENSG00000290825"] == ("DDX11L16", "HGNC:55080")
    # No row for these ids: the name, for both genes that carry it.
    assert rows["ENSG00000310526"] == ("WASH7P", "HGNC:38034")
    assert rows["ENSG00000227232"] == ("WASH7P", "HGNC:38034")
    assert rows["ENSG00000243485"] == ("MIR1302-2HG", None)

    source_count = _fetch(
        starrocks_session, f"SELECT count(*) FROM {mapping['iceberg_ensembl_gene']} WHERE name IS NOT NULL"
    )
    assert len(rows) == source_count[0][0]
    # Positional insert: `length`, the column before hgnc_id, still holds the source value.
    assert _fetch(starrocks_session, f"SELECT length FROM {target} WHERE gene_id = 'ENSG00000223972'") == ((1660,),)


def test_clinvar_resolves_each_gene_of_geneinfo_by_its_ncbi_id(starrocks_session, local):
    mapping, _ = local
    with starrocks_session.cursor() as cursor:
        cursor.execute(_render(mapping, "clinvar_insert"))
    target = mapping["starrocks_clinvar"]
    by_geneinfo = {}
    for geneinfo, hgnc_id in _fetch(starrocks_session, f"SELECT geneinfo, hgnc_id FROM {target}"):
        # The driver returns an array as its JSON text.
        by_geneinfo.setdefault(geneinfo, set()).add(tuple(json.loads(hgnc_id)) if hgnc_id is not None else None)

    assert by_geneinfo["MT-ATP6:4508"] == {("HGNC:7414",)}
    assert by_geneinfo["MT-ATP6:4508|MT-ATP8:4509"] == {("HGNC:7414", "HGNC:7415")}
    # The symbol of geneinfo is never used: MT-CO1 is in the lookup by symbol only.
    assert by_geneinfo["MT-CO1:4512"] == {None}

    counts = _fetch(
        starrocks_session,
        f"SELECT (SELECT count(*) FROM {target}), (SELECT count(*) FROM {mapping['iceberg_clinvar']} c)",
    )
    assert counts[0][0] == counts[0][1]


def test_spliceai_resolves_by_symbol_and_never_by_alias(starrocks_session, local):
    mapping, _ = local
    with starrocks_session.cursor() as cursor:
        cursor.execute(_render(mapping, "spliceai_insert"))
    target = mapping["starrocks_spliceai"]
    by_symbol = dict(_fetch(starrocks_session, f"SELECT DISTINCT symbol, hgnc_id FROM {target}"))

    assert by_symbol["MUC2"] == "HGNC:7512"
    assert by_symbol["SNTG2"] is None
    assert by_symbol["MYOM2"] is None

    counts = _fetch(
        starrocks_session,
        f"SELECT (SELECT count(*) FROM {target}), (SELECT count(*) FROM {mapping['iceberg_spliceai']} s)",
    )
    assert counts[0][0] == counts[0][1]
