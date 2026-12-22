"""`hgnc_id` on the SNV tables, and the gene joins that read it.

A consequence resolves its gene from the gene id VEP gives, else from its symbol, through `hgnc_gene_lookup`.
A variant resolves it from the symbol of its picked consequence. SpliceAI, the OMIM inheritance and the RefSeq
rule of the consequence filter match on the result, and on the symbol only when neither side has an `hgnc_id`.

Each statement runs at ingest and at re-annotation, and both must apply the same rule.
"""

import os

import jinja2
import pyarrow as pa
import pytest
from pyiceberg.expressions import EqualTo

from radiant.dags import DAGS_DIR

_SQL_DIR = os.path.join(DAGS_DIR, "sql")

_TASK_ID = 58130
_LOCUS_ID = 5_813_001
_LOCUS = "7-5813001-A-G"
_LOCUS_HASH = "rad581-task3-locus-hash"

_LOOKUP_COLUMNS = ("id_type", "id", "hgnc_id", "symbol", "matched_by")
_LOOKUP = [
    ("ensembl", "ENSG_A", "HGNC:1", "GENEA", "current"),
    ("entrez", "111", "HGNC:1", "GENEA", "current"),
    ("symbol", "GENEA", "HGNC:1", "GENEA", "current"),
    # GENEB was OLDB before HGNC renamed it.
    ("symbol", "GENEB", "HGNC:2", "GENEB", "current"),
    ("symbol", "OLDB", "HGNC:2", "GENEB", "previous"),
    # An alias is not an answer: it can name another gene.
    ("symbol", "ALIASC", "HGNC:3", "GENEC", "alias"),
    ("ensembl", "ENSG_D", "HGNC:4", "GENED", "current"),
]


def _render(path, mapping):
    with open(os.path.join(_SQL_DIR, path)) as f_in:
        return jinja2.Template(f_in.read()).render({"mapping": mapping})


def _seed(cursor, table, columns, rows):
    placeholders = ", ".join(["%s"] * len(columns))
    cursor.executemany(f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})", rows)


def _reset(cursor, mapping, subdir, table):
    cursor.execute(_render(f"{subdir}/init/{table}_create_table.sql", mapping))
    cursor.execute(f"TRUNCATE TABLE {mapping[f'starrocks_{table}']}")


def _consequence_row(transcript_id, symbol, source, gene_id, consequences=("missense_variant",)):
    return {
        "task_id": _TASK_ID,
        "locus": _LOCUS,
        "locus_hash": _LOCUS_HASH,
        "chromosome": "7",
        "start": 5813001,
        "end": 5813001,
        "reference": "A",
        "alternate": "G",
        "variant_class": "SNV",
        "hgvsg": None,
        "hgvsp": None,
        "hgvsc": None,
        "symbol": symbol,
        "transcript_id": transcript_id,
        "transcript_version": None,
        "source": source,
        "biotype": "protein_coding",
        "strand": "1",
        "exon": None,
        "vep_impact": "MODERATE",
        "consequences": list(consequences),
        "mane_select": "",
        "mane_pair_transcript_id": "",
        "is_mane_select": False,
        "is_mane_plus": False,
        "is_picked": False,
        "is_canonical": False,
        "aa_change": None,
        "dna_change": None,
        "impact_score": 3,
        "cds_start": None,
        "cds_end": None,
        "gene_id": gene_id,
    }


_CONSEQUENCES = [
    _consequence_row("T_ENSEMBL_ID", "GENEA", "Ensembl", "ENSG_A"),
    _consequence_row("T_ENTREZ_ID", "GENEA", "RefSeq", "111"),
    # No gene id (a row loaded before `gene_id` existed): the symbol answers, here a previous one.
    _consequence_row("T_PREVIOUS_SYMBOL", "OLDB", "Ensembl", None),
    # RefSeq names the same gene by its current symbol, with the same consequence as the Ensembl row above.
    _consequence_row("T_CURRENT_SYMBOL", "GENEB", "RefSeq", None),
    _consequence_row("T_ALIAS", "ALIASC", "Ensembl", None),
    # The gene id wins over the symbol: VEP labels this row GENEA, but its gene is GENED.
    _consequence_row("T_ID_OVER_SYMBOL", "GENEA", "Ensembl", "ENSG_D", consequences=("stop_gained",)),
    # Unknown to HGNC on both sides: the symbol is the join key, as before.
    _consequence_row("T_NO_HGNC", "NOHGNC", "Ensembl", "ENSG_UNKNOWN"),
    # Unknown to HGNC here, but SpliceAI resolved that symbol: not the same gene, no score.
    _consequence_row("T_ONE_SIDE", "ONESIDE", "Ensembl", None),
    _consequence_row("", "", None, ""),
]

_EXPECTED_HGNC_ID = {
    "T_ENSEMBL_ID": "HGNC:1",
    "T_ENTREZ_ID": "HGNC:1",
    "T_PREVIOUS_SYMBOL": "HGNC:2",
    "T_CURRENT_SYMBOL": "HGNC:2",
    "T_ALIAS": None,
    "T_ID_OVER_SYMBOL": "HGNC:4",
    "T_NO_HGNC": None,
    "T_ONE_SIDE": None,
    "": None,
}

# locus_id, symbol, spliceai_ds, spliceai_type, hgnc_id. An array goes in as its JSON text.
_SPLICEAI = [
    (_LOCUS_ID, "GENEA", 0.5, '["AG"]', "HGNC:1"),
    # SpliceAI knows the gene by its current symbol only.
    (_LOCUS_ID, "GENEB", 0.25, '["DL"]', "HGNC:2"),
    (_LOCUS_ID, "NOHGNC", 0.75, '["DG"]', None),
    (_LOCUS_ID, "ONESIDE", 0.125, '["AL"]', "HGNC:9"),
]

_EXPECTED_SPLICEAI_DS = {
    "T_ENSEMBL_ID": 0.5,
    "T_ENTREZ_ID": 0.5,
    # Renamed gene: the symbols differ, the gene does not.
    "T_PREVIOUS_SYMBOL": 0.25,
    "T_CURRENT_SYMBOL": 0.25,
    "T_ALIAS": None,
    # Same symbol as the GENEA score, another gene.
    "T_ID_OVER_SYMBOL": None,
    "T_NO_HGNC": 0.75,
    "T_ONE_SIDE": None,
    "": None,
}


@pytest.fixture
def seeded_consequences(starrocks_session, iceberg_client, setup_iceberg_namespace, radiant_mapping):
    with starrocks_session.cursor() as cursor:
        for subdir, table in (
            ("radiant", "snv_consequence"),
            ("radiant", "snv_consequence_filter"),
            ("radiant", "snv_tmp_variant"),
            ("open_data", "dbnsfp"),
            ("open_data", "gnomad_constraint"),
            ("open_data", "spliceai"),
            ("open_data", "hgnc_gene_lookup"),
        ):
            _reset(cursor, radiant_mapping, subdir, table)

        _seed(
            cursor,
            radiant_mapping["starrocks_snv_tmp_variant"],
            ("locus_id", "locus_hash", "chromosome", "start", "reference", "alternate"),
            [(_LOCUS_ID, _LOCUS_HASH, "7", 5813001, "A", "G")],
        )
        _seed(cursor, radiant_mapping["starrocks_hgnc_gene_lookup"], _LOOKUP_COLUMNS, _LOOKUP)
        _seed(
            cursor,
            radiant_mapping["starrocks_spliceai"],
            ("locus_id", "symbol", "spliceai_ds", "spliceai_type", "hgnc_id"),
            _SPLICEAI,
        )

    iceberg_table = iceberg_client.load_table(f"{setup_iceberg_namespace}.snv_consequence")
    iceberg_table.append(pa.Table.from_pylist(_CONSEQUENCES, schema=iceberg_table.schema().as_arrow()))
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"REFRESH EXTERNAL TABLE {radiant_mapping['iceberg_snv_consequence']}")

    yield

    iceberg_table.delete(EqualTo("task_id", _TASK_ID))
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"TRUNCATE TABLE {radiant_mapping['starrocks_hgnc_gene_lookup']}")


def _consequences(cursor, mapping):
    cursor.execute(f"SELECT transcript_id, hgnc_id, spliceai_ds FROM {mapping['starrocks_snv_consequence']}")
    rows = cursor.fetchall()
    return {row[0]: row[1] for row in rows}, {row[0]: row[2] for row in rows}


def test_consequence_hgnc_id_and_spliceai_at_ingest(seeded_consequences, starrocks_session, radiant_mapping):
    with starrocks_session.cursor() as cursor:
        cursor.execute(_render("radiant/snv_consequence_insert.sql", radiant_mapping), {"task_ids": [_TASK_ID]})
        hgnc_id, spliceai_ds = _consequences(cursor, radiant_mapping)

    assert hgnc_id == _EXPECTED_HGNC_ID
    assert spliceai_ds == _EXPECTED_SPLICEAI_DS


def test_consequence_reannotation_fills_rows_loaded_without_hgnc_id(
    seeded_consequences, starrocks_session, radiant_mapping
):
    """Existing rows have a NULL `hgnc_id`. The re-annotation computes it, then joins SpliceAI on the new value."""
    consequence = radiant_mapping["starrocks_snv_consequence"]

    with starrocks_session.cursor() as cursor:
        cursor.execute(_render("radiant/snv_consequence_insert.sql", radiant_mapping), {"task_ids": [_TASK_ID]})
        cursor.execute(f"UPDATE {consequence} SET hgnc_id = NULL, spliceai_ds = NULL WHERE locus_id = {_LOCUS_ID}")

        cursor.execute(_render("radiant/snv_consequence_reannotate.sql", radiant_mapping))
        hgnc_id, spliceai_ds = _consequences(cursor, radiant_mapping)

    assert hgnc_id == _EXPECTED_HGNC_ID
    assert spliceai_ds == _EXPECTED_SPLICEAI_DS


def test_consequence_reannotation_follows_a_new_hgnc_release(seeded_consequences, starrocks_session, radiant_mapping):
    """The stored `hgnc_id` is not trusted: a gene HGNC withdrew goes back to NULL."""
    with starrocks_session.cursor() as cursor:
        cursor.execute(_render("radiant/snv_consequence_insert.sql", radiant_mapping), {"task_ids": [_TASK_ID]})
        cursor.execute(
            f"DELETE FROM {radiant_mapping['starrocks_hgnc_gene_lookup']} WHERE hgnc_id = 'HGNC:4'"  # noqa: S608
        )

        cursor.execute(_render("radiant/snv_consequence_reannotate.sql", radiant_mapping))
        hgnc_id, _ = _consequences(cursor, radiant_mapping)

    # ENSG_D is gone, so the symbol of the row answers.
    assert hgnc_id == {**_EXPECTED_HGNC_ID, "T_ID_OVER_SYMBOL": "HGNC:1"}


def test_filter_drops_a_refseq_row_of_a_gene_ensembl_names_differently(
    seeded_consequences, starrocks_session, radiant_mapping
):
    """Ensembl says OLDB and RefSeq says GENEB for one gene and one consequence: the RefSeq row is a duplicate."""
    with starrocks_session.cursor() as cursor:
        cursor.execute(_render("radiant/snv_consequence_insert.sql", radiant_mapping), {"task_ids": [_TASK_ID]})
        cursor.execute(_render("radiant/snv_consequence_filter_insert.sql", radiant_mapping))
        cursor.execute(
            f"SELECT symbol, consequence, hgnc_id FROM {radiant_mapping['starrocks_snv_consequence_filter']} "  # noqa: S608
            f"WHERE locus_id = {_LOCUS_ID} ORDER BY symbol, consequence"
        )
        rows = cursor.fetchall()

    assert rows == (
        ("", "missense_variant", None),
        ("ALIASC", "missense_variant", None),
        # One row for GENEA, the Ensembl one: its RefSeq twin is dropped.
        ("GENEA", "missense_variant", "HGNC:1"),
        # Labelled GENEA, but another gene: kept apart.
        ("GENEA", "stop_gained", "HGNC:4"),
        ("NOHGNC", "missense_variant", None),
        # No GENEB row: Ensembl already reports this consequence for HGNC:2.
        ("OLDB", "missense_variant", "HGNC:2"),
        ("ONESIDE", "missense_variant", None),
    )


# locus_id -> symbol of the picked consequence
_VARIANTS = {
    1: "GENEA",
    2: "OLDB",
    3: "ALIASC",
    4: "NOHGNC",
    5: "ONESIDE",
    6: None,
}

# symbol, panel, inheritance_code, hgnc_id
_OMIM = [
    ("GENEA", "Panel A1", '["AD"]', "HGNC:1"),
    # OMIM lists the aliases of a gene as rows of their own: one gene, one inheritance set.
    ("GENEA_ALIAS", "Panel A2", '["AR"]', "HGNC:1"),
    ("GENEB", "Panel B", '["XL"]', "HGNC:2"),
    # OMIM has ALIASC as an alias of GENEA. The symbol join gave the variant on GENEC this inheritance.
    ("ALIASC", "Panel A1", '["AD"]', "HGNC:1"),
    ("NOHGNC", "Panel N", '["Mi"]', None),
    ("ONESIDE", "Panel O", '["AD"]', "HGNC:9"),
]

_EXPECTED_VARIANTS = {
    1: ("HGNC:1", ["AD", "AR"]),
    # Renamed gene: the variant says OLDB, OMIM says GENEB.
    2: ("HGNC:2", ["XL"]),
    3: (None, None),
    4: (None, ["Mi"]),
    5: (None, None),
    6: (None, None),
}

# Every relation the staging statements join, so they run against empty open-data tables.
_STAGING_OPEN_DATA_TABLES = (
    "gnomad",
    "topmed_bravo",
    "1000_genomes",
    "clinvar",
    "dbsnp",
    "omim_gene_panel",
    "cosmic_mutation_set",
    "cosmic_mutation_set_hgvs",
    "hgnc_gene_lookup",
)


@pytest.mark.parametrize("statement", ["snv_staging_variant_insert.sql", "snv_staging_variant_reannotate.sql"])
def test_staging_variant_hgnc_id_and_omim_inheritance(starrocks_session, radiant_mapping, statement):
    staging = radiant_mapping["starrocks_snv_staging_variant"]
    lookup = radiant_mapping["starrocks_hgnc_gene_lookup"]
    omim = radiant_mapping["starrocks_omim_gene_panel"]

    with starrocks_session.cursor() as cursor:
        for table in _STAGING_OPEN_DATA_TABLES:
            cursor.execute(_render(f"open_data/init/{table}_create_table.sql", radiant_mapping))
        for table in ("snv_tmp_variant", "snv_staging_variant"):
            _reset(cursor, radiant_mapping, "radiant", table)
        for key in ("starrocks_cosmic_mutation_set", "starrocks_cosmic_mutation_set_hgvs"):
            cursor.execute(f"TRUNCATE TABLE {radiant_mapping[key]}")
        cursor.execute(f"TRUNCATE TABLE {lookup}")
        cursor.execute(f"TRUNCATE TABLE {omim}")

        _seed(cursor, lookup, _LOOKUP_COLUMNS, _LOOKUP)
        _seed(cursor, omim, ("symbol", "panel", "inheritance_code", "hgnc_id"), _OMIM)

        columns = ("locus_id", "chromosome", "start", "reference", "alternate", "symbol")
        variants = [(locus_id, "1", 1000 + locus_id, "A", "T", symbol) for locus_id, symbol in _VARIANTS.items()]
        if statement == "snv_staging_variant_insert.sql":
            _seed(cursor, radiant_mapping["starrocks_snv_tmp_variant"], columns, variants)
        else:
            # As loaded before the column existed, with the inheritance the symbol join gave.
            _seed(cursor, staging, (*columns, "omim_inheritance_code"), [(*v, '["stale"]') for v in variants])

        try:
            cursor.execute(_render(f"radiant/{statement}", radiant_mapping))
            cursor.execute(f"SELECT locus_id, hgnc_id, omim_inheritance_code FROM {staging} ORDER BY locus_id")
            actual = {row[0]: (row[1], row[2]) for row in cursor.fetchall()}
        finally:
            cursor.execute(f"TRUNCATE TABLE {lookup}")
            cursor.execute(f"TRUNCATE TABLE {omim}")

    assert {k: (hgnc_id, _sorted(codes)) for k, (hgnc_id, codes) in actual.items()} == _EXPECTED_VARIANTS


def _sorted(codes):
    """`array_unique_agg` has no order. An empty array is what a variant without OMIM row gets from nothing."""
    if isinstance(codes, str):
        import json

        codes = json.loads(codes)
    return sorted(codes) if codes else None
