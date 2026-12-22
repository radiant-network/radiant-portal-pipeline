"""The `hgnc_id` array of the CNV occurrences, aligned with their `symbol` array.

Both come from the overlap with `ensembl_gene`, at ingest (`*_cnv_occurrence_insert_partition_delta.sql`) and at
re-annotation (`*_cnv_occurrence_reannotate_partition.sql`). A gene with no HGNC id keeps its place in the array,
as a NULL element: dropping it would shift every id after it onto the wrong symbol.
"""

import json

import pyarrow as pa
import pytest
from pyiceberg.expressions import EqualTo

from tests.integration.dags.sql.test_cnv_gnomad import _create_tables, _render
from tests.integration.dags.sql.test_cnv_nb_snv import _insert_rows

_PART = 5814
_TASK_ID = 58140
_TENANT = "test"
_SEQ_ID = 5814001

# Far from the genes of the shared `ensembl_gene` fixture, which all sit below 100 kb on their chromosome.
_CHROMOSOME = "7"
_GENE_ID_PREFIX = "ENSGT5814"

# (gene_id, start, end, name, hgnc_id). Not in name order, so the test proves the arrays are sorted the same way.
_GENES = [
    (f"{_GENE_ID_PREFIX}3", 50_000_000, 50_010_000, "GENEC", "HGNC:5813"),
    (f"{_GENE_ID_PREFIX}1", 50_020_000, 50_030_000, "GENEA", "HGNC:5811"),
    # No HGNC entry.
    (f"{_GENE_ID_PREFIX}2", 50_040_000, 50_050_000, "GENEB", None),
    # Outside every CNV below.
    (f"{_GENE_ID_PREFIX}4", 59_000_000, 59_010_000, "GENED", "HGNC:5814"),
]

_THREE_GENES = "cnv-hgnc-three-genes"
_NO_GENE = "cnv-hgnc-no-gene"


def _cnv_row(*, name, start, end):
    return {
        "part": _PART,
        "seq_id": _SEQ_ID,
        "tenant_code": _TENANT,
        "task_id": _TASK_ID,
        "aliquot": f"SA{_SEQ_ID}",
        "chromosome": _CHROMOSOME,
        "alternate": "<DEL>",
        "start": start,
        "end": end,
        "type": "LOSS",
        "length": end - start,
        "name": name,
    }


_CNV_ROWS = [
    _cnv_row(name=_THREE_GENES, start=49_990_000, end=50_060_000),
    _cnv_row(name=_NO_GENE, start=55_000_000, end=55_100_000),
]


def _genes_by_name(starrocks_session, mapping, flavour):
    with starrocks_session.cursor() as cursor:
        cursor.execute(
            f"SELECT name, symbol, hgnc_id, nb_genes "
            f"FROM {mapping[f'starrocks_{flavour}_cnv_occurrence']} WHERE part = %(part)s",
            {"part": _PART},
        )
        return {
            name: (json.loads(symbol) if symbol else None, json.loads(hgnc_id) if hgnc_id else None, nb_genes)
            for name, symbol, hgnc_id, nb_genes in cursor.fetchall()
        }


def _assert_genes(genes):
    assert set(genes) == {_THREE_GENES, _NO_GENE}
    assert genes[_THREE_GENES] == (["GENEA", "GENEB", "GENEC"], ["HGNC:5811", None, "HGNC:5813"], 3)
    assert genes[_NO_GENE] == (None, None, None)


@pytest.fixture(params=["germline", "somatic"])
def flavour(
    request, starrocks_session, iceberg_client, setup_iceberg_namespace, open_data_iceberg_tables, radiant_mapping
):
    flavour = request.param
    _create_tables(starrocks_session, radiant_mapping, flavour)
    target = radiant_mapping[f"starrocks_{flavour}_cnv_occurrence"]
    ensembl_gene = radiant_mapping["starrocks_ensembl_gene"]

    def _clean():
        with starrocks_session.cursor() as cursor:
            cursor.execute(f"DELETE FROM {target} WHERE part = %(part)s", {"part": _PART})
            # StarRocks DELETE takes no LIKE.
            cursor.execute(f"DELETE FROM {ensembl_gene} WHERE gene_id IN %(ids)s", {"ids": [g[0] for g in _GENES]})

    _clean()
    _insert_rows(
        starrocks_session,
        ensembl_gene,
        ("gene_id", "chromosome", "start", "end", "name", "hgnc_id"),
        [(gene_id, _CHROMOSOME, start, end, name, hgnc_id) for gene_id, start, end, name, hgnc_id in _GENES],
    )

    yield flavour

    _clean()


@pytest.fixture
def seeded_iceberg(flavour, starrocks_session, iceberg_client, setup_iceberg_namespace, radiant_mapping):
    iceberg_table = iceberg_client.load_table(f"{setup_iceberg_namespace}.{flavour}_cnv_occurrence")
    iceberg_table.append(pa.Table.from_pylist(_CNV_ROWS, schema=iceberg_table.schema().as_arrow()))
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"REFRESH EXTERNAL TABLE {radiant_mapping[f'iceberg_{flavour}_cnv_occurrence']}")
    yield flavour
    iceberg_table.delete(EqualTo("task_id", _TASK_ID))


def test_ingest_stores_the_hgnc_id_of_each_gene(seeded_iceberg, starrocks_session, radiant_mapping):
    flavour = seeded_iceberg
    target = radiant_mapping[f"starrocks_{flavour}_cnv_occurrence"]
    sql = _render(f"{flavour}_cnv_occurrence_insert_partition_delta.sql", radiant_mapping)
    with starrocks_session.cursor() as cursor:
        # Positional, as the partition swap runs it: fails if the column order drifts from the create statement.
        cursor.execute(
            f"INSERT INTO {target} {sql.rstrip().rstrip(';')}",
            {"seq_ids": [_SEQ_ID], "task_ids": [_TASK_ID], "tenant_code": _TENANT},
        )

    _assert_genes(_genes_by_name(starrocks_session, radiant_mapping, flavour))


def test_reannotation_fills_rows_loaded_without_hgnc_id(flavour, starrocks_session, radiant_mapping):
    """Rows as a part imported before the migration holds them: no `hgnc_id`, and a stale `symbol` on one."""
    target = radiant_mapping[f"starrocks_{flavour}_cnv_occurrence"]
    columns = ("part", "seq_id", "task_id", "cnv_id", "chromosome", "start", "end", "type", "length", "name")
    rows = [
        (*(row[c] for c in columns[:3]), cnv_id, *(row[c] for c in columns[4:]), symbol)
        for cnv_id, row, symbol in ((1, _CNV_ROWS[0], '["GENEC", "GENEA"]'), (2, _CNV_ROWS[1], '["STALE"]'))
    ]
    _insert_rows(starrocks_session, target, (*columns, "symbol"), rows)

    sql = _render(f"{flavour}_cnv_occurrence_reannotate_partition.sql", radiant_mapping)
    with starrocks_session.cursor() as cursor:
        cursor.execute(sql.rstrip().rstrip(";"), {"part": _PART})

    _assert_genes(_genes_by_name(starrocks_session, radiant_mapping, flavour))
