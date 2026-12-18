"""Rebuild the SNV x CNV compound het pairs of a tenant: read the facts, apply `rules.py`, replace the table.

The whole tenant each time: a re-imported task replaces its pairs, a deleted one loses them, and an import that moves a
frequency across its limit adds or removes the pairs of every part.
"""

import json
import logging
from collections import defaultdict
from itertools import batched
from pathlib import Path

import jinja2

from radiant.tasks.snv_cnv_comphet.rules import (
    MIN_SPLICEAI_DS,
    affected_genes,
    build_genes,
    build_probands,
    find_pairs,
)

LOGGER = logging.getLogger(__name__)

_SQL_DIR = Path(__file__).parents[2] / "dags" / "sql" / "radiant"

# The probands read at once: it bounds the memory of the worker and the time of each query.
PROBANDS_PER_BATCH = 20
# StarRocks refuses a list of more than 10 000 values (FE `expr_children_limit`); there are about 19 000 MANE
# transcripts.
MAX_LIST_VALUES = 5_000
MAX_STATEMENT_BYTES = 8 * 1024 * 1024
_ARRAYS = ("cipos", "ciend", "consequences")


def rebuild(cursor, mapping: dict, tenant_code: str) -> int:
    """Replace the pairs of the tenant, and return how many there are."""
    probands = build_probands(_select(cursor, mapping, "proband", tenant_code=tenant_code))
    genes = build_genes(_select(cursor, mapping, "transcript"), _select(cursor, mapping, "cds"))

    pairs: set[tuple] = set()
    for batch in batched(probands, PROBANDS_PER_BATCH):
        scope = {
            "parts": sorted({p.part for p in batch}),
            "seq_ids": sorted({p.seq_id for p in batch}),
            "task_ids": sorted({t for p in batch for t in p.task_types}),
        }
        cnvs = _by_call_set(_select(cursor, mapping, "cnv", **scope))
        affected = [(p, affected_genes(p, _of_proband(p, cnvs), genes)) for p in batch]

        # Only the SNVs of the genes a CNV affects: a WGS has millions of them.
        transcript_ids = sorted({t for _, hits in affected for _, gene in hits for t in gene.transcript_ids})
        snvs = _by_call_set(
            row
            for ids in batched(transcript_ids, MAX_LIST_VALUES)
            for row in _select(
                cursor, mapping, "snv", **scope, transcript_ids=list(ids), min_spliceai_ds=MIN_SPLICEAI_DS
            )
        )
        for proband, hits in affected:
            pairs |= find_pairs(proband, _of_proband(proband, snvs), hits)

    _replace(cursor, mapping["starrocks_germline_snv_cnv_comphet"], sorted(pairs))
    LOGGER.info("tenant %s: %d pair(s) for %d proband(s)", tenant_code, len(pairs), len(probands))
    return len(pairs)


def _select(cursor, mapping: dict, facts: str, **parameters) -> list[dict]:
    sql = jinja2.Template((_SQL_DIR / f"snv_cnv_comphet_{facts}_select.sql").read_text()).render(mapping=mapping)
    cursor.execute(sql, parameters)
    columns = [d[0] for d in cursor.description]
    rows = [dict(zip(columns, values, strict=True)) for values in cursor.fetchall()]
    # The MySQL protocol has no array type: StarRocks sends an array as JSON text.
    for column in set(_ARRAYS).intersection(columns):
        for row in rows:
            row[column] = row[column] and json.loads(row[column])
    return rows


def _by_call_set(rows) -> dict[tuple[int, int], list[dict]]:
    """The calls by (seq_id, task_id): a task can hold the calls of a whole family."""
    call_sets = defaultdict(list)
    for row in rows:
        call_sets[(row["seq_id"], row["task_id"])].append(row)
    return call_sets


def _of_proband(proband, call_sets: dict[tuple[int, int], list[dict]]) -> list[dict]:
    return [row for task_id in proband.task_types for row in call_sets.get((proband.seq_id, task_id), ())]


def _replace(cursor, table: str, rows: list[tuple]) -> None:
    """Fill a temporary table, then swap its rows in with one statement: the readers see the old pairs or the new ones,
    never a part of them. StarRocks drops a temporary table with its session."""
    temporary = f"{table}__rebuild"
    cursor.execute(f"DROP TEMPORARY TABLE IF EXISTS {temporary}")
    # Not `LIKE`: StarRocks 4.0 fails to create a partition in a temporary table of a partitioned one.
    cursor.execute(f"CREATE TEMPORARY TABLE {temporary} AS SELECT * FROM {table} WHERE FALSE")
    # Dropped on failure too: a database that holds a temporary table cannot be dropped while its session is open.
    try:
        cursor.max_stmt_length = MAX_STATEMENT_BYTES
        for chunk in batched(rows, MAX_LIST_VALUES):
            cursor.executemany(f"INSERT INTO {temporary} VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)", chunk)
        cursor.execute(f"INSERT OVERWRITE {table} SELECT * FROM {temporary}")
    finally:
        cursor.execute(f"DROP TEMPORARY TABLE IF EXISTS {temporary}")
