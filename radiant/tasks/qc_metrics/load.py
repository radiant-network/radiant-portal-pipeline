"""Load the `metrics.json` files of the QC tasks into each tenant's `qc_metric_raw`, `qc_metric` and `qc_relatedness`.

A file names its sample in `biosample.id`, matched to the aliquot of a member of its task. A file is loaded once: a
task is read again only while one of its members has no row in `qc_metric_raw`. A bad file is skipped and reported,
the other files load. The tables have primary keys, so a re-run upserts the same rows.
"""

import logging
from collections import defaultdict
from collections.abc import Callable
from urllib.parse import urlparse

import jinja2

from radiant.dags import DAGS_DIR
from radiant.tasks.qc_metrics.normalize import normalize
from radiant.tasks.qc_metrics.parse import QcMetricsFileError, finite_number, parse_metrics_json

LOGGER = logging.getLogger(__name__)

# The S3 error codes of a file that cannot be read for good. Any other error (throttling, network, 5xx) fails the task.
_FILE_ERROR_CODES = frozenset({"NoSuchKey", "NoSuchBucket", "AccessDenied", "404", "403"})

MAX_STATEMENT_BYTES = 8 * 1024 * 1024
TABLE_KEYS = ("starrocks_qc_metric_raw", "starrocks_qc_metric", "starrocks_qc_relatedness")
RAW_COLUMNS = ("task_id", "seq_id", "section", "metric", "case_id", "value_number", "value_text")
METRIC_COLUMNS = ("task_id", "seq_id", "`key`", "case_id", "value_number", "value_text", "source")
RELATEDNESS_COLUMNS = (
    "task_id",
    "seq_id_a",
    "seq_id_b",
    "case_id",
    "expected_relationship",
    "expected_relatedness",
    "relatedness",
    "ibs0",
    "ibs2",
    "verdict",
)


class QcMetricsLoadError(Exception):
    pass


def read_file(s3_client, url: str) -> bytes:
    from botocore.exceptions import ClientError

    parsed = urlparse(url)
    if parsed.scheme not in ("s3", "s3a") or not parsed.netloc or not parsed.path.strip("/"):
        raise QcMetricsFileError(f"not an S3 object path: {url!r}")
    try:
        return s3_client.get_object(Bucket=parsed.netloc, Key=parsed.path.lstrip("/"))["Body"].read()
    except ClientError as e:
        code = str(e.response.get("Error", {}).get("Code", ""))
        if code not in _FILE_ERROR_CODES:
            raise
        raise QcMetricsFileError(f"S3 cannot read the file ({code})") from e


def _text(value) -> str | None:
    return value if isinstance(value, str) else None


def _count(value) -> int | None:
    number = finite_number(value)
    return None if number is None else int(number)


def build_rows(content: bytes, members: dict[str, dict]) -> tuple[dict, list, list, dict, int]:
    """The member, raw, canonical and relatedness rows of one file, and its count of partners outside the task.

    `members` are the task's members by aliquot.
    """
    parsed = parse_metrics_json(content)
    member = members.get(parsed.aliquot)
    if member is None:
        raise QcMetricsFileError(f"biosample.id {parsed.aliquot!r} is not a member of the task")
    task_id, seq_id, case_id = member["task_id"], member["seq_id"], member["case_id"]

    raw = [(task_id, seq_id, m.section, m.metric, case_id, m.number, m.text) for m in parsed.metrics]
    canonical = [
        (task_id, seq_id, m.key, case_id, m.number, m.text, m.source)
        for m in normalize(parsed.metrics, member["strategy"])
    ]
    pairs, outside = {}, 0
    for pair in parsed.relatedness:
        other = members.get(_text(pair.get("sample_b")))
        if other is None or other["seq_id"] == seq_id:
            outside += 1
            continue
        a, b = sorted((seq_id, other["seq_id"]))
        pairs[(task_id, a, b)] = (
            task_id,
            a,
            b,
            case_id,
            _text(pair.get("expected_relationship")),
            finite_number(pair.get("expected_relatedness")),
            finite_number(pair.get("relatedness")),
            _count(pair.get("ibs0")),
            _count(pair.get("ibs2")),
            _text(pair.get("verdict")),
        )
    return member, raw, canonical, pairs, outside


def _create_tables(cursor, mapping: dict) -> None:
    """Every tenant with a QC task gets the tables, imported or not."""
    for key in TABLE_KEYS:
        template = (
            DAGS_DIR / "sql" / "radiant" / "init" / f"{key.removeprefix('starrocks_')}_create_table.sql"
        ).read_text()
        cursor.execute(jinja2.Template(template).render(mapping=mapping))


def _insert(cursor, table: str, columns: tuple[str, ...], rows: list) -> None:
    # A plain `INSERT … VALUES (%s, …)`: the driver turns executemany into multi-row inserts, split at
    # `max_stmt_length` (64 KiB in mysqlclient). Raised so that a task's rows are one statement, so one transaction.
    if rows:
        cursor.max_stmt_length = MAX_STATEMENT_BYTES
        placeholders = ", ".join(["%s"] * len(columns))
        cursor.executemany(f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})", rows)


def _loaded(cursor, table: str, task_ids: list[int]) -> set[tuple[int, int]]:
    cursor.execute(
        f"SELECT DISTINCT task_id, seq_id FROM {table} WHERE task_id IN %(task_ids)s", {"task_ids": task_ids}
    )
    return {(row[0], row[1]) for row in cursor.fetchall()}


def _load_task(conn, s3_client, mapping, task_id, urls, members, loaded, errors) -> tuple[int, int]:
    """Read and write the files of one task. Returns the counts of raw rows written and of partners outside it."""
    raw, canonical, pairs, outside = [], [], {}, 0
    for url in urls:
        try:
            member, *rows = build_rows(read_file(s3_client, url), members)
        except QcMetricsFileError as e:
            errors.append({"url": url, "task_id": task_id, "error": str(e)})
            continue
        if (task_id, member["seq_id"]) in loaded:
            continue
        raw += rows[0]
        canonical += rows[1]
        pairs |= rows[2]
        outside += rows[3]

    # One task is a few thousand rows, one statement per table. The raw rows last: they mark a file as loaded.
    with conn.cursor() as cursor:
        _insert(cursor, mapping["starrocks_qc_metric"], METRIC_COLUMNS, canonical)
        _insert(cursor, mapping["starrocks_qc_relatedness"], RELATEDNESS_COLUMNS, list(pairs.values()))
        _insert(cursor, mapping["starrocks_qc_metric_raw"], RAW_COLUMNS, raw)
    conn.commit()
    return len(raw), outside


def load_qc_metrics(
    conn,
    s3_client,
    members: list[dict],
    files: list[dict],
    mapping_for: Callable[[str], dict],
    excluded_tenants: list[str],
) -> list[dict]:
    """Load the files not loaded yet. `members` and `files` are the rows of `qc_metrics_member_select.sql` and
    `qc_metrics_file_select.sql`. Returns the bad files."""
    members_by_task: dict[int, dict[str, dict]] = defaultdict(dict)
    for m in members:
        members_by_task[m["task_id"]][m["aliquot"]] = m
    files_by_task: dict[int, list[str]] = defaultdict(list)
    for f in files:
        files_by_task[f["task_id"]].append(f["url"])

    tasks_by_tenant: dict[str, list[int]] = defaultdict(list)
    for task_id, task_members in members_by_task.items():
        tenant = next(iter(task_members.values()))["tenant_code"]
        if task_id in files_by_task and tenant not in excluded_tenants:
            tasks_by_tenant[tenant].append(task_id)

    errors = []
    for tenant, task_ids in sorted(tasks_by_tenant.items()):
        mapping = mapping_for(tenant)
        with conn.cursor() as cursor:
            _create_tables(cursor, mapping)
            loaded = _loaded(cursor, mapping["starrocks_qc_metric_raw"], sorted(task_ids))
        todo = [
            t for t in sorted(task_ids) if any((t, m["seq_id"]) not in loaded for m in members_by_task[t].values())
        ]

        written, outside = 0, 0
        for task_id in todo:
            counts = _load_task(
                conn, s3_client, mapping, task_id, files_by_task[task_id], members_by_task[task_id], loaded, errors
            )
            written += counts[0]
            outside += counts[1]
        LOGGER.info(
            "Tenant %s: %d task(s) read, %d raw row(s) written, %d relatedness pair(s) with a partner outside the "
            "task skipped.",
            tenant,
            len(todo),
            written,
            outside,
        )
    return errors


def raise_qc_metrics_errors(errors: list[dict] | None) -> None:
    """Fail with the S3 path and the error of each `metrics.json` that could not be loaded."""
    if not errors:
        return
    lines = "\n".join(f"- {e['url']} (task {e['task_id']}): {e['error']}" for e in errors)
    raise QcMetricsLoadError(f"{len(errors)} QC metrics file(s) could not be loaded:\n{lines}")
