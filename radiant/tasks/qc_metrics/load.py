"""Load the `metrics.json` files of the QC tasks decided `run` into the shared `raw_qc_metric` and each tenant's
`qc_metric` and `qc_relatedness`.

A file names its sample in `biosample.id`, matched to the aliquot of a member of its task. A bad file leaves every row
of its task unwritten, and its error goes to the task's outcome. `qc_metric` and `qc_relatedness` have primary keys,
so writing a member again upserts; `raw_qc_metric` has a duplicate key: only the members not loaded yet get raw rows.
"""

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import jinja2

from radiant.dags import DAGS_DIR
from radiant.tasks.qc_metrics.normalize import normalize
from radiant.tasks.qc_metrics.parse import QcMetricsFileError, finite_number, parse_metrics_json

LOGGER = logging.getLogger(__name__)

# The S3 error codes of a missing file. Any other S3 error (permission, bucket, throttling, 5xx) is the environment's,
# not the file's: `load_tasks` leaves its task to the next run.
_FILE_ERROR_CODES = frozenset({"NoSuchKey", "404"})

MAX_STATEMENT_BYTES = 8 * 1024 * 1024
# The per-tenant tables, created in each tenant the load writes to. `raw_qc_metric` is shared: the init DAG creates it.
TENANT_TABLE_KEYS = ("starrocks_qc_metric", "starrocks_qc_relatedness")
RAW_COLUMNS = ("task_id", "seq_id", "section", "metric", "tenant_code", "case_id", "value_number", "value_text")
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


@dataclass
class FileRows:
    member: dict
    raw: list[tuple]
    canonical: list[tuple]
    pairs: dict[tuple[int, int, int], tuple]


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


def build_rows(content: bytes, members: dict[str, dict]) -> FileRows:
    """The rows of one file. `members` are the task's members by aliquot."""
    parsed = parse_metrics_json(content)
    member = members.get(parsed.aliquot)
    if member is None:
        raise QcMetricsFileError(f"biosample.id {parsed.aliquot!r} is not a member of the task")
    task_id, seq_id, case_id = member["task_id"], member["seq_id"], member["case_id"]

    raw = [
        (task_id, seq_id, m.section, m.metric, member["tenant_code"], case_id, m.number, m.text)
        for m in parsed.metrics
    ]
    canonical = [
        (task_id, seq_id, key, case_id, v.number, v.text, v.source)
        for key, v in normalize(parsed.metrics, member["strategy"])
    ]
    pairs = {}
    for pair in parsed.relatedness:
        other = members.get(_text(pair.get("sample_b")))
        if other is None or other["seq_id"] == seq_id:
            LOGGER.info("QC task %d, experiment %d: relatedness partner outside the task skipped", task_id, seq_id)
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
    return FileRows(member, raw, canonical, pairs)


def read_task(s3_client, urls: list[str], members: dict[str, dict]) -> tuple[list[FileRows], list[str]]:
    """The rows of every file of a task, and the error of each bad file. A member may have one file only."""
    files, errors, seen = [], [], set()
    for url in urls:
        try:
            rows = build_rows(read_file(s3_client, url), members)
            if rows.member["seq_id"] in seen:
                raise QcMetricsFileError(f"a second file for the member of biosample.id {rows.member['aliquot']!r}")
        except QcMetricsFileError as e:
            errors.append(f"{url}: {e}")
            continue
        seen.add(rows.member["seq_id"])
        files.append(rows)
    return files, errors


def _create_tables(cursor, mapping: dict) -> None:
    for key in TENANT_TABLE_KEYS:
        template = (
            DAGS_DIR / "sql" / "radiant" / "init" / f"{key.removeprefix('starrocks_')}_create_table.sql"
        ).read_text()
        cursor.execute(jinja2.Template(template).render(mapping=mapping))


def _insert(cursor, table: str, columns: tuple[str, ...], rows: list) -> None:
    # A plain `INSERT … VALUES (%s, …)`: the driver turns executemany into multi-row inserts, split at
    # `max_stmt_length` (64 KiB in mysqlclient). Raised so that a task's rows of one table go in one statement.
    if rows:
        cursor.max_stmt_length = MAX_STATEMENT_BYTES
        placeholders = ", ".join(["%s"] * len(columns))
        cursor.executemany(f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})", rows)


def _write_task(conn, mapping: dict, files: list[FileRows]) -> None:
    pairs = {key: row for f in files for key, row in f.pairs.items()}
    raw = [r for f in files if not f.member["loaded"] for r in f.raw]
    # Each insert commits on its own. The raw rows last: they mark the members as loaded, so a write cut short leaves
    # its members to the next run.
    with conn.cursor() as cursor:
        _insert(cursor, mapping["starrocks_qc_metric"], METRIC_COLUMNS, [r for f in files for r in f.canonical])
        _insert(cursor, mapping["starrocks_qc_relatedness"], RELATEDNESS_COLUMNS, list(pairs.values()))
        _insert(cursor, mapping["starrocks_staging_qc_metric"], RAW_COLUMNS, raw)
    conn.commit()


def load_tasks(
    conn, s3_client, members: list[dict], files: list[dict], mapping_for: Callable[[str], dict]
) -> dict[str, dict[str, Any]]:
    """Load the QC tasks decided `run`. `members` are their rows of `qc_metrics_facts_select.sql`, `files` their rows
    of `qc_metrics_file_select.sql`. Returns `errors`, by task id the errors of its bad files (empty when it loaded),
    and `unread`, by task id the S3 error that kept its files from being read: such a task is left to the next run."""
    from botocore.exceptions import ClientError

    members_by_task: dict[int, dict[str, dict]] = {}
    for m in members:
        members_by_task.setdefault(m["task_id"], {})[m["aliquot"]] = m
    urls_by_task: dict[int, list[str]] = {}
    for f in files:
        urls_by_task.setdefault(f["task_id"], []).append(f["url"])

    errors: dict[str, list[str]] = {}
    unread: dict[str, str] = {}
    prepared: set[str] = set()
    for task_id, task_members in sorted(members_by_task.items()):
        tenant = next(iter(task_members.values()))["tenant_code"]
        mapping = mapping_for(tenant)
        # Per task: one unreadable bucket must not hold back the tasks after it.
        try:
            task_files, task_errors = read_task(s3_client, urls_by_task.get(task_id, []), task_members)
        except ClientError as e:
            unread[str(task_id)] = str(e)
            LOGGER.warning("QC task %d not read, left to the next run: %s", task_id, e)
            continue
        errors[str(task_id)] = task_errors
        if task_errors:
            LOGGER.warning("QC task %d not loaded:\n%s", task_id, "\n".join(task_errors))
            continue
        if tenant not in prepared:
            with conn.cursor() as cursor:
                _create_tables(cursor, mapping)
            prepared.add(tenant)
        _write_task(conn, mapping, task_files)
        LOGGER.info("QC task %d loaded: %d file(s)", task_id, len(task_files))
    return {"errors": errors, "unread": unread}


def raise_unread_tasks(unread: dict[str, str] | None) -> None:
    """Fail with the S3 error of each QC task whose files could not be read."""
    if unread:
        lines = "\n".join(f"- task {task_id}: {error}" for task_id, error in sorted(unread.items()))
        raise RuntimeError(f"{len(unread)} QC task(s) could not be read from S3:\n{lines}")
