"""POC: parse a MultiQC data archive (``*_multiqc_report_data.zip``) into StarRocks rows.

Two outputs, matching the contract tables (``{tenant}_tenant``):
- ``germline__qc_metric_raw``: one row per (seq_id, module, metric), long format, names as in the archive
  (normalize_qc_metrics.py turns them into the canonical ``germline__qc_metric`` the backend reads).
- ``germline__qc_relatedness``: one row per sample pair, from the pipeline's pedigree table.

``parse_multiqc_archive`` is a pure function (archive bytes + mapping -> rows), meant to be reused as-is by
an ETL task; the CLI below only writes JSON files that run.sh stream-loads. The archive is untrusted data:
it is read in memory with zipfile, never extracted.

Source: the per-module tab-separated files of the archive (``<module>.txt``, first column ``Sample``, one row per
sample), MultiQC's documented downstream interface, and the QC pipeline's custom tables (``qc-*.txt``, or
``table-<random id>.txt`` before BIOINFO-244). ``multiqc_data.json`` is optional: only its ``config_version`` is
read, for ``multiqc_version``.
"""

from __future__ import annotations

import argparse
import ast
import io
import json
import math
import re
import sys
import zipfile
from dataclasses import asdict, dataclass, field

from normalize_qc_metrics import (
    CUSTOM_TABLE_TITLES,
    MOD_QC_ALIGNMENT,
    MOD_QC_CNV,
    MOD_QC_GENERAL_STATUS,
    MOD_QC_VARIANTS,
    PEDIGREE_TITLES,
)

MULTIQC_DATA_JSON = "multiqc_data.json"
MAX_JSON_BYTES = 512 * 1024 * 1024  # guards against a zip bomb
MAX_TSV_BYTES = 64 * 1024 * 1024  # per .txt file
MAX_TOTAL_TSV_BYTES = 512 * 1024 * 1024  # all .txt files read
MAX_NESTED_CELL_CHARS = 1024 * 1024  # a dict-repr cell (dragen_trimmer_metrics) parsed with ast.literal_eval

# MultiQC module data files loaded into qc_metric (module = file stem). Other .txt files (plots, histograms,
# general stats, tables re-rendered from these modules) are not read.
MODULE_FILES = frozenset(
    {
        "dragen_map_metrics",
        "dragen_wgs_cov_metrics",
        "dragen_ploidy",
        "dragen_gvcf_metrics",
        "dragen_vc_metrics",
        "dragen_trimmer_metrics",
        "dragen_time_metrics",
        "dragen_cnv_metrics",
        "multiqc_somalier",
        # DRAGEN GC metrics (AT/GC dropout): MultiQC (<= 1.35) writes no dragen_gc_metrics data file, only the
        # "GC Metrics Summary" table export. Both names listed, unverified on a real archive.
        "dragen-gc-metrics-summary-table",
        "dragen_gc_metrics",
        # Picard CollectHsMetrics (WES): the QC pipeline stages DRAGEN's <sample>.CollectHsMetrics.out, MultiQC's
        # picard module writes it unchanged (PCT_* and ZERO_CVG_TARGETS_PCT are fractions 0-1: MultiQC only
        # multiplies them by 100 for display, not in the data file). Sample = INPUT= file stem. No other Picard file.
        "multiqc_picard_HsMetrics",
    }
)
# DRAGEN coverage per phenotype (MultiQC naming): dragen_wgs_cov_metrics (WGS); WES:
# dragen_qc_region_<N>_coverage_metrics, dragen_target_bed_coverage_metrics, dragen_<prefix>_coverage_metrics
# (e.g. dragen_capture_coverage_metrics).
MODULE_FILE_PATTERNS = (re.compile(r"dragen_[A-Za-z0-9_-]+_(?:cov|coverage)_metrics"),)

# Pipeline custom tables: looked up by their fixed file name (BIOINFO-243/244), else among the table-<n>.txt files
# by their column headers (archives before BIOINFO-244, where the name is random). The column titles are those of
# normalize_qc_metrics.CUSTOM_TABLE_TITLES (the one title -> canonical key table); the *_HEADERS below are the subset
# that identifies a random-name table (older pipeline versions wrote fewer columns).
GENERAL_STATUS_MODULE = MOD_QC_GENERAL_STATUS
GENERAL_STATUS_HEADERS = frozenset(CUSTOM_TABLE_TITLES[GENERAL_STATUS_MODULE])
PEDIGREE_HEADERS = frozenset(PEDIGREE_TITLES)
SUMMARY_ALIGNMENT_MODULE = MOD_QC_ALIGNMENT
SUMMARY_ALIGNMENT_HEADERS = frozenset({"% Mapped", "% Properly Paired", "Mean Autosome Coverage", "Total Reads"})
SUMMARY_VARIANTS_MODULE = MOD_QC_VARIANTS
SUMMARY_VARIANTS_HEADERS = frozenset({"SNVs", "Insertions", "Deletions", "Ti/Tv", "Het/Hom SNV"})
CNV_METRICS_MODULE = MOD_QC_CNV
CNV_METRICS_HEADERS = frozenset(CUSTOM_TABLE_TITLES[CNV_METRICS_MODULE])
PEDIGREE_TABLE = "pedigree"  # not a qc_metric module: loaded into germline__qc_relatedness
# fixed table name (file stem) -> (target module, headers for the fallback), in lookup order
CUSTOM_TABLES: dict[str, tuple[str, frozenset[str]]] = {
    "qc-general-status": (GENERAL_STATUS_MODULE, GENERAL_STATUS_HEADERS),
    "qc-alignment-metrics": (SUMMARY_ALIGNMENT_MODULE, SUMMARY_ALIGNMENT_HEADERS),
    "qc-variant-calling-metrics": (SUMMARY_VARIANTS_MODULE, SUMMARY_VARIANTS_HEADERS),
    "qc-pedigree": (PEDIGREE_TABLE, PEDIGREE_HEADERS),
    "qc-cnv-metrics": (CNV_METRICS_MODULE, CNV_METRICS_HEADERS),
}
RANDOM_TABLE = re.compile(r"table-[A-Za-z0-9_-]+")  # fallback candidates
REQUIRED_TABLES = ("qc-general-status", "qc-pedigree")  # reported in skipped when absent
IGNORED_TABLES = {"qc-gene-coverage": "loaded from the gene coverage files"}

PAIR_SEPARATOR = "*"  # multiqc_somalier pair rows: "A*B"
SAMPLE_COLUMN = "Sample"


@dataclass(frozen=True)
class QcMetricRow:
    case_id: int
    seq_id: int
    task_id: int | None
    sample_name: str
    module: str
    metric: str
    value_double: float | None
    value_string: str | None
    # SOURCE_MULTIQC (this parser) or "qc_json" (parse_qc_json.py)
    source: str = "multiqc"


SOURCE_MULTIQC = "multiqc"


@dataclass(frozen=True)
class QcRelatednessRow:
    case_id: int
    seq_id_a: int
    seq_id_b: int
    sample_a: str
    sample_b: str
    expected_relatedness: float | None
    expected_relationship: str | None
    relatedness: float | None
    ibs0: float | None
    ibs2: float | None
    validation: str | None


@dataclass
class ParseResult:
    metrics: list[QcMetricRow] = field(default_factory=list)
    relatedness: list[QcRelatednessRow] = field(default_factory=list)
    multiqc_version: str | None = None
    unmapped_samples: set[str] = field(default_factory=set)  # sample names in the archive, absent from the mapping
    skipped: list[str] = field(default_factory=list)  # modules / tables / entries not loaded, with the reason
    # fixed table name -> how it was found: "file:<file name>", or "header:<file name>" (fallback); absent tables
    # are not listed
    table_lookup: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Table:
    """A tab-separated MultiQC file: header (first column = row key) and rows as {column: raw cell}."""

    name: str  # file name, e.g. "dragen_ploidy.txt"
    columns: list[str]
    rows: list[tuple[str, dict[str, str]]]  # (first cell, {other column: cell})


class MultiQCArchiveError(ValueError):
    pass


def _is_module_file(stem: str) -> bool:
    return stem in MODULE_FILES or any(p.fullmatch(stem) for p in MODULE_FILE_PATTERNS)


def _is_wanted_file(stem: str) -> bool:
    return (
        _is_module_file(stem) or stem in CUSTOM_TABLES or stem in IGNORED_TABLES or bool(RANDOM_TABLE.fullmatch(stem))
    )


def _read_member(zf: zipfile.ZipFile, info: zipfile.ZipInfo, limit: int) -> bytes:
    if info.file_size > limit:
        raise MultiQCArchiveError(f"{info.filename} too large ({info.file_size} bytes)")
    with zf.open(info) as f:
        raw = f.read(limit + 1)
    if len(raw) > limit:  # the declared size lied
        raise MultiQCArchiveError(f"{info.filename} too large")
    return raw


def _parse_tsv(name: str, text: str) -> Table:
    lines = [line.rstrip("\r") for line in text.split("\n")]
    lines = [line for line in lines if line.strip()]
    if not lines:
        return Table(name, [], [])
    columns = lines[0].split("\t")
    rows = []
    for n, line in enumerate(lines[1:], start=2):
        cells = line.split("\t")
        if len(cells) < len(columns):  # MultiQC may drop trailing empty cells
            cells += [""] * (len(columns) - len(cells))
        if len(cells) != len(columns):
            raise MultiQCArchiveError(f"{name} line {n}: {len(cells)} cells for {len(columns)} columns")
        rows.append((cells[0], dict(zip(columns[1:], cells[1:], strict=True))))
    return Table(name, columns, rows)


def read_multiqc_archive(archive: bytes) -> tuple[dict[str, Table], str | None, list[str]]:
    """({file stem: Table} for the wanted .txt files, multiqc_version or None, skipped), without extracting.

    Files are matched by base name at any depth; a wanted name present twice is an error."""
    try:
        zf = zipfile.ZipFile(io.BytesIO(archive))
    except zipfile.BadZipFile as e:
        raise MultiQCArchiveError(f"not a zip archive: {e}") from e
    tables: dict[str, Table] = {}
    skipped: list[str] = []
    version = None
    total = 0
    with zf:
        by_name: dict[str, zipfile.ZipInfo] = {}
        for info in zf.infolist():
            if info.is_dir():
                continue
            base = info.filename.rsplit("/", 1)[-1]
            wanted = base == MULTIQC_DATA_JSON or (base.endswith(".txt") and _is_wanted_file(base[: -len(".txt")]))
            if not wanted:
                continue
            if base in by_name:
                raise MultiQCArchiveError(f"{base} found twice in the archive")
            by_name[base] = info

        if MULTIQC_DATA_JSON in by_name:
            raw = _read_member(zf, by_name[MULTIQC_DATA_JSON], MAX_JSON_BYTES)
            try:
                data = json.loads(raw)
                v = data.get("config_version") if isinstance(data, dict) else None
                version = v if isinstance(v, str) else None
            except (ValueError, RecursionError) as e:
                skipped.append(f"{MULTIQC_DATA_JSON} (unreadable, no multiqc_version: {type(e).__name__})")

        for base, info in sorted(by_name.items()):
            if base == MULTIQC_DATA_JSON:
                continue
            total += info.file_size
            if total > MAX_TOTAL_TSV_BYTES:
                raise MultiQCArchiveError("tab-separated files too large in total")
            raw = _read_member(zf, info, MAX_TSV_BYTES)
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError:
                skipped.append(f"{base} (not UTF-8)")
                continue
            tables[base[: -len(".txt")]] = _parse_tsv(base, text)
    return tables, version, skipped


def split_value(value) -> tuple[float | None, str | None] | None:
    """(value_double, value_string) for a scalar, None for a non-scalar. Non-finite floats are kept as strings."""
    if value is None:
        return None, None
    if isinstance(value, bool):
        return None, str(value).lower()
    if isinstance(value, int | float):
        f = float(value)
        return (f, None) if math.isfinite(f) else (None, str(value))
    if isinstance(value, str):
        return None, value
    return None


def infer_cell(cell: str) -> float | str | None:
    """Typed value of a TSV cell: float when it parses as a finite number, else the string; None when empty.
    "True"/"False" (Python bools written by MultiQC) are lower-cased, like split_value does for JSON bools."""
    if cell == "":
        return None
    try:
        f = float(cell)
    except ValueError:
        return cell.lower() if cell in ("True", "False") else cell
    return f if math.isfinite(f) else cell


def _parse_nested_cell(cell: str) -> dict | None:
    """A dict-repr cell (e.g. dragen_trimmer_metrics "TRIMMER STATISTICS"), parsed safely; None if not one."""
    if not (cell.startswith("{") and cell.endswith("}")) or len(cell) > MAX_NESTED_CELL_CHARS:
        return None
    try:
        value = ast.literal_eval(cell)
    except (ValueError, SyntaxError, TypeError, MemoryError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _is_numeric_key(key) -> bool:
    try:
        float(key)
        return True
    except (TypeError, ValueError):
        return False


def _flatten_sample_metrics(values: dict) -> tuple[dict[str, object], list[str]]:
    """Scalar metrics of one sample. A nested section of scalars (e.g. dragen_trimmer_metrics "TRIMMER STATISTICS")
    is flattened under its inner keys (prefixed "<section> / " only on a name collision); histograms (all-numeric
    keys) and deeper structures are skipped."""
    out: dict[str, object] = {}
    skipped: list[str] = []
    nested: list[tuple[str, dict]] = []
    for key, value in values.items():
        if isinstance(value, dict):
            nested.append((key, value))
        elif split_value(value) is not None:
            out[key] = value
        else:
            skipped.append(f"{key} (non-scalar)")
    for section, inner in nested:
        if inner and all(_is_numeric_key(k) for k in inner):
            skipped.append(f"{section} (histogram)")
            continue
        for key, value in inner.items():
            if split_value(value) is None:
                skipped.append(f"{section} / {key} (non-scalar)")
                continue
            key = str(key)
            out[f"{section} / {key}" if key in out else key] = value
    return out, skipped


# DRAGEN vc / gvcf metrics: DRAGEN's "Insertions" / "Deletions" = (Hom) + (Het) + (Hap). MultiQC 1.35 overwrites them
# with (Hom) + (Het), dropping haploid calls (chrX/Y of a male), then derives "Indels" and the "Insertions pct" /
# "Deletions pct" / "Indels pct" (x / Total * 100) from them: multiqc/modules/dragen/vc_metrics.py, lines 413-430
# (https://github.com/MultiQC/MultiQC/blob/v1.35/multiqc/modules/dragen/vc_metrics.py#L413-L430). We keep DRAGEN's
# definition (as the QC JSON path does): restored from the (Hom)/(Het)/(Hap) columns the data file still has.
DRAGEN_VC_MODULES = frozenset({"dragen_gvcf_metrics", "dragen_vc_metrics"})
INDEL_TOTALS = ("Insertions", "Deletions")


def _num(values: dict, key: str) -> float | None:
    v = values.get(key)
    return float(v) if isinstance(v, int | float) and not isinstance(v, bool) else None


def restore_dragen_indel_totals(values: dict[str, object]) -> None:
    """In place: Insertions / Deletions = (Hom) + (Het) + (Hap) when the three are numeric (else MultiQC's value is
    left untouched), then Indels and the pct metrics recomputed from them, only for keys already present."""
    restored = False
    for total in INDEL_TOTALS:
        parts = [_num(values, f"{total} ({z})") for z in ("Hom", "Het", "Hap")]
        if total in values and all(p is not None for p in parts):
            values[total] = sum(parts)
            restored = True
    if not restored:
        return
    ins, dels = _num(values, "Insertions"), _num(values, "Deletions")
    if "Indels" in values and ins is not None and dels is not None:
        values["Indels"] = ins + dels
    total = _num(values, "Total")
    if total:
        for key in (*INDEL_TOTALS, "Indels"):
            v = _num(values, key)
            if f"{key} pct" in values and v is not None:
                values[f"{key} pct"] = v / total * 100.0


def _sample_values(row: dict[str, str]) -> tuple[dict[str, object], list[str]]:
    """{column: typed value} of a module row, empty cells left out; a dict-repr cell becomes a dict."""
    values: dict[str, object] = {}
    skipped: list[str] = []
    for column, cell in row.items():
        if cell.startswith("{"):
            nested = _parse_nested_cell(cell)
            if nested is None:
                skipped.append(f"{column} (unparseable nested value)")
            else:
                values[column] = nested
            continue
        value = infer_cell(cell)
        if value is not None:
            values[column] = value
    return values, skipped


def _report_unknown_titles(name: str, module: str, table: Table, result: ParseResult) -> None:
    """A column title absent from CUSTOM_TABLE_TITLES (e.g. renamed upstream): loaded raw, never normalised."""
    known = set(PEDIGREE_TITLES) if module == PEDIGREE_TABLE else set(CUSTOM_TABLE_TITLES[module])
    unknown = [c for c in table.columns[1:] if c not in known]
    if unknown:
        result.skipped.append(f"custom table '{name}' (unknown column titles {unknown}, not normalised)")


def _find_custom_tables(tables: dict[str, Table], result: ParseResult) -> dict[str, tuple[str, Table]]:
    """{fixed table name: (module, Table)} for the CUSTOM_TABLES present; records the lookup path in
    result.table_lookup. Only table-<n>.txt files are matched by headers, so a fixed-name file never is."""
    for name, reason in IGNORED_TABLES.items():
        if name in tables:
            result.skipped.append(f"custom table '{name}' ({reason})")
    found: dict[str, tuple[str, Table]] = {}
    for name, (module, headers) in CUSTOM_TABLES.items():
        if name in tables:
            table = tables[name]
            missing = headers - set(table.columns[1:])
            if missing:
                result.skipped.append(f"custom table '{name}' (missing columns {sorted(missing)}, loaded anyway)")
            _report_unknown_titles(name, module, table, result)
            found[name] = (module, table)
            result.table_lookup[name] = f"file:{table.name}"
    claimed: set[str] = set()
    for stem in sorted(s for s in tables if RANDOM_TABLE.fullmatch(s)):
        table = tables[stem]
        column_set = set(table.columns[1:])
        for name, (module, headers) in CUSTOM_TABLES.items():
            if name not in found and stem not in claimed and column_set >= headers:
                _report_unknown_titles(name, module, table, result)
                found[name] = (module, table)
                result.table_lookup[name] = f"header:{table.name}"
                claimed.add(stem)
                break
    return found


def parse_multiqc_tables(
    tables: dict[str, Table],
    sample_to_seq_id: dict[str, int],
    case_id: int,
    task_id: int | None = None,
    multiqc_version: str | None = None,
) -> ParseResult:
    result = ParseResult(multiqc_version=multiqc_version)

    def seq_of(sample: str) -> int | None:
        seq_id = sample_to_seq_id.get(sample)
        if seq_id is None:
            result.unmapped_samples.add(sample)
        return seq_id

    seen: set[tuple[int, str, str]] = set()

    def add_metric(seq_id: int, sample: str, module: str, metric: str, value) -> None:
        key = (seq_id, module, metric)
        if key in seen:  # PK (seq_id, module, metric): first wins, report the rest
            result.skipped.append(f"{module}.{sample}.{metric} (duplicate)")
            return
        seen.add(key)
        vd, vs = split_value(value)
        result.metrics.append(QcMetricRow(case_id, seq_id, task_id, sample, module, metric, vd, vs, SOURCE_MULTIQC))

    # 1. MultiQC module files, one row per sample.
    known = set(sample_to_seq_id)
    for module in sorted(m for m in tables if _is_module_file(m)):
        table = tables[module]
        if not table.columns or table.columns[0] != SAMPLE_COLUMN:
            result.skipped.append(f"{module} (first column is not '{SAMPLE_COLUMN}')")
            continue
        if not table.rows:
            result.skipped.append(f"{module} (empty)")
            continue
        sample_keys = [s for s, _ in table.rows if PAIR_SEPARATOR not in s]
        if not known.intersection(sample_keys):
            result.skipped.append(f"{module} (no mapped sample among {sorted(sample_keys)[:5]})")
            continue
        for sample, row in table.rows:
            if PAIR_SEPARATOR in sample:
                continue  # somalier pairs: relatedness table
            seq_id = seq_of(sample)
            if seq_id is None:
                continue
            values, skipped = _sample_values(row)
            metrics, flat_skipped = _flatten_sample_metrics(values)
            if module in DRAGEN_VC_MODULES:
                restore_dragen_indel_totals(metrics)
            result.skipped.extend(f"{module}.{sample}.{s}" for s in skipped + flat_skipped)
            for metric, value in metrics.items():
                add_metric(seq_id, sample, module, metric, value)

    # 2. Pipeline custom tables: by fixed name first, else by column headers.
    for _name, (module, table) in _find_custom_tables(tables, result).items():
        if module == PEDIGREE_TABLE:
            _parse_pedigree(table, case_id, seq_of, result)
            continue
        for sample, row in table.rows:
            seq_id = seq_of(sample)
            if seq_id is None:
                continue
            for metric, cell in row.items():
                value = infer_cell(cell)
                if value is not None:
                    add_metric(seq_id, sample, module, metric, value)
    for name in REQUIRED_TABLES:
        if name not in result.table_lookup:
            result.skipped.append(f"custom table '{name}' not found")
    return result


def _parse_pedigree(table: Table, case_id: int, seq_of, result: ParseResult) -> None:
    """The first column is a label ("A | B [0]"): the pair comes from the Sample A / Sample B columns."""

    def num(row, column):
        value = infer_cell(row.get(column, ""))
        return value if isinstance(value, float) else None

    def txt(row, column):
        cell = row.get(column, "")
        return cell or None

    for label, row in table.rows:
        sample_a, sample_b = txt(row, "Sample A"), txt(row, "Sample B")
        if not sample_a or not sample_b:
            result.skipped.append(f"pedigree row {label!r} (missing sample)")
            continue
        seq_a, seq_b = seq_of(sample_a), seq_of(sample_b)
        if seq_a is None or seq_b is None:
            continue
        result.relatedness.append(
            QcRelatednessRow(
                case_id=case_id,
                seq_id_a=seq_a,
                seq_id_b=seq_b,
                sample_a=sample_a,
                sample_b=sample_b,
                expected_relatedness=num(row, "Expected Relatedness"),
                expected_relationship=txt(row, "Expected Relationship"),
                relatedness=num(row, "Relatedness"),
                ibs0=num(row, "IBS0"),
                ibs2=num(row, "IBS2"),
                validation=txt(row, "Validation"),
            )
        )


def parse_multiqc_archive(
    archive: bytes, sample_to_seq_id: dict[str, int], case_id: int, task_id: int | None = None
) -> ParseResult:
    tables, version, skipped = read_multiqc_archive(archive)
    if not tables:
        raise MultiQCArchiveError("no MultiQC module file nor QC pipeline table in the archive")
    result = parse_multiqc_tables(tables, sample_to_seq_id, case_id, task_id, version)
    result.skipped[:0] = skipped
    return result


# ---------------------------------------------------------------- CLI (POC only)


def _parse_mapping(text: str) -> dict[str, int]:
    out = {}
    for pair in text.split(","):
        sample, seq_id = pair.split("=", 1)
        out[sample.strip()] = int(seq_id)
    return out


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--archive", default="/Users/jecos/Downloads/CA1225_multiqc_report_data.zip")
    p.add_argument("--mapping", default="NA12878=900001,NA12891=900003,NA12892=900002", help="sample=seq_id,...")
    p.add_argument("--case-id", type=int, default=900001)
    p.add_argument("--task-id", type=int, default=None)
    p.add_argument("--out-dir", required=True)
    args = p.parse_args(argv)

    with open(args.archive, "rb") as f:
        result = parse_multiqc_archive(f.read(), _parse_mapping(args.mapping), args.case_id, args.task_id)

    for name, rows in (("qc_metric", result.metrics), ("qc_relatedness", result.relatedness)):
        with open(f"{args.out_dir}/{name}.json", "w") as f:
            json.dump([asdict(r) for r in rows], f)
    print(f"MultiQC {result.multiqc_version}: {len(result.metrics)} metric rows, {len(result.relatedness)} pairs")
    if result.unmapped_samples:
        print(f"WARNING samples not in mapping (skipped): {sorted(result.unmapped_samples)}", file=sys.stderr)
    # one line per (module, reason), e.g. "dragen_trimmer_metrics (unparseable nested value) x3"
    summary: dict[str, int] = {}
    for s in result.skipped:
        key = f"{s.split('.', 1)[0]} {s.rsplit(' ', 1)[-1]}" if "." in s.split(" ", 1)[0] else s
        summary[key] = summary.get(key, 0) + 1
    for key, n in sorted(summary.items()):
        print(f"skipped: {key} x{n}")
    for name, how in result.table_lookup.items():
        print(f"custom table {name}: found by {how}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
