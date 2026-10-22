"""POC: parse a per-sample DRAGEN "QC JSON" (``<sample>.QC_report.json``, old QLIN cases) into qc_metric rows.

Same raw rows as parse_multiqc.py (``QcMetricRow``, ``source = "qc_json"``) and the **same module / metric names
MultiQC writes** for the same DRAGEN files, so normalize_qc_metrics.py reads both sources alike. Pure: bytes + mapping
-> rows, no DB code. The file is untrusted data: size-guarded, parsed with json only.

Structure: ``SamplesQC[]`` = one object per sample, ``SampleLabo`` (sample name) + one dict per DRAGEN/Picard file.
The top-level ``SequencingQC`` (run info) is not loaded: the run fields come from the clinical sequencing_experiment.

Normalisation to MultiQC 1.35 (multiqc/modules/dragen, picard):
- module names: GROUP_MODULES;
- coverage metrics (coverage_metrics.py make_consistent_metric): runs of whitespace collapsed, and the spaces of the
  "PCT of ... with coverage [  15x: inf)" bracket removed -> "[15x:inf)";
- time metrics: MultiQC stores the CSV's seconds column (2 decimals); the JSON has "HH:MM:SS.mmm" -> seconds,
  rounded half-up to 2 decimals;
- gVCF "Insertions" / "Deletions": DRAGEN's values kept, (Hom) + (Het) + (Hap). MultiQC overwrites them with
  (Hom) + (Het); parse_multiqc.py restores DRAGEN's (restore_dragen_indel_totals), so both sources agree. The
  MultiQC-derived "Indels" and pct metrics are not derived here (the normalisation reads neither);
- mapping "Number of duplicate marked reads pct": a CSV percentage column MultiQC keeps, absent from the JSON. Derived
  as round(Number of duplicate marked reads / Total input reads * 100, 2), DRAGEN's own formula (checked against
  a real mapping_metrics.csv). Only the pct keys the normalisation reads are derived;
- Picard CollectHsMetrics: values unchanged (PCT_* are fractions 0-1, like the MultiQC data file);
- other keys unchanged. "NA", "inf" and other non-numeric values are kept as value_string, like the MultiQC path.
Kept although MultiQC drops it: mapping "Number of unique reads (excl. duplicate marked reads)" (the normalisation
reads it first, its fallback derives the same value).
"""

from __future__ import annotations

import json
import re
from decimal import ROUND_HALF_UP, Decimal

from parse_multiqc import ParseResult, QcMetricRow, infer_cell, split_value

SOURCE_QC_JSON = "qc_json"
MAX_QC_JSON_BYTES = 16 * 1024 * 1024  # a real file is ~17 KB

SAMPLES_KEY = "SamplesQC"
SAMPLE_NAME_KEY = "SampleLabo"
IGNORED_TOP_LEVEL = {"SequencingQC": "run info, taken from the clinical sequencing_experiment"}

# JSON group -> MultiQC module (data file stem). DRAGEN_capture_coverage_metrics is the <sample>.capture_coverage
# _metrics.csv (= qc-coverage-region-1 on QLIN WES), one of the normalisation's WES coverage candidates.
GROUP_MODULES = {
    "DRAGEN_mapping_metrics": "dragen_map_metrics",
    "DRAGEN_wgs_coverage_metrics": "dragen_wgs_cov_metrics",
    "DRAGEN_capture_coverage_metrics": "dragen_capture_coverage_metrics",
    "DRAGEN_gvcf_metrics": "dragen_gvcf_metrics",
    "DRAGEN_ploidy_estimation_metrics": "dragen_ploidy",
    "DRAGEN_time_metrics": "dragen_time_metrics",
    # MultiQC (<= 1.35) has no DRAGEN CNV parser: the normalisation's fallback module name
    "DRAGEN_cnv_metrics": "dragen_cnv_metrics",
    "Picard_CollectHsMetrics": "multiqc_picard_HsMetrics",
}
COVERAGE_MODULES = frozenset({"dragen_wgs_cov_metrics", "dragen_capture_coverage_metrics"})
TIME_MODULE = "dragen_time_metrics"
MAP_MODULE = "dragen_map_metrics"

PCT_RGX = re.compile(r"^(PCT of .+ with coverage )(.+)", re.IGNORECASE)
TIME_RGX = re.compile(r"^(\d+):([0-5]\d):([0-5]\d(?:\.\d+)?)$")

# (derived pct key, numerator, denominator), DRAGEN mapping_metrics.csv percentage column
MAP_PCT_KEYS = (("Number of duplicate marked reads pct", "Number of duplicate marked reads", "Total input reads"),)


class QcJsonError(ValueError):
    pass


def normalise_coverage_key(key: str) -> str:
    """MultiQC's make_consistent_metric: collapse whitespace, strip the spaces of the PCT bracket."""
    key = re.sub(r"\s+", " ", key).strip()
    m = PCT_RGX.search(key)
    return m.group(1) + m.group(2).replace(" ", "") if m else key


def time_to_seconds(value: str) -> float | None:
    """'HH:MM:SS.mmm' -> seconds rounded half-up to 2 decimals (DRAGEN's CSV column), None if not a duration."""
    m = TIME_RGX.match(value.strip())
    if not m:
        return None
    h, mi, s = m.groups()
    seconds = Decimal(h) * 3600 + Decimal(mi) * 60 + Decimal(s)
    return float(seconds.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _number(values: dict, key: str) -> float | None:
    v = values.get(key)
    return float(v) if isinstance(v, int | float) and not isinstance(v, bool) else None


NON_SCALAR = object()


def _scalar(value):
    """A JSON scalar typed as the MultiQC path does (numeric strings -> float, "" -> None), NON_SCALAR otherwise."""
    if isinstance(value, str):
        return infer_cell(value)
    return value if split_value(value) is not None else NON_SCALAR


def normalise_group(module: str, values: dict) -> tuple[dict[str, object], list[str]]:
    """{MultiQC metric: value} of one JSON group, and what was skipped."""
    out: dict[str, object] = {}
    skipped: list[str] = []
    for key, raw in values.items():
        if not isinstance(key, str):
            continue
        value = _scalar(raw)
        if value is NON_SCALAR:
            skipped.append(f"{key} (non-scalar)")
            continue
        if value is None:
            continue
        if module in COVERAGE_MODULES:
            key = normalise_coverage_key(key)
        if module == TIME_MODULE and isinstance(value, str):
            seconds = time_to_seconds(value)
            if seconds is None:
                skipped.append(f"{key} (not a HH:MM:SS duration)")
                continue
            value = seconds
        if key in out:
            skipped.append(f"{key} (duplicate after normalisation)")
            continue
        out[key] = value

    if module == MAP_MODULE:
        for key, num, den in MAP_PCT_KEYS:
            n, d = _number(out, num), _number(out, den)
            if key not in out and n is not None and d:
                out[key] = round(n / d * 100, 2)
    return out, skipped


def parse_qc_json(
    data: bytes,
    sample_to_seq_id: dict[str, int],
    case_id: int,
    task_id: int | None = None,
    expected_sample: str | None = None,
) -> ParseResult:
    """Rows of one QC JSON file. expected_sample: when given, every SampleLabo must equal it (guards against loading
    the wrong file onto a sequencing)."""
    if len(data) > MAX_QC_JSON_BYTES:
        raise QcJsonError(f"QC JSON too large ({len(data)} bytes)")
    try:
        doc = json.loads(data)
    except (ValueError, RecursionError) as e:
        raise QcJsonError(f"not a JSON document: {type(e).__name__}") from e
    if not isinstance(doc, dict) or not isinstance(doc.get(SAMPLES_KEY), list):
        raise QcJsonError(f"no '{SAMPLES_KEY}' list")

    result = ParseResult()
    for key in doc:
        if key in IGNORED_TOP_LEVEL:
            result.skipped.append(f"{key} ({IGNORED_TOP_LEVEL[key]})")
        elif key != SAMPLES_KEY:
            result.skipped.append(f"{key} (unknown top-level key)")

    seen: set[tuple[int, str, str]] = set()
    for n, sample_qc in enumerate(doc[SAMPLES_KEY]):
        sample = sample_qc.get(SAMPLE_NAME_KEY) if isinstance(sample_qc, dict) else None
        if not isinstance(sample, str) or not sample:
            result.skipped.append(f"{SAMPLES_KEY}[{n}] (no {SAMPLE_NAME_KEY})")
            continue
        if expected_sample is not None and sample != expected_sample:
            raise QcJsonError(f"{SAMPLE_NAME_KEY} is {sample!r}, expected {expected_sample!r}")
        seq_id = sample_to_seq_id.get(sample)
        if seq_id is None:
            result.unmapped_samples.add(sample)
            continue
        for group, values in sample_qc.items():
            if group == SAMPLE_NAME_KEY:
                continue
            module = GROUP_MODULES.get(group)
            if module is None or not isinstance(values, dict):
                result.skipped.append(f"{group} ({'unknown group' if module is None else 'not an object'})")
                continue
            metrics, skipped = normalise_group(module, values)
            result.skipped.extend(f"{module}.{sample}.{s}" for s in skipped)
            for metric, value in metrics.items():
                key = (seq_id, module, metric)
                if key in seen:
                    result.skipped.append(f"{module}.{sample}.{metric} (duplicate)")
                    continue
                seen.add(key)
                vd, vs = split_value(value)
                result.metrics.append(
                    QcMetricRow(case_id, seq_id, task_id, sample, module, metric, vd, vs, SOURCE_QC_JSON)
                )
    return result


def merge_metrics(qc_json: list[QcMetricRow], multiqc: list[QcMetricRow]) -> list[QcMetricRow]:
    """QC JSON first, MultiQC second: on the same (seq_id, module, metric) the JSON row wins, MultiQC fills the rest.

    Both sources of a sequencing must carry the same task_id (the canonical rows carry one task_id per sequencing):
    raises otherwise."""
    task_of: dict[int, int | None] = {}
    for r in qc_json + multiqc:
        if task_of.setdefault(r.seq_id, r.task_id) != r.task_id:
            raise ValueError(f"seq {r.seq_id}: rows with task_id {task_of[r.seq_id]} and {r.task_id}")
    taken = {(r.seq_id, r.module, r.metric) for r in qc_json}
    return list(qc_json) + [r for r in multiqc if (r.seq_id, r.module, r.metric) not in taken]
