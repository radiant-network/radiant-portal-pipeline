"""Read the per-sample `metrics.json` of the quality-control-pipeline into flat rows, as the file names them."""

import json
import math
from dataclasses import dataclass

SUPPORTED_MAJOR = "1"
RAW_GROUPS = ("qc_metrics", "dragen_metrics", "picard_metrics")
PEDIGREE = "pedigree"
# The column sizes of `raw_qc_metric`: one longer value would fail the whole insert.
MAX_SECTION, MAX_METRIC, MAX_TEXT = 128, 512, 1024


class QcMetricsFileError(Exception):
    """A file that cannot be loaded: unreadable, not JSON, or not a supported `schema_version`."""


@dataclass(frozen=True)
class RawMetric:
    section: str
    metric: str
    number: float | None
    text: str | None


@dataclass(frozen=True)
class MetricsFile:
    aliquot: str
    metrics: list[RawMetric]
    relatedness: list[dict]


def finite_number(value) -> float | None:
    """A JSON number as a float; None for anything else, `NaN` and `Infinity` included (`json.loads` accepts them)."""
    if isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value):
        return float(value)
    return None


def _value(value) -> tuple[float | None, str | None]:
    if value is None:
        return None, None
    if (number := finite_number(value)) is not None:
        return number, None
    if isinstance(value, bool):
        return None, str(value).lower()
    return None, value if isinstance(value, str) else json.dumps(value)


def _raw(section: str, metric: str, value) -> RawMetric:
    raw = RawMetric(section, metric, *_value(value))
    if len(section) > MAX_SECTION or len(metric) > MAX_METRIC or len(raw.text or "") > MAX_TEXT:
        raise QcMetricsFileError(f"`{section}`.`{metric[:100]}`: a name or value is longer than its column")
    return raw


def _object(doc: dict, key: str) -> dict:
    value = doc.get(key)
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise QcMetricsFileError(f"`{key}` is not an object")
    return value


def parse_metrics_json(content: bytes) -> MetricsFile:
    try:
        doc = json.loads(content)
    except (ValueError, UnicodeDecodeError) as e:
        raise QcMetricsFileError(f"not a JSON file: {e}") from e
    if not isinstance(doc, dict):
        raise QcMetricsFileError("not a JSON object")

    version = doc.get("schema_version")
    if not isinstance(version, str) or version.split(".")[0] != SUPPORTED_MAJOR:
        raise QcMetricsFileError(f"schema_version {version!r} is not supported, expected {SUPPORTED_MAJOR}.x")
    aliquot = _object(doc, "biosample").get("id")
    if not isinstance(aliquot, str) or not aliquot:
        raise QcMetricsFileError("no biosample.id")

    metrics = []
    for group in RAW_GROUPS:
        sections = _object(doc, group)
        for name in sections:
            for metric, value in _object(sections, name).items():
                metrics.append(_raw(f"{group}.{name}", metric, value))

    pedigree = _object(doc, PEDIGREE)
    metrics += [_raw(PEDIGREE, k, v) for k, v in pedigree.items() if k != "relatedness"]
    relatedness = pedigree.get("relatedness") or []
    if not isinstance(relatedness, list) or not all(isinstance(p, dict) for p in relatedness):
        raise QcMetricsFileError("`pedigree.relatedness` is not a list of objects")
    return MetricsFile(aliquot, metrics, relatedness)
