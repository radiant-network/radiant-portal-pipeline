"""POC: normalise the raw QC metrics of a case (``germline__qc_metric_raw`` rows) into canonical keys
(``germline__qc_metric``), the only thing the portal backend reads.

Pure: raw rows + experimental strategy per sequencing -> canonical rows, no I/O. Port of the portal backend's former
raw-name mapping (``backend/internal/types/sequencing_quality_mapping.go``, POC branch poc/gene-coverage), with the
same rules:

- strategy per sequencing: the clinical ``experimental_strategy_code`` (wgs; wxs / wes / targeted_dna -> wxs), else
  wxs when the sequencing has a WES coverage module, else wgs. Written as the technical key ``strategy``;
- candidate (module, metric) sources per key, first non-null value wins; the coverage module depends on the strategy
  (WGS: genome, ``dragen_wgs_cov_metrics``; WES: QC coverage region 1, then capture, then target bed);
- the two spellings of the DRAGEN coverage bracket (``[15x:inf)`` as MultiQC writes it, ``[  15x: inf)`` as DRAGEN);
- enrichment (WES only, not computed for wgs): Picard CollectHsMetrics first, DRAGEN QC-region fallback per key;
- derived values: unique reads = total - duplicates, % bases / reads on target, % off bait, % zero-coverage targets,
  passing CNVs = passing amplifications + passing deletions (null when an input is missing or a denominator is 0);
- display units: percentages on 0-100 (Picard PCT_* and ZERO_CVG_TARGETS_PCT, DRAGEN contamination: x 100);
- "NA"-like strings -> no value; a non-numeric (or non-finite, e.g. "inf") value of a numeric key -> value_text.

The QC pipeline's custom tables only expose column titles: CUSTOM_TABLE_TITLES maps each title to a canonical key
(or None: not displayed). A title the table does not know is reported by the parser (parse_multiqc.py).

One row per (seq_id, key) with a value; a key without value has no row (the backend reads missing as null).
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Protocol


class RawRow(Protocol):  # parse_multiqc.QcMetricRow (not imported: parse_multiqc imports this module)
    case_id: int
    seq_id: int
    task_id: int | None
    module: str
    metric: str
    value_double: float | None
    value_string: str | None
    source: str


# ---------------------------------------------------------------- canonical keys (= the API metric keys)

STRATEGY_KEY = "strategy"  # technical key: value_text wgs | wxs, the strategy the values were normalised for
STRATEGY_WGS = "wgs"
STRATEGY_WXS = "wxs"

# value provenance (column source): the tool that computed the value
SOURCE_DRAGEN = "dragen"
SOURCE_PICARD = "picard"
SOURCE_QC_PIPELINE = "qc_pipeline"  # the QC pipeline's custom MultiQC tables (qc-*.txt)

# ---------------------------------------------------------------- raw modules

MOD_MAP = "dragen_map_metrics"
MOD_WGS_COV = "dragen_wgs_cov_metrics"
MOD_QC_REGION = "dragen_qc_region_1_coverage_metrics"
MOD_CAPTURE = "dragen_capture_coverage_metrics"  # <sample>.capture_coverage_metrics.csv (QLIN WES QC coverage region)
MOD_TARGET = "dragen_target_bed_coverage_metrics"
MOD_PLOIDY = "dragen_ploidy"
MOD_GVCF = "dragen_gvcf_metrics"
MOD_VC = "dragen_vc_metrics"
MOD_CNV = "dragen_cnv_metrics"  # QC JSON path (DRAGEN_cnv_metrics); MultiQC <= 1.35 has no DRAGEN CNV parser
MOD_GC_TABLE = "dragen-gc-metrics-summary-table"  # MultiQC <= 1.35 writes only the summary table export
MOD_GC = "dragen_gc_metrics"
MOD_PICARD_HS = "multiqc_picard_HsMetrics"  # unchanged Picard values: PCT_* and ZERO_CVG_TARGETS_PCT are fractions

# QC pipeline custom tables (parse_multiqc.CUSTOM_TABLES): raw module = these names, raw metric = the column title
MOD_QC_GENERAL_STATUS = "qc_general_status"
MOD_QC_ALIGNMENT = "qc_summary_alignment"
MOD_QC_VARIANTS = "qc_summary_variants"
MOD_QC_CNV = "qc_cnv_metrics"

# Column titles of the QC pipeline's custom tables (modules/local/multiqc_python/resources/usr/bin/multiqc_report.py,
# quality-control-pipeline 4da44c6: add_general_status_section, GA4GH_ALIGNMENT_HEADERS, GA4GH_VARIANT_HEADERS,
# CNV_HEADERS; the pedigree table goes to germline__qc_relatedness) -> canonical key, None when not displayed. The
# alignment / variant / status values (samtools, Picard, bcftools, VerifyBamID2, pass/fail flags) are not the DRAGEN
# quantities the panels show: not mapped. Pinned by test_custom_table_titles_pinned: a title rename upstream must
# fail the tests and be reported at load time (unknown title), never be silently dropped.
CUSTOM_TABLE_TITLES: dict[str, dict[str, str | None]] = {
    MOD_QC_GENERAL_STATUS: {
        "Aln Quality": None,
        "Coverage": None,
        "Contamination": None,
        "Sex Check": None,
        "Pedigree Validation": None,
        "Mean Coverage": None,
    },
    MOD_QC_ALIGNMENT: {
        "Yield ≥Q30 (bp)": None,
        "% Mapped": None,
        "% Properly Paired": None,
        "Mean Insert Size": None,
        "Insert Size SD": None,
        "Mean Autosome Coverage": None,
        "% Autosomes ≥15X": None,
        "Coverage Uniformity (MAD)": None,
        "Cross-contamination": None,
        "Total Reads": None,
        "Mapped Reads": None,
        "Duplicate Reads": None,
    },
    MOD_QC_VARIANTS: {
        "SNVs": None,
        "Het SNVs": None,
        "Hom SNVs": None,
        "Insertions": None,
        "Deletions": None,
        "Het Indels": None,
        "Hom Indels": None,
        "Ti/Tv": None,
        "Ins/Del": None,
        "Het/Hom SNV": None,
        "Het/Hom Indel": None,
    },
    # DRAGEN CNV SUMMARY relayed by the pipeline (BIOINFO-243, "na" when absent): first candidate of the CNV keys
    MOD_QC_CNV: {
        "Passing Amplifications": "cnv_passing_amplifications",
        "Passing Deletions": "cnv_passing_deletions",
        "Amplifications": "cnv_amplifications",
        "Deletions": "cnv_deletions",
        "Segments": "cnv_segments",
        "Coverage MAD": "cnv_coverage_mad",
    },
}
PEDIGREE_TITLES = (
    "Sample A",
    "Sample B",
    "Expected Relatedness",
    "Expected Relationship",
    "Relatedness",
    "IBS0",
    "IBS2",
    "Validation",
)

# Coverage modules per strategy, in preference order, with the region wording DRAGEN uses in their metric names.
COVERAGE_MODULES: dict[str, tuple[tuple[str, str], ...]] = {
    STRATEGY_WGS: ((MOD_WGS_COV, "genome"),),
    STRATEGY_WXS: (
        (MOD_QC_REGION, "QC coverage region"),
        (MOD_CAPTURE, "QC coverage region"),
        (MOD_TARGET, "target region"),
    ),
}


@dataclass(frozen=True)
class QcCanonicalRow:
    case_id: int
    seq_id: int
    task_id: int | None
    key: str
    value_number: float | None
    value_text: str | None
    source: str | None  # dragen | picard | qc_pipeline (None on the strategy row)
    origin: (
        str | None
    )  # raw source the value was read from: multiqc | qc_json ("multiqc,qc_json" when derived from both)


@dataclass(frozen=True)
class Value:
    number: float | None
    text: str | None
    source: str
    origin: str


Values = dict[tuple[str, str], RawRow]  # (module, metric) -> raw row, of one sequencing
Sources = Callable[[str], list[tuple[str, str]]]  # strategy -> candidate (module, metric)
Derive = Callable[[Values], Value | None]


# ---------------------------------------------------------------- raw values

NA_STRINGS = frozenset({"", "na", "n/a", "nan", "none", "null"})


def is_na_string(s: str) -> bool:
    return s.strip().lower() in NA_STRINGS


def raw_number(r: RawRow) -> tuple[float | None, str | None]:
    """(number, None) for a finite value_double or a numeric value_string, (None, text) for another text, (None, None)
    for no value / an NA-like string. A non-finite number ("inf") is kept as text (JSON has no infinity)."""
    if r.value_double is not None and math.isfinite(r.value_double):
        return r.value_double, None
    s = r.value_string
    if s is None or is_na_string(s):
        return None, None
    try:
        n = float(s.strip()) if "_" not in s else None
    except ValueError:
        n = None
    if n is not None and math.isfinite(n):
        return n, None
    return None, s


def format_float(x: float) -> str:
    """Go's strconv.FormatFloat(x, 'f', -1, 64): shortest round-trip digits, no exponent."""
    s = format(Decimal(repr(x)), "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


def raw_text(r: RawRow) -> str | None:
    if r.value_string is not None:
        return None if is_na_string(r.value_string) else r.value_string
    if r.value_double is not None:
        return format_float(r.value_double)
    return None


def tool_of(module: str) -> str:
    if module == MOD_PICARD_HS:
        return SOURCE_PICARD
    if module in CUSTOM_TABLE_TITLES:
        return SOURCE_QC_PIPELINE
    return SOURCE_DRAGEN


def _origin(*values: Value) -> str:
    return ",".join(sorted({o for v in values for o in v.origin.split(",")}))


def number_at(v: Values, module: str, metric: str) -> Value | None:
    r = v.get((module, metric))
    if r is None:
        return None
    n, _ = raw_number(r)
    return None if n is None else Value(n, None, tool_of(module), r.source)


# ---------------------------------------------------------------- sources


def fixed(*sources: tuple[str, str]) -> Sources:
    return lambda _strategy: list(sources)


def src(module: str, *metrics: str) -> list[tuple[str, str]]:
    return [(module, m) for m in metrics]


def cov(prefix: str) -> Sources:
    """Coverage metric whose name ends with "over <region>"."""
    return lambda strategy: [(m, f"{prefix} over {region}") for m, region in COVERAGE_MODULES[strategy]]


def cov_pct(depth: int) -> Sources:
    """ "PCT of <region> with coverage [Nx:inf)": MultiQC's spelling, then DRAGEN's ("[  15x: inf)")."""
    d = str(depth)
    pad = " " * max(0, 4 - len(d))
    return lambda strategy: [
        s
        for m, region in COVERAGE_MODULES[strategy]
        for s in (
            (m, f"PCT of {region} with coverage [{d}x:inf)"),
            (m, f"PCT of {region} with coverage [{pad}{d}x: inf)"),
        )
    ]


def wxs_only(sources: Sources) -> Sources:
    return lambda _strategy: sources(STRATEGY_WXS)


def custom_table_sources(key: str) -> list[tuple[str, str]]:
    """The (custom table, title) sources of a key, from CUSTOM_TABLE_TITLES."""
    return [
        (module, title) for module, titles in CUSTOM_TABLE_TITLES.items() for title, k in titles.items() if k == key
    ]


def cnv(key: str, dragen_metric: str) -> Sources:
    """QC pipeline CNV table first (by title), then the DRAGEN CNV metrics (QC JSON)."""
    return fixed(*custom_table_sources(key), (MOD_CNV, dragen_metric))


def first_number(sources: Sources, strategy: str = STRATEGY_WGS) -> Derive:
    def derive(v: Values) -> Value | None:
        for module, metric in sources(strategy):
            n = number_at(v, module, metric)
            if n is not None:
                return n
        return None

    return derive


def sum_of(a: Derive, b: Derive) -> Derive:
    def derive(v: Values) -> Value | None:
        x, y = a(v), b(v)
        if x is None or y is None:
            return None
        return Value(x.number + y.number, None, x.source, _origin(x, y))

    return derive


def wxs_ratio_pct(num: str, den: str) -> Derive:
    """num / den * 100 from the first WES coverage module that has both; null when den is 0. DRAGEN names these
    metrics "... in QC coverage region" whatever the module."""

    def derive(v: Values) -> Value | None:
        for module, _ in COVERAGE_MODULES[STRATEGY_WXS]:
            n, d = number_at(v, module, num), number_at(v, module, den)
            if n is None or d is None:
                continue
            if d.number == 0:
                return None
            return Value(n.number / d.number * 100, None, n.source, _origin(n, d))
        return None

    return derive


def complement_pct(a: Derive) -> Derive:
    def derive(v: Values) -> Value | None:
        x = a(v)
        return None if x is None else Value(100 - x.number, None, x.source, x.origin)

    return derive


def unique_reads(v: Values) -> Value | None:
    t, d = number_at(v, MOD_MAP, "Total input reads"), number_at(v, MOD_MAP, "Number of duplicate marked reads")
    if t is None or d is None:
        return None
    return Value(t.number - d.number, None, t.source, _origin(t, d))


pct_bases_on_target = wxs_ratio_pct("Aligned bases in QC coverage region", "Aligned bases")


# ---------------------------------------------------------------- canonical metrics


@dataclass(frozen=True)
class Metric:
    key: str
    sources: Sources = fixed()
    text: bool = False  # text value (ploidy): numbers are formatted
    scale: float = 1.0  # applied to numeric values (fraction -> pct)
    derive: Derive | None = None  # when no source has a value
    picard: str | None = None  # Picard HsMetrics column tried first (sources / derive are then the DRAGEN fallback)
    picard_scale: float = 1.0
    wxs_only: bool = False  # not computed for another strategy (enrichment: no capture region on WGS)


def _vc(metric: str) -> Sources:
    """gVCF metrics first; the VC metrics have the counts too but Callability as "NA"."""
    return fixed(*src(MOD_GVCF, metric), *src(MOD_VC, metric))


_ENRICHMENT = [
    Metric("mean_target_coverage", wxs_only(cov("Average alignment coverage")), picard="MEAN_TARGET_COVERAGE"),
    Metric("median_target_coverage", wxs_only(cov("Median autosomal coverage")), picard="MEDIAN_TARGET_COVERAGE"),
    Metric("fold_80_base_penalty", picard="FOLD_80_BASE_PENALTY"),
    Metric("fold_enrichment", picard="FOLD_ENRICHMENT"),
    Metric("pct_selected_bases", picard="PCT_SELECTED_BASES", picard_scale=100, derive=pct_bases_on_target),
    Metric("pct_off_bait", picard="PCT_OFF_BAIT", picard_scale=100, derive=complement_pct(pct_bases_on_target)),
    Metric(
        "zero_cvg_targets_pct",
        picard="ZERO_CVG_TARGETS_PCT",
        picard_scale=100,
        derive=complement_pct(first_number(cov_pct(1), STRATEGY_WXS)),
    ),
    # Picard AT/GC_DROPOUT are already percentage points (not scaled)
    Metric("at_dropout", fixed(*src(MOD_GC_TABLE, "AT Dropout"), *src(MOD_GC, "AT Dropout")), picard="AT_DROPOUT"),
    Metric("gc_dropout", fixed(*src(MOD_GC_TABLE, "GC Dropout"), *src(MOD_GC, "GC Dropout")), picard="GC_DROPOUT"),
    # DRAGEN only: reads (not bases) in the QC coverage region
    Metric("pct_reads_on_target", derive=wxs_ratio_pct("Aligned reads in QC coverage region", "Aligned reads")),
]

METRICS: list[Metric] = [
    # alignment
    Metric("total_input_reads", fixed(*src(MOD_MAP, "Total input reads"))),
    Metric("mapped_reads", fixed(*src(MOD_MAP, "Mapped reads"))),
    Metric(
        "unique_reads",
        fixed(*src(MOD_MAP, "Number of unique reads (excl. duplicate marked reads)")),
        derive=unique_reads,
    ),
    Metric("properly_paired_reads", fixed(*src(MOD_MAP, "Properly paired reads"))),
    Metric("contamination", fixed(*src(MOD_MAP, "Estimated sample contamination")), scale=100),  # DRAGEN fraction
    Metric("estimated_read_length", fixed(*src(MOD_MAP, "Estimated read length"))),
    Metric("insert_length_median", fixed(*src(MOD_MAP, "Insert length: median"))),
    Metric("reads_mapq_40", fixed(*src(MOD_MAP, "Reads with MAPQ [40:inf)"))),
    Metric("duplicates_pct", fixed(*src(MOD_MAP, "Number of duplicate marked reads pct"))),
    # coverage
    Metric("mean_coverage", cov("Average alignment coverage")),
    Metric("autosomal_mean_coverage", cov("Average autosomal coverage")),
    Metric("autosomal_median_coverage", cov("Median autosomal coverage")),
    Metric("mean_median_ratio", cov("Mean/Median autosomal coverage ratio")),
    Metric("coverage_15x", cov_pct(15)),
    Metric("coverage_20x", cov_pct(20)),
    Metric("coverage_50x", cov_pct(50)),
    Metric("coverage_100x", cov_pct(100)),
    Metric("uniformity_02", cov("Uniformity of coverage (PCT > 0.2*mean)")),
    Metric("uniformity_04", cov("Uniformity of coverage (PCT > 0.4*mean)")),
    # enrichment (WES)
    *(replace(m, wxs_only=True) for m in _ENRICHMENT),
    # sex
    Metric("ploidy_estimation", fixed(*src(MOD_PLOIDY, "Ploidy estimation")), text=True),
    Metric("x_autosomal_ratio", fixed(*src(MOD_PLOIDY, "X / Autosomal ratio"))),
    Metric("y_autosomal_ratio", fixed(*src(MOD_PLOIDY, "Y / Autosomal ratio"))),
    Metric("median_chrx_coverage", cov("Median chr X coverage (ignore 0x regions)")),
    Metric("median_chry_coverage", cov("Median chr Y coverage (ignore 0x regions)")),
    # variants
    Metric("total", _vc("Total")),
    Metric("snps", _vc("SNPs")),
    Metric("ti_tv_ratio", _vc("Ti/Tv ratio")),
    Metric("het_hom_ratio", _vc("Het/Hom ratio")),
    Metric("insertions", _vc("Insertions")),
    Metric("deletions", _vc("Deletions")),
    Metric("callability", _vc("Percent Callability")),
    Metric("autosome_callability", _vc("Percent Autosome Callability")),
    # cnv (prefixed: "deletions" is a variants key)
    Metric("cnv_passing_amplifications", cnv("cnv_passing_amplifications", "Number of passing amplifications")),
    Metric("cnv_passing_deletions", cnv("cnv_passing_deletions", "Number of passing deletions")),
    Metric(
        "cnv_passing",
        derive=sum_of(
            first_number(cnv("cnv_passing_amplifications", "Number of passing amplifications")),
            first_number(cnv("cnv_passing_deletions", "Number of passing deletions")),
        ),
    ),
    Metric("cnv_amplifications", cnv("cnv_amplifications", "Number of amplifications")),
    Metric("cnv_deletions", cnv("cnv_deletions", "Number of deletions")),
    Metric("cnv_segments", cnv("cnv_segments", "Number of segments")),
    Metric("cnv_coverage_mad", cnv("cnv_coverage_mad", "Coverage MAD")),
]

CANONICAL_KEYS: tuple[str, ...] = (STRATEGY_KEY, *(m.key for m in METRICS))


# ---------------------------------------------------------------- resolution


def qc_strategy(experimental_strategy: str | None, modules: Iterable[str]) -> str:
    """wgs / wxs from the clinical experimental strategy (targeted_dna counts as wxs), else from the coverage module
    the sequencing has, else wgs."""
    if experimental_strategy is not None:
        code = experimental_strategy.lower()
        if code == "wgs":
            return STRATEGY_WGS
        if code in ("wxs", "wes", "targeted_dna"):
            return STRATEGY_WXS
    present = set(modules)
    if any(m in present for m, _ in COVERAGE_MODULES[STRATEGY_WXS]):
        return STRATEGY_WXS
    return STRATEGY_WGS


def resolve(metric: Metric, strategy: str, v: Values) -> Value | None:
    if metric.picard is not None:
        p = number_at(v, MOD_PICARD_HS, metric.picard)
        if p is not None:
            return Value(p.number * metric.picard_scale, None, SOURCE_PICARD, p.origin)
    for module, name in metric.sources(strategy):
        r = v.get((module, name))
        if r is None:
            continue
        if metric.text:
            t = raw_text(r)
            if t is not None:
                return Value(None, t, tool_of(module), r.source)
            continue
        n, t = raw_number(r)
        if n is not None:
            return Value(n * metric.scale, None, tool_of(module), r.source)
        if t is not None:
            return Value(None, t, tool_of(module), r.source)
    return metric.derive(v) if metric.derive is not None else None


def normalize_sequencing(seq_rows: list[RawRow], experimental_strategy: str | None) -> list[QcCanonicalRow]:
    """Canonical rows of one sequencing (all raw rows of the same seq_id); empty without raw rows."""
    if not seq_rows:
        return []
    first = seq_rows[0]
    v: Values = {(r.module, r.metric): r for r in seq_rows}
    strategy = qc_strategy(experimental_strategy, {m for m, _ in v})

    def row(key: str, number, text, source, origin) -> QcCanonicalRow:
        return QcCanonicalRow(first.case_id, first.seq_id, first.task_id, key, number, text, source, origin)

    out = [row(STRATEGY_KEY, None, strategy, None, None)]
    for metric in METRICS:
        if metric.wxs_only and strategy != STRATEGY_WXS:
            continue
        value = resolve(metric, strategy, v)
        if value is not None and (value.number is not None or value.text is not None):
            out.append(row(metric.key, value.number, value.text, value.source, value.origin))
    return out


def normalize_qc_metrics(raw: Iterable[RawRow], strategies: dict[int, str | None]) -> list[QcCanonicalRow]:
    """Canonical rows of a case. strategies: seq_id -> clinical experimental_strategy_code (missing = unknown)."""
    by_seq: dict[int, list[RawRow]] = {}
    for r in raw:
        by_seq.setdefault(r.seq_id, []).append(r)
    out: list[QcCanonicalRow] = []
    for seq_id in sorted(by_seq):
        rows = by_seq[seq_id]
        if len({r.task_id for r in rows}) != 1 or len({r.case_id for r in rows}) != 1:
            raise ValueError(f"seq {seq_id}: raw rows of several tasks or cases")
        out += normalize_sequencing(rows, strategies.get(seq_id))
    return out
