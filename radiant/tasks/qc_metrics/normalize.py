"""Normalise the raw metrics of one sample into the canonical keys of `qc_metric`, the keys the API reads.

- strategy: the experiment's `experimental_strategy_code` (wgs; wxs / wes / targeted_dna -> wxs), else wxs when the
  file has the DRAGEN capture coverage, else wgs. Written as the key `strategy`;
- per key, the first candidate (section, metric) with a value wins; the coverage section depends on the strategy;
- enrichment (wxs only): Picard HsMetrics first, DRAGEN capture coverage as fallback per key;
- derived values: unique reads, duplicates %, % bases / reads on target, % off bait, % zero-coverage targets,
  passing CNVs, insertions / deletions as (Hom) + (Het) (no value when an input is missing or a denominator is 0);
- DRAGEN names vary by version: a key lists each version's name as a candidate;
- display units: percentages on 0-100 (Picard PCT_* and ZERO_CVG_TARGETS_PCT, DRAGEN contamination: x 100);
- "NA"-like strings -> no value, so no row; a non-numeric value of a numeric key is kept as text;
- the pipeline's own verdicts (`sex_check`, `pedigree_validation`) are kept as they are, "na" included.
"""

import math
from collections.abc import Callable
from dataclasses import dataclass, replace

from radiant.tasks.qc_metrics.parse import PEDIGREE, RawMetric

STRATEGY_KEY = "strategy"
STRATEGY_WGS = "wgs"
STRATEGY_WXS = "wxs"

SOURCE_DRAGEN = "dragen"
SOURCE_PICARD = "picard"
SOURCE_QC_PIPELINE = "qc_pipeline"

MAPPING = "dragen_metrics.mapping_metrics"
WGS_COVERAGE = "dragen_metrics.wgs_coverage_metrics"
CAPTURE_COVERAGE = "dragen_metrics.capture_coverage_metrics"
PLOIDY = "dragen_metrics.ploidy_estimation_metrics"
GVCF = "dragen_metrics.gvcf_metrics"
VC = "dragen_metrics.vc_metrics"
DRAGEN_CNV = "dragen_metrics.cnv_metrics"
QC_CNV = "qc_metrics.cnv_metrics"
PICARD_HS = "picard_metrics.HsMetrics"

# The coverage section of each strategy, with the region wording DRAGEN uses in its metric names.
COVERAGE: dict[str, tuple[str, str]] = {
    STRATEGY_WGS: (WGS_COVERAGE, "genome"),
    STRATEGY_WXS: (CAPTURE_COVERAGE, "QC coverage region"),
}

NA_STRINGS = frozenset({"", "na", "n/a", "nan", "none", "null"})


@dataclass(frozen=True)
class Value:
    number: float | None
    text: str | None
    source: str | None


Values = dict[tuple[str, str], RawMetric]
Sources = Callable[[str], list[tuple[str, str]]]  # strategy -> candidate (section, metric)
Derive = Callable[[Values], Value | None]


def source_of(section: str) -> str:
    if section.startswith("picard_metrics."):
        return SOURCE_PICARD
    if section.startswith("dragen_metrics."):
        return SOURCE_DRAGEN
    return SOURCE_QC_PIPELINE


def raw_number(r: RawMetric) -> tuple[float | None, str | None]:
    """(number, None), (None, text) for a non-numeric text, or (None, None) for no value."""
    if r.number is not None:
        return r.number, None
    if r.text is None or r.text.strip().lower() in NA_STRINGS:
        return None, None
    try:
        n = float(r.text)
    except ValueError:
        return None, r.text
    return (n, None) if math.isfinite(n) else (None, r.text)


def number_at(v: Values, section: str, metric: str) -> Value | None:
    r = v.get((section, metric))
    n = raw_number(r)[0] if r else None
    return None if n is None else Value(n, None, source_of(section))


def fixed(*sources: tuple[str, str]) -> Sources:
    return lambda _strategy: list(sources)


def cov(prefix: str) -> Sources:
    """A coverage metric whose name ends with "over <region>"."""
    return lambda strategy: [(COVERAGE[strategy][0], f"{prefix} over {COVERAGE[strategy][1]}")]


def cov_pct(depth: int) -> Sources:
    """DRAGEN right-aligns the depth on 4 characters ("[  15x: inf)"), older versions on 3 ("[ 15x: inf)")."""
    return lambda strategy: [
        (COVERAGE[strategy][0], f"PCT of {COVERAGE[strategy][1]} with coverage [{depth:>{width}}x: inf)")
        for width in (4, 3)
    ]


def wxs(sources: Sources) -> Sources:
    return lambda _strategy: sources(STRATEGY_WXS)


def first_number(sources: Sources, strategy: str = STRATEGY_WGS) -> Derive:
    def derive(v: Values) -> Value | None:
        return next((n for s, m in sources(strategy) if (n := number_at(v, s, m)) is not None), None)

    return derive


def sum_of(a: Derive, b: Derive) -> Derive:
    def derive(v: Values) -> Value | None:
        x, y = a(v), b(v)
        return None if x is None or y is None else Value(x.number + y.number, None, x.source)

    return derive


def ratio_pct(section: str, num: str, den: str) -> Derive:
    """num / den * 100; no value when den is 0."""

    def derive(v: Values) -> Value | None:
        n, d = number_at(v, section, num), number_at(v, section, den)
        if n is None or d is None or d.number == 0:
            return None
        return Value(n.number / d.number * 100, None, n.source)

    return derive


def complement_pct(a: Derive) -> Derive:
    def derive(v: Values) -> Value | None:
        x = a(v)
        return None if x is None else Value(100 - x.number, None, x.source)

    return derive


def unique_reads(v: Values) -> Value | None:
    t, d = number_at(v, MAPPING, "Total input reads"), number_at(v, MAPPING, "Number of duplicate marked reads")
    return None if t is None or d is None else Value(t.number - d.number, None, t.source)


pct_bases_on_target = ratio_pct(CAPTURE_COVERAGE, "Aligned bases in QC coverage region", "Aligned bases")


@dataclass(frozen=True)
class Metric:
    key: str
    sources: Sources = fixed()
    text: bool = False  # text value (ploidy, verdicts): numbers are formatted, "na" is kept
    scale: float = 1.0
    derive: Derive | None = None  # when no source has a value
    picard: str | None = None  # Picard HsMetrics field tried first; sources / derive are the DRAGEN fallback
    picard_scale: float = 1.0
    wxs_only: bool = False


def _vc(metric: str) -> Sources:
    """The gVCF metrics first: the VC metrics have the counts too, but Callability as "NA"."""
    return fixed((GVCF, metric), (VC, metric))


def _hom_het_sum(metric: str) -> Derive:
    """Older DRAGEN versions write no total, only the (Hom) and (Het) counts: summed within one section."""
    sums = [
        sum_of(first_number(fixed((s, f"{metric} (Hom)"))), first_number(fixed((s, f"{metric} (Het)"))))
        for s in (GVCF, VC)
    ]
    return lambda v: next((x for d in sums if (x := d(v)) is not None), None)


def _cnv(qc_metric: str, dragen_metric: str) -> Sources:
    return fixed((QC_CNV, qc_metric), (DRAGEN_CNV, dragen_metric))


_PASSING_AMPLIFICATIONS = _cnv("cnv_count_passing_amplifications", "Number of passing amplifications")
_PASSING_DELETIONS = _cnv("cnv_count_passing_deletions", "Number of passing deletions")

_ENRICHMENT = [
    Metric("mean_target_coverage", wxs(cov("Average alignment coverage")), picard="MEAN_TARGET_COVERAGE"),
    Metric("median_target_coverage", wxs(cov("Median autosomal coverage")), picard="MEDIAN_TARGET_COVERAGE"),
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
    # Picard AT/GC_DROPOUT are already percentage points; the pipeline keeps no DRAGEN GC metrics.
    Metric("at_dropout", picard="AT_DROPOUT"),
    Metric("gc_dropout", picard="GC_DROPOUT"),
    Metric(
        "pct_reads_on_target",
        derive=ratio_pct(CAPTURE_COVERAGE, "Aligned reads in QC coverage region", "Aligned reads"),
    ),
]

METRICS: list[Metric] = [
    # alignment
    Metric("total_input_reads", fixed((MAPPING, "Total input reads"))),
    Metric("mapped_reads", fixed((MAPPING, "Mapped reads"))),
    Metric(
        "unique_reads",
        fixed((MAPPING, "Number of unique reads (excl. duplicate marked reads)")),
        derive=unique_reads,
    ),
    Metric("properly_paired_reads", fixed((MAPPING, "Properly paired reads"))),
    Metric("contamination", fixed((MAPPING, "Estimated sample contamination")), scale=100),
    Metric("estimated_read_length", fixed((MAPPING, "Estimated read length"))),
    Metric("insert_length_median", fixed((MAPPING, "Insert length: median"))),
    Metric("reads_mapq_40", fixed((MAPPING, "Reads with MAPQ [40:inf)"))),
    # The pipeline drops DRAGEN's percentage column.
    Metric("duplicates_pct", derive=ratio_pct(MAPPING, "Number of duplicate marked reads", "Total input reads")),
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
    # enrichment
    *(replace(m, wxs_only=True) for m in _ENRICHMENT),
    # sex
    Metric("ploidy_estimation", fixed((PLOIDY, "Ploidy estimation")), text=True),
    Metric("x_autosomal_ratio", fixed((PLOIDY, "X / Autosomal ratio"), (PLOIDY, "X median / Autosomal median"))),
    Metric("y_autosomal_ratio", fixed((PLOIDY, "Y / Autosomal ratio"), (PLOIDY, "Y median / Autosomal median"))),
    Metric("median_chrx_coverage", cov("Median chr X coverage (ignore 0x regions)")),
    Metric("median_chry_coverage", cov("Median chr Y coverage (ignore 0x regions)")),
    Metric("sex_check", fixed((PEDIGREE, "sex_check")), text=True),
    Metric("pedigree_validation", fixed((PEDIGREE, "pedigree_validation")), text=True),
    # variants
    Metric("total", _vc("Total")),
    Metric("snps", _vc("SNPs")),
    Metric("ti_tv_ratio", _vc("Ti/Tv ratio")),
    Metric("het_hom_ratio", _vc("Het/Hom ratio")),
    Metric("insertions", _vc("Insertions"), derive=_hom_het_sum("Insertions")),
    Metric("deletions", _vc("Deletions"), derive=_hom_het_sum("Deletions")),
    Metric("callability", _vc("Percent Callability")),
    Metric("autosome_callability", _vc("Percent Autosome Callability")),
    # cnv (prefixed: "deletions" is a variants key)
    Metric("cnv_passing_amplifications", _PASSING_AMPLIFICATIONS),
    Metric("cnv_passing_deletions", _PASSING_DELETIONS),
    Metric("cnv_passing", derive=sum_of(first_number(_PASSING_AMPLIFICATIONS), first_number(_PASSING_DELETIONS))),
    Metric("cnv_amplifications", _cnv("cnv_count_amplifications", "Number of amplifications")),
    Metric("cnv_deletions", _cnv("cnv_count_deletions", "Number of deletions")),
    Metric("cnv_segments", _cnv("cnv_count_segments", "Number of segments")),
    Metric("cnv_coverage_mad", _cnv("cnv_coverage_mad", "Coverage MAD")),
]


def qc_strategy(experimental_strategy: str | None, sections: set[str]) -> str:
    code = (experimental_strategy or "").lower()
    if code == "wgs":
        return STRATEGY_WGS
    if code in ("wxs", "wes", "targeted_dna"):
        return STRATEGY_WXS
    return STRATEGY_WXS if CAPTURE_COVERAGE in sections else STRATEGY_WGS


def _text(r: RawMetric) -> str | None:
    if r.text is not None:
        return r.text
    if r.number is not None:
        return str(int(r.number)) if r.number.is_integer() else repr(r.number)
    return None


def resolve(metric: Metric, strategy: str, v: Values) -> Value | None:
    if metric.picard is not None:
        p = number_at(v, PICARD_HS, metric.picard)
        if p is not None:
            return Value(p.number * metric.picard_scale, None, SOURCE_PICARD)
    for section, name in metric.sources(strategy):
        r = v.get((section, name))
        if r is None:
            continue
        if metric.text:
            if (t := _text(r)) is not None:
                return Value(None, t, source_of(section))
            continue
        n, t = raw_number(r)
        if n is not None:
            return Value(n * metric.scale, None, source_of(section))
        if t is not None:
            return Value(None, t, source_of(section))
    return metric.derive(v) if metric.derive is not None else None


def normalize(metrics: list[RawMetric], experimental_strategy: str | None) -> list[tuple[str, Value]]:
    """The canonical metrics of one sample, `(key, value)`; none without raw metrics."""
    if not metrics:
        return []
    v: Values = {(r.section, r.metric): r for r in metrics}
    strategy = qc_strategy(experimental_strategy, {s for s, _ in v})
    out = [(STRATEGY_KEY, Value(None, strategy, None))]
    for metric in METRICS:
        if metric.wxs_only and strategy != STRATEGY_WXS:
            continue
        value = resolve(metric, strategy, v)
        if value is not None:
            out.append((metric.key, value))
    return out
