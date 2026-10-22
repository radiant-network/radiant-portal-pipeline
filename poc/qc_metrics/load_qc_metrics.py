"""POC CLI: build the qc_metric_raw / qc_metric / qc_relatedness rows of one case from its QC sources, as JSON files
for run.sh.

Sources, both optional (at least one): the family's MultiQC data archive (parse_multiqc.py) and per-sample DRAGEN
QC JSON files (parse_qc_json.py). QC JSON first, MultiQC second: per (seq_id, module, metric) a JSON row wins, the
archive fills the rest (somalier, pipeline tables, relatedness stay MultiQC-only). Without --qc-json the raw output is
exactly the MultiQC parser's. The canonical rows (germline__qc_metric, read by the backend) are normalised from the
merged raw rows (normalize_qc_metrics.py) with each sequencing's clinical experimental strategy (--strategies).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import asdict

# Run with python -I (untrusted inputs): the script directory is not on sys.path, add this code directory only.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from normalize_qc_metrics import QcCanonicalRow, normalize_qc_metrics  # noqa: E402
from parse_multiqc import ParseResult, parse_multiqc_archive  # noqa: E402
from parse_qc_json import merge_metrics, parse_qc_json  # noqa: E402


def _parse_mapping(text: str) -> dict[str, int]:
    out = {}
    for pair in text.split(","):
        sample, seq_id = pair.split("=", 1)
        out[sample.strip()] = int(seq_id)
    return out


def _parse_strategies(text: str) -> dict[int, str | None]:
    """'seq_id=code,...' (an empty code = unknown)."""
    out: dict[int, str | None] = {}
    for pair in filter(None, (p.strip() for p in text.split(","))):
        seq_id, _, code = pair.partition("=")
        out[int(seq_id)] = code.strip() or None
    return out


def _parse_qc_json_arg(text: str) -> tuple[str, str]:
    sample, sep, path = text.partition("=")
    if not sep or not sample or not path:
        raise argparse.ArgumentTypeError(f"expected SAMPLE=PATH, got {text!r}")
    return sample, path


def _report(label: str, result: ParseResult) -> None:
    if result.unmapped_samples:
        print(f"WARNING {label}: samples not in mapping (skipped): {sorted(result.unmapped_samples)}", file=sys.stderr)
    # one line per (module, reason), e.g. "dragen_trimmer_metrics (unparseable nested value) x3"
    summary: dict[str, int] = {}
    for s in result.skipped:
        key = f"{s.split('.', 1)[0]} {s.rsplit(' ', 1)[-1]}" if "." in s.split(" ", 1)[0] else s
        summary[key] = summary.get(key, 0) + 1
    for key, n in sorted(summary.items()):
        print(f"{label} skipped: {key} x{n}")
    for name, how in result.table_lookup.items():
        print(f"{label} custom table {name}: found by {how}")


def build(args) -> tuple[list, list]:
    mapping = _parse_mapping(args.mapping)
    multiqc_rows, relatedness = [], []
    if args.archive:
        with open(args.archive, "rb") as f:
            result = parse_multiqc_archive(f.read(), mapping, args.case_id, args.task_id)
        print(f"MultiQC {result.multiqc_version}: {len(result.metrics)} metric rows, {len(result.relatedness)} pairs")
        _report("multiqc", result)
        multiqc_rows, relatedness = result.metrics, result.relatedness
    json_rows = []
    for sample, path in args.qc_json:
        with open(path, "rb") as f:
            result = parse_qc_json(f.read(), mapping, args.case_id, args.task_id, expected_sample=sample)
        print(f"QC JSON {sample}: {len(result.metrics)} metric rows")
        _report(f"qc_json {sample}", result)
        json_rows += result.metrics
    keys = [(r.seq_id, r.module, r.metric) for r in json_rows]
    if len(keys) != len(set(keys)):
        raise SystemExit("the same sequencing has several QC JSON files")
    metrics = merge_metrics(json_rows, multiqc_rows)
    n_json = sum(r.source == "qc_json" for r in metrics)
    print(f"merged: {len(metrics)} rows ({n_json} qc_json, {len(metrics) - n_json} multiqc)")
    return metrics, relatedness


def normalize(args, raw) -> list[QcCanonicalRow]:
    strategies = _parse_strategies(getattr(args, "strategies", "") or "")
    canonical = normalize_qc_metrics(raw, strategies)
    by_seq: dict[int, int] = {}
    for r in canonical:
        by_seq[r.seq_id] = by_seq.get(r.seq_id, 0) + 1
    strategy = {r.seq_id: r.value_text for r in canonical if r.key == "strategy"}
    for seq_id, n in sorted(by_seq.items()):
        print(f"canonical seq {seq_id}: {n} keys (strategy {strategy.get(seq_id)}, clinical {strategies.get(seq_id)})")
    return canonical


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--archive", help="MultiQC data archive (*_multiqc_report_data.zip)")
    p.add_argument("--qc-json", action="append", default=[], type=_parse_qc_json_arg, metavar="SAMPLE=PATH")
    p.add_argument("--mapping", required=True, help="sample=seq_id,...")
    p.add_argument("--case-id", type=int, required=True)
    p.add_argument("--task-id", type=int, default=None)
    p.add_argument("--strategies", default="", help="seq_id=experimental_strategy_code,... (clinical)")
    p.add_argument("--out-dir", required=True)
    args = p.parse_args(argv)
    if not args.archive and not args.qc_json:
        p.error("give --archive and/or --qc-json")

    metrics, relatedness = build(args)
    canonical = normalize(args, metrics)
    for name, rows in (("qc_metric_raw", metrics), ("qc_metric", canonical), ("qc_relatedness", relatedness)):
        with open(f"{args.out_dir}/{name}.json", "w") as f:
            json.dump([asdict(r) for r in rows], f)
    return 0


if __name__ == "__main__":
    sys.exit(main())
