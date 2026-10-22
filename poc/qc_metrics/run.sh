#!/usr/bin/env bash
# POC sequencing QC: create tables, parse the case's QC sources, normalise, stream-load the rows of one case, check.
# Sources: the MultiQC data archive and/or per-sample DRAGEN QC JSON files (QC JSON first, MultiQC second).
# Writes germline__qc_metric_raw (source names) and germline__qc_metric (canonical keys, read by the backend), with
# each sequencing's clinical experimental strategy read from sequencing_experiment.
# Re-runnable: the case rows are deleted before the load.
#
# Usage: poc/qc_metrics/run.sh [ARCHIVE]                       case 900001 from the CA1225 archive (default)
#        poc/qc_metrics/run.sh --case-id N --mapping S=SEQ,... [--archive ARCHIVE] [--qc-json SAMPLE=PATH]...
# With --qc-json and no --archive, the case is loaded from the QC JSON files only.
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
CASE_ID=900001
MAPPING="NA12878=900001,NA12891=900003,NA12892=900002"
ARCHIVE=""
QC_JSON_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --case-id) CASE_ID="$2"; shift 2 ;;
    --mapping) MAPPING="$2"; shift 2 ;;
    --archive) ARCHIVE="$2"; shift 2 ;;
    --qc-json) QC_JSON_ARGS+=(--qc-json "$2"); shift 2 ;;
    -*) echo "unknown option $1" >&2; exit 2 ;;
    *) ARCHIVE="$1"; shift ;;
  esac
done
if [[ -z "$ARCHIVE" && ${#QC_JSON_ARGS[@]} -eq 0 ]]; then
  ARCHIVE="$HOME/Downloads/CA1225_multiqc_report_data.zip"
fi
[[ "$CASE_ID" =~ ^[0-9]+$ ]] || { echo "bad case id $CASE_ID" >&2; exit 2; }

SR_HOST="${SR_HOST:-127.0.0.1}"
SR_QUERY_PORT="${SR_QUERY_PORT:-9030}"
SR_HTTP_PORT="${SR_HTTP_PORT:-8030}"
SR_USER="${SR_USER:-root}"
DB=cbtn_tenant
OUT="$(mktemp -d "${TMPDIR:-/tmp}/qc_metrics.XXXXXX")"
trap 'rm -rf "$OUT"' EXIT

sr() { mysql -h"$SR_HOST" -P"$SR_QUERY_PORT" -u"$SR_USER" "$@"; }

stream_load() { # table json_file
  if [[ "$(cat "$2")" == "[]" ]]; then echo "$1: no rows, not loaded"; return; fi
  local resp
  resp=$(curl -s --location-trusted -u "$SR_USER:" \
    -H "label:poc_$1_${CASE_ID}_$(date +%s)" \
    -H "Expect:100-continue" \
    -H "format: json" -H "strip_outer_array: true" \
    -T "$2" -XPUT "http://$SR_HOST:$SR_HTTP_PORT/api/$DB/$1/_stream_load")
  echo "$resp" | grep -E '"(Status|NumberLoadedRows|NumberFilteredRows|Message)"'
  echo "$resp" | grep -q '"Status": "Success"' || { echo "stream load of $1 failed"; echo "$resp"; exit 1; }
}

column_exists() { # table column
  sr -N -e "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = '$DB'
    AND table_name = '$1' AND column_name = '$2'"
}

echo "== 1. DDL"
# germline__qc_metric of the old (raw) layout: renamed germline__qc_metric_raw, the canonical table takes its name
if [[ "$(column_exists germline__qc_metric module)" != "0" ]]; then
  if [[ "$(column_exists germline__qc_metric_raw module)" != "0" ]]; then
    echo "both germline__qc_metric (raw layout) and germline__qc_metric_raw exist: drop one" >&2; exit 1
  fi
  echo "renaming germline__qc_metric (raw layout) to germline__qc_metric_raw"
  sr -e "ALTER TABLE $DB.germline__qc_metric RENAME germline__qc_metric_raw"
fi
sr < "$DIR/01_ddl.sql"
has_source=$(column_exists germline__qc_metric_raw source)
if [[ "$has_source" == "0" ]]; then
  echo "adding column source"
  sr < "$DIR/02_add_source.sql"
  for _ in $(seq 60); do # schema change: wait until no job on the table is still running
    sr -N -e "SHOW ALTER TABLE COLUMN FROM $DB" | grep -w germline__qc_metric_raw | grep -qvE 'FINISHED|CANCELLED' || break
    sleep 1
  done
fi

SEQ_IDS=$(echo "$MAPPING" | tr ',' '\n' | cut -d= -f2 | tr '\n' ',' | sed 's/,$//')
[[ "$SEQ_IDS" =~ ^[0-9]+(,[0-9]+)*$ ]] || { echo "bad mapping $MAPPING" >&2; exit 2; }
STRATEGIES=$(sr -N -e "SELECT CONCAT(id, '=', IFNULL(experimental_strategy_code, '')) FROM $DB.sequencing_experiment
  WHERE id IN ($SEQ_IDS)" | tr '\n' ',' | sed 's/,$//')

echo "== 2. Parse, normalise (archive: ${ARCHIVE:-none}; QC JSON files: $(( ${#QC_JSON_ARGS[@]} / 2 )); strategies: ${STRATEGIES:-none})"
# -I: isolated mode (the inputs are untrusted data; run from $OUT so nothing is imported from the cwd)
ARCHIVE_ARGS=()
[[ -n "$ARCHIVE" ]] && ARCHIVE_ARGS=(--archive "$ARCHIVE")
(cd "$OUT" && python3 -I "$DIR/load_qc_metrics.py" ${ARCHIVE_ARGS[@]+"${ARCHIVE_ARGS[@]}"} \
  ${QC_JSON_ARGS[@]+"${QC_JSON_ARGS[@]}"} --mapping "$MAPPING" --case-id "$CASE_ID" --strategies "$STRATEGIES" \
  --out-dir "$OUT")

echo "== 3. Delete case $CASE_ID rows, stream load"
sr -e "DELETE FROM $DB.germline__qc_metric_raw WHERE case_id = $CASE_ID; DELETE FROM $DB.germline__qc_metric WHERE case_id = $CASE_ID;
  DELETE FROM $DB.germline__qc_relatedness WHERE case_id = $CASE_ID;"
stream_load germline__qc_metric_raw "$OUT/qc_metric_raw.json"
stream_load germline__qc_metric "$OUT/qc_metric.json"
stream_load germline__qc_relatedness "$OUT/qc_relatedness.json"

echo "== 4. Checks"
{ echo "SET @case_id = $CASE_ID;"; cat "$DIR/05_checks.sql"; } | sr -t
