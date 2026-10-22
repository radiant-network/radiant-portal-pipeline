#!/usr/bin/env bash
# POC gene coverage: (re)create tables, load the DRAGEN coverage_by_gene CSV, enrich, add synthetic trio copies, check.
# Re-runnable: staging is dropped/recreated, final rows for seqs 900001-900003 are deleted then reinserted.
# Usage: poc/gene_coverage/run.sh [path/to/coverage_by_gene.csv]
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
CSV="${1:-$HOME/Downloads/50673.coverage_by_gene.GENCODE_CODING_CANONICAL.csv}"
SR_HOST="${SR_HOST:-127.0.0.1}"
SR_QUERY_PORT="${SR_QUERY_PORT:-9030}"
SR_HTTP_PORT="${SR_HTTP_PORT:-8030}"
SR_USER="${SR_USER:-root}"
SEQ_ID=900001
TASK_ID=900001

sr() { mysql -h"$SR_HOST" -P"$SR_QUERY_PORT" -u"$SR_USER" "$@"; }

echo "== 1. DDL"
sr < "$DIR/01_ddl.sql"

echo "== 2. Stream load $CSV (type = CDS only) into staging"
RESP=$(curl -s --location-trusted -u "$SR_USER:" \
  -H "label:poc_gene_coverage_${SEQ_ID}_$(date +%s)" \
  -H "Expect:100-continue" \
  -H "column_separator:," \
  -H "skip_header:1" \
  -H "columns: gene,type,size,average_coverage,coverage5,coverage15,coverage30,coverage50,coverage100,coverage200,coverage300,coverage400,coverage500,coverage1000,seq_id=${SEQ_ID},task_id=${TASK_ID}" \
  -H "where: type='CDS'" \
  -T "$CSV" -XPUT \
  "http://$SR_HOST:$SR_HTTP_PORT/api/cbtn_tenant/staging_germline__gene_coverage/_stream_load")
echo "$RESP" | grep -E '"(Status|NumberTotalRows|NumberLoadedRows|NumberFilteredRows|NumberUnselectedRows|Message)"'
echo "$RESP" | grep -q '"Status": "Success"' || { echo "stream load failed"; echo "$RESP"; exit 1; }

echo "== 3. Enrich into cbtn_tenant.germline__gene_coverage"
sr < "$DIR/03_enrich.sql"

echo "== 4. Synthetic copies for seqs 900002 / 900003"
sr < "$DIR/04_synthetic.sql"

echo "== 5. Checks"
sr -t < "$DIR/05_checks.sql"
