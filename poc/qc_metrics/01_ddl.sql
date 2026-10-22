/* POC sequencing QC (contract: scratchpad qc-metrics-contract.md), loaded by load_qc_metrics.py / run.sh.
 * - germline__qc_metric_raw: long-format metrics per sequencing as the sources name them (audit, re-normalisation
 *   without reopening the archives). Renamed from germline__qc_metric (run.sh renames a table of the old layout).
 * - germline__qc_metric: canonical keys (normalize_qc_metrics.py), the only QC metric table the backend reads.
 * - germline__qc_relatedness: sample pairs of the pipeline's pedigree table.
 * Idempotent: CREATE IF NOT EXISTS; run.sh deletes the case rows before reloading. A raw table created before the
 * source column existed gets it from 02_add_source.sql (run.sh runs it only when the column is missing). */

CREATE TABLE IF NOT EXISTS cbtn_tenant.germline__qc_metric_raw
(
    seq_id       INT           NOT NULL,
    module       VARCHAR(128)  NOT NULL,
    metric       VARCHAR(512)  NOT NULL,
    case_id      INT           NOT NULL,
    task_id      INT           NULL,
    sample_name  VARCHAR(255)  NULL,
    value_double DOUBLE        NULL,
    value_string VARCHAR(1024) NULL,
    /* qc_json (per-sample DRAGEN QC JSON, wins on the same key) | multiqc (family MultiQC data archive) */
    source       VARCHAR(16)   NOT NULL DEFAULT "multiqc"
)
ENGINE = OLAP
PRIMARY KEY(`seq_id`, `module`, `metric`)
DISTRIBUTED BY HASH(`seq_id`) BUCKETS 4;

/* One row per (sequencing, canonical key) with a value; a key without value has no row (read as null). Values in
 * display units (percentages on 0-100). key "strategy": value_text wgs | wxs, the strategy the values were
 * normalised for (clinical experimental strategy, else the coverage module present). */
CREATE TABLE IF NOT EXISTS cbtn_tenant.germline__qc_metric
(
    seq_id       INT           NOT NULL,
    `key`        VARCHAR(64)   NOT NULL,
    case_id      INT           NOT NULL,
    task_id      INT           NULL,
    value_number DOUBLE        NULL,
    value_text   VARCHAR(1024) NULL,
    /* tool that computed the value: dragen | picard | qc_pipeline (custom MultiQC tables); NULL on key strategy */
    source       VARCHAR(16)   NULL,
    /* raw source the value was read from: multiqc | qc_json ("multiqc,qc_json" when derived from both) */
    origin       VARCHAR(32)   NULL
)
ENGINE = OLAP
PRIMARY KEY(`seq_id`, `key`)
DISTRIBUTED BY HASH(`seq_id`) BUCKETS 4;

CREATE TABLE IF NOT EXISTS cbtn_tenant.germline__qc_relatedness
(
    case_id               INT          NOT NULL,
    seq_id_a              INT          NOT NULL,
    seq_id_b              INT          NOT NULL,
    sample_a              VARCHAR(255) NULL,
    sample_b              VARCHAR(255) NULL,
    expected_relatedness  DOUBLE       NULL,
    expected_relationship VARCHAR(128) NULL,
    relatedness           DOUBLE       NULL,
    ibs0                  DOUBLE       NULL,
    ibs2                  DOUBLE       NULL,
    validation            VARCHAR(64)  NULL
)
ENGINE = OLAP
PRIMARY KEY(`case_id`, `seq_id_a`, `seq_id_b`)
DISTRIBUTED BY HASH(`case_id`) BUCKETS 1;
