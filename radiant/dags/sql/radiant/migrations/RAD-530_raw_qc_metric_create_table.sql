-- The raw QC metrics, filled by radiant-import-qc-metrics from the metrics.json documents of each
-- quality_control_metrics task, shared by the tenants like raw_exomiser and raw_gene_coverage.
--
-- The statement is the one of init/staging_qc_metric_create_table.sql, with the database left to `USE`. `IF NOT
-- EXISTS` makes the script safe to re-run. No change to an existing table. The per-tenant qc_metric and
-- qc_relatedness need no migration: the DAG creates them in each tenant it loads.
--
-- WHY. The facts of radiant-import-qc-metrics read raw_qc_metric: without it, the DAG fails at each case scheduler
-- run. The init DAG creates it in a new deployment.
--
-- WHERE. The base database (`USE <shared_db>`), once.
--
-- WHEN. Before the ETL deploy.
--
-- Backfill: the first run of radiant-import-qc-metrics loads every QC task registered so far.

CREATE TABLE IF NOT EXISTS raw_qc_metric
(
    task_id      INT           NOT NULL,
    seq_id       INT           NOT NULL,
    section      VARCHAR(128)  NOT NULL,
    metric       VARCHAR(512)  NOT NULL,
    tenant_code  VARCHAR(50)   NOT NULL,
    case_id      INT           NOT NULL,
    value_number DOUBLE        NULL,
    value_text   VARCHAR(1024) NULL
)
ENGINE = OLAP
DUPLICATE KEY (task_id, seq_id)
DISTRIBUTED BY HASH(task_id) BUCKETS 4;


-- Post-check, read-only, in the base database:
--
--   SHOW TABLES LIKE 'raw_qc_metric';      -- one row


-- Rollback. Deploy the previous ETL version, then drop the table.

-- DROP TABLE IF EXISTS raw_qc_metric;
