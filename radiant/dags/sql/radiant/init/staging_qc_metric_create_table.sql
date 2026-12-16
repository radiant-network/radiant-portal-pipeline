-- Every value of a sample's QC metrics.json, as the file names it. Shared by all tenants, like `raw_exomiser`.
-- `section` is the JSON path of the object that holds the metric (`qc_metrics.aln_metrics`, `pedigree`,
-- `dragen_metrics.mapping_metrics`…); a JSON null has both values null. The rows of a (task, experiment) mark its
-- file as loaded: radiant-import-qc-metrics writes them last, once, for a member not loaded yet. A duplicate key:
-- `section` and `metric` exceed the 128 bytes a primary key may hold.
CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_staging_qc_metric }}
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
