-- Every value of a sample's QC metrics.json, as the file names it. `section` is the JSON path of the object that
-- holds the metric (`qc_metrics.aln_metrics`, `pedigree`, `dragen_metrics.mapping_metrics`…); a JSON null has both
-- values null. A row per (task, experiment) also marks its file as loaded.
CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_qc_metric_raw }}
(
    task_id      INT           NOT NULL,
    seq_id       INT           NOT NULL,
    section      VARCHAR(128)  NOT NULL,
    metric       VARCHAR(512)  NOT NULL,
    case_id      INT           NOT NULL,
    value_number DOUBLE        NULL,
    value_text   VARCHAR(1024) NULL
)
ENGINE = OLAP
PRIMARY KEY (task_id, seq_id, section, metric)
DISTRIBUTED BY HASH(task_id) BUCKETS 4;
