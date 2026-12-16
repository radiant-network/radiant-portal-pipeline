-- The QC metrics of a sample under canonical keys, in display units (percentages on 0-100). A key with no value has
-- no row. Key `strategy` (wgs / wxs) is the strategy the values were normalised for.
CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_qc_metric }}
(
    task_id      INT           NOT NULL,
    seq_id       INT           NOT NULL,
    `key`        VARCHAR(64)   NOT NULL,
    case_id      INT           NOT NULL,
    value_number DOUBLE        NULL,
    value_text   VARCHAR(1024) NULL,
    source       VARCHAR(16)   NULL
)
ENGINE = OLAP
PRIMARY KEY (task_id, seq_id, `key`)
DISTRIBUTED BY HASH(task_id) BUCKETS 4;
