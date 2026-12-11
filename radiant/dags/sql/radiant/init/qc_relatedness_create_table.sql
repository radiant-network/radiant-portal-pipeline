-- One row per sample pair of a QC task (seq_id_a < seq_id_b), from the pipeline's somalier pedigree check.
CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_qc_relatedness }}
(
    task_id               INT          NOT NULL,
    seq_id_a              INT          NOT NULL,
    seq_id_b              INT          NOT NULL,
    case_id               INT          NOT NULL,
    expected_relationship VARCHAR(32)  NULL,
    expected_relatedness  DOUBLE       NULL,
    relatedness           DOUBLE       NULL,
    ibs0                  BIGINT       NULL,
    ibs2                  BIGINT       NULL,
    verdict               VARCHAR(16)  NULL
)
ENGINE = OLAP
PRIMARY KEY (task_id, seq_id_a, seq_id_b)
DISTRIBUTED BY HASH(task_id) BUCKETS 4;
