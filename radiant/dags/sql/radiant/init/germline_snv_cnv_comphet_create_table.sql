-- RAD-605: one row per eligible SNV x CNV x gene of a proband sequencing, with its status and the rule that gave it.
-- Rebuilt whole by germline_snv_cnv_comphet_insert.sql. Laid out like germline__snv__comphet: one part and one
-- sequencing are read through the sort key, and the join to the SNV occurrences on locus_id stays local.
CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_germline_snv_cnv_comphet }}
(
    part         INT          NOT NULL,
    seq_id       INT          NOT NULL,
    snv_task_id  INT          NOT NULL,
    locus_id     BIGINT       NOT NULL,
    cnv_task_id  INT          NOT NULL,
    cnv_id       BIGINT       NOT NULL,
    symbol       VARCHAR(200) NOT NULL,
    status       VARCHAR(20)  NOT NULL,
    status_rule  VARCHAR(5)   NOT NULL
)
ENGINE = OLAP
DUPLICATE KEY(`part`, `seq_id`, `snv_task_id`, `locus_id`)
PARTITION BY (`part`)
DISTRIBUTED BY HASH(`locus_id`)
BUCKETS 10
PROPERTIES (
    "colocate_with" = "{{ mapping.colocate_query_group }}"
);
