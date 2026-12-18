-- The MANE Select and MANE Plus Clinical transcripts (exons, UTRs and introns in one span), from the
-- `ensembl_transcript_v1` contract. Read by the SNV x CNV pair rules (views germline__snv_cnv__comphet_cnv and _snv).
CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_ensembl_mane_transcript }} (
    `chromosome` varchar(10) NULL COMMENT "",
    `start` bigint(20) NULL COMMENT "",
    `end` bigint(20) NULL COMMENT "",
    `gene_id` varchar(128) NULL COMMENT "",
    `transcript_id` varchar(128) NULL COMMENT "",
    `strand` char(1) NULL COMMENT "",
    `is_mane_select` boolean NULL COMMENT "",
    `is_mane_plus_clinical` boolean NULL COMMENT ""
    ) ENGINE=OLAP
    DUPLICATE KEY(`chromosome`, `start`);
