-- RAD-605: the CDS segments of the MANE Select and MANE Plus Clinical transcripts, from the `ensembl_cds_v1` contract.
-- Read by the SNV x CNV pair rebuild (germline_snv_cnv_comphet_insert.sql), joined on chromosome and position.
CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_ensembl_cds }} (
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
