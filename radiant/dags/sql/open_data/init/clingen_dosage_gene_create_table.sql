CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_clingen_dosage_gene }} (
    `ncbi_gene_id` int NOT NULL COMMENT "NCBI Gene ID",
    `symbol` varchar(64) NOT NULL COMMENT "Symbol as ClinGen writes it",
    `hgnc_id` varchar(32) NULL COMMENT "From hgnc_gene_lookup, null when the NCBI id does not resolve",
    `cytoband` varchar(32) NULL COMMENT "",
    `chromosome` varchar(10) NOT NULL COMMENT "Without the chr prefix",
    `start` bigint NOT NULL COMMENT "1-based, inclusive",
    `end` bigint NOT NULL COMMENT "1-based, inclusive",
    `hi_score` tinyint NULL COMMENT "Haploinsufficiency score, null when not evaluated; -1 is not a dosage score, read it as not evaluated",
    `ts_score` tinyint NULL COMMENT "Triplosensitivity score, null when not evaluated; -1 is not a dosage score, read it as not evaluated",
    `date_last_evaluated` date NULL COMMENT ""
    ) ENGINE=OLAP
    PRIMARY KEY(`ncbi_gene_id`)
    DISTRIBUTED BY HASH(`ncbi_gene_id`) BUCKETS 1;
