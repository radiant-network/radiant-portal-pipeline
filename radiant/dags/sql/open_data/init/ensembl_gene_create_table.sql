CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_ensembl_gene }} (
    `gene_id` varchar(128) NULL COMMENT "",
    `chromosome` varchar(10) NULL COMMENT "",
    `start` bigint(20) NULL COMMENT "",
    `end` bigint(20) NULL COMMENT "",
    `version` tinyint NULL COMMENT "",
    `type` varchar(128) NULL COMMENT "",
    `strand` char(1) NULL COMMENT "",
    `phase` tinyint NULL COMMENT "",
    `name` varchar(128) NULL COMMENT "",
    `alias` array<varchar(128)> NULL COMMENT "",
    `biotype` varchar(128) NULL COMMENT "",
    `ccdsid` varchar(128) NULL COMMENT "",
    `constitutive` varchar(128) NULL COMMENT "",
    `description` varchar(500) NULL COMMENT "",
    `ensembl_end_phase` varchar(10) NULL COMMENT "",
    `ensembl_phase` varchar(10) NULL COMMENT "",
    `external_name` varchar(128) NULL COMMENT "",
    `logic_name` varchar(500) NULL COMMENT "",
    `length` bigint(20) NULL COMMENT "",
    `hgnc_id` varchar(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous."
    ) ENGINE=OLAP
    DUPLICATE KEY(`gene_id`, `chromosome`);