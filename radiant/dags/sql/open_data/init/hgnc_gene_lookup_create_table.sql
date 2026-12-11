CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_hgnc_gene_lookup }} (
    `id_type` varchar(16) NOT NULL COMMENT "ensembl, entrez, symbol or hgnc",
    `id` varchar(128) NOT NULL COMMENT "The identifier as a source carries it",
    `hgnc_id` varchar(32) NOT NULL COMMENT "HGNC:NNNN of the gene it resolves to",
    `symbol` varchar(128) NULL COMMENT "Current HGNC symbol of that gene",
    `matched_by` varchar(16) NOT NULL COMMENT "How the id names the gene: current, previous or alias"
    ) ENGINE=OLAP
    PRIMARY KEY(`id_type`, `id`)
    DISTRIBUTED BY HASH(`id_type`, `id`) BUCKETS 1;
