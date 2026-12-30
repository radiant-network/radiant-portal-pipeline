CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_clingen_variant_classification }} (
    `uuid` varchar(36) NOT NULL COMMENT "Evidence Repository classification id",
    `locus_id` bigint NULL COMMENT "From clinvar by Variation ID, null when ClinVar does not have the variation",
    `variation_id` int NOT NULL COMMENT "ClinVar Variation ID",
    `caid` varchar(16) NULL COMMENT "ClinGen Allele Registry id",
    `variation_name` varchar(65533) NULL COMMENT "Preferred HGVS name",
    `hgvs` array<varchar(65533)> NOT NULL COMMENT "",
    `symbol` varchar(64) NOT NULL COMMENT "",
    `disease` varchar(255) NOT NULL COMMENT "",
    `mondo_id` varchar(32) NOT NULL COMMENT "",
    `moi` varchar(128) NULL COMMENT "Mode of inheritance as published",
    `classification` varchar(32) NOT NULL COMMENT "",
    `criteria` array<varchar(32)> NOT NULL COMMENT "Met evidence codes as published, e.g. PM3_Very Strong",
    `pmids` array<bigint> NOT NULL COMMENT "",
    `expert_panel` varchar(128) NOT NULL COMMENT "VCEP name",
    `approval_date` date NOT NULL COMMENT "",
    `published_date` date NOT NULL COMMENT "",
    `retracted` boolean NOT NULL COMMENT "",
    `url` varchar(255) NOT NULL COMMENT ""
    ) ENGINE=OLAP
    PRIMARY KEY(`uuid`)
    DISTRIBUTED BY HASH(`uuid`) BUCKETS 1;
