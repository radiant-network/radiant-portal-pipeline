CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_clingen_gene_validity }} (
    `curation_id` varchar(128) NOT NULL COMMENT "ClinGen assertion id",
    `symbol` varchar(64) NOT NULL COMMENT "Symbol as ClinGen writes it",
    `hgnc_id` varchar(32) NULL COMMENT "Current HGNC id from hgnc_gene_lookup, null when ClinGen's id does not resolve",
    `disease_label` varchar(255) NOT NULL COMMENT "MONDO label",
    `mondo_id` varchar(32) NOT NULL COMMENT "",
    `moi` varchar(8) NOT NULL COMMENT "Mode of inheritance code: AD, AR, XL, SD, MT or UD",
    `sop` varchar(16) NULL COMMENT "Curation SOP version",
    `classification` varchar(64) NOT NULL COMMENT "",
    `classification_date` date NOT NULL COMMENT "",
    `expert_panel` varchar(255) NOT NULL COMMENT "Gene curation expert panel",
    `report_url` varchar(255) NOT NULL COMMENT ""
    ) ENGINE=OLAP
    PRIMARY KEY(`curation_id`)
    DISTRIBUTED BY HASH(`curation_id`) BUCKETS 1;
