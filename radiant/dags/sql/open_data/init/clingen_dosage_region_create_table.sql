CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_clingen_dosage_region }} (
    `isca_id` varchar(32) NOT NULL COMMENT "ISCA region id, e.g. ISCA-46294",
    `name` varchar(255) NOT NULL COMMENT "ISCA region name",
    `cytoband` varchar(32) NULL COMMENT "",
    `chromosome` varchar(10) NOT NULL COMMENT "Without the chr prefix",
    `start` bigint NOT NULL COMMENT "1-based, inclusive",
    `end` bigint NOT NULL COMMENT "1-based, inclusive",
    `hi_score` tinyint NULL COMMENT "Haploinsufficiency score, null when not evaluated; -1 is not a dosage score, read it as not evaluated",
    `ts_score` tinyint NULL COMMENT "Triplosensitivity score, null when not evaluated; -1 is not a dosage score, read it as not evaluated",
    `date_last_evaluated` date NULL COMMENT ""
    ) ENGINE=OLAP
    PRIMARY KEY(`isca_id`)
    DISTRIBUTED BY HASH(`isca_id`) BUCKETS 1;
