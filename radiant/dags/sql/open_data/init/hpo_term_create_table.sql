CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_hpo_term }} (
                              `id` varchar(65533) NULL COMMENT "",
                              `name` varchar(65533) NULL COMMENT "",
                              `parents` array<varchar(16)> NULL COMMENT "",
                              `alt_ids` array<varchar(16)> NULL COMMENT "",
                              `name_en` varchar(65533) NULL COMMENT "",
                              `name_fr` varchar(65533) NULL COMMENT "",
                              `term` varchar(65533) NULL AS concat(`id`, ' ', `name`) COMMENT ""
) ENGINE=OLAP
DUPLICATE KEY(`id`)
DISTRIBUTED BY RANDOM