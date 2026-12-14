CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_gnomad_joint }} (
  `locus_id` bigint(20) NOT NULL COMMENT "",
  `af` double NULL COMMENT "",
  `ac` INT(11) COMMENT "",
  `an` INT(11) COMMENT "",
  `hom` INT(11) COMMENT "",
  `grpmax` varchar(32) NULL COMMENT "",
  `af_grpmax` double NULL COMMENT "",
  `an_grpmax` bigint NULL COMMENT "",
  `faf95_max` double NULL COMMENT "",
  `faf95_max_gen_anc` varchar(32) NULL COMMENT ""
)
ENGINE=OLAP
DUPLICATE KEY(`locus_id`)
COMMENT "OLAP"
DISTRIBUTED BY HASH(`locus_id`) BUCKETS 10
PROPERTIES (
    "colocate_with" = "{{ mapping.colocate_query_group }}"
)