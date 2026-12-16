CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_spliceai }} (
  `locus_id` bigint(20) NOT NULL COMMENT "",
  `symbol` varchar(1048576) NULL COMMENT "",
  `spliceai_ds` double NULL COMMENT "",
  `spliceai_type` array<varchar(1048576)> NULL COMMENT "",
  `hgnc_id` varchar(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous."
)
ENGINE=OLAP
DUPLICATE KEY(`locus_id`, `symbol`)
COMMENT "OLAP"
DISTRIBUTED BY HASH(`locus_id`) BUCKETS 10
PROPERTIES (
    "colocate_with" = "{{ mapping.colocate_query_group }}"
);