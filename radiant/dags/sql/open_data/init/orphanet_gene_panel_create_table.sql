CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_orphanet_gene_panel }} (
  `symbol` varchar(30) NOT NULL COMMENT "",
  `panel` varchar(250) NOT NULL COMMENT "",
  `disorder_id` bigint NULL COMMENT "",
  `type_of_inheritance` array<varchar(200)> NULL COMMENT "",
  `inheritance_code` array<varchar(3)> NULL COMMENT "",
  `hgnc_id` varchar(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous."
)
ENGINE=OLAP
DUPLICATE KEY(`symbol`, `panel`)
