CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_hpo_gene_panel }} (
  `symbol` varchar(30) NOT NULL COMMENT "",
  `panel` varchar(250) NOT NULL COMMENT "",
  `hpo_term_name` varchar(200)  NOT NULL COMMENT "",
  `hpo_term_id` varchar(200)  NOT NULL COMMENT "",
  `hgnc_id` varchar(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous."
)
ENGINE=OLAP
DUPLICATE KEY(`symbol`, `panel`)
