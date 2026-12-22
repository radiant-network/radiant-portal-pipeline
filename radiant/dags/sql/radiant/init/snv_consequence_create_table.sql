CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_snv_consequence }} (
    `locus_id` bigint(20) COMMENT "",
    `symbol` varchar(30) COMMENT "",
    `transcript_id` varchar(100) COMMENT "",
    `transcript_version` varchar(10) NULL COMMENT "",
    `source` varchar(20) NULL COMMENT "",
    `consequences` array<varchar(50)> COMMENT "",
    `impact_score` tinyint(4) NULL COMMENT "",
    `biotype` varchar(50) NULL COMMENT "",
    `exon_rank` VARCHAR(10) NULL COMMENT "",
    `exon_total` VARCHAR(10) NULL COMMENT "",
    `spliceai_ds` float NULL COMMENT "",
    `spliceai_type` array<varchar(2)> NULL COMMENT "",
    `is_canonical` boolean NULL COMMENT "",
    `is_picked` boolean NULL COMMENT "",
    `is_mane_select` boolean NULL COMMENT "",
    `is_mane_plus` boolean NULL COMMENT "",
    `mane_select` varchar(200) NULL COMMENT "",
    `mane_pair_transcript_id` varchar(100) NULL COMMENT "",
    `sift_score` float NULL COMMENT "",
    `sift_pred` varchar(1) NULL COMMENT "",
    `polyphen2_hvar_score` float NULL COMMENT "",
    `polyphen2_hvar_pred` varchar(1) NULL COMMENT "",
    `fathmm_score` float NULL COMMENT "",
    `fathmm_pred` varchar(1) NULL COMMENT "",
    `cadd_score` float NULL COMMENT "",
    `cadd_phred` float NULL COMMENT "",
    `dann_score` float NULL COMMENT "",
    `revel_score`float NULL COMMENT "",
    `lrt_score` float NULL COMMENT "",
    `lrt_pred` varchar(1) NULL COMMENT "",
    `gnomad_pli` float NULL COMMENT "",
    `gnomad_loeuf` float NULL COMMENT "",
    `phyloP17way_primate` float NULL COMMENT "",
    `phyloP100way_vertebrate` float NULL COMMENT "",
    `scores_from_mane_pair` boolean NOT NULL DEFAULT "false" COMMENT "",
    `vep_impact` VARCHAR(20) NULL COMMENT "",
    `aa_change` varchar(2000) NULL COMMENT "",
    `dna_change` varchar(2000) NULL COMMENT "",
    `cds_start` INT NULL COMMENT "",
    `cds_end` INT NULL COMMENT "",
    `gene_id` varchar(50) NULL COMMENT "Gene id given by VEP: ENSG on Ensembl rows, NCBI gene id on RefSeq rows.",
    `hgnc_id` varchar(32) NULL COMMENT "HGNC id of the gene: from gene_id through hgnc_gene_lookup, else from the symbol. NULL when the gene has no HGNC entry or the id is ambiguous."
)
ENGINE=OLAP
PRIMARY KEY(`locus_id`, `symbol`, `transcript_id`)
DISTRIBUTED BY HASH(`locus_id`)
BUCKETS 10
PROPERTIES (
	"colocate_with" = "{{ mapping.colocate_query_group }}"
);
