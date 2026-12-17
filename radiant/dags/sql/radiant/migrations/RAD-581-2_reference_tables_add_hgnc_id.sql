-- RAD-581: the HGNC id of the gene on the reference tables, read from hgnc_gene_lookup by their inserts.
--
--   hgnc_id   VARCHAR(32)          on the five gene panels, ensembl_gene and spliceai
--   hgnc_id   ARRAY<VARCHAR(32)>   on clinvar: one id per gene of `geneinfo`, sorted
--
-- NULL when the gene has no HGNC entry, or when its id or symbol names more than one gene. Nothing reads the
-- columns yet: the joins on `hgnc_id` come next.
--
-- Run manually, ONCE, in the base database: the eight tables are open data tables, shared by every tenant.
--
-- New deployments get the columns from the init DDL and must NOT run this script. StarRocks has no
-- `ADD COLUMN IF NOT EXISTS` (3.4.2), so re-running it fails on the first ALTER.
--
-- The columns are appended at the end, as the init DDL declares them: every insert of these tables is a
-- positional INSERT OVERWRITE with no target column list.
--
-- Issue each ALTER separately and let it reach FINISHED before the next. Each one is a metadata-only light schema
-- change: the existing rows read NULL until the next import of the table.
--
-- Order of the rollout, in each environment:
--
--   1. Run radiant-init-starrocks-base-tables if hgnc_gene_lookup does not exist yet (RAD-584). The inserts of the
--      eight tables read it, and so does the COSMIC panel insert of radiant-import-cosmic-gene-set.
--   2. Run this script, and deploy the new DAGs right after, with no radiant-import-open-data,
--      radiant-import-cosmic-gene-set or radiant-reannotate-open-data running. Between the two, an old insert
--      fails against a new table and a new insert against an old one.
--   3. Run radiant-import-open-data with force_import on. That fills the columns: without it, each table waits
--      for the next publication of its own source or of HGNC.


ALTER TABLE omim_gene_panel
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE hpo_gene_panel
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE orphanet_gene_panel
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE ddd_gene_panel
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE cosmic_gene_panel
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE ensembl_gene
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE spliceai
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene, from hgnc_gene_lookup. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE clinvar
    ADD COLUMN hgnc_id ARRAY<VARCHAR(32)> NULL COMMENT "HGNC ids of the genes of geneinfo, from their NCBI gene ids through hgnc_gene_lookup. Sorted, not aligned with geneinfo.";


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW ALTER TABLE COLUMN FROM <database>;
--       -- expect State = FINISHED for the eight statements
--
--   DESC <table>;
--       -- hgnc_id must be the last column of each of the eight tables
--
-- After the forced import, the share of rows with an hgnc_id, per table:
--
--   SELECT 'omim_gene_panel' AS t, count(*) AS total, count(hgnc_id) AS with_hgnc_id FROM omim_gene_panel
--   UNION ALL SELECT 'hpo_gene_panel', count(*), count(hgnc_id) FROM hpo_gene_panel
--   UNION ALL SELECT 'orphanet_gene_panel', count(*), count(hgnc_id) FROM orphanet_gene_panel
--   UNION ALL SELECT 'ddd_gene_panel', count(*), count(hgnc_id) FROM ddd_gene_panel
--   UNION ALL SELECT 'cosmic_gene_panel', count(*), count(hgnc_id) FROM cosmic_gene_panel
--   UNION ALL SELECT 'ensembl_gene', count(*), count(hgnc_id) FROM ensembl_gene;
--       -- 0 everywhere means hgnc_gene_lookup is empty: its three sources are held back, or it was never built
