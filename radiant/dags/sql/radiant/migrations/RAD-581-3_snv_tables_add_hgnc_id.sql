-- RAD-581: the HGNC id of the gene on the SNV tables, and the gene joins moved from the symbol to it.
--
--   hgnc_id   VARCHAR(32)   HGNC:NNNN, NULL when the gene has no HGNC entry or its id is ambiguous
--
-- A consequence gets it from `gene_id` through hgnc_gene_lookup, else from its symbol. A variant gets it from
-- the symbol of its picked consequence. SpliceAI (consequence), the OMIM inheritance (variant) and the RefSeq
-- rule of the consequence filter now match on it, and on the symbol only when neither side has one.
--
-- Run manually, ONCE per database. It spans both scopes (radiant/tasks/data/radiant_tables.py):
--
--   base database           snv__consequence, snv__consequence_filter, snv__consequence_filter_partitioned,
--                           snv__staging_variant                        (STARROCKS_RADIANT_BASE_MAPPING)
--   every {tenant}_tenant   snv__variant, snv__variant_partitioned     (STARROCKS_RADIANT_PER_TENANT_MAPPING)
--
-- `USE` each database in turn and run only its block. A single-tenant deployment keeps all six in the base
-- database.
--
-- The column is appended, so no `AFTER`. That position is required, not cosmetic: the inserts are positional,
-- with no target column list, and the two `*_partitioned` tables are filled by `SELECT part, t.*`. Each table
-- must end up in exactly the order declared by its init/*_create_table.sql.
--
-- New deployments get the column from the init files and must NOT run this script. Re-running an ALTER fails
-- on the duplicate column: check with DESC first.
--
-- Issue each ALTER separately and let it reach FINISHED before the next.
--
-- HARD PREREQUISITE: `hgnc_id` on the reference tables (RAD-581-2_reference_tables_add_hgnc_id.sql) AND filled
-- by a forced radiant-import-open-data. A row whose gene HGNC knows only matches a spliceai or omim_gene_panel
-- row that carries the same `hgnc_id`: against reference tables left NULL, every import and every
-- re-annotation writes NULL SpliceAI scores and OMIM inheritance for those genes. Check with the last query of
-- that migration file before going on.
--
-- Order of the rollout, in each environment, with no import running:
--
--   1. Run the ALTERs below, and deploy the new DAGs right after. Between the two, an old insert fails
--      against a new table and a new insert against an old one.
--   2. Run radiant-reannotate-open-data with force_reannotation on. It fills `hgnc_id` on the existing rows.
--      Until then they keep a NULL `hgnc_id` and the annotations they had: nothing is lost, but the consequence
--      filter still compares them by symbol, so it does not yet see a renamed gene as one gene.


-- ---------------------------------------------------------------------------------------------------
-- Base database.
-- ---------------------------------------------------------------------------------------------------

ALTER TABLE snv__consequence
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene: from gene_id through hgnc_gene_lookup, else from the symbol. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE snv__consequence_filter
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene: from gene_id through hgnc_gene_lookup, else from the symbol. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE snv__consequence_filter_partitioned
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene: from gene_id through hgnc_gene_lookup, else from the symbol. NULL when the gene has no HGNC entry or the id is ambiguous.";

ALTER TABLE snv__staging_variant
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene of the picked consequence, from its symbol through hgnc_gene_lookup. NULL when the gene has no HGNC entry or the symbol is ambiguous.";


-- ---------------------------------------------------------------------------------------------------
-- Every {tenant}_tenant database.
-- ---------------------------------------------------------------------------------------------------

ALTER TABLE snv__variant
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene of the picked consequence, from its symbol through hgnc_gene_lookup. NULL when the gene has no HGNC entry or the symbol is ambiguous.";

ALTER TABLE snv__variant_partitioned
    ADD COLUMN hgnc_id VARCHAR(32) NULL COMMENT "HGNC id of the gene of the picked consequence, from its symbol through hgnc_gene_lookup. NULL when the gene has no HGNC entry or the symbol is ambiguous.";


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW ALTER TABLE COLUMN FROM <database>;
--       -- expect State = FINISHED
--
--   DESC <table>;
--       -- hgnc_id must be the last column of each of the six tables
--
-- Before the forced re-annotation, to compare after it (base database):
--
--   SELECT count(*) AS total, count(spliceai_ds) AS with_spliceai FROM snv__consequence;
--   SELECT count(*) AS total, count(omim_inheritance_code) AS with_omim FROM snv__staging_variant;
--
-- After it:
--
--   SELECT source, count(*) AS total, count(hgnc_id) AS with_hgnc_id FROM snv__consequence GROUP BY source;
--   SELECT count(*) AS total, count(hgnc_id) AS with_hgnc_id FROM snv__staging_variant;
--       -- with_hgnc_id close to the rows that have a symbol. The two fill rates above must not drop: a
--       -- drop or a jump is investigated before going further.
