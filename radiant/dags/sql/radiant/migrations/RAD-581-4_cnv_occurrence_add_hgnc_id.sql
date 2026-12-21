-- RAD-581: the HGNC ids of the genes a CNV overlaps, on both CNV occurrence tables.
--
--   hgnc_id   ARRAY<VARCHAR(32)>   one element per gene of `symbol`, same order. A NULL element is a gene with
--                                  no HGNC id: it keeps its place, so the two arrays stay aligned.
--
-- Both arrays come from the overlap with ensembl_gene, at import and at re-annotation. They are now sorted by
-- gene name, which is what keeps them aligned: `symbol` holds the same genes as before, in that order.
--
-- Run manually, ONCE in every {tenant}_tenant database: both tables are per tenant
-- (STARROCKS_RADIANT_PER_TENANT_MAPPING, radiant/tasks/data/radiant_tables.py). A single-tenant deployment keeps
-- them in the base database.
--
-- The column is appended, so no `AFTER`. That position is required: the inserts are positional, with no target
-- column list. Each table must end up in the order declared by its init/*_create_table.sql.
--
-- New deployments get the column from the init files and must NOT run this script. Re-running an ALTER fails
-- on the duplicate column: check with DESC first.
--
-- Issue each ALTER separately and let it reach FINISHED before the next.
--
-- Prerequisite: `hgnc_id` on ensembl_gene (RAD-581-2_reference_tables_add_hgnc_id.sql). Without the column the
-- new statements fail. With the column still NULL (no forced radiant-import-open-data yet), they run and write
-- arrays of NULL elements.
--
-- Order of the rollout, in each environment, with no import running:
--
--   1. Run the ALTERs below, and deploy the new DAGs right after. Between the two, an old insert fails
--      against a new table and a new insert against an old one.
--   2. Run radiant-reannotate-open-data with force_reannotation on. It fills `hgnc_id` on the existing rows.
--      Until then they keep a NULL `hgnc_id`. One forced run covers this migration and
--      RAD-581-3_snv_tables_add_hgnc_id.sql when both are deployed.


ALTER TABLE germline__cnv__occurrence
    ADD COLUMN hgnc_id ARRAY<VARCHAR(32)> NULL COMMENT "HGNC id of each gene of `symbol`, same order. NULL element when the gene has no HGNC id.";

ALTER TABLE somatic__cnv__occurrence
    ADD COLUMN hgnc_id ARRAY<VARCHAR(32)> NULL COMMENT "HGNC id of each gene of `symbol`, same order. NULL element when the gene has no HGNC id.";


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only, in each {tenant}_tenant database.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW ALTER TABLE COLUMN FROM <tenant>_tenant;
--       -- expect State = FINISHED for both statements
--
--   DESC germline__cnv__occurrence;
--   DESC somatic__cnv__occurrence;
--       -- hgnc_id must be the last column
--
-- After the forced re-annotation:
--
--   SELECT count(*) AS total, count(symbol) AS with_symbol, count(hgnc_id) AS with_hgnc_id,
--          sum(array_length(symbol)) AS genes, sum(array_length(array_filter(x -> x IS NOT NULL, hgnc_id))) AS genes_with_hgnc_id
--   FROM germline__cnv__occurrence;
--       -- with_hgnc_id = with_symbol. genes_with_hgnc_id / genes close to the share of ensembl_gene rows
--       -- that have an hgnc_id. Same query on somatic__cnv__occurrence.
--
--   SELECT count(*) FROM germline__cnv__occurrence WHERE array_length(symbol) != array_length(hgnc_id);
--       -- 0: the arrays are aligned. Same query on somatic__cnv__occurrence.
