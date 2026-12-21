-- The English and French names of each HPO term.
--
-- Run manually, ONCE, in the base database (hpo_term is a shared open-data table), BEFORE the new DAGs are
-- deployed: the new hpo_term_insert.sql fails against an unmigrated table. The old one names its columns, so it
-- keeps working on the migrated table and leaves the new columns NULL. StarRocks wants every generated column after
-- the ordinary ones, so the columns go before `term`, in the order of init/hpo_term_create_table.sql.
--
-- New deployments get the columns from init/hpo_term_create_table.sql and must NOT run this script. StarRocks has
-- no `ADD COLUMN IF NOT EXISTS`, so re-running it fails on the ALTER.
--
-- Issue each ALTER separately and let it reach FINISHED before the next: StarRocks rejects a second ALTER while
-- the table state is not NORMAL.
--
-- The new columns start NULL. They are filled by the next radiant-import-open-data run with force_import true (it
-- re-imports every source): its gate skips a contract source OpenDataLake did not publish again.

ALTER TABLE hpo_term ADD COLUMN name_en VARCHAR(65533) NULL COMMENT "" AFTER alt_ids;

ALTER TABLE hpo_term ADD COLUMN name_fr VARCHAR(65533) NULL COMMENT "" AFTER name_en;


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW ALTER TABLE COLUMN WHERE TableName = 'hpo_term';
--       -- expect State = FINISHED
--
--   DESC hpo_term;
--       -- id, name, parents, alt_ids, name_en, name_fr, term, in this order
--
-- After the open-data import:
--
--   SELECT count(*) AS should_be_zero FROM hpo_term WHERE name_en IS NULL OR name_en <> name;
--   SELECT count(name_fr) AS about_12300 FROM hpo_term;
