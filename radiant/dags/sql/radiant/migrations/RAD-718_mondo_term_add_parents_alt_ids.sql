-- The direct parents (is_a) and the alternate ids of each MONDO term.
--
-- Run manually, ONCE, in the base database (mondo_term is a shared open-data table), right BEFORE the new DAGs are
-- deployed, with radiant-reannotate-open-data paused: the new mondo_term_insert.sql fails against an unmigrated
-- table, and the old one, positional, against a migrated one. StarRocks wants every generated column after the
-- ordinary ones, so the columns go before `term`, in the order of init/mondo_term_create_table.sql.
--
-- New deployments get the columns from init/mondo_term_create_table.sql and must NOT run this script. StarRocks has
-- no `ADD COLUMN IF NOT EXISTS`, so re-running it fails on the ALTER.
--
-- Issue each ALTER separately and let it reach FINISHED before the next: StarRocks rejects a second ALTER while
-- the table state is not NORMAL.
--
-- The new columns start NULL. They are filled by the next radiant-import-open-data run with force_import true (it
-- re-imports every source): its gate skips a contract source OpenDataLake did not publish again.

ALTER TABLE mondo_term ADD COLUMN parents ARRAY<VARCHAR(16)> NULL COMMENT "" AFTER name;

ALTER TABLE mondo_term ADD COLUMN alt_ids ARRAY<VARCHAR(16)> NULL COMMENT "" AFTER parents;


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW ALTER TABLE COLUMN WHERE TableName = 'mondo_term';
--       -- expect State = FINISHED
--
--   DESC mondo_term;
--       -- id, name, parents, alt_ids, term, in this order
--
-- After the open-data import:
--
--   SELECT count(*) AS should_be_zero FROM mondo_term WHERE parents IS NULL OR alt_ids IS NULL;
--   SELECT parents FROM mondo_term WHERE id = 'MONDO:0700096';
--       -- ["MONDO:0000001"], or [] when mondo is held back (RADIANT_OPEN_DATA_USE_LEGACY_TABLES)
