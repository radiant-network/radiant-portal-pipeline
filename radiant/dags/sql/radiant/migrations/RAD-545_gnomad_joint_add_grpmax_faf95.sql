-- The gnomAD grpmax (group with the highest frequency, its AF and AN) and FAF95 max (with its genetic ancestry).
--
-- Run manually, ONCE, in the base database (gnomad_joint is a shared open-data table), right before the deploy,
-- with radiant-import-open-data and radiant-reannotate-open-data paused until the new columns are filled:
-- gnomad_insert.sql is a positional INSERT with no target column list, so the old one fails against the migrated
-- table and the new one against an unmigrated table. The columns are appended last for the same reason: the table
-- must end up in exactly the order of init/gnomad_create_table.sql.
--
-- Needs the table name gnomad_joint: run it after RAD-618_gnomad_unversioned_names.sql.
--
-- New deployments get the columns from init/gnomad_create_table.sql and must NOT run this script. StarRocks has no
-- `ADD COLUMN IF NOT EXISTS`, so re-running it fails on the ALTER.
--
-- The new columns start NULL. They are filled by the next radiant-import-open-data run with force_import true (it
-- re-imports every source): its gate skips a contract source OpenDataLake did not publish again.
--
-- The legacy view gnomad_genomes_v3 lists its columns, so it does not show the new ones.

ALTER TABLE gnomad_joint ADD COLUMN (
    grpmax VARCHAR(32) NULL COMMENT "",
    af_grpmax DOUBLE NULL COMMENT "",
    an_grpmax BIGINT NULL COMMENT "",
    faf95_max DOUBLE NULL COMMENT "",
    faf95_max_gen_anc VARCHAR(32) NULL COMMENT ""
);


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW ALTER TABLE COLUMN;
--       -- expect State = FINISHED
--
--   DESC gnomad_joint;
--       -- grpmax, af_grpmax, an_grpmax, faf95_max, faf95_max_gen_anc last, after hom.
--
-- After the open-data import:
--
--   SELECT count(*) AS should_be_non_zero FROM gnomad_joint WHERE af_grpmax IS NOT NULL;
--   SELECT count(*) AS should_be_non_zero FROM gnomad_joint WHERE faf95_max IS NOT NULL;
--       -- 0 means the import did not run.
