-- BayesDel (dbNSFP) and the gnomAD constraint CDS length and missense Z.
--
-- Run manually, ONCE, in the base database (both tables are shared open-data tables), right BEFORE the new DAGs
-- are deployed, with radiant-reannotate-open-data paused: dbnsfp_insert.sql and gnomad_constraint_insert.sql are
-- positional INSERTs with no target column list, so the new ones fail against an unmigrated table and the old ones
-- against a migrated one. The columns are appended last for the same reason: both tables must end up in exactly
-- the order of their init/*_create_table.sql.
--
-- New deployments get the columns from init/*_create_table.sql and must NOT run this script. StarRocks has no
-- `ADD COLUMN IF NOT EXISTS`, so re-running it fails on the ALTER.
--
-- Issue each ALTER separately and let it reach FINISHED before the next: StarRocks rejects a second ALTER while
-- the table state is not NORMAL.
--
-- The new columns start NULL. They are filled by the next radiant-import-open-data run with force_import true (it
-- re-imports every source): its gate skips a contract source OpenDataLake did not publish again. Held back on the
-- pre-contract
-- gnomad_constraint_v_2_1_1, cds_length and mis_z stay NULL.

ALTER TABLE dbnsfp ADD COLUMN (
    bayesdel_noaf_score FLOAT NULL COMMENT ""
);

ALTER TABLE gnomad_constraint ADD COLUMN (
    cds_length INT NULL COMMENT "",
    mis_z FLOAT NULL COMMENT ""
);


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW ALTER TABLE COLUMN;
--       -- expect State = FINISHED for both statements
--
--   DESC dbnsfp;
--   DESC gnomad_constraint;
--       -- bayesdel_noaf_score last in dbnsfp, after phyloP100way_vertebrate; cds_length then mis_z last in
--       -- gnomad_constraint, after loeuf.
--
-- After the open-data import:
--
--   SELECT count(*) AS should_be_non_zero FROM dbnsfp WHERE bayesdel_noaf_score IS NOT NULL;
--   SELECT count(*) AS should_be_non_zero FROM gnomad_constraint WHERE mis_z IS NOT NULL;
--       -- 0 on dbnsfp means the import did not run; 0 on gnomad_constraint also when it is held back.
