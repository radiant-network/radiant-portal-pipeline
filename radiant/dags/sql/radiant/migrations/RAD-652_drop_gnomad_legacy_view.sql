-- Drops the legacy view gnomad_genomes_v3 on gnomad_joint, which nothing reads.
--
-- Run manually, ONCE, in the base database (the view sits next to gnomad_joint), after the deploy. Harmless where
-- the view does not exist.


DROP VIEW IF EXISTS gnomad_genomes_v3;


-- ---------------------------------------------------------------------------------------------------
-- Post-check, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW FULL TABLES LIKE 'gnomad_genomes_v3';
--       -- no row.
--
--   SELECT count(*) FROM gnomad_joint;
--       -- unchanged, not zero.
