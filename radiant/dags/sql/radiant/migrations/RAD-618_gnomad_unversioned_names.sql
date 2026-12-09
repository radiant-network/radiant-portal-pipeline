-- Remove the gnomAD version from the StarRocks names. The data does not change.
--
--   table   gnomad_genomes_v3  ->  gnomad_joint
--   column  gnomad_v3_af       ->  gnomad_af   (snv__staging_variant, snv__variant, snv__variant_partitioned)
--
-- Run manually, ONCE per database. The migration spans both scopes (radiant/tasks/data/radiant_tables.py):
--
--   base database           gnomad_genomes_v3, snv__staging_variant  (STARROCKS_OPEN_DATA_MAPPING, STARROCKS_RADIANT_BASE_MAPPING)
--   every {tenant}_tenant   snv__variant, snv__variant_partitioned   (STARROCKS_RADIANT_PER_TENANT_MAPPING)
--
-- `USE` each database in turn and run only its block. A single-tenant deployment runs both blocks in the base
-- database. Needs StarRocks 3.3.2+ for RENAME COLUMN.
--
-- A rename keeps the column position: snv_staging_variant_insert.sql and snv_variant_insert.sql are positional
-- INSERTs, and snv_variant_part_insert_part.sql copies `v.*` into snv__variant_partitioned.
--
-- Run it in the deploy window, with radiant-import, radiant-import-open-data and radiant-reannotate-open-data
-- paused and no import running: the old DAGs fail against the renamed schema, the new ones against the old one.
-- The old portal backend and MCP read gnomad_v3_af, so deploy the new ones in the same window.
--
-- New deployments get the new names from init/*_create_table.sql and must NOT run this script. Re-running a
-- RENAME fails once it is done, so after a partial run, skip the statements already applied (check with DESC).


-- ---------------------------------------------------------------------------------------------------
-- Base database.
-- ---------------------------------------------------------------------------------------------------

ALTER TABLE gnomad_genomes_v3 RENAME gnomad_joint;

ALTER TABLE snv__staging_variant RENAME COLUMN gnomad_v3_af TO gnomad_af;

-- Keeps the old table name readable for ad hoc queries and readers not yet moved to gnomad_joint. Not in the init
-- DDL. Non-admin users read it only once the portal's refresh-tenants has created the Ranger policy
-- sr_access_shared_gnomad_legacy_view. Drop it once nothing reads the old name: DROP VIEW IF EXISTS gnomad_genomes_v3;
CREATE VIEW IF NOT EXISTS gnomad_genomes_v3 AS
SELECT locus_id, af, ac, an, hom
FROM gnomad_joint;


-- ---------------------------------------------------------------------------------------------------
-- Every {tenant}_tenant database.
-- ---------------------------------------------------------------------------------------------------

ALTER TABLE snv__variant RENAME COLUMN gnomad_v3_af TO gnomad_af;

ALTER TABLE snv__variant_partitioned RENAME COLUMN gnomad_v3_af TO gnomad_af;


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   DESC gnomad_joint;
--   DESC snv__staging_variant;
--   DESC snv__variant;
--   DESC snv__variant_partitioned;
--       -- each matches its init/*_create_table.sql: gnomad_af sits where gnomad_v3_af was, before topmed_af.
--
--   SELECT count(*) FROM gnomad_genomes_v3;
--   SELECT count(*) FROM gnomad_joint;
--       -- the same count, not zero.
--
-- Rollback, the data being unchanged: DROP VIEW gnomad_genomes_v3, then the same statements with the names swapped.
