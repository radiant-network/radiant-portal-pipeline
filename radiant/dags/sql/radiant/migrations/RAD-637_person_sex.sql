-- RAD-637 — the patient's sex moves to the person table of the portal database.
--
-- The radiant-portal migration add_person moves jhn, date_of_birth, first_name, last_name and sex_code from
-- patient to person, and gives patient a person_id. The case_member and importable_task views read p.sex_code: from
-- that portal release until they are re-created, every query on them fails on the missing column (radiant-import,
-- the germline SNV and CNV post-processing, the QC). The two somatic QC queries need nothing here: they are not views,
-- they ship with the code.
--
-- WHERE. Base database (`USE <shared_db>`), once. Substitute the placeholder before a run:
--   <shared_db>          the base database, that holds case_member and importable_task
--
-- WHEN. After the ETL deploy, and once the portal API, worker and toolbox images are at that portal release:
-- re-created before it, the views fail on the missing person table. radiant-case-scheduler paused.


-- ---------------------------------------------------------------------------------------------------
-- 1. `CREATE VIEW IF NOT EXISTS` keeps the old definitions: drop them (importable_task reads case_member, so it goes
--    first).
-- ---------------------------------------------------------------------------------------------------

DROP VIEW IF EXISTS importable_task;
DROP VIEW IF EXISTS case_member;


-- ---------------------------------------------------------------------------------------------------
-- 2. Run the "Radiant - Init StarRocks Base Tables" DAG with the `udf_release_version` in use: it re-creates the two
--    views. The DAG also replaces the global GET_VARIANT_ID / GET_CNV_ID UDFs from that parameter.
-- ---------------------------------------------------------------------------------------------------

--
--   SHOW CREATE VIEW case_member;
--   SHOW CREATE VIEW importable_task;
--       -- both join person ON person.id = patient.person_id, and read sex_code from it
