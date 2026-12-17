-- RAD-521 — a case's study is optional, and the ETL no longer reads it.
--
-- The radiant-portal migration 000056_rename_project_to_study renames project to study and cases.project_id to
-- cases.study_id. The deployed pipeline_case view reads both: from that portal release until it is re-created, every
-- query on it fails (radiant-import, the germline SNV and CNV post-processing, the somatic SNV annotation, the QC, the
-- case release), and so does the creation of a view built on it (case_member, importable_task...). The new definition
-- reads neither, and the batch PATCH of this release sends no project_code.
--
-- WHERE. Base database (`USE <shared_db>`), once. Substitute the placeholder before a run:
--   <shared_db>          the base database, that holds pipeline_case
--
-- WHEN. Section 1 before the ETL deploy, after the portal release, and before any run of the Init StarRocks Base
-- Tables DAG of this release. Section 2 after the ETL deploy. radiant-case-scheduler paused throughout.


-- ---------------------------------------------------------------------------------------------------
-- 1. `CREATE VIEW IF NOT EXISTS` keeps the old definition: drop it. The views that read pipeline_case
--    (current_experiment, case_member, importable_task, the staging views) read none of the dropped columns.
-- ---------------------------------------------------------------------------------------------------

DROP VIEW IF EXISTS pipeline_case;


-- ---------------------------------------------------------------------------------------------------
-- 2. Run the "Radiant - Init StarRocks Base Tables" DAG with the `udf_release_version` in use: it re-creates the view.
--    The DAG also replaces the global GET_VARIANT_ID / GET_CNV_ID UDFs from that parameter. One run after section 1
--    is enough, whichever note of the release asks for it.
-- ---------------------------------------------------------------------------------------------------

--
--   SHOW CREATE VIEW pipeline_case;
--       -- no project_id, no project_code, no join on project
--   SELECT COUNT(*) FROM importable_task;
--       -- succeeds
