-- Re-import of the germline SNV tasks whose VCF carries each sample's filter in FORMAT/FT.
--
-- snv-post-processing 99f5b26 genotypes a family with `bcftools merge` and copies each member's caller filter into
-- FORMAT/FT first: the row FILTER is PASS as soon as one member passes. The occurrences loaded before this release took
-- `filter` from the row FILTER. This file marks those tasks for re-import, so that `radiant-import` loads them again
-- with the sample's own filter. Tasks of older revisions have no FT: their occurrences are already right.
--
-- WHERE. Base database (`USE <shared_db>`), once, after the deploy, with no import running.
--
--   <clinical_catalog>.<clinical_db>   RADIANT_CLINICAL_CATALOG / RADIANT_CLINICAL_DATABASE (radiant_jdbc.public by default)
--
-- LAB EMAILS. Pause `radiant-case-scheduler` before section 1, and trigger `radiant-import` manually with
-- `notify` false right after it: `radiant-case-release` emails the laboratory of every re-loaded case past
-- `processing` otherwise. Case statuses do not change: the import moves a case to `processing` from `submitted` only.


-- ---------------------------------------------------------------------------------------------------
-- 0. Check, read-only. The tasks to re-import.
-- ---------------------------------------------------------------------------------------------------

SELECT s.task_id, COUNT(DISTINCT s.case_id) AS cases, COUNT(*) AS staging_rows
FROM staging_sequencing_experiment s
JOIN <clinical_catalog>.<clinical_db>.task t ON t.id = s.task_id
WHERE s.task_type = 'radiant_germline_annotation'
  AND t.pipeline_version = '99f5b26'
  AND NOT s.deleted
GROUP BY s.task_id;


-- ---------------------------------------------------------------------------------------------------
-- 1. Re-import marks: every staging row of these tasks, every family member (one VCF per family).
--    `radiant-import` then picks them (`updated_at >= COALESCE(ingested_at, ...)`, a `retry`).
-- ---------------------------------------------------------------------------------------------------

UPDATE staging_sequencing_experiment
SET ingested_at = NULL
FROM (
    SELECT DISTINCT s.task_id
    FROM staging_sequencing_experiment s
    JOIN <clinical_catalog>.<clinical_db>.task t ON t.id = s.task_id
    WHERE s.task_type = 'radiant_germline_annotation'
      AND t.pipeline_version = '99f5b26'
      AND NOT s.deleted
) marked
WHERE staging_sequencing_experiment.task_id = marked.task_id;

--
-- Pending query, after the manual `radiant-import`:
--
--   SELECT count(*)
--   FROM staging_sequencing_experiment s
--   JOIN <clinical_catalog>.<clinical_db>.task t ON t.id = s.task_id
--   WHERE s.task_type = 'radiant_germline_annotation'
--     AND t.pipeline_version = '99f5b26'
--     AND s.updated_at >= COALESCE(s.ingested_at, '1970-01-01 00:00:00');
--       -- 0 once every marked task is loaded again
--
-- Then, in each {tenant}_tenant database:
--
--   SELECT filter = 'PASS' AS pass, count(*)
--   FROM germline__snv__occurrence
--   WHERE task_id IN (<a task_id of check 0>)
--   GROUP BY 1;
--       -- some non-PASS rows: the members whose own call was filtered
