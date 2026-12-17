-- RAD-287. The cases the pipelines may look at: one row per case whose status is not ignored. A draft or
-- revoked case does not exist for the ETL: a revoked case is often one left alone on purpose, and admitting
-- it would resurrect every one of them nightly. The case type decides which rules apply to it.
--
-- `pipeline_ignored_case_statuses` is rendered when the view is created: changing the list means
-- re-creating this view (drop it, re-run the Init StarRocks Base Tables DAG).
CREATE VIEW IF NOT EXISTS {{ mapping.starrocks_pipeline_case }} AS
SELECT c.id                AS case_id,
       c.case_type_code    AS case_type,
       c.status_code       AS status_code,
       c.tenant_code       AS tenant_code,
       c.submitter_case_id AS submitter_case_id,
       c.primary_condition AS primary_condition,
       c.proband_id        AS proband_id,
       c.priority_code     AS priority_code
FROM {{ mapping.clinical_case }} c
WHERE c.status_code NOT IN ({{ mapping.pipeline_ignored_case_statuses }})
