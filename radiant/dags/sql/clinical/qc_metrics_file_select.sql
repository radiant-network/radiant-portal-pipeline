-- The `metrics.json` documents of every quality_control_metrics task, one row per file. A file names its sample in
-- its `biosample.id`, matched to the task's members (qc_metrics_member_select.sql) once read. 2.1.0-beta.1 wrote its
-- files with no `schema_version`: they are never loaded, rather than failing every run.
SELECT thd.task_id AS task_id,
       d.url       AS url
FROM {{ mapping.clinical_task }} t
JOIN {{ mapping.clinical_task_has_document }} thd ON thd.task_id = t.id
                                                 AND thd.type = 'output'
JOIN {{ mapping.clinical_document }} d            ON d.id = thd.document_id
WHERE t.task_type_code = 'quality_control_metrics'
  AND t.pipeline_version <> '2.1.0-beta.1'
  AND d.data_type_code = 'aggqc'
  AND d.format_code = 'json'
ORDER BY thd.task_id, d.url
