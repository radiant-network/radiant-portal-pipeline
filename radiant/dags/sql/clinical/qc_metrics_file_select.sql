-- The `metrics.json` documents of the QC tasks decided `run` (`task_ids`), one row per file, selected on their type
-- fields. A file names its member in its `biosample.id`, matched once read.
SELECT thd.task_id AS task_id,
       d.url       AS url
FROM {{ mapping.clinical_task_has_document }} thd
JOIN {{ mapping.clinical_document }} d ON d.id = thd.document_id
WHERE thd.task_id IN %(task_ids)s
  AND thd.type = 'output'
  AND d.data_type_code = 'aggqc'
  AND d.format_code = 'json'
ORDER BY thd.task_id, d.url
