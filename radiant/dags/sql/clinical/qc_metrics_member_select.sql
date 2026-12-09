-- The members of every quality_control_metrics task: case, tenant, experiment, aliquot and strategy.
SELECT t.id                          AS task_id,
       tc.case_id                    AS case_id,
       t.tenant_code                 AS tenant_code,
       se.id                         AS seq_id,
       se.aliquot                    AS aliquot,
       se.experimental_strategy_code AS strategy
FROM {{ mapping.clinical_task }} t
JOIN {{ mapping.clinical_task_context }} tc          ON tc.task_id = t.id
JOIN {{ mapping.clinical_sequencing_experiment }} se ON se.id = tc.sequencing_experiment_id
WHERE t.task_type_code = 'quality_control_metrics'
  AND tc.case_id IS NOT NULL
ORDER BY t.id, se.id
