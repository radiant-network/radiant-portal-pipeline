-- The germline tasks of the tenant's probands, one row per case and task. The rules that read these facts are in
-- radiant/tasks/snv_cnv_comphet/rules.py.
SELECT case_id, seq_id, task_id, part, task_type, experimental_strategy, sex
FROM {{ mapping.starrocks_staging_sequencing_experiment }}
WHERE tenant_code = %(tenant_code)s
  AND analysis_type = 'germline'
  AND family_role = 'proband'
  AND NOT deleted
