-- One row per (quality_control_metrics task, member): the facts `radiant-import-qc-metrics` decides on
-- (`decide_tasks`, radiant/tasks/qc_metrics/resolve.py). No decision here.
--
-- A candidate is a QC task with `aggqc` / `json` documents and at least one member with no row in `raw_qc_metric`
-- (`loaded` false, from the LEFT JOIN); every member of it comes back, with its flag, since a file names its member
-- only once read. A run that names tasks (`params.task_ids`) reads only those, still not loaded: a loaded task is
-- never loaded again, as a registered somatic task is never annotated again. The tenant is returned, not filtered on:
-- an excluded tenant is a reason, decided in Python. The item's last journal row comes with it: a task blocked on a
-- bad file stays blocked until it is named.
WITH metrics_json AS (
    -- Selected on the document's type fields, never its file name. 2.1.0-beta.1 wrote its files with no
    -- `schema_version`: its tasks are never candidates.
    SELECT thd.task_id            AS task_id,
           t.tenant_code          AS tenant_code,
           COUNT(DISTINCT d.url)  AS file_count
    FROM {{ mapping.clinical_task }} t
    JOIN {{ mapping.clinical_task_has_document }} thd ON thd.task_id = t.id
                                                     AND thd.type = 'output'
    JOIN {{ mapping.clinical_document }} d            ON d.id = thd.document_id
                                                     AND d.data_type_code = 'aggqc'
                                                     AND d.format_code = 'json'
    WHERE t.task_type_code = 'quality_control_metrics'
      AND t.pipeline_version <> '2.1.0-beta.1'
    GROUP BY thd.task_id, t.tenant_code
),
member AS (
    SELECT mj.task_id                    AS task_id,
           tc.case_id                    AS case_id,
           mj.tenant_code                AS tenant_code,
           se.id                         AS seq_id,
           se.aliquot                    AS aliquot,
           se.experimental_strategy_code AS strategy,
           mj.file_count                 AS file_count,
           l.seq_id IS NOT NULL          AS loaded
    FROM metrics_json mj
    JOIN {{ mapping.clinical_task_context }} tc          ON tc.task_id = mj.task_id
                                                        AND tc.case_id IS NOT NULL
    JOIN {{ mapping.clinical_sequencing_experiment }} se ON se.id = tc.sequencing_experiment_id
    LEFT JOIN (
        SELECT DISTINCT task_id, seq_id FROM {{ mapping.starrocks_staging_qc_metric }}
    ) l                                                  ON l.task_id = mj.task_id
                                                        AND l.seq_id = se.id
),
candidate AS (
    SELECT DISTINCT task_id
    FROM member
    WHERE NOT loaded
    {% if params.task_ids %}
      AND task_id IN %(task_ids)s
    {% endif %}
)
SELECT m.task_id     AS task_id,
       m.case_id     AS case_id,
       m.tenant_code AS tenant_code,
       m.seq_id      AS seq_id,
       m.aliquot     AS aliquot,
       m.strategy    AS strategy,
       m.file_count  AS file_count,
       m.loaded      AS loaded,
       {% if params.task_ids %}TRUE{% else %}FALSE{% endif %} AS named,
       ps.decision   AS last_decision,
       ps.reasons    AS last_reasons
FROM member m
JOIN candidate c                                ON c.task_id = m.task_id
LEFT JOIN {{ mapping.starrocks_pipeline_state }} ps ON ps.pipeline = 'qc_metrics'
                                                   AND ps.case_id = m.case_id
                                                   AND ps.item_key = CAST(m.task_id AS VARCHAR)
ORDER BY m.task_id, m.seq_id
