INSERT OVERWRITE {{ mapping.starrocks_hpo_term }} (id, name, parents, alt_ids, name_en, name_fr)
{% if mapping.iceberg_hpo_term_is_contract %}
-- The source keeps the French names as published, some in lowercase. upper() can leave accented letters unchanged.
SELECT id, name, coalesce(parents, []), coalesce(alt_ids, []), name,
       concat(
           CASE substr(name_fr, 1, 1)
               WHEN 'é' THEN 'É' WHEN 'è' THEN 'È' WHEN 'ê' THEN 'Ê' WHEN 'à' THEN 'À' WHEN 'â' THEN 'Â'
               WHEN 'î' THEN 'Î' WHEN 'ô' THEN 'Ô' WHEN 'û' THEN 'Û' WHEN 'ç' THEN 'Ç' WHEN 'œ' THEN 'Œ'
               ELSE upper(substr(name_fr, 1, 1))
           END,
           substr(name_fr, 2)
       )
{% else %}
SELECT id, name, CAST([] AS ARRAY<VARCHAR(16)>), CAST([] AS ARRAY<VARCHAR(16)>), name, NULL
{% endif %}
FROM {{ mapping.iceberg_hpo_term }}
;
