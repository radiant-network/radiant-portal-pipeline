INSERT OVERWRITE {{ mapping.starrocks_hpo_term }} (id, name, parents, alt_ids)
{% if mapping.iceberg_hpo_term_is_contract %}
SELECT id, name, coalesce(parents, []), coalesce(alt_ids, [])
{% else %}
SELECT id, name, CAST([] AS ARRAY<VARCHAR(16)>), CAST([] AS ARRAY<VARCHAR(16)>)
{% endif %}
FROM {{ mapping.iceberg_hpo_term }}
;
