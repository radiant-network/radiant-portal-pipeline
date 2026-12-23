INSERT OVERWRITE {{ mapping.starrocks_mondo_term }} (id, name, parents, alt_ids)
{% if mapping.iceberg_mondo_term_is_contract %}
SELECT id, name, coalesce(parents, []), coalesce(alt_ids, [])
{% else %}
SELECT id, name, CAST([] AS ARRAY<VARCHAR(16)>), CAST([] AS ARRAY<VARCHAR(16)>)
{% endif %}
FROM {{ mapping.iceberg_mondo_term }}
;
