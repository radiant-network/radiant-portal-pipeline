INSERT OVERWRITE {{ mapping.starrocks_ddd_gene_panel }}
-- hgnc_id: the HGNC id of the DDG2P row first, then the symbol. A pre-contract table has the symbol only.
SELECT d.symbol,
       d.disease_name as panel,
{% if mapping.iceberg_ddd_gene_set_is_contract %}
       COALESCE(by_hgnc.hgnc_id, by_symbol.hgnc_id) AS hgnc_id
{% else %}
       by_symbol.hgnc_id AS hgnc_id
{% endif %}
FROM {{ mapping.iceberg_ddd_gene_set }} d
{% if mapping.iceberg_ddd_gene_set_is_contract %}
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_hgnc
       ON by_hgnc.id_type = 'hgnc' AND by_hgnc.id = CAST(d.hgnc_id AS VARCHAR)
{% endif %}
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = d.symbol AND by_symbol.matched_by IN ('current', 'previous')
where d.disease_name is not null
;
