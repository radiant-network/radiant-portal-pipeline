INSERT OVERWRITE {{ mapping.starrocks_ddd_gene_panel }}
-- hgnc_id: the HGNC id of the DDG2P row first, then the symbol. A pre-contract table has the same columns.
SELECT d.symbol,
       d.disease_name as panel,
       COALESCE(by_hgnc.hgnc_id, by_symbol.hgnc_id) AS hgnc_id
FROM {{ mapping.iceberg_ddd_gene_set }} d
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_hgnc
       ON by_hgnc.id_type = 'hgnc' AND by_hgnc.id = CAST(d.hgnc_id AS VARCHAR)
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = d.symbol AND by_symbol.matched_by IN ('current', 'previous')
where d.disease_name is not null
;
