INSERT OVERWRITE {{ mapping.starrocks_spliceai }}
SELECT
    COALESCE(GET_VARIANT_ID(s.chromosome, s.start, s.reference, s.alternate), v.locus_id) as locus_id,
    s.symbol,
    s.max_score.ds AS spliceai_ds,
    s.max_score.type AS spliceai_type,
    by_symbol.hgnc_id AS hgnc_id
FROM {{ mapping.iceberg_spliceai }} s
LEFT JOIN {{ mapping.starrocks_variant_lookup }} v ON s.locus_hash = v.locus_hash
-- SpliceAI names its genes by symbol only. [BROADCAST]: the lookup is the small side.
LEFT JOIN [BROADCAST] {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = s.symbol AND by_symbol.matched_by IN ('current', 'previous')
WHERE s.chromosome in
    ('1', '2', '3', '4', '5', '6', '7', '8', '9', '10', '11', '12', '13', '14', '15', '16', '17', '18', '19', '20',
    '21', '22', 'X', 'Y', 'M')
