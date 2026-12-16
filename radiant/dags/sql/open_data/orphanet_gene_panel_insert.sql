INSERT OVERWRITE {{ mapping.starrocks_orphanet_gene_panel }}
-- hgnc_id: the HGNC id of the Orphanet row first, then its Ensembl id, then the symbol. A pre-contract table has
-- the symbol only.
SELECT o.gene_symbol as symbol,
       o.name as panel,
       o.disorder_id,
       o.type_of_inheritance as type_of_inheritance,
       array_filter(
               array_map(o.type_of_inheritance, x->
                                              case
                                                  when x = 'Autosomal recessive' THEN 'AR'
                                                  when x = 'Autosomal dominant' THEN 'AD'
                                                  when x = 'X-linked recessive' THEN 'XL'
                                                  when x = 'X-linked dominant' THEN 'XLD'
                                                  when x = 'X-linked recessive' THEN 'XLR'
                                                  when x = 'Mitochondrial inheritance' THEN 'Mi'
                                                  when x = 'Multigenic/multifactorial' THEN 'Mu'
                                                  when x = 'Oligogenic' THEN 'OG'
                                                  when x = 'Semi-dominant' THEN 'SD'
                                                  when x = 'Y-linked' THEN 'YL'
                                                  end
               ),
      x -> x is not null) as inheritance_code,
{% if mapping.iceberg_orphanet_gene_set_is_contract %}
       COALESCE(by_hgnc.hgnc_id, by_ensembl.hgnc_id, by_symbol.hgnc_id) AS hgnc_id
{% else %}
       by_symbol.hgnc_id AS hgnc_id
{% endif %}
FROM {{ mapping.iceberg_orphanet_gene_set }} o
{% if mapping.iceberg_orphanet_gene_set_is_contract %}
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_hgnc
       ON by_hgnc.id_type = 'hgnc' AND by_hgnc.id = CAST(o.HGNC_gene_id AS VARCHAR)
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_ensembl
       ON by_ensembl.id_type = 'ensembl' AND by_ensembl.id = o.ensembl_gene_id
{% endif %}
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = o.gene_symbol AND by_symbol.matched_by IN ('current', 'previous')
;

