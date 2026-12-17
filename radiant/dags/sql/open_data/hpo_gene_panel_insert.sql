INSERT OVERWRITE {{ mapping.starrocks_hpo_gene_panel }}
-- hgnc_id: the NCBI gene id of the HPO row first, then the symbol. A pre-contract table has the same data under
-- other column names.
SELECT distinct p.symbol,
       concat(p.hpo_term_name, '(', p.hpo_term_id, ')') AS panel,
       p.hpo_term_name,
       p.hpo_term_id,
       COALESCE(by_entrez.hgnc_id, by_symbol.hgnc_id) AS hgnc_id
FROM (
{% if mapping.iceberg_hpo_gene_set_is_contract %}
    SELECT h.gene_symbol AS symbol,
           h.hpo_name AS hpo_term_name,
           h.hpo_id AS hpo_term_id,
           -- The release file gives the bare number; older ones prefixed it.
           regexp_replace(CAST(h.ncbi_gene_id AS VARCHAR), '^NCBIGene:', '') AS entrez_gene_id
    FROM {{ mapping.iceberg_hpo_gene_set }} h
    WHERE h.gene_symbol IS NOT NULL AND h.hpo_name IS NOT NULL AND h.hpo_id IS NOT NULL
{% else %}
    SELECT h.symbol,
           h.hpo_term_name,
           h.hpo_term_id,
           regexp_replace(CAST(h.entrez_gene_id AS VARCHAR), '^NCBIGene:', '') AS entrez_gene_id
    FROM {{ mapping.iceberg_hpo_gene_set }} h
    WHERE h.symbol IS NOT NULL AND h.hpo_term_name IS NOT NULL AND h.hpo_term_id IS NOT NULL
{% endif %}
) p
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_entrez
       ON by_entrez.id_type = 'entrez' AND by_entrez.id = p.entrez_gene_id
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = p.symbol AND by_symbol.matched_by IN ('current', 'previous')
;
