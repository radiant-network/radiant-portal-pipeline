INSERT OVERWRITE {{ mapping.starrocks_omim_gene_panel }}
-- hgnc_id: the gene ids of the OMIM row first, so every symbol of the row (OMIM lists the aliases too) gets the
-- gene of the row. The symbol is the fallback, and the only key of a pre-contract table.
SELECT
    o.symbol,
    o.panel,
    o.inheritance_code,
    o.inheritance,
    o.omim_gene_id,
    o.omim_phenotype_id,
{% if mapping.iceberg_omim_gene_set_is_contract %}
    COALESCE(by_entrez.hgnc_id, by_ensembl.hgnc_id, by_symbol.hgnc_id) AS hgnc_id
{% else %}
    by_symbol.hgnc_id AS hgnc_id
{% endif %}
FROM (
    SELECT
        unnest as symbol,
        phenotype.name as panel,
        phenotype.inheritance_code as inheritance_code,
        phenotype.inheritance as inheritance,
        omim_gene_id as omim_gene_id,
        phenotype.omim_id as omim_phenotype_id,
{% if mapping.iceberg_omim_gene_set_is_contract %}
        CAST(entrez_gene_id AS VARCHAR) AS entrez_gene_id,
        ensembl_gene_id,
        approved_symbol AS lookup_symbol
{% else %}
        unnest AS lookup_symbol
{% endif %}
    FROM {{ mapping.iceberg_omim_gene_set }}, unnest(symbols)
    WHERE phenotype is not null
) o
{% if mapping.iceberg_omim_gene_set_is_contract %}
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_entrez
       ON by_entrez.id_type = 'entrez' AND by_entrez.id = o.entrez_gene_id
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_ensembl
       ON by_ensembl.id_type = 'ensembl' AND by_ensembl.id = o.ensembl_gene_id
{% endif %}
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = o.lookup_symbol AND by_symbol.matched_by IN ('current', 'previous')
;
