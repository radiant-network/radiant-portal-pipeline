-- One row per (gene, germline tumour type), read from the StarRocks cosmic_gene_set table that
-- radiant-import-cosmic-gene-set loads from the COSMIC census TSV.
INSERT OVERWRITE {{ mapping.starrocks_cosmic_gene_panel }}
-- hgnc_id: the census carries no gene id that the lookup knows, so the symbol is the only key.
SELECT c.symbol,
       c.panel,
       by_symbol.hgnc_id AS hgnc_id
FROM (
    SELECT symbol,
           unnest AS panel
    FROM {{ mapping.starrocks_cosmic_gene_set }}, unnest(tumour_types_germline)
    WHERE tumour_types_germline IS NOT NULL
) c
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = c.symbol AND by_symbol.matched_by IN ('current', 'previous')
;
