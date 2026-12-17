-- One row per (gene, germline tumour type), read from the StarRocks cosmic_gene_set table that
-- radiant-import-cosmic-gene-set loads from the COSMIC census TSV.
INSERT OVERWRITE {{ mapping.starrocks_cosmic_gene_panel }}
-- hgnc_id: the Entrez then the Ensembl id the census lists in its synonyms, then the symbol. An all-digit synonym
-- is read as the Entrez id. A gene with several ids of one kind is not resolved by that kind.
WITH ids AS (
    SELECT symbol,
           IF(count(DISTINCT entrez_gene_id) = 1, max(entrez_gene_id), NULL) AS entrez_gene_id,
           IF(count(DISTINCT ensembl_gene_id) = 1, max(ensembl_gene_id), NULL) AS ensembl_gene_id
    FROM (
        SELECT symbol,
               IF(unnest REGEXP '^[0-9]+$', unnest, NULL) AS entrez_gene_id,
               -- The census gives the versioned id, the lookup the bare one.
               IF(unnest REGEXP '^ENSG[0-9]+', regexp_replace(unnest, '\\.[0-9]+$', ''), NULL) AS ensembl_gene_id
        FROM {{ mapping.starrocks_cosmic_gene_set }}, unnest(synonyms)
    ) s
    GROUP BY symbol
)
SELECT c.symbol,
       c.panel,
       COALESCE(by_entrez.hgnc_id, by_ensembl.hgnc_id, by_symbol.hgnc_id) AS hgnc_id
FROM (
    SELECT symbol,
           unnest AS panel
    FROM {{ mapping.starrocks_cosmic_gene_set }}, unnest(tumour_types_germline)
    WHERE tumour_types_germline IS NOT NULL
) c
LEFT JOIN ids i ON i.symbol = c.symbol
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_entrez
       ON by_entrez.id_type = 'entrez' AND by_entrez.id = i.entrez_gene_id
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_ensembl
       ON by_ensembl.id_type = 'ensembl' AND by_ensembl.id = i.ensembl_gene_id
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = c.symbol AND by_symbol.matched_by IN ('current', 'previous')
;
