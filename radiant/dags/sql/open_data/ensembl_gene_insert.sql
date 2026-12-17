INSERT OVERWRITE {{ mapping.starrocks_ensembl_gene }}
-- hgnc_id: the Ensembl gene id first, then the gene name as a symbol.
SELECT
    g.gene_id,
    g.chromosome,
    g.start,
    g.end,
    g.version,
    g.type,
    g.strand,
    g.phase,
    g.name,
    g.alias,
    g.biotype,
    g.ccdsid,
    g.constitutive,
    g.description,
    g.ensembl_end_phase,
    g.ensembl_phase,
    g.external_name,
    g.logic_name,
    g.length,
    COALESCE(by_ensembl.hgnc_id, by_symbol.hgnc_id) AS hgnc_id
FROM {{ mapping.iceberg_ensembl_gene }} g
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_ensembl
       ON by_ensembl.id_type = 'ensembl' AND by_ensembl.id = g.gene_id
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} by_symbol
       ON by_symbol.id_type = 'symbol' AND by_symbol.id = g.name AND by_symbol.matched_by IN ('current', 'previous')
WHERE g.name IS NOT NULL
;
