INSERT OVERWRITE {{ mapping.starrocks_clingen_dosage_gene }}
SELECT
    g.ncbi_gene_id,
    g.symbol,
    -- An NCBI id the lookup does not resolve keeps its row, with no hgnc_id.
    l.hgnc_id,
    g.cytoband,
    g.chromosome,
    g.`start`,
    g.`end`,
    g.hi_score,
    g.ts_score,
    g.date_last_evaluated
FROM {{ mapping.iceberg_clingen_dosage_gene }} g
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} l
       ON l.id_type = 'entrez' AND l.id = CAST(g.ncbi_gene_id AS STRING)
