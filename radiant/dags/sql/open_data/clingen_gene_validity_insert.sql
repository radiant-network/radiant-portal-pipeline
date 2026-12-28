INSERT OVERWRITE {{ mapping.starrocks_clingen_gene_validity }}
SELECT
    g.curation_id,
    g.symbol,
    -- The current gene of ClinGen's id, merges followed; an id the lookup does not resolve keeps its row.
    l.hgnc_id,
    g.disease_label,
    g.mondo_id,
    g.moi,
    NULLIF(g.sop, '') AS sop,
    g.classification,
    g.classification_date,
    g.expert_panel,
    g.report_url
FROM {{ mapping.iceberg_clingen_gene_validity }} g
LEFT JOIN {{ mapping.starrocks_hgnc_gene_lookup }} l
       ON l.id_type = 'hgnc' AND l.id = g.hgnc_id
