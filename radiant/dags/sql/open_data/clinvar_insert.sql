INSERT OVERWRITE {{ mapping.starrocks_clinvar }}
-- geneinfo is `SYMBOL:ncbi_id|SYMBOL:ncbi_id`: the HGNC ids come from the NCBI ids, never from the symbols.
WITH gene_ids AS (
    SELECT g.locus_hash, array_sort(array_agg(DISTINCT l.hgnc_id)) AS hgnc_id
    FROM (
        SELECT locus_hash, split_part(unnest, ':', 2) AS entrez_gene_id
        FROM {{ mapping.iceberg_clinvar }}, unnest(split(geneinfo, '|'))
        WHERE geneinfo IS NOT NULL
    ) g
    JOIN {{ mapping.starrocks_hgnc_gene_lookup }} l ON l.id_type = 'entrez' AND l.id = g.entrez_gene_id
    GROUP BY g.locus_hash
)
SELECT
    COALESCE(GET_VARIANT_ID(c.chromosome, c.start, c.reference, c.alternate), v.locus_id) as locus_id,
    c.chromosome,
    c.start,
    c.end,
    c.reference,
    c.alternate,
    c.interpretations,
    c.name,
    c.clin_sig,
    c.clin_sig_conflict,
    c.af_exac,
    c.clnvcso,
    c.geneinfo,
    c.clnsigincl,
    c.clnvi,
    c.clndisdb,
    c.clnrevstat,
    c.alleleid,
    c.origin,
    c.clndnincl,
    c.rs,
    c.dbvarid,
    c.af_tgp,
    c.clnvc,
    c.clnhgvs,
    c.mc,
    c.af_esp,
    c.clndisdbincl,
    c.conditions,
    c.inheritance,
    c.locus,
    c.locus_hash,
    gi.hgnc_id
FROM {{ mapping.iceberg_clinvar }} c
LEFT JOIN {{ mapping.starrocks_variant_lookup }} v ON c.locus_hash = v.locus_hash
LEFT JOIN gene_ids gi ON gi.locus_hash = c.locus_hash
