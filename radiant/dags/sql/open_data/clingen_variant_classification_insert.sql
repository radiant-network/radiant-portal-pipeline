INSERT OVERWRITE {{ mapping.starrocks_clingen_variant_classification }}
SELECT
    v.uuid,
    c.locus_id,
    v.variation_id,
    v.caid,
    v.variation_name,
    v.hgvs,
    v.symbol,
    v.disease,
    v.mondo_id,
    v.moi,
    v.classification,
    v.criteria,
    v.pmids,
    v.expert_panel,
    v.approval_date,
    v.published_date,
    v.retracted,
    v.url
FROM {{ mapping.iceberg_clingen_variant_classification }} v
-- clinvar has no key on name: the lowest locus keeps one row per classification, the same at every import.
LEFT JOIN (
    SELECT name, MIN(locus_id) AS locus_id
    FROM {{ mapping.starrocks_clinvar }}
    GROUP BY name
) c ON c.name = CAST(v.variation_id AS STRING)
