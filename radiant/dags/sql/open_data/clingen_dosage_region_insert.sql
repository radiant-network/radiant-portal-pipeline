INSERT OVERWRITE {{ mapping.starrocks_clingen_dosage_region }}
SELECT
    isca_id,
    name,
    cytoband,
    chromosome,
    `start`,
    `end`,
    hi_score,
    ts_score,
    date_last_evaluated
FROM {{ mapping.iceberg_clingen_dosage_region }}
