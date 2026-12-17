INSERT OVERWRITE {{ mapping.starrocks_ensembl_mane_transcript }}
-- The flags are true, false or null (no tag at all), hence the COALESCE.
SELECT chromosome,
       `start`,
       `end`,
       gene_id,
       transcript_id,
       strand,
       COALESCE(is_mane_select, false)        AS is_mane_select,
       COALESCE(is_mane_plus_clinical, false) AS is_mane_plus_clinical
FROM {{ mapping.iceberg_ensembl_transcript }}
WHERE COALESCE(is_mane_select, false) OR COALESCE(is_mane_plus_clinical, false)
;
