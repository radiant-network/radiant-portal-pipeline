-- The SNV x CNV compound het pairs of the tenant's probands, one row per SNV x CNV x gene, with the status of the pair
-- and the rule that gave it. Every rule is in three views of the tenant database (sql/radiant/init/): the CNV sides
-- (germline__snv_cnv__comphet_cnv), the SNV sides (_snv) and the pairs with their status (_pair). Query them to see
-- why a pair is there or not.
--
-- A full rebuild of the tenant, like the CNV frequencies it reads: a re-imported task replaces its pairs, a deleted
-- one loses them, and an import that moves a frequency across 0.05 adds or removes the pairs of every part.
INSERT OVERWRITE {{ mapping.starrocks_germline_snv_cnv_comphet }}
-- DISTINCT: two cases can share the tasks of both sides.
SELECT DISTINCT part, seq_id, snv_task_id, locus_id, cnv_task_id, cnv_id, symbol, status, status_rule
FROM {{ mapping.starrocks_germline_snv_cnv_comphet_pair }}
-- T6 (cis) is not reported.
WHERE status_rule <> 'T6'
  -- The staging table is shared: the tenant's cases only.
  AND tenant_code = %(tenant_code)s
;
