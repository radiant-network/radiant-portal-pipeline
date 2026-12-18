-- Every CNV call of some tasks, with its frequencies.
SELECT o.seq_id, o.task_id, o.cnv_id, o.chromosome, o.`start`, o.`end`, o.cn, o.cipos, o.ciend, o.filter, o.gnomad_af,
       o.parental_origin, f.pf_wgs_not_affected, f.pf_wxs_not_affected
FROM {{ mapping.starrocks_germline_cnv_occurrence }} o
LEFT JOIN {{ mapping.starrocks_germline_cnv_variant_frequency }} f ON f.cnv_id = o.cnv_id
WHERE o.part IN %(parts)s
  AND o.seq_id IN %(seq_ids)s
  AND o.task_id IN %(task_ids)s
