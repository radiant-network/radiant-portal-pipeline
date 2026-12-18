-- The SNV calls of some tasks on some MANE transcripts, one row per call and transcript, with their frequencies and
-- their consequence. The last condition is for volume only: it drops the intronic and upstream variants that no rule
-- can keep. Every rule, the impact one included, is in radiant/tasks/snv_cnv_comphet/rules.py.
SELECT o.part, o.seq_id, o.task_id, o.locus_id, o.filter, o.gq, o.ad_alt, o.ad_total, o.ad_ratio, o.zygosity,
       o.parental_origin, v.chromosome, v.`start`, v.gnomad_af, v.germline_pf_wgs_not_affected AS pf_wgs_not_affected,
       v.germline_pf_wxs_not_affected AS pf_wxs_not_affected, c.symbol, c.transcript_id, c.vep_impact, c.consequences,
       c.spliceai_ds
FROM {{ mapping.starrocks_germline_snv_occurrence }} o
JOIN {{ mapping.starrocks_snv_variant }} v ON v.locus_id = o.locus_id
JOIN {{ mapping.starrocks_snv_consequence }} c ON c.locus_id = o.locus_id
WHERE o.part IN %(parts)s
  AND o.seq_id IN %(seq_ids)s
  AND o.task_id IN %(task_ids)s
  AND c.transcript_id IN %(transcript_ids)s
  AND (c.is_mane_select OR c.is_mane_plus)
  AND (COALESCE(c.vep_impact, '') <> 'MODIFIER' OR c.spliceai_ds > %(min_spliceai_ds)s)
