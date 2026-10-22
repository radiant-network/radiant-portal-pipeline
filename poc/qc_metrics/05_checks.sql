/* POC sequencing QC checks for case @case_id (set by run.sh): raw row counts per seq/module/source, relatedness, the
 * raw metrics the normalisation reads (WGS keys) for the case's lowest seq_id (900001 = NA12878 for case 900001), and
 * the canonical rows (what the backend reads). */
SELECT seq_id, sample_name, module, source, COUNT(*) AS n_rows
FROM cbtn_tenant.germline__qc_metric_raw WHERE case_id = @case_id
GROUP BY seq_id, sample_name, module, source ORDER BY seq_id, module, source;

SELECT source, COUNT(*) AS n_rows FROM cbtn_tenant.germline__qc_metric_raw WHERE case_id = @case_id GROUP BY source;

SELECT * FROM cbtn_tenant.germline__qc_relatedness WHERE case_id = @case_id ORDER BY seq_id_a, seq_id_b;

WITH wanted AS (
    SELECT 'dragen_ploidy' AS module, 'Ploidy estimation' AS metric UNION ALL
    SELECT 'dragen_ploidy', 'X / Autosomal ratio' UNION ALL
    SELECT 'dragen_ploidy', 'Y / Autosomal ratio' UNION ALL
    SELECT 'dragen_map_metrics', 'Estimated sample contamination' UNION ALL
    SELECT 'dragen_map_metrics', 'Total input reads' UNION ALL
    SELECT 'dragen_map_metrics', 'Mapped reads' UNION ALL
    SELECT 'dragen_map_metrics', 'Number of unique reads (excl. duplicate marked reads)' UNION ALL
    SELECT 'dragen_map_metrics', 'Number of unique reads (excl. duplicate marked reads) pct' UNION ALL
    SELECT 'dragen_map_metrics', 'Number of duplicate marked reads' UNION ALL
    SELECT 'dragen_map_metrics', 'Number of duplicate marked reads pct' UNION ALL
    SELECT 'dragen_map_metrics', 'Properly paired reads' UNION ALL
    SELECT 'dragen_map_metrics', 'Estimated read length' UNION ALL
    SELECT 'dragen_map_metrics', 'Insert length: median' UNION ALL
    SELECT 'dragen_map_metrics', 'Reads with MAPQ [40:inf)' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'Average alignment coverage over genome' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'Average autosomal coverage over genome' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'Median autosomal coverage over genome' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'Mean/Median autosomal coverage ratio over genome' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'PCT of genome with coverage [15x:inf)' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'PCT of genome with coverage [20x:inf)' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'PCT of genome with coverage [50x:inf)' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'PCT of genome with coverage [100x:inf)' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'Uniformity of coverage (PCT > 0.2*mean) over genome' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'Uniformity of coverage (PCT > 0.4*mean) over genome' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'Median chr X coverage (ignore 0x regions) over genome' UNION ALL
    SELECT 'dragen_wgs_cov_metrics', 'Median chr Y coverage (ignore 0x regions) over genome' UNION ALL
    SELECT 'dragen_gvcf_metrics', 'Total' UNION ALL
    SELECT 'dragen_gvcf_metrics', 'SNPs' UNION ALL
    SELECT 'dragen_gvcf_metrics', 'Ti/Tv ratio' UNION ALL
    SELECT 'dragen_gvcf_metrics', 'Het/Hom ratio' UNION ALL
    SELECT 'dragen_gvcf_metrics', 'Insertions' UNION ALL
    SELECT 'dragen_gvcf_metrics', 'Deletions' UNION ALL
    SELECT 'dragen_gvcf_metrics', 'Percent Callability' UNION ALL
    SELECT 'dragen_gvcf_metrics', 'Percent Autosome Callability' UNION ALL
    SELECT 'dragen_vc_metrics', 'Percent Callability' UNION ALL
    SELECT 'dragen_vc_metrics', 'Percent Autosome Callability' UNION ALL
    SELECT 'dragen_cnv_metrics', 'Number of passing amplifications' UNION ALL
    SELECT 'dragen_cnv_metrics', 'Number of passing deletions' UNION ALL
    SELECT 'qc_general_status', 'Contamination' UNION ALL
    SELECT 'qc_general_status', 'Sex Check'
)
SELECT w.module, w.metric, m.value_double, m.value_string, IF(m.metric IS NULL, 'ABSENT', '') AS absent
FROM wanted w
LEFT JOIN (SELECT * FROM cbtn_tenant.germline__qc_metric_raw WHERE case_id = @case_id
      AND seq_id = (SELECT MIN(seq_id) FROM cbtn_tenant.germline__qc_metric_raw WHERE case_id = @case_id)) m
  ON m.module = w.module AND m.metric = w.metric
ORDER BY w.module, w.metric;

/* any metric anywhere whose key mentions contamination or cnv */
SELECT DISTINCT module, metric FROM cbtn_tenant.germline__qc_metric_raw
WHERE case_id = @case_id AND (LOWER(metric) LIKE '%contamin%' OR LOWER(metric) LIKE '%cnv%' OR LOWER(metric) LIKE '%amplification%');

/* canonical rows: keys per sequencing, then every key of the lowest seq_id */
SELECT seq_id, COUNT(*) AS n_keys, MAX(IF(`key` = 'strategy', value_text, NULL)) AS strategy
FROM cbtn_tenant.germline__qc_metric WHERE case_id = @case_id GROUP BY seq_id ORDER BY seq_id;

SELECT `key`, value_number, value_text, source, origin FROM cbtn_tenant.germline__qc_metric
WHERE case_id = @case_id AND seq_id = (SELECT MIN(seq_id) FROM cbtn_tenant.germline__qc_metric WHERE case_id = @case_id)
ORDER BY `key`;
