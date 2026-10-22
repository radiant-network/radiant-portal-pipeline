/* Sanity checks on cbtn_tenant.germline__gene_coverage */

SELECT 'rows per seq' AS chk, seq_id, task_id, count(*) AS n,
       sum(gene LIKE '%\\_chr%') AS suffix_rows, sum(gene LIKE 'ENSG%') AS ensg_rows,
       count(chromosome) AS with_chr, count(start) AS with_coords
FROM cbtn_tenant.germline__gene_coverage GROUP BY seq_id, task_id ORDER BY seq_id;

SELECT 'duplicates (expect 0)' AS chk, count(*) AS n FROM (
    SELECT seq_id, task_id, gene FROM cbtn_tenant.germline__gene_coverage
    GROUP BY seq_id, task_id, gene HAVING count(*) > 1) d;

SELECT 'fractions out of [0,1] or NULL (expect 0)' AS chk, count(*) AS n
FROM cbtn_tenant.germline__gene_coverage
WHERE NOT (coverage_5x BETWEEN 0 AND 1 AND coverage_15x BETWEEN 0 AND 1 AND coverage_30x BETWEEN 0 AND 1
       AND coverage_50x BETWEEN 0 AND 1 AND coverage_100x BETWEEN 0 AND 1 AND coverage_200x BETWEEN 0 AND 1
       AND coverage_300x BETWEEN 0 AND 1 AND coverage_400x BETWEEN 0 AND 1 AND coverage_500x BETWEEN 0 AND 1
       AND coverage_1000x BETWEEN 0 AND 1)
   OR average_coverage IS NULL OR size IS NULL;

SELECT 'non-monotonic coverage (expect 0)' AS chk, count(*) AS n
FROM cbtn_tenant.germline__gene_coverage
WHERE coverage_5x < coverage_15x OR coverage_15x < coverage_30x OR coverage_30x < coverage_50x
   OR coverage_50x < coverage_100x OR coverage_100x < coverage_200x;

SELECT 'sample rows' AS chk, seq_id, gene, symbol, ensembl_gene_id, chromosome, start, `end`, size,
       round(average_coverage, 2) AS avg_cov, coverage_5x, coverage_15x, coverage_30x, coverage_100x
FROM cbtn_tenant.germline__gene_coverage
WHERE seq_id = 900001
  AND (gene IN ('BRCA1', 'TP53', 'AKAP17A_chrX', 'AKAP17A_chrY')
       OR gene = (SELECT min(gene) FROM cbtn_tenant.germline__gene_coverage WHERE seq_id = 900001 AND gene LIKE 'ENSG%'))
ORDER BY gene;

SELECT 'BRCA1 across seqs' AS chk, seq_id, round(average_coverage, 2) AS avg_cov, coverage_15x, coverage_30x, coverage_100x
FROM cbtn_tenant.germline__gene_coverage WHERE gene = 'BRCA1' ORDER BY seq_id;

/* Status rule from the contract (depth 15, completeness 1.0), per seq */
SELECT 'status d15 c1.0' AS chk, seq_id, status, count(*) AS n FROM (
    SELECT seq_id,
           CASE WHEN average_coverage < 5 OR coverage_5x < 0.10 THEN 'dark'
                WHEN coverage_15x >= 1.0  THEN 'pass'
                WHEN coverage_15x >= 0.90 THEN 'warn'
                ELSE 'fail' END AS status
    FROM cbtn_tenant.germline__gene_coverage) s
GROUP BY seq_id, status ORDER BY seq_id, status;
