/* Synthetic degraded copies of seq 900001 for the other trio members (POC only):
 *   cov' = greatest(0, 1 - (1 - cov) * k), avg' = avg * f
 *   seq/task 900002: k = 1.6, f = 0.9      seq/task 900003: k = 2.3, f = 0.82 */

INSERT INTO cbtn_tenant.germline__gene_coverage
SELECT p.seq_id, p.seq_id AS task_id, c.gene, c.symbol, c.ensembl_gene_id, c.chromosome, c.start, c.`end`, c.size,
       c.average_coverage * p.f,
       greatest(0, 1 - (1 - c.coverage_5x)    * p.k),
       greatest(0, 1 - (1 - c.coverage_15x)   * p.k),
       greatest(0, 1 - (1 - c.coverage_30x)   * p.k),
       greatest(0, 1 - (1 - c.coverage_50x)   * p.k),
       greatest(0, 1 - (1 - c.coverage_100x)  * p.k),
       greatest(0, 1 - (1 - c.coverage_200x)  * p.k),
       greatest(0, 1 - (1 - c.coverage_300x)  * p.k),
       greatest(0, 1 - (1 - c.coverage_400x)  * p.k),
       greatest(0, 1 - (1 - c.coverage_500x)  * p.k),
       greatest(0, 1 - (1 - c.coverage_1000x) * p.k)
FROM cbtn_tenant.germline__gene_coverage c
CROSS JOIN (
    SELECT 900002 AS seq_id, 1.6 AS k, 0.9 AS f
    UNION ALL
    SELECT 900003, 2.3, 0.82
) p
WHERE c.seq_id = 900001 AND c.task_id = 900001;
