-- SNV x CNV compound hets (RAD-605), view 3 of 3: every pair of a SNV side and a CNV side of the same case and gene,
-- with the first status row (T0 to T6) that matches. T6 (cis) stays here, for tracking:
-- germline_snv_cnv_comphet_insert.sql leaves it out. ad_ratio is FLOAT: a stored 0.9 reads 0.8999999762, so it is
-- rounded back before the comparison.
CREATE VIEW IF NOT EXISTS {{ mapping.starrocks_germline_snv_cnv_comphet_pair }} AS
SELECT tenant_code, case_id, part, seq_id, snv_task_id, locus_id, cnv_task_id, cnv_id, gene_id, symbol,
       CASE WHEN status_rule IN ('T1', 'T5') THEN 'HC' ELSE 'HC_CANDIDATE' END AS status,
       status_rule
FROM (
    SELECT s.tenant_code, s.case_id, s.part, s.seq_id, s.task_id AS snv_task_id, s.locus_id,
           c.task_id AS cnv_task_id, c.cnv_id, s.gene_id, s.symbol,
           CASE
               -- T0: a CNV off the MANE CDS (promoter, UTR or intron only). Before every other row, cis included.
               WHEN NOT c.on_cds THEN 'T0'
               -- T1, T2: a SNV inside a heterozygous deletion. HC only when the reads prove it alone: VAF >= 0.9,
               -- called HOM, depth >= 15, and outside the confidence intervals of both breakpoints. Else T2, also
               -- with no VAF or an UNK zygosity.
               WHEN c.cn = 1 AND s.`start` >= c.`start` AND s.`start` <= c.`end` THEN
                   CASE WHEN ROUND(s.ad_ratio, 6) >= 0.9 AND s.zygosity = 'HOM' AND s.ad_total >= 15
                             AND NOT (s.`start` BETWEEN c.`start` + COALESCE(c.cipos[1], 0)
                                                    AND c.`start` + COALESCE(c.cipos[2], 0))
                             AND NOT (s.`start` BETWEEN c.`end` + COALESCE(c.ciend[1], 0)
                                                    AND c.`end` + COALESCE(c.ciend[2], 0))
                        THEN 'T1' ELSE 'T2' END
               -- T3: no trio. Only the slivar set has a CNV parental origin, so a DRAGEN-only CNV set lands here.
               WHEN s.parental_origin IS NULL OR c.parental_origin IS NULL THEN 'T3'
               -- T5a, T5, T6: both inherited, from different parents (trans) or from the same one (cis). In trans, a
               -- gain with one breakpoint only inside G may leave G whole: HC_CANDIDATE (T5a).
               WHEN s.parental_origin IN ('MOTHER', 'FATHER') AND c.parental_origin IN ('MOTHER', 'FATHER') THEN
                   CASE WHEN s.parental_origin = c.parental_origin THEN 'T6'
                        WHEN c.cn >= 3 AND NOT c.both_breakpoints_in_gene THEN 'T5a'
                        ELSE 'T5' END
               -- T4: one side de novo, or an uncertain origin (AMBIGUOUS, POSSIBLE_*, UNKNOWN, BOTH).
               ELSE 'T4'
           END AS status_rule
    FROM {{ mapping.starrocks_germline_snv_cnv_comphet_snv }} s
    JOIN {{ mapping.starrocks_germline_snv_cnv_comphet_cnv }} c
        ON c.case_id = s.case_id AND c.seq_id = s.seq_id AND c.gene_id = s.gene_id
) p;
