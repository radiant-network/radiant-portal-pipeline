-- RAD-605: the SNV x CNV compound het pairs of the tenant's probands, one row per SNV x CNV x gene, with the status
-- of the pair and the rule that gave it. Rules P1 to Q1 (eligibility) and T1 to T6 (status, first match): radiant-hub
-- docs/features/RAD-605-snv-cnv-comphet.md.
--
-- A full rebuild of the tenant, like the CNV frequencies it reads: a re-imported task replaces its pairs, a deleted
-- one loses them, and an import that moves a frequency across 0.05 adds or removes the pairs of every part. A NULL
-- frequency (absent from gnomAD, no non-affected patient for the strategy) passes its rule, like 0.
INSERT OVERWRITE {{ mapping.starrocks_germline_snv_cnv_comphet }}
WITH
-- One row per proband sequencing. Several staging rows per sequencing (tasks, cases) carry the same values.
probands AS (
    SELECT seq_id,
           ANY_VALUE(experimental_strategy) AS experimental_strategy,
           ANY_VALUE(sex)                   AS sex
    FROM {{ mapping.starrocks_staging_sequencing_experiment }}
    WHERE tenant_code = %(tenant_code)s
      AND analysis_type = 'germline'
      AND family_role = 'proband'
    GROUP BY seq_id
),
-- The CNV set of each proband: the slivar set (CNV annotation task, with the parental origin) when the sequencing has
-- one, else its DRAGEN set. The latest task when there are several.
cnv_tasks AS (
    SELECT seq_id, task_id
    FROM (
        SELECT seq_id, task_id, ROW_NUMBER() OVER (PARTITION BY seq_id ORDER BY is_slivar DESC, task_id DESC) AS rn
        FROM (
            SELECT o.seq_id,
                   o.task_id,
                   MAX(CASE WHEN s.task_type = 'radiant_germline_cnv_annotation' THEN 1 ELSE 0 END) AS is_slivar
            FROM {{ mapping.starrocks_germline_cnv_occurrence }} o
            JOIN probands p ON p.seq_id = o.seq_id
            LEFT JOIN {{ mapping.starrocks_staging_sequencing_experiment }} s
                   ON s.seq_id = o.seq_id AND s.task_id = o.task_id
            GROUP BY o.seq_id, o.task_id
        ) sets
    ) ranked
    WHERE rn = 1
),
-- C1 (CN = 1, or CN >= 3: the breakpoint part is checked per gene below), C2 (CN = 0 fails C1), C3, C4, Q1, and no
-- pair on chrY (X1). A CNV with no copy number gets no pair.
cnvs AS (
    SELECT o.seq_id, o.task_id, o.cnv_id, o.chromosome, o.`start`, o.`end`, o.cn, o.cipos, o.ciend,
           o.parental_origin, p.sex
    FROM {{ mapping.starrocks_germline_cnv_occurrence }} o
    JOIN cnv_tasks t ON t.seq_id = o.seq_id AND t.task_id = o.task_id
    JOIN probands p ON p.seq_id = o.seq_id
    LEFT JOIN {{ mapping.starrocks_germline_cnv_variant_frequency }} f ON f.cnv_id = o.cnv_id
    WHERE o.filter = 'PASS'
      AND (o.cn = 1 OR o.cn >= 3)
      AND o.chromosome <> 'Y'
      AND COALESCE(o.gnomad_af, 0) < 0.05
      AND COALESCE(CASE p.experimental_strategy WHEN 'wgs' THEN f.pf_wgs_not_affected
                                                 WHEN 'wxs' THEN f.pf_wxs_not_affected END, 0) < 0.05
),
-- P2 is a range join: both sides get one row per 1 Mb bin they cover, so a CNV meets only the CDS segments of its own
-- bins (as in the nb_snv count of the CNV occurrence insert). A segment over a bin edge can match twice: the GROUP BY
-- of cnv_genes removes it.
cnv_bins AS (
    SELECT c.*, b.bin
    FROM cnvs c, unnest(array_generate(c.`start` DIV 1000000, c.`end` DIV 1000000)) AS b(bin)
),
cds_bins AS (
    SELECT x.chromosome, x.`start`, x.`end`, x.gene_id, b.bin
    FROM {{ mapping.starrocks_ensembl_cds }} x, unnest(array_generate(x.`start` DIV 1000000, x.`end` DIV 1000000)) AS b(bin)
    WHERE x.is_mane_select OR x.is_mane_plus_clinical
),
-- X1: on chrX, a male or `unknown` sex proband keeps only the CDS segments inside PAR1 or PAR2 (GRCh38).
cnv_genes AS (
    SELECT c.seq_id, c.task_id, c.cnv_id, x.gene_id,
           ANY_VALUE(c.`start`) AS `start`, ANY_VALUE(c.`end`) AS `end`, ANY_VALUE(c.cn) AS cn,
           ANY_VALUE(c.cipos) AS cipos, ANY_VALUE(c.ciend) AS ciend, ANY_VALUE(c.parental_origin) AS parental_origin
    FROM cnv_bins c
    JOIN [BROADCAST] cds_bins x ON x.chromosome = c.chromosome AND x.bin = c.bin
         AND x.`start` <= c.`end` AND x.`end` >= c.`start`
    WHERE c.chromosome <> 'X'
       OR COALESCE(c.sex, '') = 'female'
       OR (x.`start` >= 10001 AND x.`end` <= 2781479)
       OR (x.`start` >= 155701383 AND x.`end` <= 156030895)
    GROUP BY c.seq_id, c.task_id, c.cnv_id, x.gene_id
),
-- C1 for a gain: at least one breakpoint inside G. A gain that contains all of G has none, so it fails (C2). A gain
-- with only one breakpoint inside G usually leaves a whole copy of G: T5a, not T5, below.
eligible_cnv_genes AS (
    SELECT c.*,
           COALESCE(c.`start` > g.`start` AND c.`start` <= g.`end` AND c.`end` >= g.`start` AND c.`end` < g.`end`,
                    false) AS both_breakpoints_in_gene
    FROM cnv_genes c
    LEFT JOIN {{ mapping.starrocks_ensembl_gene }} g ON g.gene_id = c.gene_id
    WHERE c.cn = 1
       OR (c.`start` > g.`start` AND c.`start` <= g.`end`)
       OR (c.`end` >= g.`start` AND c.`end` < g.`end`)
),
-- P1: the gene of each MANE transcript, read from the CDS table, as for the CNVs.
mane_transcripts AS (
    SELECT DISTINCT transcript_id, gene_id
    FROM {{ mapping.starrocks_ensembl_cds }}
    WHERE is_mane_select OR is_mane_plus_clinical
),
-- Q1 (the quality gate of the frequencies), S2, X1, on the sequencings that have a candidate CNV only. Occurrence,
-- variant and consequence are colocated on locus_id.
snvs AS (
    SELECT o.part, o.seq_id, o.task_id, o.locus_id, o.ad_ratio, o.ad_total, o.zygosity, o.parental_origin,
           v.`start`
    FROM {{ mapping.starrocks_germline_snv_occurrence }} o
    JOIN {{ mapping.starrocks_snv_variant }} v ON v.locus_id = o.locus_id
    JOIN probands p ON p.seq_id = o.seq_id
    WHERE o.seq_id IN (SELECT seq_id FROM eligible_cnv_genes)
      AND o.gq >= 20 AND o.filter = 'PASS' AND o.ad_alt >= 3
      AND v.chromosome <> 'Y'
      AND (v.chromosome <> 'X'
           OR COALESCE(p.sex, '') = 'female'
           OR v.`start` BETWEEN 10001 AND 2781479
           OR v.`start` BETWEEN 155701383 AND 156030895)
      AND COALESCE(v.gnomad_v3_af, 0) < 0.05
      AND COALESCE(CASE p.experimental_strategy WHEN 'wgs' THEN v.germline_pf_wgs_not_affected
                                                 WHEN 'wxs' THEN v.germline_pf_wxs_not_affected END, 0) < 0.05
),
-- P1 and S1, one row per gene even when both of its MANE transcripts match. vep_impact is the impact of the most
-- severe term of the consequence, so HIGH or MODERATE means it holds a HIGH or MODERATE term. The four splice terms
-- are LOW in VEP. A synonymous variant needs SpliceAI. spliceai_ds and ad_ratio are FLOAT: a stored 0.2 reads
-- 0.2000000030 and a stored 0.9 reads 0.8999999762, so both are rounded back before the comparison.
snv_genes AS (
    SELECT s.part, s.seq_id, s.task_id, s.locus_id, m.gene_id,
           ANY_VALUE(c.symbol) AS symbol,
           ANY_VALUE(s.ad_ratio) AS ad_ratio, ANY_VALUE(s.ad_total) AS ad_total, ANY_VALUE(s.zygosity) AS zygosity,
           ANY_VALUE(s.parental_origin) AS parental_origin, ANY_VALUE(s.`start`) AS `start`
    FROM snvs s
    JOIN {{ mapping.starrocks_snv_consequence }} c ON c.locus_id = s.locus_id
    JOIN [BROADCAST] mane_transcripts m ON m.transcript_id = c.transcript_id
    WHERE (c.is_mane_select OR c.is_mane_plus)
      AND (c.vep_impact IN ('HIGH', 'MODERATE')
           OR arrays_overlap(c.consequences, ['splice_region_variant', 'splice_donor_5th_base_variant',
                                              'splice_donor_region_variant', 'splice_polypyrimidine_tract_variant'])
           OR ROUND(c.spliceai_ds, 6) > 0.2)
    GROUP BY s.part, s.seq_id, s.task_id, s.locus_id, m.gene_id
),
pairs AS (
    SELECT s.part, s.seq_id, s.task_id AS snv_task_id, s.locus_id, c.task_id AS cnv_task_id, c.cnv_id, s.symbol,
           CASE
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
    FROM snv_genes s
    JOIN eligible_cnv_genes c ON c.seq_id = s.seq_id AND c.gene_id = s.gene_id
)
SELECT part, seq_id, snv_task_id, locus_id, cnv_task_id, cnv_id, symbol,
       CASE WHEN status_rule IN ('T1', 'T5') THEN 'HC' ELSE 'HC_CANDIDATE' END AS status,
       status_rule
FROM pairs
-- T6 (cis) is not reported.
WHERE status_rule <> 'T6'
;
