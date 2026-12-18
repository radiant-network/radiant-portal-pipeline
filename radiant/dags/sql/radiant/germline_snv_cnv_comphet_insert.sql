-- The SNV x CNV compound het pairs of the tenant's probands, one row per SNV x CNV x gene, with the status of the pair
-- and the rule that gave it. Rules P1 to Q1 are the eligibility, T0 to T6 the status (first match).
--
-- A full rebuild of the tenant, like the CNV frequencies it reads: a re-imported task replaces its pairs, a deleted
-- one loses them, and an import that moves a frequency across 0.05 adds or removes the pairs of every part. A NULL
-- frequency (absent from gnomAD, no non-affected patient for the strategy) passes its rule, like 0.
INSERT OVERWRITE {{ mapping.starrocks_germline_snv_cnv_comphet }}
WITH
-- A sequencing can be in several cases, with another role or other parents in each: a pair never mixes two cases.
proband_tasks AS (
    SELECT case_id, seq_id, task_id, task_type, experimental_strategy, sex
    FROM {{ mapping.starrocks_staging_sequencing_experiment }}
    WHERE tenant_code = %(tenant_code)s
      AND analysis_type = 'germline'
      AND family_role = 'proband'
      AND NOT deleted
),
-- The CNV set of each proband in each case: the slivar set (CNV annotation task, with the parental origin) when the case
-- has one, else the DRAGEN set. The latest task when there are several.
cnv_sets AS (
    SELECT *
    FROM (
        SELECT t.case_id, o.seq_id, o.task_id, o.cnv_id, o.chromosome, o.`start`, o.`end`, o.cn, o.cipos, o.ciend,
               o.filter, o.gnomad_af, o.parental_origin, t.sex, t.experimental_strategy,
               DENSE_RANK() OVER (PARTITION BY t.case_id, o.seq_id
                                  ORDER BY IF(t.task_type = 'radiant_germline_cnv_annotation', 1, 0) DESC,
                                           o.task_id DESC) AS set_rank
        FROM {{ mapping.starrocks_germline_cnv_occurrence }} o
        JOIN proband_tasks t ON t.seq_id = o.seq_id AND t.task_id = o.task_id
    ) ranked
    WHERE set_rank = 1
),
-- X1: the probands with one chrX only (45,X): their PASS CN = 1 calls cover at least 0.9 of it (156 040 895 bases in
-- GRCh38). They have one allele of each chrX gene, PARs included, so no compound het. `covered_to` is the furthest end
-- of the calls before this one: overlapping calls count once.
x_losses AS (
    SELECT case_id, seq_id
    FROM (
        SELECT case_id, seq_id, `start`, `end`,
               MAX(`end`) OVER (PARTITION BY case_id, seq_id ORDER BY `start`, `end`
                                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS covered_to
        FROM cnv_sets
        WHERE chromosome = 'X' AND filter = 'PASS' AND cn = 1
    ) calls
    GROUP BY case_id, seq_id
    HAVING SUM(GREATEST(`end` - GREATEST(`start`, COALESCE(covered_to, 0)), 0)) >= 0.9 * 156040895
),
-- C1 (CN = 1, or CN >= 3: the breakpoint part is checked per gene below), C2 (CN = 0 fails C1), C3, C4, Q1, and no
-- pair on chrY, nor on chrX for an X-wide loss (X1).
cnvs AS (
    SELECT o.case_id, o.seq_id, o.task_id, o.cnv_id, o.chromosome, o.`start`, o.`end`, o.cn, o.cipos, o.ciend,
           o.parental_origin, o.sex
    FROM cnv_sets o
    LEFT JOIN {{ mapping.starrocks_germline_cnv_variant_frequency }} f ON f.cnv_id = o.cnv_id
    LEFT JOIN x_losses l ON l.case_id = o.case_id AND l.seq_id = o.seq_id
    WHERE o.filter = 'PASS'
      AND (o.cn = 1 OR o.cn >= 3)
      AND o.chromosome <> 'Y'
      AND (o.chromosome <> 'X' OR l.seq_id IS NULL)
      AND COALESCE(o.gnomad_af, 0) < 0.05
      AND COALESCE(CASE o.experimental_strategy WHEN 'wgs' THEN f.pf_wgs_not_affected
                                                 WHEN 'wxs' THEN f.pf_wxs_not_affected END, 0) < 0.05
),
-- P1 and P2: the MANE transcripts (exons, UTRs, introns) and the 5 kb upstream of their start (VEP's default
-- upstream_gene_variant distance).
mane_transcripts AS (
    SELECT transcript_id, gene_id, chromosome,
           CASE WHEN strand = '+' THEN `start` - 5000 ELSE `start` END AS `start`,
           CASE WHEN strand = '-' THEN `end` + 5000 ELSE `end` END     AS `end`
    FROM {{ mapping.starrocks_ensembl_mane_transcript }}
),
-- The edges of G: its transcripts merged into one region per gene.
gene_regions AS (
    SELECT gene_id, chromosome, MIN(`start`) AS `start`, MAX(`end`) AS `end`
    FROM mane_transcripts
    GROUP BY gene_id, chromosome
),
-- P2 is a range join: both sides get one row per 1 Mb bin they cover, so a CNV meets only the genes of its own bins (as
-- in the nb_snv count of the CNV occurrence insert). A gene over a bin edge can match twice: the GROUP BY of cnv_genes
-- removes it.
cnv_bins AS (
    SELECT c.*, b.bin
    FROM cnvs c, unnest(array_generate(c.`start` DIV 1000000, c.`end` DIV 1000000)) AS b(bin)
),
region_bins AS (
    SELECT r.*, b.bin
    FROM gene_regions r, unnest(array_generate(r.`start` DIV 1000000, r.`end` DIV 1000000)) AS b(bin)
),
-- X1: on chrX, a male or `unknown` sex proband keeps a gene only when the CNV overlaps it inside PAR1 or PAR2 (GRCh38).
cnv_genes AS (
    SELECT c.case_id, c.seq_id, c.task_id, c.cnv_id, r.gene_id,
           ANY_VALUE(c.chromosome) AS chromosome, ANY_VALUE(c.`start`) AS `start`, ANY_VALUE(c.`end`) AS `end`,
           ANY_VALUE(c.cn) AS cn, ANY_VALUE(c.cipos) AS cipos, ANY_VALUE(c.ciend) AS ciend,
           ANY_VALUE(c.parental_origin) AS parental_origin,
           ANY_VALUE(r.`start`) AS gene_start, ANY_VALUE(r.`end`) AS gene_end
    FROM cnv_bins c
    JOIN [BROADCAST] region_bins r ON r.chromosome = c.chromosome AND r.bin = c.bin
         AND r.`start` <= c.`end` AND r.`end` >= c.`start`
    WHERE c.chromosome <> 'X'
       OR COALESCE(c.sex, '') = 'female'
       OR LEAST(c.`end`, r.`end`, 2781479) >= GREATEST(c.`start`, r.`start`, 10001)
       OR LEAST(c.`end`, r.`end`, 156030895) >= GREATEST(c.`start`, r.`start`, 155701383)
    GROUP BY c.case_id, c.seq_id, c.task_id, c.cnv_id, r.gene_id
),
-- T0: the CNVs that overlap a CDS segment of a MANE transcript of the gene.
cds_hits AS (
    SELECT DISTINCT c.seq_id, c.task_id, c.cnv_id, c.gene_id
    FROM cnv_genes c
    JOIN {{ mapping.starrocks_ensembl_cds }} x ON x.gene_id = c.gene_id AND x.chromosome = c.chromosome
         AND x.`start` <= c.`end` AND x.`end` >= c.`start`
    WHERE x.is_mane_select OR x.is_mane_plus_clinical
),
-- C1 for a gain: at least one breakpoint inside G. A gain that contains all of G has none, so it fails (C2). A gain
-- with only one breakpoint inside G usually leaves a whole copy of G: T5a, not T5, below.
eligible_cnv_genes AS (
    SELECT c.*,
           h.cnv_id IS NOT NULL                              AS on_cds,
           c.`start` > c.gene_start AND c.`end` < c.gene_end AS both_breakpoints_in_gene
    FROM cnv_genes c
    LEFT JOIN cds_hits h ON h.seq_id = c.seq_id AND h.task_id = c.task_id AND h.cnv_id = c.cnv_id
                        AND h.gene_id = c.gene_id
    WHERE c.cn = 1 OR c.`start` > c.gene_start OR c.`end` < c.gene_end
),
-- Q1 (the quality gate of the frequencies), S2, X1, on the probands that have a candidate CNV only. Occurrence,
-- variant and consequence are colocated on locus_id.
snvs AS (
    SELECT p.case_id, o.part, o.seq_id, o.task_id, o.locus_id, o.ad_ratio, o.ad_total, o.zygosity, o.parental_origin,
           v.`start`
    FROM {{ mapping.starrocks_germline_snv_occurrence }} o
    JOIN {{ mapping.starrocks_snv_variant }} v ON v.locus_id = o.locus_id
    JOIN proband_tasks p ON p.seq_id = o.seq_id AND p.task_id = o.task_id
    LEFT SEMI JOIN eligible_cnv_genes e ON e.case_id = p.case_id AND e.seq_id = p.seq_id
    WHERE o.gq >= 20 AND o.filter = 'PASS' AND o.ad_alt >= 3
      AND v.chromosome <> 'Y'
      AND (v.chromosome <> 'X'
           OR COALESCE(p.sex, '') = 'female'
           OR v.`start` BETWEEN 10001 AND 2781479
           OR v.`start` BETWEEN 155701383 AND 156030895)
      AND COALESCE(v.gnomad_af, 0) < 0.05
      AND COALESCE(CASE p.experimental_strategy WHEN 'wgs' THEN v.germline_pf_wgs_not_affected
                                                 WHEN 'wxs' THEN v.germline_pf_wxs_not_affected END, 0) < 0.05
),
-- P1 and S1, one row per gene even when both of its MANE transcripts match. vep_impact is the impact of the most
-- severe term of the consequence, so HIGH or MODERATE means it holds a HIGH or MODERATE term. The four splice terms
-- are LOW in VEP. A synonymous variant needs SpliceAI. spliceai_ds and ad_ratio are FLOAT: a stored 0.2 reads
-- 0.2000000030 and a stored 0.9 reads 0.8999999762, so both are rounded back before the comparison.
snv_genes AS (
    SELECT s.case_id, s.part, s.seq_id, s.task_id, s.locus_id, m.gene_id,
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
    GROUP BY s.case_id, s.part, s.seq_id, s.task_id, s.locus_id, m.gene_id
),
pairs AS (
    SELECT s.part, s.seq_id, s.task_id AS snv_task_id, s.locus_id, c.task_id AS cnv_task_id, c.cnv_id, s.symbol,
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
    FROM snv_genes s
    JOIN eligible_cnv_genes c ON c.case_id = s.case_id AND c.seq_id = s.seq_id AND c.gene_id = s.gene_id
)
-- DISTINCT: two cases can share the tasks of both sides.
SELECT DISTINCT part, seq_id, snv_task_id, locus_id, cnv_task_id, cnv_id, symbol,
       CASE WHEN status_rule IN ('T1', 'T5') THEN 'HC' ELSE 'HC_CANDIDATE' END AS status,
       status_rule
FROM pairs
-- T6 (cis) is not reported.
WHERE status_rule <> 'T6'
;
