-- SNV x CNV compound hets (RAD-605), view 2 of 3: the CNV sides that can pair, one row per CNV x gene of a proband in
-- a case. Every CNV rule (P2, C1 to C4, Q1, X1) is here, one CTE per step: run a CTE alone to see what it keeps. A CNV
-- is only checked against the genes of the SNV sides of its sequencing (germline__snv_cnv__comphet_snv): a gene with
-- no SNV side cannot pair. germline__snv_cnv__comphet_pair reads it, then germline_snv_cnv_comphet_insert.sql. A NULL
-- frequency (absent from gnomAD, no non-affected patient for the strategy) passes its rule, like 0.
CREATE VIEW IF NOT EXISTS {{ mapping.starrocks_germline_snv_cnv_comphet_cnv }} AS
WITH
-- The germline tasks of the probands, one row per case and task. A sequencing can be in several cases, with another
-- role or other parents in each: a pair never mixes two cases. The staging table is shared: the tenant's occurrences
-- keep its own (a seq_id belongs to one tenant).
proband_task AS (
    SELECT tenant_code, case_id, seq_id, task_id, task_type, experimental_strategy, sex
    FROM {{ mapping.starrocks_staging_sequencing_experiment }}
    WHERE analysis_type = 'germline'
      AND family_role = 'proband'
      AND NOT deleted
),
-- The CNV set of each proband in each case: the slivar set (CNV annotation task, with the parental origin) when the
-- case has one, else the DRAGEN set. The latest task when there are several.
cnv_set AS (
    SELECT *
    FROM (
        SELECT t.tenant_code, t.case_id, o.seq_id, o.task_id, o.cnv_id, o.chromosome, o.`start`, o.`end`, o.cn,
               o.cipos, o.ciend, o.filter, o.gnomad_af, o.parental_origin, t.sex, t.experimental_strategy,
               DENSE_RANK() OVER (PARTITION BY t.case_id, o.seq_id
                                  ORDER BY IF(t.task_type = 'radiant_germline_cnv_annotation', 1, 0) DESC,
                                           o.task_id DESC) AS set_rank
        FROM {{ mapping.starrocks_germline_cnv_occurrence }} o
        JOIN proband_task t ON t.seq_id = o.seq_id AND t.task_id = o.task_id
    ) ranked
    WHERE set_rank = 1
),
-- X1: the probands with one chrX only (45,X): their PASS CN = 1 calls cover at least 0.9 of it (156 040 895 bases in
-- GRCh38). They have one allele of each chrX gene, PARs included, so no compound het. `covered_to` is the furthest
-- end of the calls before this one: overlapping calls count once.
x_loss AS (
    SELECT case_id, seq_id
    FROM (
        SELECT case_id, seq_id, `start`, `end`,
               MAX(`end`) OVER (PARTITION BY case_id, seq_id ORDER BY `start`, `end`
                                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS covered_to
        FROM cnv_set
        WHERE chromosome = 'X' AND filter = 'PASS' AND cn = 1
    ) calls
    GROUP BY case_id, seq_id
    HAVING SUM(GREATEST(`end` - GREATEST(`start`, COALESCE(covered_to, 0)), 0)) >= 0.9 * 156040895
),
-- C1 (CN = 1, or CN >= 3: the breakpoint part is checked per gene at the end), C2 (CN = 0 fails C1), C3, C4, Q1, and
-- no pair on chrY, nor on chrX for an X-wide loss (X1).
cnv AS (
    SELECT o.tenant_code, o.case_id, o.seq_id, o.task_id, o.cnv_id, o.chromosome, o.`start`, o.`end`, o.cn, o.cipos,
           o.ciend, o.parental_origin, o.sex
    FROM cnv_set o
    LEFT JOIN {{ mapping.starrocks_germline_cnv_variant_frequency }} f ON f.cnv_id = o.cnv_id
    LEFT JOIN x_loss l ON l.case_id = o.case_id AND l.seq_id = o.seq_id
    WHERE o.filter = 'PASS'
      AND (o.cn = 1 OR o.cn >= 3)
      AND o.chromosome <> 'Y'
      AND (o.chromosome <> 'X' OR l.seq_id IS NULL)
      AND COALESCE(o.gnomad_af, 0) < 0.05
      AND COALESCE(CASE o.experimental_strategy WHEN 'wgs' THEN f.pf_wgs_not_affected
                                                 WHEN 'wxs' THEN f.pf_wxs_not_affected END, 0) < 0.05
),
-- P2: the CNV overlaps the region G of a gene of an SNV side of the same case and sequencing. The join key is the
-- case, the sequencing and the chromosome, so the overlap test runs inside one sequencing and one chromosome.
snv_gene AS (
    SELECT DISTINCT case_id, seq_id, gene_id, chromosome, gene_start, gene_end
    FROM {{ mapping.starrocks_germline_snv_cnv_comphet_snv }}
),
cnv_gene AS (
    SELECT c.tenant_code, c.case_id, c.seq_id, c.task_id, c.cnv_id, c.chromosome, c.`start`, c.`end`, c.cn, c.cipos,
           c.ciend, c.parental_origin, c.sex, g.gene_id, g.gene_start, g.gene_end
    FROM cnv c
    JOIN snv_gene g ON g.case_id = c.case_id AND g.seq_id = c.seq_id AND g.chromosome = c.chromosome
         AND g.gene_start <= c.`end` AND g.gene_end >= c.`start`
),
-- X1: on chrX, a male or `unknown` sex proband keeps a gene only when the CNV overlaps it inside a PAR (GRCh38):
-- PAR1 X:10 001-2 781 479, PAR2 X:155 701 383-156 030 895. LEAST(ends) >= GREATEST(starts): CNV, gene and PAR overlap.
cnv_gene_x1 AS (
    SELECT *
    FROM cnv_gene
    WHERE chromosome <> 'X'
       OR COALESCE(sex, '') = 'female'
       OR LEAST(`end`, gene_end, 2781479) >= GREATEST(`start`, gene_start, 10001)
       OR LEAST(`end`, gene_end, 156030895) >= GREATEST(`start`, gene_start, 155701383)
),
-- T0 input: the CNVs that overlap a CDS segment of a MANE transcript of the gene.
cds_hit AS (
    SELECT DISTINCT c.seq_id, c.task_id, c.cnv_id, c.gene_id
    FROM cnv_gene_x1 c
    JOIN {{ mapping.starrocks_ensembl_cds }} x ON x.gene_id = c.gene_id AND x.chromosome = c.chromosome
         AND x.`start` <= c.`end` AND x.`end` >= c.`start`
    WHERE x.is_mane_select OR x.is_mane_plus_clinical
)
-- C1 for a gain: at least one breakpoint inside G. A gain that contains all of G has none, so it fails (C2). A gain
-- with only one breakpoint inside G usually leaves a whole copy of G: T5a, not T5, in the pair view.
SELECT c.tenant_code, c.case_id, c.seq_id, c.task_id, c.cnv_id, c.gene_id, c.chromosome, c.`start`, c.`end`, c.cn,
       c.cipos, c.ciend, c.parental_origin, c.gene_start, c.gene_end,
       h.cnv_id IS NOT NULL                              AS on_cds,
       c.`start` > c.gene_start AND c.`end` < c.gene_end AS both_breakpoints_in_gene
FROM cnv_gene_x1 c
LEFT JOIN cds_hit h ON h.seq_id = c.seq_id AND h.task_id = c.task_id AND h.cnv_id = c.cnv_id AND h.gene_id = c.gene_id
WHERE c.cn = 1 OR c.`start` > c.gene_start OR c.`end` < c.gene_end;
