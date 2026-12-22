-- RAD-626: the SNV x CNV compound het pairs. Two shared tables, then one pair table and three rule views per tenant.
--
-- WHEN. Once per environment, BEFORE the deploy. Without the shared tables, every import fails. Without the pair
-- table and views of a tenant, radiant-reannotate-open-data fails for that tenant (radiant-import creates them only
-- for the tenants it imports).
--
-- WHERE.
--   Section 1      once, in the base database             (USE <shared_db>)
--   Sections 2, 3  in EVERY {tenant}_tenant database      (USE each in turn; single-tenant: the base database)
--
-- PLACEHOLDERS.
--   <shared_db>       the base database
--   <COLOCATE_GROUP>  the `colocate_with` of SHOW CREATE TABLE germline__snv__occurrence in the same tenant database
--                     (`radiant_radiant.query_group` by default; another value works, but the join to the SNV
--                     occurrences is no longer local)
--
-- RE-RUN. Every statement is IF NOT EXISTS, so a re-run does nothing. IF NOT EXISTS also keeps an old view
-- definition: a later rule change drops the three views in a migration of its own.
--
-- SOURCE. Copies of open_data/init/ensembl_{cds,mane_transcript}_create_table.sql and
-- radiant/init/germline_snv_cnv_comphet{,_cnv,_snv,_pair}_create_table.sql.


-- ---------------------------------------------------------------------------------------------------
-- 1. Base database: the CDS segments and the MANE transcripts, filled by radiant-import-open-data.
-- ---------------------------------------------------------------------------------------------------

-- The CDS segments of the MANE Select and MANE Plus Clinical transcripts, from the `ensembl_cds_v1` contract.
-- Read by the SNV x CNV pair rules (view germline__snv_cnv__comphet_cnv), joined on gene and position.
CREATE TABLE IF NOT EXISTS <shared_db>.ensembl_cds (
    `chromosome` varchar(10) NULL COMMENT "",
    `start` bigint(20) NULL COMMENT "",
    `end` bigint(20) NULL COMMENT "",
    `gene_id` varchar(128) NULL COMMENT "",
    `transcript_id` varchar(128) NULL COMMENT "",
    `strand` char(1) NULL COMMENT "",
    `is_mane_select` boolean NULL COMMENT "",
    `is_mane_plus_clinical` boolean NULL COMMENT ""
    ) ENGINE=OLAP
    DUPLICATE KEY(`chromosome`, `start`);

-- The MANE Select and MANE Plus Clinical transcripts (exons, UTRs and introns in one span), from the
-- `ensembl_transcript_v1` contract. Read by the SNV x CNV pair rules (view germline__snv_cnv__comphet_snv).
CREATE TABLE IF NOT EXISTS <shared_db>.ensembl_mane_transcript (
    `chromosome` varchar(10) NULL COMMENT "",
    `start` bigint(20) NULL COMMENT "",
    `end` bigint(20) NULL COMMENT "",
    `gene_id` varchar(128) NULL COMMENT "",
    `transcript_id` varchar(128) NULL COMMENT "",
    `strand` char(1) NULL COMMENT "",
    `is_mane_select` boolean NULL COMMENT "",
    `is_mane_plus_clinical` boolean NULL COMMENT ""
    ) ENGINE=OLAP
    DUPLICATE KEY(`chromosome`, `start`);


-- ---------------------------------------------------------------------------------------------------
-- 2. Each tenant database: the pairs, rebuilt whole by radiant-import-part and the re-annotation.
-- ---------------------------------------------------------------------------------------------------

-- One row per eligible SNV x CNV x gene of a proband sequencing, with its status and the rule that gave it.
-- Rebuilt whole by germline_snv_cnv_comphet_insert.sql. Laid out like germline__snv__comphet: one part and one
-- sequencing are read through the sort key, and the join to the SNV occurrences on locus_id stays local.
CREATE TABLE IF NOT EXISTS germline__snv_cnv__comphet
(
    part         INT          NOT NULL,
    seq_id       INT          NOT NULL,
    snv_task_id  INT          NOT NULL,
    locus_id     BIGINT       NOT NULL,
    cnv_task_id  INT          NOT NULL,
    cnv_id       BIGINT       NOT NULL,
    symbol       VARCHAR(200) NOT NULL,
    status       VARCHAR(20)  NOT NULL,
    status_rule  VARCHAR(5)   NOT NULL
)
ENGINE = OLAP
DUPLICATE KEY(`part`, `seq_id`, `snv_task_id`, `locus_id`)
PARTITION BY (`part`)
DISTRIBUTED BY HASH(`locus_id`)
BUCKETS 10
PROPERTIES (
    "colocate_with" = "<COLOCATE_GROUP>"
);


-- ---------------------------------------------------------------------------------------------------
-- 3a. Each tenant database: rule view 1 of 3, the SNV sides that can pair.
-- ---------------------------------------------------------------------------------------------------

-- SNV x CNV compound hets (RAD-605), view 1 of 3: the SNV sides that can pair, one row per SNV x gene of a proband in
-- a case, with the region G of the gene. Every SNV rule (P1, S1, S2, Q1, X1) is here, one CTE per step: run a CTE
-- alone to see what it keeps. germline__snv_cnv__comphet_cnv reads it (a CNV is only checked against the genes of
-- these SNVs), then germline__snv_cnv__comphet_pair, then germline_snv_cnv_comphet_insert.sql. A NULL frequency
-- (absent from gnomAD, no non-affected patient for the strategy) passes its rule, like 0.
CREATE VIEW IF NOT EXISTS germline__snv_cnv__comphet_snv AS
WITH
-- The germline tasks of the probands, one row per case and task. A sequencing can be in several cases, with another
-- role or other parents in each: a pair never mixes two cases. The staging table is shared: the tenant's occurrences
-- keep its own (a seq_id belongs to one tenant).
proband_task AS (
    SELECT tenant_code, case_id, seq_id, task_id, experimental_strategy, sex
    FROM <shared_db>.staging_sequencing_experiment
    WHERE analysis_type = 'germline'
      AND family_role = 'proband'
      AND NOT deleted
),
-- Q1 (the quality gate of the frequencies), S2, and X1: no pair on chrY, and on chrX for a male or `unknown` sex
-- proband only inside PAR1 or PAR2 (GRCh38). Occurrence, variant and consequence are colocated on locus_id.
snv AS (
    SELECT p.tenant_code, p.case_id, o.part, o.seq_id, o.task_id, o.locus_id, o.ad_ratio, o.ad_total, o.zygosity,
           o.parental_origin, v.chromosome, v.`start`
    FROM germline__snv__occurrence o
    JOIN snv__variant v ON v.locus_id = o.locus_id
    JOIN proband_task p ON p.seq_id = o.seq_id AND p.task_id = o.task_id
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
-- are LOW in VEP. A synonymous variant needs SpliceAI. spliceai_ds is FLOAT: a stored 0.2 reads 0.2000000030, so it is
-- rounded back before the comparison.
snv_gene AS (
    SELECT s.tenant_code, s.case_id, s.part, s.seq_id, s.task_id, s.locus_id, m.gene_id,
           ANY_VALUE(c.symbol) AS symbol, ANY_VALUE(s.chromosome) AS chromosome,
           ANY_VALUE(s.ad_ratio) AS ad_ratio, ANY_VALUE(s.ad_total) AS ad_total, ANY_VALUE(s.zygosity) AS zygosity,
           ANY_VALUE(s.parental_origin) AS parental_origin, ANY_VALUE(s.`start`) AS `start`
    FROM snv s
    JOIN <shared_db>.snv__consequence c ON c.locus_id = s.locus_id
    JOIN [BROADCAST] <shared_db>.ensembl_mane_transcript m ON m.transcript_id = c.transcript_id
    WHERE (c.is_mane_select OR c.is_mane_plus)
      AND (c.vep_impact IN ('HIGH', 'MODERATE')
           OR arrays_overlap(c.consequences, ['splice_region_variant', 'splice_donor_5th_base_variant',
                                              'splice_donor_region_variant', 'splice_polypyrimidine_tract_variant'])
           OR ROUND(c.spliceai_ds, 6) > 0.2)
    GROUP BY s.tenant_code, s.case_id, s.part, s.seq_id, s.task_id, s.locus_id, m.gene_id
),
-- P2 input: the region G of each gene, its MANE transcripts (exons, UTRs, introns) merged, with the 5 kb upstream of
-- their start (VEP's default upstream_gene_variant distance).
gene_region AS (
    SELECT gene_id, chromosome,
           MIN(CASE WHEN strand = '+' THEN `start` - 5000 ELSE `start` END) AS `start`,
           MAX(CASE WHEN strand = '-' THEN `end` + 5000 ELSE `end` END)     AS `end`
    FROM <shared_db>.ensembl_mane_transcript
    GROUP BY gene_id, chromosome
)
SELECT s.*, r.`start` AS gene_start, r.`end` AS gene_end
FROM snv_gene s
JOIN [BROADCAST] gene_region r ON r.gene_id = s.gene_id AND r.chromosome = s.chromosome;


-- ---------------------------------------------------------------------------------------------------
-- 3b. Each tenant database: rule view 2 of 3, the CNV sides that can pair. Reads 3a.
-- ---------------------------------------------------------------------------------------------------

-- SNV x CNV compound hets (RAD-605), view 2 of 3: the CNV sides that can pair, one row per CNV x gene of a proband in
-- a case. Every CNV rule (P2, C1 to C4, Q1, X1) is here, one CTE per step: run a CTE alone to see what it keeps. A CNV
-- is only checked against the genes of the SNV sides of its sequencing (germline__snv_cnv__comphet_snv): a gene with
-- no SNV side cannot pair. germline__snv_cnv__comphet_pair reads it, then germline_snv_cnv_comphet_insert.sql. A NULL
-- frequency (absent from gnomAD, no non-affected patient for the strategy) passes its rule, like 0.
CREATE VIEW IF NOT EXISTS germline__snv_cnv__comphet_cnv AS
WITH
-- The germline tasks of the probands, one row per case and task. A sequencing can be in several cases, with another
-- role or other parents in each: a pair never mixes two cases. The staging table is shared: the tenant's occurrences
-- keep its own (a seq_id belongs to one tenant).
proband_task AS (
    SELECT tenant_code, case_id, seq_id, task_id, task_type, experimental_strategy, sex
    FROM <shared_db>.staging_sequencing_experiment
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
        FROM germline__cnv__occurrence o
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
    LEFT JOIN germline__cnv__variant_frequency f ON f.cnv_id = o.cnv_id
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
    FROM germline__snv_cnv__comphet_snv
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
    JOIN <shared_db>.ensembl_cds x ON x.gene_id = c.gene_id AND x.chromosome = c.chromosome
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


-- ---------------------------------------------------------------------------------------------------
-- 3c. Each tenant database: rule view 3 of 3, the pairs and their status. Reads 3a, 3b.
-- ---------------------------------------------------------------------------------------------------

-- SNV x CNV compound hets (RAD-605), view 3 of 3: every pair of a SNV side and a CNV side of the same case and gene,
-- with the first status row (T0 to T6) that matches. T6 (cis) stays here, for tracking:
-- germline_snv_cnv_comphet_insert.sql leaves it out. ad_ratio is FLOAT: a stored 0.9 reads 0.8999999762, so it is
-- rounded back before the comparison.
CREATE VIEW IF NOT EXISTS germline__snv_cnv__comphet_pair AS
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
    FROM germline__snv_cnv__comphet_snv s
    JOIN germline__snv_cnv__comphet_cnv c
        ON c.case_id = s.case_id AND c.seq_id = s.seq_id AND c.gene_id = s.gene_id
) p;


-- ---------------------------------------------------------------------------------------------------
-- 4. Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------

-- Base database:
--   SHOW TABLES LIKE 'ensembl_cds';                        -- one row
--   SHOW TABLES LIKE 'ensembl_mane_transcript';            -- one row
--
-- Each tenant database:
--   SHOW TABLES LIKE 'germline__snv_cnv__comphet%';        -- four rows: the table and the three views
--   SHOW CREATE TABLE germline__snv_cnv__comphet;          -- same `colocate_with` as germline__snv__occurrence
--   SELECT count(*) FROM germline__snv_cnv__comphet_pair;  -- succeeds
--
-- Base database, after the next radiant-import-open-data run (no force_import: a source with no ledger row runs):
--   SELECT count(*) FROM ensembl_cds;                      -- more than 0
--   SELECT count(*) FROM ensembl_mane_transcript;          -- more than 0
