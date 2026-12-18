-- The SNV x CNV compound het pairs.
--
--   ensembl_cds                    shared, the CDS segments of the MANE transcripts, filled by radiant-import-open-data
--   ensembl_mane_transcript        shared, the MANE transcripts, filled by radiant-import-open-data
--   germline__snv_cnv__comphet     per tenant, the pairs, rebuilt whole by import_part and reannotate_open_data
--   germline__snv_cnv__comphet_*   per tenant, 3 views (cnv, snv, pair): the rules that the rebuild reads
--
-- WHEN. Once per environment, BEFORE the deploy. radiant-import creates the pair table, but only in the databases of
-- the tenants it imports (the views too); radiant-reannotate-open-data rebuilds the pairs of every tenant and fails
-- on a tenant database that has no pair table or views. Every pair rebuild reads the two shared tables, so without them every import
-- fails. The tables stay empty and unread until the new DAGs run.
--
-- WHERE. Step 1 runs ONCE in the base database (`USE <shared_db>`). Step 2 runs in EVERY {tenant}_tenant database
-- (`USE` each in turn; the pair table is per tenant, STARROCKS_RADIANT_PER_TENANT_MAPPING in
-- radiant/tasks/data/radiant_tables.py). A single-tenant deployment runs both in the base database.
--
-- Substitute the placeholders before a run:
--   <shared_db>        the base database
--   <COLOCATE_GROUP>   the `colocate_with` value that `SHOW CREATE TABLE germline__snv__occurrence` shows in the same
--                      tenant database (`radiant_radiant.query_group` by default). Another value gives no error, but
--                      the join to the SNV occurrences is no longer local.
--
-- The statements are copies of init/germline_snv_cnv_comphet{,_*}_create_table.sql and
-- open_data/init/{ensembl_cds,ensembl_mane_transcript}_create_table.sql, with IF NOT EXISTS: a re-run, or a run on a
-- new deployment, does nothing. IF NOT EXISTS also keeps an old view definition: a later rule change drops the views
-- in a migration of its own.

-- Step 1, base database.
CREATE TABLE IF NOT EXISTS ensembl_cds (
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

CREATE TABLE IF NOT EXISTS ensembl_mane_transcript (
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

-- Step 2, every {tenant}_tenant database.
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

-- Step 2, continued: the rules of the pairs, in three views, in this order (each reads the ones before): the CNV
-- sides, the SNV sides, the pairs with their status. Copies of
-- sql/radiant/init/germline_snv_cnv_comphet_{cnv,snv,pair}_create_table.sql, whose comments explain each rule.

CREATE VIEW IF NOT EXISTS germline__snv_cnv__comphet_cnv AS
WITH
proband_task AS (
    SELECT tenant_code, case_id, seq_id, task_id, task_type, experimental_strategy, sex
    FROM <shared_db>.staging_sequencing_experiment
    WHERE analysis_type = 'germline'
      AND family_role = 'proband'
      AND NOT deleted
),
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
gene_region AS (
    SELECT gene_id, chromosome,
           MIN(CASE WHEN strand = '+' THEN `start` - 5000 ELSE `start` END) AS `start`,
           MAX(CASE WHEN strand = '-' THEN `end` + 5000 ELSE `end` END)     AS `end`
    FROM <shared_db>.ensembl_mane_transcript
    GROUP BY gene_id, chromosome
),
cnv_gene AS (
    SELECT c.case_id, c.seq_id, c.task_id, c.cnv_id, r.gene_id,
           ANY_VALUE(c.tenant_code) AS tenant_code, ANY_VALUE(c.chromosome) AS chromosome,
           ANY_VALUE(c.`start`) AS `start`, ANY_VALUE(c.`end`) AS `end`, ANY_VALUE(c.cn) AS cn,
           ANY_VALUE(c.cipos) AS cipos, ANY_VALUE(c.ciend) AS ciend, ANY_VALUE(c.parental_origin) AS parental_origin,
           ANY_VALUE(r.`start`) AS gene_start, ANY_VALUE(r.`end`) AS gene_end
    FROM (
        SELECT c.*, b.bin
        FROM cnv c, unnest(array_generate(c.`start` DIV 1000000, c.`end` DIV 1000000)) AS b(bin)
    ) c
    JOIN [BROADCAST] (
        SELECT r.*, b.bin
        FROM gene_region r, unnest(array_generate(r.`start` DIV 1000000, r.`end` DIV 1000000)) AS b(bin)
    ) r ON r.chromosome = c.chromosome AND r.bin = c.bin AND r.`start` <= c.`end` AND r.`end` >= c.`start`
    WHERE c.chromosome <> 'X'
       OR COALESCE(c.sex, '') = 'female'
       OR LEAST(c.`end`, r.`end`, 2781479) >= GREATEST(c.`start`, r.`start`, 10001)
       OR LEAST(c.`end`, r.`end`, 156030895) >= GREATEST(c.`start`, r.`start`, 155701383)
    GROUP BY c.case_id, c.seq_id, c.task_id, c.cnv_id, r.gene_id
),
cds_hit AS (
    SELECT DISTINCT c.seq_id, c.task_id, c.cnv_id, c.gene_id
    FROM cnv_gene c
    JOIN <shared_db>.ensembl_cds x ON x.gene_id = c.gene_id AND x.chromosome = c.chromosome
         AND x.`start` <= c.`end` AND x.`end` >= c.`start`
    WHERE x.is_mane_select OR x.is_mane_plus_clinical
)
SELECT c.tenant_code, c.case_id, c.seq_id, c.task_id, c.cnv_id, c.gene_id, c.chromosome, c.`start`, c.`end`, c.cn,
       c.cipos, c.ciend, c.parental_origin, c.gene_start, c.gene_end,
       h.cnv_id IS NOT NULL                              AS on_cds,
       c.`start` > c.gene_start AND c.`end` < c.gene_end AS both_breakpoints_in_gene
FROM cnv_gene c
LEFT JOIN cds_hit h ON h.seq_id = c.seq_id AND h.task_id = c.task_id AND h.cnv_id = c.cnv_id AND h.gene_id = c.gene_id
WHERE c.cn = 1 OR c.`start` > c.gene_start OR c.`end` < c.gene_end;

CREATE VIEW IF NOT EXISTS germline__snv_cnv__comphet_snv AS
WITH
proband_task AS (
    SELECT tenant_code, case_id, seq_id, task_id, experimental_strategy, sex
    FROM <shared_db>.staging_sequencing_experiment
    WHERE analysis_type = 'germline'
      AND family_role = 'proband'
      AND NOT deleted
),
snv AS (
    SELECT p.tenant_code, p.case_id, o.part, o.seq_id, o.task_id, o.locus_id, o.ad_ratio, o.ad_total, o.zygosity,
           o.parental_origin, v.`start`
    FROM germline__snv__occurrence o
    JOIN snv__variant v ON v.locus_id = o.locus_id
    JOIN proband_task p ON p.seq_id = o.seq_id AND p.task_id = o.task_id
    LEFT SEMI JOIN germline__snv_cnv__comphet_cnv e
        ON e.case_id = p.case_id AND e.seq_id = p.seq_id
    WHERE o.gq >= 20 AND o.filter = 'PASS' AND o.ad_alt >= 3
      AND v.chromosome <> 'Y'
      AND (v.chromosome <> 'X'
           OR COALESCE(p.sex, '') = 'female'
           OR v.`start` BETWEEN 10001 AND 2781479
           OR v.`start` BETWEEN 155701383 AND 156030895)
      AND COALESCE(v.gnomad_af, 0) < 0.05
      AND COALESCE(CASE p.experimental_strategy WHEN 'wgs' THEN v.germline_pf_wgs_not_affected
                                                 WHEN 'wxs' THEN v.germline_pf_wxs_not_affected END, 0) < 0.05
)
SELECT s.tenant_code, s.case_id, s.part, s.seq_id, s.task_id, s.locus_id, m.gene_id,
       ANY_VALUE(c.symbol) AS symbol,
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
GROUP BY s.tenant_code, s.case_id, s.part, s.seq_id, s.task_id, s.locus_id, m.gene_id;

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
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW TABLES LIKE 'ensembl_cds';                  -- in the base database: one row
--   SHOW TABLES LIKE 'ensembl_mane_transcript';      -- in the base database: one row
--   SHOW TABLES LIKE 'germline__snv_cnv__comphet';   -- in each tenant database: one row
--   SHOW CREATE TABLE germline__snv_cnv__comphet;    -- in each tenant database: the same `colocate_with` as
--                                                    -- SHOW CREATE TABLE germline__snv__occurrence
--   SHOW TABLES LIKE 'germline__snv_cnv__comphet_%'; -- in each tenant database: three rows
--   SELECT count(*) FROM germline__snv_cnv__comphet_pair;  -- in each tenant database: succeeds
--
-- After the next radiant-import-open-data run (its gate runs a source with no ledger row, so no force_import):
--
--   SELECT count(*) FROM ensembl_cds;                -- more than 0
--   SELECT count(*) FROM ensembl_mane_transcript;    -- more than 0
