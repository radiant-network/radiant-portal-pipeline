-- SNV x CNV compound hets (RAD-605), view 1 of 3: the SNV sides that can pair, one row per SNV x gene of a proband in
-- a case, with the region G of the gene. Every SNV rule (P1, S1, S2, Q1, X1) is here, one CTE per step: run a CTE
-- alone to see what it keeps. germline__snv_cnv__comphet_cnv reads it (a CNV is only checked against the genes of
-- these SNVs), then germline__snv_cnv__comphet_pair, then germline_snv_cnv_comphet_insert.sql. A NULL frequency
-- (absent from gnomAD, no non-affected patient for the strategy) passes its rule, like 0.
CREATE VIEW IF NOT EXISTS {{ mapping.starrocks_germline_snv_cnv_comphet_snv }} AS
WITH
-- The germline tasks of the probands, one row per case and task. A sequencing can be in several cases, with another
-- role or other parents in each: a pair never mixes two cases. The staging table is shared: the tenant's occurrences
-- keep its own (a seq_id belongs to one tenant).
proband_task AS (
    SELECT tenant_code, case_id, seq_id, task_id, experimental_strategy, sex
    FROM {{ mapping.starrocks_staging_sequencing_experiment }}
    WHERE analysis_type = 'germline'
      AND family_role = 'proband'
      AND NOT deleted
),
-- Q1 (the quality gate of the frequencies), S2, and X1: no pair on chrY, and on chrX for a male or `unknown` sex
-- proband only inside PAR1 or PAR2 (GRCh38). Occurrence, variant and consequence are colocated on locus_id.
snv AS (
    SELECT p.tenant_code, p.case_id, o.part, o.seq_id, o.task_id, o.locus_id, o.ad_ratio, o.ad_total, o.zygosity,
           o.parental_origin, v.chromosome, v.`start`
    FROM {{ mapping.starrocks_germline_snv_occurrence }} o
    JOIN {{ mapping.starrocks_snv_variant }} v ON v.locus_id = o.locus_id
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
    JOIN {{ mapping.starrocks_snv_consequence }} c ON c.locus_id = s.locus_id
    JOIN [BROADCAST] {{ mapping.starrocks_ensembl_mane_transcript }} m ON m.transcript_id = c.transcript_id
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
    FROM {{ mapping.starrocks_ensembl_mane_transcript }}
    GROUP BY gene_id, chromosome
)
SELECT s.*, r.`start` AS gene_start, r.`end` AS gene_end
FROM snv_gene s
JOIN [BROADCAST] gene_region r ON r.gene_id = s.gene_id AND r.chromosome = s.chromosome;
