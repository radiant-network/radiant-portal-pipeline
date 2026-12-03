-- Variant facts: one row per classified (locus, transcript) with every value a variant criterion reads.
-- No rule logic here. ${classified}: the MANE Select consequences in scope of the loci of the cases asked for.
WITH classified AS (
    ${classified}
),
clinvar AS (
    SELECT
        locus_id,
        name,
        chromosome,
        start,
        coalesce(gs.current, split_part(split_part(geneinfo, '|', 1), ':', 1)) AS symbol,
        arrays_overlap(clin_sig, ['Pathogenic']) AS pathogenic,
        arrays_overlap(clin_sig, ['Pathogenic', 'Likely_pathogenic', 'Pathogenic/Likely_pathogenic']) AS plp,
        arrays_overlap(clin_sig, ['Benign', 'Likely_benign', 'Benign/Likely_benign']) AS blb,
        array_join(mc, ',') LIKE '%missense_variant%' AS missense,
        array_join(mc, ',') REGEXP 'nonsense|frameshift_variant|splice_donor_variant|splice_acceptor_variant' AS lof,
        array_join(mc, ',') LIKE '%inframe%' AS inframe
    FROM ${shared_db}.clinvar
    LEFT JOIN ${output_db}.gene_symbol gs ON gs.symbol = split_part(split_part(geneinfo, '|', 1), ':', 1)
    -- Review status: the best star rating among the variant's RCV (one per condition).
    WHERE locus_id IN (
        SELECT locus_id FROM ${shared_db}.clinvar_rcv_summary
        GROUP BY locus_id
        HAVING max(review_status_stars) >= ${clinvar_min_stars}
    )
),
clinvar_locus AS (
    SELECT cv.locus_id, max(IF(cv.plp, 1, 0)) = 1 AS plp, max(IF(cv.plp, r.stars, 0)) AS plp_stars
    FROM clinvar cv
    LEFT JOIN (
        SELECT locus_id, max(review_status_stars) AS stars FROM ${shared_db}.clinvar_rcv_summary GROUP BY locus_id
    ) r ON r.locus_id = cv.locus_id
    GROUP BY cv.locus_id
),
-- PM1 window: each ClinVar variant goes into its position bin and both neighbours, so that the
-- "within window_bp" range join becomes an equi-join on (chromosome, bin).
clinvar_binned AS (
    SELECT cv.*, floor(cv.start / ${pm1_window_bp}) + shift.d AS bin
    FROM clinvar cv
    CROSS JOIN (SELECT -1 AS d UNION ALL SELECT 0 UNION ALL SELECT 1) shift
),
clinvar_window AS (
    SELECT
        v.locus_id,
        sum(IF(cv.plp AND cv.missense, 1, 0)) AS plp_missense,
        sum(IF(cv.blb AND cv.missense, 1, 0)) AS blb_missense
    FROM ${tenant_db}.snv__variant v
    JOIN clinvar_binned cv ON cv.chromosome = v.chromosome AND cv.bin = floor(v.start / ${pm1_window_bp})
    WHERE abs(cv.start - v.start) <= ${pm1_window_bp}
        AND cv.locus_id <> v.locus_id
        AND v.locus_id IN (SELECT locus_id FROM classified)
    GROUP BY v.locus_id
),
-- PS1/PM5: ClinVar P/LP missense of another variant at the same residue of the classified MANE Select transcript.
missense_residue AS (
    SELECT
        k.locus_id,
        k.transcript_id,
        CAST(regexp_extract(c.aa_change, '^p[.]([A-Z][a-z]{2})([0-9]+)([A-Z][a-z]{2})$$', 2) AS INT) AS position,
        regexp_extract(c.aa_change, '^p[.]([A-Z][a-z]{2})([0-9]+)([A-Z][a-z]{2})$$', 3) AS alt_aa
    FROM classified k
    JOIN ${shared_db}.snv__consequence c ON c.locus_id = k.locus_id AND c.transcript_id = k.transcript_id
    WHERE array_contains(c.consequences, 'missense_variant')
),
same_residue AS (
    SELECT
        m.locus_id,
        m.transcript_id,
        max(IF(p.alt_aa = m.alt_aa, IF(cv.pathogenic, 2, 1), 0)) AS same_aa,
        max(IF(p.alt_aa <> m.alt_aa, IF(cv.pathogenic, 2, 1), 0)) AS same_residue
    FROM missense_residue m
    JOIN ${output_db}.clinvar_protein p ON p.transcript_id = m.transcript_id AND p.position = m.position
    JOIN clinvar cv ON cv.name = p.variation_id AND cv.plp
    WHERE cv.locus_id <> m.locus_id
    GROUP BY m.locus_id, m.transcript_id
),
-- OMIM inheritance of the classified transcript's gene: snv__variant's comes from the variant's picked gene, which
-- can be an overlapping one.
omim AS (
    SELECT coalesce(gs.current, o.symbol) AS symbol,
        array_remove(array_unique_agg(o.inheritance_code), NULL) AS inheritance_code
    FROM ${shared_db}.omim_gene_panel o
    LEFT JOIN ${output_db}.gene_symbol gs ON gs.symbol = o.symbol
    GROUP BY coalesce(gs.current, o.symbol)
),
clinvar_gene AS (
    SELECT
        symbol,
        sum(IF(plp, 1, 0)) AS plp,
        sum(IF(plp AND missense, 1, 0)) AS plp_missense,
        sum(IF(plp AND lof, 1, 0)) AS plp_lof,
        sum(IF(blb AND missense, 1, 0)) AS blb_missense
    FROM clinvar
    GROUP BY symbol
),
-- Missense of the gene that at least one submitter calls P/LP, whatever the aggregate class (a conflict counts).
missense_submitted AS (
    SELECT cv.symbol, count(DISTINCT cv.locus_id) AS n
    FROM clinvar cv
    JOIN ${shared_db}.clinvar_rcv_summary r ON r.locus_id = cv.locus_id
    WHERE cv.missense AND array_length(array_filter(x -> lower(x.clinical_significance) LIKE '%pathogenic%'
        AND lower(x.clinical_significance) NOT LIKE '%conflict%', r.submissions)) > 0
    GROUP BY cv.symbol
),
splice_locus AS (
    SELECT k.locus_id, k.transcript_id, replace(v.chromosome, 'chr', '') AS chromosome, v.start
    FROM classified k
    JOIN ${shared_db}.snv__consequence c ON c.locus_id = k.locus_id AND c.transcript_id = k.transcript_id
    JOIN ${tenant_db}.snv__variant v ON v.locus_id = k.locus_id
    WHERE arrays_overlap(c.consequences, ['splice_donor_variant', 'splice_acceptor_variant'])
),
-- Each exon edge goes into its 1 kb bin and both neighbours, so that "within 3 bp" becomes an equi-join (as PM1).
exon_edge AS (
    SELECT edge.chromosome, edge.pos, floor(edge.pos / 1000) + shift.d AS bin,
        edge.transcript_ids, edge.ensembl_phase, edge.ensembl_end_phase
    FROM (
        SELECT replace(chromosome, 'chr', '') AS chromosome, start AS pos, transcript_ids, ensembl_phase,
            ensembl_end_phase
        FROM ${shared_db}.ensembl_exon_by_gene
        UNION ALL
        SELECT replace(chromosome, 'chr', ''), end, transcript_ids, ensembl_phase, ensembl_end_phase
        FROM ${shared_db}.ensembl_exon_by_gene
    ) edge
    CROSS JOIN (SELECT -1 AS d UNION ALL SELECT 0 UNION ALL SELECT 1) shift
),
-- Exon skipped by a canonical splice variant: the transcript's exon with an edge within 3 bp of it. Its frame shifts
-- when its Ensembl start and end phases differ; an exon partly non-coding (phase -1) counts as in frame.
splice_exon AS (
    SELECT
        s.locus_id,
        s.transcript_id,
        max(IF(x.ensembl_phase <> x.ensembl_end_phase AND x.ensembl_phase <> '-1' AND x.ensembl_end_phase <> '-1',
            1, 0)) = 1 AS frameshift
    FROM splice_locus s
    JOIN exon_edge x ON x.chromosome = s.chromosome AND x.bin = floor(s.start / 1000)
    WHERE abs(s.start - x.pos) <= 3
        AND array_contains(array_map(t -> split_part(t, '.', 1), x.transcript_ids), s.transcript_id)
    GROUP BY s.locus_id, s.transcript_id
),
-- Exons of each classified transcript, numbered 5' to 3' on its strand.
tx_exon AS (
    SELECT x.transcript_id, x.start, x.end, x.strand, x.end - x.start + 1 AS len,
        row_number() OVER (PARTITION BY x.transcript_id ORDER BY IF(x.strand IN ('-', '-1'), -x.start, x.start)) AS idx,
        count(*) OVER (PARTITION BY x.transcript_id) AS n
    FROM (
        SELECT DISTINCT split_part(u.t, '.', 1) AS transcript_id, e.start, e.end, e.strand
        FROM ${shared_db}.ensembl_exon_by_gene e
        CROSS JOIN unnest(e.transcript_ids) AS u(t)
    ) x
    WHERE x.transcript_id IN (SELECT transcript_id FROM classified)
),
-- Stop or frameshift: its exon, nt from it to that exon's 3' end, and nt from it to the stop codon (a frameshift's
-- p.(...fsTerN) counts N codons from the first changed one; without N, the variant's own position).
truncating_exon AS (
    SELECT k.locus_id, k.transcript_id, x.idx, x.n, x.strand, v.start AS pos,
        IF(x.strand IN ('-', '-1'), v.start - x.start, x.end - v.start) AS exon_3p_nt,
        IF(array_contains(c.consequences, 'frameshift_variant'),
            coalesce((CAST(regexp_extract(c.aa_change, 'fsTer([0-9]+)$$', 1) AS INT) - 1) * 3, 0), 0) AS ptc_nt
    FROM classified k
    JOIN ${shared_db}.snv__consequence c ON c.locus_id = k.locus_id AND c.transcript_id = k.transcript_id
    JOIN ${tenant_db}.snv__variant v ON v.locus_id = k.locus_id
    JOIN tx_exon x ON x.transcript_id = k.transcript_id AND v.start BETWEEN x.start AND x.end
    WHERE arrays_overlap(c.consequences, ['stop_gained', 'frameshift_variant'])
),
-- Walk the exons 3' of the variant: exon j covers nt [first_nt, last_nt] from the variant.
ptc_walk AS (
    SELECT t.locus_id, t.transcript_id, t.n - j.idx AS exons_from_end, t.ptc_nt,
        IF(j.idx = t.idx, 0, t.exon_3p_nt + 1 + run - j.len) AS first_nt, t.exon_3p_nt + run AS last_nt
    FROM (
        SELECT t.locus_id, t.transcript_id, t.idx, t.n, t.exon_3p_nt, t.ptc_nt, j.idx AS j_idx, j.len,
            sum(IF(j.idx > t.idx, j.len, 0)) OVER (PARTITION BY t.locus_id, t.transcript_id ORDER BY j.idx
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run
        FROM truncating_exon t
        JOIN tx_exon j ON j.transcript_id = t.transcript_id AND j.idx >= t.idx
    ) t
    JOIN tx_exon j ON j.transcript_id = t.transcript_id AND j.idx = t.j_idx
),
ptc AS (
    SELECT locus_id, transcript_id, min(exons_from_end) AS exons_from_end, min(last_nt - ptc_nt) AS ptc_3p_nt
    FROM ptc_walk
    WHERE ptc_nt BETWEEN first_nt AND last_nt
    GROUP BY locus_id, transcript_id
),
-- Canonical splice site: how far from the 3' end its skipped exon (an edge within 3 bp) is.
splice_exon_rank AS (
    SELECT s.locus_id, s.transcript_id, min(x.n - x.idx) AS exons_from_end
    FROM splice_locus s
    JOIN tx_exon x ON x.transcript_id = s.transcript_id
    WHERE abs(s.start - x.start) <= 3 OR abs(s.start - x.end) <= 3
    GROUP BY s.locus_id, s.transcript_id
),
-- PVS1 critical region proxy: expert ClinVar P/LP loss-of-function variants of the gene 3' of the variant.
lof_locus AS (
    SELECT DISTINCT k.locus_id, k.transcript_id, v.start AS pos, coalesce(gs.current, c.symbol) AS symbol, x.strand
    FROM classified k
    JOIN ${shared_db}.snv__consequence c ON c.locus_id = k.locus_id AND c.transcript_id = k.transcript_id
    JOIN ${tenant_db}.snv__variant v ON v.locus_id = k.locus_id
    JOIN tx_exon x ON x.transcript_id = k.transcript_id AND x.idx = 1
    LEFT JOIN ${output_db}.gene_symbol gs ON gs.symbol = c.symbol
    WHERE arrays_overlap(c.consequences,
        ['stop_gained', 'frameshift_variant', 'splice_donor_variant', 'splice_acceptor_variant'])
),
lof_3p AS (
    SELECT l.locus_id, l.transcript_id, count(DISTINCT cv.locus_id) AS n
    FROM lof_locus l
    JOIN clinvar cv ON cv.symbol = l.symbol AND cv.plp AND cv.lof AND cv.locus_id <> l.locus_id
    JOIN (SELECT locus_id, max(review_status_stars) AS stars FROM ${shared_db}.clinvar_rcv_summary GROUP BY locus_id) r
        ON r.locus_id = cv.locus_id AND r.stars >= ${critical_min_stars}
    WHERE IF(l.strand IN ('-', '-1'), cv.start < l.pos, cv.start > l.pos)
    GROUP BY l.locus_id, l.transcript_id
),
-- In-frame indel inside a tandem repeat: at least half the span of its reference allele lies in a simpleRepeat
-- interval.
repeat_hit AS (
    SELECT DISTINCT k.locus_id, r.chromosome, r.bin, r.start AS r_start, r.end AS r_end
    FROM classified k
    JOIN ${shared_db}.snv__consequence c ON c.locus_id = k.locus_id AND c.transcript_id = k.transcript_id
    JOIN ${tenant_db}.snv__variant v ON v.locus_id = k.locus_id
    JOIN ${output_db}.repeat_region r ON r.chromosome = replace(v.chromosome, 'chr', '') AND r.bin = floor(v.start / 10000)
    WHERE arrays_overlap(c.consequences, ['inframe_insertion', 'inframe_deletion'])
        AND 2 * (least(r.end, v.start + length(v.reference) - 1) - greatest(r.start, v.start) + 1) >= length(v.reference)
),
-- A repeat with another ClinVar P/LP in-frame indel has a function (polyalanine tracts).
-- shortcut: ClinVar variants in the repeat's other 10 kb bins are missed; repeats that long are rare.
repeat_locus AS (
    SELECT h.locus_id, max(IF(cv.locus_id IS NOT NULL, 1, 0)) = 1 AS plp_indel
    FROM repeat_hit h
    LEFT JOIN clinvar cv ON replace(cv.chromosome, 'chr', '') = h.chromosome AND floor(cv.start / 10000) = h.bin
        AND cv.start BETWEEN h.r_start AND h.r_end AND cv.plp AND cv.inframe AND cv.locus_id <> h.locus_id
    GROUP BY h.locus_id
),
-- Cases reported in ClinVar (no submission text): distinct submitters calling the variant P/LP (best RCV), and the
-- PubMed articles ClinVar cites for it.
clinvar_reported AS (
    SELECT r.locus_id,
        max(array_length(array_filter(x -> x IS NOT NULL, array_distinct(array_map(x ->
            IF(lower(x.clinical_significance) LIKE '%pathogenic%' AND lower(x.clinical_significance) NOT LIKE '%conflict%',
                x.submitter, NULL), r.submissions))))) AS plp_submitters
    FROM ${shared_db}.clinvar_rcv_summary r
    WHERE r.locus_id IN (SELECT locus_id FROM classified)
    GROUP BY r.locus_id
),
clinvar_cited AS (
    SELECT cv.locus_id, max(array_length(ct.pmids)) AS pmids
    FROM ${shared_db}.clinvar cv
    JOIN ${output_db}.clinvar_citation ct ON ct.variation_id = cv.name
    WHERE cv.locus_id IN (SELECT locus_id FROM classified)
    GROUP BY cv.locus_id
),
-- dbNSFP scores REVEL on few transcripts: when the classified one has none, the best of the gene's other transcripts.
gene_revel AS (
    SELECT k.locus_id, k.transcript_id, max(d.revel_score) AS revel
    FROM classified k
    JOIN ${shared_db}.snv__consequence c ON c.locus_id = k.locus_id AND c.transcript_id = k.transcript_id
    JOIN ${shared_db}.snv__consequence o
        ON o.locus_id = k.locus_id AND o.symbol = c.symbol AND o.transcript_id <> k.transcript_id
    JOIN ${shared_db}.dbnsfp d ON d.locus_id = k.locus_id AND d.ensembl_transcript_id = o.transcript_id
    WHERE c.revel_score IS NULL AND array_contains(c.consequences, 'missense_variant') AND d.revel_score IS NOT NULL
    GROUP BY k.locus_id, k.transcript_id
),
-- BayesDel noAF of each classified missense, from dbNSFP: the classified transcript's, else the locus's best.
bayesdel AS (
    SELECT k.locus_id, k.transcript_id,
        coalesce(max(IF(d.ensembl_transcript_id = k.transcript_id, d.BayesDel_noAF_score, NULL)),
            max(d.BayesDel_noAF_score)) AS score
    FROM classified k
    JOIN ${shared_db}.snv__consequence c ON c.locus_id = k.locus_id AND c.transcript_id = k.transcript_id
    JOIN ${tenant_db}.snv__variant v ON v.locus_id = k.locus_id
    JOIN ${dbnsfp_table} d
        ON d.start = v.start AND d.reference = v.reference AND d.alternate = v.alternate
        AND replace(d.chromosome, 'chr', '') = replace(v.chromosome, 'chr', '')
    WHERE array_contains(c.consequences, 'missense_variant')
    GROUP BY k.locus_id, k.transcript_id
),
-- gnomAD v4.1 joint (exomes + genomes) highest filtering allele frequency (FAF95) across groups.
gnomad_faf AS (
    SELECT v.locus_id, max(j.faf95_max_joint) AS faf
    FROM (SELECT DISTINCT locus_id FROM classified) k
    JOIN ${tenant_db}.snv__variant v ON v.locus_id = k.locus_id
    JOIN ${gnomad_joint_table} j
        ON j.start = v.start AND j.reference = v.reference AND j.alternate = v.alternate
        AND replace(j.chromosome, 'chr', '') = replace(v.chromosome, 'chr', '')
    GROUP BY v.locus_id
),
-- CDS length and missense Z of each classified transcript, from the gnomAD constraint metrics.
cds AS (
    SELECT transcript AS transcript_id, max(cds_length) AS cds_length, max(mis_z_score) AS mis_z
    FROM ${constraint_table}
    WHERE transcript IN (SELECT transcript_id FROM classified)
    GROUP BY transcript
)
SELECT
    c.locus_id,
    c.transcript_id,
    c.symbol,
    c.consequences,
    CAST(coalesce(c.revel_score, gr.revel) AS DOUBLE) AS revel_score,
    c.revel_score IS NULL AND gr.revel IS NOT NULL AS revel_other_transcript,
    CAST(bd.score AS DOUBLE) AS bayesdel_score,
    CAST(c.spliceai_ds AS DOUBLE) AS spliceai_ds,
    CAST(c.gnomad_loeuf AS DOUBLE) AS gnomad_loeuf,
    CAST(nullif(c.exon_rank, '') AS BIGINT) AS exon_rank,
    CAST(nullif(c.exon_total, '') AS BIGINT) AS exon_total,
    se.frameshift AS splice_frameshift,
    CAST(te.exon_3p_nt AS BIGINT) AS exon_3p_nt,
    CAST(pt.exons_from_end AS BIGINT) AS ptc_exons_from_end,
    CAST(pt.ptc_3p_nt AS BIGINT) AS ptc_3p_nt,
    CAST(sr2.exons_from_end AS BIGINT) AS splice_exons_from_end,
    CAST(coalesce(l3.n, 0) AS BIGINT) AS plp_lof_3p,
    CAST(coalesce(rp.plp_submitters, 0) AS BIGINT) AS clinvar_plp_submitters,
    CAST(coalesce(cc.pmids, 0) AS BIGINT) AS clinvar_pmids,
    -- Share of the protein lost from the first changed residue of a stop or a frameshift.
    IF(arrays_overlap(c.consequences, ['stop_gained', 'frameshift_variant']),
        1 - (CAST(nullif(regexp_extract(c.aa_change, '^p[.][A-Z][a-z]{2}([0-9]+)', 1), '') AS DOUBLE) - 1) * 3
            / nullif(cd.cds_length, 0), NULL) AS removed_fraction,
    CAST(cd.mis_z AS DOUBLE) AS gnomad_mis_z,
    rl.locus_id IS NOT NULL AS in_repeat,
    coalesce(rl.plp_indel, FALSE) AS repeat_plp_indel,
    c.dna_change AS hgvsc,
    c.aa_change AS hgvsp,
    ${gnomad_frequency} AS gnomad_af,
    CAST(g.an AS BIGINT) AS gnomad_an,
    CAST(g.hom AS BIGINT) AS gnomad_hom,
    v.germline_pf_wgs_not_affected,
    CAST(v.germline_pn_wgs_not_affected AS BIGINT) AS germline_pn_wgs_not_affected,
    v.germline_pf_wxs_not_affected,
    CAST(v.germline_pn_wxs_not_affected AS BIGINT) AS germline_pn_wxs_not_affected,
    v.germline_af_wgs_not_affected,
    v.germline_af_wxs_not_affected,
    CAST(coalesce(v.germline_hom_wgs_not_affected, 0) + coalesce(v.germline_hom_wxs_not_affected, 0) AS BIGINT)
        AS local_hom_not_affected,
    om.inheritance_code AS omim_inheritance,
    CAST(cgn.hi_score AS BIGINT) AS clingen_hi_score,
    coalesce(cgn.no_disease, FALSE) AS clingen_no_disease,
    coalesce(cl.plp, FALSE) AS clinvar_plp,
    CAST(coalesce(cl.plp_stars, 0) AS BIGINT) AS clinvar_plp_stars,
    CAST(coalesce(w.plp_missense, 0) AS BIGINT) AS clinvar_plp_missense_window,
    CAST(coalesce(w.blb_missense, 0) AS BIGINT) AS clinvar_blb_missense_window,
    CAST(coalesce(sr.same_aa, 0) AS BIGINT) AS clinvar_same_aa,
    CAST(coalesce(sr.same_residue, 0) AS BIGINT) AS clinvar_same_residue,
    CAST(coalesce(cg.plp, 0) AS BIGINT) AS gene_plp,
    CAST(coalesce(cg.plp_missense, 0) AS BIGINT) AS gene_plp_missense,
    CAST(coalesce(ms.n, 0) AS BIGINT) AS gene_missense_submitted_plp,
    CAST(coalesce(cg.plp_lof, 0) AS BIGINT) AS gene_plp_lof,
    CAST(coalesce(cg.blb_missense, 0) AS BIGINT) AS gene_blb_missense,
    -- PS4: carriers and sequenced patients of the tenant, affected vs not affected (ETL frequencies).
    CAST(coalesce(v.germline_pc_wgs_affected, 0) + coalesce(v.germline_pc_wxs_affected, 0) AS BIGINT)
        AS affected_carriers,
    CAST(coalesce(v.germline_pn_wgs_affected, 0) + coalesce(v.germline_pn_wxs_affected, 0) AS BIGINT)
        AS affected_total,
    CAST(coalesce(v.germline_pc_wgs_not_affected, 0) + coalesce(v.germline_pc_wxs_not_affected, 0) AS BIGINT)
        AS not_affected_carriers,
    CAST(coalesce(v.germline_pn_wgs_not_affected, 0) + coalesce(v.germline_pn_wxs_not_affected, 0) AS BIGINT)
        AS not_affected_total
FROM ${shared_db}.snv__consequence c
JOIN classified k ON k.locus_id = c.locus_id AND k.transcript_id = c.transcript_id
JOIN ${tenant_db}.snv__variant v ON v.locus_id = c.locus_id
LEFT JOIN ${shared_db}.gnomad_genomes_v3 g ON g.locus_id = c.locus_id
LEFT JOIN clinvar_locus cl ON cl.locus_id = c.locus_id
LEFT JOIN clinvar_window w ON w.locus_id = c.locus_id
LEFT JOIN splice_exon se ON se.locus_id = c.locus_id AND se.transcript_id = c.transcript_id
LEFT JOIN truncating_exon te ON te.locus_id = c.locus_id AND te.transcript_id = c.transcript_id
LEFT JOIN ptc pt ON pt.locus_id = c.locus_id AND pt.transcript_id = c.transcript_id
LEFT JOIN splice_exon_rank sr2 ON sr2.locus_id = c.locus_id AND sr2.transcript_id = c.transcript_id
LEFT JOIN cds cd ON cd.transcript_id = c.transcript_id
LEFT JOIN gnomad_faf gf ON gf.locus_id = c.locus_id
LEFT JOIN bayesdel bd ON bd.locus_id = c.locus_id AND bd.transcript_id = c.transcript_id
LEFT JOIN gene_revel gr ON gr.locus_id = c.locus_id AND gr.transcript_id = c.transcript_id
LEFT JOIN clinvar_reported rp ON rp.locus_id = c.locus_id
LEFT JOIN clinvar_cited cc ON cc.locus_id = c.locus_id
LEFT JOIN lof_3p l3 ON l3.locus_id = c.locus_id AND l3.transcript_id = c.transcript_id
LEFT JOIN repeat_locus rl ON rl.locus_id = c.locus_id
LEFT JOIN same_residue sr ON sr.locus_id = c.locus_id AND sr.transcript_id = c.transcript_id
-- Gene joins on the current HGNC symbol: each source has its own release.
LEFT JOIN ${output_db}.gene_symbol gs ON gs.symbol = c.symbol
LEFT JOIN clinvar_gene cg ON cg.symbol = coalesce(gs.current, c.symbol)
LEFT JOIN missense_submitted ms ON ms.symbol = coalesce(gs.current, c.symbol)
LEFT JOIN ${output_db}.clingen_gene cgn ON cgn.symbol = coalesce(gs.current, c.symbol)
LEFT JOIN omim om ON om.symbol = coalesce(gs.current, c.symbol)
