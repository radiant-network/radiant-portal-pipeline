/* Enrich staging (seq 900001 / task 900001, CDS only) into cbtn_tenant.germline__gene_coverage.
 * QLIN rules (clin-variant-etl CoverageByGene.scala):
 *   - strip the _chr(N|X|Y|M|MT) suffix, the suffix gives the chromosome (PAR genes, one row per X/Y copy)
 *   - resolve the stripped value as a symbol (ensembl_gene.name) or an ENSG id (ensembl_gene.gene_id)
 *   - no suffix: coords from one canonical ensembl_gene row per gene (X before Y for PAR collisions)
 *   - suffix: coords pinned to the ensembl_gene row on that chromosome
 *   - raw gene kept for display and uniqueness */

DELETE FROM cbtn_tenant.germline__gene_coverage WHERE seq_id IN (900001, 900002, 900003);

INSERT INTO cbtn_tenant.germline__gene_coverage
WITH eg AS (
    SELECT gene_id, name, chromosome, start, `end`
    FROM radiant.ensembl_gene
    WHERE name IS NOT NULL
),
lookup AS (
    /* key -> (symbol, ensembl id), one row per key */
    SELECT lookup_key, resolved_symbol, resolved_ensembl FROM (
        SELECT lookup_key, resolved_symbol, resolved_ensembl,
               row_number() OVER (PARTITION BY lookup_key ORDER BY resolved_ensembl) AS rn
        FROM (
            SELECT name AS lookup_key, name AS resolved_symbol, gene_id AS resolved_ensembl FROM eg
            UNION ALL
            SELECT gene_id, name, gene_id FROM eg WHERE gene_id IS NOT NULL
        ) u
    ) r WHERE rn = 1
),
eg_by_gene AS (
    SELECT name, chromosome, start, `end` FROM (
        SELECT name, chromosome, start, `end`,
               row_number() OVER (PARTITION BY name ORDER BY chromosome) AS rn
        FROM eg
    ) r WHERE rn = 1
),
eg_by_gene_chr AS (
    SELECT name, chromosome, start, `end` FROM (
        SELECT name, chromosome, start, `end`,
               row_number() OVER (PARTITION BY name, chromosome ORDER BY start) AS rn
        FROM eg
    ) r WHERE rn = 1
),
cov AS (
    SELECT s.*,
           regexp_extract(s.gene, '_chr([0-9]+|X|Y|M|MT)$', 1)  AS suffix_chr,
           regexp_replace(s.gene, '_chr([0-9]+|X|Y|M|MT)$', '') AS gene_no_suffix
    FROM cbtn_tenant.staging_germline__gene_coverage s
    WHERE s.type = 'CDS' AND s.seq_id = 900001
),
resolved AS (
    SELECT c.*,
           coalesce(l.resolved_symbol, c.gene_no_suffix) AS symbol,
           l.resolved_ensembl                            AS ensembl_gene_id
    FROM cov c
    LEFT JOIN lookup l ON c.gene_no_suffix = l.lookup_key
)
SELECT r.seq_id, r.task_id, r.gene, r.symbol, r.ensembl_gene_id,
       CASE WHEN r.suffix_chr <> '' THEN r.suffix_chr ELSE g.chromosome END AS chromosome,
       CASE WHEN r.suffix_chr <> '' THEN gc.start ELSE g.start END          AS start,
       CASE WHEN r.suffix_chr <> '' THEN gc.`end` ELSE g.`end` END          AS `end`,
       r.size, r.average_coverage,
       r.coverage5, r.coverage15, r.coverage30, r.coverage50, r.coverage100,
       r.coverage200, r.coverage300, r.coverage400, r.coverage500, r.coverage1000
FROM resolved r
LEFT JOIN eg_by_gene g      ON r.suffix_chr = ''  AND r.symbol = g.name
LEFT JOIN eg_by_gene_chr gc ON r.suffix_chr <> '' AND r.symbol = gc.name AND r.suffix_chr = gc.chromosome;
