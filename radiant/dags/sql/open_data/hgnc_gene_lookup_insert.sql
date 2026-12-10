INSERT OVERWRITE {{ mapping.starrocks_hgnc_gene_lookup }}
-- An id that no gene, or more than one gene, claims gets no row, so the joins read null instead of guessing.
WITH genes AS (
    SELECT hgnc_id, symbol, prev_symbol, ensembl_gene_id, CAST(entrez_id AS STRING) AS entrez_id
    FROM {{ mapping.iceberg_hgnc }}
),
-- Every hgnc_id that leads to a gene still present: itself, or the one present gene it was merged into.
-- A gene still in the release wins over a withdrawal that is more recent than the release.
resolved AS (
    SELECT hgnc_id, hgnc_id AS target_id, symbol
    FROM genes
    UNION ALL
    SELECT w.hgnc_id, g.hgnc_id AS target_id, g.symbol
    FROM {{ mapping.iceberg_hgnc_withdrawn }} w
    JOIN genes g ON g.hgnc_id = w.merged_into_hgnc_ids[1]
    LEFT ANTI JOIN genes p ON p.hgnc_id = w.hgnc_id
    WHERE w.status = 'Merged/Split'
      AND array_length(w.merged_into_hgnc_ids) = 1
),
current_ids AS (
    SELECT 'ensembl' AS id_type, ensembl_gene_id AS id, hgnc_id FROM genes WHERE ensembl_gene_id IS NOT NULL
    UNION ALL
    SELECT 'entrez' AS id_type, entrez_id AS id, hgnc_id FROM genes WHERE entrez_id IS NOT NULL
),
-- An id that no gene of the release carries: the gene its historical pairs name, when they name only one.
historical_ids AS (
    SELECT x.id_type, x.id, MIN(x.hgnc_id) AS hgnc_id
    FROM {{ mapping.iceberg_hgnc_xref }} x
    LEFT ANTI JOIN current_ids c ON c.id_type = x.id_type AND c.id = x.id
    WHERE x.id_type IN ('ensembl', 'entrez')
    GROUP BY x.id_type, x.id
    HAVING COUNT(DISTINCT x.hgnc_id) = 1
),
current_symbols AS (
    SELECT symbol AS id, MIN(hgnc_id) AS hgnc_id
    FROM genes
    WHERE symbol IS NOT NULL
    GROUP BY symbol
    HAVING COUNT(DISTINCT hgnc_id) = 1
),
previous_symbols AS (
    SELECT p.id, MIN(p.hgnc_id) AS hgnc_id
    FROM (SELECT unnest AS id, hgnc_id FROM genes, unnest(prev_symbol)) p
    LEFT ANTI JOIN genes c ON c.symbol = p.id
    GROUP BY p.id
    HAVING COUNT(DISTINCT p.hgnc_id) = 1
),
lookup_keys AS (
    SELECT id_type, id, MIN(hgnc_id) AS hgnc_id
    FROM current_ids
    GROUP BY id_type, id
    HAVING COUNT(DISTINCT hgnc_id) = 1
    UNION ALL
    SELECT id_type, id, hgnc_id FROM historical_ids
    UNION ALL
    SELECT 'symbol' AS id_type, id, hgnc_id FROM current_symbols
    UNION ALL
    SELECT 'symbol' AS id_type, id, hgnc_id FROM previous_symbols
)
SELECT k.id_type, k.id, r.target_id AS hgnc_id, r.symbol
FROM lookup_keys k
JOIN resolved r ON r.hgnc_id = k.hgnc_id
UNION ALL
-- Both forms are keys, so a source giving the bare number joins by plain equality like the others.
SELECT 'hgnc' AS id_type, hgnc_id AS id, target_id AS hgnc_id, symbol
FROM resolved
UNION ALL
SELECT 'hgnc' AS id_type, regexp_replace(hgnc_id, '^HGNC:', '') AS id, target_id AS hgnc_id, symbol
FROM resolved
;
