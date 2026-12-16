INSERT OVERWRITE {{ mapping.starrocks_hgnc_gene_lookup }}
-- An id that no gene, or more than one gene, claims gets no row, so the joins read null instead of guessing.
WITH genes AS (
    SELECT hgnc_id, symbol, prev_symbol, alias_symbol, ensembl_gene_id, CAST(entrez_id AS STRING) AS entrez_id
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
-- An id that no gene of the release carries: the gene its historical pairs lead to, merges followed, when
-- they lead to only one. A gene that cannot be followed still counts as a candidate of its own.
historical_ids AS (
    SELECT x.id_type, x.id, MIN(x.hgnc_id) AS hgnc_id
    FROM {{ mapping.iceberg_hgnc_xref }} x
    LEFT JOIN resolved r ON r.hgnc_id = x.hgnc_id
    LEFT ANTI JOIN current_ids c ON c.id_type = x.id_type AND c.id = x.id
    WHERE x.id_type IN ('ensembl', 'entrez')
    GROUP BY x.id_type, x.id
    HAVING COUNT(DISTINCT COALESCE(r.target_id, x.hgnc_id)) = 1
),
current_symbols AS (
    SELECT symbol AS id, MIN(hgnc_id) AS hgnc_id
    FROM genes
    WHERE symbol IS NOT NULL
    GROUP BY symbol
    HAVING COUNT(DISTINCT hgnc_id) = 1
),
prev AS (
    SELECT unnest AS id, hgnc_id FROM genes, unnest(prev_symbol)
),
previous_symbols AS (
    SELECT p.id, MIN(p.hgnc_id) AS hgnc_id
    FROM prev p
    LEFT ANTI JOIN genes c ON c.symbol = p.id
    GROUP BY p.id
    HAVING COUNT(DISTINCT p.hgnc_id) = 1
),
-- Last resort: an alias that is a current or a previous symbol, even of several genes, is left to those.
alias_symbols AS (
    SELECT a.id, MIN(a.hgnc_id) AS hgnc_id
    FROM (SELECT unnest AS id, hgnc_id FROM genes, unnest(alias_symbol)) a
    LEFT ANTI JOIN genes c ON c.symbol = a.id
    LEFT ANTI JOIN prev p ON p.id = a.id
    GROUP BY a.id
    HAVING COUNT(DISTINCT a.hgnc_id) = 1
),
lookup_keys AS (
    SELECT id_type, id, MIN(hgnc_id) AS hgnc_id, 'current' AS matched_by
    FROM current_ids
    GROUP BY id_type, id
    HAVING COUNT(DISTINCT hgnc_id) = 1
    UNION ALL
    SELECT id_type, id, hgnc_id, 'previous' AS matched_by FROM historical_ids
    UNION ALL
    SELECT 'symbol' AS id_type, id, hgnc_id, 'current' AS matched_by FROM current_symbols
    UNION ALL
    SELECT 'symbol' AS id_type, id, hgnc_id, 'previous' AS matched_by FROM previous_symbols
    UNION ALL
    SELECT 'symbol' AS id_type, id, hgnc_id, 'alias' AS matched_by FROM alias_symbols
),
-- Both forms are keys, so a source giving the bare number joins by plain equality like the others.
hgnc_keys AS (
    SELECT hgnc_id AS id, target_id, symbol, IF(hgnc_id = target_id, 'current', 'previous') AS matched_by
    FROM resolved
)
SELECT k.id_type, k.id, r.target_id AS hgnc_id, r.symbol, k.matched_by
FROM lookup_keys k
JOIN resolved r ON r.hgnc_id = k.hgnc_id
UNION ALL
SELECT 'hgnc' AS id_type, id, target_id AS hgnc_id, symbol, matched_by
FROM hgnc_keys
UNION ALL
SELECT 'hgnc' AS id_type, regexp_replace(id, '^HGNC:', '') AS id, target_id AS hgnc_id, symbol, matched_by
FROM hgnc_keys
;
