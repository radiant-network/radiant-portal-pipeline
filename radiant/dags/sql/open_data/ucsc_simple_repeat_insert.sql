INSERT OVERWRITE {{ mapping.starrocks_ucsc_simple_repeat }}
SELECT
    r.chromosome,
    b.bin,
    r.`start`,
    r.`end`,
    r.period,
    r.copy_number
FROM {{ mapping.iceberg_ucsc_simple_repeat }} r,
     -- One row per 10 kb bin the repeat touches, so a reader finds it with an equi-join on its own bin.
     unnest(array_generate(r.`start` DIV 10000, r.`end` DIV 10000)) AS b(bin)
WHERE r.chromosome in
    ('1', '2', '3', '4', '5', '6', '7', '8', '9', '10', '11', '12', '13', '14', '15', '16', '17', '18', '19', '20',
    '21', '22', 'X', 'Y', 'M')
