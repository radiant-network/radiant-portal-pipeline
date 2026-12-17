CREATE TABLE IF NOT EXISTS {{ mapping.starrocks_ucsc_simple_repeat }} (
    `chromosome` varchar(10) NOT NULL COMMENT "Without the chr prefix",
    `bin` int NOT NULL COMMENT "10 kb bin (position DIV 10000) the repeat touches, one row per bin",
    `start` bigint NOT NULL COMMENT "1-based, inclusive",
    `end` bigint NOT NULL COMMENT "1-based, inclusive",
    `period` int NOT NULL COMMENT "Repeat unit length",
    `copy_number` double NOT NULL COMMENT "Number of copies of the unit"
    ) ENGINE=OLAP
    DUPLICATE KEY(`chromosome`, `bin`)
    DISTRIBUTED BY HASH(`chromosome`, `bin`);
