/* POC gene coverage: final table (contract: scratchpad gene-coverage-contract.md) + staging table for the raw DRAGEN CSV.
 * Idempotent: final table is CREATE IF NOT EXISTS (rows for the POC seqs are deleted/reloaded in 03_enrich.sql),
 * staging is dropped and recreated on each run. */

CREATE TABLE IF NOT EXISTS cbtn_tenant.germline__gene_coverage
(
    seq_id           INT          NOT NULL,
    task_id          INT          NOT NULL,
    gene             VARCHAR(255) NOT NULL,
    symbol           VARCHAR(255),
    ensembl_gene_id  VARCHAR(128),
    chromosome       VARCHAR(10),
    start            BIGINT,
    end              BIGINT,
    size             INT,
    average_coverage DOUBLE,
    coverage_5x      FLOAT,
    coverage_15x     FLOAT,
    coverage_30x     FLOAT,
    coverage_50x     FLOAT,
    coverage_100x    FLOAT,
    coverage_200x    FLOAT,
    coverage_300x    FLOAT,
    coverage_400x    FLOAT,
    coverage_500x    FLOAT,
    coverage_1000x   FLOAT
)
ENGINE = OLAP
PRIMARY KEY(`seq_id`, `task_id`, `gene`)
DISTRIBUTED BY HASH(`seq_id`) BUCKETS 4;

DROP TABLE IF EXISTS cbtn_tenant.staging_germline__gene_coverage;
CREATE TABLE cbtn_tenant.staging_germline__gene_coverage
(
    seq_id           INT,
    task_id          INT,
    gene             VARCHAR(255),
    type             VARCHAR(50),
    size             INT,
    average_coverage DOUBLE,
    coverage5        FLOAT,
    coverage15       FLOAT,
    coverage30       FLOAT,
    coverage50       FLOAT,
    coverage100      FLOAT,
    coverage200      FLOAT,
    coverage300      FLOAT,
    coverage400      FLOAT,
    coverage500      FLOAT,
    coverage1000     FLOAT
)
ENGINE = OLAP
DUPLICATE KEY(`seq_id`, `task_id`, `gene`)
DISTRIBUTED BY HASH(`seq_id`) BUCKETS 4;
