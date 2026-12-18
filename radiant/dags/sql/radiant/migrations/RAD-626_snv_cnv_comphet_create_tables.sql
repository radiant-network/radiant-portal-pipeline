-- The SNV x CNV compound het pairs.
--
--   ensembl_cds                    shared, the CDS segments of the MANE transcripts, filled by radiant-import-open-data
--   ensembl_mane_transcript        shared, the MANE transcripts, filled by radiant-import-open-data
--   germline__snv_cnv__comphet     per tenant, the pairs, rebuilt whole by import_part and reannotate_open_data
--
-- WHEN. Once per environment, BEFORE the deploy. radiant-import creates the pair table, but only in the databases of
-- the tenants it imports; radiant-reannotate-open-data rebuilds the pairs of every tenant and fails on a tenant
-- database that has no pair table. Every pair rebuild reads the two shared tables, so without them every import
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
-- The statements are copies of init/germline_snv_cnv_comphet_create_table.sql and
-- open_data/init/{ensembl_cds,ensembl_mane_transcript}_create_table.sql, with IF NOT EXISTS: a re-run, or a run on a new deployment, does
-- nothing.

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


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW TABLES LIKE 'ensembl_cds';                  -- in the base database: one row
--   SHOW TABLES LIKE 'ensembl_mane_transcript';      -- in the base database: one row
--   SHOW TABLES LIKE 'germline__snv_cnv__comphet';   -- in each tenant database: one row
--   SHOW CREATE TABLE germline__snv_cnv__comphet;    -- in each tenant database: the same `colocate_with` as
--                                                    -- SHOW CREATE TABLE germline__snv__occurrence
--
-- After the next radiant-import-open-data run (its gate runs a source with no ledger row, so no force_import):
--
--   SELECT count(*) FROM ensembl_cds;                -- more than 0
--   SELECT count(*) FROM ensembl_mane_transcript;    -- more than 0
