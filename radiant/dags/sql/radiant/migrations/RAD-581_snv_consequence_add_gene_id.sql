-- RAD-581: the gene id VEP gives on each consequence (CSQ field `Gene`).
--
--   gene_id   VARCHAR(50)   ENSG on Ensembl rows, NCBI gene id on RefSeq rows, NULL where VEP names no gene
--
-- Nothing reads it yet: the HGNC id of a consequence will be derived from it.
--
-- Run manually, ONCE, in the base database. `snv__consequence` is NOT per-tenant: it lives in
-- STARROCKS_RADIANT_BASE_MAPPING (radiant/tasks/data/radiant_tables.py), so there is nothing to do in the
-- `{tenant}_tenant` databases.
--
-- New deployments get the column from init/snv_consequence_create_table.sql and must NOT run this script.
-- StarRocks has no `ADD COLUMN IF NOT EXISTS` (3.4.2), so re-running section 1 fails.
--
-- The `AFTER` position is required, not cosmetic: snv_consequence_insert.sql and snv_consequence_reannotate.sql
-- are positional INSERTs with no target column list, so the table must end up in exactly the order declared by
-- init/snv_consequence_create_table.sql.
--
-- Order of the rollout, in each environment:
--
--   1. Add `gene_id` to the Iceberg `snv_consequence` table, in place, with no import running. The Iceberg writer
--      takes its schema from the live table, so against the old table the new value is dropped and
--      snv_consequence_insert.sql then fails on the missing `gene_id`. Do NOT run the init-iceberg-tables DAG for
--      this: it drops `snv_variant`, `snv_consequence`, `germline_snv_occurrence` and `germline_snv_comphet`, which
--      hold every part (radiant/tasks/iceberg/initialization.py). Run this Python once, in the radiant-operator
--      image with the environment of an import (the `default` PyIceberg catalog and RADIANT_ICEBERG_NAMESPACE).
--      It is safe to re-run. `add_column` appends the column, and the extraction builds its Arrow table from the
--      table's schema by name, so the field id it gets does not matter. The `refresh_iceberg_tables` task of the
--      next `radiant-import-part` makes StarRocks see the column.
--
--        import os
--        from pyiceberg.catalog import load_catalog
--        from pyiceberg.types import StringType
--
--        table = load_catalog("default").load_table(f"{os.environ['RADIANT_ICEBERG_NAMESPACE']}.snv_consequence")
--        if "gene_id" not in table.schema().column_names:
--            with table.update_schema() as update:
--                update.add_column("gene_id", StringType())
--        print(table.schema().find_field("gene_id"))
--   2. Run section 1, and deploy the new DAGs right after, with no import_part or reannotate_open_data
--      running. Between the two, an old insert fails against the new table and a new insert against the
--      old one.
--   3. Optional: run section 2 to fill the Ensembl rows already loaded.


-- ---------------------------------------------------------------------------------------------------
-- 1. The column. A metadata-only light schema change: existing rows read NULL.
-- ---------------------------------------------------------------------------------------------------

ALTER TABLE snv__consequence
    ADD COLUMN gene_id VARCHAR(50) NULL COMMENT "Gene id given by VEP: ENSG on Ensembl rows, NCBI gene id on RefSeq rows." AFTER cds_end;


-- ---------------------------------------------------------------------------------------------------
-- 2. Optional backfill of the Ensembl rows, from the Ensembl transcript table of OpenDataLake.
-- ---------------------------------------------------------------------------------------------------
--
-- Wait for `SHOW ALTER TABLE COLUMN` to give State = FINISHED on section 1 first.
--
-- An Ensembl transcript belongs to one gene, so the id is exact, not a guess. Replace
-- `<opendatalake_catalog>.<opendatalake_db>` with the Iceberg catalog and database of the environment
-- (the ones `iceberg_ensembl_transcript` resolves to in the DAG mapping).
--
-- `VERSION AS OF` is required: OpenDataLake publishes on refs and leaves `main` empty, so without it the
-- statement reads no row and updates nothing, with no error. Replace `<open_data_ref>` with the ref the
-- imports read (RADIANT_OPEN_DATA_REF, `latest` by default).
--
-- RefSeq rows are left NULL on purpose: the only way to an NCBI gene id for them is the symbol, which is the
-- rule the HGNC derivation already falls back on. A re-import fills them.
--
-- Cost: it rewrites every Ensembl row of a primary-key table (the same load as the `source` backfill of
-- SJRA-1820_snv_consequences_add_columns.sql). Run it in a maintenance window, with no import running.
-- `gene_id IS NULL` makes it safe to re-run, and keeps the rows loaded since section 1.

UPDATE snv__consequence
   SET gene_id = t.gene_id
  FROM (
        SELECT transcript_id, MIN(gene_id) AS gene_id
        FROM <opendatalake_catalog>.<opendatalake_db>.ensembl_transcript_v1 VERSION AS OF '<open_data_ref>'
        WHERE gene_id IS NOT NULL
        GROUP BY transcript_id
        HAVING COUNT(DISTINCT gene_id) = 1
       ) t
 WHERE snv__consequence.transcript_id = t.transcript_id
   AND snv__consequence.source = 'Ensembl'
   AND snv__consequence.gene_id IS NULL;


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only.
-- ---------------------------------------------------------------------------------------------------
--
--   SHOW ALTER TABLE COLUMN FROM <database>;
--       -- expect State = FINISHED
--
--   DESC snv__consequence;
--       -- gene_id must be the last column, after cds_end
--
-- Before section 2, the transcripts it can read. 0 means a wrong catalog, database or ref:
--
--   SELECT count(*) FROM <opendatalake_catalog>.<opendatalake_db>.ensembl_transcript_v1 VERSION AS OF '<open_data_ref>';
--
-- After section 2:
--
--   SELECT source, count(*) AS total, count(gene_id) AS with_gene_id FROM snv__consequence GROUP BY source;
--       -- Ensembl: with_gene_id close to total (a transcript retired since the VEP cache stays NULL)
--
--   SELECT count(*) AS should_be_zero FROM snv__consequence WHERE source = 'Ensembl' AND gene_id NOT LIKE 'ENSG%';
