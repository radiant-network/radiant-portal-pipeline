-- Decode VEP's `%3D` escape (`=`) in the HGVS columns of the rows loaded before the fix: `p.Ser81%3D` -> `p.Ser81=`.
--
-- Run manually, ONCE, in the base database only (snv__consequence and snv__staging_variant are base tables,
-- radiant/tasks/data/radiant_tables.py). The tenant tables snv__variant and snv__variant_partitioned are rebuilt
-- from them by a forced re-annotation (radiant-reannotate-open-data, force_reannotation true): the
-- partitioned table has no primary key, so an UPDATE cannot correct it.
--
-- Run it with radiant-import and radiant-reannotate-open-data paused and no import running. Re-running it is
-- harmless: the second run matches no row.
--
-- The Iceberg tables snv_consequence and snv_variant keep the escape, but nothing reads it again: an import
-- re-extracts its tasks from their VCFs and overwrites their Iceberg partitions before it reads them.


UPDATE snv__consequence
SET aa_change = replace(aa_change, '%3D', '='),
    dna_change = replace(dna_change, '%3D', '=')
WHERE locate('%3D', aa_change) > 0 OR locate('%3D', dna_change) > 0;

UPDATE snv__staging_variant
SET hgvsp = replace(hgvsp, '%3D', '='),
    hgvsc = replace(hgvsc, '%3D', '='),
    aa_change = replace(aa_change, '%3D', '='),
    dna_change = replace(dna_change, '%3D', '=')
WHERE locate('%3D', hgvsp) > 0
   OR locate('%3D', hgvsc) > 0
   OR locate('%3D', aa_change) > 0
   OR locate('%3D', dna_change) > 0;


-- ---------------------------------------------------------------------------------------------------
-- Post-checks, read-only. Each count is 0.
-- ---------------------------------------------------------------------------------------------------
--
-- Base database, after this script:
--
--   SELECT count(*) FROM snv__consequence WHERE locate('%3D', aa_change) > 0 OR locate('%3D', dna_change) > 0;
--   SELECT count(*) FROM snv__staging_variant
--   WHERE locate('%3D', hgvsp) > 0 OR locate('%3D', hgvsc) > 0 OR locate('%3D', aa_change) > 0 OR locate('%3D', dna_change) > 0;
--
-- Every {tenant}_tenant database, after the forced re-annotation:
--
--   SELECT count(*) FROM snv__variant
--   WHERE locate('%3D', hgvsp) > 0 OR locate('%3D', hgvsc) > 0 OR locate('%3D', aa_change) > 0 OR locate('%3D', dna_change) > 0;
--   SELECT count(*) FROM snv__variant_partitioned
--   WHERE locate('%3D', hgvsp) > 0 OR locate('%3D', hgvsc) > 0 OR locate('%3D', aa_change) > 0 OR locate('%3D', dna_change) > 0;
