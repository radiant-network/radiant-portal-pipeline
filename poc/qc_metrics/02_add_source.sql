/* POC sequencing QC: add the source column to a germline__qc_metric_raw created before it (run.sh runs this file only
 * when information_schema has no such column, StarRocks has no ADD COLUMN IF NOT EXISTS). Existing rows all came
 * from the MultiQC archive: the default fills them. */
ALTER TABLE cbtn_tenant.germline__qc_metric_raw
    ADD COLUMN source VARCHAR(16) NOT NULL DEFAULT "multiqc" AFTER value_string;
