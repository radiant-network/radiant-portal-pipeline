# Import QC Metrics

Loads the per-sample **metrics.json** of every **quality_control_metrics** task (the **aggqc** / **json** output
documents) into three tables of the case's tenant. Started by **radiant-case-scheduler** after quality control and
the import, or by hand.

| Table | One row per | Content |
|---|---|---|
| **qc_metric_raw** | task, experiment, section, metric | every value of the file, as it names it; a null stays null |
| **qc_metric** | task, experiment, canonical key | the values the API reads, in display units (percentages on 0-100); a key with no value has no row |
| **qc_relatedness** | task, sample pair | expected relationship and relatedness, measured relatedness, IBS0, IBS2, the pipeline's verdict |

## What it loads

Every file not loaded yet: the files of a QC task are read while one of its members has no row in
**qc_metric_raw**. The first run loads every QC task registered so far. A QC re-run is a new task: its rows are added
beside the old ones. The tasks of pipeline **2.1.0-beta.1** are left out: their files have no **schema_version**.

Each tenant with a QC task gets the three tables first, if it has none yet. The writes happen under the import mutex
(**acquire_import_lock** / **release_import_lock**), so they never run beside **radiant-import-part** or
**radiant-reannotate-open-data**: the run fails at **acquire_import_lock** while one of them holds it. Each QC task
is written in one statement per table.

A file goes to the member of its task whose aliquot is its **biosample.id**. A relatedness pair whose partner is not
a member of the task is skipped and counted in the log.

## Bad files

A file that S3 cannot read, that is not JSON, whose **schema_version** is not **1.x** (or missing), whose
**biosample.id** is not a member of the task, or with a name or value longer than its column is skipped. The other files load, then **check_qc_metrics_files** fails the run
and lists each bad file with its error. A bad file is tried again at the next run.

## Parameters

| Param | Default | Meaning |
|---|---|---|
| **excluded_tenants** | **$RADIANT_ETL_EXCLUDED_TENANTS** | Tenants whose QC metrics are not loaded |
