# Import QC Metrics

Loads the per-sample **metrics.json** of each **quality_control_metrics** task (the **aggqc** / **json** output
documents). Started by **radiant-case-scheduler** after quality control and the import, or by hand.

| Table | Database | One row per | Content |
|---|---|---|---|
| **raw_qc_metric** | shared, with **tenant_code** | task, experiment, section, metric | every value of the file, as it names it; a null stays null |
| **qc_metric** | tenant | task, experiment, canonical key | the values the API reads, in display units (percentages on 0-100); a key with no value has no row |
| **qc_relatedness** | tenant | task, sample pair | expected relationship and relatedness, measured relatedness, IBS0, IBS2, the pipeline's verdict |

## Decisions

Like the other pipelines, it reads its facts (**qc_metrics_facts_select.sql**), decides each (case, QC task) and
journals it in **pipeline_journal** as **qc_metrics**, with the QC task as **item_key**. It moves no case status.

| Decision | Reason | When |
|---|---|---|
| **run** | **first_run** | a QC task with a member not in **raw_qc_metric** yet, one file per member |
| **blocked** | **missing_input** (metrics_json) | fewer files than members |
| **blocked** | **ambiguous_input** (aliquot) | two members with one aliquot: a file names its member by aliquot |
| **blocked** | **invalid_input** (metrics_json) | its last outcome failed on a bad file, and the run does not name it |
| **skip** | **tenant_excluded** | its tenant is in **excluded_tenants** |

The QC tasks of pipeline **2.1.0-beta.1** are never candidates: their files have no **schema_version**.

## Load and outcome

The load runs under the import mutex (**acquire_import_lock** / **release_import_lock**), so it never writes beside
**radiant-import-part** or **radiant-reannotate-open-data**: the run fails at **acquire_import_lock** while one of
them holds it, as **radiant-import-part** does. Each task's files are read from S3 and matched to their member by
**biosample.id**; the task is written in one statement per table, the raw rows last, so a write cut short leaves its
members to the next run.

**journal_outcomes** then reads the facts again, as the import does: a task no longer among them is **succeeded**, one
still among them is **failed**:

- with **invalid_input**, when a file cannot be loaded (missing from S3, not JSON, a **schema_version** other than
  **1.x** or none, a **biosample.id** that is no member, a value too long, two files for one member). Nothing of the
  task is written. The next runs decide it **blocked**, journaled once. Fix the file, then run the DAG with the task
  in **task_ids**.
- with no reason otherwise: the next run retries it. An S3 error that is not a missing file (permission, bucket,
  throttling) skips its task only, and **check_qc_metrics_files** then fails the run naming it. A StarRocks error
  stops the load.

A loaded task is never loaded again, even when named, as a registered somatic task is never annotated again. Only the
members not loaded yet get raw rows: **raw_qc_metric** has a duplicate key, since **section** and **metric** exceed the
128 bytes a StarRocks primary key may hold.

## Parameters

| Param | Default | Meaning |
|---|---|---|
| **task_ids** | empty | Limit the run to these QC tasks, if not loaded yet: a task blocked on a bad file runs again |
| **excluded_tenants** | **$RADIANT_ETL_EXCLUDED_TENANTS** | Tenants whose QC metrics are not loaded |
