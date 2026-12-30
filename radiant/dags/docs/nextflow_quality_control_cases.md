# Nextflow Quality Control (from Cases)

Decides the germline and somatic cases to quality-control, runs them (for a somatic case, its tumor
alone) through the Ferlab
[quality-control-pipeline](https://github.com/Ferlab-Ste-Justine/quality-control-pipeline)
over them from their DRAGEN metrics, and registers the per-family MultiQC report back onto
each case as a **quality_control_metrics** task.

**radiant-nextflow-quality-control** runs the pipeline and nothing else. This DAG closes
everything around it, exactly as **radiant-nextflow-snv-postprocessing-cases** does for
annotation.

| # | Task | Does |
|:--|:--|:--|
| 0 | **fetch_facts_&lt;pipeline&gt;**, **decide_&lt;pipeline&gt;**, **journal_&lt;pipeline&gt;** | Per case type (**quality_control**, **quality_control_somatic**): the facts of every candidate, each decision, written to the pipeline journal |
| 0 | **has_cases** | Skips the rest when no case is to run |
| 1 | **fetch_germline_members**, **fetch_somatic_members** | Read the members of the cases to run, one query per case type |
| 2 | **select_cases** | Checks the cases to run again, excludes the ones that cannot run with a reason |
| 3 | **resolve_cases** | Builds one family per case, proband first |
| 4 | **generate_inputs** | Writes one samplesheet for every case of the run |
| 5 | **run_pipeline** | One launcher run, for every case |
| 6 | **collect_outputs** | Lists what the pipeline published |
| 7 | **register_tasks** | PATCHes the portal, one mapped instance per tenant |
| 8 | **journal_outcomes** | Writes **succeeded** or **failed** per case to the pipeline journal (a teardown) |

It has **no schedule of its own**: `radiant-case-scheduler` starts it daily with its own `excluded_tenants`. It
decides its own cases and journals them. It moves **no case status**: quality control does not count for the
statuses yet. The `excluded_tenants` default below applies to a manual run only.

---

## Parameters

| Param | Default | Meaning |
|:--|:--|:--|
| **case_ids** | empty | Limits the run to these germline and somatic cases, among those decided **run**. Every candidate is still decided and journaled. Empty runs every case decided **run** |
| **excluded_tenants** | $RADIANT_ETL_EXCLUDED_TENANTS | Tenants left out of case processing, reported as **tenant_excluded**. Empty excludes none |
| **dry_run** | **false** | Passed to the batch PATCH. True validates and writes nothing |

> **dry_run on a scheduled run is a trap.** Nothing gets registered, so every case stays
> eligible and tomorrow's run does the same work again. Manual runs only. It writes no outcome either.

---

## What counts as "needs QC"

This DAG decides it, on the facts of two queries, one per case type:
sql/clinical/quality_control_facts_select.sql (germline, journal pipeline **quality_control**) and
sql/clinical/quality_control_somatic_facts_select.sql (somatic, **quality_control_somatic**). A
case is a candidate when a member's *current* experiment has an alignment (for a germline member,
one publishing a CRAM), and no **quality_control_metrics** task is scoped to that (case,
experiment) pair. This DAG then reads the members of the cases to run with
sql/clinical/quality_control_{,somatic_}case_members_select.sql. All four make the same selections
as the annotation queries:

- **One experiment per (case, member)** — the newest completed one.
- **One alignment per experiment** — the newest, of the case's alignment type.

> Keep the supersession policy the same in every template when touching one.

| Case type | Members | Alignment |
|:--|:--|:--|
| **germline** | every family member | **alignment_germline_variant_calling** |
| **somatic** | the proband alone (**cases.proband_id**), on its **tumoral** sample | **alignment_somatic_variant_calling** |

A normal experiment of a somatic case is ignored: QC of the normal, and somalier between the
tumor and the normal, are out of scope. A somatic case usually has no family row: its member's role is **proband**, its affected status comes from its family
row when there is one, else **unknown**.

A germline member other than the proband not sequenced or not aligned yet does not block the case:
it runs with the members present, and the pipeline derives the pedigree with `0` for a parent missing
from the samplesheet. Once the member arrives, the case runs again (`new_sequencing`).

> **One aliquot, one case per run.** The pipeline refuses a samplesheet where the same sample
> appears twice, which would fail every case of the run. When several cases to run share an aliquot
> (two sibling trios with the same parents, one tumor in two somatic cases), the lowest case id runs
> and the others **wait** as **shared_aliquot**, for a later run. This is decided before **case_ids**
> applies: naming only a case that waits runs nothing, so run the case its reason names first. It is
> decided per case type: an aliquot shared by a germline and a somatic case is not caught.

The members queries return **one row per member**, with the same columns: its case type, its DRAGEN
metrics tarball and, for a germline member, its CRAM and index. The pipeline never reads a tumor's CRAM, so the CRAM
neither selects nor excludes a somatic case, and its columns come back empty.

---

## Where the DRAGEN metrics come from

Each samplesheet row carries its sample's DRAGEN metrics in the **dragenMetrics** column, and
the pipeline reads them instead of recomputing BAM_QC and VCF_QC for that sample:

- **The alignment's tarball**, when the current alignment published an output with data type
  **ssup** and format **tgz**. It is selected on those type fields, the way the CRAM is, never
  on the file name. The pipeline extracts it in its **UNTAR** step.
- **Otherwise, the CRAM's directory**, for a germline member only. This fallback is not
  checked before the run. **generate_inputs** logs a warning for each such member, with the
  directory; grep for "no DRAGEN metrics tarball". A tumor without a tarball is excluded as
  **missing_input:metrics** instead.

> **dragenMetrics is never empty.** An empty value makes the pipeline recompute BAM_QC and
> VCF_QC for that sample, hours of worker pods nobody asked for.

The pipeline keeps only the files whose **exact first dot-token** is the row's sample, and
drops the others with a warning in its log. That is why the samplesheet's **sample** column is
the **aliquot**: that is what DRAGEN names its files after. It also means a fallback directory
without that sample's metrics **fails open**: a green run with empty alignment and coverage
sections.

Since every sample brings its own metrics, nothing splits the cases: **every case of the run
goes into one launcher run**, germline and somatic. One bad case fails that run for all of
them; a retry resumes what already completed.

---

## Somatic cases: the tumor alone

The tumor is **not** a CRAM row. Its samplesheet row is:

| Column | Value |
|:--|:--|
| **fileType** | VCF |
| **file1** | the shared placeholder, **NEXTFLOW_QC_PLACEHOLDER_VCF** (default /workspace/reference/qc/placeholder.vcf.gz) |
| **file2** | empty |
| **status** | 1 (tumor) |
| **familyId** | CA plus the case id |
| **relationship_to_proband** | Proband |
| **dragenMetrics** | the alignment's tarball |

In DRAGEN mode the pipeline only checks that a VCF row's file exists and never reads it, and it
runs somalier on CRAM and BAM rows only. So the tumor gets its DRAGEN sections and no somalier,
which would compare it with nothing. The placeholder is an empty file on the reference mount,
shared by every somatic row: a pod path, not an S3 url under the inputs bucket.

> **This relies on undocumented pipeline behaviour.** Each bump of the pipeline revision
> re-checks it: the execution trace of a run with a somatic case has no **SOMALIER_EXTRACT** /
> **SOMALIER_RELATE** task for the tumor. Without the placeholder on the mount, the launch check
> fails the whole run, germline cases included.

**After the run.** A somatic case is collected like a germline one: whatever the pipeline produced
is registered, and its content is not checked. When no DRAGEN file of the tarball is named after
the tumor's aliquot, the family gets no report, so multiqc/CA_ID/ is missing and **collect_outputs**
fails the run once its polling ends: that is bad data to fix by hand.

---

## Nothing fails the run — it gets excluded

**journal_&lt;pipeline&gt;** writes a candidate that cannot run with its decision (**wait**, **blocked**,
**skip**) and its reasons, and it does not run. **select_cases** checks the cases to run again: one
that cannot run any more is dropped with a reason, journaled **failed**, and the rest continues.
It logs them; grep for "excluded".

| Reason | Meaning | Transient? |
|:--|:--|:--|
| **pending_sequencing** | The proband has no completed sequencing experiment yet (another member is left out instead) | Yes |
| **pending_alignment** | The proband's current experiment has no alignment task yet (another member is left out instead) | Yes |
| **shared_aliquot:CASE_ID** | The case shares an aliquot with that case, which runs first | Yes, once that case is quality-controlled |
| **missing_input:cram** | A germline member's current alignment published no CRAM, and somalier needs one | No |
| **ambiguous_input:cram** | More than one CRAM on one germline alignment task — a mistyped document | No, fix the data |
| **ambiguous_input:metrics** | More than one ssup / tgz tarball on one alignment task | No, fix the data |
| **missing_input:metrics** | A tumor's current alignment published no ssup / tgz tarball (its CRAM does not count): it has no CRAM-directory fallback | No, fix the data |
| **proband_count** | Two different patients are marked proband on the case | No, fix the data |
| **unsupported_strategy** | A strategy outside {wgs, wxs, wes} | No |
| **tenant_excluded** | The tenant is in **excluded_tenants** | No, by configuration |

A germline member with no tarball is **not** excluded: it falls back to its CRAM's directory.

If every case to run is excluded the run **skips**. A skipped run is not a failed one.

---

## What gets registered

One **quality_control_metrics** task per case, bound to every member's aliquot (a somatic
case's tumor aliquot alone). The input documents are, for a germline member, the alignment's CRAM,
index and DRAGEN metrics tarball (when there is one) and, for a tumor, the tarball alone: the
pipeline never reads its CRAM, and the placeholder VCF is in no clinical document. The outputs are
everything the pipeline published for the family under its multiqc/CA directory.

| File | data_type | format |
|:--|:--|:--|
| CA_ID_multiqc_report.html | aggqc | html |
| CA_ID_multiqc_report_data.zip | aggqc | zip |
| qc_json/ALIQUOT.metrics.json, one per member | aggqc | json |

The metrics.json names are built from the case's own aliquots, so the JSON of a sample outside
the case is never registered. The portal hides the aggqc / json documents from its files list and
lab manifest.

**collect_outputs** requires the complete set for every case in a run; a partial run
registers nothing. PATCH **appends**, so a deliberate re-run adds a second task alongside the
first.

---

## Where things are written

| Var | Default | Used by |
|:--|:--|:--|
| **NEXTFLOW_INPUTS_ROOT** | — | **generate_inputs** writes here. An s3:// uri, and the CRAMs and tarballs must also be under this bucket |
| **NEXTFLOW_OUTPUTS_ROOT** | — | **collect_outputs** lists here. An s3:// uri |
| **NEXTFLOW_INPUTS_MOUNT** | /workspace/inputs | The pod path the inputs bucket appears at |
| **NEXTFLOW_OUTPUTS_MOUNT** | /workspace/outputs | The pod path the outputs bucket appears at |
| **NEXTFLOW_QC_PLACEHOLDER_VCF** | /workspace/reference/qc/placeholder.vcf.gz | The pod path of the empty VCF every somatic row points at. Must exist on the pipeline's mount |
| **RADIANT_ETL_EXCLUDED_TENANTS** | empty | Comma-separated default for the **excluded_tenants** param, shared with the case scheduler and the other cases DAGs |

Each run gets its own subdirectory, named after the run:

- INPUTS_ROOT / qc-runs / RUN_TAG / samplesheet.csv
- OUTPUTS_ROOT / qc / RUN_TAG / multiqc / CA_ID /

The qc-runs/ and qc/ subdirectories keep these apart from post-processing, which writes
snv-runs/ and snv/ under the same two roots.

The child run id is pinned to RUN_TAG, so a retry of this DAG re-enters the same launcher
run and its Nextflow launch directory, and -resume skips what already completed. The launcher
prefixes its own qc- to it, which keeps it apart from post-processing.

The tag also drops the double underscore after the run type, so a scheduled run id becomes
scheduled- rather than scheduled with two underscores. Airflow 3.2 refuses an
operator-triggered run whose id carries the scheduled prefix, since that is reserved for
scheduled runs, and reports it as an opaque 500 from the API server.
