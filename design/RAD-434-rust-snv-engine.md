# A faster engine for reading SNV VCFs (Rust)

**Status:** implemented as an opt-in. The default engine is still Python.
**Related:** `SJRA-1751-snv-vcf-ingestion-fan-out.md` (how the SNV import is split into writers and one committer),
`rust/radiant_vcf/README.md` (build, code layout, test details, benchmark)

## In short

- The SNV import reads each VCF and turns it into rows of the Iceberg tables. Until now, only Python code did this.
- We added a second engine, written in Rust, that does the same work about **5 times faster**.
- The Rust engine writes **the same rows**. Many levels of tests check this, from unit tests up to a run on
  production data.
- It is **off by default**. You can turn it on for one run, without a deploy, and turn it off the same way.
- Nothing else changes: the same DAGs, the same tables, the same commit to Iceberg.

## 1. Why

When the import reads a VCF, it does not spend its time reading the file. It spends it in the Python code that builds
each row. On a sample of 100 000 records, reading the file takes about 1 second, and the whole run takes 24 seconds.

Rust does the same row-building work in compiled code, so it is much faster. 

## 2. How it works

### 2.1 Where the engine change happens

The SNV import (`radiant-import-snv-vcf`) runs one **writer** per VCF, then one **committer** for the whole part. The
writers read the VCFs and write Parquet files. The committer adds those files to the Iceberg tables.

Only the writers (the yellow boxes) know about the engine. The rest of the DAG does not change:

```mermaid
flowchart LR
    part["radiant-import-part<br/>starts the SNV import"] --> g["get_germline_tasks"]
    part --> s["get_somatic_tasks"]
    g --> gw["germline writers<br/>one per VCF"]
    s --> sw["somatic writers<br/>one per VCF"]
    gw --> m["merge_commits"]
    sw --> m
    m --> c["commit_partitions<br/>adds the files to Iceberg"]
    c --> cl["cleanup_writer_results"]
    style gw fill:#fff3bf,stroke:#f08c00
    style sw fill:#fff3bf,stroke:#f08c00
```

### 2.2 Inside one writer

The writer first downloads the VCF and its index from S3 to a local folder (`create_parquet_files`). Then it looks
at one setting, `RADIANT_SNV_ENGINE`, and takes one of two paths. Both engines read the same local copy. Both paths
end with the same output: a list of Parquet files for each table. So the committer cannot tell which engine made
them.

```mermaid
flowchart TB
    vcf[("VCF + .tbi on S3")] --> dl["Download to a local folder<br/>(same for both engines)"]
    dl --> pt{"Which engine?<br/>RADIANT_SNV_ENGINE"}
    pt -- "python (default)" --> py1["cyvcf2 reads the records"]
    py1 --> py2["Python builds the rows"]
    py2 --> py3["Python writes the Parquet files<br/>to S3"]
    pt -- "rust" --> rs1["Rust reads the records"]
    rs1 --> rs2["Rust builds the rows"]
    rs2 --> rs3["Rust writes the Parquet files<br/>to a local folder"]
    rs3 --> rs4["Python uploads them to S3<br/>with the same names and folders"]
    py3 --> out["Same output:<br/>the list of files of each table"]
    rs4 --> out
    out --> commit["Committer: no change"]
```

Some details that keep the two paths equal:

- **Same files.** The Rust engine uses the same table schema and the same Parquet settings as the Python path
  (compression, page size, row group size, file size), and puts the files in the same place with the same names.
- **Same checks, same errors.** The somatic sample checks (missing sample, wrong number of samples) are in one Python
  function, `check_samples`, that both engines call. When Rust fails for a reason that Python also reports, the
  error type is the same.
- **No silent fallback.** If the setting has a wrong value, the writer stops with an error. If you ask for Rust and
  the image does not have it, the writer also stops. It never falls back to Python without telling you.

### 2.3 What the Rust writer does, step by step

The Rust code works in batches of 1 000 records, so its memory stays low even for very large VCFs.

```mermaid
sequenceDiagram
    participant P as Python writer
    participant R as Rust reader
    participant L as Local folder
    participant S as S3
    P->>R: open the VCF
    P->>R: write the tables (with the Parquet settings of each table)
    loop every 1 000 records
        R->>R: read the records, build the rows
        R->>L: add the rows to the Parquet files
    end
    R-->>P: the list of files, and counters for the logs
    P->>S: upload the files
    P-->>P: return the list of files of each table
```

On a very large VCF (a whole-genome trio: 6.9 million records, 77.7 million consequences), measured in the sandbox
(radiant-portal-sandbox, minikube), the batch size changed the peak memory of the whole Rust run from 1.6 GB
(batches of 10 000) to 914 MB (batches of 1 000), in the same time. The Rust reader alone went from 763 MB to
381 MB. Sources: commit `10699d1e` and the comment of `RUST_BATCH_RECORDS` in `rust_engine.py`.

**The batch size is a setting we can still tune.** It trades memory against the number of writes:

| Batch size | Memory | Time |
|---|---|---|
| Smaller | Lower: fewer records held at once | Same so far: 1 000 and 10 000 took the same time |
| Larger | Higher: a few records carry thousands of consequences, so one batch can reach about 100 MB | No gain measured yet |

What this means for our resources:

- The batch size was lowered to 1 000 so a writer fits a small pod (1 Gi in the sandbox). On ECS, the rust run used
  at most about 840 MiB of its 5 GiB (§3.1). So we could give the writers less memory, or run more of them at the
  same time on the same nodes.
- A larger batch did not make the run faster on the file we measured. Raise it only if a measure on our real files
  shows a gain.
- Today the batch size is a constant in the code (`RUST_BATCH_RECORDS` in `rust_engine.py`), so a change needs a
  deploy. If we want to tune it per environment, make it an environment variable, like `RADIANT_PARQUET_FILE_SIZE_MB`
  (which already bounds the size of a row group for both engines).

### 2.4 How to choose the engine

You can choose the engine in two places. The first one that is set wins:

```mermaid
flowchart LR
    a{"Did the run get<br/>snv_engine?"} -- "yes: python or rust" --> use1["Use it,<br/>for this run only"]
    a -- "no" --> b{"Is RADIANT_SNV_ENGINE set<br/>in the Airflow environment?"}
    b -- "yes" --> use2["Use it,<br/>for every run"]
    b -- "no" --> use3["Use python"]
```

| Where | How | Scope |
|---|---|---|
| Run parameter `snv_engine` | Trigger `radiant-import-part` (or `radiant-import-snv-vcf`) with `"snv_engine": "rust"` | This run only |
| Environment variable `RADIANT_SNV_ENGINE` | Set it in the Airflow environment | Every run |
| Nothing set | — | Python |

To try Rust on one part, pass the run parameter. To go back, run again with `"snv_engine": "python"`, or without the
parameter. This works the same on Kubernetes and on ECS.

### 2.5 How it gets into the image

The Docker image of the writers (`Dockerfile.radiant.operator`) builds the Rust code first, then installs it next to
the Python code. The image does not choose an engine: it only makes Rust available.

```mermaid
flowchart LR
    src["Rust source<br/>rust/radiant_vcf"] --> build["Build step<br/>compiles a Python package"]
    build --> img["Writer image<br/>Python code + Rust package"]
    py["Python code<br/>radiant/"] --> img
    img --> k8s["Kubernetes writers"]
    img --> ecs["ECS writers"]
```

The build uses fixed versions of its tools, and checks the download of the Rust installer.

In CI, a separate job (`rust-tests` in `test.yml`) builds the Rust code and runs the Rust tests, the tests that
compare both engines, and the SNV integration tests with Rust turned on.

## 3. How we know the output is the same

We check the output at four levels. Each level uses more real data than the one before:

```mermaid
flowchart TB
    u["1. Unit tests<br/>test VCFs and random records<br/>compared row by row, on every CI run"] --> i["2. Integration tests<br/>real upload and real Iceberg commit<br/>on every CI run"]
    i --> sb["3. Sandbox<br/>5 real VCFs, run with each engine<br/>compared through StarRocks"]
    sb --> prod["4. Production data<br/>one production part, run with each engine<br/>compared through StarRocks"]
    prod -.-> def["Next: make Rust the default?<br/>(not decided)"]
```

| Level | What we compare | Result |
|---|---|---|
| 1. Unit tests | Every row that each engine writes, for all the test VCFs, files that must fail, and thousands of random records (germline and somatic). | Same rows. `tests/unit/vcf/{germline,somatic}/test_rust_engine_parity.py` |
| 2. Integration tests | The full write: upload to S3 and commit to Iceberg, then read back. | 10 of 11 tests pass with Rust. The 11th cannot work with Rust by design: it fakes an error inside the Python writer. |
| 3. Sandbox | The Iceberg tables after a run with each engine: row count and two hashes over every column, per table and task. | Same. |
| 4. Production data | See §3.1. | Same for the 3 tables that had data. |

### 3.1 Production data

We imported one production part (germline only) twice: once with Python, once with Rust. Each run writes over the
same Iceberg partitions, so we copied the result of each run into StarRocks before the next run. Then a read-only
script compared the two copies:

```mermaid
flowchart LR
    run1["Run with python"] --> py[("copy: &lt;table&gt;_python")]
    run2["Run with rust<br/>(same part)"] --> rs[("copy: &lt;table&gt;_rust")]
    py --> cmp["compare script<br/>(read only)"]
    rs --> cmp
    cmp --> f{"For each task:<br/>same row count and<br/>same fingerprint?"}
    f -- "yes" --> same["IDENTICAL"]
    f -- "no" --> c["Find the chromosomes,<br/>then the columns and rows<br/>that differ"]
    cmp --> e["No rows on either side → EMPTY"]
```

The **fingerprint** of a task is built from all its rows and all its columns. If one value in one row changes, or a
row is missing, extra or duplicated, the fingerprint changes. (Technically: four sums of row hashes, so two
different sets of rows give the same result with a chance of about 1 in 2^128.)

| Table | Result |
|---|---|
| `germline_snv_occurrence` | Identical |
| `snv_variant` | Identical |
| `snv_consequence` | Identical |
| `germline_snv_comphet` | Empty in both runs, so not tested |
| `somatic_snv_occurrence` | Empty in both runs: the part had no somatic task |

#### Resource use on ECS

CloudWatch Container Insights, cluster `radiant-prd-apps-prd-us-east-1-ecs`, task family
`airflow_ecs_operator_task`, during the import of this part (about 15:33 to 15:49). Engine of this run: **rust**.

![ECS performance of the task family during the run](RAD-434-ecs-performance.png)

Read from the chart. Each ECS writer has 2 vCPU and 5 GiB of memory:

| Metric | Average | Peak | Peak as a value |
|---|---|---|---|
| CPU | 51.9 % | 66.5 % | about 1.3 vCPU of 2 |
| Memory | 10.8 % | 16.4 % | about 840 MiB of 5 GiB |
| Network in | 5.3 MB/s | 21.5 MB/s | three bursts: likely the VCF downloads |
| Network out | 3.9 MB/s | 36.2 MB/s | one burst near the end: likely the Parquet uploads |

How to read it:

- The writers use far less memory than they have, and never use both CPUs fully.
- This chart covers the whole task family, not one task. If other ECS tasks of the import use the same task
  definition, they are in it too. Each point is an average over all the tasks that ran in that minute, so the peak of
  one writer can be higher than the chart shows.
- To compare the engines, we need the same chart for the python run of the same part.

## 4. Speed

**Benchmark** (`make rust-bench`): both engines write Parquet files on a laptop (macOS arm64), with no upload to S3,
one run each.

| Input | Python | Rust | Faster by | Peak memory, Python / Rust |
|---|---|---|---|---|
| Germline: 100 000 records of a trio, 3.39 M consequence rows | 24.1 s | 4.5 s | 5.3× | 1 081 / 980 MB |
| Somatic: 200 000 tumor-normal records, 2.02 M consequence rows | 17.3 s | 3.0 s | 5.7× | 940 / 679 MB |

**Sandbox**: the full time of each writer pod, including the pod start and the VCF download.

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#f08c00, #1971c2"
---
xychart-beta
    title "Writer pod time in the sandbox (seconds)"
    x-axis ["63 germline trio", "65 germline solo", "67 somatic TN", "68 somatic TO", "69 somatic TO"]
    y-axis "seconds" 0 --> 100
    bar [91.7, 55.8, 36.8, 29.4, 27.1]
    bar [10.5, 8.1, 8.1, 7.1, 7.1]
```

The two bars of each VCF are drawn at the same place: the tall **orange** bar is Python, the short **blue** bar in
front of it is Rust.

| VCF | Python | Rust | Faster by |
|---|---|---|---|
| germline trio (task 63) | 91.7 s | 10.5 s | 8.7× |
| germline solo (task 65) | 55.8 s | 8.1 s | 6.9× |
| somatic tumor-normal (task 67) | 36.8 s | 8.1 s | 4.5× |
| somatic tumor-only (task 68) | 29.4 s | 7.1 s | 4.1× |
| somatic tumor-only (task 69) | 27.1 s | 7.1 s | 3.8× |

## 5. Where the two engines behave differently

The rows are the same. These are the only differences:

| Case | Python | Rust |
|---|---|---|
| Two samples of a germline task share the same `seq_id` | Merges them without a warning | Stops with an error |
| The VCF header declares `FORMAT/DP` or `FORMAT/GQ` as `Float`, `FORMAT/SQ` as `Integer`, or `INFO/HotspotAllele` as `Float` | Loads the file (a `Float` DP or GQ loses its decimals) | Stops with an error. Use Python for such a file. |
| Logs about skipped records | One debug line per record | Counters at the end of the file |
| Logs about bad `slivar_comphet` values | One warning per value | One warning, with 5 examples |
| Parquet files | More, smaller files | Fewer, larger files (same rows) |

## 6. Things we found while writing the Rust engine

### Fixed in both engines: `phased` of a haploid sample

A haploid sample has only one allele in its genotype (`GT` = `1`, not `0/1`). cyvcf2's `gt_phases` still reads the
phase bit of a second allele, which this sample does not have. What it reads depends on the other samples of the
record:

| Record | What cyvcf2 read | Old value of `phased` |
|---|---|---|
| Mixed: at least one other sample is diploid (for example a haploid proband next to a diploid mother) | The sample's own padding value, whose last bit is 1 | Always `True` |
| Every sample is haploid | The first allele of the next sample | The next sample's value |
| Every sample is haploid, and this is the last sample (for example a single-sample VCF) | Memory after the end of the genotype array | Random (it differed between macOS and Linux) |

Both engines now give `False` for a haploid sample (`vcf_utils.sample_phased`, `genotype.rs::phased`). This covers
the germline `phased` column and the somatic `tumor_phased` and `normal_phased` columns.

- Rows already in the tables keep the old value until their task is imported again. No upgrade note or SQL
  re-annotation changes `phased`.
- **The CNV extraction still has the bug.** It still reads `gt_phases` directly
  (`radiant/tasks/vcf/cnv/germline/occurrence.py:200`, `radiant/tasks/vcf/cnv/somatic/occurrence.py:199`).

### Not fixed, kept the same in both engines

These were already in the Python code. Both engines keep them, so the rows stay the same. Fixing them is a separate
change.

| Issue | Where it shows | Who is affected |
|---|---|---|
| `rsnumber` is a list of strings, but the code stores the VCF `ID` string in it (`variant.py:79`). pyarrow splits the string into single characters: `rs123` becomes `r, s, 1, 2, 3`, and `rs1;rs2` becomes `r, s, 1, ;, r, s, 2`. An `ID` of `.` gives an empty value. | Iceberg `snv_variant.rsnumber`, and the StarRocks temporary table `snv_tmp_variant` | Not the portal: the StarRocks `snv_variant.rsnumber` that the portal reads comes from dbSNP (`snv_staging_variant_insert.sql`), not from the VCF. |
| The ETL transmission mode on chromosomes X and Y looks up the sex as `Male`/`Female` (`germline/occurrence.py:694-710`), but experiments carry the clinical `sex_code`, which is `male`/`female`. The lookup never matches. | Germline `transmission_mode` on X and Y | Only family cases whose VCF has no slivar mode tags (with slivar tags, the mode comes from slivar). For a carrier proband whose parents both have calls, the value is empty. The early values (`unknown_*_genotype`, `non_carrier_proband`) still appear. Autosomes are not affected. The tests pass `Male`, so they do not see it. |
| A missing `FORMAT/SQ` value (`.`) is stored as NaN, not as an empty value. cyvcf2 returns NaN for it. | `somatic_snv_occurrence.tumor_sq` and `normal_sq` | Only when `SQ` is in the record's `FORMAT` and the sample's value is `.`. When `SQ` is not in `FORMAT`, the value is empty, as expected. |
| The somatic code reads `INFO/CAL` (`somatic/occurrence.py:196`), but the table has no column for it, so the value is dropped. The Rust engine does not read it. | — | No one: no SQL uses it. |

Details: `rust/radiant_vcf/README.md`, "Found while porting".

## 7. Risks and open points

| Risk | What could happen | What protects us |
|---|---|---|
| Two engines to keep in step | Someone changes the Python code and forgets the Rust code, so the engines no longer write the same rows. | The unit tests compare every row of both engines and fail on any difference. CI runs them. |
| The security scans do not see the Rust libraries | A known security issue in a Rust library is not reported. | Open. |
| A VCF that only Python accepts (§5) | The Rust writer stops with an error. | Run the part again with `"snv_engine": "python"`. |

**Making Rust the default** is not decided.
