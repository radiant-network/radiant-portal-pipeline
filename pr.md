## 📌 Context

A proband can lose both copies of a gene with a SNV on one allele and a CNV on the other. Until now, we only detected SNV x SNV compound hets.

This PR finds the germline SNV x CNV pairs of each proband, and gives each pair a status: `HC` (compound het proven) or `HC_CANDIDATE` (to check). The portal will read them in a later PR.

## 📝 Changes

```mermaid
flowchart LR
    subgraph IOD["import_open_data"]
        CDS["ensembl_cds<br/>(new, shared)"]
        MANE["ensembl_mane_transcript<br/>(new, shared)"]
    end
    subgraph T["tenant database"]
        SNV["SNV occurrences<br/>and variants"]
        CNV["CNV occurrences<br/>and frequencies"]
        PAIRS["germline__snv_cnv__comphet<br/>(new)"]
    end
    CSQ["SNV consequences<br/>(shared)"]
    CDS --> F["facts SQL<br/>(20 probands at a time)"]
    MANE --> F
    SNV --> F
    CNV --> F
    CSQ --> F
    F --> R{{"rules in Python<br/>(Airflow worker)"}}
    R -- "temporary table,<br/>then INSERT OVERWRITE" --> PAIRS
```

- **Pair table:** one row per SNV, CNV and gene, with `status` and `status_rule`.
- **SQL gets the facts, Python applies the rules.** `snv_cnv_comphet_*_select.sql` read the facts. All the rules are pure functions in `radiant/tasks/snv_cnv_comphet/rules.py`. `rebuild.py` reads 20 probands at a time, and only the SNVs of the genes their CNVs affect. Then it fills a temporary table and replaces the pairs with one `INSERT OVERWRITE`, so a reader never sees a part of them. `RadiantSnvCnvComphetOperator` runs it.
- **Rebuild:** last StarRocks insert of `import_part` phase 5, and last rebuild of `reannotate_open_data`. It covers the whole tenant, because a frequency that crosses 5 % changes pairs in every part.
- **Open data:** two new tables hold the MANE transcripts and their coding segments (CDS).
- **Data QA:** dbt tests for the three new tables.

**Status of an eligible pair (first match wins):**

```mermaid
flowchart TD
    A{"CNV overlaps<br/>the MANE CDS?"} -- no --> T0["T0: HC_CANDIDATE"]
    A -- yes --> B{"SNV inside a<br/>CN = 1 deletion?"}
    B -- yes --> C{"HOM, VAF at least 0.9, depth at least 15,<br/>away from the breakpoints?"}
    C -- yes --> T1["T1: HC"]
    C -- no --> T2["T2: HC_CANDIDATE"]
    B -- no --> D{"Parental origin known<br/>on both sides?"}
    D -- no --> T3["T3: HC_CANDIDATE"]
    D -- yes --> E{"Both clearly from<br/>the mother or the father?"}
    E -- "no (de novo, ambiguous)" --> T4["T4: HC_CANDIDATE"]
    E -- yes --> F{"Same parent?"}
    F -- "yes (cis)" --> T6["T6: not stored"]
    F -- no --> G{"Gain with only one<br/>breakpoint in the gene?"}
    G -- yes --> T5a["T5a: HC_CANDIDATE"]
    G -- no --> T5["T5: HC"]
```

## ☑️ TO-DOs

- [x] Full integration suite passes on the merged branch (283 passed, `-m "not slow"`)
- [ ] Check the time of the facts queries on the largest tenant: `starrocks_conn` has `read_timeout` 60 s
- [ ] Align the RAD-605 spec with the code: the CNV cohort frequency matches on 80 % overlap only, without the shared MANE exon
- [ ] Measure the rebuild time on the largest tenant (limit: 4 h)

## 🧪 Tests

- **Integration (StarRocks):** `test_germline_snv_cnv_comphet.py` has one gene per rule, with values just inside and outside the limits. It also covers WXS, a sequencing shared by two cases, deleted tasks and re-imports.
- **Unit:** one test per rule in `tests/unit/snv_cnv_comphet/test_rules.py`, with values just inside and outside each limit; the operator, DAG order, gates and table mapping. 2388 passed, 6 skipped.
- **Integration:** the same pairs one proband at a time, a tenant with no proband left, and a failed rebuild that keeps the old pairs.
- **Speed (synthetic, 1,000 probands, 4 M rows):** about 9 s of Python. Polars was tried and not kept: it saves a few seconds and adds a dependency to every Airflow worker.

```sh
make test-unit
USE_DOCKER_FIXTURES=true pytest tests/integration/dags/sql/test_germline_snv_cnv_comphet.py
```

## ⬆️ Upgrade

- [x] Note added in `upgrade-notes/` (`RAD-626.yaml`)

1. **Before the deploy:** create the three tables with the migration file. Without the two shared tables, every import fails.
2. **After the deploy:** run `radiant-import-open-data` once. Until then, no pair is found.

No backfill: each tenant gets its pairs at its next import or weekly re-annotation.

## 🔗 Related Issues

<!-- Begin JIRA Issues -->

- [RAD-626](https://ferlab-crsj.atlassian.net/browse/RAD-626)
- [RAD-605](https://ferlab-crsj.atlassian.net/browse/RAD-605) (story)

<!-- End JIRA Issues -->

## 👀 Notes for Reviewers

- **Start with** `radiant/tasks/snv_cnv_comphet/rules.py`, then `rebuild.py`. The rest is wiring.
- **Volume filter in SQL:** the SNV query drops `MODIFIER` rows with SpliceAI at most 0.2. It is not a rule: Python applies the full impact rule (S1) to what is left.
- **Temporary table:** made with `CREATE ... AS SELECT`, not `LIKE`. StarRocks 4.0 fails to create a partition in a temporary copy of a partitioned table.
- **Shared sequencing:** a pair never mixes the tasks of two cases. The table has no `case_id`, so a reader must filter on the task ids.
- **Parental origin of a CNV** exists only in the slivar set. A case with only DRAGEN CNVs never gets T4 to T6.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
