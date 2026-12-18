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
    CDS --> V["rule views<br/>(CNV sides, SNV sides, pairs)"]
    MANE --> V
    SNV --> V
    CNV --> V
    CSQ --> V
    V -- "async INSERT OVERWRITE<br/>(SUBMIT TASK)" --> PAIRS
```

- **Pair table:** one row per SNV, CNV and gene, with `status` and `status_rule`.
- **Rules in three views.** Each tenant database gets `germline__snv_cnv__comphet_cnv` (the CNV sides that can pair: P2, C1 to C4, Q1, X1), `_snv` (the SNV sides: P1, S1, S2, Q1, X1) and `_pair` (the status rules T0 to T6). Each view has one CTE per step and reads the views before it. To see why a pair is there or not, query the three views. `pair` keeps `case_id`, `gene_id` and the cis pairs (`T6`) that the table leaves out. `germline_snv_cnv_comphet_insert.sql` only copies `pair` for the tenant, with one `INSERT OVERWRITE`. It runs as a StarRocks async task (`RadiantStarRocksOperator`), so the connection `read_timeout` does not apply, and a reader never sees a part of the pairs.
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
- [ ] Align the RAD-605 spec with the code: the CNV cohort frequency matches on 80 % overlap only, without the shared MANE exon
- [ ] Measure the rebuild time on the largest tenant (limit: 4 h)

## 🧪 Tests

- **Integration (StarRocks):** `test_germline_snv_cnv_comphet.py` has one gene per rule, with values just inside and outside the limits. It also covers WXS, a sequencing shared by two cases, deleted tasks and re-imports.
- **Unit:** DAG order, gates, table mapping (every per-tenant key, the views included, has its create file).
- **Integration:** a tenant with no proband left, and the `pair` view that shows a cis pair (`T6`) the table leaves out. `test_queries.py` creates the views and EXPLAINs the insert.

```sh
make test-unit
USE_DOCKER_FIXTURES=true pytest tests/integration/dags/sql/test_germline_snv_cnv_comphet.py
```

## ⬆️ Upgrade

- [x] Note added in `upgrade-notes/` (`RAD-626.yaml`)

1. **Before the deploy:** create the three tables and the 3 views with the migration file. Without the two shared tables, every import fails.
2. **After the deploy:** run `radiant-import-open-data` once. Until then, no pair is found.

No backfill: each tenant gets its pairs at its next import or weekly re-annotation.

## 🔗 Related Issues

<!-- Begin JIRA Issues -->

- [RAD-626](https://ferlab-crsj.atlassian.net/browse/RAD-626)
- [RAD-605](https://ferlab-crsj.atlassian.net/browse/RAD-605) (story)

<!-- End JIRA Issues -->

## 👀 Notes for Reviewers

- **Start with** the views `radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_{cnv,snv,pair}_create_table.sql`, in that order. The rest is wiring.
- **View order:** the views are last in `STARROCKS_RADIANT_PER_TENANT_MAPPING`, in dependency order, because `prepare_tenants_tables` creates them in that order.
- **A rule change needs a migration:** `CREATE VIEW IF NOT EXISTS` keeps an old definition, as for `pipeline_case` (RAD-521).
- **Tenant scope:** the staging table is shared, so the insert keeps the cases of the tenant only (`tenant_code` of the `pair` view).
- **Shared sequencing:** a pair never mixes the tasks of two cases. The table has no `case_id`, so a reader must filter on the task ids.
- **Parental origin of a CNV** exists only in the slivar set. A case with only DRAGEN CNVs never gets T4 to T6.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
