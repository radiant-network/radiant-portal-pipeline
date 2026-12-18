# ACMG classifier POC

Classifies the occurrences of the affected probands of a tenant (all of them, one import part, or some sequencings)
with the ACMG/AMP rules of `ruleset.yaml`, then ranks them by priority, in five steps (the phenotype first: the
de novo points of step 3 read it):

| Step | Facts (`sql/`) | Grain | Output (in `--output-db`) |
|---|---|---|---|
| 1. phenotype | `phenotype_facts.sql`: the observed HPO terms of every affected proband of the tenant | (seq_id, gene) | `acmg_phenotype`: similarity, `top`, PP4 points |
| 2. variant | `variant_facts.sql`, then `vcep_criteria.sql` | (locus, MANE transcript) | `acmg_variant_criteria`: one row per criterion met |
| 3. occurrence | `occurrence_facts.sql` | (seq_id, locus), only where the case has evidence of its own | `acmg_occurrence_criteria`: one row per criterion met |
| 4. classification | `classification_facts.sql`: both criteria tables per occurrence | (seq_id, locus, MANE transcript) | `acmg_classification`: class, points, codes, cancelled criteria |
| 5. priority | `priority.sql`, in StarRocks | (seq_id, locus, MANE transcript) | `acmg_priority`: ACMG points + PP4 + inheritance fit, as a probability; `pmid_count` and `published` (ClinVar citations) |

Exclusions (BA1 cancels BS1, PVS1 cancels PP3, BP2 cancels PM3) and point caps (PM1 + PP3) apply at step 4, so the
criteria tables hold every criterion met, and `acmg_classification.acmg_cancelled` the ones dropped and by which
criterion. Each criterion row explains itself for a report: `value` and `threshold` (the main test), `source` (the
branch that met it: `revel` or `spliceai` for PP3, `clingen_hi` or `clinvar_lof` for PVS1, `gnomad` or `cohort` for
BA1/BS1/BS2), `details` (every other value it tested, e.g. PS4's 2x2 table and confidence bound) and `refs` (the
comphet partner's locus for PM3/BP2). The output tables are created if missing: drop them after a column change.

PP4 and the inheritance fit enter the priority only, never the ACMG class (PP4 also scales the de novo points, below): PP4's strengths come from a simulation
(below), not from a clinical review, and never adds to a variant predicted harmless (`pp4.blocked_by`: BP4, BP7). The inheritance fit takes points from a HET variant of a recessive-only gene
(OMIM) with no comphet partner classed VUS or above (alone, it cannot explain the case), and from a variant of a
dominant-only gene carried by a non-affected parent (unlikely causal unless the penetrance is incomplete). Sort a case by
`priority_probability`, the probability of pathogenicity of the points (Tavtigian 2018: prior 0.1, 8 points = odds
350).

Steps 2 to 4 run the same way: StarRocks unloads the facts to Parquet on S3 (`INSERT INTO FILES()`), N worker processes
apply the rules (Polars expressions in `acmg/rules.py`, thresholds validated by the Pydantic models of
`acmg/models.py`), StarRocks loads their files back with one `INSERT ... SELECT FROM FILES()`. Before the load, the
rows of the scope are deleted: a rerun (new ClinVar, new occurrences) replaces them.

## Scope

- **Cases:** affected probands of `staging_sequencing_experiment` for `--tenant-code`; `--part n` or `--seq-ids` narrows them.
- **Classified:** the MANE Select consequence of the cases' loci, when it is one of `scope.consequences` or has
  SpliceAI ≥ `scope.spliceai_min`. Intergenic, deep intronic and UTR variants without splice signal are skipped.

## Criteria

| Level | Criterion | Data | Limit |
|---|---|---|---|
| variant | BA1, BS1, PM2_Supporting | `gnomad_genomes_v3` (global AF, AN) and the AF of the tenant's not affected (`snv__variant` `germline_af_*_not_affected`, from 1,000 individuals as gnomAD's `min_an` alleles), the higher, except for ClinVar P/LP; PM2 dropped when common in the not affected (carrier frequency, Hardy-Weinberg, from 20) | global AF, not grpmax; no BA1 exception list beyond ClinVar P/LP |
| variant | PP3, BP4 | REVEL (Pejaver 2022), SpliceAI (Walker 2023) | — |
| variant | BP7 | synonymous + low SpliceAI | — |
| variant | PVS1 | LoF consequence + ClinGen HI 3 or 30, or LOEUF + LoF P/LP in the gene (`clinvar.mc`), or many LoF P/LP whatever LOEUF, or a few in an OMIM recessive-only gene; never with HI 40; stop or frameshift in the last exon, or a canonical splice site whose skipped exon keeps the frame (`ensembl_exon_by_gene` phases) or is not found, gives `PVS1_Strong`; start lost `PVS1_Moderate` | no 50-nt rule, no critical region, no cryptic site |
| variant | PM4 | in-frame indel, stop lost | no repeat-region exception |
| variant | PM1 | ClinVar P/LP missense within ±25 bp, no B/LB missense; PM1 + PP3 capped at 4 points | POC thresholds |
| variant | PS1, PM5 | ClinVar P/LP missense of another variant at the same MANE Select residue: same amino acid (PS1: Strong, Moderate from an LP) or another one (PM5: Moderate, Supporting from an LP); SpliceAI <= 0.1; PS1 cancels PM5 | the reference's own splicing effect is not checked; no Grantham comparison for PM5 |
| variant | PP2, BP1 | missense and LoF shares of the gene's ClinVar P/LP (`clinvar.mc`); PP2 is `disabled` (ClinGen VCEPs almost never apply it) | POC thresholds; `mc` format to check |
| variant | BS2 | homozygotes in gnomAD (Strong from 50, else Supporting) or the tenant's not-affected (Supporting), gene with an OMIM inheritance; not on a ClinVar P/LP of `clinvar.expert_min_stars` (nor BS1) | POC thresholds; no penetrance data |
| variant | PS4 | odds ratio affected vs not affected of the tenant (`germline_pc/pn_{wgs,wxs}_{affected,not_affected}`), CI lower bound > 1, variant meeting PM2 | individuals, not families: relatives and the case itself counted; not affected are mostly parents |
| occurrence | PS2, PM6 | slivar de novo calls (slivar requires both parents unaffected). PS2: confirmed de novo (somalier finds both parents parent-child, `sample_relatedness`) of the tenant's affected probands on the variant, one per family (first-degree relatives and duplicates count once), on a variant rare as for PM2 and that no not affected of the tenant carries, else the case's own; PM6: the case's own unconfirmed de novo; neither when somalier finds a parent related to the proband but not parent-child. Points per proband from its phenotype for the gene, as ClinGen SVI's de novo table (below); PS2 adds up each proband's own points | phenotype from the PP4 points of `acmg_phenotype`, not a clinical review; a proband with terms but sharing none informative with any gene counts as without phenotype |
| occurrence | PP1, BS4 | the proband's affected parents carrying / not carrying the variant; BS4 in a dominant-only gene (OMIM) | PP1 never fires with 2 parents (< 3 meioses): segregation across families is for the ETL; BS4 assumes full penetrance |
| occurrence | PM3 | comphet partners (`germline__snv__comphet`) P/LP in ClinVar of the tenant's affected probands on the variant, one per family, on a variant rare as for PM2, else the case's own; "trans" in a complete trio with both parents confirmed | no homozygous branch; other probands' phenotypes not compared |
| occurrence | BP2 | in trans with a ClinVar pathogenic variant in a dominant-only gene (OMIM) | no "in cis" branch |

De novo points (`de_novo` in the ruleset), confirmed (PS2) / assumed (PM6), from the proband's PP4 points for the gene:

| Phenotype of the proband | PS2 | PM6 |
|---|---|---|
| PP4 ≥ 3 (specific to the gene) | 2 | 1 |
| PP4 1 or 2 (consistent, not specific) | 1 | 0.5 |
| PP4 0, HPO terms informative for some gene | 0.5 | 0.25 |
| no usable phenotype (no HPO term beyond `HP:0000005`) | 1 | 0.5 |

The strength comes from the total (`svi_points`: 0.5 Supporting, 1 Moderate, 2 Strong, 4 VeryStrong). The phenotype
step covers every affected proband of the tenant, not only the cases of the run, as the cohort's PS2 needs theirs.

OMIM inheritance (BS2, BS4, BP2, inheritance fit) is the classified transcript's gene's, from `omim_gene_panel`:
`snv__variant.omim_inheritance_code` is the variant's picked gene's, an overlapping gene's at some loci (KDM6B
variants carried AR, AD or nothing).

Every ClinVar read skips variants whose best RCV has fewer than `clinvar.min_stars` stars (`clinvar_rcv_summary`).
PVS1, PM1 and PP2 are dropped in a gene whose every ClinGen gene-disease validity is Disputed, Refuted or No Known
Disease Relationship (`clingen.no_disease_drops`). The classification drops a criterion that every ClinGen VCEP
specification of the transcript's gene declares not applicable (CSpec registry, 138 genes: PVS1 in 32 gain-of-function
genes, PP3 in 5 mosaic ones...), listed in `acmg_cancelled` with `cancelled_by` CSpec. A gene in several
specifications keeps a criterion one of them applies. Gene-specific thresholds are not read yet.

Missing from the computed criteria: PP4 in the class (priority only), PS3/BS3, BP3, BP5, PP5/BP6; PS4
from published cases (no literature source). A ClinGen VCEP gives all of them for the variants it curated (below).
Siblings: not read yet (probands only).

### ClinGen VCEP classifications

A variant that a ClinGen Variant Curation Expert Panel classified (Evidence Repository, "erepo") takes the panel's met
criteria in place of the computed ones of the variant. The case's own criteria (PM3, PS2, PM6, PP1, BS4, BP2) stay, unless
the panel applied the same base code (a panel PM3_Strong drops our PM3; a panel PS2 or PM6 drops our PS2 or PM6, the
same de novo evidence). Frequency (BA1, BS1, PM2) is the exception: when the panel and the computed criteria contradict (PM2
against BA1 or BS1), ours stay with their own source (newer gnomAD) and the panel's frequency criteria are dropped,
except our PM2 where gnomAD has fewer than `frequency.min_an` alleles (absent is not rare); otherwise the panel's stay (gene-specific thresholds). `vcep_criteria.sql` runs after the occurrence step, so the classification combines
the panel's criteria with the usual exclusions and caps, and the class can differ from the panel's assertion (Tavtigian
points vs each panel's own combining rules). Rows keep `source = clingen_vcep`, `refs` = the panel's PubMed ids; the
panel, disease, assertion and erepo URL are in `clingen_erepo`, joined on `clinvar.name`. A rerun without the VCEP row
restores the computed criteria.

- **Match key:** the ClinVar Variation ID (`clinvar.name`, as the ETL's RCV join reads it). Left out: classifications
  not in ClinVar yet (`-`, 11 % of the export, a third of them SNVs that a chromosome/position/ref/alt match on the
  GRCh38 HGVS would catch), retracted ones, and those with no criterion met. The latest approved classification wins when
  a variant has several (panels, diseases).
- **Codes:** `PM3_Very Strong` and `BA1`-style codes map to criterion + strength (`Supporting`, `Moderate`, `Strong`,
  `Very Strong`, `Stand Alone`); a code without suffix has its ACMG 2015 strength. PS1, PS2, PS3, PM5, PP4, PP5, BS3,
  BP3, BP5, BP6 are criteria only a panel gives (`EXTERNAL_CRITERIA`); a code that maps to no criterion is counted in the
  run log (`erepo.unmapped_codes`). PP4 from a panel keeps our own PP4 out of the priority (`pp4.blocked_by`).

## ClinVar citations

`var_citations.txt` gives the PubMed articles ClinVar cites for each variation (other sources are left out).
`acmg_priority` carries `pmid_count` and `published` (at least one article) for the report; they never change a point.
They stay out of the criteria `refs`: PVS1, PM1, PP2 and BP1 rest on the gene's other ClinVar variants, not on the
articles about this one.

## Run locally

```sh
docker compose -f poc/acmg/docker-compose.yml up -d --wait    # StarRocks 4.0.16 + RustFS (S3)
cd poc/acmg
uv venv .venv --python 3.12 && uv pip install --python .venv/bin/python -r requirements.txt
.venv/bin/python -m pytest tests
.venv/bin/python -m local.setup --n-loci 2000000 --n-cases 300 --variants-per-proband 2000
```

`local/` (the setup and its seed SQL) drops and refills synthetic stand-ins of the Radiant tables. It is not in the
`acmg` package, nor in the image (`.dockerignore`), and refuses any StarRocks but a local one and any database not
named `acmg_poc*`. Its ClinVar `name` is the locus id: a VCEP or citation file for the local run uses locus ids as
variation ids (a header-only file will do).

```sh
.venv/bin/python -m acmg.exchange [--part 3 | --seq-ids 9 12]
```

## ClinGen files

Each run rebuilds `clingen_gene` in `--output-db` from two ClinGen downloads (public, CC0), copied once under
`<S3_BUCKET>/clingen/`. Copy them again to take a newer ClinGen:

| File | Source |
|---|---|
| `ClinGen_gene_curation_list_GRCh38.tsv` | https://ftp.clinicalgenome.org/ClinGen_gene_curation_list_GRCh38.tsv |
| `gene-validity.csv` | https://search.clinicalgenome.org/kb/gene-validity/download |

## ClinGen Evidence Repository and ClinVar citations

Each run rebuilds `clingen_erepo` and `clinvar_citation` in `--output-db` from two downloads, copied once under
`<S3_BUCKET>/erepo/` and `<S3_BUCKET>/clinvar_citations/` (public; ClinVar is public domain). Copy them again to take a
newer release:

| File | Source |
|---|---|
| `erepo/erepo.tsv` | https://erepo.clinicalgenome.org/evrepo/api/classifications/all?matchMode=exact&format=tabbed (slow: ~2 min) |
| `clinvar_citations/var_citations.txt` | https://ftp.ncbi.nlm.nih.gov/pub/clinvar/tab_delimited/var_citations.txt (260 MB) |

## Tandem repeats

Each run rebuilds `repeat_region` in `--output-db` from `<S3_BUCKET>/repeats/hg38.simpleRepeat.gff3.gz`: UCSC
simpleRepeat, as the ETL's `import_igv_tracks` DAG writes it (copy it from that DAG's prefix). An in-frame indel inside
one gets BP3 instead of PM4.

## ClinVar by protein residue

Each run rebuilds `clinvar_protein` in `--output-db` from `<S3_BUCKET>/clinvar_protein/clinvar_protein.parquet`
(~16 MB): ClinVar missense variants on MANE Select proteins, from ClinVar's `hgvs4variation.txt.gz` (~540 MB) and the
MANE summary (public, NCBI). Build it again to take a newer ClinVar:
`.venv/bin/python -m acmg.protein clinvar_protein.parquet`.

## Sample relatedness (somalier)

`sample_relatedness` in `--output-db` holds the related pairs of the tenant's samples (relatedness >= 0.1), from one
`somalier relate` over the per-sample extracts the QC pipeline publishes (`reports/QC/<sample>/*.somalier`), the
sample name being the aliquot. It is loaded outside the run (~1 min for 692 samples, `relate` itself 2 s). Empty, every
de novo stays assumed (PM6), except a parent found related but not parent-child: no PS2, no PM6 (an unrelated parent is under the 0.1 floor, so not told from an untested one). On exome, somalier's second and third degrees mostly reflect shared ancestry: only the
first degree and duplicates are reliable.

## CSpec registry

Each run rebuilds `cspec_not_applicable` in `--output-db` from the released specifications of the ClinGen Criteria
Specification Registry (public), copied once under `<S3_BUCKET>/cspec/specs.json`. Download them again to take newer
specifications: `.venv/bin/python -m acmg.cspec specs.json` (~14 MB).

## Gene symbols

Ensembl 114 (VEP), ClinVar, OMIM, ClinGen and HPO each name genes at their own release (SPATA5L1 is AFG2B since
2022, CENPJ is CPAP in ClinVar but not yet in Ensembl 114). Each run rebuilds `gene_symbol` in `--output-db` from
HGNC: every gene join goes through the current HGNC symbol, previous symbols included, aliases left out (genes share
them). Copy the file again under `<S3_BUCKET>/hgnc/` to take a newer HGNC:

| File | Source |
|---|---|
| `hgnc_complete_set.txt` | https://storage.googleapis.com/public-download-files/hgnc/tsv/tsv/hgnc_complete_set.txt |

## Phenotype score (PP4) simulation

`acmg.simulate` measures what a phenotype score would add to the ranking of a case's variants, without a clinical
truth: it spikes a ClinVar ≥ 2★ P/LP variant already classified into the classified occurrences of a random proband,
with a phenotype drawn from one of its gene's diseases (5 terms, 30 % made vaguer, 2 noise terms). The score is the
Resnik best-match average of the patient's terms to each gene's (`acmg/hpo.py`), expressed as `top`, the share of
annotated genes scoring at least as high. Half the simulations give the likelihood ratio of each `top` bin
(spikes vs background occurrences), turned into PP4 points (Tavtigian: Supporting = 350^(1/8)); the other half
give the spike's rank by ACMG points, by phenotype, and by both. It also counts the tenant's affected probands with
phenotypic HPO terms. Reads a classification run (`--output-db`) and the HPO files; writes nothing.

```sh
.venv/bin/python -m acmg.simulate --output-db acmg_poc_out [--clinical-db radiant_jdbc.public]
```

| File (under `<S3_BUCKET>/hpo/`) | Source |
|---|---|
| `hp.obo` | https://purl.obolibrary.org/obo/hp.obo |
| `genes_to_phenotype.txt` | https://github.com/obophenotype/human-phenotype-ontology/releases/latest/download/genes_to_phenotype.txt |

The classification takes the ontology from `<shared-db>.hpo_term` (parents, alt_ids: ETL 1.4.0), the simulation from `hp.obo`.

The simulation is optimistic: a disease's terms are the gene's own annotations (circular). `--cases` takes the
phenotypes of published cases instead (phenopacket-store, one TSV row per case, gene and observed term), scored against
an older `--genes-file` release than the cases, so that no case fed the annotations; one simulation per case, the
spike taken in the case's gene or, failing that, its evidence borrowed from a random spike. Also, the spike's
gene-level ClinVar criteria (PM1, PP2) count the spike itself (`ranks_without_clinvar_window_criteria` leaves those
spikes out).

| File (under `<S3_BUCKET>/hpo/`), for `--cases` | Source |
|---|---|
| `genes_to_phenotype_2024-01-16.txt` | `genes_to_phenotype.txt` of HPO release v2024-01-16 |
| `phenopackets_after_2024-01-16_known_genes.tsv` | phenopacket-store 0.1.27 cases whose PubMed publication date is after 2024-01-16 and whose gene the 2024-01-16 release annotates |

## Run on a real cluster

| | |
|---|---|
| Reads | the facts queries: `<shared db>.snv__consequence`, `gnomad_genomes_v3`, `clinvar`, `clinvar_rcv_summary`, `ensembl_exon_by_gene`, `staging_sequencing_experiment`, `<tenant db>.snv__variant`, `germline__snv__occurrence`, `germline__snv__comphet`; the ClinGen files under `<S3_BUCKET>/clingen/`, the HGNC file under `<S3_BUCKET>/hgnc/`, the erepo export under `<S3_BUCKET>/erepo/`, the CSpec export under `<S3_BUCKET>/cspec/`, `<S3_BUCKET>/clinvar_protein/`, `var_citations.txt` under `<S3_BUCKET>/clinvar_citations/`, the simpleRepeat track under `<S3_BUCKET>/repeats/` |
| Writes | the run's files under `s3://<bucket>/runs/<run id>/` (deleted at the end), the tables of `--output-db` (created if missing; **refused if it is the shared or the tenant database**) |
| Never | DROP, TRUNCATE, UPDATE or DELETE on a Radiant table |
| Prints | counts per class and per criterion, file and row counts, timings |

Run it in a pod of the cluster (the workers read files derived from patient data), with `--shared-db`, `--tenant-db`,
`--tenant-code`, `--output-db`. Start with `--check` (EXPLAIN of the variant and occurrence facts queries: no row read,
nothing written), then a few `--seq-ids`, then every case.

Environment of the pod (values in the pod spec or a secret, never in this repo):

| Variable | Value |
|---|---|
| `STARROCKS_MYSQL_HOST`, `STARROCKS_MYSQL_PORT`, `STARROCKS_USER`, `STARROCKS_PASSWORD` | FE MySQL endpoint and user |
| `STARROCKS_SSL_CA` | CA file of the FE certificate, when TLS is on |
| `S3_USE_INSTANCE_PROFILE` | `true`: the workers use the pod's role, StarRocks its BEs' role |
| `S3_BUCKET`, `S3_REGION` | the exchange bucket, or `bucket/prefix` |

## Findings

Measured with ruleset `poc-11` on a production tenant: 348 affected probands, 10.2M classified occurrences, 76 s with 8
workers (peak 2.5 GB per worker, at the classification step).

| Class | Occurrences |
|---|---|
| Pathogenic | 16 |
| Likely pathogenic | 1,732 |
| VUS | 198,508 |
| Likely benign | 707,757 |
| Benign | 9,310,993 |

**Against ClinVar** (variants of the tenant with a ≥ 2-star P/LP or B/LB, no conflict; a variant takes its most
pathogenic class across its occurrences):

| ClinVar | Variants | Same side | VUS | Opposite side |
|---|---|---|---|---|
| P/LP | 531 | 47 % | 47 % | 6 % |
| B/LB | 57,249 | 92 % | 8 % | 13 variants |

- 95 % of the POC's P/LP with a ClinVar class are ClinVar P/LP.
- PVS1 in recessive genes doubled the P/LP found (24 % in `poc-9`): LOEUF measures heterozygous LoF intolerance, so
  it blocked PVS1 in genes whose carriers are healthy. Most of the new LP are single heterozygous LoF in recessive
  genes: right for the variant, not an explanation of the case on its own.
- The P/LP classed benign carry BS2 (≥ 50 gnomAD homozygotes) or BS1: pathogenic recessive variants that are common or
  incompletely penetrant. The BS2 and BP1 thresholds come from these measures (see the comments of `ruleset.yaml`).
- Still VUS: no functional (PS3) or literature evidence (PM3 from other families' cases, as Franklin does).
- Slightly optimistic: the gene-level ClinVar counts (PVS1, PP2, BP1) include the variant itself.

**Against Exomiser** (`poc-9`, its `acmg_classification`, same occurrences, candidates only): of 567 Exomiser P/LP,
the POC classes 25 % P/LP, 43 % VUS, 32 % B/LB. The B/LB are 20 LoF variants that Exomiser scores PVS1, which the POC
finds common (BA1, BS1, BS2; the BA1 ones in ~21 probands each, likely recurrent artefacts) or in a gene without a
known LoF mechanism.

**Against ClinGen VCEP criteria** (`poc-20 --no-vcep`, the 697 curated variants the tenant carries; criterion present
or not, strength ignored):

- Class: panel B/LB 605 → POC B/LB 82 %, VUS 18 %, P/LP 0. Panel P/LP 43 → POC P/LP 23 %, VUS 29, LB 4.
- Criteria: PVS1 precision 75 %, recall 80 %. BA1 precision 100 %, recall 27 % (panels' gene-specific thresholds; we
  give BS1). PM2 precision 38 %, PM1 9 %, PP2 1 % (1 of 110). Panels skip BS2/BP4/BP7 once BA1 is met, so their
  precision is understated.
- The 33 panel P/LP we miss lack literature criteria: PM3 26, PP4 22, PS3 17, PP1 15, PS4 12; 11 carry our BS2.
- With the panel criteria (`poc-20`): Pathogenic 15 → 65, Likely pathogenic 1541 → 1545.
- `poc-21` (PP2 disabled, no BS1/BS2 on a 2-star ClinVar P/LP): panel P/LP → POC LB 4 → 0, panel B/LB → POC B/LB
  82 → 85 %, panel P/LP → POC P/LP unchanged (10 of 43). Prod with panels: Likely pathogenic 1545 → 1496.

**Priority** (`acmg.simulate`, ~265 test spikes per run; share of spikes in the top 10 of their case):

| Simulated phenotype | ACMG points | Phenotype | ACMG + PP4 | Median rank, ACMG + PP4 |
|---|---|---|---|---|
| 1 term | 43 % | 8 % | 74 % | 4.5 |
| 3 terms + 1 noise | 40 % | 31 % | 79 % | 4.5 |
| 5 terms + 2 noise | 35 % | 47 % | 83 % | 4 |

- Published cases (`--cases`, poc-26, 3 terms + 1 noise, 734 cases): the PP4 bins hold (LR 511 at top 0.1 %, 45 at
  1 %, 15 at 5 %, 12 at 10 %, 3.8 at 25 %), but the gain is smaller than the circular simulation's: top 5 with
  inheritance fit −4 49 % → 74 % (circular 54 % → 87 %), top 1 34 % (48 %), median rank 2 (1.5). 1 term: same bins as
  before; 5 terms + 2 noise: top 10 % LR 10, top 25 % LR 3.5, top 5 75 %. `poc-27` takes these bins (top 10 % → 3,
  top 25 % → 1 from 2 terms on; one table from 2 terms). With the cases of genes the 2024 release did not know yet
  (1,941 cases): top 5 65 %.
- Extra gene-phenotype sources (time-split phenopacket-store, HPO 2024-01-16 alone: top 1 22.8 %, MRR 0.336 on known
  genes): GenCC 20.3 % / 0.318, GenCC Definitive/Strong 21.8 % / 0.331, PanelApp green/amber 22.1 % / 0.329; Orphanet
  is 99 % already in HPO. None is added.
- PP4 mostly reorders VUS: probands with ≥ 6 priority points have a median of 3 such occurrences, with or without PP4
  (p90 6, max 10).
- Inheritance fit (`poc-12`, 3 terms + 1 noise): top 5 63 % → 77 % at −4 (69 % at −2, 82 % at −8), top 1 34 % → 41 %.
  −4 is kept: −8 gains little and costs more on a recessive diagnosis whose second allele is missed.
- Clinician interpretations (17 cases, poc-28): the dominant healthy-carrier-parent penalty cost real P/LP variants
  (incomplete penetrance) that the simulation cannot see; at −2 (`poc-29`) a P moves 5.5 → 1 and an LP 411 → 104, the
  others lose at most half a rank; removed, an LP drops 1 → 2.5. The recessive penalty stays −4. Removing BP1 only
  moved two VUS (480 → 280, 466 → 264): kept. Class gaps left are literature or functional evidence (PS3, PS4, PM5
  outside ClinVar, PP1, PP5) and PVS1 in the last exon (Strong, as the ClinGen tree says).
- PP4 blocked by BP4/BP7 (`poc-15`): same top 1 and top 5 as PP4 everywhere, top 10 88 % vs 87 %, top 50 97 % vs
  97 % (blocking every variant under 1 ACMG point instead: top 50 86 %); PP4 on 53k occurrences instead of 160k.
- With both inheritance rules and OMIM by gene (`poc-13`): −4 on 14 % of the occurrences and on 1,056 P/LP in 330
  probands (healthy carriers, dominant variants from a healthy parent); occurrences with ≥ 6 priority points per
  proband: median 5 → 2, p90 8 → 5, max 9; 42 probands have none (to review first: a missed second allele or an
  incompletely penetrant dominant variant would end there).
- 134 of the 348 probands have the inheritance root `HP:0000005` as their only "phenotype": no PP4 for them. With a
  phenotypic term, 202 probands, median 3 terms.
- A broad phenotype gives no PP4: a term shared by 40 % of the annotated genes (Seizure) ties them all.

**To make it a feature:**

- ETL: a classification table per tenant, refreshed with ClinVar and the occurrences; ClinGen dosage and gene validity
  loaded as open data (they are only IGV tracks today); gnomAD grpmax FAF for BA1/BS1 (the global AF is too coarse);
  gene-specific PM2/BS1 thresholds for recessive genes (maximum credible AF, Whiffin 2017: a pathogenic G6PC1
  frameshift at 0.017 % in gnomAD misses the flat 0.01 % PM2); the HPO ontology and gene annotations as open data.
- Portal: the class, points and criteria per occurrence, with each criterion's explanation (value, threshold, source, details, refs, cancellations); cases
  sorted by priority.
- Portal: a single HET variant of a recessive gene whose phenotype fits shown as "look for a second allele" (CNV,
  deep intronic), not only ranked down.
- Priority: the inheritance fit's cost, unmeasured (the simulation spikes causal variants that fit, so it misses a
  causal recessive variant whose second allele is not called: CNV, deep intronic, unclassified partner).
- Priority: PP4 is not reproducible. Two prod runs minutes apart, same data, move a few dozen occurrences between PP4
  points (4 points: 6641 then 6598), cause not found (an unstable tie in the similarity or `top` is the likely one).
- Clinical data: real phenotypes instead of `HP:0000005`.
- PVS1 decision tree (Abou Tayoun 2018), rest of it: 50-nt NMD rule, critical region, share of the protein removed,
  exon expression in the disease tissue, cryptic splice sites. Needs protein length, a critical-region source and
  per-exon expression. Done: exon-skipping frame from Ensembl phases, start lost `PVS1_Moderate`.
- A clinical review of the POC thresholds (PM1, PP2, BP1, BS2, PS4, PVS1's ClinVar LoF count) and of PP4's strengths.

### CNV (not started)

CNVs follow the ACMG/ClinGen CNV standard (Riggs 2020, Genet Med 22:245): points summed over 5 sections, with separate
tables for losses and gains (P ≥ 0.99, LP 0.90 to 0.98, B ≤ −0.99). Points to check against the paper's tables 1 and 2.

| Section | Evidence | Data |
|---|---|---|
| 1 | no gene nor functional element | `ensembl_gene` |
| 2 | overlap with dosage-sensitive genes or regions: ClinGen HI for losses, TS for gains; benign regions; ≥ 2 HI predictors | ClinGen gene and region files, gnomAD constraint |
| 2E (loss), 2I (gain) | both breakpoints in one gene: PVS1 on the deleted exons | reference transcript exons |
| 3 | number of protein-coding genes | `ensembl_gene` |
| 4O | common in the population | `gnomad_sf`, tenant not-affected frequency (`germline_cnv_variant_frequency`) |
| 5 | de novo, inherited from a non-affected parent | `transmission_mode`, parents' affected status |

Section 4 except 4O (literature, published cases) stays manual, at 0.

**Missing:**

- ClinGen TS: in the dosage TSV `clingen_gene` already reads; only `hi_score` is kept.
- ClinGen region file (recurrent syndromes, benign regions, with HI and TS).
- Reference transcript: `gene_reference_transcript` (MANE Select, else Ensembl canonical) is on ETL main, not in
  prod yet. Until then, rebuild it from `ensembl_transcript_v1` and `mane_v1` as `gene_reference_transcript_insert.sql`
  does, then filter `ensembl_exon_by_gene` on it.
- Call quality floor before classifying (`filter = 'PASS'`, size, quality), stricter for WXS: a false 3 Mb call
  scores in sections 2 and 3.

**Validation:** ClinVar CNVs from `variant_summary.txt` (copy number loss or gain, deletion or duplication ≥ 1 kb, ≥
1★: CNVs are mostly single-lab). Matched on the same type at 80 % reciprocal overlap, the rule of the gnomAD-SV and
cohort frequencies; count the matches at 50 % too, to measure what the array breakpoints cost. Several ClinVar records
for one CNV: majority class, conflicts counted apart. ClinVar stays out of the points, so the concordance does not
measure ClinVar against itself.

CNV + SNV comphet is a separate story, planned.

### Earlier POCs

POC 1 (rules in StarRocks SQL) and POC 2 (Arrow Flight read, Stream Load write; Python and Rust) were dropped. At 50M
synthetic loci, this exchange through Parquet loaded fastest (one `FILES()` load in one transaction beats Stream
Loads), and keeps the rules in Python. A list of structs is ~15x slower to build in Polars than one struct column per
criterion; rules row by row in plain Python with Pydantic objects were ~38x slower than Polars.
