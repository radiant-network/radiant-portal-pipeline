# RAD-605: SNV x CNV compound heterozygotes, biology

Spec (cross-module): radiant-hub [`docs/features/RAD-605-snv-cnv-comphet.md`](https://github.com/radiant-network/radiant-hub/blob/main/docs/features/RAD-605-snv-cnv-comphet.md), with its [biology review](https://github.com/radiant-network/radiant-hub/blob/main/docs/features/RAD-605-snv-cnv-comphet.md#appendix-biology-review) (§ below = its section). ETL: [RAD-626](https://ferlab-crsj.atlassian.net/browse/RAD-626).

## Background

A recessive disease needs both copies of a gene to be lost. A **compound heterozygote** loses them with two different variants, one on each allele (**in trans**). Two variants on the same allele (**in cis**) leave the other copy intact.

Until RAD-605, the platform found only SNV x SNV compound hets. A proband can also lose a gene with a SNV on one allele and a CNV on the other: a deletion (CN = 1) that removes the second copy, or a gain (CN ≥ 3) whose breakpoints disrupt it.

Each pair gets a status:

- **HC:** the compound het is proven, by the reads (T1) or by the trio (T5).
- **HC_CANDIDATE:** a pair to check, in IGV or with the family.

### Eligibility (all must pass)

| # | Applies to | Rule |
|---|---|---|
| P1 | SNV | A consequence on a MANE Select or MANE Plus Clinical transcript of gene G. |
| P2 | CNV | Overlaps a MANE transcript of G (exons, UTRs, introns) or its promoter (5 kb upstream). |
| C1 | CNV | CN = 1, or CN ≥ 3 with at least one breakpoint inside G. |
| C2 | CNV | Not eligible: CN = 0, or a gain that contains all of G. |
| C3 | CNV | < 5 % in the non-affected patients of the cohort. |
| C4 | CNV | < 5 % in gnomAD-SV. |
| S1 | SNV | A retained coding or splice consequence, or SpliceAI > 0.2. |
| S2 | SNV | < 5 % in the non-affected patients of the cohort and < 5 % in gnomAD. |
| X1 | Pair | No pair where the proband has one copy: chrX of a male or `unknown` sex proband outside the PARs, chrY, all of chrX for 45,X. |
| Q1 | SNV, CNV | Both pass the quality gate of the frequencies. |

### Status (the first matching row wins)

| # | Condition | Status |
|---|---|---|
| T0 | CNV off the MANE CDS (promoter, UTR or intron only) | HC_CANDIDATE: effect in IGV |
| T1 | Deletion CN = 1, SNV inside, VAF ≥ 0.9, HOM, depth ≥ 15, away from the breakpoints | HC |
| T2 | Deletion CN = 1, SNV inside, any other case | HC_CANDIDATE: VAF in IGV |
| T3 | No trio phase for both variants | HC_CANDIDATE: no trio |
| T4 | Trio: the SNV or the CNV is de novo, or an uncertain origin | HC_CANDIDATE: phase in IGV |
| T5a | Trio, in trans, gain with one breakpoint in G | HC_CANDIDATE: disruption in IGV |
| T5 | Trio, inherited from different parents (in trans) | HC |
| T6 | Trio, inherited from the same parent (in cis) | Not reported (pair view only) |

A doubtful case never gets HC.

## Decisions

One section per decision of the biology review, then three found on real data ("New"). A line marked *(not from the spec)* is an explanation the spec does not give.

### § 1 · P1, P2, T0: Pair on MANE Select and MANE Plus Clinical transcripts; the CNV can hit the transcript or its 5 kb promoter; off the CDS: T0.

- **SNV:** a consequence on a MANE Select or MANE Plus Clinical transcript of gene G.
- **CNV:** overlaps one of these transcripts (exons, UTRs, introns) or its promoter, 5 kb upstream of its start. A partial overlap is enough.
- **Off the MANE CDS** (promoter, UTR or intron only): the pair stays, at most HC_CANDIDATE (T0).
- A gene with no MANE transcript: no pair. One pair per gene.

**Why 5 kb:** VEP's default *upstream_gene_variant* distance ([VEP options](https://www.ensembl.org/info/docs/tools/vep/script/vep_options.html), --distance).

**Why the CDS for T0, not the exons:** in a gene with one coding exon, the Ensembl exon phases cannot tell the coding exon from a UTR-only exon ([Ensembl Exon.pm](https://ensembl-hive.readthedocs.io/en/main/perl/Exon_8pm_source.html)).

**Code:**

- [`germline_snv_cnv_comphet_snv_create_table.sql:47-48`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_snv_create_table.sql#L47-L48): P1: MANE transcripts only
- [`germline_snv_cnv_comphet_snv_create_table.sql:55-63`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_snv_create_table.sql#L55-L63): Region G: MANE transcripts + 5 kb upstream
- [`germline_snv_cnv_comphet_cnv_create_table.sql:64-76`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L64-L76): P2: CNV overlaps G
- [`germline_snv_cnv_comphet_cnv_create_table.sql:87-94`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L87-L94): T0 input: CNV on a MANE CDS
- [`germline_snv_cnv_comphet_pair_create_table.sql:13-14`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_pair_create_table.sql#L13-L14): T0: off the CDS

### § 2 · C1, C2: CN 0 and a gain that contains all of G: no pair.

| Copy number | Position against G | Pairs |
|---|---|---|
| CN = 0 | any | no |
| CN = 1 | overlaps a MANE transcript or its promoter | yes |
| CN ≥ 3 | one or two breakpoints in G | yes |
| CN ≥ 3 | contains all of G | no |

**Why CN 0 is out:** both copies are already lost; there is no second allele for a SNV. *(not from the spec)*

**Why a gain that contains all of G is out:** in the ClinGen gain scoring, a haploinsufficient gene fully inside a gain scores 0 (2H); breakpoints inside the gene count as a possible loss of function (2I). [Riggs et al. 2020](https://pmc.ncbi.nlm.nih.gov/articles/PMC7313390), [Supplementary Material 1](https://static-content.springer.com/esm/art%3A10.1038%2Fs41436-019-0686-8/MediaObjects/41436_2019_686_MOESM2_ESM.docx): “A full extra copy of a haploinsufficient gene should not be presumed to be disease-causing unless it is specifically known to also be associated with a triplosensitive disorder.”

**Code:**

- [`germline_snv_cnv_comphet_cnv_create_table.sql:57`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L57): C2: CN 0 fails C1
- [`germline_snv_cnv_comphet_cnv_create_table.sql:95-103`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L95-L103): C1 for a gain: a breakpoint inside G

### § 3 · T5a: Gain in trans: one breakpoint in G gives HC_CANDIDATE, both give HC.

- **One breakpoint in G:** pairs, but a trio pair in trans gets HC_CANDIDATE (T5a): check the gene disruption in IGV.
- **Both breakpoints in G:** a trio pair in trans can get HC (T5).

**Why:** a gain with one breakpoint in G usually leaves a complete copy of G. A gain with both breakpoints in G can break it: ClinGen gain criteria 2I against 2J/2K ([Riggs et al. 2020](https://pmc.ncbi.nlm.nih.gov/articles/PMC7313390)). [Supplementary Material 1](https://static-content.springer.com/esm/art%3A10.1038%2Fs41436-019-0686-8/MediaObjects/41436_2019_686_MOESM2_ESM.docx): “Partial-gene duplications including terminal coding exons […] are also often not deleterious because functional gene structure may be preserved.”

**Code:**

- [`germline_snv_cnv_comphet_cnv_create_table.sql:100`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L100): Both breakpoints inside G
- [`germline_snv_cnv_comphet_pair_create_table.sql:27-32`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_pair_create_table.sql#L27-L32): T5 / T5a / T6

### § 4 · C3, C4, S2: < 5 % in cohort and gnomAD; a missing frequency passes.

- **Cohort:** < 5 % in the non-affected patients of the proband's experimental strategy (WGS or WXS).
- **gnomAD:** < 5 %. SNV: gnomAD. CNV: gnomAD-SV only (no gnomAD v4 exome CNV source).
- **Missing frequency:** passes, like 0.
- Pairs are rebuilt at each import and each gnomAD or SpliceAI refresh.

**Why:** a compound het causes a recessive disease, which is rare; a common variant on either side is unlikely to explain it. *(not from the spec)*

**Known limit (separate ticket):** the cohort count includes the proband's parents. In a small tenant, one carrier parent alone can reach 5 % and remove a true pair.

**Code:**

- [`germline_snv_cnv_comphet_cnv_create_table.sql:60-62`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L60-L62): C4 (gnomAD-SV), C3 (cohort)
- [`germline_snv_cnv_comphet_snv_create_table.sql:32-34`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_snv_create_table.sql#L32-L34): S2: SNV frequencies

### § 5 · C3, C4: Cohort match: 80 % overlap only; the shared MANE exon of the spec is a separate ticket. gnomAD-SV: overlap only.

- **Cohort (C3):** same chromosome, same class (gains together, losses together), overlap ≥ 80 % of each length.
- **gnomAD-SV (C4):** overlap alone. Several matches: the highest frequency is kept.
- **Count:** patients with a PASS CNV that matches, over the patients with any CNV call.

**Why not exact breakpoints:** two samples rarely give the same breakpoints.

**Not in this PR:** the spec also asks the cohort match to share a MANE exon (answered 2026-12-16, [RAD-679](https://ferlab-crsj.atlassian.net/browse/RAD-679)). Without it, a cohort frequency can be higher than the spec gives, so C3 can remove a true pair: a missing pair, never a false HC.

**Code:**

- [`germline_cnv_variant_frequency_insert.sql:50-61`](../radiant/dags/sql/radiant/germline_cnv_variant_frequency_insert.sql#L50-L61): Cohort: 80 % reciprocal overlap
- [`germline_cnv_occurrence_insert_partition_delta.sql:61-65`](../radiant/dags/sql/radiant/germline_cnv_occurrence_insert_partition_delta.sql#L61-L65): gnomAD-SV: 80 % reciprocal overlap

### § 5 · C3: CN 0 and CN 1 count as the same loss.

- The match ignores the copy number: CN = 0 and CN = 1 are both losses; gains (GAIN, GAINLOH) match together.
- Same rule for the cohort and for gnomAD-SV (DEL / DUP).

**Why:** a homozygous and a heterozygous deletion of the same region are usually the same deletion allele, seen in one or two copies. *(not from the spec)*

**Code:**

- [`germline_cnv_variant_frequency_insert.sql:27`](../radiant/dags/sql/radiant/germline_cnv_variant_frequency_insert.sql#L27): Cohort: match class from the type
- [`germline_cnv_occurrence_insert_partition_delta.sql:59-60`](../radiant/dags/sql/radiant/germline_cnv_occurrence_insert_partition_delta.sql#L59-L60): gnomAD-SV: type to svtype

### § 6 · S1: HIGH, MODERATE, 4 LOW splice terms, or SpliceAI > 0.2.

- The consequence on the MANE transcript has a retained [VEP term](https://mart.ensembl.org/info/genome/variation/prediction/predicted_data.html), or a SpliceAI delta score > 0.2.
- **Retained:** every HIGH and MODERATE term, plus four LOW splice terms: splice_region_variant, splice_donor_5th_base_variant, splice_donor_region_variant, splice_polypyrimidine_tract_variant.
- A synonymous variant passes only with SpliceAI.

**Why:** the SNV must plausibly knock out its allele; the splice terms and SpliceAI catch splice effects that the impact alone misses. *(not from the spec)*

**Code:**

- [`germline_snv_cnv_comphet_snv_create_table.sql:49-52`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_snv_create_table.sql#L49-L52): S1: impact, splice terms, SpliceAI

### § 7 · X1: No chrX pair for male or unknown sex outside the PARs; none on chrY; 45,X when CN 1 calls cover ≥ 90 % of chrX.

| Proband | chrX PARs | Rest of chrX | chrY |
|---|---|---|---|
| Female | pairs | pairs | none |
| Male or unknown | pairs | none | none |
| 45,X | none | none | none |

**Why:** a compound het needs two copies of the gene. A male has one chrX outside the PARs (fixed GRCh38 intervals from [Ensembl](https://mart.ensembl.org/info/genome/genebuild/human_PARS.html)). The reference keeps the PARs on chrX, so chrY never pairs. A 45,X proband (PASS CN = 1 calls over ≥ 90 % of chrX) has one copy of every chrX gene, PARs included.

**To check in QA:** DRAGEN calls a SNV in a male PAR as diploid.

**Code:**

- [`germline_snv_cnv_comphet_snv_create_table.sql:27-31`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_snv_create_table.sql#L27-L31): SNV side: chrY, chrX outside the PARs
- [`germline_snv_cnv_comphet_cnv_create_table.sql:33-47`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L33-L47): 45,X: CN 1 calls cover ≥ 90 % of chrX
- [`germline_snv_cnv_comphet_cnv_create_table.sql:58-59`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L58-L59): CNV side: chrY, X-wide loss
- [`germline_snv_cnv_comphet_cnv_create_table.sql:77-86`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L77-L86): CNV side: chrX inside a PAR only

### § 8 · Q1: SNV: GQ ≥ 20, PASS, alt reads ≥ 3. CNV: PASS.

| Call | Gate |
|---|---|
| SNV | GQ ≥ 20, PASS, alt reads ≥ 3 (the gate of the SNV frequencies) |
| CNV | PASS only (the gate of the CNV frequencies) |

**Why:** the same gate as the frequencies, so a call that does not count in the cohort does not pair either. No stricter CNV threshold in this story.

**Code:**

- [`germline_snv_cnv_comphet_snv_create_table.sql:26`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_snv_create_table.sql#L26): SNV quality
- [`germline_snv_cnv_comphet_cnv_create_table.sql:56`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L56): CNV quality

### § 9 · CNV set: Slivar set, else DRAGEN (no trio phase: T3).

- Use the slivar CNV set when the sequencing has one, else the DRAGEN set.
- Only slivar gives the parental origin of a CNV. With a DRAGEN-only set, the pair has no trio phase: T3, HC_CANDIDATE.

**When it happens:** only when the CNV post-processing pipeline excludes the case or has not run yet (for example a member with a non-DRAGEN alignment, or mixed experimental strategies). The result is never a false HC.

**Code:**

- [`germline_snv_cnv_comphet_cnv_create_table.sql:18-32`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L18-L32): One CNV set per proband and case
- [`germline_snv_cnv_comphet_pair_create_table.sql:25-26`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_pair_create_table.sql#L25-L26): T3: no parental origin

### § 11 · T1, T2: HC without trio: VAF ≥ 0.9, HOM, depth ≥ 15, outside the breakpoint intervals; else T2.

- **HC (T1) only if:** VAF ≥ 0.9, zygosity HOM, depth ≥ 15 reads, and the SNV outside the confidence intervals of both breakpoints.
- **Otherwise T2**, also when the VAF is missing or the zygosity is unknown.

**Why:** a SNV that looks homozygous inside a heterozygous deletion sits on the only copy left: the reads prove the compound het alone. Low depth, no VAF or a SNV near a breakpoint is a doubtful case. *(not from the spec)*

**Why VAF ≥ 0.9 and not 1:** a SNV on a single copy still shows a few reference reads. Data of 2026-12-16, SNVs that pass the filter with depth ≥ 15:

| Group | Count | VAF = 1 | 0.9–1 | 0.8–0.9 | < 0.8 |
|---|---|---|---|---|---|
| HOM inside a CN 1 (T1 group) | 54,624 | 88.9 % | 5.8 % | 2.6 % | 2.6 % |
| Haploid call (male chrX, chrY) | 302,270 | 86.2 % | 8.9 % | 2.7 % | 2.1 % |

VAF = 1 would move 5.8 % of the T1 group to T2; a cut-off of 0.8 would give HC to only 2.6 % more.

**Code:**

- [`germline_snv_cnv_comphet_pair_create_table.sql:15-24`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_pair_create_table.sql#L15-L24): T1 / T2

### § 12 · T3–T6: Trans: HC; any uncertain origin: T4; cis: not stored.

- Trio phase only when both the SNV and the CNV have a parental origin; else T3.
- **T5 (trans):** inherited from different parents: HC.
- **T4:** de novo, AMBIGUOUS, POSSIBLE_*, UNKNOWN or BOTH: HC_CANDIDATE, phase to check in IGV.
- **T6 (cis):** same parent. Not reported; kept in the pair view.

**Why cis is dropped:** both hits on one allele leave the other copy intact. *(not from the spec)*

**Assumption:** T5 trusts the declared pedigree. A sample swap or false paternity gives a false HC. No kinship check in this story.

**Code:**

- [`germline_snv_cnv_comphet_pair_create_table.sql:25-34`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_pair_create_table.sql#L25-L34): T3 to T6
- [`germline_snv_cnv_comphet_insert.sql:12-13`](../radiant/dags/sql/radiant/germline_snv_cnv_comphet_insert.sql#L12-L13): T6 (cis) left out of the table

### § 13 · C1, C2, T5a: Edges of G = the P2 region.

- The edges of G are those of P2 (§ 1): the MANE Select and MANE Plus Clinical transcripts (exons, UTRs, introns) and the 5 kb upstream of their start, merged into one region per gene.
- A breakpoint in an intron, a UTR or the promoter window is inside G.
- A gain contains all of G only when it covers the whole region.

**Code:**

- [`germline_snv_cnv_comphet_cnv_create_table.sql:97-103`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_cnv_create_table.sql#L97-L103): Breakpoints tested against gene_start / gene_end

### New · S1, T3–T6: A HOM SNV pairs with any CNV of its gene.

**Seen in real data:** 12 of 24 pairs, for example KIR3DL1 ×7 outside a gain, HLA-DRB5 at depth 6–7.

**Biology:** a HOM SNV is already biallelic on its own. Outside a CN 1 deletion (the T1 sign), the CNV adds nothing to the second hit, so these pairs are likely noise; KIR and HLA are also hard-to-map regions. *(not from the spec)*

**Code:**

- [`germline_snv_cnv_comphet_pair_create_table.sql:36-38`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_pair_create_table.sql#L36-L38): The join: case, sequencing, gene. No zygosity test outside T1/T2

### New · T2: A HET SNV inside a CN 1 gives T2.

**Seen in real data:** TPTE, VAF 0.52.

**Biology:** a real heterozygous deletion leaves one copy, so a SNV inside it cannot be heterozygous. A HET call there points to an artifact: a false deletion, or a mapping problem. *(not from the spec)*

**Code:**

- [`germline_snv_cnv_comphet_pair_create_table.sql:18-24`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_pair_create_table.sql#L18-L24): Inside a CN 1: not T1, so T2

### New · T3, T6: No phase from the VAF.

**Seen in real data:** ADAMTS2, VAF 0.76 inside a CN 3: T3.

**Biology:** inside a CN 3 gain, a SNV on the duplicated allele shows VAF ≈ 0.67 (cis), on the other allele ≈ 0.33 (trans). The VAF could phase pairs that have no trio; today only the parental origin does.

**Code:**

- [`germline_snv_cnv_comphet_pair_create_table.sql:25-26`](../radiant/dags/sql/radiant/init/germline_snv_cnv_comphet_pair_create_table.sql#L25-L26): T3: origin only, never the VAF
