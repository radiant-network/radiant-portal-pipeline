from pathlib import Path

import polars as pl
import pytest
from acmg.exchange import de_novo_points
from acmg.models import FACT_SCHEMA, AuditCriteria, Classification, Fact, Ruleset
from acmg.rules import CRITERIA, classify
from pydantic import ValidationError

# The rule tests score missense with REVEL; BayesDel has its own test.
RULESET = Ruleset.load(Path(__file__).parents[1] / "ruleset.yaml").model_copy(update={"insilico": "revel"})
BAYESDEL = RULESET.model_copy(update={"insilico": "bayesdel"})
COMMON = {"gnomad_an": 150_000}


def run(rs: Ruleset = RULESET, **fields) -> Classification:
    fact = Fact(locus_id=1, transcript_id="T1", **fields)
    (row,) = classify(pl.DataFrame([fact.model_dump()], schema=FACT_SCHEMA), rs).collect().to_dicts()
    return Classification.model_validate(row)


def codes(rs: Ruleset = RULESET, **fields) -> list[str]:
    return run(rs, **fields).acmg_criteria


def test_absent_from_gnomad_is_pm2():
    assert codes() == ["PM2"]


def test_pm2_edge_is_inclusive():
    assert codes(gnomad_af=0.0001, **COMMON) == ["PM2"]
    assert codes(gnomad_af=0.00011, **COMMON) == []


def test_pm2_recessive_only_gene_allows_carrier_frequencies():
    assert codes(gnomad_af=0.0005, omim_inheritance=["AR"], **COMMON) == ["PM2"]
    assert codes(gnomad_af=0.0008, omim_inheritance=["AR"], **COMMON) == []
    assert codes(gnomad_af=0.0005, omim_inheritance=["AR", "AD"], **COMMON) == []


def cohort(kind: str, af: float, pn: int = 1000) -> dict:
    """The tenant's not affected as the ETL gives them: carrier frequency (PM2) and allele frequency (BA1, BS1)."""
    return {
        f"germline_pn_{kind}_not_affected": pn,
        f"germline_af_{kind}_not_affected": af,
        f"germline_pf_{kind}_not_affected": 1 - (1 - af) ** 2,
    }


def test_common_in_not_affected_cohort_is_bs1_not_pm2():
    # The tenant's not affected (mostly parents of probands) give BS1 at Supporting only, never BA1.
    assert codes(**cohort("wgs", 0.0202)) == ["BS1_Supporting"]
    assert codes(**cohort("wxs", 0.057)) == ["BS1_Supporting"]
    assert codes(**cohort("wxs", 0.0096)) == ["PM2"]


def test_cohort_frequency_needs_as_many_alleles_as_gnomad():
    assert codes(**cohort("wxs", 0.057, pn=1000)) == ["BS1_Supporting"]  # 2000 alleles
    assert codes(**cohort("wxs", 0.057, pn=999)) == []  # 1998: no BA1, and PM2 still drops on the carrier frequency
    assert codes(**cohort("wxs", 0.02, pn=100)) == []  # 200 alleles: no BS1 (PM2 still drops)


def test_cohort_frequency_spares_clinvar_plp():
    assert codes(**cohort("wxs", 0.057), clinvar_plp=True) == []


def test_cohort_frequency_only_lowers_a_lof():
    lof = {"consequences": ["stop_gained"], "gnomad_loeuf": 0.3, "gene_plp_lof": 2, "gnomad_af": 0.001, **COMMON}
    result = run(**lof, **cohort("wxs", 0.05, pn=1500))
    assert (result.acmg_criteria, result.acmg_class) == (["BS1_Supporting", "PVS1"], "Likely pathogenic")


def test_pm2_kept_when_not_affected_cohort_too_small():
    assert codes(germline_pf_wxs_not_affected=0.5, germline_pn_wxs_not_affected=4) == ["PM2"]


def test_ba1_cancels_bs1_and_forces_benign():
    result = run(gnomad_af=0.06, **COMMON)
    assert result.acmg_criteria == ["BA1"]
    assert result.acmg_class == "Benign"


def test_common_pathogenic_variants_are_never_ba1_or_bs1():
    assert codes(gnomad_af=0.06, clinvar_plp_stars=2, **COMMON) == []
    assert codes(gnomad_af=0.06, symbol="HFE", hgvsp="p.Cys282Tyr", **COMMON) == []
    assert codes(gnomad_af=0.06, symbol="ACAD9", hgvsc="c.-44_-41dupTAAG", **COMMON) == []
    # Same change in another gene: no exception.
    assert codes(gnomad_af=0.06, symbol="GJB6", hgvsp="p.Val37Ile", **COMMON) == ["BA1"]


def test_ba1_needs_enough_alleles():
    assert codes(gnomad_af=0.06, gnomad_an=1000) == []


def test_ba1_edge_is_exclusive():
    assert codes(gnomad_af=0.05, **COMMON) == ["BS1"]


def test_bs1():
    result = run(gnomad_af=0.02, **COMMON)
    assert (result.acmg_criteria, result.acmg_points) == (["BS1"], -4)


@pytest.mark.parametrize(
    ("score", "code"),
    [(0.932, "PP3_Strong"), (0.8, "PP3_Moderate"), (0.644, "PP3"), (0.5, None), (0.29, "BP4"), (0.1, "BP4_Moderate"),
     (0.01, "BP4_Strong"), (0.003, "BP4_Strong")],
)  # fmt: skip
def test_revel_grades(score, code):
    assert codes(revel_score=score, gnomad_af=0.001, **COMMON) == ([code] if code else [])


def test_spliceai_gives_pp3_supporting_without_revel():
    assert codes(spliceai_ds=0.2, gnomad_af=0.001, **COMMON) == ["PP3"]


def test_revel_beats_spliceai_when_stronger():
    assert codes(revel_score=0.95, spliceai_ds=0.5, gnomad_af=0.001, **COMMON) == ["PP3_Strong"]


def test_splice_signal_vetoes_bp4():
    assert codes(revel_score=0.1, spliceai_ds=0.15, gnomad_af=0.001, **COMMON) == []


def test_bp7_synonymous_low_spliceai():
    assert codes(consequences=["synonymous_variant"], spliceai_ds=0.05, gnomad_af=0.001, **COMMON) == ["BP7"]
    assert codes(consequences=["synonymous_variant"], spliceai_ds=0.3, gnomad_af=0.001, **COMMON) == ["PP3"]


def test_pvs1_cancels_pp3_and_scores_pathogenic_with_pm2():
    result = run(consequences=["stop_gained"], gnomad_loeuf=0.3, gene_plp_lof=2, spliceai_ds=0.9)
    assert result.acmg_criteria == ["PM2", "PVS1"]
    assert (result.acmg_points, result.acmg_class) == (10, "Pathogenic")


def test_pvs1_cancels_pm4_and_bp4():
    lof = {"consequences": ["frameshift_variant", "stop_lost"], "gnomad_loeuf": 0.3, "gene_plp_lof": 2, **NOT_RARE}
    assert codes(**lof) == ["PVS1"]
    assert codes(**lof, revel_score=0.01) == ["PVS1"]


def test_pvs1_needs_lof_mechanism_in_clinvar():
    lof = {"consequences": ["stop_gained"], "gnomad_loeuf": 0.3, **NOT_RARE}
    assert codes(**lof, gene_plp_lof=1) == []
    assert codes(**lof, gene_plp_lof=2) == ["PVS1"]


def test_pvs1_needs_constrained_gene():
    assert codes(consequences=["frameshift_variant"], gnomad_loeuf=0.6, gnomad_af=0.001, **COMMON) == []


def test_pvs1_in_unconstrained_gene_with_many_clinvar_lof():
    # A recessive gene: heterozygous LoF carriers are healthy, so LOEUF stays high.
    lof = {"consequences": ["frameshift_variant"], "gnomad_loeuf": 0.74, **NOT_RARE}
    assert codes(**lof, gene_plp_lof=9) == []
    assert codes(**lof, gene_plp_lof=10) == ["PVS1"]
    assert codes(**lof, gene_plp_lof=10, clingen_hi_score=40) == []


def test_pvs1_in_recessive_only_gene_with_few_clinvar_lof():
    lof = {"consequences": ["frameshift_variant"], "gnomad_loeuf": 1.09, **NOT_RARE}
    assert codes(**lof, omim_inheritance=["AR"], gene_plp_lof=3) == ["PVS1"]
    assert codes(**lof, omim_inheritance=["AR"], gene_plp_lof=2) == []
    # A gene also dominant keeps the LOEUF gate: a high LOEUF there says LoF is tolerated.
    assert codes(**lof, omim_inheritance=["AR", "AD"], gene_plp_lof=3) == []
    assert codes(**lof, gene_plp_lof=3) == []


def test_likely_pathogenic_from_pp3_strong_and_pm2():
    result = run(revel_score=0.95)
    assert (result.acmg_points, result.acmg_class) == (6, "Likely pathogenic")


def test_likely_benign_then_benign_at_minus_seven():
    assert run(gnomad_af=0.02, revel_score=0.2, **COMMON).acmg_class == "Likely benign"  # -4 -1
    assert run(gnomad_af=0.02, revel_score=0.01, **COMMON).acmg_class == "Benign"  # -4 -4


MISSENSE = {"consequences": ["missense_variant"], "gnomad_af": 0.001, **COMMON}
HOTSPOT = {"clinvar_plp_missense_window": 4}


def test_pm1_in_hotspot():
    assert codes(**MISSENSE, **HOTSPOT) == ["PM1"]


def test_pm1_blocked_by_benign_in_window():
    assert codes(**MISSENSE, **HOTSPOT, clinvar_blb_missense_window=1) == []


def test_pm1_needs_missense():
    assert codes(consequences=["intron_variant"], gnomad_af=0.001, **COMMON, **HOTSPOT) == []


def test_pm1_dropped_when_pm1_and_pp3_exceed_four_points():
    result = run(**MISSENSE, **HOTSPOT, revel_score=0.95)
    assert (result.acmg_criteria, result.acmg_points) == (["PP3_Strong"], 4)


def test_pm1_kept_with_pp3_moderate():
    result = run(**MISSENSE, **HOTSPOT, revel_score=0.8)
    assert (result.acmg_criteria, result.acmg_points) == (["PM1", "PP3_Moderate"], 4)


WITHOUT_PP2 = RULESET.model_copy(update={"disabled": ["PP2"]})
PP2_GENE = {"gnomad_mis_z": 5.6, "gene_plp_missense": 99, "gene_blb_missense": 12}


def test_disabled_criterion_is_never_met():
    assert codes(WITHOUT_PP2, **MISSENSE, **PP2_GENE) == []


def test_pp2_in_constrained_missense_gene():
    assert codes(**MISSENSE, **PP2_GENE) == ["PP2"]
    assert codes(**MISSENSE, **(PP2_GENE | {"gnomad_mis_z": 3.0})) == []
    assert codes(**MISSENSE, **(PP2_GENE | {"gnomad_mis_z": None})) == []
    assert codes(**MISSENSE, **(PP2_GENE | {"gene_plp_missense": 9, "gene_blb_missense": 0})) == []


def test_pp2_blocked_by_benign_missense():
    # 12 P/LP against 27 B/LB: constraint alone is not enough.
    assert codes(**MISSENSE, **(PP2_GENE | {"gene_plp_missense": 12, "gene_blb_missense": 27})) == []
    assert codes(**MISSENSE, **(PP2_GENE | {"gene_plp_missense": 12, "gene_blb_missense": 4})) == ["PP2"]


def test_bp1_in_lof_gene():
    assert codes(**MISSENSE, gene_plp=20, gene_plp_lof=19) == ["BP1"]
    assert codes(**MISSENSE, gene_plp=20, gene_plp_lof=18) == []
    # 45 P/LP, 43 truncating (95.6 %) but 2 missense: missense is a mechanism too.
    assert codes(**MISSENSE, gene_plp=45, gene_plp_lof=43, gene_missense_submitted_plp=1) == ["BP1"]
    assert codes(**MISSENSE, gene_plp=45, gene_plp_lof=43, gene_missense_submitted_plp=2) == []
    # The variant's own P/LP submission is not counted.
    assert codes(**MISSENSE, gene_plp=45, gene_plp_lof=43, gene_missense_submitted_plp=2, clinvar_plp_submitters=1) == ["BP1"]


def test_gene_criteria_need_enough_plp():
    assert codes(**MISSENSE, gene_plp=9, gene_plp_lof=9) == []
    assert codes(**MISSENSE, gene_plp=9, gene_plp_missense=9) == []


def test_audit_carries_value_threshold_and_version():
    audit = run(gnomad_af=0.02, **COMMON).acmg_audit
    assert audit.ruleset_version == RULESET.version
    assert (audit.criteria.BS1.value, audit.criteria.BS1.threshold, audit.criteria.BS1.points) == (0.02, 0.01, -4)
    assert audit.criteria.PM2 is None


def test_audit_lists_every_criterion():
    assert list(AuditCriteria.model_fields) == list(CRITERIA)


NOT_RARE = {"gnomad_af": 0.001, **COMMON}  # no PM2, no BA1/BS1


def test_pvs1_nmd_escape_is_moderate_unless_a_critical_region_follows_or_much_is_lost():
    stop = {"consequences": ["stop_gained"], "gnomad_loeuf": 0.3, "gene_plp_lof": 2, **NOT_RARE}
    assert codes(**stop, exon_rank=5, exon_total=5) == ["PVS1_Moderate"]
    assert codes(**stop, exon_rank=5, exon_total=5, plp_lof_3p=1) == ["PVS1_Strong"]
    assert codes(**stop, exon_rank=5, exon_total=5, removed_fraction=0.11) == ["PVS1_Strong"]
    assert codes(**stop, exon_rank=5, exon_total=5, removed_fraction=0.1) == ["PVS1_Moderate"]
    assert codes(**stop, exon_rank=4, exon_total=5) == ["PVS1"]
    # The 3'-most 50 nt of the penultimate exon escape NMD too.
    assert codes(**stop, exon_rank=4, exon_total=5, exon_3p_nt=49) == ["PVS1_Moderate"]
    assert codes(**stop, exon_rank=4, exon_total=5, exon_3p_nt=50) == ["PVS1"]
    assert codes(**stop, exon_rank=3, exon_total=5, exon_3p_nt=10) == ["PVS1"]


def test_pvs1_nmd_reads_the_new_stop_of_a_frameshift():
    fs = {"consequences": ["frameshift_variant"], "gnomad_loeuf": 0.3, "gene_plp_lof": 2, **NOT_RARE}
    # Variant 2 exons before the last, its new stop in the last exon: escapes NMD.
    assert codes(**fs, exon_rank=3, exon_total=5, ptc_exons_from_end=0) == ["PVS1_Moderate"]
    # Variant in the last exon by rank, but the placed stop says otherwise: the stop wins.
    assert codes(**fs, exon_rank=5, exon_total=5, ptc_exons_from_end=2) == ["PVS1"]
    assert codes(**fs, ptc_exons_from_end=1, ptc_3p_nt=20) == ["PVS1_Moderate"]


def test_pvs1_frame_shifting_splice_site_in_the_last_exons_escapes_nmd():
    gene = {"gnomad_loeuf": 0.3, "gene_plp_lof": 2, **NOT_RARE}
    splice = {"consequences": ["splice_donor_variant"], "splice_frameshift": True, **gene}
    assert codes(**splice, splice_exons_from_end=3) == ["PVS1"]
    assert codes(**splice, splice_exons_from_end=1) == ["PVS1_Moderate"]


def test_pvs1_strength_by_consequence():
    gene = {"gnomad_loeuf": 0.3, "gene_plp_lof": 2, **NOT_RARE}
    assert codes(consequences=["splice_donor_variant"], exon_rank=5, exon_total=5, **gene) == ["PVS1_Strong"]
    assert codes(consequences=["splice_acceptor_variant"], **gene) == ["PVS1_Strong"]
    assert codes(consequences=["splice_acceptor_variant"], splice_frameshift=False, **gene) == ["PVS1_Strong"]
    assert codes(consequences=["splice_acceptor_variant"], splice_frameshift=True, **gene) == ["PVS1"]
    assert codes(consequences=["start_lost"], **gene) == ["PVS1_Moderate"]
    # A frameshift that also hits the start codon is graded as a frameshift.
    assert codes(consequences=["frameshift_variant", "start_lost"], exon_rank=1, exon_total=5, **gene) == ["PVS1"]


def test_pm4_in_frame_indel():
    assert codes(consequences=["inframe_deletion"], **NOT_RARE) == ["PM4"]


def test_in_frame_indel_in_a_repeat_is_bp3_not_pm4():
    assert codes(consequences=["inframe_insertion"], in_repeat=True, **NOT_RARE) == ["BP3"]
    # A stop_lost keeps PM4 inside a repeat.
    assert codes(consequences=["stop_lost"], in_repeat=True, **NOT_RARE) == ["PM4"]
    # A repeat with a function keeps PM4: a polyalanine gene, or another ClinVar P/LP in-frame indel there.
    assert codes(consequences=["inframe_insertion"], in_repeat=True, symbol="PHOX2B", **NOT_RARE) == ["PM4"]
    assert codes(consequences=["inframe_insertion"], in_repeat=True, repeat_plp_indel=True, **NOT_RARE) == ["PM4"]


def test_expert_clinvar_plp_skips_bs1_and_bs2():
    common = {"gnomad_af": 0.02, "omim_inheritance": ["AR"], "gnomad_hom": 50, **COMMON}
    assert codes(**common, clinvar_plp_stars=1) == ["BS1", "BS2"]
    assert codes(**common, clinvar_plp_stars=2) == []


def test_bs2_gnomad_or_local_homozygotes_in_omim_gene():
    assert codes(omim_inheritance=["AR"], gnomad_hom=50, **NOT_RARE) == ["BS2"]
    assert codes(omim_inheritance=["AR"], gnomad_hom=49, **NOT_RARE) == ["BS2_Supporting"]
    assert codes(omim_inheritance=["AR"], local_hom_not_affected=2, **NOT_RARE) == ["BS2_Supporting"]
    assert codes(gnomad_hom=50, **NOT_RARE) == []
    assert codes(gnomad_hom=5, **NOT_RARE) == []  # no OMIM inheritance


@pytest.mark.parametrize(
    ("points", "code"), [(0.25, None), (0.5, "PM6_Supporting"), (1, "PM6"), (2, "PM6_Strong"), (4, "PM6_VeryStrong")]
)
def test_pm6_svi_points_from_assumed_de_novo(points, code):
    assert codes(denovo_assumed=1, denovo_assumed_points=points, **NOT_RARE) == ([code] if code else [])


@pytest.mark.parametrize(
    ("points", "code"),
    [(0.5, "PS2_Supporting"), (1, "PS2_Moderate"), (2, "PS2"), (3.5, "PS2"), (4, "PS2_VeryStrong")],
)
def test_ps2_svi_points_from_confirmed_de_novo(points, code):
    assert codes(denovo_confirmed=1, denovo_confirmed_points=points, **NOT_RARE) == [code]


def test_ps2_strength_follows_the_points_not_the_probands():
    # Three probands, 2 + 0.5 + 1: Strong, where three probands at 1 point would be VeryStrong.
    mixed = run(denovo_confirmed=3, denovo_confirmed_points=3.5, **NOT_RARE).acmg_audit.criteria.PS2
    assert (mixed.code, mixed.value, [d.value for d in mixed.details]) == ("PS2", 3.5, [3.0])


def test_common_variant_called_de_novo_gets_no_ps2_or_pm6():
    for kind in ("confirmed", "assumed"):
        de_novo = {f"denovo_{kind}": 1, f"denovo_{kind}_points": 2}
        assert codes(**de_novo, gnomad_af=0.02, **COMMON) == ["BS1"]
        assert codes(**de_novo, gnomad_af=0.06, **COMMON) == ["BA1"]


def test_de_novo_points_sql_follows_the_ruleset_table():
    assert de_novo_points(RULESET, "confirmed") == (
        "CASE WHEN coalesce(n_terms, 0) = 0 THEN 1.0 WHEN pp4 >= 3 AND n_terms >= 0 THEN 2.0"
        " WHEN pp4 >= 1 AND n_terms >= 0 THEN 1.0 WHEN pp4 >= 0 AND n_terms >= 3 THEN 0.5"
        " WHEN pp4 >= 0 AND n_terms >= 0 THEN 1.0 END"
    )
    assert "THEN 0.5 END" in de_novo_points(RULESET, "assumed")


def test_de_novo_phenotype_table_must_decrease_down_to_zero():
    for bounds in ([3, 1], [1, 3, 0], [3, 3, 0], []):
        table = [{"min_pp4": b, "confirmed": 1, "assumed": 1} for b in bounds]
        de_novo = {**RULESET.de_novo.model_dump(), "phenotype": table}
        with pytest.raises(ValidationError):
            Ruleset.model_validate({**RULESET.model_dump(), "de_novo": de_novo})


def test_pm3_svi_points_from_comphet_partners():
    assert codes(comphet_p_trans=1, **NOT_RARE) == ["PM3"]  # 1 point
    assert codes(comphet_lp_unphased=1, **NOT_RARE) == []  # 0.25 point
    assert codes(comphet_lp_unphased=2, **NOT_RARE) == ["PM3_Supporting"]  # 0.5 point


COHORT = {"affected_total": 700, "not_affected_total": 1000}


def test_ps4_enriched_in_affected():
    assert codes(affected_carriers=6, **COHORT) == ["PM2", "PS4"]
    assert codes(affected_carriers=5, **COHORT) == ["PM2"]  # OR 16 but CI reaches 1
    assert codes(affected_carriers=6, **COHORT, **NOT_RARE) == []


def test_ps4_not_for_a_lab_artefact_in_both_groups():
    assert codes(affected_carriers=30, not_affected_carriers=40, **COHORT) == ["PM2"]


def test_pp1_meioses():
    assert codes(affected_carrier_parents=2, **NOT_RARE) == []
    assert codes(affected_carrier_parents=3, **NOT_RARE) == ["PP1"]
    assert codes(affected_carrier_parents=5, **NOT_RARE) == ["PP1_Moderate"]


def test_bs4_affected_noncarrier_parent_in_dominant_only_gene():
    result = run(omim_inheritance=["AD"], affected_noncarrier_parents=1, **NOT_RARE)
    assert (result.acmg_criteria, result.acmg_points) == (["BS4"], -4)
    assert codes(omim_inheritance=["AD", "AR"], affected_noncarrier_parents=1, **NOT_RARE) == []
    assert codes(affected_noncarrier_parents=1, **NOT_RARE) == []
    assert codes(omim_inheritance=["AD"], affected_noncarrier_parents=1, affected_carrier_parents=1, **NOT_RARE) == []


def test_bp2_in_dominant_only_gene_cancels_pm3():
    assert codes(omim_inheritance=["AD"], comphet_p_trans=1, **NOT_RARE) == ["BP2"]
    assert codes(omim_inheritance=["AD", "AR"], comphet_p_trans=1, **NOT_RARE) == ["PM3"]


def test_ruleset_rejects_unordered_grades():
    data = RULESET.model_dump(mode="json")
    data["pp1"] = {"Strong": 2, "Moderate": 3, "Supporting": 1}
    with pytest.raises(ValidationError, match="strongest first"):
        Ruleset.model_validate(data)


def test_ruleset_rejects_overlapping_revel_ranges():
    data = RULESET.model_dump(mode="json")
    data["revel"]["bp4"]["Supporting"] = 0.7
    with pytest.raises(ValidationError, match="overlap"):
        Ruleset.model_validate(data)


def test_ruleset_rejects_unordered_frequencies():
    data = RULESET.model_dump(mode="json")
    data["frequency"]["bs1_min_af"] = 0.1
    with pytest.raises(ValidationError, match="pm2_max_af <= pm2_max_af_recessive < bs1_min_af < ba1_min_af"):
        Ruleset.model_validate(data)


def test_pvs1_from_clingen_haploinsufficiency():
    stop = {"consequences": ["stop_gained"], **NOT_RARE}
    assert codes(**stop, clingen_hi_score=3) == ["PVS1"]
    assert codes(**stop, clingen_hi_score=30) == ["PVS1"]
    assert codes(**stop, clingen_hi_score=2) == []
    assert codes(**stop, clingen_hi_score=40, gnomad_loeuf=0.3, gene_plp_lof=2) == []


def test_gene_without_disease_drops_pathogenic_gene_criteria():
    none = {"clingen_no_disease": True, "omim_inheritance": None}
    assert codes(consequences=["stop_gained"], clingen_hi_score=3, **none, **NOT_RARE) == []
    assert codes(**MISSENSE, **HOTSPOT, **none) == []
    assert codes(denovo_confirmed=1, denovo_confirmed_points=1, **none, **NOT_RARE) == []
    # An OMIM phenotype outweighs ClinGen's disputed curations: the criteria stay.
    assert codes(consequences=["stop_gained"], clingen_hi_score=3, clingen_no_disease=True, **NOT_RARE) == ["PVS1"]


def test_de_novo_and_comphet_need_an_omim_gene():
    assert codes(denovo_confirmed=1, denovo_confirmed_points=1, omim_inheritance=None, **NOT_RARE) == []
    assert codes(denovo_assumed=1, denovo_assumed_points=0.5, omim_inheritance=None, **NOT_RARE) == []
    assert codes(comphet_p_trans=1, omim_inheritance=None, **NOT_RARE) == []
    assert codes(denovo_confirmed=1, denovo_confirmed_points=1, **NOT_RARE) == ["PS2_Moderate"]


def test_audit_names_the_branch_that_met_the_criterion():
    assert run(revel_score=0.95, spliceai_ds=0.5, **NOT_RARE).acmg_audit.criteria.PP3.source == "revel"
    assert run(spliceai_ds=0.5, **NOT_RARE).acmg_audit.criteria.PP3.source == "spliceai"
    control = run(**cohort("wgs", 0.0202)).acmg_audit.criteria.BS1
    assert control.source == "cohort" and control.value == pytest.approx(0.0202, abs=1e-4)
    assert run(gnomad_af=0.02, **COMMON).acmg_audit.criteria.BS1.source == "gnomad"
    stop = {"consequences": ["stop_gained"], **NOT_RARE}
    assert run(**stop, clingen_hi_score=3).acmg_audit.criteria.PVS1.source == "clingen_hi"
    assert run(**stop, gnomad_loeuf=0.3, gene_plp_lof=2).acmg_audit.criteria.PVS1.source == "clinvar_lof"


def test_audit_details_hold_every_value_tested():
    ps4 = run(affected_carriers=6, **COHORT).acmg_audit.criteria.PS4
    details = {d.name: d.value for d in ps4.details}
    assert details["affected_carriers"] == 6 and details["not_affected_total"] == 1000
    assert details["ci_lower"] > details["ci_lower_min"]


def test_audit_refs_cite_the_comphet_partner():
    pm3 = run(comphet_p_trans=1, comphet_partner_locus_id=42, **NOT_RARE).acmg_audit.criteria.PM3
    assert pm3.refs == [42]
    assert run(gnomad_af=0.02, **COMMON).acmg_audit.criteria.BS1.refs == []


def test_cancelled_lists_exclusions_and_caps_once():
    lof = run(consequences=["stop_gained"], gnomad_loeuf=0.3, gene_plp_lof=2, spliceai_ds=0.9)
    assert [c.model_dump() for c in lof.acmg_cancelled] == [{"criterion": "PP3", "cancelled_by": "PVS1"}]
    capped = run(**MISSENSE, **HOTSPOT, revel_score=0.95)
    assert [c.model_dump() for c in capped.acmg_cancelled] == [{"criterion": "PM1", "cancelled_by": "PP3"}]
    common = run(denovo_confirmed=1, denovo_confirmed_points=1, gnomad_af=0.06, **COMMON)
    assert [c.model_dump() for c in common.acmg_cancelled] == [
        {"criterion": "BS1", "cancelled_by": "BA1"},
        {"criterion": "PS2", "cancelled_by": "BA1"},
    ]
    assert run(**NOT_RARE).acmg_cancelled == []


@pytest.mark.parametrize(
    ("reference", "ps1", "pm5"), [(2, "PS1", "PM5"), (1, "PS1_Moderate", "PM5_Supporting")]
)
def test_ps1_pm5_strength_from_the_clinvar_reference(reference, ps1, pm5):
    assert codes(**MISSENSE, clinvar_same_aa=reference) == [ps1]
    assert codes(**MISSENSE, clinvar_same_residue=reference) == [pm5]


def test_ps1_pm5_need_a_missense_not_altering_splicing():
    assert codes(**MISSENSE, clinvar_same_aa=2, spliceai_ds=0.5) == ["PP3"]
    assert "PS1" not in codes(consequences=["synonymous_variant"], gnomad_af=0.001, **COMMON, clinvar_same_aa=2)


def test_ps1_cancels_pm5_at_the_same_residue():
    both = run(**MISSENSE, clinvar_same_aa=2, clinvar_same_residue=2)
    assert both.acmg_criteria == ["PS1"]
    assert [c.model_dump() for c in both.acmg_cancelled] == [{"criterion": "PM5", "cancelled_by": "PS1"}]


def test_pp4_enters_the_class_at_supporting():
    missense = {"consequences": ["missense_variant"], "revel_score": 0.8}  # PM2 + PP3_Moderate = 4
    result = run(**missense, phenotype_pp4=4)
    assert (result.acmg_criteria, result.acmg_points, result.acmg_class) == (["PM2", "PP3_Moderate", "PP4"], 5, "VUS")
    assert "PP4" not in codes(**missense, phenotype_pp4=2)  # below class_min_points: priority only


def test_pp4_is_never_the_point_that_reaches_pathogenic():
    # PM2 2 + PS1 4 + PS4 reported 2 + PP3_Supporting 1 = 9
    missense = {"consequences": ["missense_variant"], "revel_score": 0.7, "spliceai_ds": 0.0, "clinvar_same_aa": 2,
                "clinvar_plp_submitters": 2}
    result = run(**missense, phenotype_pp4=3)
    assert (result.acmg_points, result.acmg_class) == (10, "Likely pathogenic")


def test_pp4_dropped_by_benign_prediction_de_novo_and_genes_without_disease():
    assert "PP4" not in codes(revel_score=0.01, consequences=["missense_variant"], phenotype_pp4=4)  # BP4
    assert "PP4" not in codes(denovo_confirmed=1, denovo_confirmed_points=1, phenotype_pp4=4)
    assert "PP4" not in codes(phenotype_pp4=4, omim_inheritance=None)
    assert "PP4" not in codes(phenotype_pp4=4, clingen_no_disease=True, omim_inheritance=None)



def test_ps4_moderate_from_cases_reported_in_clinvar():
    assert codes(clinvar_plp_submitters=2) == ["PM2", "PS4_Moderate"]
    assert codes(clinvar_plp_submitters=1, clinvar_pmids=1) == ["PM2", "PS4_Moderate"]
    assert codes(clinvar_plp_submitters=1) == ["PM2"]
    assert codes(clinvar_plp_submitters=3, **NOT_RARE) == []


@pytest.mark.parametrize(("score", "code"), [
    (0.55, "PP3_Strong"), (0.3, "PP3_Moderate"), (0.13, "PP3"), (0.0, None), (-0.2, "BP4"), (-0.4, "BP4_Moderate"),
])
def test_bayesdel_grades_pp3_and_bp4(score, code):
    # REVEL 0.95 is ignored when BayesDel is the predictor.
    got = codes(BAYESDEL, bayesdel_score=score, revel_score=0.95, gnomad_af=0.001, **COMMON)
    assert got == ([code] if code else [])
