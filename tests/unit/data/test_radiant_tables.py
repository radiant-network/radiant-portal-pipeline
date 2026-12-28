import pytest

from radiant.dags import DAGS_DIR
from radiant.tasks.data.radiant_tables import (
    ICEBERG_OPEN_DATA_CONTRACT_MAPPING,
    ICEBERG_OPEN_DATA_PRE_CONTRACT_MAPPING,
    STARROCKS_RADIANT_BASE_MAPPING,
    STARROCKS_RADIANT_PER_TENANT_MAPPING,
    get_iceberg_open_data_mapping,
    get_open_data_contract_keys,
    get_open_data_legacy_keys,
    get_starrocks_mapping,
)

# Pin RADIANT_TABLES_DATABASE in the conf so the assertions don't depend on the process environment.
# tenant_code is an explicit argument (never inferred from conf).
_SHARED = {"RADIANT_TABLES_DATABASE": "radiant"}


def test_no_tenant_routes_everything_to_shared_database():
    mapping = get_starrocks_mapping(_SHARED)
    # Legacy single-database behaviour: per-tenant tables fall back to the shared database.
    assert mapping["starrocks_germline_snv_occurrence"] == "radiant.germline__snv__occurrence"
    assert mapping["starrocks_snv_variant"] == "radiant.snv__variant"
    assert mapping["starrocks_snv_staging_variant"] == "radiant.snv__staging_variant"


def test_tenant_routes_per_tenant_tables_to_tenant_database():
    mapping = get_starrocks_mapping(_SHARED, tenant_code="chop")
    # Per-tenant tables land in <tenant>_db ...
    assert mapping["starrocks_germline_snv_occurrence"] == "chop_tenant.germline__snv__occurrence"
    assert mapping["starrocks_somatic_snv_occurrence"] == "chop_tenant.somatic__snv__occurrence"
    assert mapping["starrocks_exomiser"] == "chop_tenant.exomiser"
    assert mapping["starrocks_snv_variant"] == "chop_tenant.snv__variant"
    assert mapping["starrocks_snv_variant_partitioned"] == "chop_tenant.snv__variant_partitioned"
    # ... while base tables stay in RADIANT_DATABASE.
    assert mapping["starrocks_snv_staging_variant"] == "radiant.snv__staging_variant"
    assert mapping["starrocks_staging_sequencing_experiment"] == "radiant.staging_sequencing_experiment"
    assert mapping["starrocks_gnomad_joint"] == "radiant.gnomad_joint"


def test_tenant_database_name_uses_template():
    mapping = get_starrocks_mapping({**_SHARED, "RADIANT_TENANT_DB_TEMPLATE": "tenant_{tenant}"}, tenant_code="chop")
    assert mapping["starrocks_germline_snv_occurrence"] == "tenant_chop.germline__snv__occurrence"


def test_per_tenant_and_base_keys_route_consistently():
    mapping = get_starrocks_mapping(_SHARED, tenant_code="chop")
    for key in STARROCKS_RADIANT_PER_TENANT_MAPPING:
        assert mapping[key].startswith("chop_tenant.")
    for key in STARROCKS_RADIANT_BASE_MAPPING:
        assert mapping[key].startswith("radiant.")


def test_every_per_tenant_key_has_a_create_table_template():
    # `prepare_tenants_tables` derives the DDL filename from the mapping key and opens it unguarded, so a
    # key without a matching template fails tenant preparation for the whole DAG run. Catch it here instead.
    init_dir = DAGS_DIR / "sql" / "radiant" / "init"
    for key in STARROCKS_RADIANT_PER_TENANT_MAPPING:
        template = init_dir / f"{key.removeprefix('starrocks_')}_create_table.sql"
        assert template.is_file(), f"[{key}] has no create-table template at {template}"


# --- OpenDataLake open-data tables (design/SJRA-1811-opendatalake-integration.md)
# Pin every open-data key so the assertions don't depend on the process environment.
_OPEN_DATA = {
    "RADIANT_ICEBERG_CATALOG": "radiant_iceberg_catalog",
    "RADIANT_ICEBERG_NAMESPACE": "radiant",
    "RADIANT_OPEN_DATA_CATALOG": "odl_catalog",
    "RADIANT_OPEN_DATA_DATABASE": "opendatalake_qa",
    "RADIANT_OPEN_DATA_REF": "latest",
    # The default is `*` (every source held back); a migrated environment opts in with an empty list.
    "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "",
}

_LEGACY = "radiant_iceberg_catalog.radiant"


def test_contract_tables_resolve_to_the_open_data_catalog_pinned_to_the_ref():
    mapping = get_iceberg_open_data_mapping(_OPEN_DATA)
    assert mapping["iceberg_clinvar"] == ("odl_catalog.opendatalake_qa.clinvar_v1 VERSION AS OF 'latest'")
    assert mapping["iceberg_gnomad_joint"] == ("odl_catalog.opendatalake_qa.gnomad_joint_v1 VERSION AS OF 'latest'")


def test_ensembl_is_gated_like_every_other_contract_source():
    """The two ensembl tables were the last sources with no OpenDataLake contract and used to be pinned
    to the Radiant catalog whatever the gate said. Now they follow `RADIANT_OPEN_DATA_USE_LEGACY_TABLES`
    like the rest: opted in they read the contract table on the ref, held back they read the
    pre-contract table with no ref."""
    mapping = get_iceberg_open_data_mapping(_OPEN_DATA)
    assert mapping["iceberg_ensembl_gene"] == "odl_catalog.opendatalake_qa.ensembl_gene_v1 VERSION AS OF 'latest'"
    assert mapping["iceberg_ensembl_exon_by_gene"] == (
        "odl_catalog.opendatalake_qa.ensembl_exon_by_gene_v1 VERSION AS OF 'latest'"
    )
    assert mapping["iceberg_ensembl_exon_by_gene_is_contract"] == "true"

    held_back = get_iceberg_open_data_mapping(
        {**_OPEN_DATA, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "ensembl_gene,ensembl_exon_by_gene"}
    )
    assert held_back["iceberg_ensembl_gene"] == f"{_LEGACY}.ensembl_gene"
    assert held_back["iceberg_ensembl_exon_by_gene"] == f"{_LEGACY}.ensembl_exon_by_gene"
    assert held_back["iceberg_ensembl_exon_by_gene_is_contract"] == ""
    assert held_back["iceberg_clinvar_is_contract"] == "true"


def test_an_empty_ref_is_refused():
    """An unpinned read is not "the current version": OpenDataLake leaves `main` empty, so it is zero
    rows on every contract source at once, and the INSERT OVERWRITE downstream would empty the
    StarRocks target. Failing to build the mapping is the loud version of that."""
    with pytest.raises(ValueError, match="RADIANT_OPEN_DATA_REF is empty"):
        get_iceberg_open_data_mapping({**_OPEN_DATA, "RADIANT_OPEN_DATA_REF": ""})


def test_an_empty_ref_is_harmless_when_nothing_reads_opendatalake():
    # Held-back sources resolve through the Radiant catalog, which does publish on `main` -- so an
    # unconfigured environment (the `*` default) is not tripped by a ref it never uses.
    mapping = get_iceberg_open_data_mapping(
        {**_OPEN_DATA, "RADIANT_OPEN_DATA_REF": "", "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "*"}
    )
    assert mapping["iceberg_clinvar"] == f"{_LEGACY}.clinvar"


def test_a_dataset_version_can_be_pinned_instead_of_latest():
    mapping = get_iceberg_open_data_mapping({**_OPEN_DATA, "RADIANT_OPEN_DATA_REF": "20260715"})
    assert mapping["iceberg_clinvar"] == ("odl_catalog.opendatalake_qa.clinvar_v1 VERSION AS OF '20260715'")


def test_every_contract_table_carries_the_major_suffix():
    # The table name is `{table_prefix}_v{MAJOR}`: a missing suffix would silently read another table.
    for key, table in ICEBERG_OPEN_DATA_CONTRACT_MAPPING.items():
        assert table.split("_")[-1].startswith("v"), f"[{key}] {table} has no v{{MAJOR}} suffix"


_SUBSET = {
    **_OPEN_DATA,
    # Everything except the seven small sources the sandbox can hold is held back.
    "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": (
        "1000_genomes,clinvar_rcv,dbnsfp,gnomad_constraint,gnomad_joint,"
        "gnomad_sv,mondo,omim,orphanet,spliceai,topmed_bravo"
    ),
}


def test_an_unconfigured_environment_reads_nothing_from_opendatalake():
    """Deploying the wheel must not perform the cutover on its own: with the variable unset, every
    source still resolves to the pre-contract Radiant table it resolved to before this feature."""
    unset = {key: value for key, value in _OPEN_DATA.items() if key != "RADIANT_OPEN_DATA_USE_LEGACY_TABLES"}
    assert get_open_data_legacy_keys(unset) == set(ICEBERG_OPEN_DATA_CONTRACT_MAPPING)
    assert get_open_data_contract_keys(unset) == set()
    assert get_iceberg_open_data_mapping(unset)["iceberg_clinvar"] == f"{_LEGACY}.clinvar"


def test_opendatalake_is_opted_into_with_an_empty_list():
    # The target state, and an explicit config change rather than a default.
    assert get_open_data_legacy_keys(_OPEN_DATA) == set()
    assert get_open_data_contract_keys(_OPEN_DATA) == set(ICEBERG_OPEN_DATA_CONTRACT_MAPPING)


def test_the_all_legacy_sentinel_is_whole_value_only():
    # `*` alongside real names is a typo, not "all": it has to be rejected like any unknown source.
    with pytest.raises(ValueError, match=r"unknown sources.*\*"):
        get_open_data_legacy_keys({**_OPEN_DATA, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "*,clinvar"})


def test_named_sources_are_held_back_and_the_rest_still_come_from_opendatalake():
    assert get_open_data_contract_keys(_SUBSET) == {
        "iceberg_clingen_dosage_gene",
        "iceberg_clingen_dosage_region",
        "iceberg_clingen_gene_validity",
        "iceberg_clingen_variant_classification",
        "iceberg_clinvar",
        "iceberg_dbsnp",
        "iceberg_ddd_gene_set",
        "iceberg_ensembl_exon_by_gene",
        "iceberg_ensembl_gene",
        "iceberg_ensembl_transcript",
        "iceberg_hgnc",
        "iceberg_hgnc_withdrawn",
        "iceberg_hgnc_xref",
        "iceberg_hpo_gene_set",
        "iceberg_hpo_term",
        "iceberg_mane",
        "iceberg_ucsc_simple_repeat",
    }


def test_either_vocabulary_names_a_source():
    """`mondo` is the OpenDataLake prefix, `mondo_term` the pre-contract table. Both should work --
    which one comes to mind depends on which side you are thinking about."""
    by_prefix = get_open_data_legacy_keys({**_OPEN_DATA, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "mondo,hpo_genes"})
    by_table = get_open_data_legacy_keys(
        {**_OPEN_DATA, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "mondo_term,hpo_gene_set"}
    )
    assert by_prefix == by_table == {"iceberg_mondo_term", "iceberg_hpo_gene_set"}


def test_held_back_sources_read_their_pre_contract_table():
    mapping = get_iceberg_open_data_mapping(_SUBSET)
    # Not held back -> OpenDataLake, pinned to the ref.
    assert mapping["iceberg_clinvar"] == "odl_catalog.opendatalake_qa.clinvar_v1 VERSION AS OF 'latest'"
    # Held back -> the Radiant catalog, under the pre-contract name, and no ref: that catalog
    # publishes on `main`, not on tags.
    assert mapping["iceberg_gnomad_joint"] == "radiant_iceberg_catalog.radiant.gnomad_genomes_v3"
    assert mapping["iceberg_spliceai"] == "radiant_iceberg_catalog.radiant.spliceai_enriched"
    assert "VERSION AS OF" not in mapping["iceberg_dbnsfp"]


def test_only_sources_whose_reader_skips_when_held_back_have_no_pre_contract_name():
    """A contract table with no pre-contract name resolves to no relation at all when held back --
    right for `clinvar_rcv` (broker-loaded, never in the Radiant catalog) and for the two sources of
    `gene_reference_transcript`, the three HGNC sources of `hgnc_gene_lookup`, the four ClinGen sources and
    simpleRepeat (each build skips when one is held back), a silent hole for any other source, whose statement would
    then render against an empty string."""
    missing = set(ICEBERG_OPEN_DATA_CONTRACT_MAPPING) - set(ICEBERG_OPEN_DATA_PRE_CONTRACT_MAPPING)
    assert missing == {
        "iceberg_clingen_dosage_gene",
        "iceberg_clingen_dosage_region",
        "iceberg_clingen_gene_validity",
        "iceberg_clingen_variant_classification",
        "iceberg_clinvar_rcv",
        "iceberg_ensembl_transcript",
        "iceberg_hgnc",
        "iceberg_hgnc_withdrawn",
        "iceberg_hgnc_xref",
        "iceberg_mane",
        "iceberg_ucsc_simple_repeat",
    }


def test_a_held_back_clinvar_rcv_resolves_to_nothing_at_all():
    held_back = get_iceberg_open_data_mapping(_SUBSET)
    assert "iceberg_clinvar_rcv" not in held_back
    assert held_back["iceberg_clinvar_rcv_is_contract"] == ""

    on_contract = get_iceberg_open_data_mapping(_OPEN_DATA)
    assert on_contract["iceberg_clinvar_rcv"] == "odl_catalog.opendatalake_qa.clinvar_rcv_v1 VERSION AS OF 'latest'"
    assert on_contract["iceberg_clinvar_rcv_is_contract"] == "true"


def test_an_unknown_source_name_is_rejected_rather_than_ignored():
    # Ignoring a typo would leave that source on OpenDataLake when the operator meant to hold it back.
    with pytest.raises(ValueError, match="unknown sources.*gnomad_joint_v1"):
        get_open_data_legacy_keys({**_OPEN_DATA, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "clinvar,gnomad_joint_v1"})


def test_each_hgnc_source_is_held_back_under_its_own_name():
    """`hgnc` must not hold back its two neighbours: the three are separate contract tables."""
    keys = {"hgnc": "iceberg_hgnc", "hgnc_withdrawn": "iceberg_hgnc_withdrawn", "hgnc_xref": "iceberg_hgnc_xref"}
    for name, key in keys.items():
        held_back = get_iceberg_open_data_mapping({**_OPEN_DATA, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": name})
        assert key not in held_back
        assert held_back[f"{key}_is_contract"] == ""
        for other in set(keys.values()) - {key}:
            assert other in held_back
            assert held_back[f"{other}_is_contract"] == "true"

    on_contract = get_iceberg_open_data_mapping(_OPEN_DATA)
    assert on_contract["iceberg_hgnc"] == "odl_catalog.opendatalake_qa.hgnc_v1 VERSION AS OF 'latest'"
    assert on_contract["iceberg_hgnc_withdrawn"] == (
        "odl_catalog.opendatalake_qa.hgnc_withdrawn_v1 VERSION AS OF 'latest'"
    )
    assert on_contract["iceberg_hgnc_xref"] == "odl_catalog.opendatalake_qa.hgnc_xref_v1 VERSION AS OF 'latest'"


def test_a_per_source_flag_is_exposed_to_the_sql_context():
    # Three statements branch on it: gnomad, hpo_gene_panel and clinvar differ by more than a name.
    mapping = get_iceberg_open_data_mapping(_SUBSET)
    assert mapping["iceberg_clinvar_is_contract"] == "true"
    assert mapping["iceberg_gnomad_joint_is_contract"] == ""
    # Every value must stay a string: callers like `init-qa-clinical-data.py` run `value.replace(...)`
    # over the whole mapping.
    assert all(isinstance(value, str) for value in mapping.values())
