from pathlib import Path

import pytest

import radiant
from radiant.dags import NAMESPACE

_OPEN_DATA_SQL = Path(radiant.__file__).parent / "dags" / "sql" / "open_data"

# The ClinVar RCV summary task group; its members are addressed as `<group>.<task_id>`.
_RCV = "clinvar_rcv_summary"


def test_dag_is_importable(dag_bag):
    assert f"{NAMESPACE}-import-open-data" in dag_bag.dags
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert dag is not None


def test_dag_has_correct_number_of_tasks(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    variant_group_ids = ["1000_genomes", "clinvar", "dbnsfp", "dbsnp", "gnomad", "spliceai", "topmed_bravo"]
    gene_group_ids = [
        "gnomad_constraint",
        "omim_gene_panel",
        "hpo_gene_panel",
        "orphanet_gene_panel",
        "ensembl_gene",
        "ensembl_exon_by_gene",
        "ddd_gene_panel",
        "mondo_term",
        "hpo_term",
    ]
    # start + the metadata-refresh pair + the snapshot gate + the ledger write's 3 + the RCV
    # group's 4 + cytoband's load + the COSMIC gene-set group's 2 + the COSMIC mutation-set
    # group's 3 + cytoband's own short-circuit gate + the IGV tracks group's 2 + the reference
    # transcript build + the HGNC gene lookup build + the COSMIC panel rebuild that follows the lookup
    # + the two ClinGen dosage inserts + the simpleRepeat insert + the two ClinGen curation inserts
    assert len(dag.tasks) == 28 + len(gene_group_ids) + len(variant_group_ids) * 2


def test_metadata_cache_is_refreshed_before_any_source_is_read(dag_bag):
    """`latest` is a tag OpenDataLake moves on each publish, and StarRocks caches external-catalog
    metadata -- so a stale cache makes the refresh re-import the previous release (SJRA-1811 §4, P1)."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    refresh = dag.get_task("refresh_iceberg_tables")
    assert refresh.upstream_task_ids == {"get_tables_to_refresh"}
    # Gates the whole chain: nothing reads a source before the refresh, and the snapshot gate sits
    # between the two so its `$refs` read is not answered from metadata this run has superseded.
    assert refresh.downstream_task_ids == {"compute_import_gates"}
    assert dag.get_task("compute_import_gates").downstream_task_ids == {"insert_hgnc_gene_lookup"}
    assert dag.get_task("start").downstream_task_ids == {"get_tables_to_refresh"}


def test_file_driven_loads_are_gated_on_their_params(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert dag.get_task(f"{_RCV}.has_raw_filepaths").downstream_task_ids == {f"{_RCV}.load_raw_from_files"}
    assert dag.get_task("has_cytoband_filepath").downstream_task_ids == {"load_cytoband"}
    assert dag.get_task("cosmic_gene_set.has_cosmic_gene_set_filepath").downstream_task_ids == {
        "cosmic_gene_set.trigger_import_cosmic_gene_set"
    }
    # Separate branches: cytoband is not downstream of the RCV chain any more.
    assert "load_cytoband" not in dag.get_task(f"{_RCV}.insert_summary").downstream_task_ids
    # Every file-driven branch hangs off the end of the source chain, independently of the others.
    last_source = dag.get_task("insert_clingen_variant_classification")
    for head in (
        f"{_RCV}.insert_raw_from_open_data",
        "has_cytoband_filepath",
        "cosmic_gene_set.has_cosmic_gene_set_filepath",
        "cosmic_mutation_set.has_cosmic_mutation_set_filepath",
        "igv_tracks.should_import_igv_tracks",
    ):
        assert head in last_source.downstream_task_ids


@pytest.mark.parametrize(
    ("task_id", "param"),
    [
        (f"{_RCV}.has_raw_filepaths", "raw_rcv_filepaths"),
        ("has_cytoband_filepath", "cytoband_filepath"),
        ("cosmic_gene_set.has_cosmic_gene_set_filepath", "cosmic_gene_set_filepath"),
        ("cosmic_mutation_set.has_cosmic_mutation_set_filepath", "cosmic_mutation_set_filepath"),
    ],
)
def test_file_driven_gates_read_params_from_the_run_context(dag_bag, task_id, param):
    gate = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task(task_id)
    assert gate.op_args == (), "params must not be passed positionally"

    def decide(params):
        return gate.python_callable(**gate.determine_kwargs({"params": params}))

    assert decide({param: ["s3://bucket/file.tsv"]}) is True
    assert decide({}) is False
    assert decide({param: None}) is False


def test_cosmic_is_handed_off_to_its_own_dag(dag_bag):
    """COSMIC has no OpenDataLake contract and is no longer an Iceberg source: the census TSV is loaded
    by radiant-import-cosmic-gene-set, which this DAG triggers with the filepath it was given."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    # The census is never loaded here. The panel rebuild that follows the HGNC lookup reads the table already
    # loaded: it is covered by test_the_cosmic_panel_is_refreshed_with_the_lookup.
    assert "load_cosmic_gene_set" not in {t.task_id for t in dag.tasks}
    # Self-contained group: the gate and the trigger are its only tasks.
    assert {t.task_id for t in dag.task_group.get_child_by_label("cosmic_gene_set")} == {
        "cosmic_gene_set.has_cosmic_gene_set_filepath",
        "cosmic_gene_set.trigger_import_cosmic_gene_set",
    }
    trigger = dag.get_task("cosmic_gene_set.trigger_import_cosmic_gene_set")
    assert trigger.trigger_dag_id == f"{NAMESPACE}-import-cosmic-gene-set"
    assert trigger.conf == {"cosmic_gene_set_filepath": "{{ params.cosmic_gene_set_filepath }}"}
    assert trigger.wait_for_completion is True
    assert dag.params["cosmic_gene_set_filepath"] is None


def test_cosmic_mutation_set_is_handed_off_to_its_own_dag(dag_bag):
    """The Mutation Census needs a bcftools normalization pod before its load, which only
    radiant-import-cosmic-mutation-set knows how to run; this DAG just gates and triggers it."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert {t.task_id for t in dag.task_group.get_child_by_label("cosmic_mutation_set")} == {
        "cosmic_mutation_set.has_cosmic_mutation_set_filepath",
        "cosmic_mutation_set.cosmic_mutation_set_conf",
        "cosmic_mutation_set.trigger_import_cosmic_mutation_set",
    }
    assert dag.get_task("cosmic_mutation_set.has_cosmic_mutation_set_filepath").downstream_task_ids == {
        "cosmic_mutation_set.cosmic_mutation_set_conf"
    }
    trigger = dag.get_task("cosmic_mutation_set.trigger_import_cosmic_mutation_set")
    assert trigger.trigger_dag_id == f"{NAMESPACE}-import-cosmic-mutation-set"
    assert trigger.conf == "{{ ti.xcom_pull(task_ids='cosmic_mutation_set.cosmic_mutation_set_conf') }}"
    assert trigger.wait_for_completion is True
    assert dag.params["cosmic_mutation_set_filepath"] is None
    assert dag.params["reference_fasta_filepath"] is None

    conf = dag.get_task("cosmic_mutation_set.cosmic_mutation_set_conf").python_callable
    # The FASTA is only forwarded when given, so the triggered DAG's env-var default still applies.
    assert conf(params={"cosmic_mutation_set_filepath": "s3://b/cmc.tsv.gz", "reference_fasta_filepath": None}) == {
        "cosmic_mutation_set_filepath": "s3://b/cmc.tsv.gz"
    }
    assert conf(
        params={"cosmic_mutation_set_filepath": "s3://b/cmc.tsv.gz", "reference_fasta_filepath": "s3://r/f.fa"}
    ) == {
        "cosmic_mutation_set_filepath": "s3://b/cmc.tsv.gz",
        "reference_fasta_filepath": "s3://r/f.fa",
    }


def test_igv_tracks_are_handed_off_to_their_own_dag_only_when_asked(dag_bag):
    """Off by default: reannotate_open_data triggers this DAG and must not rebuild the files each time."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert {t.task_id for t in dag.task_group.get_child_by_label("igv_tracks")} == {
        "igv_tracks.should_import_igv_tracks",
        "igv_tracks.trigger_import_igv_tracks",
    }
    assert dag.get_task("igv_tracks.should_import_igv_tracks").downstream_task_ids == {
        "igv_tracks.trigger_import_igv_tracks"
    }
    trigger = dag.get_task("igv_tracks.trigger_import_igv_tracks")
    assert trigger.trigger_dag_id == f"{NAMESPACE}-import-igv-tracks"
    # No conf: the triggered DAG's own prefix default applies.
    assert trigger.conf is None
    assert trigger.wait_for_completion is True
    assert dag.params["import_igv_tracks"] is False

    gate = dag.get_task("igv_tracks.should_import_igv_tracks")

    def decide(params):
        return gate.python_callable(**gate.determine_kwargs({"params": params}))

    assert decide({"import_igv_tracks": True}) is True
    assert decide({"import_igv_tracks": False}) is False
    assert decide({}) is False


def test_dag_has_all_group_tasks(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    task_ids = [task.task_id for task in dag.tasks]
    group_ids = ["1000_genomes", "clinvar", "dbnsfp", "dbsnp", "gnomad", "spliceai", "topmed_bravo"]
    for group in group_ids:
        assert f"insert_hashes_{group}" in task_ids
        assert f"insert_{group}" in task_ids

    assert "insert_gnomad_constraint" in task_ids
    assert "insert_omim_gene_panel" in task_ids


def test_the_raw_rcv_table_is_loaded_from_opendatalake_when_the_source_is_not_held_back(dag_bag):
    """`clinvar_rcv` has no pre-contract Iceberg table, so the catalog half of the skip is on the
    contract flag alone -- `skip_legacy`'s `params.skip_legacy_tables and ...` would re-run a source
    that cannot be read on a full import too. The snapshot half is the same as every other group's."""
    from radiant.dags.import_open_data import skip_unchanged

    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task(f"{_RCV}.insert_raw_from_open_data")
    assert "params.skip_legacy_tables" not in task.skip_if
    assert skip_unchanged("clinvar_rcv") in task.skip_if

    # Held back: skipped whatever the gates say, because there is nothing to read.
    assert _render_skip_if(task.skip_if, held_back="clinvar_rcv", gates={"iceberg_clinvar_rcv": True}) is True
    # On contract and unchanged: skipped. On contract and moved: imported.
    assert _render_skip_if(task.skip_if, gates={"iceberg_clinvar_rcv": False}) is True
    assert _render_skip_if(task.skip_if, gates={"iceberg_clinvar_rcv": True}) is False


def test_the_reference_transcript_is_built_only_when_both_sources_are_read_from_opendatalake(dag_bag):
    """Neither source has a pre-contract table: held back, either one leaves the build nothing to read."""
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_gene_reference_transcript")
    both_moved = {"iceberg_ensembl_transcript": True, "iceberg_mane": True}

    assert _render_skip_if(task.skip_if, held_back="ensembl_transcript", gates=both_moved) is True
    assert _render_skip_if(task.skip_if, held_back="mane", gates=both_moved) is True
    assert _render_skip_if(task.skip_if, held_back="*", gates=both_moved, force_import=True) is True


@pytest.mark.parametrize(
    ("gates", "force_import", "skipped"),
    [
        ({"iceberg_ensembl_transcript": False, "iceberg_mane": False}, False, True),
        ({"iceberg_ensembl_transcript": True, "iceberg_mane": False}, False, False),
        ({"iceberg_ensembl_transcript": False, "iceberg_mane": True}, False, False),
        ({"iceberg_ensembl_transcript": False, "iceberg_mane": False}, True, False),
    ],
)
def test_the_reference_transcript_is_rebuilt_when_either_source_moves(dag_bag, gates, force_import, skipped):
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_gene_reference_transcript")
    assert _render_skip_if(task.skip_if, gates=gates, force_import=force_import) is skipped


_HGNC_KEYS = ("iceberg_hgnc", "iceberg_hgnc_withdrawn", "iceberg_hgnc_xref")
_HGNC_SOURCES = ("hgnc", "hgnc_withdrawn", "hgnc_xref")


def test_the_hgnc_lookup_is_the_first_serial_insert(dag_bag):
    """One StarRocks INSERT at a time: the build is a link of the chain, never a branch, and not one of
    the single-source groups (a test requires each of those to read exactly one Iceberg key). First, because
    the inserts that fill an `hgnc_id` read it."""
    from radiant.dags.import_open_data import gene_group_ids

    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert "hgnc_gene_lookup" not in gene_group_ids
    task = dag.get_task("insert_hgnc_gene_lookup")
    assert task.upstream_task_ids == {"compute_import_gates"}
    assert task.downstream_task_ids == {"insert_hashes_1000_genomes"}
    assert task.trigger_rule == "none_failed"


def test_every_insert_that_reads_the_lookup_is_declared_and_runs_after_it(dag_bag):
    """A reader missing from `hgnc_reader_group_ids` would keep the ids of an older HGNC release."""
    from radiant.dags.import_open_data import gene_group_ids, hgnc_reader_group_ids, variant_group_ids

    readers = {
        group
        for group in (*variant_group_ids, *gene_group_ids)
        if "starrocks_hgnc_gene_lookup" in (_OPEN_DATA_SQL / f"{group}_insert.sql").read_text()
    }
    assert readers == hgnc_reader_group_ids

    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    lookup = dag.get_task("insert_hgnc_gene_lookup")
    for group in readers:
        assert f"insert_{group}" in lookup.get_flat_relative_ids(upstream=False)


@pytest.mark.parametrize("group", ["omim_gene_panel", "spliceai", "clinvar", "ensembl_gene"])
def test_a_reader_of_the_lookup_is_rebuilt_when_the_lookup_is(dag_bag, group):
    from radiant.dags.import_open_data import source_keys

    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task(f"insert_{group}")
    own = source_keys.get(group, f"iceberg_{group}")
    still = {own: False} | dict.fromkeys(_HGNC_KEYS, False)

    # Nothing moved: skipped. Its own source moved, or one HGNC source did: rebuilt.
    assert _render_skip_if(task.skip_if, gates=still) is True
    assert _render_skip_if(task.skip_if, gates=still | {own: True}) is False
    assert _render_skip_if(task.skip_if, gates=still | {"iceberg_hgnc_xref": True}) is False


def test_a_held_back_hgnc_source_does_not_rebuild_the_readers_on_every_run(dag_bag):
    """Held back, the lookup is not rebuilt: a reader then follows its own source only. `skip_unchanged` alone
    reads a held-back source as moved, which would reload SpliceAI on each run."""
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_spliceai")
    gates = {"iceberg_spliceai": False} | dict.fromkeys(_HGNC_KEYS, True)

    assert _render_skip_if(task.skip_if, held_back="hgnc", gates=gates) is True
    assert _render_skip_if(task.skip_if, held_back="hgnc", gates=gates | {"iceberg_spliceai": True}) is False


def test_a_group_that_does_not_read_the_lookup_ignores_hgnc(dag_bag):
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_dbnsfp")
    gates = {"iceberg_dbnsfp": False} | dict.fromkeys(_HGNC_KEYS, True)
    assert _render_skip_if(task.skip_if, gates=gates) is True


def test_the_cosmic_panel_is_refreshed_with_the_lookup(dag_bag):
    """COSMIC is loaded from a file by its own DAG: this keeps the hgnc_id of its panel on the HGNC release."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    task = dag.get_task("insert_cosmic_gene_panel")
    assert "mapping.starrocks_cosmic_gene_panel" in task.sql
    assert task.upstream_task_ids == {"insert_gene_reference_transcript"}
    assert task.skip_if == dag.get_task("insert_hgnc_gene_lookup").skip_if


@pytest.mark.parametrize("held_back", _HGNC_SOURCES)
def test_the_hgnc_lookup_is_built_only_when_the_three_sources_are_read_from_opendatalake(dag_bag, held_back):
    """None of the three has a pre-contract table: held back, any one leaves the build nothing to read."""
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_hgnc_gene_lookup")
    all_moved = dict.fromkeys(_HGNC_KEYS, True)

    assert _render_skip_if(task.skip_if, held_back=held_back, gates=all_moved) is True
    assert _render_skip_if(task.skip_if, held_back="*", gates=all_moved, force_import=True) is True


@pytest.mark.parametrize(
    ("moved", "force_import", "skipped"),
    [
        ((), False, True),
        (("iceberg_hgnc",), False, False),
        (("iceberg_hgnc_withdrawn",), False, False),
        (("iceberg_hgnc_xref",), False, False),
        ((), True, False),
    ],
)
def test_the_hgnc_lookup_is_rebuilt_when_any_source_moves(dag_bag, moved, force_import, skipped):
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_hgnc_gene_lookup")
    gates = {key: key in moved for key in _HGNC_KEYS}
    assert _render_skip_if(task.skip_if, gates=gates, force_import=force_import) is skipped


def test_the_hgnc_sources_are_recorded_in_the_ledger():
    """The gate compares each source's snapshot with its `open_data_release` row: a source with no row
    counts as moved, so the lookup would be rebuilt on every run."""
    from radiant.tasks.data.open_data import build_open_data_release_rows

    conf = {"RADIANT_OPEN_DATA_USE_LEGACY_TABLES": ""}
    refs = {key: {"snapshot": 11, "dataset_version": "2026-12-04"} for key in _HGNC_KEYS}
    rows = {row["source_name"]: row for row in build_open_data_release_rows(conf, refs=refs)}

    for source, table in zip(_HGNC_SOURCES, ("hgnc_v1", "hgnc_withdrawn_v1", "hgnc_xref_v1"), strict=True):
        assert rows[source]["table_name"] == table
        assert rows[source]["imported_snapshot_id"] == "11"

    held_back = build_open_data_release_rows({"RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "*"})
    assert not {row["source_name"] for row in held_back} & set(_HGNC_SOURCES)


_CLINGEN_GENE_KEY = "iceberg_clingen_dosage_gene"
_CLINGEN_REGION_KEY = "iceberg_clingen_dosage_region"


def test_the_clingen_inserts_are_serial_links_after_the_hgnc_lookup(dag_bag):
    """The gene insert joins hgnc_gene_lookup, so it must run after the lookup is rebuilt."""
    from radiant.dags.import_open_data import gene_group_ids

    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert not {"clingen_dosage_gene", "clingen_dosage_region"} & set(gene_group_ids)
    gene = dag.get_task("insert_clingen_dosage_gene")
    # The lookup is now first in the chain: the gene insert is a later link, not its direct child.
    assert gene.upstream_task_ids == {"insert_cosmic_gene_panel"}
    assert "insert_hgnc_gene_lookup" in gene.get_flat_relative_ids(upstream=True)
    assert dag.get_task("insert_clingen_dosage_region").upstream_task_ids == {"insert_clingen_dosage_gene"}


@pytest.mark.parametrize("source", ["clingen_dosage_gene", "clingen_dosage_region"])
def test_a_clingen_insert_is_skipped_when_its_source_is_held_back(dag_bag, source):
    """No pre-contract table: held back, the insert has nothing to read, even when forced."""
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task(f"insert_{source}")
    all_moved = dict.fromkeys((_CLINGEN_GENE_KEY, _CLINGEN_REGION_KEY, *_HGNC_KEYS), True)

    assert _render_skip_if(task.skip_if, held_back=source, gates=all_moved) is True
    assert _render_skip_if(task.skip_if, held_back="*", gates=all_moved, force_import=True) is True


@pytest.mark.parametrize(
    ("moved", "force_import", "skipped"),
    [
        ((), False, True),
        ((_CLINGEN_GENE_KEY,), False, False),
        (("iceberg_hgnc",), False, False),
        (("iceberg_hgnc_withdrawn",), False, False),
        (("iceberg_hgnc_xref",), False, False),
        # The region list is not read by the gene insert.
        ((_CLINGEN_REGION_KEY,), False, True),
        ((), True, False),
    ],
)
def test_the_clingen_gene_insert_is_rebuilt_when_clingen_or_hgnc_moves(dag_bag, moved, force_import, skipped):
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_clingen_dosage_gene")
    gates = {key: key in moved for key in (_CLINGEN_GENE_KEY, _CLINGEN_REGION_KEY, *_HGNC_KEYS)}
    assert _render_skip_if(task.skip_if, gates=gates, force_import=force_import) is skipped


@pytest.mark.parametrize(
    ("moved", "force_import", "skipped"),
    [
        ((), False, True),
        ((_CLINGEN_REGION_KEY,), False, False),
        ((_CLINGEN_GENE_KEY, *_HGNC_KEYS), False, True),
        ((), True, False),
    ],
)
def test_the_clingen_region_insert_is_rebuilt_only_when_its_source_moves(dag_bag, moved, force_import, skipped):
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_clingen_dosage_region")
    gates = {key: key in moved for key in (_CLINGEN_GENE_KEY, _CLINGEN_REGION_KEY, *_HGNC_KEYS)}
    assert _render_skip_if(task.skip_if, gates=gates, force_import=force_import) is skipped


def test_the_clingen_sources_are_recorded_in_the_ledger_but_not_watched_by_the_reannotation():
    """Nothing denormalises ClinGen: the reannotation gates must not open on its daily versions."""
    from radiant.tasks.data.open_data import REANNOTATION_SOURCES, build_open_data_release_rows

    conf = {"RADIANT_OPEN_DATA_USE_LEGACY_TABLES": ""}
    refs = {key: {"snapshot": 7, "dataset_version": "2026-12-15"} for key in (_CLINGEN_GENE_KEY, _CLINGEN_REGION_KEY)}
    rows = {row["source_name"]: row for row in build_open_data_release_rows(conf, refs=refs)}

    assert rows["clingen_dosage_gene"]["table_name"] == "clingen_dosage_gene_v1"
    assert rows["clingen_dosage_region"]["table_name"] == "clingen_dosage_region_v1"
    assert rows["clingen_dosage_gene"]["imported_snapshot_id"] == "7"
    assert not {_CLINGEN_GENE_KEY, _CLINGEN_REGION_KEY} & set().union(*REANNOTATION_SOURCES.values())


_SIMPLE_REPEAT_KEY = "iceberg_ucsc_simple_repeat"


def test_the_simple_repeat_insert_is_a_serial_link_after_the_clingen_inserts(dag_bag):
    from radiant.dags.import_open_data import gene_group_ids

    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert "ucsc_simple_repeat" not in gene_group_ids
    assert dag.get_task("insert_ucsc_simple_repeat").upstream_task_ids == {"insert_clingen_dosage_region"}


@pytest.mark.parametrize(
    ("held_back", "moved", "force_import", "skipped"),
    [
        ("", (), False, True),
        ("", (_SIMPLE_REPEAT_KEY,), False, False),
        ("", _HGNC_KEYS, False, True),
        ("", (), True, False),
        # No pre-contract table: held back, there is nothing to read, even when forced.
        ("ucsc_simple_repeat", (_SIMPLE_REPEAT_KEY,), True, True),
    ],
)
def test_the_simple_repeat_insert_runs_only_when_its_source_moves(dag_bag, held_back, moved, force_import, skipped):
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_ucsc_simple_repeat")
    gates = {key: key in moved for key in (_SIMPLE_REPEAT_KEY, *_HGNC_KEYS)}
    assert _render_skip_if(task.skip_if, held_back=held_back, gates=gates, force_import=force_import) is skipped


def test_simple_repeat_is_recorded_in_the_ledger_but_not_watched_by_the_reannotation():
    """Nothing denormalises simpleRepeat: the reannotation gates must not open on its versions."""
    from radiant.tasks.data.open_data import REANNOTATION_SOURCES, build_open_data_release_rows

    conf = {"RADIANT_OPEN_DATA_USE_LEGACY_TABLES": ""}
    refs = {_SIMPLE_REPEAT_KEY: {"snapshot": 5, "dataset_version": "2022-10-19"}}
    rows = {row["source_name"]: row for row in build_open_data_release_rows(conf, refs=refs)}

    assert rows["ucsc_simple_repeat"]["table_name"] == "ucsc_simple_repeat_v1"
    assert rows["ucsc_simple_repeat"]["imported_snapshot_id"] == "5"
    assert _SIMPLE_REPEAT_KEY not in set().union(*REANNOTATION_SOURCES.values())


_VALIDITY_KEY = "iceberg_clingen_gene_validity"
_CLASSIFICATION_KEY = "iceberg_clingen_variant_classification"
_CURATION_KEYS = (_VALIDITY_KEY, _CLASSIFICATION_KEY, "iceberg_clinvar", *_HGNC_KEYS)


def test_the_clingen_curation_inserts_are_serial_links_after_the_tables_they_join(dag_bag):
    """The gene-validity insert joins hgnc_gene_lookup, the classification insert the StarRocks clinvar."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    validity = dag.get_task("insert_clingen_gene_validity")
    classification = dag.get_task("insert_clingen_variant_classification")

    assert validity.upstream_task_ids == {"insert_ucsc_simple_repeat"}
    assert classification.upstream_task_ids == {"insert_clingen_gene_validity"}
    assert "insert_hgnc_gene_lookup" in validity.get_flat_relative_ids(upstream=True)
    assert "insert_clinvar" in classification.get_flat_relative_ids(upstream=True)


@pytest.mark.parametrize("source", ["clingen_gene_validity", "clingen_variant_classification"])
def test_a_clingen_curation_insert_is_skipped_when_its_source_is_held_back(dag_bag, source):
    """No pre-contract table: held back, the insert has nothing to read, even when forced."""
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task(f"insert_{source}")
    all_moved = dict.fromkeys(_CURATION_KEYS, True)

    assert _render_skip_if(task.skip_if, held_back=source, gates=all_moved, force_import=True) is True


@pytest.mark.parametrize(
    ("task_id", "moved", "force_import", "skipped"),
    [
        ("insert_clingen_gene_validity", (), False, True),
        ("insert_clingen_gene_validity", (_VALIDITY_KEY,), False, False),
        ("insert_clingen_gene_validity", ("iceberg_hgnc",), False, False),
        ("insert_clingen_gene_validity", ("iceberg_hgnc_withdrawn",), False, False),
        ("insert_clingen_gene_validity", ("iceberg_hgnc_xref",), False, False),
        ("insert_clingen_gene_validity", (_CLASSIFICATION_KEY, "iceberg_clinvar"), False, True),
        ("insert_clingen_gene_validity", (), True, False),
        ("insert_clingen_variant_classification", (), False, True),
        ("insert_clingen_variant_classification", (_CLASSIFICATION_KEY,), False, False),
        ("insert_clingen_variant_classification", ("iceberg_clinvar",), False, False),
        # locus_id does not depend on HGNC.
        ("insert_clingen_variant_classification", (_VALIDITY_KEY, *_HGNC_KEYS), False, True),
        ("insert_clingen_variant_classification", (), True, False),
    ],
)
def test_a_clingen_curation_insert_is_rebuilt_when_a_source_it_reads_moves(
    dag_bag, task_id, moved, force_import, skipped
):
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task(task_id)
    gates = {key: key in moved for key in _CURATION_KEYS}
    assert _render_skip_if(task.skip_if, gates=gates, force_import=force_import) is skipped


def test_the_variant_classification_insert_is_rebuilt_on_every_run_while_clinvar_is_held_back(dag_bag):
    """A held-back source never counts as unchanged, so the insert cannot tell whether the legacy ClinVar moved."""
    task = dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task("insert_clingen_variant_classification")
    nothing_moved = dict.fromkeys(_CURATION_KEYS, False)
    assert _render_skip_if(task.skip_if, held_back="clinvar", gates=nothing_moved) is False


def test_the_clingen_curations_are_recorded_in_the_ledger_but_not_watched_by_the_reannotation():
    """Nothing denormalises them into the variant tables: the reannotation gates must not open on their versions."""
    from radiant.tasks.data.open_data import REANNOTATION_SOURCES, build_open_data_release_rows

    conf = {"RADIANT_OPEN_DATA_USE_LEGACY_TABLES": ""}
    refs = {key: {"snapshot": 3, "dataset_version": "2026-12-23"} for key in (_VALIDITY_KEY, _CLASSIFICATION_KEY)}
    rows = {row["source_name"]: row for row in build_open_data_release_rows(conf, refs=refs)}

    assert rows["clingen_gene_validity"]["table_name"] == "clingen_gene_validity_v1"
    assert rows["clingen_variant_classification"]["table_name"] == "clingen_variant_classification_v1"
    assert rows["clingen_variant_classification"]["imported_snapshot_id"] == "3"
    assert not {_VALIDITY_KEY, _CLASSIFICATION_KEY} & set().union(*REANNOTATION_SOURCES.values())


def test_the_rcv_group_is_one_serial_chain(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    chain = ["insert_raw_from_open_data", "has_raw_filepaths", "load_raw_from_files", "insert_summary"]

    # The group's root hangs off the tail of the source chain, then it is one line to the summary.
    assert dag.get_task(f"{_RCV}.{chain[0]}").upstream_task_ids == {"insert_clingen_variant_classification"}
    for upstream, downstream in zip(chain, chain[1:], strict=False):
        assert dag.get_task(f"{_RCV}.{upstream}").downstream_task_ids == {f"{_RCV}.{downstream}"}

    # One arm always skips -- the OpenDataLake insert when the source is held back, the broker load
    # when no filepaths are passed -- so neither may take the rest of the chain down with it.
    assert dag.get_task(f"{_RCV}.has_raw_filepaths").trigger_rule == "none_failed"
    assert dag.get_task(f"{_RCV}.insert_summary").trigger_rule == "none_failed"
    # The load keeps ALL_SUCCESS: that is how the short-circuit gate above skips it.
    assert dag.get_task(f"{_RCV}.load_raw_from_files").trigger_rule == "all_success"


def test_skip_legacy_tables_defaults_to_a_full_import(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert dag.params["skip_legacy_tables"] is False


def test_every_insert_is_gated(dag_bag):
    """The chain is static and serial, so the skip cannot be a branch -- each insert carries its own
    `skip_if`. A group without one re-imports a legacy source on a refresh run."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    # The RCV group's own insert carries a skip_if too, but on the contract flag alone -- it is
    # covered by its own test rather than by this chain-wide one.
    gated = {t.task_id for t in dag.tasks if getattr(t, "skip_if", None) and not t.task_id.startswith(f"{_RCV}.")}
    inserts = {t.task_id for t in dag.tasks if t.task_id.startswith("insert_")}
    assert gated == inserts


@pytest.mark.parametrize(
    "task_id",
    [
        f"{_RCV}.has_raw_filepaths",
        "has_cytoband_filepath",
        "cosmic_gene_set.has_cosmic_gene_set_filepath",
        "cosmic_mutation_set.has_cosmic_mutation_set_filepath",
        "igv_tracks.should_import_igv_tracks",
    ],
)
def test_a_file_driven_gate_still_runs_when_the_last_insert_is_skipped(dag_bag, task_id):
    """Each gate hangs off the last insert of the source chain, which skips when its sources did not move."""
    assert dag_bag.get_dag(f"{NAMESPACE}-import-open-data").get_task(task_id).trigger_rule == "none_failed"


def test_a_skipped_group_does_not_cascade_down_the_chain(dag_bag):
    """`chain()` wires the inserts head to tail. Under the default ALL_SUCCESS one skipped group would
    skip every source after it."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    for task in dag.tasks:
        if getattr(task, "skip_if", None):
            assert task.trigger_rule == "none_failed", task.task_id


def _render_skip_if(template, held_back="", skip_legacy_tables=False, gates=None, force_import=False):
    """Render one `skip_if` the way Airflow will.

    Native types and `StrictUndefined` because that is what this DAG runs under
    (`DAG(template_undefined=jinja2.StrictUndefined)`, plus `render_template_as_native_obj=True`). A
    lenient environment turns a missing mapping key into a falsy Undefined and passes; Airflow raises
    `UndefinedError` -- which is exactly how the then contract-less ensembl sources broke in
    production before they had an `_is_contract` flag. And a string-rendering environment returns
    "False", which is truthy and would skip every gated task.
    """
    import types

    import jinja2
    from jinja2.nativetypes import NativeEnvironment

    from radiant.tasks.data.radiant_tables import get_iceberg_open_data_mapping

    conf = {
        "RADIANT_ICEBERG_CATALOG": "radiant_iceberg_catalog",
        "RADIANT_ICEBERG_NAMESPACE": "radiant",
        "RADIANT_OPEN_DATA_CATALOG": "odl",
        "RADIANT_OPEN_DATA_DATABASE": "odl_db",
        "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": held_back,
    }
    context = {
        "mapping": get_iceberg_open_data_mapping(conf),
        "params": {"skip_legacy_tables": skip_legacy_tables, "force_import": force_import},
        "ti": types.SimpleNamespace(xcom_pull=lambda task_ids: gates),
    }
    return NativeEnvironment(undefined=jinja2.StrictUndefined).from_string(template).render(context)


@pytest.mark.parametrize(
    ("held_back", "flag", "expected"),
    [
        # Param off is a full import, whatever the catalog says.
        ("dbsnp", False, {"dbsnp": False, "clinvar": False, "ensembl_gene": False}),
        # Held back -> reads the Radiant catalog -> skipped. Its neighbours still import.
        ("dbsnp", True, {"dbsnp": True, "clinvar": False, "gnomad": False, "ensembl_gene": False}),
        # ensembl is gated like any other source now that OpenDataLake publishes it.
        ("ensembl_gene", True, {"dbsnp": False, "ensembl_gene": True, "ensembl_exon_by_gene": False}),
        # `*` is the default, so on an unmigrated environment this skips everything.
        ("*", True, {"dbsnp": True, "clinvar": True, "gnomad": True, "ensembl_exon_by_gene": True}),
        # Fully migrated -- nothing stays behind.
        (
            "",
            True,
            {
                "dbsnp": False,
                "clinvar": False,
                "ensembl_gene": False,
                "ensembl_exon_by_gene": False,
            },
        ),
    ],
)
def test_skip_if_resolves_from_the_catalog_the_source_landed_on(held_back, flag, expected):
    """`skip_if` is rendered, not computed, so assert the rendered value -- and that it is a real bool.
    The string "False" is truthy and would skip every gated task.

    Rendered with `StrictUndefined` and native types because that is what Airflow does
    (`DAG(template_undefined=jinja2.StrictUndefined)`, plus `render_template_as_native_obj=True` on this
    DAG). A lenient environment turns a missing mapping key into a falsy Undefined and passes; Airflow
    raises `UndefinedError` -- which is exactly how the then contract-less ensembl sources broke in
    production before they had an `_is_contract` flag.
    """
    from radiant.dags.import_open_data import gated

    # No gate XCom, so the snapshot half is False throughout and what is left is the catalog half.
    for group, skipped in expected.items():
        rendered = _render_skip_if(gated(group), held_back=held_back, skip_legacy_tables=flag)
        assert rendered is skipped, f"{group} rendered {rendered!r}"


def test_every_group_gates_on_the_source_its_sql_reads():
    """`source_keys` is a literal; re-derive it from the SQL so a re-pointed source cannot leave the gate
    watching the wrong table."""
    import re

    from radiant.dags import DAGS_DIR
    from radiant.dags.import_open_data import gene_group_ids, source_keys, variant_group_ids
    from radiant.tasks.data.radiant_tables import IS_CONTRACT_SUFFIX

    for group in variant_group_ids + gene_group_ids:
        sql = (DAGS_DIR / "sql" / "open_data" / f"{group}_insert.sql").read_text()
        keys = {k.removesuffix(IS_CONTRACT_SUFFIX) for k in re.findall(r"mapping\.(iceberg_\w+)", sql)}
        assert len(keys) == 1, f"{group}_insert.sql reads {sorted(keys)}"
        assert source_keys.get(group, f"iceberg_{group}") == keys.pop(), group


# --- The snapshot gate (SJRA-1950) ----------------------------------------------------------------
#
# A full import re-reads every OpenDataLake source, and most weeks only some of them published. The
# gate compares the snapshot each ref resolves to against `open_data_release`, so an unchanged source
# is not read again.

_GATED_SOURCE = "dbsnp"
_GATED_KEY = "iceberg_dbsnp"


def test_force_import_defaults_to_the_gated_run(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    assert dag.params["force_import"] is False


def test_every_group_carries_the_snapshot_clause_for_its_own_source(dag_bag):
    """`source_keys` already maps a group to the source its SQL reads. A clause keyed to the wrong
    source skips on someone else's publish, or re-reads on every run."""
    from radiant.dags.import_open_data import gene_group_ids, skip_unchanged, variant_group_ids

    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    for group in variant_group_ids + gene_group_ids:
        clause = skip_unchanged(group)
        for task_id in (f"insert_{group}", f"insert_hashes_{group}"):
            if task_id in {t.task_id for t in dag.tasks}:
                assert clause in dag.get_task(task_id).skip_if, task_id


@pytest.mark.parametrize(
    ("gates", "force_import", "skipped"),
    [
        # The ordinary run: OpenDataLake published, so the source is re-read.
        ({_GATED_KEY: True}, False, False),
        # Nothing published since the last recorded release.
        ({_GATED_KEY: False}, False, True),
        # The override. It has to beat a closed gate, or there is no way to reload after editing an
        # insert statement or truncating the StarRocks copy -- the gate sees neither.
        ({_GATED_KEY: False}, True, False),
        # Fail open: no XCom at all (the gate task was cleared or skipped), and an XCom that came
        # back without this source in it.
        (None, False, False),
        ({}, False, False),
        ({"iceberg_clinvar": False}, False, False),
    ],
)
def test_the_snapshot_gate_renders_to_a_real_bool(dag_bag, gates, force_import, skipped):
    """`skip_if` is rendered, not computed, and the operator treats any non-empty string as truthy."""
    from radiant.dags.import_open_data import gated

    rendered = _render_skip_if(gated(_GATED_SOURCE), gates=gates, force_import=force_import)
    assert rendered is skipped, f"rendered {rendered!r}"


def test_a_held_back_source_is_never_skipped_by_the_snapshot_half(dag_bag):
    """A held-back source is read off the legacy catalog without time travel: no ref, no snapshot,
    nothing that could ever report it as moved. Gating it on snapshots would import it once and never
    again -- so on a full import it is read whatever the gates say, and only `skip_legacy_tables`
    decides otherwise."""
    from radiant.dags.import_open_data import gated

    template = gated(_GATED_SOURCE)
    for gates in ({_GATED_KEY: False}, {}, None):
        assert _render_skip_if(template, held_back=_GATED_SOURCE, gates=gates) is False, gates

    # The catalog half still governs it.
    assert _render_skip_if(template, held_back=_GATED_SOURCE, skip_legacy_tables=True, gates=None) is True


# --- The release ledger ---------------------------------------------------------------------------
#
# `open_data_release.imported_snapshot_id` is what StarRocks now holds. The import writes it; P4
# promotes it to `reannotated_snapshot_id`. One table, two columns -- a standalone import moves the first
# without the second, which is why one column cannot serve both gates.


def test_the_import_records_what_it_loaded(dag_bag):
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    record = dag.get_task("record_open_data_import")

    assert record.trigger_rule == "none_failed", "a gated-out source skips its insert; the row still stands"
    assert getattr(record, "skip_if", None) is None, "the ledger is what the next run compares against"


def test_the_ledger_is_written_after_every_iceberg_sourced_insert(dag_bag):
    """Including the RCV group's -- `clinvar_rcv` is a contract source and carries a row."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")

    def reaches(a, b, seen=None):
        seen = seen if seen is not None else set()
        if a.task_id in seen:
            return False
        seen.add(a.task_id)
        if b.task_id in a.downstream_task_ids:
            return True
        return any(reaches(dag.get_task(t), b, seen) for t in a.downstream_task_ids)

    record = dag.get_task("record_open_data_import")
    for task in dag.tasks:
        if task.task_id.startswith("insert_") or task.task_id == f"{_RCV}.insert_raw_from_open_data":
            assert reaches(task, record), task.task_id


def test_the_ledger_rows_are_built_downstream_of_the_gate(dag_bag):
    """`build_import_rows` reads the snapshots the gate resolved, over XCom. Resolving them again at
    the end of the run would record whatever `latest` points at by then rather than what the inserts
    read. The XCom is only there to read if the gate is upstream, so that edge is the guarantee."""
    dag = dag_bag.get_dag(f"{NAMESPACE}-import-open-data")
    rows = dag.get_task("build_import_rows")

    def reaches(a, b, seen=None):
        seen = seen if seen is not None else set()
        if a.task_id in seen:
            return False
        seen.add(a.task_id)
        if b.task_id in a.downstream_task_ids:
            return True
        return any(reaches(dag.get_task(t), b, seen) for t in a.downstream_task_ids)

    assert reaches(dag.get_task("compute_import_gates"), rows)
    assert rows.task_id in dag.get_task("record_open_data_import").upstream_task_ids
