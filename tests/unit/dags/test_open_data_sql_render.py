"""Render checks for the OpenDataLake-backed open-data SQL (SJRA-1811).

These assert the three things the migration to OpenDataLake changed and that nothing in CI would otherwise
catch: every contract table is read through an Iceberg ref, the columns whose names differ upstream are read
under the upstream name, and `locus_hash` is read as published rather than recomputed.
"""

import re

import jinja2
import pytest

from radiant.dags import DAGS_DIR
from radiant.tasks.data.radiant_tables import (
    ICEBERG_OPEN_DATA_CONTRACT_MAPPING,
    RadiantConfigKeys,
    get_radiant_mapping,
)

_OPEN_DATA_SQL = DAGS_DIR / "sql" / "open_data"
_RADIANT_SQL = DAGS_DIR / "sql" / "radiant"
# `RADIANT_OPEN_DATA_USE_LEGACY_TABLES` defaults to `*` -- every source held back -- so that a deploy
# never performs the cutover by itself. These render checks are about the OpenDataLake side, so they
# opt in the way a migrated environment does.
_CONF = {"RADIANT_TABLES_DATABASE": "radiant", "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": ""}
_REF = RadiantConfigKeys.OPEN_DATA_REF.default

# Every variant source, keyed by SQL file stem and mapped to the name it answers to in
# RADIANT_OPEN_DATA_USE_LEGACY_TABLES -- `gnomad` is the file stem, `gnomad_joint` the source.
# Each has an `_insert.sql` / `_insert_hashes.sql` pair that joins `variant_lookup` on `locus_hash`.
_VARIANT_SOURCES = {
    "1000_genomes": "1000_genomes",
    "clinvar": "clinvar",
    "dbnsfp": "dbnsfp",
    "dbsnp": "dbsnp",
    "gnomad": "gnomad_joint",
    "spliceai": "spliceai",
    "topmed_bravo": "topmed_bravo",
}


def _statement(sql: str) -> str:
    """Rendered SQL with its comments stripped -- these files quote table and column names in their
    rationale, so matching against the raw text would pass on a comment."""
    sql = re.sub(r"/\*(?!\+).*?\*/", " ", sql, flags=re.DOTALL)
    return "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))


def _render(path) -> str:
    return jinja2.Template(path.read_text()).render(mapping=get_radiant_mapping(_CONF), partition=5)


def _open_data_sql_files():
    return sorted(p for p in _OPEN_DATA_SQL.glob("*.sql"))


def test_every_mapping_key_used_in_sql_exists():
    """A typo in `{{ mapping.iceberg_x }}` renders as the empty string rather than failing, so the
    resulting SQL is silently wrong. Catch unknown keys here instead."""
    known = set(ICEBERG_OPEN_DATA_CONTRACT_MAPPING)
    mapping = get_radiant_mapping(_CONF)
    referenced = set()
    for path in list(_open_data_sql_files()) + sorted(_RADIANT_SQL.glob("*.sql")):
        referenced.update(re.findall(r"mapping\.(iceberg_\w+)", path.read_text()))

    unknown = {key for key in referenced if key not in mapping}
    assert not unknown, f"SQL references mapping keys that do not exist: {sorted(unknown)}"
    # And every open-data key the SQL uses is an open-data source, not a Radiant table.
    assert referenced & known


def _contract_reading_sql_files():
    return sorted(_open_data_sql_files()) + sorted(_RADIANT_SQL.glob("*.sql"))


@pytest.mark.parametrize("path", _contract_reading_sql_files(), ids=lambda p: p.name)
def test_contract_tables_are_always_read_through_a_ref(path):
    """OpenDataLake leaves `main` empty, so a read that names no ref returns zero rows."""
    sql = _render(path)
    for table in ICEBERG_OPEN_DATA_CONTRACT_MAPPING.values():
        for occurrence in re.finditer(rf"\.{re.escape(table)}\b", sql):
            tail = sql[occurrence.end() : occurrence.end() + 40]
            assert tail.lstrip().startswith(f"VERSION AS OF '{_REF}'"), (
                f"{path.name} reads {table} without a ref: ...{sql[occurrence.start() : occurrence.end() + 40]}"
            )


def _contract_relation_aliases(sql: str) -> list[str]:
    """Aliases bound directly to a contract table, i.e. the `src` in `FROM cat.db.t VERSION AS OF 'x' src`."""
    return re.findall(r"VERSION AS OF '[^']*'\s+(\w+)", sql)


@pytest.mark.parametrize("path", _open_data_sql_files(), ids=lambda p: p.name)
def test_locus_hash_is_never_recomputed(path):
    """Both sides publish `locus_hash`, so no statement should hash anything. Recomputing would be the
    same value at the cost of a SHA-256 per row -- on `dbsnp` and `gnomad_joint` that is the whole table,
    twice, since each source is scanned by both its `_insert` and its `_insert_hashes` statement."""
    assert "sha2(" not in _render(path), f"{path.name} recomputes a locus hash the source already stores"


@pytest.mark.parametrize("source", sorted(_VARIANT_SOURCES), ids=lambda s: s)
def test_variant_sources_read_the_published_locus_hash(source):
    """The contract publishes `locus_hash` (`Locus.withLocus` upstream, byte-identical to the VCF ingest
    path), and so does the pre-contract table -- so both arms read the same column off the source
    relation and neither branches."""
    for name in (f"{source}_insert.sql", f"{source}_insert_hashes.sql"):
        text = (_OPEN_DATA_SQL / name).read_text()
        # A branch elsewhere in the file is fine -- gnomad still switches on the frequency column names.
        branched = [ln for ln in text.splitlines() if "_is_contract" in ln and "locus_hash" in ln]
        assert not branched, f"{name} still branches on the locus hash: {branched}"

        sql = _render(_OPEN_DATA_SQL / name)
        aliases = _contract_relation_aliases(sql)
        assert aliases, f"{name} binds no alias to its contract relation"
        for alias in aliases:
            # Left-anchored: the lookup alias `vd` ends in `d`, so a plain substring test would
            # read `vd.locus_hash` as the source alias `d`'s.
            assert re.search(rf"(?<![\w.]){re.escape(alias)}\.locus_hash", sql), (
                f"{name} never reads {alias}.locus_hash off the source relation"
            )

        legacy = {**_CONF, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": _VARIANT_SOURCES[source]}
        held_back = _statement(jinja2.Template(text).render(mapping=get_radiant_mapping(legacy), partition=5))
        assert "sha2(" not in held_back
        assert ".locus_hash" in held_back


_GNOMAD_GRPMAX_FAF95 = ("grpmax", "af_grpmax", "an_grpmax", "faf95_max", "faf95_max_gen_anc")


def test_gnomad_reads_the_joint_callset_columns():
    sql = _render(_OPEN_DATA_SQL / "gnomad_insert.sql")
    assert "gnomad_joint_v1" in sql
    for column in ("af_joint", "ac_joint", "an_joint", "hom_joint"):
        assert f"t.{column}" in sql
    for column in _GNOMAD_GRPMAX_FAF95:
        assert f"t.{column}_joint AS {column}" in sql
    # The v3-era unsuffixed names exist nowhere upstream, so reading one would resolve to nothing.
    # `\b` after the name keeps `t.af_joint` from matching, since `_` is a word character.
    for column in ("af", "ac", "an", "nhomalt"):
        assert not re.search(rf"\bt\.{column}\b", sql), f"gnomad_insert.sql still reads the v3 column t.{column}"


def test_gnomad_held_back_writes_no_grpmax_and_faf95():
    """The pre-contract table `gnomad_genomes_v3` has neither, so the held-back insert writes them NULL."""
    held_back = get_radiant_mapping({**_CONF, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "gnomad_joint"})
    sql = _statement(jinja2.Template((_OPEN_DATA_SQL / "gnomad_insert.sql").read_text()).render(mapping=held_back))
    for column in _GNOMAD_GRPMAX_FAF95:
        assert re.search(rf"CAST\(NULL AS \w+(\(\d+\))?\) AS {column}\b", sql), f"{column} is not NULL"
    assert not re.search(r"\bt\.(grpmax|af_grpmax|an_grpmax|faf95)", sql)


def test_gnomad_constraint_reads_the_v4_columns_on_the_contract_and_the_v2_columns_held_back():
    """`gnomad_constraint_v1` is built from gnomAD v4.1.2 (`lof.pLI` -> `lof_pLI`, `lof.oe_ci.upper` ->
    `lof_oe_ci_upper`). The pre-contract table is v2.1.1, which names the same values `pLI` and `oe_lof_upper`,
    and leaves `cds_length` and `mis_z` NULL."""
    path = _OPEN_DATA_SQL / "gnomad_constraint_insert.sql"
    sql = _statement(_render(path))
    assert "gnomad_constraint_v1" in sql
    assert "t.lof_pLI as pli" in sql
    assert "t.lof_oe_ci_upper as loeuf" in sql
    assert not re.search(r"\bt\.(pLI|oe_lof_upper)\b", sql)

    held_back = get_radiant_mapping({**_CONF, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "gnomad_constraint"})
    sql = _statement(jinja2.Template(path.read_text()).render(mapping=held_back))
    assert "gnomad_constraint_v_2_1_1" in sql
    assert "t.pLI as pli" in sql
    assert "t.oe_lof_upper as loeuf" in sql
    assert "CAST(NULL AS BIGINT) as cds_length" in sql
    assert "CAST(NULL AS FLOAT) as mis_z" in sql
    assert not re.search(r"\bt\.(lof_|cds_length|mis_z)", sql)


def test_hpo_gene_panel_reads_the_upstream_column_names():
    sql = _render(_OPEN_DATA_SQL / "hpo_gene_panel_insert.sql")
    assert "hpo_genes_v1" in sql
    for column in ("h.gene_symbol", "h.hpo_name", "h.hpo_id"):
        assert column in sql
    for column in ("h.symbol", "h.hpo_term_name", "h.hpo_term_id"):
        assert column not in sql


def test_hgnc_gene_lookup_reads_each_contract_table_once():
    """The three sources are shared through CTEs: a second read of one is a second scan of the table."""
    sql = _statement(_render(_OPEN_DATA_SQL / "hgnc_gene_lookup_insert.sql"))
    for table in ("hgnc_v1", "hgnc_withdrawn_v1", "hgnc_xref_v1"):
        assert len(re.findall(rf"\.{table} VERSION AS OF", sql)) == 1, table


def test_hpo_term_reads_parents_alt_ids_and_name_fr_from_the_contract_only():
    path = _OPEN_DATA_SQL / "hpo_term_insert.sql"
    sql = _statement(_render(path))
    assert "coalesce(parents, []), coalesce(alt_ids, [])" in sql
    assert "substr(name_fr, 1, 1)" in sql

    held_back = get_radiant_mapping({**_CONF, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "hpo_term"})
    sql = _statement(jinja2.Template(path.read_text()).render(mapping=held_back))
    assert not re.search(r"\b(parents|alt_ids|name_fr)\b", sql.split("SELECT", 1)[1])


def test_mondo_term_reads_parents_and_alt_ids_from_the_contract_only():
    path = _OPEN_DATA_SQL / "mondo_term_insert.sql"
    sql = _statement(_render(path))
    assert "coalesce(parents, []), coalesce(alt_ids, [])" in sql

    held_back = get_radiant_mapping({**_CONF, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "mondo_term"})
    sql = _statement(jinja2.Template(path.read_text()).render(mapping=held_back))
    assert not re.search(r"\b(parents|alt_ids)\b", sql.split("SELECT", 1)[1])


_EXON_LEGACY_ONLY_COLUMNS = ("phase", "alias", "description", "external_name", "logic_name")


def test_ensembl_exon_by_gene_null_fills_the_columns_the_contract_dropped():
    """`ensembl_exon_by_gene_v1` carries no phase, alias, description, external_name or logic_name. The
    StarRocks target keeps those columns, so the contract branch has to fill them with typed NULLs in
    the target's column order rather than read names that resolve to nothing upstream."""
    path = _OPEN_DATA_SQL / "ensembl_exon_by_gene_insert.sql"
    sql = _statement(_render(path))
    assert "ensembl_exon_by_gene_v1" in sql
    for column in _EXON_LEGACY_ONLY_COLUMNS:
        assert re.search(rf"CAST\(NULL AS .+?\) AS {column}\b", sql), f"{column} is not NULL-filled"
        assert not re.search(rf"^\s*{column},\s*$", sql, flags=re.MULTILINE), f"{column} is still read upstream"

    held_back = get_radiant_mapping({**_CONF, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "ensembl_exon_by_gene"})
    sql = _statement(jinja2.Template(path.read_text()).render(mapping=held_back))
    assert "radiant.ensembl_exon_by_gene" in sql
    assert "CAST(NULL" not in sql
    for column in _EXON_LEGACY_ONLY_COLUMNS:
        assert re.search(rf"^\s*{column},\s*$", sql, flags=re.MULTILINE), f"{column} is not read from the legacy table"


# Discovered from the tree rather than listed by name, so a statement that moves to another branch
# cannot leave a parametrisation pointing at nothing, and a new one is covered automatically.
_CNV_SQL = sorted(p.name for p in _RADIANT_SQL.glob("*.sql") if "mapping.iceberg_gnomad_sv" in p.read_text())


@pytest.mark.parametrize("name", _CNV_SQL)
def test_cnv_enrichment_filters_gnomad_sv_only_when_it_is_held_back(name):
    """`gnomad_sv_v1` publishes PASS rows only and drops `filters`, so the contract side must not
    filter. The pre-contract table still carries every call, so a source held back via
    RADIANT_OPEN_DATA_USE_LEGACY_TABLES has to filter as it always did -- otherwise it would quietly
    annotate against non-PASS calls."""
    path = _RADIANT_SQL / name
    contract = jinja2.Template(path.read_text()).render(mapping=get_radiant_mapping(_CONF), partition=5)
    # Assert on the resolved relation, not the bare table name: the rationale comment quotes it too.
    assert "gnomad.filters" not in _statement(contract)
    assert "JOIN opendatalake_catalog.reference.gnomad_sv_v1" in contract

    held_back = jinja2.Template(path.read_text()).render(
        mapping=get_radiant_mapping({**_CONF, "RADIANT_OPEN_DATA_USE_LEGACY_TABLES": "gnomad_sv"}),
        partition=5,
    )
    assert "AND gnomad.filters = 'PASS'" in _statement(held_back)
    assert "JOIN radiant_iceberg_catalog.radiant.gnomad_sv" in held_back
