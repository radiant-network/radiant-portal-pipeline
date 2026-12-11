"""The HGNC gene lookup, built from `hgnc_v1`, `hgnc_withdrawn_v1` and `hgnc_xref_v1`.

Fixtures `tests/resources/integration/open_data/hgnc_{v1,withdrawn_v1,xref_v1}.tsv`: real HGNC genes, plus invented
ones (`HGNC:99xxx`, `ENSG000009xxxxx`) for the cases HGNC data does not hold.
"""

import os

import jinja2
import pytest

from tests.integration.dags.sql.test_cnv_nb_snv import _SQL_DIR, _create_table

_SOURCES = ("iceberg_hgnc", "iceberg_hgnc_withdrawn", "iceberg_hgnc_xref")

_MYH16 = ("HGNC:31038", "MYH16")
_DDI2 = ("HGNC:24578", "DDI2")
_IFT54 = ("HGNC:17861", "IFT54")
_PIGA = ("HGNC:8957", "PIGA")


def _insert_sql(radiant_mapping):
    with open(os.path.join(_SQL_DIR, "open_data", "hgnc_gene_lookup_insert.sql")) as f_in:
        return jinja2.Template(f_in.read()).render({"mapping": radiant_mapping})


def _build(starrocks_session, radiant_mapping):
    """Run the insert and return every row as `{(id_type, id): (hgnc_id, symbol)}`."""
    sql = _insert_sql(radiant_mapping)
    target = radiant_mapping["starrocks_hgnc_gene_lookup"]
    with starrocks_session.cursor() as cursor:
        for table in _SOURCES:
            # The mapping value carries the ref clause, which REFRESH does not take.
            cursor.execute(f"REFRESH EXTERNAL TABLE {radiant_mapping[table].split(' VERSION AS OF ')[0]}")
        cursor.execute(sql)
        cursor.execute(f"SELECT id_type, id, hgnc_id, symbol FROM {target}")
        return {(id_type, id_): (hgnc_id, symbol) for id_type, id_, hgnc_id, symbol in cursor.fetchall()}


@pytest.fixture
def lookup_table(starrocks_session, open_data_iceberg_tables, radiant_mapping):
    _create_table(starrocks_session, "open_data", "hgnc_gene_lookup", radiant_mapping, truncate=True)
    target = radiant_mapping["starrocks_hgnc_gene_lookup"]
    yield target
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"TRUNCATE TABLE {target}")


@pytest.fixture
def lookup(lookup_table, starrocks_session, radiant_mapping):
    return _build(starrocks_session, radiant_mapping)


@pytest.fixture
def matched_by(lookup, lookup_table, starrocks_session):
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"SELECT id_type, id, matched_by FROM {lookup_table}")
        return {(id_type, id_): kind for id_type, id_, kind in cursor.fetchall()}


# --- ensembl ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("ensembl_id", "expected"),
    [
        # In the current release.
        ("ENSG00000293560", _MYH16),
        # Only a past release had it: the one gene its pairs name, still present.
        ("ENSG00000002079", _MYH16),
        # History leads to RSC1A1, withdrawn and merged into DDI2: the merge is followed.
        ("ENSG00000215695", _DDI2),
        # The symbol is the current one, whatever the gene was called when the id was read.
        ("ENSG00000204104", _IFT54),
        # History names RSC1A1 and DDI2, the gene RSC1A1 was merged into: one gene once the merge is followed.
        ("ENSG00000900018", _DDI2),
    ],
)
def test_an_ensembl_id_resolves_to_the_current_gene(lookup, ensembl_id, expected):
    assert lookup[("ensembl", ensembl_id)] == expected


def test_an_ensembl_id_carried_by_two_current_genes_gets_no_row(lookup):
    """LINC00595 and LINC00856 share ENSG00000230417."""
    assert ("ensembl", "ENSG00000230417") not in lookup


def test_a_current_ensembl_id_wins_over_its_history(lookup):
    """A past release gave ENSG00000168255 to a second gene as well: the current carrier is the answer,
    where merging the pairs would leave two candidates and no row."""
    assert lookup[("ensembl", "ENSG00000168255")] == ("HGNC:33853", "POLR2J3")


def test_an_ensembl_id_with_two_historical_genes_gets_no_row(lookup):
    assert ("ensembl", "ENSG00000900014") not in lookup


def test_a_historical_gene_that_cannot_be_followed_still_makes_the_id_ambiguous(lookup):
    """History names MYH16 and ABALON, withdrawn without successor: the id may have meant either."""
    assert ("ensembl", "ENSG00000900019") not in lookup


@pytest.mark.parametrize(
    "ensembl_id",
    [
        # Withdrawn, no successor.
        "ENSG00000281376",
        # Split into two genes.
        "ENSG00000900017",
        # Merged into a gene that is not in the release.
        "ENSG00000900012",
        # Merged into a gene that is itself merged: one merge step only.
        "ENSG00000900013",
    ],
)
def test_an_ensembl_id_whose_gene_cannot_be_followed_gets_no_row(lookup, ensembl_id):
    assert ("ensembl", ensembl_id) not in lookup


def test_a_gene_still_in_the_release_wins_over_a_withdrawal_row(lookup):
    """HGNC:99001 is in `hgnc_v1` and also listed as merged into MYH16, by a withdrawal file newer than the release."""
    assert lookup[("ensembl", "ENSG00000900011")] == ("HGNC:99001", "WDPRESENT")


def test_an_unknown_ensembl_id_gets_no_row(lookup):
    assert ("ensembl", "ENSG00000000000") not in lookup


# --- entrez ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("entrez_id", "expected"),
    [
        ("84176", _MYH16),
        # No Ensembl id at all: the NCBI id still resolves.
        ("2576", ("HGNC:4101", "GAGE4")),
        # Past release only, gene merged into DDI2.
        ("6248", _DDI2),
        # Carried today by FOXF2-AS1; a past release gave it to the withdrawn FOXF2-DT, merged into it.
        ("105374880", ("HGNC:50670", "FOXF2-AS1")),
    ],
)
def test_an_entrez_id_resolves_like_an_ensembl_id(lookup, entrez_id, expected):
    assert lookup[("entrez", entrez_id)] == expected


def test_an_entrez_id_is_the_integer_as_text(lookup):
    assert all(not id_.endswith(".0") for id_type, id_ in lookup if id_type == "entrez")


def test_an_entrez_id_carried_by_two_current_genes_gets_no_row_whatever_its_history_says(lookup):
    """SHAREDA and SHAREDB share 9900099, and a past release gave it to MYH16."""
    assert ("entrez", "9900099") not in lookup


def test_an_entrez_id_of_a_withdrawn_gene_without_successor_gets_no_row(lookup):
    assert ("entrez", "103021294") not in lookup


# --- symbol ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize("symbol", ["IFT54", "TRAF3IP1"])
def test_a_renamed_gene_is_found_by_its_current_and_its_previous_symbol(lookup, symbol):
    assert lookup[("symbol", symbol)] == ("HGNC:17861", "IFT54")


def test_a_previous_symbol_of_one_gene_resolves(lookup):
    assert lookup[("symbol", "FANCD1")] == ("HGNC:1101", "BRCA2")


@pytest.mark.parametrize("symbol", ["FACD", "FANCD"])
def test_a_previous_symbol_shared_by_two_genes_gets_no_row(lookup, symbol):
    """BRCA2 (HGNC:1101) and FANCD2 (HGNC:3585) both used to be called this."""
    assert ("symbol", symbol) not in lookup


def test_an_alias_of_one_gene_resolves(lookup):
    assert lookup[("symbol", "BRCC2")] == ("HGNC:1101", "BRCA2")


@pytest.mark.parametrize("symbol", ["FAD", "60B8AG"])
def test_an_alias_shared_by_two_genes_gets_no_row(lookup, symbol):
    """BRCA2 and FANCD2 both have the alias FAD, S100A8 and S100A9 the alias 60B8AG."""
    assert ("symbol", symbol) not in lookup


def test_an_alias_that_is_the_current_symbol_of_another_gene_gives_that_gene(lookup):
    """AMN is an alias of ABCD1 and the symbol of AMN."""
    assert lookup[("symbol", "AMN")] == ("HGNC:14604", "AMN")


def test_a_previous_symbol_wins_over_an_alias_of_another_gene(lookup):
    """MYH5 is the previous symbol of MYH16 and an alias of WDPRESENT."""
    assert lookup[("symbol", "MYH5")] == _MYH16


def test_an_alias_does_not_settle_an_ambiguous_previous_symbol(lookup):
    """FACD is a previous symbol of two genes and an alias of WDPRESENT alone: still no row."""
    assert ("symbol", "FACD") not in lookup


def test_a_current_symbol_wins_over_a_previous_symbol_of_another_gene(lookup):
    """ADCY8 was once called ADCY3."""
    assert lookup[("symbol", "ADCY3")] == ("HGNC:234", "ADCY3")


def test_a_symbol_is_matched_exactly(lookup):
    assert ("symbol", "ift54") not in lookup
    assert ("symbol", "IFT54 ") not in lookup


def test_the_symbol_of_a_withdrawn_gene_gets_no_row(lookup):
    assert ("symbol", "ABALON") not in lookup


# --- hgnc ------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("hgnc_id", ["HGNC:8957", "8957"])
def test_an_hgnc_id_resolves_with_or_without_its_prefix(lookup, hgnc_id):
    assert lookup[("hgnc", hgnc_id)] == _PIGA


@pytest.mark.parametrize("hgnc_id", ["HGNC:10458", "10458"])
def test_a_merged_hgnc_id_follows_the_merge(lookup, hgnc_id):
    assert lookup[("hgnc", hgnc_id)] == _DDI2


def test_a_chain_of_merges_is_followed_one_step_only(lookup):
    """HGNC:99004 is merged into MYH16; HGNC:99003 into HGNC:99004, which is no gene of the release."""
    assert lookup[("hgnc", "HGNC:99004")] == _MYH16
    assert ("hgnc", "HGNC:99003") not in lookup
    assert ("hgnc", "99003") not in lookup


@pytest.mark.parametrize("hgnc_id", ["49667", "HGNC:49667", "1871", "HGNC:1871", "99002", "HGNC:99002", "HGNC:1"])
def test_an_hgnc_id_without_a_single_successor_gets_no_row(lookup, hgnc_id):
    """Withdrawn with no successor, split into two genes, merged into a gene not in the release, unknown."""
    assert ("hgnc", hgnc_id) not in lookup


def test_a_gene_still_in_the_release_resolves_to_itself_though_withdrawn_elsewhere(lookup):
    assert lookup[("hgnc", "HGNC:99001")] == ("HGNC:99001", "WDPRESENT")


# --- matched_by ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        (("symbol", "IFT54"), "current"),
        (("symbol", "TRAF3IP1"), "previous"),
        (("symbol", "BRCC2"), "alias"),
        (("symbol", "MYH5"), "previous"),
        (("ensembl", "ENSG00000293560"), "current"),
        # Only a past release had it.
        (("ensembl", "ENSG00000002079"), "previous"),
        (("ensembl", "ENSG00000900018"), "previous"),
        (("entrez", "84176"), "current"),
        (("entrez", "6248"), "previous"),
        (("hgnc", "HGNC:8957"), "current"),
        (("hgnc", "8957"), "current"),
        # Merged into DDI2.
        (("hgnc", "HGNC:10458"), "previous"),
        (("hgnc", "10458"), "previous"),
    ],
)
def test_each_row_says_how_its_id_names_the_gene(matched_by, key, expected):
    assert matched_by[key] == expected


def test_only_a_symbol_is_matched_by_alias(matched_by):
    assert {kind for (id_type, _), kind in matched_by.items() if id_type != "symbol"} == {"current", "previous"}
    assert {kind for (id_type, _), kind in matched_by.items() if id_type == "symbol"} == {"current", "previous", "alias"}


# --- the table -------------------------------------------------------------------------------------------


def test_every_row_has_a_known_id_type_and_a_well_formed_hgnc_id(lookup):
    assert {id_type for id_type, _ in lookup} == {"ensembl", "entrez", "symbol", "hgnc"}
    assert all(hgnc_id.startswith("HGNC:") and hgnc_id[5:].isdigit() for hgnc_id, _ in lookup.values())


def test_the_build_produces_each_key_once(lookup_table, lookup, starrocks_session, radiant_mapping):
    """The primary key keeps one of two rows with the same key, so only the SELECT can show a duplicate."""
    select = _insert_sql(radiant_mapping).replace(f"INSERT OVERWRITE {lookup_table}", "", 1).rstrip().rstrip(";")
    with starrocks_session.cursor() as cursor:
        cursor.execute(f"SELECT COUNT(*), COUNT(DISTINCT id_type, id) FROM ({select}) t")
        rows, keys = cursor.fetchone()
    assert rows == keys == len(lookup)


def test_a_second_run_replaces_the_table(lookup_table, lookup, starrocks_session, radiant_mapping):
    """A row of a previous content must not survive, whether it has a key the build produces or not."""
    with starrocks_session.cursor() as cursor:
        cursor.execute(
            f"INSERT INTO {lookup_table} (id_type, id, hgnc_id, symbol, matched_by) VALUES "
            "('symbol', 'STALE', 'HGNC:1', 'STALE', 'current'), "
            "('ensembl', 'ENSG00000293560', 'HGNC:1', 'STALE', 'current')"
        )

    again = _build(starrocks_session, radiant_mapping)

    assert again == lookup
    assert ("symbol", "STALE") not in again
