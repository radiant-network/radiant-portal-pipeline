"""RAD-605 -- the SNV x CNV compound het pairs of a tenant's probands, and the status of each pair.

Each gene holds one scenario: one rule (P1 to Q1) that keeps or drops a pair, or one status row (T1 to T6). Most
rules fail silently (a pair that is missing looks like a gene with no CNV), so each one is pinned on a value, with the
value just inside and just outside the threshold where one exists.

Proband 1 is a girl with both parents: her CNVs come from the slivar set, with a parental origin. Proband 2 is a solo
boy: his CNVs come from the DRAGEN set, with no origin. Rows of the trio's mother and of another tenant never pair.
"""

import os

import jinja2
import pytest

from radiant.dags import DAGS_DIR

_SQL_DIR = os.path.join(DAGS_DIR, "sql")

_TENANT = "rad605"
_OTHER_TENANT = "rad605other"
_PART = 6050

_SNV_TASK = "radiant_germline_annotation"
_SLIVAR_TASK = "radiant_germline_cnv_annotation"
_DRAGEN_TASK = "alignment_germline_variant_calling"

_TRIO, _SOLO, _MOTHER, _OTHER = 60501, 60502, 60503, 60504
_TRIO_SNV, _TRIO_SLIVAR, _TRIO_DRAGEN = 605011, 605012, 605013
_SOLO_SNV, _SOLO_DRAGEN = 605021, 605023
_MOTHER_DRAGEN = 605033
_OTHER_SNV, _OTHER_DRAGEN = 605041, 605043

# (case_id, seq_id, task_id, task_type, sex, family_role, tenant_code). The trio's SNV annotation task holds the
# mother too.
_STAGING = [
    (6051, _TRIO, _TRIO_SNV, _SNV_TASK, "female", "proband", _TENANT),
    (6051, _TRIO, _TRIO_SLIVAR, _SLIVAR_TASK, "female", "proband", _TENANT),
    (6051, _TRIO, _TRIO_DRAGEN, _DRAGEN_TASK, "female", "proband", _TENANT),
    (6051, _MOTHER, _TRIO_SNV, _SNV_TASK, "female", "mother", _TENANT),
    (6051, _MOTHER, _MOTHER_DRAGEN, _DRAGEN_TASK, "female", "mother", _TENANT),
    (6052, _SOLO, _SOLO_SNV, _SNV_TASK, "male", "proband", _TENANT),
    (6052, _SOLO, _SOLO_DRAGEN, _DRAGEN_TASK, "male", "proband", _TENANT),
    (6053, _OTHER, _OTHER_SNV, _SNV_TASK, "female", "proband", _OTHER_TENANT),
    (6053, _OTHER, _OTHER_DRAGEN, _DRAGEN_TASK, "female", "proband", _OTHER_TENANT),
]

# Gene k: [base, base + 100 000], one MANE Select CDS segment [base + 10 000, base + 10 200]. Most genes are on
# chromosome 7, one per Mb.
_X_GENE, _Y_GENE, _SOLO_X_GENE, _SOLO_PAR_GENE = 13, 14, 16, 17
_GENE_LOCATIONS = {
    _X_GENE: ("X", 50_000_000),
    _Y_GENE: ("Y", 20_000_000),
    _SOLO_X_GENE: ("X", 60_000_000),
    _SOLO_PAR_GENE: ("X", 1_000_000),  # inside PAR1, X:10 001-2 781 479
}


def _location(k):
    return _GENE_LOCATIONS.get(k, ("7", k * 1_000_000))


def _gene_id(k):
    return f"ENSG00000605{k:03d}"


def _symbol(k):
    return f"RADG{k}"


def _transcript(k, n=1):
    return f"ENST00000605{k:03d}{n}"


def _cnv_id(k, n=1):
    return 605_000_000 + k * 10 + n


def _locus_id(k, n=1):
    return 6_050_000_000 + k * 100 + n


# Positions relative to the gene start.
_DEL_START, _DEL_END = 5_000, 50_000  # covers the CDS segment
_INSIDE_DEL = 20_000
_OUTSIDE_DEL = 80_000


def _cnv(k, seq_id, task_id, n=1, cn=1, origin=None, start=_DEL_START, end=_DEL_END, **kwargs):
    chromosome, base = _location(k)
    row = {
        "part": _PART,
        "seq_id": seq_id,
        "task_id": task_id,
        "cnv_id": _cnv_id(k, n),
        "chromosome": chromosome,
        "start": base + start,
        "end": base + end,
        "type": "LOSS" if cn is not None and cn < 2 else "GAIN",
        "filter": "PASS",
        "cn": cn,
        "cipos": None,
        "ciend": None,
        "gnomad_af": None,
        "parental_origin": origin,
    }
    return row | kwargs


def _snv(k, seq_id, task_id, n=1, position=_OUTSIDE_DEL, origin=None, **kwargs):
    row = {
        "part": _PART,
        "seq_id": seq_id,
        "task_id": task_id,
        "locus_id": _locus_id(k, n),
        "ad_ratio": 0.5,
        "gq": 30,
        "ad_total": 30,
        "ad_alt": 15,
        "zygosity": "HET",
        "filter": "PASS",
        "phased": False,
        "parental_origin": origin,
    }
    variant = {
        "locus_id": _locus_id(k, n),
        "chromosome": _location(k)[0],
        "start": _location(k)[1] + position,
        "gnomad_v3_af": None,
        "germline_pf_wgs_not_affected": None,
        "germline_pf_wxs_not_affected": None,
    }
    for key in list(kwargs):
        if key in variant:
            variant[key] = kwargs.pop(key)
    return row | kwargs, variant


def _consequence(k, n=1, transcript=None, consequences=("missense_variant",), impact="MODERATE", **kwargs):
    row = {
        "locus_id": _locus_id(k, n),
        "symbol": _symbol(k),
        "transcript_id": transcript or _transcript(k),
        "consequences": list(consequences),
        "vep_impact": impact,
        "spliceai_ds": None,
        "is_mane_select": True,
        "is_mane_plus": False,
    }
    return row | kwargs


# --- Scenarios -----------------------------------------------------------------------------------------------------

_CNVS = []
_SNVS = []
_CONSEQUENCES = []
_CNV_FREQUENCIES = []  # (cnv_id, pf_wgs_not_affected, pf_wxs_not_affected)
_EXTRA_CDS = []  # (k, transcript_id, is_mane_select, is_mane_plus_clinical)
_EXPECTED = set()  # (seq_id, snv_task_id, locus_id, cnv_task_id, cnv_id, symbol, status, status_rule)


def _add_snv(k, seq_id, task_id, n=1, consequence=None, **kwargs):
    occurrence, variant = _snv(k, seq_id, task_id, n, **kwargs)
    _SNVS.append((occurrence, variant))
    _CONSEQUENCES.append(consequence or _consequence(k, n))


def _expect(k, seq_id, snv_task, n, cnv_task, cnv_n, status, rule):
    _EXPECTED.add((seq_id, snv_task, _locus_id(k, n), cnv_task, _cnv_id(k, cnv_n), _symbol(k), status, rule))


def _trio_pair(k, n, cnv_n, status, rule):
    _expect(k, _TRIO, _TRIO_SNV, n, _TRIO_SLIVAR, cnv_n, status, rule)


# Gene 1, T1 and T2: SNVs inside a heterozygous deletion, whose breakpoints have a confidence interval of +-100.
_CNVS.append(_cnv(1, _TRIO, _TRIO_SLIVAR, origin="MOTHER", cipos=[-100, 100], ciend=[-100, 100]))
_HOM = {"position": _INSIDE_DEL, "zygosity": "HOM", "ad_ratio": 1.0, "ad_total": 15, "ad_alt": 15, "origin": "FATHER"}
_add_snv(1, _TRIO, _TRIO_SNV, 1, **_HOM)
_trio_pair(1, 1, 1, "HC", "T1")
_add_snv(1, _TRIO, _TRIO_SNV, 2, **(_HOM | {"position": _DEL_START + 100}))  # last base of the start interval
_trio_pair(1, 2, 1, "HC_CANDIDATE", "T2")
_add_snv(1, _TRIO, _TRIO_SNV, 3, **(_HOM | {"position": _DEL_START + 101}))  # first base after it
_trio_pair(1, 3, 1, "HC", "T1")
_add_snv(1, _TRIO, _TRIO_SNV, 4, **(_HOM | {"position": _DEL_END - 100}))  # first base of the end interval
_trio_pair(1, 4, 1, "HC_CANDIDATE", "T2")
_add_snv(1, _TRIO, _TRIO_SNV, 5, **(_HOM | {"ad_total": 14, "ad_alt": 14}))
_trio_pair(1, 5, 1, "HC_CANDIDATE", "T2")
_add_snv(1, _TRIO, _TRIO_SNV, 6, **(_HOM | {"ad_ratio": 0.89, "ad_total": 100, "ad_alt": 89}))
_trio_pair(1, 6, 1, "HC_CANDIDATE", "T2")
# A VAF of exactly 0.9, which the FLOAT column stores as 0.8999999762.
_add_snv(1, _TRIO, _TRIO_SNV, 10, **(_HOM | {"ad_ratio": 0.9, "ad_total": 20, "ad_alt": 18}))
_trio_pair(1, 10, 1, "HC", "T1")
_add_snv(1, _TRIO, _TRIO_SNV, 7, **(_HOM | {"zygosity": "UNK"}))
_trio_pair(1, 7, 1, "HC_CANDIDATE", "T2")
_add_snv(1, _TRIO, _TRIO_SNV, 8, **(_HOM | {"ad_ratio": None}))
_trio_pair(1, 8, 1, "HC_CANDIDATE", "T2")
# Outside the deletion, in the same gene: the trio rows apply, here trans (T5).
_add_snv(1, _TRIO, _TRIO_SNV, 9, origin="FATHER")
_trio_pair(1, 9, 1, "HC", "T5")

# Gene 2, T5a: a gain in trans with one breakpoint inside the gene. The SNV is inside it, but CN = 3 is not a
# deletion.
_CNVS.append(_cnv(2, _TRIO, _TRIO_SLIVAR, cn=3, origin="FATHER", end=500_000))
_add_snv(2, _TRIO, _TRIO_SNV, origin="MOTHER", position=_INSIDE_DEL)
_trio_pair(2, 1, 1, "HC_CANDIDATE", "T5a")

# Gene 20, T5: a gain in trans with both breakpoints inside the gene.
_CNVS.append(_cnv(20, _TRIO, _TRIO_SLIVAR, cn=3, origin="FATHER"))
_add_snv(20, _TRIO, _TRIO_SNV, origin="MOTHER")
_trio_pair(20, 1, 1, "HC", "T5")

# Gene 3, T6: both inherited from the mother (cis), not reported.
_CNVS.append(_cnv(3, _TRIO, _TRIO_SLIVAR, origin="MOTHER"))
_add_snv(3, _TRIO, _TRIO_SNV, origin="MOTHER")

# Gene 4, T4: a de novo CNV, with an inherited SNV and with an ambiguous one.
_CNVS.append(_cnv(4, _TRIO, _TRIO_SLIVAR, origin="DENOVO"))
_add_snv(4, _TRIO, _TRIO_SNV, 1, origin="MOTHER")
_trio_pair(4, 1, 1, "HC_CANDIDATE", "T4")
_add_snv(4, _TRIO, _TRIO_SNV, 2, origin="AMBIGUOUS")
_trio_pair(4, 2, 1, "HC_CANDIDATE", "T4")

# Gene 5, T4: an uncertain origin that would be trans if it were certain.
_CNVS.append(_cnv(5, _TRIO, _TRIO_SLIVAR, origin="MOTHER"))
_add_snv(5, _TRIO, _TRIO_SNV, origin="POSSIBLE_FATHER")
_trio_pair(5, 1, 1, "HC_CANDIDATE", "T4")

# Gene 6, T3 in a trio: a slivar CNV with no origin.
_CNVS.append(_cnv(6, _TRIO, _TRIO_SLIVAR, origin=None))
_add_snv(6, _TRIO, _TRIO_SNV, origin="FATHER")
_trio_pair(6, 1, 1, "HC_CANDIDATE", "T3")

# Gene 7, P2: a deletion inside the gene that misses its CDS (UTR or intron only).
_CNVS.append(_cnv(7, _TRIO, _TRIO_SLIVAR, origin="MOTHER", start=20_000, end=30_000))
_add_snv(7, _TRIO, _TRIO_SNV, origin="FATHER")

# Gene 8, C2: a gain that contains the whole gene.
_CNVS.append(_cnv(8, _TRIO, _TRIO_SLIVAR, cn=4, origin="MOTHER", start=-100_000, end=200_000))
_add_snv(8, _TRIO, _TRIO_SNV, origin="FATHER")

# Gene 9, C1 and C2: CN = 0, CN = 2 and no CN.
_CNVS.append(_cnv(9, _TRIO, _TRIO_SLIVAR, 1, cn=0, origin="MOTHER"))
_CNVS.append(_cnv(9, _TRIO, _TRIO_SLIVAR, 2, cn=2, origin="MOTHER"))
_CNVS.append(_cnv(9, _TRIO, _TRIO_SLIVAR, 3, cn=None, origin="MOTHER"))
_add_snv(9, _TRIO, _TRIO_SNV, origin="FATHER")

# Gene 10, C3, C4, Q1 on the CNV: frequencies at 0.05 fail, the frequency of the other strategy does not count.
_CNVS.append(_cnv(10, _TRIO, _TRIO_SLIVAR, 1, origin="MOTHER"))
_CNV_FREQUENCIES.append((_cnv_id(10, 1), 0.05, None))
_CNVS.append(_cnv(10, _TRIO, _TRIO_SLIVAR, 2, origin="MOTHER", gnomad_af=0.05))
_CNVS.append(_cnv(10, _TRIO, _TRIO_SLIVAR, 3, origin="MOTHER", filter="LowQual"))
_CNVS.append(_cnv(10, _TRIO, _TRIO_SLIVAR, 4, origin="MOTHER", gnomad_af=0.049))
_CNV_FREQUENCIES.append((_cnv_id(10, 4), 0.049, 0.9))
_add_snv(10, _TRIO, _TRIO_SNV, origin="FATHER")
_trio_pair(10, 1, 4, "HC", "T5")

# Gene 11, P1, S1, S2, Q1 on the SNV, against one deletion.
_CNVS.append(_cnv(11, _TRIO, _TRIO_SLIVAR, origin="MOTHER"))
_EXTRA_CDS.append((11, _transcript(11, 2), False, True))  # its MANE Plus Clinical transcript
_add_snv(11, _TRIO, _TRIO_SNV, 1, origin="FATHER", gnomad_v3_af=0.05)
_add_snv(11, _TRIO, _TRIO_SNV, 2, origin="FATHER", germline_pf_wgs_not_affected=0.05)
_add_snv(11, _TRIO, _TRIO_SNV, 3, origin="FATHER", gnomad_v3_af=0.049, germline_pf_wxs_not_affected=0.5)
_trio_pair(11, 3, 1, "HC", "T5")
_add_snv(11, _TRIO, _TRIO_SNV, 4, origin="FATHER", gq=19)
_add_snv(11, _TRIO, _TRIO_SNV, 5, origin="FATHER", filter="LowQual")
_add_snv(11, _TRIO, _TRIO_SNV, 6, origin="FATHER", ad_alt=2)
_SYNONYMOUS = {"consequences": ("synonymous_variant",), "impact": "LOW"}
_add_snv(11, _TRIO, _TRIO_SNV, 7, origin="FATHER", consequence=_consequence(11, 7, **_SYNONYMOUS))
_add_snv(11, _TRIO, _TRIO_SNV, 8, origin="FATHER", consequence=_consequence(11, 8, spliceai_ds=0.21, **_SYNONYMOUS))
_trio_pair(11, 8, 1, "HC", "T5")
# SpliceAI at 0.2 fails, though the FLOAT column stores it as 0.2000000030.
_add_snv(11, _TRIO, _TRIO_SNV, 9, origin="FATHER", consequence=_consequence(11, 9, spliceai_ds=0.2, **_SYNONYMOUS))
_add_snv(
    11,
    _TRIO,
    _TRIO_SNV,
    10,
    origin="FATHER",
    consequence=_consequence(11, 10, consequences=("splice_region_variant", "intron_variant"), impact="LOW"),
)
_trio_pair(11, 10, 1, "HC", "T5")
_add_snv(
    11,
    _TRIO,
    _TRIO_SNV,
    11,
    origin="FATHER",
    consequence=_consequence(11, 11, transcript="ENST00000605999", is_mane_select=False),
)
# On both MANE transcripts of the gene: one row.
_add_snv(11, _TRIO, _TRIO_SNV, 12, origin="FATHER")
_CONSEQUENCES.append(_consequence(11, 12, transcript=_transcript(11, 2), is_mane_select=False, is_mane_plus=True))
_trio_pair(11, 12, 1, "HC", "T5")
# On the MANE Plus Clinical transcript only.
_add_snv(
    11,
    _TRIO,
    _TRIO_SNV,
    13,
    origin="FATHER",
    consequence=_consequence(11, 13, transcript=_transcript(11, 2), is_mane_select=False, is_mane_plus=True),
)
_trio_pair(11, 13, 1, "HC", "T5")

# Gene 12, CNV set: a DRAGEN CNV of a sequencing that has a slivar set never pairs.
_CNVS.append(_cnv(12, _TRIO, _TRIO_DRAGEN))
_add_snv(12, _TRIO, _TRIO_SNV, origin="FATHER")

# Gene 13, X1: a girl keeps her chrX pairs.
_CNVS.append(_cnv(_X_GENE, _TRIO, _TRIO_SLIVAR, origin="MOTHER"))
_add_snv(_X_GENE, _TRIO, _TRIO_SNV, origin="FATHER")
_trio_pair(_X_GENE, 1, 1, "HC", "T5")

# Gene 14, X1: no pair on chrY.
_CNVS.append(_cnv(_Y_GENE, _TRIO, _TRIO_SLIVAR, origin="MOTHER"))
_add_snv(_Y_GENE, _TRIO, _TRIO_SNV, origin="FATHER")

# Gene 15, T3: the solo boy, DRAGEN set, no origin on either side.
_CNVS.append(_cnv(15, _SOLO, _SOLO_DRAGEN))
_add_snv(15, _SOLO, _SOLO_SNV)
_expect(15, _SOLO, _SOLO_SNV, 1, _SOLO_DRAGEN, 1, "HC_CANDIDATE", "T3")

# Gene 16, X1: no chrX pair for a boy outside the PARs.
_CNVS.append(_cnv(_SOLO_X_GENE, _SOLO, _SOLO_DRAGEN))
_add_snv(_SOLO_X_GENE, _SOLO, _SOLO_SNV)

# Gene 17, X1: a boy keeps his PAR1 pairs.
_CNVS.append(_cnv(_SOLO_PAR_GENE, _SOLO, _SOLO_DRAGEN))
_add_snv(_SOLO_PAR_GENE, _SOLO, _SOLO_SNV)
_expect(_SOLO_PAR_GENE, _SOLO, _SOLO_SNV, 1, _SOLO_DRAGEN, 1, "HC_CANDIDATE", "T3")

# Gene 18: the mother is not a proband. Gene 19: a proband of another tenant.
_CNVS.append(_cnv(18, _MOTHER, _MOTHER_DRAGEN))
_add_snv(18, _MOTHER, _TRIO_SNV)
_CNVS.append(_cnv(19, _OTHER, _OTHER_DRAGEN))
_add_snv(19, _OTHER, _OTHER_SNV)

_GENES = range(1, 21)


# --- Fixture -------------------------------------------------------------------------------------------------------


def _literal(value):
    """Test constants only, rendered into the statement: the driver has no array parameter."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, list | tuple):
        return "[" + ", ".join(_literal(v) for v in value) + "]"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return repr(value)


def _insert(cursor, table, rows):
    columns = list(rows[0])
    values = ", ".join("(" + ", ".join(_literal(row[c]) for c in columns) + ")" for row in rows)
    cursor.execute(f"INSERT INTO {table} ({', '.join(f'`{c}`' for c in columns)}) VALUES {values}")


def _create(cursor, subdir, table_name, mapping):
    with open(os.path.join(_SQL_DIR, subdir, "init", f"{table_name}_create_table.sql")) as f_in:
        cursor.execute(jinja2.Template(f_in.read()).render({"mapping": mapping}))


def _render(sql_file, mapping):
    with open(os.path.join(_SQL_DIR, "radiant", sql_file)) as f_in:
        return jinja2.Template(f_in.read()).render({"mapping": mapping})


def _cds_rows():
    rows = [(k, _transcript(k), True, False) for k in _GENES] + _EXTRA_CDS
    return [
        {
            "chromosome": _location(k)[0],
            "start": _location(k)[1] + 10_000,
            "end": _location(k)[1] + 10_200,
            "gene_id": _gene_id(k),
            "transcript_id": transcript,
            "strand": "+",
            "is_mane_select": mane_select,
            "is_mane_plus_clinical": mane_plus,
        }
        for k, transcript, mane_select, mane_plus in rows
    ]


def _cleanup(cursor, mapping):
    seq_ids = ", ".join(str(seq_id) for seq_id in (_TRIO, _SOLO, _MOTHER, _OTHER))
    gene_ids = ", ".join(_literal(_gene_id(k)) for k in _GENES)
    locus_ids = ", ".join(str(snv["locus_id"]) for _, snv in _SNVS)
    cnv_ids = ", ".join(str(cnv_id) for cnv_id, _, _ in _CNV_FREQUENCIES)
    cursor.execute(f"DELETE FROM {mapping['starrocks_staging_sequencing_experiment']} WHERE seq_id IN ({seq_ids})")
    for table in ("starrocks_germline_snv_occurrence", "starrocks_germline_cnv_occurrence"):
        cursor.execute(f"DELETE FROM {mapping[table]} WHERE part = {_PART}")
    cursor.execute(f"DELETE FROM {mapping['starrocks_snv_variant']} WHERE locus_id IN ({locus_ids})")
    cursor.execute(f"DELETE FROM {mapping['starrocks_snv_consequence']} WHERE locus_id IN ({locus_ids})")
    cursor.execute(f"DELETE FROM {mapping['starrocks_germline_cnv_variant_frequency']} WHERE cnv_id IN ({cnv_ids})")
    cursor.execute(f"DELETE FROM {mapping['starrocks_ensembl_gene']} WHERE gene_id IN ({gene_ids})")
    # Only this test fills these two.
    cursor.execute(f"TRUNCATE TABLE {mapping['starrocks_ensembl_cds']}")
    cursor.execute(f"TRUNCATE TABLE {mapping['starrocks_germline_snv_cnv_comphet']}")


def _run(cursor, mapping):
    cursor.execute(_render("germline_snv_cnv_comphet_insert.sql", mapping), {"tenant_code": _TENANT})
    cursor.execute(
        "SELECT seq_id, snv_task_id, locus_id, cnv_task_id, cnv_id, symbol, status, status_rule, part "
        f"FROM {mapping['starrocks_germline_snv_cnv_comphet']}"
    )
    return cursor.fetchall()


@pytest.fixture
def seeded(starrocks_session, radiant_mapping):
    mapping = radiant_mapping
    with starrocks_session.cursor() as cursor:
        for subdir, table in (
            ("radiant", "staging_sequencing_experiment"),
            ("radiant", "germline_snv_occurrence"),
            ("radiant", "snv_variant"),
            ("radiant", "snv_consequence"),
            ("radiant", "germline_cnv_occurrence"),
            ("radiant", "germline_cnv_variant_frequency"),
            ("radiant", "germline_snv_cnv_comphet"),
            ("open_data", "ensembl_cds"),
            ("open_data", "ensembl_gene"),
        ):
            _create(cursor, subdir, table, mapping)
        _cleanup(cursor, mapping)

        _insert(
            cursor,
            mapping["starrocks_staging_sequencing_experiment"],
            [
                {
                    "case_id": case_id,
                    "seq_id": seq_id,
                    "task_id": task_id,
                    "task_type": task_type,
                    "part": _PART,
                    "analysis_type": "germline",
                    "patient_id": f"p{seq_id}",
                    "experimental_strategy": "wgs",
                    "sex": sex,
                    "family_role": role,
                    "affected_status": "affected",
                    "tenant_code": tenant,
                }
                for case_id, seq_id, task_id, task_type, sex, role, tenant in _STAGING
            ],
        )
        _insert(cursor, mapping["starrocks_germline_snv_occurrence"], [occurrence for occurrence, _ in _SNVS])
        _insert(cursor, mapping["starrocks_snv_variant"], [variant for _, variant in _SNVS])
        _insert(cursor, mapping["starrocks_snv_consequence"], _CONSEQUENCES)
        _insert(cursor, mapping["starrocks_germline_cnv_occurrence"], _CNVS)
        _insert(
            cursor,
            mapping["starrocks_germline_cnv_variant_frequency"],
            [{"cnv_id": c, "pf_wgs_not_affected": wgs, "pf_wxs_not_affected": wxs} for c, wgs, wxs in _CNV_FREQUENCIES],
        )
        _insert(cursor, mapping["starrocks_ensembl_cds"], _cds_rows())
        _insert(
            cursor,
            mapping["starrocks_ensembl_gene"],
            [
                {
                    "gene_id": _gene_id(k),
                    "chromosome": _location(k)[0],
                    "start": _location(k)[1],
                    "end": _location(k)[1] + 100_000,
                    "name": _symbol(k),
                }
                for k in _GENES
            ],
        )

        yield cursor, mapping

        _cleanup(cursor, mapping)


def test_every_pair_and_only_those_with_the_status_of_its_rule(seeded):
    rows = _run(*seeded)
    assert {row[:8] for row in rows} == _EXPECTED
    assert len(rows) == len(_EXPECTED), "a pair is listed twice"
    assert {row[8] for row in rows} == {_PART}


def test_a_rebuild_replaces_the_pairs_and_follows_the_occurrences(seeded):
    """AC4: a second run lists the same pairs once, and a SNV that is gone loses its pair."""
    cursor, mapping = seeded
    assert len(_run(cursor, mapping)) == len(_EXPECTED)

    cursor.execute(f"DELETE FROM {mapping['starrocks_germline_snv_occurrence']} WHERE locus_id = {_locus_id(2)}")
    rows = _run(cursor, mapping)

    assert len(rows) == len(_EXPECTED) - 1
    assert _locus_id(2) not in {row[2] for row in rows}
