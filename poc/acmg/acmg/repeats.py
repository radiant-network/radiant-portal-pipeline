"""UCSC simpleRepeat intervals (Tandem Repeats Finder), from the ETL's IGV track under s3://<bucket>/repeats/.
PM4 and BP3 read them: an in-frame indel inside a tandem repeat is BP3, not PM4 (ACMG 2015).
"""

import gzip

import polars as pl

FILE = "repeats/hg38.simpleRepeat.gff3.gz"
BIN = 10_000
SCHEMA = {"chromosome": pl.String, "bin": pl.Int64, "start": pl.Int64, "end": pl.Int64}


def intervals(gff3_gz: bytes) -> pl.DataFrame:
    """One row per 10 kb bin each interval touches, so that a position lookup is an equi-join on (chromosome, bin).
    GFF3 coordinates: 1-based, inclusive."""
    gff = pl.read_csv(
        gzip.decompress(gff3_gz), separator="\t", has_header=False, comment_prefix="#", quote_char=None,
        columns=[0, 3, 4], new_columns=["chromosome", "start", "end"],
    )  # fmt: skip
    return (
        gff.with_columns(
            chromosome=pl.col("chromosome").str.replace("^chr", ""),
            bin=pl.int_ranges(pl.col("start") // BIN, pl.col("end") // BIN + 1),
        )
        .explode("bin")
        .select(list(SCHEMA))
        .cast(SCHEMA)
    )
