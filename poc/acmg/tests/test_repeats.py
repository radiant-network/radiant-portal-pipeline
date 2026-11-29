import gzip

from acmg import repeats

GFF3 = b"##gff-version 3\nchr1\tTRF\ttandem_repeat\t9990\t10020\t50\t.\t.\tID=a\nchrX\tTRF\ttandem_repeat\t5\t20\t9\t.\t.\tID=b\n"


def test_intervals_get_one_row_per_bin_they_touch():
    rows = repeats.intervals(gzip.compress(GFF3))
    assert rows.rows() == [("1", 0, 9990, 10020), ("1", 1, 9990, 10020), ("X", 0, 5, 20)]
