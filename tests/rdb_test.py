import pandas as pd
import pytest

from dataretrieval.rdb import extract_rdb_comment, read_rdb

# A minimally complete RDB: comment block, header row, format-spec row,
# data rows. Both NWIS responses and ratings RDBs share this shape.
_BASIC_RDB = """\
# header line one
# header line two
agency_cd\tsite_no\tINDEP\tDEP
5s\t15s\t10n\t10n
USGS\t01104475\t0.10\t0.0
USGS\t01104475\t0.20\t0.5
USGS\t01104475\t0.30\t1.2
"""


def test_read_rdb_parses_basic_shape():
    df = read_rdb(_BASIC_RDB)
    assert list(df.columns) == ["agency_cd", "site_no", "INDEP", "DEP"]
    assert len(df) == 3
    assert df["INDEP"].tolist() == [0.10, 0.20, 0.30]


def test_read_rdb_dtype_hints_applied():
    """Caller-supplied dtype hints are forwarded to pandas; unknown names ignored."""
    df = read_rdb(_BASIC_RDB, dtypes={"site_no": str, "DEP": float, "unknown": int})
    # Without the str hint, pandas would parse "01104475" as int and drop the
    # leading zero. Check the values, because the dtype name varies across
    # pandas versions (object, StringDtype, etc.).
    assert df["site_no"].iloc[0] == "01104475"
    assert df["DEP"].dtype == float


def test_read_rdb_detects_code_columns():
    """Code columns are read as text from the header, without a caller hint.

    ``huc_cd`` is the case that motivated this: NWIS sends ``02060005`` and
    pandas inferred ``2060005``. ``_cd`` is the RDB abbreviation of "code".
    """
    rdb = (
        "# a comment\n"
        "huc_cd\tstate_cd\tcounty_cd\tdec_lat_va\n"
        "8s\t2s\t3s\t10n\n"
        "02060005\t09\t025\t38.99\n"
    )

    df = read_rdb(rdb)

    assert df["huc_cd"].iloc[0] == "02060005"
    assert df["state_cd"].iloc[0] == "09"
    assert df["county_cd"].iloc[0] == "025"
    assert df["dec_lat_va"].iloc[0] == 38.99


def test_read_rdb_empty_when_only_comments():
    """All-comments input is a legitimate "no data" response and returns an
    empty frame."""
    df = read_rdb("# only a comment\n# and another\n")
    assert isinstance(df, pd.DataFrame)
    assert df.empty


def test_read_rdb_raises_on_html_response():
    """If the service returns an HTML error page, raise."""
    with pytest.raises(ValueError, match="HTML"):
        read_rdb("<html><body>Service Unavailable</body></html>")
    with pytest.raises(ValueError, match="HTML"):
        read_rdb("<!DOCTYPE html>\n<html>...")


def test_extract_rdb_comment_returns_only_hash_lines():
    comments = extract_rdb_comment(_BASIC_RDB)
    assert comments == ["# header line one", "# header line two"]


def test_extract_rdb_comment_empty_when_no_comments():
    assert extract_rdb_comment("a\tb\n1\t2\n") == []


def test_read_rdb_refuses_a_row_with_more_fields_than_the_header():
    """pandas reads the surplus leading field as the index, which moves every
    value one column to the left with no error."""
    with pytest.raises(ValueError, match="row 2 has 3 fields.*names 2 columns"):
        read_rdb("# c\na\tb\n5s\t5s\n1\t2\n1\t2\t3\n")


def test_read_rdb_refuses_an_empty_header_field_before_a_named_column():
    """Without the check, the unnamed column's ``2`` is returned as ``b``."""
    with pytest.raises(ValueError, match="header field 2 is empty"):
        read_rdb("a\t\tb\n5s\t5s\t5s\n1\t2\t\n")


def test_read_rdb_ignores_empty_fields_after_the_last_column():
    """A trailing tab adds an empty field, which holds no value to misplace."""
    df = read_rdb("a\tb\t\n5s\t5s\t\n1\t2\t\n3\t4\t\n")

    assert list(df.columns) == ["a", "b"]
    assert df.to_numpy().tolist() == [[1, 2], [3, 4]]
    assert df.index.tolist() == [0, 1]


def test_read_rdb_skips_comment_lines_after_the_header():
    df = read_rdb("a\tb\n# c\n5s\t5s\n1\t2\n# another\n3\t4\n")

    assert df.to_numpy().tolist() == [[1, 2], [3, 4]]


def test_read_rdb_keeps_a_number_sign_inside_a_value():
    df = read_rdb("a\tb\n5s\t5s\n1\tWELL #3\n")

    assert df["b"].tolist() == ["WELL #3"]


def test_read_rdb_reads_quotes_as_text():
    """RDB has no quoting, so an unbalanced quote is part of a station name."""
    df = read_rdb('a\tb\n5s\t5s\n1\t"OLD" MILL CR\n2\tWELL 6" CASING\n3\t"X\n')

    assert df["b"].tolist() == ['"OLD" MILL CR', 'WELL 6" CASING', '"X']


@pytest.mark.parametrize("end", ["\n", "\r\n", "\r"])
def test_read_rdb_splits_rows_only_at_line_endings(end):
    """``str.splitlines`` also splits at characters such as ``\\x85``."""
    lines = ["# c", "a\tb\tc", "5s\t5s\t5s", "1\tMILL\x85CR\t7", "2\tX\x0cY\t8"]

    df = read_rdb(end.join(lines) + end)

    assert df.to_numpy().tolist() == [[1, "MILL\x85CR", 7], [2, "X\x0cY", 8]]


def test_read_rdb_fills_a_short_row_with_missing_values():
    df = read_rdb("a\tb\n5s\t5s\n1\t2\n3\n")

    assert df["a"].tolist() == [1, 3]
    assert df["b"].isna().tolist() == [False, True]


def test_read_rdb_with_no_data_rows_keeps_the_columns():
    df = read_rdb("a\tb\n5s\t5s\n")

    assert list(df.columns) == ["a", "b"]
    assert df.empty
