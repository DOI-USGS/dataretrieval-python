import functools
from datetime import timedelta
from types import SimpleNamespace
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import pandas as pd
import pytest

from dataretrieval.ogc.filters import (
    _check_numeric_filter_pitfall,
    _cql_text_literal,
    _split_top_level_or,
)
from dataretrieval.ogc.requests import (
    _construct_api_requests as _construct_api_requests_explicit,
)
from dataretrieval.waterdata import get_continuous
from dataretrieval.waterdata.utils import OGC_API_URL

# Bind the target API explicitly, the way ``get_ogc_data`` does, so the
# direct construction tests below exercise the real builder.
_construct_api_requests = functools.partial(
    _construct_api_requests_explicit, base_url=OGC_API_URL
)


def _query_params(prepared_request):
    return parse_qs(urlsplit(str(prepared_request.url)).query)


def _fake_prepared_request(url="https://example.test"):
    """Stand-in for the object ``_construct_api_requests`` returns.

    Has ``content`` because the planner sizes candidate chunks as
    ``len(url) + len(content)``, and with the builder bound per call, the
    planner measures a patched builder.
    """
    return SimpleNamespace(url=url, method="GET", headers={}, content=b"")


def _fake_response(url="https://example.test", elapsed_ms=1):
    """Stand-in for the response object ``_walk_pages`` returns."""
    return SimpleNamespace(
        url=url,
        elapsed=timedelta(milliseconds=elapsed_ms),
        headers={},
    )


def test_cql_text_literal_quotes_a_value_the_api_reads():
    """The API rejects the CQL2 ``''`` escape, so a value containing ``'`` is
    double-quoted, and one containing both quote characters is rejected."""
    assert _cql_text_literal("USGS-01646500", remedy="") == "'USGS-01646500'"
    assert _cql_text_literal("O'Brien", remedy="") == '"O\'Brien"'
    with pytest.raises(ValueError, match="contains both .* Do this.$"):
        _cql_text_literal("a'b\"c", remedy="Do this.")


def test_split_top_level_or_simple():
    parts = _split_top_level_or("A OR B OR C")
    assert parts == ["A", "B", "C"]


def test_split_top_level_or_case_insensitive():
    assert _split_top_level_or("A or B Or C") == ["A", "B", "C"]


def test_split_top_level_or_respects_parens():
    assert _split_top_level_or("(A OR B) OR (C OR D)") == ["(A OR B)", "(C OR D)"]


def test_split_top_level_or_respects_quotes():
    expr = "name = 'foo OR bar' OR id = 1"
    assert _split_top_level_or(expr) == ["name = 'foo OR bar'", "id = 1"]


def test_split_top_level_or_handles_doubled_quote_escape():
    """CQL text escapes a single quote inside a literal as ``''``. The
    two quotes are adjacent, so the scanner's escape-unaware toggle-on-quote
    logic happens to return to the correct state with nothing between the
    toggles to misclassify. Pin that behavior so a future refactor
    can't regress it."""
    cases = [
        ("name = 'O''Reilly OR Co' OR id = 1", ["name = 'O''Reilly OR Co'", "id = 1"]),
        ("name = 'It''s' OR id = 1", ["name = 'It''s'", "id = 1"]),
        (
            "name = 'alpha ''or'' beta' OR id = 1",
            ["name = 'alpha ''or'' beta'", "id = 1"],
        ),
        ("'x'' OR ''y' OR id = 1", ["'x'' OR ''y'", "id = 1"]),
    ]
    for expr, expected in cases:
        assert _split_top_level_or(expr) == expected, expr


def test_split_top_level_or_single_clause():
    assert _split_top_level_or("time >= '2023-01-01T00:00:00Z'") == [
        "time >= '2023-01-01T00:00:00Z'"
    ]


def test_construct_filter_passes_filter_and_filter_lang():
    """``filter`` passes through, and the kwarg ``filter_lang`` is sent as the
    URL key ``filter-lang``. The collection changes only the URL path."""
    req = _construct_api_requests(
        collection="daily",
        filter="value > 0",
        filter_lang="cql-text",
    )
    qs = _query_params(req)
    assert qs["filter"] == ["value > 0"]
    assert qs["filter-lang"] == ["cql-text"]
    assert "filter_lang" not in qs


def _filter_chunking_clauses(n: int = 300) -> str:
    """Stock long filter used by the end-to-end fan-out tests below."""
    clause = (
        "(time >= '2023-01-{day:02d}T00:00:00Z' "
        "AND time <= '2023-01-{day:02d}T00:30:00Z')"
    )
    return " OR ".join(clause.format(day=(i % 28) + 1) for i in range(n))


def _filter_size_aware_build(**kwargs):
    """Fake ``_construct_api_requests`` whose returned URL length scales
    with the request's ``filter`` value, so the joint planner
    triggers chunking on long filters."""
    return _fake_prepared_request(
        url=f"https://example.test/?filter={kwargs.get('filter', '')}",
    )


def test_long_filter_fans_out_into_multiple_requests():
    """An oversized top-level OR filter triggers multiple HTTP
    chunks via the joint planner; every original clause is
    preserved across chunks; results concatenate to one row per
    chunk given the one-row-per-chunk mock."""
    expr = _filter_chunking_clauses()
    sent_filters: list[str] = []

    async def fake_walk_pages(*, geopd, req, include_geometry=True, row_cap=None):
        idx = len(sent_filters)
        sent_filters.append(_query_params(req).get("filter", [None])[0])
        return pd.DataFrame({"id": [f"chunk-{idx}"], "value": [idx]}), _fake_response()

    with (
        mock.patch(
            "dataretrieval.ogc.engine._construct_api_requests",
            side_effect=_filter_size_aware_build,
        ),
        mock.patch(
            "dataretrieval.ogc.engine._walk_pages",
            side_effect=fake_walk_pages,
        ),
    ):
        df, _ = get_continuous(
            monitoring_location_id="USGS-07374525",
            parameter_code="72255",
            filter=expr,
            filter_lang="cql-text",
        )

    expected_parts = _split_top_level_or(expr)
    assert len(sent_filters) > 1
    rejoined_parts: list[str] = []
    for chunk in sent_filters:
        rejoined_parts.extend(_split_top_level_or(chunk))
    assert rejoined_parts == expected_parts
    assert len(df) == len(sent_filters)


def test_long_filter_deduplicates_cross_chunk_overlap():
    """Features returned by multiple chunks with the same ``id``
    are deduplicated in the concatenated result."""
    expr = _filter_chunking_clauses()
    call_count = {"n": 0}

    async def fake_walk_pages(*_args, **_kwargs):
        call_count["n"] += 1
        return (
            pd.DataFrame({"id": ["shared-feature"], "value": [1]}),
            _fake_response(),
        )

    with (
        mock.patch(
            "dataretrieval.ogc.engine._construct_api_requests",
            side_effect=_filter_size_aware_build,
        ),
        mock.patch(
            "dataretrieval.ogc.engine._walk_pages",
            side_effect=fake_walk_pages,
        ),
    ):
        df, _ = get_continuous(
            monitoring_location_id="USGS-07374525",
            parameter_code="72255",
            filter=expr,
            filter_lang="cql-text",
        )

    assert call_count["n"] > 1  # chunking must have happened
    assert len(df) == 1  # dedup by ``id`` collapses the duplicates


def test_empty_chunks_do_not_downgrade_geodataframe():
    """A mix of empty and non-empty chunk responses must not
    downgrade a GeoDataFrame-typed result to a plain DataFrame.
    ``_get_resp_data`` returns ``pd.DataFrame()`` on empty responses,
    which would otherwise strip geometry/CRS from the concatenated
    output."""
    pytest.importorskip("geopandas")
    import geopandas as gpd
    from shapely.geometry import Point

    expr = _filter_chunking_clauses()
    call_count = {"n": 0}

    async def fake_walk_pages(*_args, **_kwargs):
        call_count["n"] += 1
        if call_count["n"] == 2:
            return pd.DataFrame(), _fake_response()
        return (
            gpd.GeoDataFrame(
                {"id": [f"feat-{call_count['n']}"], "value": [call_count["n"]]},
                geometry=[Point(call_count["n"], call_count["n"])],
                crs="EPSG:4326",
            ),
            _fake_response(),
        )

    with (
        mock.patch(
            "dataretrieval.ogc.engine._construct_api_requests",
            side_effect=_filter_size_aware_build,
        ),
        mock.patch(
            "dataretrieval.ogc.engine._walk_pages",
            side_effect=fake_walk_pages,
        ),
    ):
        df, _ = get_continuous(
            monitoring_location_id="USGS-07374525",
            parameter_code="72255",
            filter=expr,
            filter_lang="cql-text",
        )

    assert isinstance(df, gpd.GeoDataFrame)
    assert "geometry" in df.columns
    assert df.crs is not None


def test_cql_json_filter_is_not_chunked():
    """Chunking applies only to cql-text; cql-json is passed through unchanged."""
    clause = "(time >= '2023-01-01T00:00:00Z' AND time <= '2023-01-01T00:30:00Z')"
    expr = " OR ".join([clause] * 300)
    sent_filters = []

    def fake_construct_api_requests(**kwargs):
        sent_filters.append(kwargs.get("filter"))
        return _fake_prepared_request()

    walk = mock.AsyncMock(
        return_value=(
            pd.DataFrame({"id": ["row-1"], "value": [1]}),
            _fake_response(),
        )
    )
    with (
        mock.patch(
            "dataretrieval.ogc.engine._construct_api_requests",
            side_effect=fake_construct_api_requests,
        ),
        mock.patch("dataretrieval.ogc.engine._walk_pages", new=walk),
    ):
        get_continuous(
            monitoring_location_id="USGS-07374525",
            parameter_code="72255",
            filter=expr,
            filter_lang="cql-json",
        )

    # The planner sizes through the (patched) builder and the fetch builds through it
    # again; every call must include the caller's cql-json filter verbatim and unsplit,
    # and exactly one chunk is fetched.
    assert sent_filters and set(sent_filters) == {expr}
    assert walk.await_count == 1


@pytest.mark.parametrize(
    "expr",
    [
        # The motivating case: numeric-valued string field
        "value >= 1000",
        "value > 1000",
        "value <= 1000",
        "value < 1000",
        "value = 1000",
        "value != 1000",
        "value >= 1000.5",
        "value >= -50",
        # Zero-padded codes: `parameter_code = 60` matches nothing
        # because the real values are all zero-padded like `'00060'`
        "parameter_code = 60",
        # Scientific notation: floats expressed as 1e5, 1.5e-3
        "value > 1e5",
        "value >= 2.5E+3",
        "value < 1.5e-3",
        # Leading-dot decimals (``.5`` is a fraction)
        "value > .5",
        "value >= -.5",
        "value < .5e-3",
        # ``IN`` list form: same pitfall, common pattern for codes
        "parameter_code IN (60, 61)",
        "statistic_id in (11)",  # case-insensitive, single-element
        # ``NOT IN`` with numbers: same pitfall via negation
        "parameter_code not in (60, 61)",
        # ``BETWEEN`` range form: same pitfall
        "value BETWEEN 5 AND 10",
        # ``NOT BETWEEN`` with numbers
        "channel_flow not between 50 and 150",
        # Composite expressions
        "time >= '2023-01-01T00:00:00Z' AND value >= 1000",
        "value > 1000 OR value < 0",
        # Reverse (literal on the left)
        "1000 <= value",
        "60 = parameter_code",
    ],
)
def test_check_numeric_filter_pitfall_raises(expr):
    """Unquoted numeric comparisons against any field resolve
    lexicographically on this API (every queryable is string-typed),
    so reject them with a clear message before the request is sent."""
    with pytest.raises(ValueError, match="lexicographic"):
        _check_numeric_filter_pitfall(expr)


@pytest.mark.parametrize(
    "expr",
    [
        # Quoted literals: caller has opted into string comparison
        "value >= '1000'",
        "parameter_code = '00060'",
        # Pure string comparisons
        "time >= '2023-01-01T00:00:00Z' AND time <= '2023-01-02T00:00:00Z'",
        "monitoring_location_id = 'USGS-02238500'",
        "qualifier IN ('A', 'P')",
        "value BETWEEN '1' AND '9'",
        # Pitfall identifiers appearing only inside string literals
        "monitoring_location_id = 'USGS-value >= 1000'",
        "note = 'quoted: value IN (10, 20) within literal'",
        # CQL escape-quote (``O''Reilly``) within a quoted literal
        "name = 'O''Reilly 1000'",
        # Identifiers that start with "NOT" (e.g. ``NOTES``) must not be
        # mistakenly treated as the CQL negation keyword
        "NOTES = 'hello'",
        "NOTE_VAL LIKE 'anything%'",
    ],
)
def test_check_numeric_filter_pitfall_allows(expr):
    """Quoted literals and comparisons that don't pair a field with an
    unquoted numeric literal must not trigger the check."""
    _check_numeric_filter_pitfall(expr)  # must not raise


@pytest.mark.parametrize(
    "expr,field,op",
    [
        ("value NOT IN (1, 2)", "value", "NOT IN"),
        ("parameter_code NOT IN (60, 61)", "parameter_code", "NOT IN"),
        ("value IN (1, 2)", "value", "IN"),
        ("value NOT BETWEEN 0 AND 10", "value", "NOT BETWEEN"),
        ("channel_flow between 100 and 500", "channel_flow", "BETWEEN"),
    ],
)
def test_pitfall_error_names_real_field_not_NOT_keyword(expr, field, op):
    """The CQL keyword ``NOT`` must not be reported as the offending field.
    The error should identify the column and include ``NOT`` as
    part of the operator form so the caller knows what to quote."""
    with pytest.raises(ValueError) as exc:
        _check_numeric_filter_pitfall(expr)
    msg = str(exc.value)
    assert f"against {field!r}" in msg, msg
    assert op.upper() in msg.upper(), msg


def test_get_continuous_surfaces_pitfall_to_caller():
    """End-to-end: the check runs at the ``get_continuous`` boundary,
    so callers get the error before any HTTP traffic."""
    with mock.patch("dataretrieval.ogc.engine._construct_api_requests") as build:
        with pytest.raises(ValueError, match="lexicographic"):
            get_continuous(
                monitoring_location_id="USGS-02238500",
                parameter_code="00060",
                filter="value >= 1000",
                filter_lang="cql-text",
            )
        build.assert_not_called()


@pytest.mark.parametrize(
    "expr",
    ["a ORDER BY b", "a OR"],
    ids=["word-starting-with-or", "trailing-or"],
)
def test_or_without_a_following_clause_is_not_a_separator(expr):
    """A false split changes the query's meaning. ``ORDER`` is a longer word
    (the trailing space is what marks the keyword), and a trailing ``OR`` has
    no clause after it, so treating it as one would index past the end."""
    from dataretrieval.ogc.filters import _resume_after_or

    assert _resume_after_or(expr, 1) is None
