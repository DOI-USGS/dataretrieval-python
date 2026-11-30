import asyncio
import datetime
import functools
import json
import logging
import time
import warnings
from unittest import mock

import httpx
import pandas as pd
import pytest

import dataretrieval.ogc.shaping as _shaping_module
import dataretrieval.waterdata.stats as _stats_module
import dataretrieval.waterdata.utils as _utils_module
from dataretrieval.exceptions import (
    DataRetrievalError,
    HTTPError,
    RateLimited,
    ServiceUnavailable,
    TransientError,
)
from dataretrieval.interruptions import ServiceInterrupted
from dataretrieval.ogc.dates import _format_api_dates
from dataretrieval.ogc.engine import (
    _next_req_url,
    _walk_pages,
)
from dataretrieval.ogc.errors import (
    _error_body,
    _parse_retry_after,
    _raise_for_non_200,
)
from dataretrieval.ogc.policy import OgcDialect
from dataretrieval.ogc.schema import _check_ogc_requests
from dataretrieval.ogc.shaping import (
    _arrange_cols,
    _deal_with_empty,
    _get_resp_data,
    _to_snake_case,
    _type_cols,
)
from dataretrieval.ogc.shaping import _finalize_ogc as _ogc_finalize
from dataretrieval.waterdata import get_stats_date_range, get_stats_por
from dataretrieval.waterdata.stats import _handle_nesting, get_data
from dataretrieval.waterdata.utils import (
    _EXTRA_ID_COLS,
    OGC_API_URL,
    WATERDATA_DIALECT,
    _flatten_queryables,
    _get_args,
)

# The Water Data injection ``get_cql`` performs at its call site, so these tests
# exercise the same result shape the typed getters produce.
_finalize_ogc = functools.partial(
    _ogc_finalize,
    extra_id_cols=_EXTRA_ID_COLS,
    dialect=WATERDATA_DIALECT,
    base_url=OGC_API_URL,
    geopd=False,
    include_geometry=True,
)

_LOGGER_NAME = _utils_module.__name__


def _run_walk_pages(*, geopd, req, client, row_cap=None):
    """Run the async ``_walk_pages`` to completion synchronously.

    The chunker core is async-only now, so these tests build an
    ``AsyncMock(spec=httpx.AsyncClient)`` whose ``.send``/``.request`` are
    awaitable and run the coroutine via ``asyncio.run``. This thin shim
    keeps the older synchronous call sites short while exercising the
    real async pagination loop.
    """
    return asyncio.run(
        _walk_pages(geopd=geopd, req=req, client=client, row_cap=row_cap)
    )


def test_get_args_basic():
    local_vars = {
        "monitoring_location_id": "USGS-123",
        "collection": "daily",
        "output_id": "daily_id",
        "none_val": None,
        "other": "val",
    }
    result = _get_args(local_vars)
    assert result == {"monitoring_location_id": "USGS-123", "other": "val"}


def test_get_args_with_exclude():
    local_vars = {
        "monitoring_location_id": "USGS-123",
        "collection": "daily",
        "output_id": "daily_id",
        "to_exclude": "secret",
        "other": "val",
    }
    result = _get_args(local_vars, exclude={"to_exclude"})
    assert result == {"monitoring_location_id": "USGS-123", "other": "val"}


def test_get_args_empty():
    assert _get_args({}) == {}


def test_walk_pages_multiple_mocked():
    # Setup mock responses
    resp1 = mock.MagicMock()
    # A real response always has an ``httpx.URL``; the next-page check
    # resolves and host-checks the ``next`` link against it.
    resp1.url = httpx.URL("https://example.com/page1")
    resp1.json.return_value = {
        "numberReturned": 1,
        "features": [{"id": "1", "properties": {"val": "a"}}],
        "links": [{"rel": "next", "href": "https://example.com/page2"}],
    }
    # Mock headers and links
    resp1.headers = {}
    resp1.links = {"next": {"url": "https://example.com/page2"}}
    resp1.status_code = 200

    resp2 = mock.MagicMock()
    resp2.json.return_value = {
        "numberReturned": 1,
        "features": [{"id": "2", "properties": {"val": "b"}}],
        "links": [],
    }
    resp2.headers = {}
    resp2.links = {}
    resp2.status_code = 200

    # Mock client (Session)
    mock_client = mock.AsyncMock(spec=httpx.AsyncClient)
    # First call to send() returns resp1, then call to request() in loop returns resp2
    mock_client.send.return_value = resp1
    mock_client.request.return_value = resp2

    # Mock request (PreparedRequest)
    mock_req = mock.MagicMock(spec=httpx.Request)
    mock_req.method = "GET"
    mock_req.headers = {}
    mock_req.url = "https://example.com/page1"

    # Call _walk_pages
    df, _ = _run_walk_pages(geopd=False, req=mock_req, client=mock_client)

    assert len(df) == 2
    assert list(df["val"]) == ["a", "b"]
    assert list(df["id"]) == ["1", "2"]
    assert mock_client.send.called
    assert mock_client.request.called
    assert mock_client.request.call_args[0][1] == "https://example.com/page2"


def test_row_cap_truncates_and_stops_within_first_page():
    # Regression for BUG 2: ``row_cap`` bounds the TOTAL rows. A first page
    # already over the cap is truncated to exactly ``max_rows`` and the
    # ``next`` link is never followed.
    resp1 = mock.MagicMock()
    resp1.json.return_value = {
        "numberReturned": 3,
        "features": [{"id": str(i), "properties": {"val": i}} for i in range(3)],
        "links": [{"rel": "next", "href": "https://example.com/page2"}],
    }
    resp1.headers = {}
    resp1.status_code = 200
    resp1.url = "https://example.com/page1"

    mock_client = mock.AsyncMock(spec=httpx.AsyncClient)
    mock_client.send.return_value = resp1

    mock_req = mock.MagicMock(spec=httpx.Request)
    mock_req.method = "GET"
    mock_req.headers = {}
    mock_req.url = "https://example.com/page1"

    df, _ = _run_walk_pages(geopd=False, req=mock_req, client=mock_client, row_cap=2)

    assert len(df) == 2  # truncated to the cap, not the page's 3 rows
    assert not mock_client.request.called  # ``next`` link never followed


def test_row_cap_stops_across_pages():
    # The cap accumulates across pages: page 1 (1 row) is under the cap so
    # page 2 is fetched; once the cap (2) is met the third page is NOT.
    def _page(idx, *, has_next):
        resp = mock.MagicMock()
        nxt = f"https://example.com/page{idx + 1}"
        resp.json.return_value = {
            "numberReturned": 1,
            "features": [{"id": str(idx), "properties": {"val": idx}}],
            "links": [{"rel": "next", "href": nxt}] if has_next else [],
        }
        resp.headers = {}
        resp.status_code = 200
        resp.url = f"https://example.com/page{idx}"
        return resp

    mock_client = mock.AsyncMock(spec=httpx.AsyncClient)
    mock_client.send.return_value = _page(1, has_next=True)
    # page 2 still includes a ``next`` (page 3) that must never be fetched.
    mock_client.request.return_value = _page(2, has_next=True)

    mock_req = mock.MagicMock(spec=httpx.Request)
    mock_req.method = "GET"
    mock_req.headers = {}
    mock_req.url = "https://example.com/page1"

    df, _ = _run_walk_pages(geopd=False, req=mock_req, client=mock_client, row_cap=2)

    assert len(df) == 2
    assert mock_client.request.call_count == 1  # fetched page 2, stopped before 3


def test_finalize_ogc_truncates_combined_to_max_rows():
    # max_rows is enforced on the *combined* frame in _finalize_ogc (after
    # dedup/sort), so it bounds the total exactly even when a chunked call's
    # per-chunk pages exceed the per-_paginate early-stop.
    frame = pd.DataFrame({"id": [str(i) for i in range(10)]})
    resp = mock.MagicMock()
    resp.url = "https://example.com/q"
    resp.elapsed = datetime.timedelta(seconds=0.1)
    resp.headers = {}

    df, md = _finalize_ogc(
        frame,
        resp,
        properties=None,
        output_id="thing_id",
        convert_type=False,
        collection="things",
        max_rows=3,
    )
    assert len(df) == 3
    assert hasattr(md, "url")  # wrapped as BaseMetadata


def _resp_ok(features):
    """Build a 200-OK mock response with the given features list."""
    links = [{"rel": "next", "href": "https://example.com/page2"}] if features else []
    resp = mock.MagicMock()
    resp.json.return_value = {
        "numberReturned": len(features),
        "features": features,
        "links": links,
    }
    resp.headers = {}
    resp.status_code = 200
    resp.url = "https://example.com/page1"
    return resp


def _walk_pages_with_failure(failure_resp_or_exc):
    """Run _walk_pages where page 1 succeeds and page 2 fails as given."""
    resp1 = _resp_ok([{"id": "1", "properties": {"val": "a"}}])

    mock_client = mock.AsyncMock(spec=httpx.AsyncClient)
    mock_client.send.return_value = resp1
    if isinstance(failure_resp_or_exc, BaseException):
        mock_client.request.side_effect = failure_resp_or_exc
    else:
        mock_client.request.return_value = failure_resp_or_exc

    mock_req = mock.MagicMock(spec=httpx.Request)
    mock_req.method = "GET"
    mock_req.headers = {}
    mock_req.url = "https://example.com/page1"

    return _run_walk_pages(geopd=False, req=mock_req, client=mock_client)


def test_walk_pages_raises_on_connection_error_mid_pagination():
    """A connection error mid-pagination must raise with the upstream cause
    chained, and the wrapper message must include recovery guidance that
    is NOT rate-limit-specific (no quota window involved)."""
    with pytest.raises(DataRetrievalError, match="Paginated request failed") as excinfo:
        _walk_pages_with_failure(httpx.ConnectError("boom"))

    msg = str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, httpx.ConnectError)
    assert "boom" in msg
    assert "retry the request" in msg
    assert "rate-limit window" not in msg


def test_walk_pages_raises_with_class_name_when_cause_stringifies_empty():
    """Some ``httpx`` exceptions (e.g. ``TimeoutException("")``)
    stringify to ``""``. The wrapper must still produce an informative
    message — fall back to the exception class name."""
    with pytest.raises(DataRetrievalError, match="Paginated request failed") as excinfo:
        _walk_pages_with_failure(httpx.TimeoutException(""))

    msg = str(excinfo.value)
    assert "Timeout" in msg, msg
    # Sanity-check the malformed-empty placeholder was not emitted.
    assert "page(s): ." not in msg
    assert "page(s): To recover" not in msg


def test_walk_pages_raises_on_5xx_mid_pagination():
    """A 5xx mid-pagination must raise — partial data is no longer returned
    because the API has no resume cursor, so truncating without an error would return
    an incomplete frame the caller cannot distinguish from a complete one."""
    page2_503 = mock.MagicMock()
    page2_503.status_code = 503
    page2_503.json.return_value = {
        "code": "ServiceUnavailable",
        "description": "upstream timeout",
    }
    page2_503.url = "https://example.com/page2"

    with pytest.raises(DataRetrievalError, match="Paginated request failed") as excinfo:
        _walk_pages_with_failure(page2_503)

    msg = str(excinfo.value)
    assert "503" in msg or "ServiceUnavailable" in msg
    assert "rate-limit window" not in msg  # not rate-limited


def test_walk_pages_raises_on_mid_pagination_429():
    """A 429 mid-pagination must raise. Specific status code is preserved in
    the chained cause so callers can branch on rate-limit vs other failures."""
    page2_429 = mock.MagicMock()
    page2_429.status_code = 429
    page2_429.url = "https://example.com/page2"

    with pytest.raises(DataRetrievalError, match="Paginated request failed") as excinfo:
        _walk_pages_with_failure(page2_429)

    msg = str(excinfo.value)
    assert "429" in msg
    assert "rate-limit window" in msg  # 429-specific guidance present


def test_walk_pages_wraps_initial_page_parse_error():
    """A 200 response whose body fails to parse on the FIRST page used to propagate out
    of ``_walk_pages`` as a raw ``JSONDecodeError``, while the SAME failure on a
    subsequent page was wrapped via ``_paginated_failure_message``. The asymmetry meant
    operators got different exception types for the same logical bug depending on
    which page encountered it. The initial-parse wrapper removes the asymmetry."""
    resp = mock.MagicMock()
    resp.status_code = 200
    resp.url = "https://example.com/page1"
    # Body is unparseable JSON (gateway HTML page, truncated stream).
    resp.json.side_effect = json.JSONDecodeError("Expecting value", "<html>...", 0)

    mock_client = mock.AsyncMock(spec=httpx.AsyncClient)
    mock_client.send.return_value = resp

    mock_req = mock.MagicMock(spec=httpx.Request)
    mock_req.method = "GET"
    mock_req.headers = {}
    mock_req.url = "https://example.com/page1"

    with pytest.raises(DataRetrievalError, match="Paginated request failed") as excinfo:
        _run_walk_pages(geopd=False, req=mock_req, client=mock_client)

    # The JSONDecodeError causing it is on __cause__ so callers can inspect it.
    assert isinstance(excinfo.value.__cause__, json.JSONDecodeError)


def test_get_resp_data_handles_missing_features_key():
    """Regression: a 200 with ``numberReturned > 0`` but no ``features`` key (a real
    schema-drift shape) used to fail ``_get_resp_data`` with ``KeyError`` — wrapped
    downstream by ``_paginate`` as a generic transport error. ``_handle_nesting``
    already handled this; ``_get_resp_data`` now does the same and returns an empty
    frame instead."""
    resp = mock.Mock()
    resp.json.return_value = {"numberReturned": 1, "links": []}
    df = _get_resp_data(resp, geopd=False)
    assert df.empty
    assert isinstance(df, pd.DataFrame)


def test_next_req_url_follows_link_without_number_returned():
    """The NGWMN OGC API omits ``numberReturned`` from its page envelope, so
    ``_next_req_url`` keys the ``next`` link off ``features`` (matching
    ``_get_resp_data``) rather than that count -- otherwise a page that has
    features but no count stops pagination after page 1 and truncates every
    multi-page result without an error. A page that has features still follows
    its ``next`` link even when ``numberReturned`` is absent.
    """
    resp = mock.MagicMock()
    resp.url = httpx.URL("https://example.com/page1")
    body = {
        # NGWMN shape: features present, NO numberReturned key.
        "features": [{"id": "1"}],
        "links": [{"rel": "next", "href": "https://example.com/page2"}],
    }
    assert _next_req_url(resp, body=body) == "https://example.com/page2"


def test_next_req_url_stops_when_no_features():
    """A page with no features ends pagination regardless of any ``next`` link present
    (and regardless of ``numberReturned``).
    """
    resp = mock.MagicMock()
    resp.url = httpx.URL("https://example.com/page1")
    body = {"features": [], "links": [{"rel": "next", "href": "https://x/2"}]}
    assert _next_req_url(resp, body=body) is None


def test_merge_response_empties_the_body_but_keeps_the_rest():
    """``_drop_body`` writes httpx's private ``_content`` slot, so a rename
    upstream would silently stop freeing anything -- ``.content`` would keep
    returning real bytes and only the heap would regress. Pin both halves:
    the aggregate carries no body, and status/headers/URL still read."""
    from dataretrieval.combining import _merge_response

    page = httpx.Response(200, headers={"x-page": "1"}, content=b'{"features": []}')
    page._request = httpx.Request("GET", "https://example.com/items?page=1")
    assert page.text  # an adapter that parses via .text caches the decoded body

    merged = _merge_response(
        page,
        headers_from=page,
        elapsed=datetime.timedelta(seconds=2),
        url="https://example.com/items",
    )

    assert merged.content == b""
    # ``.text`` is cached in its own slot and rides along on the shallow copy,
    # so clearing only ``_content`` would leave the two accessors disagreeing.
    assert merged.text == ""
    assert page.content == b'{"features": []}'  # the base is never mutated
    assert merged.status_code == 200
    assert merged.headers["x-page"] == "1"
    assert str(merged.url) == "https://example.com/items"


def test_walk_pages_does_not_mutate_initial_response():
    """The aggregated response returned from ``_walk_pages`` is built
    via ``_merge_response``, which returns a new copy.
    Any caller that inspected ``initial_response.headers`` /
    ``.elapsed`` before pagination completed (a Session response hook,
    a logging middleware) must continue to see the original first-page
    values — NOT the rewritten cumulative values."""
    page1 = mock.MagicMock()
    page1.status_code = 200
    page1.url = "https://example.com/page1"
    page1.elapsed = datetime.timedelta(seconds=1)
    page1.headers = {"x-ratelimit-remaining": "999"}
    page1.json.return_value = {
        "numberReturned": 1,
        "features": [{"id": "1", "properties": {"val": "a"}}],
        "links": [{"rel": "next", "href": "https://example.com/page2"}],
    }
    page1_initial_headers_id = id(page1.headers)
    page1_initial_elapsed = page1.elapsed

    page2 = mock.MagicMock()
    page2.status_code = 200
    page2.url = "https://example.com/page2"
    page2.elapsed = datetime.timedelta(seconds=2)
    page2.headers = {"x-ratelimit-remaining": "998"}
    page2.json.return_value = {
        "numberReturned": 1,
        "features": [{"id": "2", "properties": {"val": "b"}}],
        "links": [],
    }

    mock_client = mock.AsyncMock(spec=httpx.AsyncClient)
    mock_client.send.return_value = page1
    mock_client.request.return_value = page2

    mock_req = mock.MagicMock(spec=httpx.Request)
    mock_req.method = "GET"
    mock_req.headers = {}
    mock_req.url = "https://example.com/page1"

    df, final = _run_walk_pages(geopd=False, req=mock_req, client=mock_client)
    assert len(df) == 2

    # The original first-page response object must be unmutated:
    # both .headers (same dict object) and .elapsed unchanged.
    assert id(page1.headers) == page1_initial_headers_id
    assert page1.headers["x-ratelimit-remaining"] == "999"
    assert page1.elapsed == page1_initial_elapsed

    # The returned aggregate has page-2 headers + cumulative elapsed.
    assert final.headers["x-ratelimit-remaining"] == "998"
    assert final.elapsed == datetime.timedelta(seconds=3)
    # And mutating the aggregate's headers doesn't leak into either page.
    final.headers["X-Trace-Id"] = "abc"
    assert "X-Trace-Id" not in page1.headers
    assert "X-Trace-Id" not in page2.headers


def _stats_initial_ok():
    """A 200-OK initial stats response: empty data list, signals one more page."""
    resp = mock.MagicMock()
    resp.status_code = 200
    resp.json.return_value = {
        "next": "tok2",
        "features": [],
    }
    resp.headers = {}
    resp.url = "https://example.com/stats?collection=foo"
    return resp


def _run_get_data_with_failure(failure_resp_or_exc, monkeypatch):
    """Exercise get_data where the initial response succeeds and the
    paginated follow-up fails as given. Matches _walk_pages_with_failure.
    `monkeypatch` stubs ``_handle_nesting`` so the synthetic minimal
    response body doesn't need to parse — these tests only assert on the
    pagination loop's error surfacing."""
    monkeypatch.setattr(
        _stats_module,
        "_handle_nesting",
        mock.MagicMock(return_value=pd.DataFrame()),
    )

    mock_client = mock.AsyncMock(spec=httpx.AsyncClient)
    mock_client.send.return_value = _stats_initial_ok()
    if isinstance(failure_resp_or_exc, BaseException):
        mock_client.request.side_effect = failure_resp_or_exc
    else:
        mock_client.request.return_value = failure_resp_or_exc

    return get_data(
        args={"monitoring_location_id": "USGS-1"},
        service="observationNormals",
        expand_percentiles=False,
        client=mock_client,
    )


def test_get_data_raises_on_mid_pagination_failure(monkeypatch):
    """Wiring smoke: ``get_data`` and ``_walk_pages`` share the
    same ``_paginate`` strategy helper, so error-routing behaviour is
    exercised by the ``_walk_pages`` triplet above. This single
    ``get_data`` mid-pagination case proves the stats-specific
    follow-up callback is wired into ``_paginate``.

    Statistics runs that page walk as a one-item ``FanOut``, the same
    executor every other getter uses, so a transient mid-walk failure is
    resumable here too rather than ending the call outright.
    """
    with pytest.raises(ServiceInterrupted) as excinfo:
        _run_get_data_with_failure(
            httpx.ConnectError("stats-boom"),
            monkeypatch,
        )

    # The pagination wrapper is the direct cause and still names the failure.
    paginated = excinfo.value.__cause__
    assert isinstance(paginated, DataRetrievalError)
    assert "Paginated request failed" in str(paginated)
    assert isinstance(paginated.__cause__, httpx.ConnectError)
    assert "stats-boom" in str(paginated)
    # Nothing completed, so nothing is returned but the handle.
    assert excinfo.value.call.completed_chunks == 0


def test_get_data_warning_includes_next_token(caplog, monkeypatch):
    """The pagination-failure warning includes the next_token so operators
    can identify which page in the sequence failed. (Addresses Copilot's
    PR #273 review note: the base URL alone drops cursor context.)"""
    caplog.set_level(logging.WARNING, logger=_LOGGER_NAME)

    page2_503 = mock.MagicMock()
    page2_503.status_code = 503
    page2_503.json.return_value = {
        "code": "ServiceUnavailable",
        "description": "upstream timeout",
    }

    with pytest.raises(DataRetrievalError):
        _run_get_data_with_failure(page2_503, monkeypatch)

    warnings_ = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    # The initial response from _stats_initial_ok carries next=tok2.
    assert any("tok2" in m for m in warnings_), warnings_


def test_handle_nesting_tolerates_missing_drop_columns():
    """If the upstream stats response shape ever changes such that the nested
    ``data`` column ``_handle_nesting`` drops is absent, the function should
    still return a DataFrame instead of raising KeyError (the drop uses
    ``errors="ignore"``).
    """
    body = {
        "next": None,
        "features": [
            {
                "properties": {
                    "monitoring_location_id": "USGS-12345",
                    "data": [
                        {
                            "parameter_code": "00060",
                            "unit_of_measure": "ft^3/s",
                            "parent_time_series_id": "ts-1",
                            "values": [{"statistic_id": "mean", "value": 10.0}],
                        }
                    ],
                },
            }
        ],
    }

    df = _handle_nesting(body, geopd=False)

    assert len(df) == 1
    assert df["monitoring_location_id"].iloc[0] == "USGS-12345"


def test_handle_nesting_keeps_parent_statistic():
    """A parameter can have several daily series (max, min, mean), each with
    its own normals. The parent statistic is what tells those rows apart, so
    it is kept beside ``parent_time_series_id``.
    """
    body = {
        "next": None,
        "features": [
            {
                "properties": {
                    "monitoring_location_id": "USGS-12345",
                    "data": [
                        {
                            "parameter_code": "00060",
                            "unit_of_measure": "ft^3/s",
                            "parent_time_series_id": ts,
                            "parent_statistic_id": stat_id,
                            "parent_statistic_name": stat_name,
                            "values": [
                                {
                                    "time_of_year": "07-01",
                                    "computation": "median",
                                    "value": value,
                                }
                            ],
                        }
                        for ts, stat_id, stat_name, value in [
                            ("ts-max", "00001", "Max", "373.5"),
                            ("ts-min", "00002", "Min", "267.0"),
                            ("ts-mean", "00003", "Mean", "320.0"),
                        ]
                    ],
                },
            }
        ],
    }

    df = _handle_nesting(body, geopd=False)

    assert df[
        ["parent_statistic_id", "parent_statistic_name", "value"]
    ].to_numpy().tolist() == [
        ["00001", "Max", "373.5"],
        ["00002", "Min", "267.0"],
        ["00003", "Mean", "320.0"],
    ]


def test_handle_nesting_returns_empty_on_empty_features():
    """A mid-pagination empty page ({\"features\": [], \"next\": <tok>})
    must not fail the downstream merge with
    ``KeyError: 'monitoring_location_id'``. The function short-
    circuits to an empty DataFrame so pagination can continue."""
    df = _handle_nesting({"features": [], "next": None}, geopd=False)
    assert df.empty


def test_handle_nesting_empty_preserves_geopd_type():
    """When geopandas is available, the empty-features short-circuit
    must return a ``GeoDataFrame`` rather than a plain ``DataFrame``.
    Otherwise a subsequent ``pd.concat([empty, geo_page])`` downgrades
    the final result to a plain ``DataFrame`` and strips geometry/CRS
    — a regression for geopd-installed users on stats queries
    that encountered an empty intermediate page."""
    # Monkeypatch a stub gpd so the test runs whether or not geopandas is
    # installed. The empty-page short-circuit delegates to the shared
    # ``shaping._empty_feature_frame``, which resolves ``gpd`` from the shaping
    # namespace — so patch it there, not in the stats module.
    fake_gpd = mock.MagicMock()

    class _Sentinel:
        pass

    fake_gpd.GeoDataFrame = lambda *a, **kw: _Sentinel()
    with mock.patch.object(_shaping_module, "gpd", fake_gpd, create=True):
        result = _handle_nesting({"features": []}, geopd=True)
    assert isinstance(result, _Sentinel)


def test_empty_result_uses_request_geometry_contract():
    """All-empty shaping follows the request mode, not the template class."""
    with_geometry = _deal_with_empty(
        pd.DataFrame(),
        ["a", "b"],
        "daily",
        base_url="x",
        geopd=False,
        include_geometry=True,
    )
    without_geometry = _deal_with_empty(
        pd.DataFrame(),
        ["a", "geometry", "b"],
        "daily",
        base_url="x",
        geopd=False,
        include_geometry=False,
    )

    assert type(with_geometry) is pd.DataFrame
    assert list(with_geometry.columns) == ["a", "b", "geometry"]
    assert all(dtype.kind == "O" for dtype in with_geometry.dtypes)
    assert list(without_geometry.columns) == ["a", "b"]


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
def test_empty_result_matches_a_non_empty_geodataframe():
    """An empty geospatial result remains usable like a non-empty one."""
    import geopandas as gpd

    response = _resp_ok([])
    page = _get_resp_data(response, geopd=True)
    template = pd.concat([page], ignore_index=True)
    out = _deal_with_empty(
        template,
        ["monitoring_location_id"],
        "daily",
        base_url="x",
        geopd=True,
        include_geometry=True,
    )

    assert isinstance(template, gpd.GeoDataFrame)
    assert isinstance(out, gpd.GeoDataFrame) and out.empty
    assert out["monitoring_location_id"].dtype == object
    assert out.geometry is not None
    assert out.crs == "EPSG:4326"
    out["monitoring_location_id"].str.startswith("USGS")
    out.to_crs("EPSG:3857")
    real = gpd.GeoDataFrame(
        {
            "monitoring_location_id": ["USGS-1"],
            "geometry": gpd.points_from_xy([1], [2]),
        },
        crs="EPSG:4326",
    )
    combined = pd.concat([out, real], ignore_index=True)
    assert isinstance(combined, gpd.GeoDataFrame) and combined.crs == "EPSG:4326"


def test_get_resp_data_empty_preserves_geopd_type():
    """Same as the stats-side preservation: ``_get_resp_data``'s
    ``numberReturned == 0`` short-circuit must return a
    ``GeoDataFrame`` (not a plain ``DataFrame``) when geopd is True,
    so paginating across a sparse intermediate page doesn't downgrade
    the final concat result."""
    fake_gpd = mock.MagicMock()

    class _Sentinel:
        pass

    fake_gpd.GeoDataFrame = lambda *a, **kw: _Sentinel()

    resp = mock.MagicMock()
    resp.json.return_value = {"numberReturned": 0, "features": [], "links": []}
    # ``_get_resp_data`` resolves ``gpd`` from the shaping namespace -- patch
    # it there, not in ``utils``.
    with mock.patch.object(_shaping_module, "gpd", fake_gpd, create=True):
        result = _get_resp_data(resp, geopd=True)
    assert isinstance(result, _Sentinel)


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
def test_get_resp_data_keeps_one_geospatial_type_when_geometry_is_missing():
    """A spatial request cannot change frame type based on page contents."""
    import geopandas as gpd

    empty = _get_resp_data(_resp_ok([]), geopd=True)
    missing = _get_resp_data(
        _resp_ok([{"id": "1", "properties": {"value": 1}}]),
        geopd=True,
    )

    assert isinstance(empty, gpd.GeoDataFrame)
    assert isinstance(missing, gpd.GeoDataFrame)
    assert missing.geometry.isna().all()
    for pages in ([empty, missing], [missing, empty]):
        combined = pd.concat(pages, ignore_index=True)
        assert isinstance(combined, gpd.GeoDataFrame)
        assert combined.geometry.name == "geometry"
        assert combined.crs == "EPSG:4326"


def test_get_resp_data_attaches_wgs84_crs():
    """A geometry-bearing Water Data page should be returned with the CRS EPSG:4326 (the
    CRS the coordinates are published in), so callers can run ``to_crs`` / spatial joins
    without first patching in a CRS by
    hand. Regression for the ``.crs is None`` reported in issue #342."""
    geopandas = pytest.importorskip("geopandas")

    resp = _resp_ok(
        [
            {
                "type": "Feature",
                "id": "USGS-01",
                "geometry": {"type": "Point", "coordinates": [-76.5, 39.2]},
                "properties": {"monitoring_location_id": "USGS-01"},
            }
        ]
    )
    df = _get_resp_data(resp, geopd=True)
    assert isinstance(df, geopandas.GeoDataFrame)
    assert df.crs == "EPSG:4326"


def test_handle_nesting_attaches_wgs84_crs():
    """The stats path builds its GeoDataFrame the same way, so it should have EPSG:4326
    too (issue #342).
    """
    geopandas = pytest.importorskip("geopandas")

    body = {
        "next": None,
        "features": [
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [-76.5, 39.2]},
                "properties": {
                    "monitoring_location_id": "USGS-01",
                    "data": [
                        {
                            "parameter_code": "00060",
                            "unit_of_measure": "ft^3/s",
                            "parent_time_series_id": "ts-1",
                            "values": [{"statistic_id": "mean", "value": 10.0}],
                        }
                    ],
                },
            }
        ],
    }
    df = _handle_nesting(body, geopd=True)
    assert isinstance(df, geopandas.GeoDataFrame)
    assert df.crs == "EPSG:4326"


def test_handle_nesting_tolerates_missing_features_key():
    """A 200 response with a body that does not include ``features`` at
    all (rare but seen in error envelopes) must also short-circuit
    rather than KeyError before the schema-aware extraction even
    runs."""
    df = _handle_nesting({}, geopd=False)
    assert df.empty


def test_get_resp_data_always_materializes_id_column():
    """``_get_resp_data`` must always materialize the ``id`` column
    (NaN-filled when no feature has one) so the downstream
    ``_arrange_cols`` rename to the collection-specific output_id
    (``daily_id``, ``channel_measurements_id``, etc.) is not an ignored no-op."""
    resp = mock.MagicMock()
    resp.json.return_value = {
        "numberReturned": 2,
        "features": [
            {"properties": {"val": "a"}},  # no top-level id
            {"properties": {"val": "b"}},  # ditto
        ],
    }
    df = _get_resp_data(resp, geopd=False)
    assert "id" in df.columns
    assert df["id"].isna().all()


def test_get_resp_data_flattens_nested_properties():
    """Nested GeoJSON properties keep underscore-separated column names."""
    resp = mock.MagicMock()
    resp.json.return_value = {
        "features": [
            {
                "id": "feature-1",
                "properties": {"station": {"code": "A"}, "value": 1},
            }
        ]
    }

    df = _get_resp_data(resp, geopd=False)

    assert df.to_dict(orient="records") == [
        {"value": 1, "station_code": "A", "id": "feature-1"}
    ]


# --- _arrange_cols ----------------------------------------------------------


def test_arrange_cols_does_not_mutate_caller_properties():
    """`_arrange_cols` must not mutate the caller's `properties` list.

    Regression: previously the function did
    ``properties.append("geometry")`` and
    ``properties[properties.index("id")] = output_id`` in place, so the
    caller's list grew and was rewritten across successive calls.
    """
    df = pd.DataFrame(
        {
            "id": ["a", "b"],
            "value": [1.0, 2.0],
            "geometry": ["p1", "p2"],
        }
    )
    properties = ["id", "value"]
    snapshot = list(properties)

    _arrange_cols(df, properties, output_id="daily_id")
    _arrange_cols(df, properties, output_id="daily_id")

    assert properties == snapshot, (
        f"caller's properties list was mutated: {properties!r} != {snapshot!r}"
    )


def test_arrange_cols_swaps_id_in_returned_columns():
    """`'id'` in `properties` should still resolve to the output_id column."""
    df = pd.DataFrame({"id": ["a"], "value": [1.0]})
    result = _arrange_cols(df, ["id", "value"], output_id="daily_id")
    assert "daily_id" in result.columns
    assert "id" not in result.columns


def test_arrange_cols_keeps_geometry_when_present():
    """Geometry must be included even if the caller did not list it."""
    df = pd.DataFrame({"id": ["a"], "value": [1.0], "geometry": ["p1"]})
    result = _arrange_cols(df, ["value"], output_id="daily_id")
    assert "geometry" in result.columns


# --- _type_cols --------------------------------------------------------------

_TYPING_DIALECT = OgcDialect(
    time_cols=frozenset({"time"}), numerical_cols=frozenset({"value"})
)


@pytest.mark.parametrize(
    "values",
    [["1", "2"], [1, 2], [], [None, None]],
    ids=["whole-strings", "json-integers", "empty", "all-null"],
)
def test_type_cols_numeric_columns_are_always_float(values):
    """Whole, integer, empty, and all-null columns all come back ``float64``
    (#428): ``pd.to_numeric`` alone would keep the integers as ``int64``."""
    df = pd.DataFrame({"value": pd.Series(values, dtype=object)})
    assert _type_cols(df, _TYPING_DIALECT)["value"].dtype == "float64"


def test_type_cols_missing_values_do_not_warn():
    """Null and empty-string values are missing, not parse failures."""
    df = pd.DataFrame(
        {
            "time": ["2024-01-01T00:00:00Z", None, ""],
            "value": ["1.5", None, ""],
        }
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        _type_cols(df, _TYPING_DIALECT)


@pytest.mark.parametrize(
    ("col", "raw", "kind"),
    [
        ("value", ["1.5", None, "", "abc", "n/a"], "numbers"),
        ("time", ["2024-01-01T00:00:00Z", None, "", "not a date", "n/a"], "datetimes"),
    ],
    ids=["numbers", "datetimes"],
)
def test_type_cols_counts_only_unparseable_values(col, raw, kind):
    """The warning counts values the parser dropped, not values that were
    already missing, so a parse failure cannot be mistaken for a gap (#428)."""
    df = pd.DataFrame({col: raw})
    with pytest.warns(UserWarning, match=rf"^2 values in column '{col}'.*{kind}"):
        out = _type_cols(df, _TYPING_DIALECT)
    assert out[col].isna().sum() == 4


def test_type_cols_warning_is_singular_for_one_value():
    df = pd.DataFrame({"value": ["1.5", "abc"]})
    with pytest.warns(UserWarning, match=r"^1 value in column 'value'"):
        _type_cols(df, _TYPING_DIALECT)


# --- _format_api_dates -------------------------------------------------------


@pytest.mark.parametrize(
    "value, date, expected",
    [
        ("2018-02-12T23:20:50Z", False, "2018-02-12T23:20:50Z"),
        ("2018-02-12T23:20:50.123Z", False, "2018-02-12T23:20:50.123Z"),
        ("2018-02-12T19:20:50-04:00", False, "2018-02-12T23:20:50Z"),
        (
            ["2018-02-12T23:20:50Z", "2018-03-18T12:31:12Z"],
            False,
            "2018-02-12T23:20:50Z/2018-03-18T12:31:12Z",
        ),
        ("2018-02-12T00:00:00Z/..", False, "2018-02-12T00:00:00Z/.."),
        ("P7D", False, "P7D"),
        ("PT36H", False, "PT36H"),
        ("2024-01-01", True, "2024-01-01"),
        (["2024-01-01", "2024-02-01"], True, "2024-01-01/2024-02-01"),
        ("2024-01-01 00:00:00", True, "2024-01-01"),
        (["2024-01-01", None], True, "2024-01-01/.."),
        ([None, "2024-01-01"], True, "../2024-01-01"),
        (["2024-01-01", ".."], True, "2024-01-01/.."),
        (["..", "2024-01-01"], True, "../2024-01-01"),
        (
            ["2018-02-12T23:20:50Z", ".."],
            False,
            "2018-02-12T23:20:50Z/..",
        ),
    ],
    ids=[
        "iso8601_z",
        "fractional_seconds",
        "offset_to_utc",
        "iso8601_pair_to_interval",
        "utc_interval_string",
        "passthrough_duration",
        "time_only_duration",
        "date_only",
        "date_only_pair",
        "space_separated",
        "open_ended_none_end",
        "open_ended_none_start",
        "open_ended_dotdot_end",
        "open_ended_dotdot_start",
        "open_ended_dotdot_datetime",
    ],
)
def test_format_api_dates(value, date, expected):
    """``_format_api_dates`` normalizes ISO 8601 datetimes to UTC (dropping
    fractional seconds, converting offsets), joins a pair into an interval,
    passes durations through unchanged, and renders a None endpoint as
    ``..``."""
    assert _format_api_dates(value, date=date) == expected


def test_format_api_dates_passes_none_through():
    """``None`` means "no date filter", not an empty one."""
    assert _format_api_dates(None) is None


def test_format_api_dates_treats_an_all_blank_sequence_as_no_filter():
    """``[None, None]`` is an interval with no endpoints, which is no filter at
    all -- sending ``../..`` would be a query the service has to reject."""
    assert _format_api_dates([None, None]) is None
    assert _format_api_dates(["", ""]) is None
    assert _format_api_dates(["..", ".."]) is None


@pytest.mark.parametrize(
    "interval, pair, date",
    [
        ("2024-01-01T10:00:00/..", ["2024-01-01T10:00:00", None], False),
        ("../2024-01-01T10:00:00", [None, "2024-01-01T10:00:00"], False),
        ("2018-02-12T19:20:50-04:00/..", ["2018-02-12T19:20:50-04:00", ".."], False),
        (
            "2024-01-01 10:00:00/2024-01-02",
            ["2024-01-01 10:00:00", "2024-01-02"],
            False,
        ),
        (
            "2024-01-01T10:00:00Z/2024-02-01T00:00:00Z",
            ["2024-01-01T10:00:00Z", "2024-02-01T00:00:00Z"],
            True,
        ),
        ("2024-01-01T10:00:00Z/", ["2024-01-01T10:00:00Z", ""], False),
    ],
    ids=[
        "naive_start",
        "naive_end",
        "offset",
        "space_separated",
        "date_only_truncates",
        "empty_end",
    ],
)
def test_format_api_dates_formats_an_interval_string_like_the_pair(
    interval, pair, date
):
    """A ``"start/end"`` string and the two-value list are two spellings of the
    same range, so they send the same value. The string used to be sent
    unchanged, so an offset was not converted to ``Z`` and a date-only
    collection received times."""
    assert _format_api_dates(interval, date=date) == _format_api_dates(pair, date=date)


@pytest.mark.parametrize(
    "interval, date, expected",
    [
        ("2018-02-12T19:20:50-04:00/..", False, "2018-02-12T23:20:50Z/.."),
        ("2024-01-01T10:00:00Z/2024-02-01T00:00:00Z", True, "2024-01-01/2024-02-01"),
    ],
    ids=["offset_to_utc", "date_only"],
)
def test_format_api_dates_formats_each_side_of_an_interval_string(
    interval, date, expected
):
    """Each side is formatted on its own, as a list element is."""
    assert _format_api_dates(interval, date=date) == expected


def test_format_api_dates_treats_an_all_open_interval_string_as_no_filter():
    """``"../.."`` is the string spelling of ``[None, None]``."""
    assert _format_api_dates("../..") is None


@pytest.mark.parametrize(
    "value",
    [
        [None, "2024-01-01T00:00:00Z"],
        ["..", "2024-01-01T00:00:00Z"],
        "../2024-01-01T00:00:00Z",
        "/2024-01-01T00:00:00Z",
    ],
    ids=["none", "dotdot", "dotdot_string", "empty_string"],
)
def test_format_api_dates_writes_an_open_start_as_open_start(value):
    """Every spelling of an open start is written as ``..`` by default, or as
    ``open_start`` when given: NGWMN and STAC reject ``"../"`` (HTTP 403), and
    the Water Data API rejects an empty start (HTTP 400)."""
    assert _format_api_dates(value) == "../2024-01-01T00:00:00Z"
    assert _format_api_dates(value, open_start="") == "/2024-01-01T00:00:00Z"


def test_format_api_dates_open_start_leaves_an_open_end_and_no_filter_alone():
    """``open_start`` changes only the start: an open end is ``..`` on every API,
    and a range with both ends open is still no filter."""
    open_end = _format_api_dates(["2024-01-01T00:00:00Z", None], open_start="")
    assert open_end == "2024-01-01T00:00:00Z/.."
    assert _format_api_dates([None, None], open_start="") is None
    assert _format_api_dates("../..", open_start="") is None


@pytest.mark.parametrize(
    "interval, message",
    [
        ("not-a-date/also-bad", "time could not be read as a date or datetime"),
        ("2024-01-01/tomorrow", "time could not be read as a date or datetime"),
        ("2024-01-01/2024-02-01/2024-03-01", "time is not a valid interval"),
        # The Water Data and NGWMN services reject a duration side with HTTP 400.
        ("2024-01-01T10:00:00Z/PT36H", "time is not a valid interval"),
        ("P7D/2024-01-08", "time is not a valid interval"),
        ("P7D/..", "time is not a valid interval"),
    ],
    ids=[
        "both_sides",
        "one_side",
        "three_sides",
        "end_duration",
        "start_duration",
        "start_duration_open_end",
    ],
)
def test_format_api_dates_rejects_an_unreadable_interval_string(interval, message):
    """An interval string used to be sent unchanged, so ``time="garbage/.."``
    reached the service. It is now rejected like an unreadable list element,
    naming the caller's argument."""
    with pytest.raises(ValueError, match=f"^{message}"):
        _format_api_dates(interval, name="time")


@pytest.mark.parametrize(
    "value",
    ["2024-13-45", "Jan 1 2024", "Apr", ["2024-01-01", "garbage"], ["garbage", None]],
    ids=[
        "single",
        "unsupported_format",
        # Starts with "p" but is not a duration, so it is not passed through.
        "word_with_p_not_duration",
        "range_end",
        "range_start",
    ],
)
def test_format_api_dates_rejects_an_unreadable_bound(value):
    """An element that is not blank and matches no format used to return None,
    which the callers send as no filter at all. The message names the caller's
    argument and the bad value, and shows the forms that are accepted."""
    with pytest.raises(ValueError) as excinfo:
        _format_api_dates(value, name="last_modified")
    message = str(excinfo.value)
    assert message.startswith("last_modified could not be read as a date")
    assert "'2024-01-01'" in message
    assert "None for an open end" in message


def test_format_api_dates_rejects_more_than_two_values():
    """A date filter is an instant, a duration, or a closed interval. Three
    values is a caller who meant something else, and the message says which
    shapes exist rather than truncating without an error."""
    with pytest.raises(ValueError) as excinfo:
        _format_api_dates(["2024-01-01", "2024-06-01", "2024-12-31"], name="time")
    message = str(excinfo.value)
    assert "time takes at most 2 values, got 3" in message
    assert "closed interval" in message


def test_the_duration_example_is_withheld_where_durations_are_rejected():
    """``get_ratings`` refuses ISO 8601 durations, so the shared message must not offer
    'P7D' on that path -- a caller following it would receive a second rejection."""
    with pytest.raises(ValueError) as allowed:
        _format_api_dates(["a", "b", "c"], name="time")
    with pytest.raises(ValueError) as refused:
        _format_api_dates(
            ["a", "b", "c"], name="time", single_value_hint="an instant ('2020-01-01')"
        )

    assert "'P7D'" in str(allowed.value)
    assert "'P7D'" not in str(refused.value)
    assert "an instant ('2020-01-01')" in str(refused.value)


def test_format_api_dates_names_the_callers_parameter():
    """The subject must be the argument the caller passed. It used to be
    ``datetime_input`` -- a local of this private helper that no public getter
    accepts, so correcting the argument the message named sent an
    unrecognized parameter."""
    with pytest.raises(TypeError, match="^time must be a date, a string"):
        _format_api_dates({"2024-01-01": "ignored"}, name="time")


def test_format_api_dates_rejects_mapping():
    """`time={"2024-01-01": "x"}` would materialize as the keys list,
    accepting input the user clearly didn't intend.
    """
    with pytest.raises(
        TypeError, match="date input must be a date, a string, or a sequence"
    ):
        _format_api_dates({"2024-01-01": "ignored"})


@pytest.mark.parametrize(
    "value, date, expected",
    [
        (datetime.date(2024, 1, 1), True, "2024-01-01"),
        ([datetime.date(2024, 1, 1), None], True, "2024-01-01/.."),
        (
            [datetime.date(2024, 1, 1), datetime.date(2024, 2, 1)],
            True,
            "2024-01-01/2024-02-01",
        ),
        (pd.Timestamp("2024-01-01T10:30:00", tz="UTC"), True, "2024-01-01"),
        (
            pd.Timestamp("2024-01-01T10:30:00", tz="UTC"),
            False,
            "2024-01-01T10:30:00Z",
        ),
        (
            datetime.datetime(
                2024, 1, 1, 6, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=-4))
            ),
            False,
            "2024-01-01T10:00:00Z",
        ),
        (
            [pd.Timestamp("2024-01-01", tz="UTC"), pd.NaT],
            False,
            "2024-01-01T00:00:00Z/..",
        ),
        (
            ["2024-01-01T00:00:00Z", pd.Timestamp("2024-02-01", tz="UTC")],
            False,
            "2024-01-01T00:00:00Z/2024-02-01T00:00:00Z",
        ),
    ],
    ids=[
        "date",
        "date_open_end",
        "date_pair",
        "aware_timestamp_date_only",
        "aware_timestamp_to_utc",
        "aware_datetime_offset_to_utc",
        "nat_is_an_open_bound",
        "mixed_string_and_timestamp",
    ],
)
def test_format_api_dates_accepts_date_and_datetime_objects(value, date, expected):
    """``datetime.date``, ``datetime.datetime`` and ``pandas.Timestamp`` used to
    raise ``AttributeError`` (no ``endswith``) or ``TypeError`` (a lone datetime
    is not iterable) from inside the formatter. They are read like the
    equivalent string, and ``NaT`` is an open bound like ``None``."""
    assert _format_api_dates(value, date=date) == expected


@pytest.mark.parametrize("date", [True, False], ids=["date_only", "datetime"])
def test_format_api_dates_reads_naive_objects_like_naive_strings(date):
    """A naive ``datetime``/``Timestamp`` is local time, the same rule a naive
    string follows, so both spellings of one instant build the same filter in
    any time zone. A ``date`` is midnight of that day, like ``"2024-01-01"``."""
    as_string = _format_api_dates(["2024-01-01T10:00:00", None], date=date)
    naive_datetime = [datetime.datetime(2024, 1, 1, 10), None]  # noqa: DTZ001
    assert _format_api_dates(naive_datetime, date=date) == as_string
    naive_timestamp = [pd.Timestamp("2024-01-01T10:00:00"), None]
    assert _format_api_dates(naive_timestamp, date=date) == as_string
    assert _format_api_dates(datetime.date(2024, 1, 1), date=date) == (
        _format_api_dates("2024-01-01", date=date)
    )


@pytest.mark.parametrize("value", [20240101, [20240101, None], 1.5, b"2024-01-01"])
def test_format_api_dates_rejects_other_types_naming_the_argument(value):
    """A number is not a date. It used to fail with an ``AttributeError`` from
    inside the formatter; the message now names the caller's argument and the
    types it accepts."""
    with pytest.raises(ValueError) as excinfo:
        _format_api_dates(value, name="time")
    message = str(excinfo.value)
    assert message.startswith("time could not be read as a date")
    assert "pandas.Timestamp" in message


def _make_response(status, body, reason=None, content_type="text/html"):
    headers = {"Content-Type": content_type}
    extensions = {}
    if reason is not None:
        extensions["reason_phrase"] = reason.encode("utf-8")
    return httpx.Response(
        status_code=status,
        content=body.encode("utf-8"),
        headers=headers,
        extensions=extensions,
    )


def test_error_body_handles_non_json_html_response():
    """A non-JSON 502 HTML body must be summarized, not raise JSONDecodeError."""
    html = (
        "<html>\r\n<head><title>502 Bad Gateway</title></head>"
        "<body><center><h1>502 Bad Gateway</h1></center><hr>"
        "<center>openresty</center></body></html>"
    )
    resp = _make_response(502, html, reason="Bad Gateway")
    msg = _error_body(resp)
    assert "502" in msg
    assert "Bad Gateway" in msg


def test_error_body_handles_empty_response_body():
    """An empty error body returns a status/reason message without raising."""
    resp = _make_response(500, "", reason="Internal Server Error")
    msg = _error_body(resp)
    assert msg == "500: Internal Server Error."


def test_error_body_truncates_long_non_json_body():
    """Non-JSON bodies are truncated to 200 chars to keep the message readable."""
    body = ("x" * 200) + "Y" + ("z" * 299)
    resp = _make_response(502, body, reason="Bad Gateway")
    msg = _error_body(resp)
    assert "x" * 200 in msg
    assert (("x" * 200) + "Y") not in msg


def test_error_body_still_parses_well_formed_json():
    """JSON error bodies continue to render code/description fields."""
    resp = _make_response(
        400,
        '{"code": "BadRequest", "description": "missing parameter"}',
        reason="Bad Request",
        content_type="application/json",
    )
    msg = _error_body(resp)
    assert "400" in msg
    assert "BadRequest" in msg
    assert "missing parameter" in msg


def test_parse_retry_after_handles_none_and_empty():
    """Absent or empty header → ``None`` (no quota signal). The chunker
    treats ``None`` as a signal to use its own retry policy, so this
    branch must not return a misleading 0."""
    assert _parse_retry_after(None) is None
    assert _parse_retry_after("") is None
    assert _parse_retry_after("   ") is None


def test_parse_retry_after_parses_delta_seconds():
    """Integer and float forms of delta-seconds (the common shape USGS
    sends) are parsed directly without entering the HTTP-date branch."""
    assert _parse_retry_after("120") == 120.0
    assert _parse_retry_after("0") == 0.0
    assert _parse_retry_after("42.5") == 42.5
    # Surrounding whitespace is stripped before parsing.
    assert _parse_retry_after("  30  ") == 30.0


def test_parse_retry_after_clamps_negative_delta_to_zero():
    """A negative delta-seconds means retry immediately.
    Returning the negative value would let callers pass it to
    ``time.sleep`` and get a ``ValueError`` — clamp at the source."""
    assert _parse_retry_after("-10") == 0.0
    assert _parse_retry_after("-0.5") == 0.0


def test_parse_retry_after_supports_http_date_and_rejects_garbage():
    """Both standard header forms are accepted; malformed values use backoff.

    A date is converted to seconds the same way as the delta-seconds form, however
    far in the future it is: an over-long wait stops the retry and reaches the
    caller on ``.retry_after`` rather than being discarded.
    """
    assert _parse_retry_after("not-a-date") is None
    assert _parse_retry_after("Wed, 21 Oct 2099 07:28:00 GMT") > 0


def test_raise_for_non_200_raises_service_unavailable_for_5xx():
    """5xx must be raised as the typed ``ServiceUnavailable`` so the chunker can
    wrap it as a resumable ``ServiceInterrupted`` rather than treating it as a
    fatal error."""
    resp = _make_response(503, "", reason="Service Unavailable")
    resp.headers["Retry-After"] = "120"
    with pytest.raises(ServiceUnavailable) as excinfo:
        _raise_for_non_200(resp)
    assert excinfo.value.retry_after == 120.0


def test_raise_for_non_200_attaches_retry_after_to_rate_limited():
    """``Retry-After`` on a 429 response must be set on
    ``RateLimited.retry_after`` so the chunker can report it on
    ``QuotaExhausted.retry_after`` for callers to apply."""
    resp = _make_response(429, "", reason="Too Many Requests")
    resp.headers["Retry-After"] = "60"
    with pytest.raises(RateLimited) as excinfo:
        _raise_for_non_200(resp)
    assert excinfo.value.retry_after == 60.0


def test_403_reports_the_services_own_reason():
    """A 403 envelope must be shown to the user rather than fixed text.

    The message was fixed text naming only "query exceeding server limits", and never
    read the body -- so a revoked ``API_USGS_PAT``, the most common 403, was reported as
    a query-size problem.
    """
    resp = _make_response(
        403,
        '{"code": "Forbidden", "description": "API key revoked"}',
        reason="Forbidden",
        content_type="application/json",
    )
    with pytest.raises(HTTPError) as excinfo:
        _raise_for_non_200(resp)
    assert "API key revoked" in str(excinfo.value)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ('{"message": "API key is invalid"}', "403: API key is invalid."),
        (
            '{"error": {"code": "API_KEY_INVALID", '
            '"message": "An invalid api_key was supplied"}}',
            "403: API_KEY_INVALID. An invalid api_key was supplied.",
        ),
        (
            '{"code": "Forbidden", "description": null, "message": "API key revoked"}',
            "403: Forbidden. API key revoked.",
        ),
        (
            '{"code": "Forbidden", "description": "", "message": "API key revoked"}',
            "403: Forbidden. API key revoked.",
        ),
    ],
    ids=(
        "flat-message",
        "nested-live-envelope",
        "null-description",
        "empty-description",
    ),
)
def test_403_with_a_gateway_json_message_shows_the_message(body, expected):
    """Gateway JSON errors are rendered deliberately, not as raw JSON."""
    resp = _make_response(
        403,
        body,
        reason="Forbidden",
        content_type="application/json",
    )
    with pytest.raises(HTTPError) as excinfo:
        _raise_for_non_200(resp)
    message = str(excinfo.value)
    assert message == expected
    assert "{" not in message


def test_403_with_a_non_json_body_shows_it_like_any_other_status():
    """A WAF 403 is plain text; discarding it was the bug this PR fixes, so
    403 shares the snippet path rather than having its own."""
    resp = _make_response(403, "Access Denied: API key revoked", reason="Forbidden")
    with pytest.raises(HTTPError) as excinfo:
        _raise_for_non_200(resp)
    assert "API key revoked" in str(excinfo.value)


def test_403_without_an_envelope_names_the_credential_cause():
    """With no body to quote, both plausible causes are offered."""
    resp = _make_response(403, "", reason="Forbidden")
    with pytest.raises(HTTPError) as excinfo:
        _raise_for_non_200(resp)
    message = str(excinfo.value)
    assert "API_USGS_PAT" in message and "server limits" in message


def test_error_messages_name_the_url():
    """Without the URL a failed chunk in a fan-out cannot be traced back to
    the request that produced it -- the message is all the interruption holds."""
    request = httpx.Request("GET", "https://api.waterdata.usgs.gov/ogcapi/v1/x")
    resp = httpx.Response(400, content=b"", request=request)
    with pytest.raises(HTTPError) as excinfo:
        _raise_for_non_200(resp)
    assert "https://api.waterdata.usgs.gov/ogcapi/v1/x" in str(excinfo.value)


def test_error_message_survives_a_response_with_no_request():
    """An error path must not fail while reporting a failure."""
    with pytest.raises(HTTPError):
        _raise_for_non_200(_make_response(400, "", reason="Bad Request"))


def test_raise_for_non_200_400_raises_http_error():
    """400 raises a fatal ``HTTPError`` (status_code=400) the chunker won't
    resume. It must NOT be a ``TransientError`` so the chunker's classifier
    treats it as fatal rather than wrapping it as resumable."""
    resp = _make_response(
        400,
        '{"code": "BadRequest", "description": "missing parameter"}',
        reason="Bad Request",
        content_type="application/json",
    )
    with pytest.raises(HTTPError) as excinfo:
        _raise_for_non_200(resp)
    assert excinfo.value.status_code == 400
    # Fatal, not transient: the chunker uses ``isinstance(_, TransientError)``
    # to decide whether to wrap a failure as a resumable ChunkInterrupted.
    assert not isinstance(excinfo.value, TransientError)


def test_next_req_url_rejects_cross_host():
    """``_next_req_url`` must refuse to follow a next-page link to a
    different host. The original request's headers (including any
    auth-like artifacts) were built for the original host; following
    a server-supplied cross-host URL would leak them — and the URL
    itself could be sensitive."""
    resp = mock.MagicMock()
    resp.url = httpx.URL("https://api.waterdata.usgs.gov/page1")
    body = {
        "numberReturned": 1,
        "features": [{"id": "1"}],
        "links": [{"rel": "next", "href": "https://evil.example.org/secret"}],
    }
    with pytest.raises(RuntimeError, match="cross-host next-page"):
        _next_req_url(resp, body=body)


def test_next_req_url_strips_embedded_credentials():
    """A same-host next link with ``user:pass@`` must not be kept.

    The cross-host guard passes here by construction -- the host matches -- so
    nothing else would catch it. httpx derives ``Authorization: Basic`` from
    userinfo, so following the link verbatim would create a credential the caller
    never configured and send it alongside the real API key.
    """
    resp = mock.MagicMock()
    resp.url = httpx.URL("https://api.waterdata.usgs.gov/page1")
    body = {
        "numberReturned": 1,
        "features": [{"id": "1"}],
        "links": [
            {"rel": "next", "href": "https://attacker:pw@api.waterdata.usgs.gov/page2"}
        ],
    }
    following = _next_req_url(resp, body=body)
    assert following == "https://api.waterdata.usgs.gov/page2"
    # Asserted through a real client: ``httpx.Request`` alone never derives the
    # header from userinfo, so checking it there would pass for any URL.
    with httpx.Client(
        transport=httpx.MockTransport(lambda request: httpx.Response(200))
    ) as client:
        sent = client.build_request("GET", following)
    assert sent.headers.get("Authorization") is None


def test_check_ogc_requests_raises_typed_on_5xx(httpx_mock):
    """``_check_ogc_requests`` routes a non-200 through ``_raise_for_non_200``,
    so a 5xx is raised as the typed ``ServiceUnavailable`` — the same typed
    contract as the main data path, not a raw ``httpx`` error."""
    httpx_mock.add_response(
        method="GET",
        url=f"{OGC_API_URL}/collections/daily/schema",
        status_code=503,
        json={"code": "ServiceUnavailable", "description": "maintenance window"},
    )
    with pytest.raises(ServiceUnavailable):
        _check_ogc_requests(endpoint="daily", req_type="schema", base_url=OGC_API_URL)


@pytest.mark.parametrize(
    "name, expected",
    [
        ("waterLevelObs", "water_level_obs"),  # camelCase -> snake_case
        ("monitoring_location_id", "monitoring_location_id"),  # already snake
        ("value", "value"),  # all-lowercase unchanged
        ("navd88", "navd88"),  # letter/digit boundary NOT split
        ("someField", "some_field"),  # simple camelCase
        ("PascalCase", "pascal_case"),  # leading capital
        # Runs of capitals are best-effort: only the lower->Upper boundary
        # before the run is split, so the acronym stays joined to the next word.
        ("someXMLField", "some_xmlfield"),
    ],
)
def test_to_snake_case(name, expected):
    assert _to_snake_case(name) == expected


def test_get_stats_por_forwards_normal_type(monkeypatch):
    """``normal_type`` reaches the observationNormals request (parity with R's
    ``read_waterdata_stats_por``). Guards against the param being dropped from
    the forwarded args (e.g. accidentally added to ``_get_args``'s exclude)."""
    captured: dict = {}

    def fake_get_data(args, service, expand_percentiles, client=None):
        captured.update(args=args, service=service)
        return pd.DataFrame(), mock.Mock()

    monkeypatch.setattr(_stats_module, "get_data", fake_get_data)
    get_stats_por(monitoring_location_id="USGS-1", normal_type="MOY")
    assert captured["service"] == "observationNormals"
    assert captured["args"].get("normal_type") == "MOY"


def test_get_stats_date_range_forwards_interval_type(monkeypatch):
    """``interval_type`` (multi-value) reaches the observationIntervals request
    (parity with R's ``read_waterdata_stats_daterange``)."""
    captured: dict = {}

    def fake_get_data(args, service, expand_percentiles, client=None):
        captured.update(args=args, service=service)
        return pd.DataFrame(), mock.Mock()

    monkeypatch.setattr(_stats_module, "get_data", fake_get_data)
    get_stats_date_range(monitoring_location_id="USGS-1", interval_type=["M", "CY"])
    assert captured["service"] == "observationIntervals"
    assert captured["args"].get("interval_type") == ["M", "CY"]


def test_with_state_routes_into_native_queryable():
    """``_with_state`` resolves the canonical ``state`` argument into the
    endpoint's native queryable (any encoding -> the requested representation)
    and leaves args without ``state`` unchanged."""
    assert _utils_module._with_state({"state": "WI"}, to="name", into="state_name") == {
        "state_name": "Wisconsin"
    }
    assert _utils_module._with_state(
        {"state": "Wisconsin"}, to="fips_us", into="state_code"
    ) == {"state_code": "US:55"}
    # Multi-value state fans out element-wise.
    assert _utils_module._with_state(
        {"state": ["WI", "55"]}, to="name", into="state_name"
    ) == {"state_name": ["Wisconsin", "Wisconsin"]}
    # No ``state`` -> mapping returned unchanged.
    assert _utils_module._with_state(
        {"state_name": "Ohio"}, to="name", into="state_name"
    ) == {"state_name": "Ohio"}


def test_with_state_conflict_raises():
    """Passing ``state`` together with a native ``state_code``/``state_name``
    is ambiguous and raises."""
    with pytest.raises(ValueError, match="cannot be combined"):
        _utils_module._with_state(
            {"state": "WI", "state_code": "55"}, to="name", into="state_name"
        )
    with pytest.raises(ValueError, match="cannot be combined"):
        _utils_module._with_state(
            {"state": "WI", "state_name": "Wisconsin"}, to="name", into="state_name"
        )


def test_with_state_conflict_via_queryables_raises():
    """A native state param arriving through ``**queryables`` (i.e. not an
    explicit getter parameter, as with ``get_time_series_metadata``'s
    ``state_code``) is flattened before the mutual-exclusion check, so combining
    it with ``state`` still raises rather than sending both filters."""
    with pytest.raises(ValueError, match="cannot be combined"):
        _utils_module._with_state(
            {"state": "WI", "queryables": {"state_code": "55"}},
            to="name",
            into="state_name",
        )


def test_ogc_getter_resolves_state_at_getter_layer(monkeypatch):
    """The OGC getters resolve the unified ``state`` into ``state_name``
    themselves (any encoding), so the shared ``get_ogc_data`` wrapper stays
    state-agnostic."""
    import dataretrieval.waterdata.metadata as _metadata

    captured: dict = {}

    def fake_get_ogc_data(args, collection, *a, **k):
        captured.update(args=args, collection=collection)
        return pd.DataFrame(), mock.Mock()

    monkeypatch.setattr(_metadata, "get_ogc_data", fake_get_ogc_data)
    _metadata.get_monitoring_locations(state="55")  # FIPS in -> full name out
    assert captured["args"].get("state_name") == "Wisconsin"
    assert "state" not in captured["args"]


def test_get_ogc_data_wrapper_does_not_touch_state():
    """``get_ogc_data`` no longer rewrites a ``state`` key, so a passthrough
    query dict (e.g. from ``get_reference_table``) is forwarded unchanged."""
    captured: dict = {}

    def fake_engine_get_ogc_data(args, collection, output_id, **k):
        captured["args"] = dict(args)
        return pd.DataFrame(), mock.Mock()

    with mock.patch.object(
        _utils_module, "_facade_get_ogc_data", fake_engine_get_ogc_data
    ):
        _utils_module.get_ogc_data({"state": "WI"}, "monitoring-locations")
    assert captured["args"] == {"state": "WI"}


@pytest.mark.parametrize(
    "name", ["x_api_key", "x-api-key", "api_token", "access_token", "pat", "auth"]
)
def test_credential_shaped_queryables_are_rejected(name):
    """The denylist matches spellings, not just a few exact names.

    ``x_api_key`` is the likely one -- it matches the ``X-Api-Key`` header
    the README documents -- and an exact-match list let it through into the
    query string.
    """
    with pytest.raises(TypeError, match="Credentials cannot be passed"):
        _flatten_queryables({"queryables": {name: "SECRET"}})


@pytest.mark.parametrize(
    "name", ["state_name", "site_type_code", "monitoring_location_id", "qualifier"]
)
def test_real_queryables_still_pass_through(name):
    assert _flatten_queryables({"queryables": {name: "v"}}) == {name: "v"}


# ---------------------------------------------------------------------------
# Feature-frame fast paths (vectorized points, flat properties)
# ---------------------------------------------------------------------------

_POINT_FEATURES = [
    {
        "id": "f-1",
        "properties": {"id": "wire-1", "value": "1", "site": "USGS-A"},
        "geometry": {"type": "Point", "coordinates": [-77.1, 38.9]},
    },
    {
        "id": "f-2",
        "properties": {"id": "wire-2", "value": "2", "site": "USGS-B"},
        "geometry": {"type": "Point", "coordinates": [-80.0, 40.0]},
    },
    {
        # No geometry at all (NGWMN observation shape).
        "id": "f-3",
        "properties": {"id": "wire-3", "value": "3", "site": "USGS-C"},
    },
]


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
def test_spatial_fast_path_matches_from_features():
    """The vectorized point build is a pure speedup: identical frame,
    column order, CRS, and missing-geometry handling as the
    ``from_features`` fallback — including the feature-level ``id``
    overwriting a properties ``id`` column."""
    fast = _shaping_module._spatial_feature_frame(_POINT_FEATURES)
    fallback = _shaping_module._geo_feature_frame(_POINT_FEATURES)
    fallback["id"] = [feature["id"] for feature in _POINT_FEATURES]
    fallback = fallback[["id", "geometry", "value", "site"]]

    pd.testing.assert_frame_equal(fast, fallback)
    assert fast.crs == "EPSG:4326"
    assert list(fast["id"]) == ["f-1", "f-2", "f-3"]
    assert fast.geometry.isna().tolist() == [False, False, True]


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
def test_spatial_non_point_geometry_uses_from_features():
    """A non-point geometry anywhere disables the vectorized build; the
    result still carries the real geometry via ``from_features``."""
    features = _POINT_FEATURES[:1] + [
        {
            "id": "f-poly",
            "properties": {"value": "4"},
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 0]]],
            },
        }
    ]
    with mock.patch.object(pd, "DataFrame", side_effect=AssertionError):
        assert _shaping_module._point_feature_frame(features) is None

    df = _shaping_module._spatial_feature_frame(features)
    fallback = _shaping_module._geo_feature_frame(features)
    fallback["id"] = [feature["id"] for feature in features]
    pd.testing.assert_frame_equal(df, fallback[df.columns])
    assert df.geometry.iloc[1].geom_type == "Polygon"


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
@pytest.mark.parametrize(
    "coordinates",
    [
        pytest.param([1.0, 2.0, 3.0], id="3d"),
        pytest.param([1.0], id="single"),
        pytest.param({"x": 1.0, "y": 2.0}, id="mapping"),
        # A pair of non-scalars passes the shape check and is refused by the
        # array build instead, which is the only param reaching that branch.
        pytest.param([[1.0, 2.0], [3.0, 4.0]], id="ragged"),
    ],
)
def test_point_geometries_rejects_malformed_coordinates(coordinates):
    """Coordinates that are not a usable 2-element pair disable the fast path
    rather than building a wrong geometry."""
    features = [
        {
            "id": "f",
            "properties": {},
            "geometry": {"type": "Point", "coordinates": coordinates},
        }
    ]
    assert _shaping_module._point_geometries(features) is None


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
@pytest.mark.parametrize(
    "properties",
    [
        [{"nested": {"x": {"y": 1}}}, {"nested": {"x": "z"}}],
        [{"nested": None}, {"nested": "scalar"}, {}, {"nested": {"x": "y"}}],
        [{"nested": [1, 2]}, {"other": 3}, {"nested": {"x": "y"}}],
    ],
    ids=["nested", "mixed-sparse", "list-and-dict"],
)
def test_spatial_nested_properties_match_the_fallback(properties):
    features = [
        {
            "id": str(index),
            "properties": values,
            "geometry": {"type": "Point", "coordinates": [index, 2]},
        }
        for index, values in enumerate(properties)
    ]
    fallback = _shaping_module._geo_feature_frame(features)
    with (
        mock.patch.object(
            _shaping_module, "_holds_nested_value", side_effect=AssertionError
        ),
        mock.patch.object(pd, "json_normalize", side_effect=AssertionError),
    ):
        fast = _shaping_module._point_feature_frame(features)
        all_points = _shaping_module._spatial_feature_frame(features)
    assert fast is not None
    pd.testing.assert_frame_equal(fast[fallback.columns], fallback)

    mixed = features + [
        {
            "id": "line",
            "properties": properties[-1],
            "geometry": {"type": "LineString", "coordinates": [[0, 0], [1, 1]]},
        }
    ]
    with_a_line = _shaping_module._spatial_feature_frame(mixed)
    assert list(all_points.columns) == list(with_a_line.columns)
    assert "nested" in all_points.columns and "nested_x" not in all_points.columns
    assert list(pd.concat([all_points, with_a_line]).columns) == list(
        all_points.columns
    )


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
@pytest.mark.parametrize("coordinates", [[None, None], [None, 2], [1, None]])
def test_spatial_null_coordinates_match_from_features(coordinates):
    features = [
        {
            "properties": {"value": 1},
            "geometry": {"type": "Point", "coordinates": coordinates},
        }
    ]
    assert _shaping_module._point_feature_frame(features) is None
    if coordinates == [None, None]:
        fallback = _shaping_module._geo_feature_frame(features)
        result = _shaping_module._spatial_feature_frame(features)
        pd.testing.assert_frame_equal(result[fallback.columns], fallback)
        assert result.geometry.iloc[0].wkt == "POINT EMPTY"
    else:
        with pytest.raises(TypeError) as expected:
            _shaping_module._geo_feature_frame(features)
        with pytest.raises(type(expected.value)) as actual:
            _shaping_module._spatial_feature_frame(features)
        assert str(actual.value) == str(expected.value)


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
@pytest.mark.parametrize("properties", [{}, None, {"nested": {"x": 1}}])
def test_spatial_all_missing_geometry_skips_point_construction(properties):
    features = [
        {"properties": properties},
        {"properties": properties, "geometry": None},
        {"properties": properties, "geometry": {}},
    ]
    fallback = _shaping_module._geo_feature_frame(features)
    with mock.patch.object(
        _shaping_module.gpd, "points_from_xy", side_effect=AssertionError
    ):
        result = _shaping_module._point_feature_frame(features)
    assert result is not None
    pd.testing.assert_frame_equal(result[fallback.columns], fallback)
    assert result.geometry.isna().all()
    assert result.crs == "EPSG:4326"


@pytest.mark.skipif(not _shaping_module.GEOPANDAS, reason="requires geopandas")
def test_spatial_geometry_property_collision_preserves_fallback():
    features = [
        {
            "properties": {"geometry": None, "value": 1},
            "geometry": {"type": "Point", "coordinates": [1, 2]},
        }
    ]
    assert _shaping_module._point_feature_frame(features) is None
    fallback = _shaping_module._geo_feature_frame(features)
    result = _shaping_module._spatial_feature_frame(features)
    pd.testing.assert_frame_equal(result[fallback.columns], fallback)
    assert result.geometry.iloc[0] is None


def test_properties_frame_flat_matches_normalize():
    """Flat properties take the plain-DataFrame path and match
    ``json_normalize`` exactly."""
    properties = [
        {"a": "1", "b": None},
        {"a": "2", "b": "x"},
    ]
    fast = _shaping_module._properties_frame([{"properties": p} for p in properties])
    pd.testing.assert_frame_equal(fast, pd.json_normalize(properties, sep="_"))


def test_properties_frame_nested_still_normalizes():
    """One nested value anywhere routes the whole page through
    ``json_normalize`` so no row keeps a raw dict."""
    properties = [
        {"a": "1", "nested": None},
        {"a": "2", "nested": "scalar"},
        {"a": "3"},
        {"a": "4", "nested": {"x": "y", "deeper": {"z": 1}}},
    ]
    df = _shaping_module._properties_frame([{"properties": p} for p in properties])
    pd.testing.assert_frame_equal(df, pd.json_normalize(properties, sep="_"))
    assert "nested_x" in df.columns
    assert not any(isinstance(v, dict) for v in df.to_numpy().ravel())


class TestWireIdSwitch:
    """The API keys every collection on ``id``; callers spell it after the
    collection (``monitoring_location_id``). The switch happens here, and
    dropping an alias without moving its value to ``id`` sends an
    unfiltered query."""

    def test_the_collection_scoped_spelling_becomes_id(self):
        from dataretrieval.ogc.requests import _switch_arg_id

        # The collection-derived spelling takes precedence over the getter's own
        # id_name.
        out = _switch_arg_id(
            {"monitoring_locations_id": "USGS-01646500"},
            "some_other_id",
            "monitoring-locations",
        )
        assert out == {"id": "USGS-01646500"}

    def test_the_getters_own_id_name_becomes_id(self):
        """A getter whose id argument is not the collection name + ``_id``
        still has its spelling translated."""
        from dataretrieval.ogc.requests import _switch_arg_id

        out = _switch_arg_id({"site_id": "X"}, "site_id", "daily")
        assert out == {"id": "X"}

    def test_an_explicit_id_wins_and_the_aliases_are_dropped(self):
        from dataretrieval.ogc.requests import _switch_arg_id

        out = _switch_arg_id(
            {"id": "chosen", "daily_id": "ignored"}, "daily_id", "daily"
        )
        assert out == {"id": "chosen"}


def test_extract_features_returns_none_for_a_missing_body():
    """``None`` means "give the caller an empty frame". An empty features list
    is a real mid-pagination shape, and letting it through would fail the
    downstream merge with a missing join key rather than returning nothing."""
    from dataretrieval.waterdata.stats import _extract_features

    assert _extract_features(None) is None
    assert _extract_features({"features": []}) is None
    assert _extract_features({"features": [{"id": 1}]}) == [{"id": 1}]


def test_next_req_url_parses_the_body_when_not_handed_one():
    """The page walk normally passes the already-parsed body to avoid a second
    parse; the no-body path is what a caller outside the walk gets, and it must
    still find the link rather than returning None and truncating the walk."""
    from dataretrieval.ogc.engine import _next_req_url

    payload = {
        "features": [{"id": 1}],
        "links": [{"rel": "next", "href": "https://example.test/page2"}],
    }
    response = httpx.Response(
        200, json=payload, request=httpx.Request("GET", "https://example.test/page1")
    )

    assert _next_req_url(response) == "https://example.test/page2"


def test_next_req_url_stops_on_a_page_with_no_features():
    """A ``next`` link on a featureless page is the service's pagination continuing past
    the end; following it would loop.
    """
    from dataretrieval.ogc.engine import _next_req_url

    payload = {
        "features": [],
        "links": [{"rel": "next", "href": "https://example.test/page2"}],
    }
    response = httpx.Response(
        200, json=payload, request=httpx.Request("GET", "https://example.test/page1")
    )

    assert _next_req_url(response) is None


class TestOgcJsonErrorDetail:
    """The service's own wording is used when it sends one; anything else
    must fall back to the status-derived message rather than raising while
    building an error."""

    def test_a_non_json_body_yields_no_detail(self):
        from dataretrieval.ogc.errors import _json_error_detail

        resp = httpx.Response(400, text="<html>gateway</html>")
        assert _json_error_detail(resp) is None

    def test_a_json_scalar_body_yields_no_detail(self):
        """A bare string or list is valid JSON but has no error envelope."""
        from dataretrieval.ogc.errors import _json_error_detail

        assert _json_error_detail(httpx.Response(400, json="just a string")) is None
        assert _json_error_detail(httpx.Response(400, json=[1, 2, 3])) is None


@pytest.mark.parametrize(
    ("value", "sent"),
    [
        # Minute precision and spaces around "/" were sent unchanged before
        # interval strings were parsed, and the service accepts both.
        ("2024-01-01T10:00Z/..", "2024-01-01T10:00:00Z/.."),
        ("2024-01-01T10:00:00Z / 2024-01-02T00:00:00Z", None),
        # Truncating fractional seconds would change a closed bound. The Water
        # Data, NGWMN, and STAC services accept them (checked 2026-10-12).
        ("2024-01-01T10:00:00.999Z", "2024-01-01T10:00:00.999Z"),
        (["2024-01-01T10:00:00.5Z", None], "2024-01-01T10:00:00.5Z/.."),
    ],
    ids=["minute_precision", "space_around_slash", "fraction", "fraction_range"],
)
def test_format_api_dates_accepts_minutes_spaces_and_fractions(value, sent):
    expected = sent or "2024-01-01T10:00:00Z/2024-01-02T00:00:00Z"
    assert _format_api_dates(value, name="time") == expected


@pytest.mark.parametrize(
    ("value", "date", "sent"),
    [
        ("2024-03-01/2024-03-02", False, "2024-03-01T00:00:00Z/2024-03-02T00:00:00Z"),
        (["2024-03-01T10:00:00", None], False, "2024-03-01T10:00:00Z/.."),
        # An aware value is converted to UTC before its date is taken.
        ("2024-03-01T22:00:00-05:00", True, "2024-03-02"),
    ],
    ids=["naive_dates", "naive_time", "aware_date_only"],
)
def test_format_api_dates_reads_a_naive_value_as_utc(monkeypatch, value, date, sent):
    """As in pandas, a naive value is UTC rather than the machine's local time,
    so ``time="2024-03-01/2024-03-02"`` sends the same range on every machine."""
    # Where the process zone can be set (not Windows), use one that is not UTC,
    # so reading a naive value as local time would fail.
    can_set_zone = hasattr(time, "tzset")
    if can_set_zone:
        monkeypatch.setenv("TZ", "America/Chicago")
        time.tzset()
    try:
        assert _format_api_dates(value, date=date) == sent
    finally:
        monkeypatch.undo()
        if can_set_zone:
            time.tzset()
