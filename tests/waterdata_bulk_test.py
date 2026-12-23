"""``waterdata.bulk.get_daily`` / ``get_continuous``: the files and the API's changes.

The STAC search and the file downloads are mocked over HTTP. The OGC query
is replaced with a recorder: its own tests live with the OGC engine, and what
matters here is which query the bulk path sends and how it merges the answer.
"""

import inspect
import io
import os
import re
import sys
import traceback
import urllib.parse
from datetime import UTC, date, datetime, timedelta
from email.utils import format_datetime

import httpx2
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import dataretrieval
from dataretrieval import waterdata
from dataretrieval._response_metadata import BaseMetadata
from dataretrieval.configuration import Configuration
from dataretrieval.exceptions import HTTPError, ResultTooLarge
from dataretrieval.interruptions import FanOutInterrupted, ServiceInterrupted
from dataretrieval.ogc.filters import _split_top_level_or
from dataretrieval.transport import retry
from dataretrieval.transport.fanout import FanOut, empty_response
from dataretrieval.waterdata import WaterdataConfiguration, bulk
from dataretrieval.waterdata.bulk import _changes, _files, _query, _retrieval

SEARCH_RE = re.compile(r"^https://api\.waterdata\.usgs\.gov/stac/v0/search(\?.*)?$")
FILES = "https://api.waterdata.usgs.gov/stac-files"
ITEMS_RE = re.compile(
    r"^https://api\.waterdata\.usgs\.gov/ogcapi/v\d+/collections/daily/items(\?.*)?$"
)
SNAPSHOT = datetime(2026, 11, 21, 4, 0, tzinfo=UTC)
#: Written long enough after ``SNAPSHOT`` that the cutoff is exact.
WRITTEN = {"last-modified": "Mon, 23 Nov 2026 04:00:00 GMT"}


def _parquet(rows, collection="daily"):
    """A file in the published schema: strings for value, list qualifier."""
    columns = {
        "time_series_id": [r.get("ts", "a") for r in rows],
        "monitoring_location_id": [r.get("site", "USGS-01") for r in rows],
        "parameter_code": [r.get("pc", "00060") for r in rows],
        "statistic_id": [r.get("stat", "00003") for r in rows],
        "time": [r["time"] for r in rows],
        "value": [r["value"] for r in rows],
        "unit_of_measure": ["ft^3/s"] * len(rows),
        "approval_status": [r.get("approval", "Approved") for r in rows],
        "qualifier": [r.get("qualifier") for r in rows],
        "last_modified": [r.get("modified", SNAPSHOT) for r in rows],
    }
    time_type = pa.date32() if collection == "daily" else pa.timestamp("us", "UTC")
    schema = pa.schema(
        [
            ("time_series_id", pa.large_string()),
            ("monitoring_location_id", pa.large_string()),
            ("parameter_code", pa.large_string()),
            ("statistic_id", pa.large_string()),
            ("time", time_type),
            ("value", pa.large_string()),
            ("unit_of_measure", pa.large_string()),
            ("approval_status", pa.large_string()),
            ("qualifier", pa.list_(pa.string())),
            ("last_modified", pa.timestamp("us", "UTC")),
        ]
    )
    buf = io.BytesIO()
    pq.write_table(pa.table(columns, schema=schema), buf)
    return buf.getvalue()


def _item(site, collection="daily", assets=("data",)):
    base = f"{FILES}/{collection}/{site}/{site}"
    hrefs = {"data": f"{base}.parquet", "current": f"{base}-hot.parquet"}
    hrefs["historical"] = f"{base}.parquet"
    return {
        "id": site,
        "geometry": {"type": "Point", "coordinates": [-74.5, 41.9]},
        "properties": {"monitoring_location_id": site},
        "assets": {a: {"href": hrefs[a], "roles": ["data", a]} for a in assets},
    }


def _api_frame(rows, collection="daily"):
    """What ``get_ogc_data`` returns, with ``skip_geometry=True``."""
    id_col = "daily_id" if collection == "daily" else "continuous_id"
    df = pd.DataFrame(
        {
            "time_series_id": [r.get("ts", "a") for r in rows],
            "monitoring_location_id": [r.get("site", "USGS-01") for r in rows],
            "parameter_code": ["00060"] * len(rows),
            "statistic_id": ["00003"] * len(rows),
            "time": pd.to_datetime([r["time"] for r in rows]).astype("datetime64[us]"),
            "value": [float(r["value"]) for r in rows],
            "unit_of_measure": ["ft^3/s"] * len(rows),
            "approval_status": [r.get("approval", "Approved") for r in rows],
            "qualifier": [None] * len(rows),
            "last_modified": pd.to_datetime([SNAPSHOT] * len(rows)),
            id_col: [f"uuid-{i}" for i in range(len(rows))],
        }
    )
    if collection == "continuous":
        df["time"] = df["time"].dt.tz_localize("UTC")
    return df


def _response(seconds=0.0, remaining=None, url="https://api.waterdata.usgs.gov/"):
    """A sent response: its elapsed time and remaining quota."""
    headers = {} if remaining is None else {"x-ratelimit-remaining": str(remaining)}
    return empty_response(200, url, httpx2.Headers(headers), timedelta(seconds=seconds))


def _call(plan, answer):
    """A call that sends nothing and returns ``answer()`` when it is complete."""

    async def fetch(_):
        return pd.DataFrame(), _response()

    return FanOut(
        plan, fetch, finalize=lambda *_: (answer(), BaseMetadata(_response()))
    )


@pytest.fixture
def ogc(monkeypatch):
    """Record the OGC queries, and answer the change query from ``ogc.answers``.

    ``ogc.guessed`` is the requests sent beside the downloads, and ``ogc.requests``
    those sent after them. The files here are always older than the guess.
    """

    class Recorder:
        def __init__(self):
            self.queries = []
            self.guessed = None
            self.requests = []
            self.answers = []
            #: Each location's first record in the metadata.
            self.begin = {"USGS-01": pd.Timestamp("2010-01-01", tz="UTC")}

        def __call__(self, args, collection, *, requests=None):
            self.queries.append((collection, dict(args)))
            if collection == "time-series-metadata":
                return _call([args], self.series)
            if self.guessed is None:
                self.guessed = requests
            else:
                self.requests += requests
            return _call(requests, self.answer)

        def series(self):
            columns = {"monitoring_location_id": [*self.begin]}
            return pd.DataFrame({**columns, "begin": [*self.begin.values()]})

        def answer(self):
            return self.answers.pop(0) if self.answers else _api_frame([])

    recorder = Recorder()
    monkeypatch.setattr(_changes, "ogc_call", recorder)
    return recorder


def _no_file(httpx_mock, *paths):
    for path in paths:
        httpx_mock.add_response(url=f"{FILES}/{path}.parquet", status_code=404)


def _changes_of(*sites, since="2026-11-21T04:00:00Z", **time):
    """The request for the records of ``sites`` changed after ``since``."""
    return {
        "monitoring_location_id": list(sites),
        "filter": f"last_modified > '{since}'",
        "filter_lang": "cql-text",
        **time,
    }


def test_file_rows_merge_with_api_changes_and_the_api_wins(httpx_mock, ogc):
    site = "USGS-01"
    _daily_file(
        httpx_mock,
        site,
        [
            {"site": site, "time": date(2020, 1, 1), "value": "1"},
            {
                "site": site,
                "time": date(2020, 1, 2),
                "value": "2",
                "qualifier": ["ICE"],
            },
        ],
    )
    # Day 2 was revised after the snapshot, and day 3 is new.
    ogc.answers.append(
        _api_frame(
            [
                {"site": site, "time": "2020-01-02", "value": "20"},
                {"site": site, "time": "2020-01-03", "value": "3"},
            ]
        )
    )

    df, md = bulk.get_daily(
        monitoring_location_id=site,
        parameter_code="00060",
        skip_geometry=True,
    )

    assert df["value"].tolist() == [1.0, 20.0, 3.0]
    assert df["time"].dtype == "datetime64[us]"
    # The files contain no record id, so the result has none.
    assert "daily_id" not in df.columns
    _, query = ogc.queries[0]
    assert query["parameter_code"] == "00060"
    # From the file's newest change exactly, so none of its rows are sent again.
    assert ogc.requests == [_changes_of("USGS-01")]


def test_a_filter_on_a_mutable_column_is_applied_after_the_merge(httpx_mock, ogc):
    """A record Provisional in the file and Approved since must not be
    returned for approval_status='Provisional'."""
    site = "USGS-01"
    _daily_file(
        httpx_mock,
        site,
        [
            {
                "site": site,
                "time": date(2020, 1, 1),
                "value": "1",
                "approval": "Provisional",
            },
            {
                "site": site,
                "time": date(2020, 1, 2),
                "value": "2",
                "approval": "Provisional",
            },
        ],
    )
    ogc.answers.append(_api_frame([{"site": site, "time": "2020-01-02", "value": "2"}]))

    df, _ = bulk.get_daily(
        monitoring_location_id=site,
        approval_status="Provisional",
        skip_geometry=True,
    )

    assert df["time"].tolist() == [pd.Timestamp("2020-01-01")]
    assert not any("approval_status" in query for _, query in ogc.queries)
    assert ogc.requests == [_changes_of(site)]


def test_locations_without_a_file_get_the_whole_query(httpx_mock, ogc):
    _daily_file(httpx_mock, "USGS-01", [{"time": date(2020, 1, 1), "value": "1"}])
    _no_file(httpx_mock, "daily/USGS-02/USGS-02")

    bulk.get_daily(
        monitoring_location_id=["USGS-01", "USGS-02"],
        approval_status="Approved",
        skip_geometry=True,
    )

    # The changes for USGS-01, the whole query for USGS-02.
    # The mutable-column filter goes only into the whole-query request.
    whole = {"monitoring_location_id": ["USGS-02"], "time": None}
    assert ogc.requests == [
        _changes_of("USGS-01"),
        {**whole, "approval_status": ["Approved"]},
    ]


def test_the_progress_line_counts_the_files_rows(httpx_mock, ogc, monkeypatch, capsys):
    """Only the API's pages were counted, so a table of millions said thousands."""
    monkeypatch.setenv("API_USGS_PROGRESS", "1")
    rows = [{"time": date(2020, 1, d), "value": "1"} for d in range(1, 4)]
    _daily_file(httpx_mock, "USGS-01", rows)

    bulk.get_daily(monitoring_location_id="USGS-01", skip_geometry=True)

    # The file's three rows, and the page that lists the file in the catalog.
    assert "1 page · 4 rows" in capsys.readouterr().err


def test_a_missing_file_falls_back_to_the_api(httpx_mock, ogc):
    site = "USGS-01"
    _daily_file(httpx_mock, site, status_code=404)

    bulk.get_daily(monitoring_location_id=site, skip_geometry=True)

    assert ogc.requests == [{"monitoring_location_id": [site], "time": None}]


def test_file_rows_are_filtered_by_time_and_code(httpx_mock, ogc):
    site = "USGS-01"
    _daily_file(
        httpx_mock,
        site,
        [
            {"site": site, "time": date(2019, 12, 31), "value": "0"},
            {"site": site, "time": date(2020, 1, 1), "value": "1"},
            {
                "ts": "b",
                "site": site,
                "time": date(2020, 1, 1),
                "value": "9",
                "pc": "00010",
            },
        ],
    )

    df, _ = bulk.get_daily(
        monitoring_location_id=site,
        parameter_code="00060",
        time=["2020-01-01", None],
        skip_geometry=True,
    )

    assert df["value"].tolist() == [1.0]
    assert "daily_id" not in df.columns


def test_continuous_geometry_comes_from_the_catalog(httpx_mock, ogc):
    """The API returns each continuous record's point, so the files path must."""
    geopandas = pytest.importorskip("geopandas")
    _continuous_pair(
        httpx_mock,
        "USGS-01",
        historical=[{"time": datetime(2020, 1, 1, tzinfo=UTC)}],
        current=[{"time": datetime(2020, 1, 1, 0, 15, tzinfo=UTC)}],
    )
    ogc.answers.append(
        geopandas.GeoDataFrame(
            _api_frame([], "continuous"), geometry=[], crs="EPSG:4326"
        )
    )

    df, _ = bulk.get_continuous(monitoring_location_id="USGS-01")

    assert isinstance(df, geopandas.GeoDataFrame)
    assert df.crs == "EPSG:4326"
    assert set(zip(df.geometry.x, df.geometry.y, strict=True)) == {(-74.5, 41.9)}


def test_daily_geometry_comes_from_the_catalog(httpx_mock, ogc):
    site = "USGS-01"
    _daily_file(
        httpx_mock,
        site,
        [{"site": site, "time": date(2020, 1, 1), "value": "1"}],
    )
    geopandas = pytest.importorskip("geopandas")
    ogc.answers.append(
        geopandas.GeoDataFrame(_api_frame([]), geometry=[], crs="EPSG:4326")
    )

    df, _ = bulk.get_daily(monitoring_location_id=site)

    assert isinstance(df, geopandas.GeoDataFrame)
    assert (df.geometry.x.iloc[0], df.geometry.y.iloc[0]) == (-74.5, 41.9)


@pytest.mark.parametrize(
    ("days_ago", "reads_historical"), [(7, False), (5000, True), (None, True)]
)
def test_continuous_reads_historical_only_for_an_old_or_open_start(
    httpx_mock, ogc, days_ago, reads_historical
):
    """``current`` covers about 150 days, so a recent start skips the
    much larger ``historical`` file."""
    site = "USGS-01"
    base = f"{FILES}/continuous/{site}/{site}"
    row = {"time": datetime(2026, 11, 1, tzinfo=UTC)}
    _continuous_pair(
        httpx_mock, site, historical=[row], current=[row], is_optional=True
    )
    time = None
    if days_ago is not None:
        start = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=days_ago)
        time = [start.isoformat(), None]

    bulk.get_continuous(monitoring_location_id=site, time=time)

    requested = {str(r.url) for r in httpx_mock.get_requests()}
    assert f"{base}-hot.parquet" in requested
    assert (f"{base}.parquet" in requested) is reads_historical


def test_continuous_cutoff_is_the_current_files(httpx_mock, ogc):
    _continuous_pair(
        httpx_mock,
        "USGS-01",
        historical=[
            {
                "time": datetime(2020, 1, 1, tzinfo=UTC),
                "modified": datetime(2026, 6, 1, 12, tzinfo=UTC),
            }
        ],
        current=[{"time": datetime(2026, 11, 1, tzinfo=UTC)}],
    )

    df, _ = bulk.get_continuous(monitoring_location_id="USGS-01")

    assert len(df) == 2
    # ``historical`` contains only old records, so its newest change is months
    # older than the night both files were written.
    assert "'2026-11-21T04:00:00Z'" in ogc.requests[0]["filter"]


def _daily_file(httpx_mock, site, rows=None, **response):
    """Mock a location's catalog item and its daily file: ``rows``, or ``response``."""
    httpx_mock.add_response(url=SEARCH_RE, json={"features": [_item(site)]})
    if rows is not None:
        response = {"headers": WRITTEN, **response, "content": _parquet(rows)}
    httpx_mock.add_response(url=f"{FILES}/daily/{site}/{site}.parquet", **response)


def _continuous_pair(httpx_mock, site, *, historical, current, **response):
    """Mock a location's two files, each with the given row overrides."""
    base = f"{FILES}/continuous/{site}/{site}"
    item = _item(site, "continuous", assets=("current", "historical"))
    httpx_mock.add_response(url=SEARCH_RE, json={"features": [item]})
    row = {"site": site, "value": "1"}
    for url, rows in (
        (f"{base}.parquet", historical),
        (f"{base}-hot.parquet", current),
    ):
        content = _parquet([{**row, **r} for r in rows], "continuous")
        httpx_mock.add_response(url=url, content=content, headers=WRITTEN, **response)


@pytest.mark.parametrize(
    ("headers", "since"),
    [
        # Written 15 s after its newest change: one stamped earlier may have been
        # stored too late for the file.
        ({"last-modified": "Sat, 21 Nov 2026 04:00:15 GMT"}, "2026-11-20T04:00:15Z"),
        ({"last-modified": "Sun, 22 Nov 2026 03:00:00 GMT"}, "2026-11-21T03:00:00Z"),
        # Written months later: every row up to the change is in it.
        ({"last-modified": "Fri, 18 Dec 2026 08:29:42 GMT"}, "2026-11-21T04:00:00Z"),
        # Unknown, so as if written at its newest change.
        ({}, "2026-11-20T04:00:00Z"),
        ({"last-modified": "yesterday"}, "2026-11-20T04:00:00Z"),
    ],
)
def test_changes_are_asked_from_a_day_before_the_file_was_written_at_the_latest(
    httpx_mock, ogc, headers, since
):
    rows = [{"time": date(2020, 1, 1), "value": "1"}]
    _daily_file(httpx_mock, "USGS-01", rows, headers=headers)

    bulk.get_daily(monitoring_location_id="USGS-01", skip_geometry=True)

    assert ogc.requests == [_changes_of("USGS-01", since=since)]


def test_a_cutoff_keeps_its_microseconds(httpx_mock, ogc):
    """Rounding it down sends again every row stamped in the last second."""
    modified = SNAPSHOT.replace(microsecond=679070)
    rows = [{"time": date(2020, 1, 1), "value": "1", "modified": modified}]
    _daily_file(httpx_mock, "USGS-01", rows)

    bulk.get_daily(monitoring_location_id="USGS-01", skip_geometry=True)

    assert ogc.requests == [_changes_of("USGS-01", since="2026-11-21T04:00:00.67907Z")]


def test_a_stale_current_file_sets_the_cutoff(httpx_mock, ogc):
    """A ``current`` file older than its ``historical`` (a cached copy) lacks
    the records changed since it was written, so its cutoff is the one sent."""
    _continuous_pair(
        httpx_mock,
        "USGS-01",
        historical=[
            {
                "time": datetime(2020, 1, 1, tzinfo=UTC),
                "modified": datetime(2026, 11, 22, 4, tzinfo=UTC),
            }
        ],
        current=[
            {
                "time": datetime(2020, 1, 1, 0, 15, tzinfo=UTC),
                "modified": datetime(2026, 11, 20, 4, tzinfo=UTC),
            }
        ],
    )

    bulk.get_continuous(monitoring_location_id="USGS-01")

    assert ogc.requests[0]["filter"] == "last_modified > '2026-11-20T04:00:00Z'"


def test_a_gap_between_the_two_files_is_asked_of_the_api(httpx_mock, ogc):
    """Files written on different nights leave the span between them in
    neither, and a change query does not return records that have not changed."""
    _continuous_pair(
        httpx_mock,
        "USGS-01",
        historical=[{"time": datetime(2026, 5, 29, 23, 45, tzinfo=UTC)}],
        current=[{"time": datetime(2026, 6, 27, tzinfo=UTC)}],
    )
    ogc.answers.append(
        _api_frame(
            [{"time": "2026-06-10", "value": "2"}],
            "continuous",
        )
    )

    df, _ = bulk.get_continuous("USGS-01", time="2026-01-01/2026-08-01")

    assert ogc.requests[1:] == [
        {
            "monitoring_location_id": ["USGS-01"],
            "time": "2026-05-29T23:45:00Z/2026-06-27T00:00:00Z",
        }
    ]
    assert len(df) == 3


def test_adjoining_files_add_no_gap_request(httpx_mock, ogc):
    _continuous_pair(
        httpx_mock,
        "USGS-01",
        historical=[{"time": datetime(2026, 6, 26, 23, 45, tzinfo=UTC)}],
        current=[{"time": datetime(2026, 6, 27, tzinfo=UTC)}],
    )

    bulk.get_continuous("USGS-01", time="2026-01-01/2026-08-01")

    assert len(ogc.requests) == 1


def _windows_sent(ogc):
    """The requests of the change query, and the dates each one's ``time`` spans."""
    return ogc.requests, [
        tuple(side[:10] for side in request["time"].split("/"))
        for request in ogc.requests
    ]


def _record_from_2010(httpx_mock):
    """One location whose two files adjoin, with a first record in 2010."""
    _continuous_pair(
        httpx_mock,
        "USGS-01",
        historical=[{"time": datetime(2010, 1, 1, tzinfo=UTC)}],
        current=[{"time": datetime(2010, 1, 1, 1, tzinfo=UTC)}],
    )


def test_a_time_over_the_api_limit_is_asked_one_window_at_a_time(httpx_mock, ogc):
    """The continuous collection rejects a wider ``time``, in a filter too, and
    this used to fail only after every file was downloaded."""
    _record_from_2010(httpx_mock)

    bulk.get_continuous("USGS-01", parameter_code="00060", time="2010-01-01/2018-01-01")

    requests, windows = _windows_sent(ogc)
    assert windows == [
        ("2014-12-28", "2018-01-01"),
        ("2011-12-24", "2014-12-28"),
        ("2010-01-01", "2011-12-24"),
    ]
    assert all("last_modified > " in request["filter"] for request in requests)
    # Those beside the downloads span the same windows.
    assert [r["time"] for r in ogc.guessed] == [r["time"] for r in requests]
    _, query = ogc.queries[-1]
    assert query["parameter_code"] == "00060"
    assert "time" not in query


@pytest.mark.parametrize("time", [None, "../2016-01-01"])
def test_an_open_start_goes_back_to_the_first_record(httpx_mock, ogc, time):
    """Without a ``time`` the API searches only the last year, so a change to an
    older record would be missed."""
    _record_from_2010(httpx_mock)

    bulk.get_continuous("USGS-01", time=time)

    _, windows = _windows_sent(ogc)
    assert windows[-1][0] == "2010-01-01"
    assert all(a[0] == b[1] for a, b in zip(windows, windows[1:], strict=False))


def test_a_window_names_only_the_locations_whose_records_reach_it():
    query = _retrieval.parse(
        "continuous",
        {"monitoring_location_id": ["OLD", "NEW"], "time": "../2026-12-20"},
    )
    day = pd.Timestamp("2026-12-20", tz="UTC")
    starts = {
        "OLD": pd.Timestamp("2019-01-01", tz="UTC"),
        "NEW": pd.Timestamp("2026-01-01", tz="UTC"),
    }
    requests = _changes.change_requests(query, dict.fromkeys(starts, day), starts)
    named = [request["monitoring_location_id"] for request in requests]
    assert named == [["NEW", "OLD"], ["OLD"], ["OLD"]]


def test_a_time_before_every_record_still_sends_a_request(httpx_mock, ogc):
    """No window reaches a record, and a query of no requests cannot run."""
    _record_from_2010(httpx_mock)

    df, _ = bulk.get_continuous("USGS-01", time="1950-01-01/1960-01-01")

    _, windows = _windows_sent(ogc)
    assert [end for _, end in windows] == ["1960-01-01"]
    assert df.empty


def test_a_change_filter_has_a_clause_for_each_cutoff():
    """One per cutoff would send a request for every location."""
    cutoffs = {
        "A": pd.Timestamp("2026-12-20", tz="UTC"),
        "B": pd.Timestamp("2025-03-01", tz="UTC"),
    }

    request = _changes._changed_since(cutoffs, ["A", "B"])

    assert request["monitoring_location_id"] == ["A", "B"]
    assert request["filter"] == (
        "((monitoring_location_id IN ('B') AND "
        "last_modified > '2025-03-01T00:00:00Z') OR "
        "(monitoring_location_id IN ('A') AND "
        "last_modified > '2026-12-20T00:00:00Z'))"
    )
    # The chunker splits a filter at a top-level OR; this one has none.
    assert _split_top_level_or(request["filter"]) == [request["filter"]]


def test_a_wide_gap_between_the_files_is_asked_one_window_at_a_time(httpx_mock, ogc):
    """A gage that stopped for years, or two files from different nights."""
    _continuous_pair(
        httpx_mock,
        "USGS-01",
        historical=[{"time": datetime(2010, 1, 1, tzinfo=UTC)}],
        current=[{"time": datetime(2017, 1, 1, tzinfo=UTC)}],
    )

    bulk.get_continuous("USGS-01", time="2010-01-01/2018-01-01")

    requests, windows = _windows_sent(ogc)
    gap = [w for r, w in zip(requests, windows, strict=True) if "filter" not in r]
    assert gap == [
        ("2014-12-28", "2017-01-01"),
        ("2011-12-24", "2014-12-28"),
        ("2010-01-01", "2011-12-24"),
    ]


def test_a_location_without_a_file_goes_back_to_its_first_record(ogc, httpx_mock):
    """Its first record is in the metadata; one the metadata does not list is
    asked for in the newest window only."""
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []})
    for site in ("USGS-01", "USGS-02"):
        _no_file(
            httpx_mock,
            f"continuous/{site}/{site}",
            f"continuous/{site}/{site}-hot",
        )
    begin = pd.Timestamp.now(tz="UTC") - timedelta(days=1500)
    ogc.begin = {"USGS-01": begin, "USGS-02": pd.NaT}

    bulk.get_continuous(["USGS-01", "USGS-02"])

    requests, windows = _windows_sent(ogc)
    named = [request["monitoring_location_id"] for request in requests]
    assert named == [["USGS-01", "USGS-02"], ["USGS-01"]]
    assert windows[-1][0] == str(begin.date())


def test_a_windowed_change_query_sends_one_window_per_request(httpx_mock):
    """Through the OGC engine: a list of codes does not divide the windows further."""
    _record_from_2010(httpx_mock)
    items = re.compile(ITEMS_RE.pattern.replace("daily", "continuous"))
    httpx_mock.add_response(url=items, json=_changed("USGS-01"), is_reusable=True)
    series = {"monitoring_location_id": "USGS-01", "begin": "2010-01-01T00:00:00"}
    feature = {"type": "Feature", "id": "a", "geometry": None, "properties": series}
    httpx_mock.add_response(
        url=re.compile(ITEMS_RE.pattern.replace("daily", "time-series-metadata")),
        json={"type": "FeatureCollection", "features": [feature]},
    )

    bulk.get_continuous(
        "USGS-01", parameter_code=["00060", "00065"], time="2010-01-01/2018-01-01"
    )

    sent = [r.url.params for r in _change_requests(httpx_mock, items)]
    windows = ["2010-01-01", "2011-12-24", "2014-12-28"]
    # Beside the downloads, and again for a file older than the guess.
    assert sorted(params["time"][:10] for params in sent) == sorted(windows * 2)
    assert all("'00060', '00065'" in params["filter"] for params in sent)


def test_a_continuous_time_the_api_accepts_is_sent_as_before(ogc, httpx_mock):
    """Without it, a continuous change query is far slower."""
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []})
    _no_file(httpx_mock, *(f"continuous/USGS-01/USGS-01{s}" for s in ("", "-hot")))

    time = "2026-01-01/2026-06-01"
    bulk.get_continuous(monitoring_location_id="USGS-01", time=time)

    assert ogc.requests == [{"monitoring_location_id": ["USGS-01"], "time": time}]


@pytest.mark.parametrize("time", ["1950-01-01/..", "2020-01-01/2020-12-31"])
def test_a_daily_change_query_sends_no_time(httpx_mock, ogc, time):
    """Without a time window, a daily change query is faster. Only
    the request for a location without a file includes it."""
    _daily_file(httpx_mock, "USGS-01", [{"time": date(2020, 1, 1), "value": "1"}])
    _no_file(httpx_mock, "daily/USGS-02/USGS-02")

    bulk.get_daily(
        monitoring_location_id=["USGS-01", "USGS-02"], time=time, skip_geometry=True
    )

    assert not any("time" in query for _, query in ogc.queries)
    assert not any("time" in request for request in ogc.guessed)
    assert ogc.requests == [
        _changes_of("USGS-01"),
        {"monitoring_location_id": ["USGS-02"], "time": time},
    ]


def test_changed_records_outside_the_time_are_dropped(httpx_mock, ogc):
    """The change request has no ``time``, so the API also returns records
    outside the interval that changed since the snapshot. The merge keeps the
    API's rows, so they must not reach it."""
    site = "USGS-01"
    _daily_file(
        httpx_mock,
        site,
        [
            {"site": site, "time": date(2020, 1, 1), "value": "1"},
            {"site": site, "time": date(2020, 1, 2), "value": "2"},
        ],
    )
    ogc.answers.append(
        _api_frame(
            [
                {"site": site, "time": "2019-12-31", "value": "0"},
                {"site": site, "time": "2020-01-02", "value": "20"},
                {"site": site, "time": "2020-01-03", "value": "3"},
            ]
        )
    )

    df, _ = bulk.get_daily(
        monitoring_location_id=site, time="2020-01-01/2020-01-02", skip_geometry=True
    )

    assert df["time"].tolist() == [
        pd.Timestamp("2020-01-01"),
        pd.Timestamp("2020-01-02"),
    ]
    assert df["value"].tolist() == [1.0, 20.0]


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({}, "monitoring_location_id is required"),
        ({"monitoring_location_id": []}, "monitoring_location_id is required"),
        # An empty list of ids must not select the whole state.
        ({"monitoring_location_id": [], "state": "OH"}, "is required"),
        ({"state": "OH", "state_code": "39"}, "state_code"),
        ({"state": "Narnia"}, "state_code or state_name"),
        ({"monitoring_location_id": "USGS-01", "time": "P7D"}, "durations"),
    ],
)
def test_rejects_what_the_files_cannot_answer_before_any_request(kwargs, match):
    with pytest.raises(ValueError, match=match):
        bulk.get_daily(**kwargs)


@pytest.mark.parametrize("collection", ["daily", "continuous"])
def test_a_bulk_getter_takes_only_the_arguments_the_files_can_answer(collection):
    """The signature lists every argument the files can answer, so any other
    argument is a TypeError at the call, not a ValueError after a request."""
    getter = getattr(bulk, f"get_{collection}")
    names = set(inspect.signature(getter).parameters)
    by_location = {"state", *_query.LOCATION_FILTERS}
    assert names == _retrieval.accepts(collection) | by_location


def test_without_pyarrow_a_bulk_getter_raises_before_any_request(ogc, monkeypatch):
    monkeypatch.setattr(_retrieval, "has_pyarrow", lambda: False)
    with pytest.raises(ImportError, match=r"dataretrieval\[pyarrow\]"):
        bulk.get_daily("USGS-01")
    assert ogc.queries == []


def test_a_text_column_null_in_the_changed_rows_keeps_its_type(httpx_mock, ogc):
    """The changed rows are few, so a column can be all null there (an
    ``object`` column) while the files have values for it."""
    site = "USGS-01"
    _daily_file(
        httpx_mock,
        site,
        [{"site": site, "time": date(2020, 1, 1), "value": "1"}],
    )
    changed = _api_frame([{"site": site, "time": "2020-01-02", "value": 2}])
    ogc.answers.append(changed.assign(unit_of_measure=None))

    df, _ = bulk.get_daily(monitoring_location_id=site, skip_geometry=True)

    assert df["unit_of_measure"].dtype == pd.Series(["a"]).dtype
    assert df["unit_of_measure"].isna().tolist() == [False, True]


def test_file_rows_alone_have_the_api_column_types(httpx_mock, ogc):
    """Nothing changed since the snapshot: the API returns no rows, so its
    frame has placeholder types that must not leak into the result."""
    site = "USGS-01"
    _daily_file(
        httpx_mock,
        site,
        [{"site": site, "time": date(2020, 1, 1), "value": "1"}],
    )
    # As built from the collection schema: no ``daily_id``, second resolution.
    empty = _api_frame([]).drop(columns="daily_id")
    empty = empty.astype({"last_modified": "datetime64[s]"})
    ogc.answers.append(empty.astype(dict.fromkeys(["time_series_id"], object)))

    df, _ = bulk.get_daily(monitoring_location_id=site, skip_geometry=True)

    assert str(df["last_modified"].dtype) == "datetime64[us, UTC]"
    assert df["time"].dtype == "datetime64[us]"
    # The type pandas gives a string column: ``str`` on pandas 3, ``object``
    # on pandas 2, as in an API frame with rows.
    assert df["time_series_id"].dtype == pd.Series(["a"]).dtype
    assert df["value"].tolist() == [1.0]
    assert "daily_id" not in df.columns


@pytest.mark.live
@pytest.mark.parametrize(
    ("collection", "kwargs"),
    [
        ("daily", {"parameter_code": "00060", "time": ["2015-01-01", None]}),
        ("continuous", {"parameter_code": "00060", "time": ["2026-10-01", None]}),
    ],
)
def test_live_bulk_matches_the_api(collection, kwargs):
    """The bulk and API getters return the same rows, values, columns, and
    types. A column null in every row is the exception: the API getter types
    it ``object``, with no value to infer a type from, and the bulk getter
    keeps the type in the files' schema."""
    kwargs = {"monitoring_location_id": "USGS-01435000", **kwargs}
    api, _ = getattr(waterdata, f"get_{collection}")(**kwargs)
    files, _ = getattr(bulk, f"get_{collection}")(**kwargs)

    api = api.drop(columns=f"{collection}_id")
    assert list(files.columns) == list(api.columns)
    typed = [c for c in api.columns if api[c].notna().any()]
    assert files[typed].dtypes.astype(str).tolist() == (
        api[typed].dtypes.astype(str).tolist()
    )
    assert files.drop(columns=typed).isna().all().all()
    key = ["time_series_id", "time"]
    columns = [c for c in typed if c != "geometry"]
    pd.testing.assert_frame_equal(
        pd.DataFrame(api[columns]).sort_values(key, ignore_index=True),
        pd.DataFrame(files[columns]).sort_values(key, ignore_index=True),
    )


def test_catalog_searches_for_many_locations_are_chunked(httpx_mock, ogc):
    """Each search URL stays well under the firewall's limit; all chunks are sent
    as one fan-out rather than one after another."""
    # The STAC firewall rejects a URL over 2,094 characters, so long ids (21
    # characters here) need more, smaller searches than short ones.
    sites = [f"OH015-{i:015d}" for i in range(250)]
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []}, is_reusable=True)
    files = re.compile(re.escape(FILES))
    httpx_mock.add_response(url=files, status_code=404, is_reusable=True)

    bulk.get_daily(monitoring_location_id=sites, skip_geometry=True)

    searches = [r for r in httpx_mock.get_requests() if "/stac/" in str(r.url)]
    assert max(len(str(r.url)) for r in searches) <= 2094
    sent = [
        s
        for r in searches
        for s in re.findall(r"OH015-\d+", urllib.parse.unquote_plus(str(r.url)))
    ]
    assert sorted(sent) == sites


def _change_sizes(n_changing, n_missing=0):
    """How many locations each request of the change query names."""
    day = pd.Timestamp("2026-11-21", tz="UTC")
    days = {f"USGS-{i:08d}": day for i in range(n_changing)}
    missing = {f"USGS-9{i:07d}" for i in range(n_missing)}
    query = _retrieval.parse("daily", {"monitoring_location_id": [*days]})
    sent = _changes.change_requests(query, days, {}, missing=missing)
    return [len(request["monitoring_location_id"]) for request in sent]


@pytest.mark.parametrize(
    ("locations", "concurrency", "sizes"),
    [
        # Up to 8 requests, because the API's time grows with the locations
        # in one request.
        (4, 32, [1, 1, 1, 1]),
        (30, 32, [4] * 7 + [2]),
        # Then 10 locations a request.
        (250, 32, [10] * 25),
        # But no more requests than run concurrently: the rest would add only quota.
        (400, 32, [13] * 30 + [10]),
        (40, 2, [20, 20]),
    ],
)
def test_a_change_query_is_divided_by_location(
    monkeypatch, locations, concurrency, sizes
):
    monkeypatch.setenv("API_USGS_CONCURRENT", str(concurrency))

    assert _change_sizes(locations) == sizes


@pytest.mark.parametrize("locations", [40, 1700])
def test_daily_locations_with_different_cutoffs_share_requests(monkeypatch, locations):
    """Each names few enough that its filter fits the API's limit on a request."""
    monkeypatch.setenv("API_USGS_CONCURRENT", "32")
    cutoffs = {
        f"USGS-{i:015d}": pd.Timestamp(SNAPSHOT) + timedelta(microseconds=i + 1)
        for i in range(locations)
    }
    query = _retrieval.parse("daily", {"monitoring_location_id": [*cutoffs]})

    sent = _changes.change_requests(query, cutoffs, {})

    assert len(sent) == (8 if locations == 40 else 68)
    # The engine splits a request over the limit, and rejects one it cannot split.
    assert len(_changes.ChangeQuery(query)._divided(sent).plan) == len(sent)


def _two_files_with_different_cutoffs(httpx_mock, monkeypatch):
    """Two locations whose newest changes are a day apart: two change requests."""
    monkeypatch.setenv("API_USGS_CONCURRENT", "2")  # with 1, they would share one
    modified = {"USGS-01": SNAPSHOT, "USGS-02": SNAPSHOT - timedelta(days=1)}
    row = {"time": date(2020, 1, 1), "value": "1"}
    _many_daily_files(
        httpx_mock,
        {s: [{**row, "ts": s, "modified": day}] for s, day in modified.items()},
    )
    return [*modified]


def _changed(site):
    """An API response with one changed record of ``site``."""
    properties = {
        "time_series_id": site,
        "monitoring_location_id": site,
        "parameter_code": "00060",
        "statistic_id": "00003",
        "time": "2020-01-02",
        "value": "2",
        "unit_of_measure": "ft^3/s",
        "approval_status": "Approved",
        "qualifier": None,
        "last_modified": "2026-11-21T04:00:00+00:00",
    }
    feature = {
        "type": "Feature",
        "id": f"uuid-{site}",
        "geometry": None,
        "properties": properties,
    }
    return {"type": "FeatureCollection", "features": [feature]}


def _change_requests(httpx_mock, items=ITEMS_RE):
    return [r for r in httpx_mock.get_requests() if items.match(str(r.url))]


def test_a_change_query_reaches_the_api_divided_by_location(httpx_mock, monkeypatch):
    """Through the OGC engine, which sends the requests as they are divided."""
    sites = _two_files_with_different_cutoffs(httpx_mock, monkeypatch)
    httpx_mock.add_response(url=ITEMS_RE, json=_changed(sites[0]), is_reusable=True)

    bulk.get_daily(sites, skip_geometry=True)

    urls = [str(r.url) for r in _change_requests(httpx_mock)]
    # One each beside the downloads, and one each after them.
    one_each = [[False, True], [True, False]]
    assert sorted([site in url for site in sites] for url in urls) == sorted(
        one_each * 2
    )


def test_a_callers_target_chunks_does_not_split_a_change_query_further(
    httpx_mock, monkeypatch
):
    """The change query is divided already. The setting would split
    it on ``parameter_code`` too."""
    sites = _two_files_with_different_cutoffs(httpx_mock, monkeypatch)
    httpx_mock.add_response(url=ITEMS_RE, json=_changed(sites[0]), is_reusable=True)

    with waterdata.target_chunks(8):
        bulk.get_daily(sites, parameter_code=["00060", "00065"], skip_geometry=True)

    # Two beside the downloads and two after them.
    assert len(_change_requests(httpx_mock)) == 4


def test_resuming_an_interrupted_change_query_sends_only_its_unfinished_requests(
    httpx_mock, monkeypatch
):
    """The change requests that completed are kept, as the downloads are, so
    a resume after a 429 does not send them again on the same quota."""
    sites = _two_files_with_different_cutoffs(httpx_mock, monkeypatch)
    nothing = {"type": "FeatureCollection", "features": []}
    for _ in sites:  # beside the downloads
        httpx_mock.add_response(url=ITEMS_RE, json=nothing)
    httpx_mock.add_response(url=ITEMS_RE, json=_changed(sites[0]))
    httpx_mock.add_response(url=ITEMS_RE, status_code=503)

    with pytest.raises(ServiceInterrupted) as excinfo:
        bulk.get_daily(sites, skip_geometry=True)
    httpx_mock.add_response(url=ITEMS_RE, json=_changed(sites[1]))
    df, _ = excinfo.value.call.resume()

    assert len(_change_requests(httpx_mock)) == 5
    assert sorted(zip(df["monitoring_location_id"], df["value"], strict=True)) == [
        (sites[0], 1.0),
        (sites[0], 2.0),
        (sites[1], 1.0),
        (sites[1], 2.0),
    ]


def test_a_failed_schema_request_keeps_the_downloads(httpx_mock, monkeypatch):
    """When nothing has changed since the files, the engine asks for the
    collection's schema. That request is retried, and a resume sends only it."""
    monkeypatch.setenv("API_USGS_RETRIES", "1")
    monkeypatch.setattr(retry.time, "sleep", lambda _: None)
    _daily_file(httpx_mock, "USGS-01", [{"time": date(2020, 1, 1), "value": "1"}])
    nothing = {"type": "FeatureCollection", "features": []}
    httpx_mock.add_response(url=ITEMS_RE, json=nothing, is_reusable=True)
    schema = re.compile(r".*/collections/daily/schema(\?.*)?$")
    for _ in range(2):  # the request and its retry
        httpx_mock.add_response(url=schema, status_code=503)

    with pytest.raises(ServiceInterrupted) as excinfo:
        bulk.get_daily("USGS-01", skip_geometry=True)
    sent = len(httpx_mock.get_requests())
    columns = ["id", "time_series_id", "monitoring_location_id", "time", "value"]
    httpx_mock.add_response(url=schema, json={"properties": dict.fromkeys(columns, {})})
    df, _ = excinfo.value.call.resume()

    assert df["value"].tolist() == [1.0]
    assert len(httpx_mock.get_requests()) == sent + 1


def test_requests_for_locations_without_a_file_name_at_most_100_each():
    assert _change_sizes(250, n_missing=150)[-2:] == [100, 50]


def test_a_value_no_float_spells_is_nan(httpx_mock, ogc):
    """As the API path's ``to_numeric`` would make it, beside readable ones."""
    site = "USGS-01"
    rows = [
        {"site": site, "time": date(2020, 1, d), "value": v}
        for d, v in ((1, "1.5"), (2, ""))
    ]
    _daily_file(httpx_mock, site, rows)

    df, _ = bulk.get_daily(monitoring_location_id=site, skip_geometry=True)

    assert df["value"].iloc[0] == 1.5
    assert pd.isna(df["value"].iloc[1])


def test_a_location_whose_file_is_empty_gets_the_whole_query(httpx_mock, ogc):
    """An empty file has no cutoff, so its location gets the whole query."""
    site = "USGS-01"
    _daily_file(httpx_mock, site, [])

    bulk.get_daily(monitoring_location_id=site, skip_geometry=True)

    assert ogc.requests == [{"monitoring_location_id": [site], "time": None}]


def _many_daily_files(httpx_mock, files):
    """Mock the catalog items and daily files of ``files``, ``{site: rows}``."""
    items = [_item(site) for site in files]
    httpx_mock.add_response(url=SEARCH_RE, json={"features": items})
    for site, rows in files.items():
        httpx_mock.add_response(
            url=f"{FILES}/daily/{site}/{site}.parquet",
            content=_parquet([{**row, "site": site} for row in rows]),
            headers=WRITTEN,
        )


def _days(count, **values):
    return [{"time": date(2020, 1, d), "value": "1", **values} for d in range(1, count)]


def test_rows_over_the_max_result_size_raise_and_stop_the_downloads(httpx_mock, ogc):
    sites = [f"USGS-{n:02}" for n in range(1, 6)]
    _many_daily_files(httpx_mock, {site: _days(29, ts=site) for site in sites})
    # Each file's rows take a few kilobytes, so the first is under the limit.
    with pytest.raises(ResultTooLarge, match="read from 2 of 5 files") as excinfo:
        with dataretrieval.configure(WaterdataConfiguration(max_result_size="6 KB")):
            bulk.get_daily(sites)

    downloads = [r for r in httpx_mock.get_requests() if str(r.url).startswith(FILES)]
    assert len(downloads) == 2
    # The remedy works as it is written.
    remedy = re.search(r"`with (.*):`", str(excinfo.value))[1]
    with eval(remedy):
        df, _ = bulk.get_daily(sites)
    assert len(df) == 28 * 5


def test_files_that_arrive_together_are_decoded_only_up_to_the_limit(monkeypatch):
    query = _query.parse("daily", {"monitoring_location_id": ["USGS-01", "USGS-02"]})
    content = _parquet(_days(29))
    with dataretrieval.configure(WaterdataConfiguration(max_result_size=1)):
        files = _files.Downloads(query)
    decoded = []
    read = _files._read_file
    monkeypatch.setattr(
        _files, "_read_file", lambda *args: decoded.append(1) or read(*args)
    )
    files._decode(files.plan[0], content, None)
    files._decode(files.plan[1], content, None)
    with pytest.raises(ResultTooLarge, match="read from 1 of 2 files"):
        files._check_size()
    assert len(decoded) == 1
    # An exception a notebook keeps refers to the call, so the call keeps no rows.
    assert not files.contents


def test_the_error_for_rows_over_the_limit_keeps_no_downloaded_file(
    httpx_mock, ogc, monkeypatch
):
    """Every download that was in flight fails, and a notebook keeps the exception."""
    monkeypatch.setenv("API_USGS_CONCURRENT", "8")
    sites = [f"USGS-{n:02}" for n in range(1, 6)]
    _many_daily_files(httpx_mock, {site: _days(29, ts=site) for site in sites})
    with dataretrieval.configure(WaterdataConfiguration(max_result_size=1)):
        with pytest.raises(ResultTooLarge) as excinfo:
            bulk.get_daily(sites)

    # The outer frames refer to the exception of each chunk.
    errors, values = [excinfo.value], []
    for error in errors:
        for frame, _ in traceback.walk_tb(error.__traceback__):
            for value in frame.f_locals.values():
                members = value if isinstance(value, list) else [value]
                values += members
                errors += [
                    e
                    for e in members
                    if isinstance(e, ResultTooLarge) and all(e is not x for x in errors)
                ]
    assert len(errors) == len(sites)
    assert not [v for v in values if isinstance(v, bytes) and v.startswith(b"PAR1")]


def test_the_memory_of_qualifier_lists_is_counted():
    plain, qualified = (
        _files._read_file(_parquet(_days(29, qualifier=q)), [], True, None).rows
        for q in (None, ["ICE", "e"])
    )
    lists = sum(map(sys.getsizeof, qualified["qualifier"]))
    assert _files._memory_size(qualified) >= _files._memory_size(plain) + lists


def test_an_unbounded_max_result_size_reads_every_file(httpx_mock, ogc):
    _daily_file(httpx_mock, "USGS-01", [{"time": date(2020, 1, 1), "value": "1"}])
    with dataretrieval.configure(WaterdataConfiguration(max_result_size="unbounded")):
        df, _ = bulk.get_daily("USGS-01")
    assert len(df) == 1


def test_a_refused_catalog_search_names_the_call_that_avoids_it(httpx_mock, ogc):
    """A bad ``stac_api_key`` is rejected at the search."""
    httpx_mock.add_response(url=SEARCH_RE, status_code=403)
    _no_file(httpx_mock, "daily/USGS-01/USGS-01")

    with pytest.raises(HTTPError, match=r"waterdata\.get_daily\(\)") as excinfo:
        bulk.get_daily(monitoring_location_id="USGS-01", skip_geometry=True)

    assert excinfo.value.status_code == 403


def test_a_refused_file_raises_instead_of_falling_back(httpx_mock, ogc):
    """Only a 404 means the file is gone. A 403 (a firewall, a refused key)
    would otherwise turn the call into a download of the whole query from the
    API, with no warning."""
    site = "USGS-01"
    _daily_file(httpx_mock, site, status_code=403)

    with pytest.raises(HTTPError) as excinfo:
        bulk.get_daily(monitoring_location_id=site, skip_geometry=True)

    assert excinfo.value.status_code == 403
    # The message names the call that pages the API instead.
    assert "waterdata.get_daily()" in str(excinfo.value)
    assert ogc.requests == []


def test_resuming_an_interrupted_download_returns_the_whole_result(httpx_mock, ogc):
    site = "USGS-01"
    url = f"{FILES}/daily/{site}/{site}.parquet"
    _daily_file(httpx_mock, site, status_code=503)
    ogc.answers.append(_api_frame([{"site": site, "time": "2020-01-02", "value": "2"}]))

    with pytest.raises(FanOutInterrupted) as excinfo:
        bulk.get_daily(monitoring_location_id=site, skip_geometry=True)
    httpx_mock.add_response(
        url=url,
        content=_parquet([{"site": site, "time": date(2020, 1, 1), "value": "1"}]),
    )
    df, md = excinfo.value.call.resume()

    assert df["value"].tolist() == [1.0, 2.0]
    assert isinstance(md, BaseMetadata)


def test_resuming_an_interrupted_change_query_returns_the_whole_result(httpx_mock):
    site = "USGS-01"
    _daily_file(
        httpx_mock, site, [{"site": site, "time": date(2020, 1, 1), "value": "1"}]
    )
    httpx_mock.add_response(url=ITEMS_RE, status_code=503)

    with pytest.raises(ServiceInterrupted) as excinfo:
        bulk.get_daily(monitoring_location_id=site, skip_geometry=True)
    # The partial rows are the downloads', as on the handle that resumes.
    assert excinfo.value.partial_frame["value"].tolist() == [1.0]
    assert excinfo.value.partial_frame.equals(excinfo.value.call.partial_frame)
    assert excinfo.value.partial_response is not None
    httpx_mock.add_response(url=ITEMS_RE, json=_changed(site), is_reusable=True)
    df, _ = excinfo.value.call.resume()

    assert df["value"].tolist() == [1.0, 2.0]


def test_resuming_an_interrupted_catalog_search_returns_the_whole_result(
    httpx_mock, ogc
):
    site = "USGS-01"
    httpx_mock.add_response(url=SEARCH_RE, status_code=503)
    _daily_file(httpx_mock, site, [{"time": date(2020, 1, 1), "value": "1"}])

    with pytest.raises(ServiceInterrupted) as excinfo:
        bulk.get_daily(site, skip_geometry=True)
    df, _ = excinfo.value.call.resume()

    assert df["value"].tolist() == [1.0]
    # The file was read once.
    files = [r for r in httpx_mock.get_requests() if str(r.url).startswith(FILES)]
    assert len(files) == 1


def test_resuming_an_interrupted_metadata_request_returns_the_whole_result(httpx_mock):
    """A long continuous query asks for its first record before anything else."""
    _record_from_2010(httpx_mock)
    metadata = re.compile(ITEMS_RE.pattern.replace("daily", "time-series-metadata"))
    items = re.compile(ITEMS_RE.pattern.replace("daily", "continuous"))
    httpx_mock.add_response(url=metadata, status_code=503)

    with pytest.raises(ServiceInterrupted) as excinfo:
        bulk.get_continuous("USGS-01", skip_geometry=True)
    nothing = {"type": "FeatureCollection", "features": []}
    httpx_mock.add_response(url=metadata, json=nothing)
    changed = _changed("USGS-01")
    changed["features"][0]["properties"]["time"] = "2020-01-02T00:00:00+00:00"
    httpx_mock.add_response(url=items, json=changed, is_reusable=True)
    df, _ = excinfo.value.call.resume()

    assert len(df) == 3


def test_a_file_the_catalog_does_not_list_is_left_out(httpx_mock, ogc):
    """USGS leaves a file at its URL after the API stops serving its records."""
    site = "USGS-01"
    base = f"{FILES}/continuous/{site}/{site}"
    item = _item(site, "continuous", assets=("current",))
    httpx_mock.add_response(url=SEARCH_RE, json={"features": [item]})
    for url, day, value in (("", 1, "9"), ("-hot", 2, "1")):
        row = {"time": datetime(2026, 6, day, tzinfo=UTC), "value": value}
        content = _parquet([row], "continuous")
        httpx_mock.add_response(url=f"{base}{url}.parquet", content=content)

    df, _ = bulk.get_continuous(site, time="2026-01-01/2026-08-01")

    assert df["value"].tolist() == [1.0]
    # Nor does it leave a gap before the file that is listed.
    assert len(ogc.requests) == 1


def test_a_file_the_catalog_lists_elsewhere_is_read(httpx_mock, ogc):
    """The URLs are a guess, and the catalog's take precedence."""
    site, moved = "USGS-01", f"{FILES}/v2/USGS-01.parquet"
    item = _item(site)
    item["assets"]["data"]["href"] = moved
    httpx_mock.add_response(url=SEARCH_RE, json={"features": [item]})
    _no_file(httpx_mock, f"daily/{site}/{site}")
    httpx_mock.add_response(url=moved, status_code=503)

    with pytest.raises(ServiceInterrupted) as excinfo:
        bulk.get_daily(site, skip_geometry=True)
    content = _parquet([{"time": date(2020, 1, 1), "value": "1"}])
    httpx_mock.add_response(url=moved, content=content, headers=WRITTEN)
    df, _ = excinfo.value.call.resume()

    assert df["value"].tolist() == [1.0]
    assert ogc.requests == [_changes_of(site)]


def test_resuming_an_interrupted_replacement_keeps_the_gaps(httpx_mock, ogc):
    """A replacement read before the interruption still counts after it."""
    sites, items = ["USGS-01", "USGS-02"], []

    def file(site, time):
        row = {"site": site, "ts": site, "time": time, "value": "1"}
        return _parquet([row], "continuous")

    for site in sites:
        item = _item(site, "continuous", assets=("current", "historical"))
        item["assets"]["historical"]["href"] = f"{FILES}/v2/{site}.parquet"
        items.append(item)
        _no_file(httpx_mock, f"continuous/{site}/{site}")
        httpx_mock.add_response(
            url=f"{FILES}/continuous/{site}/{site}-hot.parquet",
            content=file(site, datetime(2026, 6, 27, tzinfo=UTC)),
        )
    httpx_mock.add_response(url=SEARCH_RE, json={"features": items})
    old = {site: file(site, datetime(2026, 5, 29, tzinfo=UTC)) for site in sites}
    httpx_mock.add_response(url=f"{FILES}/v2/USGS-01.parquet", content=old["USGS-01"])
    httpx_mock.add_response(url=f"{FILES}/v2/USGS-02.parquet", status_code=503)

    with pytest.raises(ServiceInterrupted) as excinfo:
        bulk.get_continuous(sites, time="2026-01-01/2026-08-01")
    httpx_mock.add_response(url=f"{FILES}/v2/USGS-02.parquet", content=old["USGS-02"])
    df, _ = excinfo.value.call.resume()

    assert len(df) == 4
    gaps = [r["monitoring_location_id"] for r in ogc.requests if "filter" not in r]
    assert gaps == [["USGS-01"], ["USGS-02"]]


def test_a_file_newer_than_the_guess_needs_no_second_query(httpx_mock, ogc):
    now = datetime.now(tz=UTC)
    row = {"time": date(2020, 1, 1), "value": "1", "modified": now}
    written = {"last-modified": format_datetime(now, usegmt=True)}
    _daily_file(httpx_mock, "USGS-01", [row], headers=written)

    bulk.get_daily("USGS-01", skip_geometry=True)

    since = (now - timedelta(days=2)).strftime("%Y-%m-%dT00:00:00Z")
    assert ogc.guessed == [_changes_of("USGS-01", since=since)]
    assert ogc.requests == []


def test_without_geopandas_file_rows_get_the_coordinate_list(monkeypatch):
    """The API's plain-pandas geometry is the GeoJSON coordinate list."""
    monkeypatch.setattr(_changes, "GEOPANDAS", False)
    api = pd.DataFrame({"geometry": [[-74.5, 41.9]], "monitoring_location_id": ["A"]})
    rows = pd.DataFrame({"monitoring_location_id": ["A", "B"]})
    points = {"A": {"type": "Point", "coordinates": [-74.5, 41.9]}}

    out = _changes._with_geometry(rows, api, points)

    assert type(out) is pd.DataFrame
    assert out["geometry"].iloc[0] == [-74.5, 41.9]
    assert pd.isna(out["geometry"].iloc[1])


@pytest.mark.live
@pytest.mark.parametrize(
    "path",
    [
        "daily/USGS-01435000/USGS-01435000",
        "continuous/USGS-01435000/USGS-01435000",
        "continuous/USGS-01435000/USGS-01435000-hot",
    ],
)
def test_live_file_layout_is_unchanged(path):
    """Pin the layout USGS has not documented but a reader could exploit.

    Rows are sorted by ``time`` in row groups of 50,000 (shorter at the
    ends), so a time window maps to one contiguous byte range of row groups.
    Reads only the footer, with one range request (two for a long file). A
    failure here means the layout changed. Nothing in the current read path
    depends on it, but a range-request reader would.
    """
    url = f"{FILES}/{path}.parquet"
    # The scheduled job may run without a key; a few small requests fit the
    # anonymous quota.
    key = os.environ.get("API_USGS_PAT")
    headers = {"X-Api-Key": key} if key else {}
    # One suffix range contains the footer (a few KB) and its 8-byte trailer.
    tail = httpx2.get(url, headers={**headers, "Range": "bytes=-65536"}, timeout=30)
    tail.raise_for_status()  # a 429 or 5xx is not a layout change
    assert tail.status_code == 206, "the file host no longer serves byte ranges"
    assert tail.content[-4:] == b"PAR1"
    footer_size = int.from_bytes(tail.content[-8:-4], "little")
    if footer_size + 8 > len(tail.content):
        # A long file's footer (92 row groups: ~100 KB) needs a second range.
        tail = httpx2.get(
            url, headers={**headers, "Range": f"bytes=-{footer_size + 8}"}, timeout=30
        )
        tail.raise_for_status()
    footer = tail.content[-8 - footer_size : -8]
    meta = pq.read_metadata(pa.BufferReader(footer + tail.content[-8:]))

    schema = meta.schema.to_arrow_schema()
    assert schema.field("last_modified").type == pa.timestamp("us", "UTC")
    time_index = schema.get_field_index("time")
    groups = [meta.row_group(i) for i in range(meta.num_row_groups)]
    # Every group but the ends contains 50,000 rows. The last contains the rest;
    # in ``current`` the first is short too, as the file's start rolls
    # forward each night (46,540 rows on 2026-11-22).
    assert all(g.num_rows == 50_000 for g in groups[1:-1])
    assert all(0 < g.num_rows <= 50_000 for g in (groups[0], groups[-1]))
    bounds = [
        (g.column(time_index).statistics.min, g.column(time_index).statistics.max)
        for g in groups
    ]
    # Sorted by time: each group starts where the previous one ended.
    assert all(lo <= hi for lo, hi in bounds)
    assert all(prev[1] <= cur[0] for prev, cur in zip(bounds, bounds[1:], strict=False))


def test_md_reports_the_catalog_search_url(httpx_mock):
    """``md.url`` is a request the call sent: the catalog search, its first."""
    site = "USGS-01"
    httpx_mock.add_response(
        url=SEARCH_RE,
        json={"features": [_item(site)]},
        headers={"x-ratelimit-remaining": "900"},
    )
    httpx_mock.add_response(
        url=f"{FILES}/daily/{site}/{site}.parquet",
        content=_parquet([{"site": site, "time": date(2020, 1, 1), "value": "1"}]),
        headers={"x-ratelimit-remaining": "800"},
    )
    httpx_mock.add_response(
        url=ITEMS_RE,
        json=_changed("USGS-02"),
        headers={"x-ratelimit-remaining": "950"},
        is_reusable=True,
    )
    kwargs = {
        "monitoring_location_id": [site, "USGS-02"],
        "parameter_code": "00060",
        "time": "2020-01-01/2020-12-31",
        "skip_geometry": True,
    }

    _no_file(httpx_mock, "daily/USGS-02/USGS-02")

    _, md = bulk.get_daily(**kwargs)

    (searched,) = [r for r in httpx_mock.get_requests() if "/stac/" in str(r.url)]
    assert md.url == str(searched.url)
    # The file download reported the least quota left.
    assert md.header["x-ratelimit-remaining"] == "800"


def test_md_query_time_sums_the_search_the_files_and_the_changes():
    changes = BaseMetadata(_response(3, remaining=950))

    md = _changes.call_metadata(changes, _response(1, 900), _response(2, 800), None)

    assert md.query_time == timedelta(seconds=6)
    assert md.header["x-ratelimit-remaining"] == "800"


def test_md_reports_the_quota_of_the_change_querys_key():
    """With ``stac_api_key``, the files and the catalog count against another
    key, so their remaining quota is not the API's."""
    root = "https://api.waterdata.usgs.gov"
    changes = BaseMetadata(_response(3, 950, url=f"{root}/ogcapi/v1/collections"))
    search = _response(1, 900, url=f"{root}/stac/v0/search")
    files = _response(2, 5, url=f"{root}/stac-files/daily/USGS-01/USGS-01.parquet")

    with dataretrieval.configure(Configuration(api_key="api", stac_api_key="files")):
        md = _changes.call_metadata(changes, search, files)
    assert md.header["x-ratelimit-remaining"] == "950"

    # With one key, every request counts against it.
    with dataretrieval.configure(Configuration(api_key="api")):
        md = _changes.call_metadata(changes, search, files)
    assert md.header["x-ratelimit-remaining"] == "5"
    assert md.query_time == timedelta(seconds=6)


@pytest.mark.parametrize("newest_in", ["current", "historical"])
def test_overlapping_files_keep_the_newest_last_modified(httpx_mock, ogc, newest_in):
    """A record in both files is returned once, from the newer write."""
    old = {
        "time": datetime(2026, 6, 1, tzinfo=UTC),
        "modified": datetime(2026, 6, 2, tzinfo=UTC),
    }
    new = {**old, "modified": datetime(2026, 6, 3, tzinfo=UTC), "value": "9"}
    stale = {**old, "value": "1"}
    files = {"current": [stale], "historical": [stale]}
    files[newest_in] = [new]
    _continuous_pair(httpx_mock, "USGS-01", **files)

    df, _ = bulk.get_continuous(monitoring_location_id="USGS-01")

    assert df["value"].tolist() == [9.0]


def test_a_location_filter_selects_the_locations_in_the_catalog(httpx_mock, ogc):
    sites = ["USGS-01", "USGS-02"]
    _many_daily_files(httpx_mock, {site: _days(3, ts=site) for site in sites})

    df, md = bulk.get_daily(
        state="Ohio", site_type_code=["ST", "LK"], parameter_code="00060"
    )

    assert df["monitoring_location_id"].unique().tolist() == sites
    searched, *files = httpx_mock.get_requests()
    assert searched.url.params["filter"] == (
        "state_code = '39' AND site_type_code IN ('ST', 'LK')"
    )
    # One search, and only the files it lists.
    assert len(files) == 2
    assert md.url == str(searched.url)
    # The API is asked by location.
    assert not {"state_code", "site_type_code"} & ogc.queries[0][1].keys()
    (changes,) = ogc.requests
    assert sorted(changes["monitoring_location_id"]) == sites


def test_ids_and_a_location_filter_select_the_locations_that_match_both(
    httpx_mock, ogc
):
    _many_daily_files(httpx_mock, {"USGS-01": _days(3)})

    bulk.get_daily(["USGS-01", "USGS-02"], state_code="39")

    searched, *files = httpx_mock.get_requests()
    assert searched.url.params["filter"] == (
        "monitoring_location_id IN ('USGS-01', 'USGS-02') AND state_code = '39'"
    )
    assert len(files) == 1
    assert ogc.requests == [_changes_of("USGS-01")]


def test_a_location_filter_that_matches_nothing_raises(httpx_mock, ogc):
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []})

    with pytest.raises(ValueError, match="county_name = 'Franklin'.*match exactly"):
        bulk.get_daily(county_name="Franklin")

    assert not ogc.queries


def test_a_selected_location_without_a_current_file_gets_the_whole_query(
    httpx_mock, ogc
):
    item = _item("USGS-01", "continuous", assets=("historical",))
    httpx_mock.add_response(url=SEARCH_RE, json={"features": [item]})
    _no_file(httpx_mock, "continuous/USGS-01/USGS-01-hot")
    recent = (datetime.now(tz=UTC) - timedelta(days=5)).strftime("%Y-%m-%d")

    bulk.get_continuous(state="OH", time=f"{recent}/..", skip_geometry=True)

    (request,) = ogc.requests
    assert request["monitoring_location_id"] == ["USGS-01"]
    assert "filter" not in request


@pytest.mark.parametrize("interrupted", ["search", "file", "changes"])
def test_a_query_by_location_filter_resumes_where_it_stopped(httpx_mock, interrupted):
    sites = ["USGS-01", "USGS-02"]
    urls = [f"{FILES}/daily/{site}/{site}.parquet" for site in sites]
    if interrupted == "search":
        httpx_mock.add_response(url=SEARCH_RE, status_code=503)
    httpx_mock.add_response(
        url=SEARCH_RE, json={"features": [_item(site) for site in sites]}
    )
    rows = [_parquet([{**r, "site": s} for r in _days(2, ts=s)]) for s in sites]
    httpx_mock.add_response(url=urls[0], content=rows[0])
    if interrupted == "file":
        httpx_mock.add_response(url=urls[1], status_code=503)
    httpx_mock.add_response(url=urls[1], content=rows[1])
    if interrupted == "changes":
        httpx_mock.add_response(url=ITEMS_RE, status_code=503)
    httpx_mock.add_response(url=ITEMS_RE, json=_changed(sites[0]), is_reusable=True)

    with pytest.raises(ServiceInterrupted) as excinfo:
        bulk.get_daily(state="OH", skip_geometry=True)
    df, _ = excinfo.value.call.resume()

    assert set(df["monitoring_location_id"]) == set(sites)
    sent = [str(r.url) for r in httpx_mock.get_requests()]
    # Only the request that failed is sent again.
    failed = {"search": 1, "file": 1, "changes": 0}[interrupted]
    assert sum("/ogcapi/" not in url for url in sent) == 3 + failed


def test_rows_over_the_limit_in_a_query_by_state_say_how_to_select_fewer(
    httpx_mock, ogc
):
    sites = [f"USGS-{n:02}" for n in range(1, 6)]
    _many_daily_files(httpx_mock, {site: _days(29, ts=site) for site in sites})

    with dataretrieval.configure(WaterdataConfiguration(max_result_size="6 KB")):
        with pytest.raises(ResultTooLarge, match="of 5 files.*one county_code"):
            bulk.get_daily(state="OH")


def test_a_rejected_query_by_state_names_the_argument_the_api_getter_has(
    httpx_mock, ogc
):
    httpx_mock.add_response(url=SEARCH_RE, status_code=400)

    with pytest.raises(HTTPError, match="but state_code instead of state"):
        bulk.get_daily(state="OH")
