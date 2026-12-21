"""The router of the Water Data ``auto_routing`` setting, behind ``waterdata.get_daily``
and ``waterdata.get_continuous``.

The files route itself is tested through the bulk getters in
``waterdata_bulk_test.py``; here it is replaced with a recorder, and what
matters is which path each query takes and the columns it returns.
"""

import re

import pandas as pd
import pytest

import dataretrieval
from dataretrieval import waterdata
from dataretrieval.interruptions import ServiceInterrupted
from dataretrieval.ogc.shaping import _arrange_cols
from dataretrieval.waterdata import WaterdataConfiguration, _routing
from dataretrieval.waterdata.utils import _get_args

AUTO = WaterdataConfiguration(auto_routing=True)


_HUNDRED = [f"USGS-{i:02d}" for i in range(100)]


#: The day the routing cases below were written against. An open-ended
#: ``time`` is measured to now, and whether ``historical`` is needed depends on
#: it, so the cases pin the clock rather than drift with the calendar.
_NOW = pd.Timestamp("2026-11-22", tz="UTC")


@pytest.fixture
def frozen_now(monkeypatch):
    """Make ``pd.Timestamp.now`` return :data:`_NOW`."""
    monkeypatch.setattr(
        pd.Timestamp, "now", classmethod(lambda cls, tz=None: _NOW.tz_convert(tz))
    )


@pytest.mark.parametrize(
    ("collection", "kwargs", "max_rows", "expected"),
    [
        # Small: one location, one series, a year.
        (
            "daily",
            {
                "monitoring_location_id": "USGS-01",
                "parameter_code": "00060",
                "time": ["2025-01-01", "2026-01-01"],
            },
            None,
            False,
        ),
        # Large: a hundred locations' whole record.
        (
            "daily",
            {"monitoring_location_id": _HUNDRED, "parameter_code": "00060"},
            None,
            True,
        ),
        # Each named statistic is a series: 3 x a whole record is large.
        (
            "daily",
            {
                "monitoring_location_id": "USGS-01",
                "parameter_code": "00060",
                "statistic_id": ["00001", "00002", "00003"],
            },
            None,
            True,
        ),
        # ``time_series_id`` counts series directly: one series, one year.
        (
            "daily",
            {
                "monitoring_location_id": "USGS-01",
                "time_series_id": "abc",
                "time": ["2025-11-01", "2026-11-01"],
            },
            None,
            False,
        ),
        # A month of one continuous series is served by ``current`` alone
        # and is small: the API.
        (
            "continuous",
            {
                "monitoring_location_id": "USGS-01",
                "parameter_code": "00060",
                "time": ["2026-10-22", None],
            },
            None,
            False,
        ),
        # Five years needs ``historical``, but 175,000 rows outweigh its cost.
        (
            "continuous",
            {
                "monitoring_location_id": "USGS-01",
                "parameter_code": "00060",
                "time": ["2021-11-01", "2026-11-01"],
            },
            None,
            True,
        ),
        # No parameter: 4 x 2 series x 731 days, over the daily base of 5,000
        # plus 100 a file. Locations with many series return severalfold more.
        (
            "daily",
            {
                "monitoring_location_id": [f"USGS-{i}" for i in range(4)],
                "time": ["2024-11-01", "2026-11-01"],
            },
            None,
            True,
        ),
        # One gage, five years: 3,650, under the base.
        (
            "daily",
            {"monitoring_location_id": "USGS-01", "time": ["2021-11-01", "2026-11-01"]},
            None,
            False,
        ),
        # A continuous query the daily base would send to the files: 1 x 3
        # series x 96 x 25 days is 7,200, under the continuous base of 10,000.
        (
            "continuous",
            {"monitoring_location_id": "USGS-01", "time": ["2026-10-20", "2026-11-14"]},
            None,
            False,
        ),
        # One series named among a hundred locations is small, but the API
        # rejects a ``time`` this wide, or one with an open start.
        (
            "continuous",
            {
                "monitoring_location_id": _HUNDRED,
                "time_series_id": "abc",
                "time": ["2020-01-01", "2026-01-01"],
            },
            None,
            True,
        ),
        (
            "continuous",
            {
                "monitoring_location_id": _HUNDRED,
                "time_series_id": "abc",
                "time": "../2026-01-01",
            },
            None,
            True,
        ),
        # Without ``time`` the API returns the most recent year and the files the
        # whole record, so the setting would change the rows.
        ("continuous", {"monitoring_location_id": _HUNDRED}, None, False),
        (
            "continuous",
            {"monitoring_location_id": _HUNDRED, "time": [None, None]},
            None,
            False,
        ),
        # The API splits one comma-joined string; the files would match nothing.
        (
            "daily",
            {"monitoring_location_id": _HUNDRED, "parameter_code": "00060,00065"},
            None,
            False,
        ),
        (
            "daily",
            {"monitoring_location_id": _HUNDRED, "parameter_code": ["00060,00065"]},
            None,
            False,
        ),
        # Large, but only the API path applies these.
        (
            "daily",
            {"monitoring_location_id": _HUNDRED, "filter": "value > 1"},
            None,
            False,
        ),
        ("daily", {"monitoring_location_id": _HUNDRED, "time": "P7D"}, None, False),
        (
            "daily",
            {"monitoring_location_id": _HUNDRED, "convert_type": False},
            None,
            False,
        ),
        ("daily", {"monitoring_location_id": _HUNDRED}, 10, False),
        # An empty parameter list filters nothing, so it counts as no
        # parameter: a hundred locations' whole record.
        (
            "daily",
            {"monitoring_location_id": _HUNDRED, "parameter_code": []},
            None,
            True,
        ),
        # No locations: the files are per location.
        ("daily", {"parameter_code": "00060"}, None, False),
    ],
)
@pytest.mark.usefixtures("frozen_now")
def test_auto_routes_by_eligibility_and_size(collection, kwargs, max_rows, expected):
    args = _get_args({"convert_type": True, **kwargs}, exclude=set())
    assert (_routing._files_route(args, collection, max_rows) is not None) is expected


@pytest.fixture
def no_pyarrow(monkeypatch):
    """Run the test as if pyarrow, which reads the files, were absent."""
    monkeypatch.setattr(_routing, "has_pyarrow", lambda: False)


def _route_recorder(monkeypatch):
    """Record which path each call takes; the API responds with an id column."""
    sent = []

    def get_ogc_data(args, collection, max_rows=None, include_id=True):
        sent.append("api")
        frame = pd.DataFrame({"time_series_id": ["a"], "value": [1.0], "id": ["u"]})
        properties = args.get("properties")
        return _arrange_cols(
            frame, properties, f"{collection}_id", include_id=include_id
        ), "md"

    monkeypatch.setattr(_routing, "get_ogc_data", get_ogc_data)
    monkeypatch.setattr(
        _routing,
        "read",
        lambda query: sent.append("files") or (None, None),
    )
    return sent


def test_auto_reaches_the_api_for_a_small_query(monkeypatch):
    sent = _route_recorder(monkeypatch)
    with dataretrieval.configure(AUTO):
        df, _ = waterdata.get_daily(monitoring_location_id="USGS-01", time="2026-01-01")
    assert sent == ["api"]
    # The same columns as the files would give: adding locations to a query
    # can move it to the files, and must not change the result's shape.
    assert "daily_id" not in df.columns


@pytest.mark.parametrize(
    "extra", [{"filter": "value > 1"}, {"max_rows": 10}], ids=["filter", "max_rows"]
)
def test_auto_sends_a_query_only_the_api_accepts_there_without_the_id(
    monkeypatch, extra
):
    """The id column does not come and go with the arguments a query passes."""
    sent = _route_recorder(monkeypatch)
    with dataretrieval.configure(AUTO):
        df, _ = waterdata.get_daily(monitoring_location_id=_HUNDRED, **extra)
    assert sent == ["api"]
    assert "daily_id" not in df.columns


@pytest.mark.parametrize("name", ["id", "daily_id"])
def test_auto_keeps_the_id_that_properties_names(monkeypatch, name):
    sent = _route_recorder(monkeypatch)
    with dataretrieval.configure(AUTO):
        df, _ = waterdata.get_daily(
            monitoring_location_id=_HUNDRED, properties=[name, "value"]
        )
    assert sent == ["api"]
    assert "daily_id" in df.columns


def test_the_default_pages_the_api_for_a_large_query(monkeypatch):
    """The files can return a record the API has deleted, so a caller opts in."""
    sent = _route_recorder(monkeypatch)
    df, _ = waterdata.get_daily(monitoring_location_id=_HUNDRED)
    assert sent == ["api"]
    assert "daily_id" in df.columns


@pytest.mark.usefixtures("no_pyarrow")
@pytest.mark.parametrize("time", ["2000-01-01/..", "../2026-01-01"])
def test_without_pyarrow_a_time_only_the_files_answer_raises_before_any_request(
    monkeypatch, time
):
    """The API rejects a continuous time over 1,100 days or with an open start,
    so paging it instead would end in HTTP 400 with no remedy."""
    sent = _route_recorder(monkeypatch)
    with dataretrieval.configure(AUTO), pytest.raises(ValueError, match="pyarrow"):
        waterdata.get_continuous(monitoring_location_id="USGS-01", time=time)
    assert sent == []


@pytest.mark.usefixtures("no_pyarrow")
def test_without_pyarrow_a_closed_time_at_the_apis_limit_pages_the_api(monkeypatch):
    """The API accepts exactly 1,100 days, the ``time`` the error suggests."""
    sent = _route_recorder(monkeypatch)
    with dataretrieval.configure(AUTO), pytest.warns(UserWarning, match="pyarrow"):
        waterdata.get_continuous(
            monitoring_location_id="USGS-01", time="2022-01-01/2025-01-05"
        )
    assert sent == ["api"]


@pytest.mark.usefixtures("no_pyarrow")
def test_without_pyarrow_the_files_path_pages_the_api_and_warns(monkeypatch):
    sent = _route_recorder(monkeypatch)
    with (
        dataretrieval.configure(AUTO),
        pytest.warns(UserWarning, match=r"dataretrieval\[pyarrow\]") as caught,
    ):
        waterdata.get_daily(monitoring_location_id=_HUNDRED)
    assert sent == ["api"]
    # Attributed to the caller's line, not to the package.
    assert caught[0].filename == __file__


def test_auto_resumes_an_interrupted_api_call_without_the_id(httpx_mock):
    """The columns do not depend on whether the call was interrupted."""
    url = re.compile(r"^https://api\.waterdata\.usgs\.gov/ogcapi/.*/daily/items")
    httpx_mock.add_response(url=url, status_code=503)
    feature = {
        "type": "Feature",
        "id": "u",
        "geometry": None,
        "properties": {"time_series_id": "a", "time": "2026-01-01", "value": "1"},
    }
    httpx_mock.add_response(
        url=url,
        json={"type": "FeatureCollection", "features": [feature], "links": []},
    )
    with dataretrieval.configure(AUTO), pytest.raises(ServiceInterrupted) as excinfo:
        waterdata.get_daily(monitoring_location_id="USGS-01", time="2026-01-01")
    df, _ = excinfo.value.call.resume()
    assert df["time_series_id"].tolist() == ["a"]
    assert not {"id", "daily_id"} & set(df.columns)
