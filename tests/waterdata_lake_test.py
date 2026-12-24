"""``waterdata.lake``: a lazy query over the published daily files.

The catalog, the files, and the API are mocked over HTTP. DuckDB is not: it reads
the copies the scan downloads.
"""

import gc
import hashlib
import io
import json
import re
import sys
from datetime import UTC, date, datetime

import httpx2
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dataretrieval.exceptions import DataRetrievalError
from dataretrieval.interruptions import FanOutInterrupted
from dataretrieval.transport import retry
from dataretrieval.waterdata import lake

pytest.importorskip("duckdb")

FILES = "https://api.waterdata.usgs.gov/stac-files/daily"
FILES_RE = re.compile(rf"^{re.escape(FILES)}/")
SEARCH_RE = re.compile(r"^https://api\.waterdata\.usgs\.gov/stac/v0/search")
SNAPSHOT = datetime(2026, 11, 21, 4, 0, tzinfo=UTC)
#: Written long enough after ``SNAPSHOT`` that the cutoff is exact.
WRITTEN = "Mon, 23 Nov 2026 04:00:00 GMT"
SCHEMA = pa.schema(
    [
        ("time_series_id", pa.string()),
        ("monitoring_location_id", pa.string()),
        ("parameter_code", pa.string()),
        ("statistic_id", pa.string()),
        ("time", pa.date32()),
        ("value", pa.string()),
        ("unit_of_measure", pa.string()),
        ("approval_status", pa.string()),
        ("qualifier", pa.list_(pa.string())),
        ("last_modified", pa.timestamp("us", "UTC")),
    ]
)


def _row(series, day, value, **columns):
    """One published row. ``day`` is a day of October 2026."""
    return {
        "time_series_id": series,
        "parameter_code": "00060",
        "statistic_id": "00003",
        "time": date(2026, 10, day),
        "value": value,
        "unit_of_measure": "ft^3/s",
        "approval_status": "Approved",
        "qualifier": None,
        "last_modified": SNAPSHOT,
        **columns,
    }


class _Service:
    """The published files, by location, and their versions."""

    def __init__(self, httpx_mock):
        self.files = {}
        self.downloads = []
        self.unavailable = set()
        #: Locations the catalog lists, but whose file is not there.
        self.removed = set()
        httpx_mock.add_callback(self._search, url=SEARCH_RE, is_reusable=True)
        httpx_mock.add_callback(self._download, url=FILES_RE, is_reusable=True)

    def publish(self, location, *rows):
        """Write the location's file, as a new version if it has one."""
        rows = [{"monitoring_location_id": location, **row} for row in rows]
        buffer = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), buffer)
        content = buffer.getvalue()
        self.files[location] = content, f'"{hashlib.md5(content).hexdigest()}"'

    def _search(self, request):
        asked = re.findall(r"'([^']+)'", request.url.params["filter"])
        items = [
            {
                "id": location,
                "properties": {"monitoring_location_id": location},
                "assets": {
                    "data": {
                        "href": f"{FILES}/{location}/{location}.parquet",
                        "roles": ["data"],
                    }
                },
            }
            for location in asked
            if location in self.files
        ]
        return httpx2.Response(200, json={"features": items, "links": []})

    def _download(self, request):
        location = request.url.path.split("/")[-2]
        self.downloads.append(location)
        if location in self.unavailable:
            return httpx2.Response(503)
        if location in self.removed:
            return httpx2.Response(404)
        content, etag = self.files[location]
        headers = {"etag": etag, "last-modified": WRITTEN}
        return httpx2.Response(200, headers=headers, content=content)


@pytest.fixture
def service(httpx_mock):
    service = _Service(httpx_mock)
    service.publish("USGS-01", _row("a", 1, "1.10"), _row("a", 2, "2.0"))
    service.publish("USGS-02", _row("b", 1, "3.0"), _row("other", 1, "9.0"))
    return service


def _rows(scan):
    """The scan's ``(time_series_id, day, value)``, in order."""
    df = scan.relation.df()
    columns = (df["time_series_id"], df["time"].dt.day, df["value"])
    return sorted(zip(*columns, strict=True))


# --- which rows a scan has -------------------------------------------------


def test_locations_select_every_series(service):
    scan = lake.scan("daily", ["USGS-01", "USGS-02"])
    assert _rows(scan) == [
        ("a", 1, 1.1),
        ("a", 2, 2.0),
        ("b", 1, 3.0),
        ("other", 1, 9.0),
    ]


def test_a_time_series_metadata_table_selects_its_series(service):
    series = pd.DataFrame(
        {
            "time_series_id": ["a", "b"],
            "monitoring_location_id": ["USGS-01", "USGS-02"],
        }
    )
    assert _rows(lake.scan("daily", series)) == [
        ("a", 1, 1.1),
        ("a", 2, 2.0),
        ("b", 1, 3.0),
    ]


def test_a_combined_metadata_table_selects_only_its_daily_series(service):
    series = pd.DataFrame(
        {
            "combined_meta_id": ["a", "b"],
            "monitoring_location_id": ["USGS-01", "USGS-02"],
            "data_type": ["Daily values", "Continuous values"],
        }
    )
    assert _rows(lake.scan("daily", series)) == [("a", 1, 1.1), ("a", 2, 2.0)]


def test_time_is_inclusive_as_in_the_getters(service):
    scan = lake.scan("daily", "USGS-01", time="2026-10-02/2026-10-02")
    assert _rows(scan) == [("a", 2, 2.0)]


def test_value_is_a_number_and_its_text_is_kept(service):
    service.publish("USGS-01", _row("a", 1, "1.10"), _row("a", 2, "Ice"))
    df = lake.scan("daily", "USGS-01").relation.order("time").df()
    assert df["value"].iloc[0] == 1.1
    assert pd.isna(df["value"].iloc[1])
    assert list(df["value_text"]) == ["1.10", "Ice"]


def test_scans_that_share_a_connection_can_be_joined(service):
    first = lake.scan("daily", "USGS-01")
    second = lake.scan("daily", "USGS-02", connection=first.connection)
    joined = first.relation.set_alias("x").join(
        second.relation.set_alias("y"), "x.time = y.time"
    )
    assert len(joined.fetchall()) == 2


def test_each_file_is_downloaded_once(service, httpx_mock):
    _api(httpx_mock)
    scan = lake.scan("daily", ["USGS-01", "USGS-02"])
    scan.relation.fetchall()
    scan.relation.fetchall()
    scan.check()
    assert sorted(service.downloads) == ["USGS-01", "USGS-02"]


def test_a_scan_keeps_its_rows_when_usgs_rewrites_a_file(service):
    scan = lake.scan("daily", "USGS-01")
    service.publish("USGS-01", _row("a", 1, "5.0"))
    assert _rows(scan) == [("a", 1, 1.1), ("a", 2, 2.0)]


def test_a_relation_can_outlive_its_scan(service):
    relation = lake.scan("daily", "USGS-01").relation
    gc.collect()
    assert len(relation.fetchall()) == 2


def test_an_interrupted_scan_resumes_with_the_files_it_lacks(service):
    service.unavailable = {"USGS-02"}
    with pytest.raises(FanOutInterrupted) as error:
        lake.scan("daily", ["USGS-01", "USGS-02"])
    service.unavailable = set()
    _, scan = error.value.call.resume()
    assert len(_rows(scan)) == 4
    assert service.downloads.count("USGS-01") == 1


def test_an_interrupted_search_resumes_to_the_scan(httpx_mock):
    httpx_mock.add_response(url=SEARCH_RE, status_code=429)
    service = _Service(httpx_mock)
    service.publish("USGS-01", _row("a", 1, "1.10"))
    with pytest.raises(FanOutInterrupted) as error:
        lake.scan("daily", "USGS-01")
    _, scan = error.value.call.resume()
    assert _rows(scan) == [("a", 1, 1.1)]


def test_an_interrupted_change_query_resumes_without_new_downloads(service, httpx_mock):
    httpx_mock.add_response(url=ITEMS_RE, status_code=429)
    _api(httpx_mock, ("USGS-01", _row("a", 3, "4.0")))
    with pytest.raises(FanOutInterrupted) as error:
        lake.scan("daily", "USGS-01", recent=True)
    _, scan = error.value.call.resume()
    assert _rows(scan) == [("a", 1, 1.1), ("a", 2, 2.0), ("a", 3, 4.0)]
    assert service.downloads == ["USGS-01"]


# --- what a scan refuses ---------------------------------------------------


def test_a_location_without_a_file_is_an_error(service):
    with pytest.raises(ValueError, match="USGS-03.*allow_missing=True"):
        lake.scan("daily", ["USGS-01", "USGS-03"])


def test_allow_missing_names_the_locations_it_leaves_out(service):
    scan = lake.scan("daily", ["USGS-01", "USGS-03"], allow_missing=True)
    assert scan.missing == ["USGS-03"]
    assert len(_rows(scan)) == 2


def test_no_file_at_all_is_an_error_even_with_allow_missing(service):
    with pytest.raises(ValueError, match="get_daily"):
        lake.scan("daily", "USGS-03", allow_missing=True)


def test_a_listed_file_that_is_not_there_is_a_missing_file(service, httpx_mock):
    service.removed = {"USGS-02"}
    locations = ["USGS-01", "USGS-02"]
    with pytest.raises(ValueError, match="USGS-02.*allow_missing=True"):
        lake.scan("daily", locations)
    scan = lake.scan("daily", locations, allow_missing=True)
    assert scan.missing == ["USGS-02"]
    assert _rows(scan) == [("a", 1, 1.1), ("a", 2, 2.0)]
    _api(httpx_mock, ("USGS-02", _row("b", 1, "3.5")))
    recent = lake.scan("daily", locations, recent=True)
    assert _rows(recent) == [("a", 1, 1.1), ("a", 2, 2.0), ("b", 1, 3.5)]


def test_no_listed_file_there_is_an_error_even_with_allow_missing(service):
    service.removed = {"USGS-01"}
    with pytest.raises(ValueError, match="get_daily"):
        lake.scan("daily", "USGS-01", allow_missing=True)


def test_a_frame_without_series_ids_is_an_error(service):
    frame = pd.DataFrame({"monitoring_location_id": ["USGS-01"]})
    with pytest.raises(ValueError, match="time_series_id.*get_combined_metadata"):
        lake.scan("daily", frame)


def test_continuous_is_refused_with_the_getter_to_use(service):
    with pytest.raises(ValueError, match="bulk.get_continuous"):
        lake.scan("continuous", "USGS-01")


@pytest.mark.parametrize(
    "series",
    [[], pd.DataFrame({"time_series_id": [], "monitoring_location_id": []})],
    ids=["list", "table"],
)
def test_an_empty_selection_is_an_error_that_names_series(service, series):
    with pytest.raises(ValueError, match="series.*get_combined_metadata"):
        lake.scan("daily", series)


@pytest.mark.parametrize("package", ["duckdb", "pyarrow"])
def test_without_a_package_the_error_names_the_install_command(
    service, httpx_mock, monkeypatch, package
):
    monkeypatch.setitem(sys.modules, package, None)
    remedy = re.escape("dataretrieval[lake]")
    with pytest.raises(ImportError, match=f"needs {package}.*{remedy}"):
        lake.scan("daily", ["USGS-01"], recent=True)
    assert httpx_mock.get_requests() == []


def test_a_malformed_location_is_refused_before_any_request(service, httpx_mock):
    with pytest.raises(ValueError, match="AGENCY-ID"):
        lake.scan("daily", "01646500")
    assert httpx_mock.get_requests() == []


# --- rows newer than the files ---------------------------------------------

ITEMS_RE = re.compile(
    r"^https://api\.waterdata\.usgs\.gov/ogcapi/v\d+/collections/daily/items"
)


SCHEMA_RE = re.compile(ITEMS_RE.pattern.replace("items", "schema"))


def _api(httpx_mock, *rows):
    """The API's answer to every request: ``rows``, each with its location."""
    features = [
        {
            "type": "Feature",
            "id": f"uuid-{n}",
            "geometry": None,
            "properties": {
                "monitoring_location_id": location,
                **row,
                "time": row["time"].isoformat(),
                "last_modified": "2026-11-24T00:00:00+00:00",
            },
        }
        for n, (location, row) in enumerate(rows)
    ]
    body = {
        "type": "FeatureCollection",
        "features": features,
        "numberReturned": len(features),
        "links": [],
    }
    httpx_mock.add_response(url=ITEMS_RE, json=body, is_reusable=True)
    # With no rows to name the columns, the engine asks for the schema.
    schema = {"properties": {name: {"type": "string"} for name in SCHEMA.names}}
    httpx_mock.add_response(url=SCHEMA_RE, json=schema, is_reusable=True)


def _api_requests(httpx_mock):
    return [r for r in httpx_mock.get_requests() if ITEMS_RE.match(str(r.url))]


def test_recent_adds_new_rows_and_replaces_revised_ones(service, httpx_mock):
    _api(
        httpx_mock,
        ("USGS-01", _row("a", 2, "2.50", qualifier=["ESTIMATED"])),
        ("USGS-01", _row("a", 3, "4.0", approval_status="Provisional")),
    )
    scan = lake.scan("daily", "USGS-01", recent=True)
    assert _rows(scan) == [("a", 1, 1.1), ("a", 2, 2.5), ("a", 3, 4.0)]
    revised = scan.relation.filter("time = DATE '2026-10-02'").df().iloc[0]
    assert revised["value_text"] == "2.50"
    assert list(revised["qualifier"]) == ["ESTIMATED"]


def test_recent_keeps_a_qualifier_that_is_rare(service, httpx_mock):
    """DuckDB samples a pandas column to find its type, and could miss it."""
    days = pd.date_range("1990-01-01", periods=3000).date
    rows = [_row("a", 1, "1.0", time=day) for day in days]
    rows[-2]["qualifier"] = ["ESTIMATED"]
    _api(httpx_mock, *(("USGS-01", row) for row in rows))
    scan = lake.scan("daily", "USGS-01", recent=True)
    assert len(scan.relation.filter("list_contains(qualifier, 'ESTIMATED')")) == 1


def test_recent_asks_for_the_changes_since_each_file(service, httpx_mock):
    _api(httpx_mock)
    lake.scan("daily", "USGS-01", recent=True)
    (request,) = _api_requests(httpx_mock)
    sent = str(httpx2.QueryParams(request.url.query)) + request.content.decode()
    assert "last_modified" in sent
    assert "2026-11-21T04" in sent.replace("%3A", ":")


def test_recent_keeps_to_the_scans_time_and_series(service, httpx_mock):
    _api(
        httpx_mock,
        ("USGS-02", _row("b", 2, "5.0")),
        ("USGS-02", _row("b", 9, "6.0")),
        ("USGS-02", _row("other", 2, "7.0")),
    )
    series = pd.DataFrame(
        {"time_series_id": ["b"], "monitoring_location_id": ["USGS-02"]}
    )
    scan = lake.scan("daily", series, time="2026-10-01/2026-10-05", recent=True)
    assert _rows(scan) == [("b", 1, 3.0), ("b", 2, 5.0)]


def test_recent_gets_a_location_without_a_file_from_the_api(service, httpx_mock):
    _api(httpx_mock, ("USGS-03", _row("c", 1, "8.0")))
    scan = lake.scan("daily", ["USGS-01", "USGS-03"], recent=True)
    assert _rows(scan) == [("a", 1, 1.1), ("a", 2, 2.0), ("c", 1, 8.0)]
    assert scan.missing == ["USGS-03"]


def test_recent_gets_a_location_whose_file_is_empty_from_the_api(service, httpx_mock):
    service.publish("USGS-01")
    _api(httpx_mock, ("USGS-01", _row("a", 1, "8.0")))
    assert _rows(lake.scan("daily", "USGS-01", recent=True)) == [("a", 1, 8.0)]


def test_check_does_not_count_a_location_it_was_told_to_leave_out(service, httpx_mock):
    _api(httpx_mock)
    lake.scan("daily", ["USGS-01", "USGS-03"], allow_missing=True).check()
    (request,) = _api_requests(httpx_mock)
    assert "USGS-03" not in str(request.url) + request.content.decode()


# --- what is wrong with the rows -------------------------------------------


def _found(checks):
    """``{finding: {location: rows}}`` of what was found."""
    found = checks[checks["status"] == "found"]
    return {
        finding: rows.set_index("monitoring_location_id")["count"].to_dict()
        for finding, rows in found.groupby("finding")
    }


def _status(checks):
    return dict(zip(checks["finding"], checks["status"], strict=True))


def test_check_reports_what_it_could_not_check(service, httpx_mock):
    _api(httpx_mock)
    status = _status(lake.scan("daily", "USGS-01").check())
    assert status == {
        "changed": "none",
        "provisional": "none",
        "not_numeric": "none",
        "several_series": "none",
        "absent_series": "none",
        "deleted": "not_checked",
        "incomplete": "not_checked",
    }


def test_check_counts_the_rows_of_each_problem_by_location(service, httpx_mock):
    _api(httpx_mock)
    service.publish(
        "USGS-01",
        _row("a", 1, "1.1", approval_status="Provisional"),
        _row("a", 2, "Ice"),
    )
    checks = lake.scan("daily", ["USGS-01", "USGS-02"]).check()
    assert _found(checks) == {
        "provisional": {"USGS-01": 1},
        "not_numeric": {"USGS-01": 1},
        "several_series": {"USGS-02": 2},
    }
    assert checks["remedy"].notna().tolist() == [
        status != "none" for status in checks["status"]
    ]


def test_check_reports_requested_series_that_have_no_rows(service, httpx_mock):
    """Such as a continuous series, or one newer than the location's file."""
    _api(httpx_mock)
    series = pd.DataFrame(
        {
            "time_series_id": ["a", "b", "zz"],
            "monitoring_location_id": ["USGS-01", "USGS-02", "USGS-02"],
        }
    )
    checks = lake.scan("daily", series).check().set_index("finding")
    assert checks.loc["absent_series", "status"] == "found"
    assert checks.loc["absent_series", "count"] == 1


def test_changed_counts_only_rows_that_differ(service, httpx_mock):
    """USGS can update ``last_modified`` and nothing else."""
    _api(
        httpx_mock,
        ("USGS-01", _row("a", 1, "1.10")),
        ("USGS-01", _row("a", 2, "2.0", qualifier=["ESTIMATED"])),
        ("USGS-01", _row("a", 3, "4.0")),
    )
    checks = lake.scan("daily", "USGS-01").check()
    assert _found(checks) == {"changed": {"USGS-01": 2}}
    assert "recent=True" in checks.set_index("finding").loc["changed", "remedy"]


def test_changed_counts_text_that_differs(service, httpx_mock):
    service.publish("USGS-01", _row("a", 1, "Ice"), _row("a", 2, "Ice"))
    _api(
        httpx_mock,
        ("USGS-01", _row("a", 1, "Eqp")),
        ("USGS-01", _row("a", 2, "Ice")),
    )
    checks = lake.scan("daily", "USGS-01").check()
    assert _found(checks)["changed"] == {"USGS-01": 1}


def test_check_retries_when_nothing_changed_and_the_schema_request_fails(
    service, httpx_mock, monkeypatch
):
    """The engine asks for the schema after the fan-out, which does not retry it."""
    monkeypatch.setenv("API_USGS_RETRIES", "3")
    monkeypatch.setattr(retry.time, "sleep", lambda _: None)
    httpx_mock.add_response(url=SCHEMA_RE, status_code=503)
    _api(httpx_mock)
    assert _status(lake.scan("daily", "USGS-01").check())["changed"] == "none"


def test_changed_is_none_once_the_changes_are_included(service, httpx_mock):
    _api(httpx_mock, ("USGS-01", _row("a", 3, "4.0")))
    checks = lake.scan("daily", "USGS-01", recent=True).check()
    assert _status(checks)["changed"] == "none"
    assert len(_api_requests(httpx_mock)) == 1


# --- repeating a scan ------------------------------------------------------


def _through_json(record):
    return json.loads(json.dumps(record))


def test_a_repeated_scan_has_the_same_rows(service):
    series = pd.DataFrame(
        {"time_series_id": ["b"], "monitoring_location_id": ["USGS-02"]}
    )
    scan = lake.scan("daily", series, time=["2026-10-01", None])
    again = lake.repeat(_through_json(scan.record()))
    assert _rows(again) == _rows(scan) == [("b", 1, 3.0)]
    assert again.record()["files"] == scan.record()["files"]


def test_a_record_names_each_files_version_and_what_was_left_out(service):
    scan = lake.scan("daily", ["USGS-01", "USGS-03"], allow_missing=True)
    record = scan.record()
    assert record["missing"] == ["USGS-03"]
    assert record["files"] == [
        {
            "monitoring_location_id": "USGS-01",
            "url": f"{FILES}/USGS-01/USGS-01.parquet",
            "etag": service.files["USGS-01"][1],
            "written": "2026-11-23T04:00:00+00:00",
        }
    ]
    assert _rows(lake.repeat(_through_json(record))) == _rows(scan)


def test_repeat_names_the_files_that_changed(service):
    record = lake.scan("daily", ["USGS-01", "USGS-02"]).record()
    service.publish("USGS-02", _row("b", 1, "3.5"))
    with pytest.raises(DataRetrievalError, match="USGS-02") as error:
        lake.repeat(record)
    assert "USGS-01" not in str(error.value)


def test_repeat_names_the_files_that_were_removed(service):
    record = lake.scan("daily", ["USGS-01", "USGS-02"]).record()
    service.removed = {"USGS-02"}
    with pytest.raises(DataRetrievalError, match="removed 1 .*USGS-02"):
        lake.repeat(record)


def test_repeat_refuses_a_scan_with_recent_rows(service, httpx_mock):
    _api(httpx_mock)
    record = lake.scan("daily", "USGS-01", recent=True).record()
    with pytest.raises(ValueError, match="write_parquet"):
        lake.repeat(record)


def test_repeat_reads_only_published_files(service, httpx_mock):
    record = _through_json(lake.scan("daily", "USGS-01").record())
    record["files"][0]["url"] = "https://example.org/USGS-01.parquet"
    before = len(httpx_mock.get_requests())
    with pytest.raises(ValueError, match="example.org"):
        lake.repeat(record)
    assert len(httpx_mock.get_requests()) == before
