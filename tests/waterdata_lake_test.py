"""``waterdata.lake``: a lazy query over the published daily files.

The catalog, the file headers, and the API are mocked over HTTP. DuckDB reads
the files itself, outside pytest-httpx, so ``_open`` reads local copies here,
and its own tests read them from a local web server.
"""

import io
import json
import re
import sys
import threading
from datetime import UTC, date, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx2
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import dataretrieval
from dataretrieval.configuration import Configuration
from dataretrieval.exceptions import DataRetrievalError
from dataretrieval.waterdata import lake

duckdb = pytest.importorskip("duckdb")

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

    def __init__(self, directory, httpx_mock):
        self.directory = directory
        self.etags = {}
        httpx_mock.add_callback(self._search, url=SEARCH_RE)
        httpx_mock.add_callback(self._head, url=FILES_RE, method="HEAD")

    def publish(self, location, *rows):
        """Write the location's file, as a new version if it has one."""
        rows = [{"monitoring_location_id": location, **row} for row in rows]
        buffer = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), buffer)
        self.path(location).write_bytes(buffer.getvalue())
        self.etags[location] = f'"{location}-{len(self.etags)}-{len(rows)}"'

    def path(self, location):
        return self.directory / f"{location}.parquet"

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
            if location in self.etags
        ]
        return httpx2.Response(200, json={"features": items, "links": []})

    def _head(self, request):
        location = request.url.path.split("/")[-2]
        headers = {
            "etag": self.etags[location],
            "last-modified": WRITTEN,
            "content-length": str(self.path(location).stat().st_size),
        }
        return httpx2.Response(200, headers=headers)


@pytest.fixture
def service(tmp_path, httpx_mock, monkeypatch):
    service = _Service(tmp_path, httpx_mock)

    def open_local(connection, files):
        paths = [str(service.path(file.monitoring_location_id)) for file in files]
        return connection.read_parquet(paths)

    monkeypatch.setattr(lake, "_open", open_local)
    service.publish("USGS-01", _row("a", 1, "1.10"), _row("a", 2, "2.0"))
    service.publish("USGS-02", _row("b", 1, "3.0"), _row("other", 1, "9.0"))
    return service


def _rows(scan):
    """The scan's ``(time_series_id, day, value)``, in order."""
    df = scan.relation.df()
    columns = (df["time_series_id"], df["time"].dt.day, df["value"])
    return sorted(zip(*columns, strict=True))


def _head_requests(httpx_mock):
    return [r for r in httpx_mock.get_requests() if r.method == "HEAD"]


# --- which rows a scan has -------------------------------------------------


def test_locations_select_every_series(service):
    scan = lake.scan("daily", ["USGS-01", "USGS-02"])
    assert _rows(scan) == [
        ("a", 1, 1.1),
        ("a", 2, 2.0),
        ("b", 1, 3.0),
        ("other", 1, 9.0),
    ]


@pytest.mark.parametrize("id_column", ["time_series_id", "combined_meta_id"])
def test_a_metadata_frame_selects_its_series(service, id_column):
    """The frame of ``get_time_series_metadata`` or ``get_combined_metadata``."""
    series = pd.DataFrame(
        {
            id_column: ["a", "b"],
            "monitoring_location_id": ["USGS-01", "USGS-02"],
        }
    )
    assert _rows(lake.scan("daily", series)) == [
        ("a", 1, 1.1),
        ("a", 2, 2.0),
        ("b", 1, 3.0),
    ]


def test_a_combined_metadata_frame_keeps_only_its_daily_series(service):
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


def test_a_frame_without_series_ids_is_an_error(service):
    frame = pd.DataFrame({"monitoring_location_id": ["USGS-01"]})
    with pytest.raises(ValueError, match="time_series_id.*get_combined_metadata"):
        lake.scan("daily", frame)


def test_continuous_is_refused_with_the_getter_to_use(service):
    with pytest.raises(ValueError, match="bulk.get_continuous"):
        lake.scan("continuous", "USGS-01")


def test_too_many_files_for_the_shared_quota_is_an_error(
    service, httpx_mock, monkeypatch
):
    monkeypatch.setattr(lake, "_MAX_FILES", 1)
    with pytest.raises(ValueError, match="2 files.*stac_api_key"):
        lake.scan("daily", ["USGS-01", "USGS-02"])
    assert not _head_requests(httpx_mock)
    with dataretrieval.configure(Configuration(stac_api_key="files-key")):
        assert len(_rows(lake.scan("daily", ["USGS-01", "USGS-02"]))) == 4


def test_without_duckdb_the_error_names_the_install_command(service, monkeypatch):
    monkeypatch.setitem(sys.modules, "duckdb", None)
    with pytest.raises(ImportError, match=re.escape("dataretrieval[lake]")):
        lake.scan("daily", "USGS-01")


# --- reading one version of a file over HTTP -------------------------------


class _FileHandler(BaseHTTPRequestHandler):
    """Serves ``server.body`` in ranges, and honors ``If-Match`` as USGS does."""

    protocol_version = "HTTP/1.1"

    def do_GET(self):
        body, etag = self.server.body, self.server.etag
        self.server.seen.append(self.headers)
        if self.headers.get("If-Match") not in (None, etag):
            return self._send(412, b"")
        sent = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
        if sent is None:
            return self._send(200, body)
        first, last = int(sent[1]), int(sent[2] or len(body) - 1)
        last = min(last, len(body) - 1)
        span = f"bytes {first}-{last}/{len(body)}"
        return self._send(206, body[first : last + 1], span)

    do_HEAD = do_GET

    def _send(self, status, content, span=None):
        self.send_response(status)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("ETag", self.server.etag)
        self.send_header("Accept-Ranges", "bytes")
        if span:
            self.send_header("Content-Range", span)
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(content)

    def log_message(self, *args):
        pass


@pytest.fixture
def server():
    with ThreadingHTTPServer(("127.0.0.1", 0), _FileHandler) as server:
        server.seen = []
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield server
        server.shutdown()


@pytest.fixture
def connection():
    connection = duckdb.connect()
    try:
        connection.install_extension("httpfs")
        connection.load_extension("httpfs")
    except duckdb.Error as e:
        pytest.skip(f"DuckDB could not download its httpfs extension: {e}")
    return connection


def _publish(server, etag, *rows):
    buffer = io.BytesIO()
    rows = [{"monitoring_location_id": "USGS-01", **row} for row in rows]
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), buffer)
    server.body, server.etag = buffer.getvalue(), etag


def _file(server, etag):
    url = f"http://127.0.0.1:{server.server_port}/USGS-01.parquet"
    return lake._File("USGS-01", url, etag, "2026-11-23T04:00:00+00:00", 0)


def test_a_file_is_read_as_the_version_the_scan_found(server, connection):
    _publish(server, '"one"', _row("a", 1, "1.0"))
    rows = lake._open(connection, [_file(server, '"one"')])
    assert rows.project("value").fetchall() == [("1.0",)]
    assert {headers["If-Match"] for headers in server.seen} == {'"one"'}


def test_a_rewritten_file_is_an_error_even_at_the_same_length(server, connection):
    _publish(server, '"one"', _row("a", 1, "1.0"))
    rows = lake._open(connection, [_file(server, '"one"')])
    rows.fetchall()
    _publish(server, '"two"', _row("a", 1, "2.0"))
    with pytest.raises(duckdb.HTTPException, match="412"):
        rows.fetchall()


def test_a_connection_reads_one_version_of_a_file(server, connection):
    """A second version would replace the first in the earlier scan."""
    _publish(server, '"one"', _row("a", 1, "1.0"))
    lake._open(connection, [_file(server, '"one"')])
    lake._open(connection, [_file(server, '"one"')])
    with pytest.raises(ValueError, match="new connection"):
        lake._open(connection, [_file(server, '"two"')])


def test_the_api_key_goes_only_to_the_usgs_host(server, connection):
    _publish(server, '"one"', _row("a", 1, "1.0"))
    with dataretrieval.configure(Configuration(api_key="secret-key")):
        assert lake._headers(_file(server, '"one"')) == {"If-Match": '"one"'}
        usgs = lake._File("USGS-01", f"{FILES}/USGS-01/USGS-01.parquet", '"x"', "", 0)
        assert lake._headers(usgs) == {"If-Match": '"x"', "X-Api-Key": "secret-key"}
        lake._open(connection, [_file(server, '"one"')]).fetchall()
    assert all(headers["X-Api-Key"] is None for headers in server.seen)


def test_the_connection_does_not_show_the_api_key(connection):
    usgs = lake._File("USGS-01", f"{FILES}/USGS-01/USGS-01.parquet", '"x"', "", 0)
    with dataretrieval.configure(Configuration(api_key="secret-key")):
        lake._pin(connection, [usgs])
    secrets = connection.execute("FROM duckdb_secrets()").fetchall()
    assert len(secrets) == 1
    assert "secret-key" not in str(secrets)


# --- rows newer than the files ---------------------------------------------

ITEMS_RE = re.compile(
    r"^https://api\.waterdata\.usgs\.gov/ogcapi/v\d+/collections/daily/items"
)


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
    url = re.compile(ITEMS_RE.pattern.replace("items", "schema"))
    httpx_mock.add_response(url=url, json=schema, is_reusable=True)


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
    assert scan.missing == []


# --- what is wrong with the rows -------------------------------------------


def _found(checks):
    """``{finding: {location: rows}}`` of what was found."""
    found = checks[checks["status"] == "found"]
    return {
        finding: rows.set_index("monitoring_location_id")["rows"].to_dict()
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
            "etag": service.etags["USGS-01"],
            "written": "2026-11-23T04:00:00+00:00",
            "bytes": service.path("USGS-01").stat().st_size,
        }
    ]
    assert _rows(lake.repeat(_through_json(record))) == _rows(scan)


def test_a_record_says_which_checks_were_made(service, httpx_mock):
    _api(httpx_mock)
    scan = lake.scan("daily", "USGS-01")
    assert scan.record()["checks"] is None
    scan.check()
    assert scan.record()["checks"]["changed"] == "none"
    assert scan.record()["checks"]["deleted"] == "not_checked"


def test_repeat_names_the_files_that_changed(service):
    record = lake.scan("daily", ["USGS-01", "USGS-02"]).record()
    service.publish("USGS-02", _row("b", 1, "3.5"))
    with pytest.raises(DataRetrievalError, match="USGS-02") as error:
        lake.repeat(record)
    assert "USGS-01" not in str(error.value)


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
