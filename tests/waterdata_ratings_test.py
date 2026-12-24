import re
import warnings
from urllib.parse import parse_qs, urlsplit

import pandas as pd
import pytest

from dataretrieval.exceptions import DataRetrievalError, SkippedRatingWarning
from dataretrieval.interruptions import QuotaExhausted
from dataretrieval.waterdata import catalog, get_ratings

# pytest-httpx matches URL strings exactly (including query). For the ratings tests the
# fixture matches the endpoint and ignores the params, so the assertions can inspect the
# captured params afterwards without coupling the registration to the implementation's
# parameter order. ``url=STAC_SEARCH_RE`` does that.
STAC_SEARCH_RE = re.compile(
    r"^https://api\.waterdata\.usgs\.gov/stac/v0/search(\?.*)?$"
)


def _sent_filter(httpx_mock, **kwargs):
    """The ``filter`` of the one search ``get_ratings(**kwargs)`` sends."""
    httpx_mock.add_response(url=STAC_SEARCH_RE, json={"features": []})
    get_ratings(download_and_parse=False, **kwargs)
    (sent,) = httpx_mock.get_requests()
    return parse_qs(urlsplit(str(sent.url)).query).get("filter", [None])[0]


def test_filter_single_site_single_type(httpx_mock):
    f = _sent_filter(httpx_mock, monitoring_location_id="USGS-01104475")
    assert f == "monitoring_location_id IN ('USGS-01104475') AND file_type = 'exsa'"


def test_filter_multi_site_no_type(httpx_mock):
    f = _sent_filter(
        httpx_mock,
        monitoring_location_id=["USGS-A", "USGS-B"],
        file_type=["exsa", "corr"],
    )
    assert f == "monitoring_location_id IN ('USGS-A', 'USGS-B')"


def test_filter_no_site_single_type(httpx_mock):
    assert _sent_filter(httpx_mock, file_type="corr") == "file_type = 'corr'"


def test_no_site_and_several_types_send_no_filter(httpx_mock):
    assert _sent_filter(httpx_mock, file_type=["exsa", "corr"]) is None


def test_get_ratings_rejects_invalid_file_type():
    with pytest.raises(ValueError, match="Invalid file_type"):
        get_ratings(monitoring_location_id="USGS-01104475", file_type="bogus")


def test_get_ratings_rejects_iso_8601_duration_in_time():
    """STAC ratings doesn't accept ISO 8601 durations; raise a clear error."""
    with pytest.raises(ValueError, match=r"durations.*not supported"):
        get_ratings(
            monitoring_location_id="USGS-01104475",
            time="P7D",
        )


def test_catalog_search_quotes_an_id_holding_a_quote(httpx_mock):
    """Prevents malformed CQL or injection if an ID contains a quote."""
    httpx_mock.add_response(url=STAC_SEARCH_RE, json={"features": []})
    options = {"limit": 10, "ssl_check": True, "service": "ratings", "remedy": "-"}

    catalog.search("ratings", "USGS-x'-y", **options)

    (sent,) = httpx_mock.get_requests()
    assert parse_qs(urlsplit(str(sent.url)).query)["filter"] == [
        """monitoring_location_id IN ("USGS-x'-y")"""
    ]
    with pytest.raises(ValueError, match="contains both .* 'AGENCY-ID'"):
        catalog.search("ratings", "USGS-x'\"-y", **options)


_SAMPLE_RDB = """\
# header line one
# header line two
agency_cd\tsite_no\tINDEP\tDEP
5s\t15s\t10n\t10n
USGS\t01104475\t0.10\t0.0
USGS\t01104475\t0.20\t0.5
USGS\t01104475\t0.30\t1.2
"""


_GOOD_ASSET = "https://api.waterdata.usgs.gov/stac-files/ratings/USGS.01104475.exsa.rdb"
_BAD_ASSET = "https://api.waterdata.usgs.gov/stac-files/ratings/USGS.99999999.exsa.rdb"


def _stub_search_response():
    return {
        "features": [
            {
                "id": "USGS-01104475.exsa.rdb",
                "properties": {"file_type": "exsa"},
                "assets": {"data": {"href": _GOOD_ASSET}},
            }
        ]
    }


def test_get_ratings_mocked_search_and_download(httpx_mock, tmp_path):
    """End-to-end happy path with mocked STAC search + RDB download."""
    httpx_mock.add_response(
        method="GET",
        url=STAC_SEARCH_RE,
        json=_stub_search_response(),
    )
    httpx_mock.add_response(method="GET", url=_GOOD_ASSET, text=_SAMPLE_RDB)

    out = get_ratings(
        monitoring_location_id="USGS-01104475",
        file_type="exsa",
        file_path=str(tmp_path),
    )
    assert "USGS-01104475.exsa.rdb" in out
    df = out["USGS-01104475.exsa.rdb"]
    assert isinstance(df, pd.DataFrame)
    assert {"INDEP", "DEP"}.issubset(df.columns)
    assert len(df) == 3

    # Server-side filter should set the single requested file_type.
    sent = httpx_mock.get_requests()[0]
    qs = parse_qs(urlsplit(str(sent.url)).query)
    assert "file_type = 'exsa'" in qs["filter"][0]
    assert "monitoring_location_id IN ('USGS-01104475')" in qs["filter"][0]


def test_get_ratings_attaches_rdb_comment_and_url(httpx_mock, tmp_path):
    """Each parsed frame should store its RDB header and source URL in df.attrs."""
    httpx_mock.add_response(
        method="GET",
        url=STAC_SEARCH_RE,
        json=_stub_search_response(),
    )
    httpx_mock.add_response(method="GET", url=_GOOD_ASSET, text=_SAMPLE_RDB)

    out = get_ratings(
        monitoring_location_id="USGS-01104475",
        file_type="exsa",
        file_path=str(tmp_path),
    )
    df = out["USGS-01104475.exsa.rdb"]
    # The fixture has two `# ...` lines at the top; both should appear in attrs.
    assert df.attrs["comment"] == [
        "# header line one",
        "# header line two",
    ]
    assert df.attrs["url"] == _GOOD_ASSET


def test_get_ratings_writes_the_bytes_the_service_sent(httpx_mock, tmp_path):
    """Saving a UTF-8 rating preserves non-ASCII text and CRLF line endings."""
    # U+2103 cannot be encoded as cp1252. This fixture checks non-ASCII text
    # and CRLF line endings, including on Windows.
    body = _SAMPLE_RDB.replace("\n", "\r\n").replace("DEP", "DEP \N{DEGREE CELSIUS}")
    httpx_mock.add_response(
        method="GET", url=STAC_SEARCH_RE, json=_stub_search_response()
    )
    httpx_mock.add_response(method="GET", url=_GOOD_ASSET, text=body)

    out = get_ratings(
        monitoring_location_id="USGS-01104475",
        file_type="exsa",
        file_path=str(tmp_path),
    )

    assert "USGS-01104475.exsa.rdb" in out
    assert (tmp_path / "USGS-01104475.exsa.rdb").read_bytes() == body.encode("utf-8")


def test_get_ratings_download_and_parse_false_returns_features(httpx_mock):
    httpx_mock.add_response(
        method="GET",
        url=STAC_SEARCH_RE,
        json=_stub_search_response(),
    )
    features = get_ratings(
        monitoring_location_id="USGS-01104475",
        download_and_parse=False,
    )
    assert isinstance(features, list)
    assert features[0]["id"] == "USGS-01104475.exsa.rdb"


@pytest.mark.parametrize(
    "time", [[None, "2026-04-29T00:00:00Z"], "../2026-04-29T00:00:00Z"]
)
def test_get_ratings_sends_an_open_start_empty(httpx_mock, time):
    """The STAC firewall rejects ``datetime=../2026-04-29`` with HTTP 403, so an
    open start is sent as an empty string, which STAC treats as open."""
    httpx_mock.add_response(
        method="GET", url=STAC_SEARCH_RE, json=_stub_search_response()
    )
    get_ratings(
        monitoring_location_id="USGS-01104475", time=time, download_and_parse=False
    )
    (request,) = httpx_mock.get_requests()
    params = parse_qs(urlsplit(str(request.url)).query)
    assert params["datetime"] == ["/2026-04-29T00:00:00Z"]


def test_get_ratings_keeps_a_dotdot_open_bound_in_time(httpx_mock):
    """``time=[start, ".."]`` is the documented open-ended range. The ``..``
    endpoint used to fail to parse, which discarded the whole range, so the
    search went out with no ``datetime`` and returned every rating."""
    httpx_mock.add_response(
        method="GET",
        url=STAC_SEARCH_RE,
        json=_stub_search_response(),
    )
    get_ratings(
        monitoring_location_id="USGS-01104475",
        time=["2026-04-29T00:00:00Z", ".."],
        download_and_parse=False,
    )
    (request,) = httpx_mock.get_requests()
    params = parse_qs(urlsplit(str(request.url)).query)
    assert params["datetime"] == ["2026-04-29T00:00:00Z/.."]


@pytest.mark.parametrize(
    "time",
    [
        pd.Timestamp("2026-04-29", tz="UTC"),
        [pd.Timestamp("2026-04-29", tz="UTC"), None],
    ],
    ids=["lone", "range"],
)
def test_get_ratings_accepts_a_timestamp_time(httpx_mock, time):
    """The duration check iterated a lone ``Timestamp`` and raised
    ``TypeError`` before the date formatter could read it."""
    httpx_mock.add_response(
        method="GET", url=STAC_SEARCH_RE, json=_stub_search_response()
    )
    get_ratings(
        monitoring_location_id="USGS-01104475", time=time, download_and_parse=False
    )
    (request,) = httpx_mock.get_requests()
    datetime_param = parse_qs(urlsplit(str(request.url)).query)["datetime"][0]
    assert datetime_param.startswith("2026-04-29T00:00:00Z")


def test_get_ratings_rejects_an_unreadable_time_before_any_request(httpx_mock):
    """An unreadable bound used to drop the ``datetime`` filter, so the search
    returned every rating regardless of date, without an error."""
    with pytest.raises(ValueError, match=r"^time could not be read as a date"):
        get_ratings(
            monitoring_location_id="USGS-01104475",
            time=["2026-04-29", "tomorrow"],
            download_and_parse=False,
        )
    assert httpx_mock.get_requests() == []


def test_get_ratings_multi_type_filters_via_property(httpx_mock, tmp_path):
    """File_type list: server filter omits it; local filter reads the property."""
    httpx_mock.add_response(
        method="GET",
        url=STAC_SEARCH_RE,
        json={
            "features": [
                {
                    "id": "USGS-X.exsa.rdb",
                    "properties": {"file_type": "exsa"},
                    "assets": {"data": {"href": "https://x.example/X.exsa.rdb"}},
                },
                {
                    "id": "USGS-X.base.rdb",
                    "properties": {"file_type": "base"},
                    "assets": {"data": {"href": "https://x.example/X.base.rdb"}},
                },
                {
                    "id": "USGS-X.corr.rdb",
                    "properties": {"file_type": "corr"},
                    "assets": {"data": {"href": "https://x.example/X.corr.rdb"}},
                },
            ]
        },
    )
    # Only mock the two URLs we expect to be downloaded.
    httpx_mock.add_response(
        method="GET", url="https://x.example/X.exsa.rdb", text=_SAMPLE_RDB
    )
    httpx_mock.add_response(
        method="GET", url="https://x.example/X.corr.rdb", text=_SAMPLE_RDB
    )

    out = get_ratings(
        monitoring_location_id="USGS-X",
        file_type=["exsa", "corr"],
        file_path=str(tmp_path),
    )
    assert set(out) == {"USGS-X.exsa.rdb", "USGS-X.corr.rdb"}

    # Server-side filter must not include file_type for multi-type requests.
    search_req = httpx_mock.get_requests()[0]
    qs = parse_qs(urlsplit(str(search_req.url)).query)
    assert "file_type" not in qs["filter"][0]


def test_get_ratings_search_429_is_resumable(httpx_mock):
    """A rate-limited search raises a resumable interruption, as the other
    getters do through the same executor; resuming finishes the interrupted
    stage."""
    httpx_mock.add_response(method="GET", url=STAC_SEARCH_RE, status_code=429)
    httpx_mock.add_response(
        method="GET", url=STAC_SEARCH_RE, json=_stub_search_response()
    )

    with pytest.raises(QuotaExhausted) as excinfo:
        get_ratings(monitoring_location_id="USGS-01104475", download_and_parse=False)

    df, _ = excinfo.value.call.resume()
    assert list(df["feature"])[0]["id"] == "USGS-01104475.exsa.rdb"


def _two_feature_search_response():
    """One feature whose asset will fail, one that will succeed."""
    return {
        "features": [
            {
                "id": "USGS-99999999.exsa.rdb",
                "properties": {"file_type": "exsa"},
                "assets": {"data": {"href": _BAD_ASSET}},
            },
            {
                "id": "USGS-01104475.exsa.rdb",
                "properties": {"file_type": "exsa"},
                "assets": {"data": {"href": _GOOD_ASSET}},
            },
        ]
    }


def test_get_ratings_permanent_download_failure_warns_and_skips(httpx_mock):
    """A stale catalog entry (404 on its asset) drops only that feature. A
    ``SkippedRatingWarning`` names the skipped feature, and the getter still
    returns every other rating in the batch."""
    httpx_mock.add_response(
        method="GET", url=STAC_SEARCH_RE, json=_two_feature_search_response()
    )
    httpx_mock.add_response(method="GET", url=_BAD_ASSET, status_code=404)
    httpx_mock.add_response(method="GET", url=_GOOD_ASSET, text=_SAMPLE_RDB)

    with pytest.warns(SkippedRatingWarning, match="USGS-99999999"):
        out = get_ratings(monitoring_location_id=["USGS-99999999", "USGS-01104475"])

    assert sorted(out) == ["USGS-01104475.exsa.rdb"]
    assert len(out["USGS-01104475.exsa.rdb"]) == 3


def test_get_ratings_feature_without_asset_warns_and_skips(httpx_mock):
    """A catalog feature with no data asset is a per-feature data problem, so
    the getter skips it with a warning and returns the rest of the batch."""
    body = _two_feature_search_response()
    body["features"][0]["assets"] = {}

    httpx_mock.add_response(method="GET", url=STAC_SEARCH_RE, json=body)
    httpx_mock.add_response(method="GET", url=_GOOD_ASSET, text=_SAMPLE_RDB)

    with pytest.warns(SkippedRatingWarning, match="no download URL"):
        out = get_ratings(monitoring_location_id=["USGS-99999999", "USGS-01104475"])

    assert sorted(out) == ["USGS-01104475.exsa.rdb"]


@pytest.mark.parametrize("escape", ["relative", "absolute", "parent", "current"])
def test_get_ratings_skips_a_feature_id_that_is_not_a_file_name(
    httpx_mock, tmp_path, escape
):
    """A feature ID that is not a plain file name is skipped before download."""
    outside = tmp_path / "escaped.rdb"
    body = _two_feature_search_response()
    body["features"][0]["id"] = {
        "relative": "../escaped.rdb",
        "absolute": str(outside),
        "parent": "..",
        "current": ".",
    }[escape]
    httpx_mock.add_response(method="GET", url=STAC_SEARCH_RE, json=body)
    httpx_mock.add_response(method="GET", url=_BAD_ASSET, text=_SAMPLE_RDB)
    httpx_mock.add_response(method="GET", url=_GOOD_ASSET, text=_SAMPLE_RDB)

    with pytest.warns(SkippedRatingWarning, match=r"ratings catalog\. Retrying"):
        out = get_ratings(
            monitoring_location_id=["USGS-99999999", "USGS-01104475"],
            file_path=str(tmp_path / "ratings"),
        )

    assert sorted(out) == ["USGS-01104475.exsa.rdb"]
    assert not outside.exists()
    assert not httpx_mock.get_requests(url=_BAD_ASSET)


def test_get_ratings_skip_warning_escalates_to_error(httpx_mock):
    """``filterwarnings("error", ...)`` restores strict all-or-nothing behavior,
    so the escalated skip raises an exception."""
    httpx_mock.add_response(
        method="GET", url=STAC_SEARCH_RE, json=_two_feature_search_response()
    )
    httpx_mock.add_response(method="GET", url=_BAD_ASSET, status_code=404)
    httpx_mock.add_response(
        method="GET", url=_GOOD_ASSET, text=_SAMPLE_RDB, is_optional=True
    )

    with warnings.catch_warnings():
        warnings.filterwarnings("error", category=SkippedRatingWarning)
        with pytest.raises(SkippedRatingWarning):
            get_ratings(monitoring_location_id=["USGS-99999999", "USGS-01104475"])


def test_get_ratings_download_429_is_resumable_not_skipped(httpx_mock):
    """A rate-limited download must never be skipped. It raises a
    resumable interruption, and resuming completes the batch. The escalation
    filter proves no ``SkippedRatingWarning`` is emitted."""
    httpx_mock.add_response(
        method="GET", url=STAC_SEARCH_RE, json=_stub_search_response()
    )
    httpx_mock.add_response(method="GET", url=_GOOD_ASSET, status_code=429)
    httpx_mock.add_response(method="GET", url=_GOOD_ASSET, text=_SAMPLE_RDB)

    with warnings.catch_warnings():
        warnings.filterwarnings("error", category=SkippedRatingWarning)
        with pytest.raises(QuotaExhausted) as excinfo:
            get_ratings(monitoring_location_id="USGS-01104475")

        df, _ = excinfo.value.call.resume()
    assert len(df) == 3


def test_stac_next_link_refuses_another_host(httpx_mock):
    """STAC pagination must not follow a link off the ratings host.

    The search request includes the Water Data API key; a ``next`` href naming
    another host would send it to a host the caller never asked for. Unlike the
    OGC engine, this pagination had no host check at all.
    """
    httpx_mock.add_response(
        method="GET",
        url=re.compile(r".*/stac/v0/search.*"),
        json={
            "features": [{"id": "a", "properties": {}, "assets": {}}],
            "links": [{"rel": "next", "href": "https://evil.example/page2"}],
        },
    )
    with pytest.raises(DataRetrievalError, match="rather than"):
        get_ratings(monitoring_location_id="USGS-X")


def test_stac_next_link_strips_embedded_credentials(httpx_mock):
    """A same-host ``next`` href must not include ``user:pass@``.

    The host check passes by construction here, so only the strip catches it.
    """
    httpx_mock.add_response(
        method="GET",
        url=re.compile(r"^https://api\.waterdata\.usgs\.gov/stac/v0/search\?.*"),
        json={
            "features": [],
            "links": [
                {
                    "rel": "next",
                    "href": "https://u:p@api.waterdata.usgs.gov/stac/v0/search?page=2",
                }
            ],
        },
    )
    # Second page: no ``next``, so pagination terminates.
    httpx_mock.add_response(
        method="GET",
        url="https://api.waterdata.usgs.gov/stac/v0/search?page=2",
        json={"features": [], "links": []},
    )

    assert get_ratings(monitoring_location_id="USGS-X") == {}

    followed = httpx_mock.get_requests()[1]
    assert followed.url.userinfo == b""
    assert followed.headers.get("Authorization") is None


def test_get_ratings_search_is_scoped_to_the_ratings_collection(httpx_mock):
    """``/search`` spans every catalog collection. Since ``daily`` and
    ``continuous`` were published, an unscoped search for one location also
    returned those items, and a ``file_type`` list sends no server-side
    ``file_type`` filter to exclude them."""
    httpx_mock.add_response(method="GET", url=STAC_SEARCH_RE, json={"features": []})

    get_ratings(
        monitoring_location_id="USGS-01104475",
        file_type=["exsa", "corr"],
        download_and_parse=False,
    )

    qs = parse_qs(urlsplit(str(httpx_mock.get_requests()[0].url)).query)
    assert qs["collections"] == ["ratings"]
