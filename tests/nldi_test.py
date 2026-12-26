import json
from unittest import mock

import pytest
from geopandas import GeoDataFrame

import dataretrieval
import dataretrieval.nldi as nldi
from dataretrieval.nldi import (
    NLDI_API_BASE_URL,
    _validate_feature_source_comid,
    _validate_navigation_mode,
    get_basin,
    get_features,
    get_features_by_data_source,
    get_flowlines,
    search,
)


@pytest.fixture(autouse=True)
def _reset_data_source_cache(monkeypatch):
    """Reset the module-level cache between tests."""
    monkeypatch.setattr(nldi, "_AVAILABLE_DATA_SOURCES", None)


def mock_request_data_sources(httpx_mock):
    request_url = f"{NLDI_API_BASE_URL}/"
    available_data_sources = [
        {"source": "ca_gages"},
        {"source": "census2020-nhdpv2"},
        {"source": "epa_nrsa"},
        {"source": "geoconnex-demo"},
        {"source": "gfv11_pois"},
        {"source": "huc12pp"},
        {"source": "huc12pp_102020"},
        {"source": "nmwdi-st"},
        {"source": "npdes"},
        {"source": "nwisgw"},
        {"source": "nwissite"},
        {"source": "ref_gage"},
        {"source": "vigil"},
        {"source": "wade"},
        {"source": "WQP"},
        {"source": "comid"},
    ]
    httpx_mock.add_response(
        method="GET",
        url=request_url,
        json=available_data_sources,
        headers={"mock_header": "value"},
    )


def test_query_nldi_opts_into_retry(monkeypatch):
    """NLDI opts into shared retry; the public ``utils.query`` stays single-shot."""
    response = mock.Mock()
    response.json.return_value = {}
    query = mock.Mock(return_value=response)
    monkeypatch.setattr(nldi, "_query_with_retry", query)

    assert nldi._query_nldi("https://example.test", {}) == {}
    # ``adapter`` names whose settings the retry resolves, so a ``[nldi]`` table applies
    # to these calls and no others.
    query.assert_called_once_with("https://example.test", payload={}, adapter="nldi")


def mock_request(httpx_mock, request_url, file_path):
    with open(file_path, encoding="utf-8") as text:
        httpx_mock.add_response(
            method="GET",
            url=request_url,
            text=text.read(),
            headers={"mock_header": "value"},
        )


@pytest.mark.parametrize(
    ("getter", "kwargs", "path", "fixture", "size"),
    [
        pytest.param(
            get_basin,
            {"feature_source": "WQP", "feature_id": "USGS-054279485"},
            "/WQP/USGS-054279485/basin?simplified=true&splitCatchment=false",
            "nldi_get_basin.json",
            1,
            id="basin",
        ),
        pytest.param(
            get_flowlines,
            {
                "feature_source": "WQP",
                "feature_id": "USGS-054279485",
                "navigation_mode": "UM",
            },
            "/WQP/USGS-054279485/navigation/UM/flowlines?distance=5&trimStart=false",
            "nldi_get_flowlines.json",
            2,
            id="flowlines-from-feature",
        ),
        pytest.param(
            get_flowlines,
            {"navigation_mode": "UM", "comid": 13294314, "distance": 50},
            "/comid/13294314/navigation/UM/flowlines?distance=50&trimStart=false",
            "nldi_get_flowlines_by_comid.json",
            16,
            id="flowlines-from-comid",
        ),
        pytest.param(
            get_features,
            {
                "feature_source": "WQP",
                "feature_id": "USGS-054279485",
                "data_source": "nwissite",
                "navigation_mode": "UM",
                "distance": 50,
            },
            "/WQP/USGS-054279485/navigation/UM/nwissite?distance=50",
            "nldi_get_features_by_feature_source_with_nav_mode.json",
            108,
            id="features-navigated-from-feature",
        ),
        pytest.param(
            get_features,
            {"feature_source": "WQP", "feature_id": "USGS-054279485"},
            "/WQP/USGS-054279485",
            "nldi_get_features_by_feature_source_without_nav_mode.json",
            10,
            id="features-of-feature",
        ),
        pytest.param(
            get_features,
            {
                "comid": 13294314,
                "data_source": "WQP",
                "navigation_mode": "UM",
                "distance": 5,
            },
            "/comid/13294314/navigation/UM/WQP?distance=5",
            "nldi_get_features_by_comid.json",
            405,
            id="features-navigated-from-comid",
        ),
        pytest.param(
            get_features,
            {"lat": 43.087, "long": -89.509},
            "/comid/position?coords=POINT%28-89.509%2043.087%29",
            "nldi_get_features_by_lat_long.json",
            6,
            id="features-at-point",
        ),
    ],
)
def test_getter_requests_its_url_and_returns_a_frame(
    httpx_mock, getter, kwargs, path, fixture, size
):
    """Each origin and navigation builds its URL, and the response is parsed
    into a GeoDataFrame. A request to any other URL finds no mocked response."""
    mock_request_data_sources(httpx_mock)
    mock_request(httpx_mock, f"{NLDI_API_BASE_URL}{path}", f"tests/data/{fixture}")

    gdf = getter(**kwargs)

    assert isinstance(gdf, GeoDataFrame)
    assert gdf.size == size


@pytest.mark.parametrize(
    ("getter", "extra"),
    [
        (get_features, {"data_source": "nwissite", "navigation_mode": "UM"}),
        # Refused at its default value too: a caller who passes it expects a navigation.
        (get_features, {"distance": 50}),
        (search, {"data_source": "nwissite", "navigation_mode": "UM"}),
        (search, {"distance": 50}),
        (search, {"comid": 13294314}),
        (search, {"feature_source": "WQP", "feature_id": "USGS-054279485"}),
    ],
)
def test_a_point_takes_no_other_argument(httpx_mock, getter, extra):
    """The service returns the flowline at a point and ignores the rest.

    Each argument was dropped without an error, so a caller asking for the sites
    upstream of a point received one flowline.
    """
    with pytest.raises(ValueError) as excinfo:
        getter(lat=43.087, long=-89.509, **extra)
    message = str(excinfo.value)
    for name in ("lat/long", *extra):
        assert name in message
    assert "cannot be combined" in message
    assert "in place of lat and long" in message


_NEEDS_NAVIGATION = (
    "navigation_mode is required when comid, data_source or distance is given"
)


@pytest.mark.parametrize(
    ("getter", "extra", "problem"),
    [
        (get_features, {"distance": 50}, _NEEDS_NAVIGATION),
        (search, {"distance": 50}, _NEEDS_NAVIGATION),
        (
            search,
            {"find": "basin", "navigation_mode": "UM"},
            "find='basin' and navigation_mode cannot be combined",
        ),
        (
            search,
            {"find": "basin", "data_source": "nwissite"},
            "find='basin' and data_source cannot be combined",
        ),
        (
            search,
            {"find": "basin", "distance": 50},
            "find='basin' and distance cannot be combined",
        ),
        (
            search,
            {"find": "basin", "comid": 13294314, "distance": 50},
            "find='basin', comid and distance cannot be combined",
        ),
        (
            search,
            {
                "find": "flowlines",
                "navigation_mode": "UM",
                "data_source": "nwissite",
            },
            "find='flowlines' and data_source cannot be combined",
        ),
    ],
)
def test_a_query_rejects_an_argument_it_cannot_use(httpx_mock, getter, extra, problem):
    """The service ignores these too, so the result would not be what was asked for."""
    with pytest.raises(ValueError, match=problem):
        getter(feature_source="WQP", feature_id="USGS-054279485", **extra)


@pytest.mark.parametrize("point", [{"lat": 43.087, "long": -89.509}, {"long": -89.509}])
def test_search_offers_a_point_only_with_features(point):
    """Half a point is the same conflict: completing it would only raise it next."""
    with pytest.raises(ValueError) as excinfo:
        search(find="flowlines", **point)
    message = str(excinfo.value)
    assert "find='flowlines' cannot be combined with lat/long" in message
    # The navigation_mode that find='flowlines' needs must be dropped too.
    assert "Pass find='features' with lat and long alone" in message


@pytest.mark.parametrize(
    ("getter", "kwargs", "problem"),
    [
        (get_features, {"comid": 13294314, "navigation_mode": ""}, "navigation_mode"),
        (
            get_flowlines,
            {"navigation_mode": "UM", "feature_source": "", "feature_id": "USGS-1"},
            "feature source",
        ),
    ],
)
def test_an_empty_string_is_not_a_missing_argument(httpx_mock, getter, kwargs, problem):
    """Taken as missing, it was sent as a request for ``/None/None``."""
    mock_request_data_sources(httpx_mock)
    with pytest.raises(ValueError, match=f"Invalid {problem}: ''"):
        getter(**kwargs)


@pytest.mark.parametrize(
    ("kwargs", "problem", "remedy"),
    [
        (
            {"lat": 43.087},
            "lat and long must be given together",
            "Pass both, e.g. lat=43.087, long=-89.509.",
        ),
        (
            {"comid": 13294314},
            "navigation_mode is required",
            "Pass one of 'UM', 'DM', 'UT', 'DD'.",
        ),
    ],
)
def test_get_features_rejects_ambiguous_origins(kwargs, problem, remedy):
    """Origin validation runs ahead of the request, and names the remedy.

    Both halves are asserted because the caller is usually a program: the
    problem alone states that the call is invalid, and only the remedy states
    what to send instead.
    """
    with pytest.raises(ValueError) as excinfo:
        get_features(**kwargs)
    assert problem in str(excinfo.value)
    assert remedy in str(excinfo.value)


def test_get_features_includes_stop_comid(httpx_mock):
    """The extracted request builder preserves optional navigation bounds."""
    request_url = (
        f"{NLDI_API_BASE_URL}/comid/13294314/navigation/UM/WQP"
        "?distance=5&stopComid=13294315"
    )
    mock_request_data_sources(httpx_mock)
    mock_request(httpx_mock, request_url, "tests/data/nldi_get_features_by_comid.json")

    result = get_features(
        comid=13294314,
        data_source="WQP",
        navigation_mode="UM",
        distance=5,
        stop_comid=13294315,
        as_json=True,
    )

    assert isinstance(result, dict)


@pytest.mark.parametrize(
    ("kwargs", "path", "fixture"),
    [
        pytest.param(
            {"feature_source": "WQP", "feature_id": "USGS-054279485", "find": "basin"},
            "/WQP/USGS-054279485/basin?simplified=true&splitCatchment=false",
            "nldi_get_basin.json",
            id="basin",
        ),
        pytest.param(
            {
                "feature_source": "WQP",
                "feature_id": "USGS-054279485",
                "navigation_mode": "UM",
                "find": "flowlines",
            },
            "/WQP/USGS-054279485/navigation/UM/flowlines?distance=50&trimStart=false",
            "nldi_get_flowlines.json",
            id="flowlines-from-feature",
        ),
        pytest.param(
            {
                "comid": 13294314,
                "navigation_mode": "UM",
                "find": "flowlines",
                "distance": 7,
            },
            "/comid/13294314/navigation/UM/flowlines?distance=7&trimStart=false",
            "nldi_get_flowlines_by_comid.json",
            id="flowlines-from-comid",
        ),
        pytest.param(
            {
                "feature_source": "WQP",
                "feature_id": "USGS-054279485",
                "data_source": "nwissite",
                "navigation_mode": "UM",
                "find": "features",
            },
            "/WQP/USGS-054279485/navigation/UM/nwissite?distance=50",
            "nldi_get_features_by_feature_source_with_nav_mode.json",
            id="features-navigated-from-feature",
        ),
        pytest.param(
            {
                "feature_source": "WQP",
                "feature_id": "USGS-054279485",
                "find": "features",
            },
            "/WQP/USGS-054279485",
            "nldi_get_features_by_feature_source_without_nav_mode.json",
            id="features-of-feature",
        ),
        pytest.param(
            {
                "comid": 13294314,
                "data_source": "WQP",
                "navigation_mode": "UM",
                "find": "features",
                "distance": 5,
            },
            "/comid/13294314/navigation/UM/WQP?distance=5",
            "nldi_get_features_by_comid.json",
            id="features-navigated-from-comid",
        ),
        pytest.param(
            {"lat": 43.087, "long": -89.509, "find": "features"},
            "/comid/position?coords=POINT%28-89.509%2043.087%29",
            "nldi_get_features_by_lat_long.json",
            id="features-at-point",
        ),
    ],
)
def test_search_returns_the_feature_collection_unchanged(
    httpx_mock, kwargs, path, fixture
):
    """``search`` sends its getter's request with its own default distance of
    50 km (``get_flowlines`` defaults to 5) and returns the service's JSON as
    a dict."""
    mock_request_data_sources(httpx_mock)
    mock_request(httpx_mock, f"{NLDI_API_BASE_URL}{path}", f"tests/data/{fixture}")
    with open(f"tests/data/{fixture}", encoding="utf-8") as text:
        expected = json.load(text)

    assert search(**kwargs) == expected


def test_validate_data_source_rejects_invalid_after_cache_populated(httpx_mock):
    """Once the cache is warm, invalid data sources must still raise ValueError.

    Regression: previously the validation check was nested inside the
    cache-population branch, so all calls after the first passed without validating.
    """
    mock_request_data_sources(httpx_mock)

    nldi._validate_data_source("WQP")

    with pytest.raises(ValueError, match="Invalid data source: 'not_a_real_source'"):
        nldi._validate_data_source("not_a_real_source")


# --- regression tests for nldi cleanup batch ---


def test_search_flowlines_without_navigation_mode_raises_value_error():
    """Regression: previously raised AttributeError on None.upper()."""
    with pytest.raises(ValueError, match="navigation_mode is required"):
        search(comid=13294314, find="flowlines")


@pytest.mark.parametrize(
    ("kwargs", "problem"),
    [
        ({}, "feature_source is required for find='basin'"),
        (
            {"feature_source": "WQP"},
            "feature_source and feature_id must be given together",
        ),
        ({"feature_id": "USGS-01031500"}, "must be given together"),
    ],
)
def test_search_for_basin_names_the_missing_half(kwargs, problem):
    """An incomplete basin origin says which argument to add, and shows one.

    Covers both ways the pair can be incomplete (neither supplied, and one
    of the two) because a caller that has to guess which case applies cannot
    correct the call from the message alone.
    """
    with pytest.raises(ValueError) as excinfo:
        search(find="basin", **kwargs)
    message = str(excinfo.value)
    assert problem in message
    assert "feature_source='WQP', feature_id='USGS-01031500'" in message


@pytest.mark.parametrize(
    ("half", "supplied"),
    [
        ("feature_id", {"feature_source": None, "feature_id": "USGS-01031500"}),
        ("feature_source", {"feature_source": "WQP", "feature_id": None}),
    ],
)
def test_half_a_feature_pair_beside_a_comid_is_reported_as_a_conflict(half, supplied):
    """Completing the pair would only raise the origin conflict next."""
    with pytest.raises(ValueError) as excinfo:
        _validate_feature_source_comid(comid=13294314, **supplied)
    message = str(excinfo.value)
    assert f"comid and {half} cannot be combined" in message
    assert "Pass both" not in message


def test_validate_navigation_mode_normalizes_lowercase():
    """Regression: lowercase values used to validate but be sent unchanged."""
    assert _validate_navigation_mode("um") == "UM"


def test_query_nldi_non_200_raises_typed_error(httpx_mock):
    """A non-200 NLDI response raises a typed ``DataRetrievalError`` (here a
    429 → ``RateLimited``, raised by the shared ``query`` path)."""
    from dataretrieval.exceptions import RateLimited

    httpx_mock.add_response(
        method="GET",
        url=f"{NLDI_API_BASE_URL}/WQP/USGS-MISSING/basin"
        "?simplified=true&splitCatchment=false",
        status_code=429,
    )
    mock_request_data_sources(httpx_mock)
    with pytest.raises(RateLimited, match="429"):
        nldi.get_basin(feature_source="WQP", feature_id="USGS-MISSING")


def test_validate_data_source_rejects_malformed_catalog(httpx_mock, monkeypatch):
    """``_validate_data_source`` should raise ``ValueError`` with an informative message
    if the NLDI base URL returns a non-list shape (or a list whose entries have no
    ``source`` keys), instead of raising ``TypeError: string indices must be integers``.
    """
    monkeypatch.setattr(nldi, "_AVAILABLE_DATA_SOURCES", None)
    httpx_mock.add_response(
        method="GET",
        url=f"{NLDI_API_BASE_URL}/",
        json={"error": "upstream maintenance"},
    )
    with pytest.raises(ValueError, match="unexpected shape"):
        nldi._validate_data_source("WQP")


def test_a_configured_base_url_redirects_every_nldi_request(httpx_mock):
    """The block redirects the catalog probe and the query alike.

    NLDI validates a feature source against a catalog it fetches itself, so a redirect
    that applied only to the getter's own URL would leave the library querying the real
    service whether the mirror's sources exist, and the mirror exists because the
    caller cannot or should not contact the service. Both mocks are on the mirror, so a
    request to any other host fails this.
    """
    mirror = "https://mirror.example/nldi"
    httpx_mock.add_response(
        method="GET", url=f"{mirror}/", json=[{"source": "WQP"}, {"source": "comid"}]
    )
    with open("tests/data/nldi_get_basin.json", encoding="utf-8") as body:
        httpx_mock.add_response(
            method="GET",
            url=(
                f"{mirror}/WQP/USGS-054279485/basin"
                "?simplified=true&splitCatchment=false"
            ),
            text=body.read(),
        )

    with dataretrieval.configure(nldi.NldiConfiguration(base_url=mirror)):
        gdf = get_basin(feature_source="WQP", feature_id="USGS-054279485")

    assert isinstance(gdf, GeoDataFrame)
    assert {str(r.url).startswith(mirror) for r in httpx_mock.get_requests()} == {True}


@pytest.mark.parametrize(
    "kwargs",
    [
        {"comid": 13294314, "navigation_mode": "UM"},
        {
            "feature_source": "WQP",
            "feature_id": "USGS-054279485",
            "navigation_mode": "UM",
        },
    ],
)
def test_navigation_without_a_data_source_says_what_to_add(kwargs, monkeypatch):
    """A navigation needs the source naming which features to return.

    Without this the missing source was interpolated into the path as the literal string
    'None'; the service returned 200 with an empty FeatureCollection, and the caller
    received an empty GeoDataFrame indistinguishable from a navigation with no features.
    """
    # Seed the catalog: the feature_source case validates it before failing, and the
    # autouse fixture clears it, so an unseeded run would make a network request for a
    # failure that is local.
    monkeypatch.setattr(nldi, "_AVAILABLE_DATA_SOURCES", ["WQP", "nwissite"])
    with pytest.raises(ValueError) as excinfo:
        get_features(**kwargs)
    message = str(excinfo.value)
    assert "data_source is required" in message
    assert "data_source='nwissite'" in message


def test_a_bad_navigation_mode_is_reported_before_the_missing_data_source():
    """Both arguments are invalid; the mode is the one the caller typed.

    Requiring ``data_source`` ahead of validating the mode would respond to a mistyped
    ``navigation_mode`` with a message about a different argument, so the caller fixes
    that, re-runs, and only then sees the typo.
    """
    with pytest.raises(ValueError) as excinfo:
        get_features(comid=13294314, navigation_mode="XX")
    assert "Invalid navigation_mode" in str(excinfo.value)


def test_get_features_by_data_source_returns_the_whole_catalog(httpx_mock):
    """The one getter that takes no origin: every feature of a source."""
    mock_request_data_sources(httpx_mock)
    mock_request(
        httpx_mock,
        f"{NLDI_API_BASE_URL}/WQP",
        "tests/data/nldi_get_features_by_comid.json",
    )

    gdf = get_features_by_data_source("WQP")

    assert isinstance(gdf, GeoDataFrame)
    assert not gdf.empty


def test_get_features_by_data_source_validates_the_source(httpx_mock):
    mock_request_data_sources(httpx_mock)
    with pytest.raises(ValueError, match="Invalid data source"):
        get_features_by_data_source("not_a_real_source")


def test_a_200_with_a_non_json_body_becomes_an_empty_frame(httpx_mock):
    """NLDI returns 200 with an empty body for some queries, and that is not an
    error condition, because a feature with nothing upstream is a valid result.

    This is the one place the package returns an empty frame rather than raising on a
    malformed response. Pinned because it is deliberate: the suppression reads as an
    oversight and could be 'fixed' into a raise, which would make a legitimate empty
    navigation raise.
    """
    mock_request_data_sources(httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{NLDI_API_BASE_URL}/WQP",
        text="",
        headers={"Content-Type": "text/plain"},
    )

    gdf = get_features_by_data_source("WQP")

    assert isinstance(gdf, GeoDataFrame)
    assert gdf.empty
    assert gdf.crs is not None  # the CRS is kept on the empty path


def test_get_flowlines_forwards_stop_comid(httpx_mock):
    """``stop_comid`` bounds a navigation and must be included in the query string."""
    request_url = (
        f"{NLDI_API_BASE_URL}/comid/13294314/navigation/UM/flowlines"
        "?distance=50&trimStart=false&stopComid=13294312"
    )
    mock_request_data_sources(httpx_mock)
    mock_request(httpx_mock, request_url, "tests/data/nldi_get_flowlines_by_comid.json")

    gdf = get_flowlines(
        navigation_mode="UM", comid=13294314, distance=50, stop_comid=13294312
    )

    assert isinstance(gdf, GeoDataFrame)
    sent = httpx_mock.get_requests()[-1].url
    assert "stopComid=13294312" in str(sent)


def test_search_rejects_a_basin_lookup_by_comid():
    """A basin is looked up by feature, not by flowline; the message must
    offer both remedies."""
    with pytest.raises(ValueError) as excinfo:
        search(find="basin", comid=13294314)
    message = str(excinfo.value)
    assert "find='basin' and comid cannot be combined" in message
    assert "feature_source" in message
    assert "find='flowlines'" in message
