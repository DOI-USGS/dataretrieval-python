import copy
import datetime
import functools
import json
import re
import warnings
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import numpy as np
import pandas as pd
import pytest
from pandas import DataFrame

import dataretrieval
from dataretrieval import configuration
from dataretrieval.ogc.policy import OgcDialect
from dataretrieval.ogc.requests import (
    _check_monitoring_location_id,
    _normalize_str_iterable,
)
from dataretrieval.ogc.requests import (
    _construct_api_requests as _construct_api_requests_explicit,
)
from dataretrieval.ogc.requests import (
    _construct_cql_request as _construct_cql_request_explicit,
)
from dataretrieval.waterdata import (
    WaterdataConfiguration,
    get_channel,
    get_combined_metadata,
    get_continuous,
    get_cql,
    get_daily,
    get_field_measurements,
    get_field_measurements_metadata,
    get_latest_continuous,
    get_latest_daily,
    get_monitoring_locations,
    get_peaks,
    get_reference_table,
    get_samples,
    get_samples_summary,
    get_stats_date_range,
    get_stats_por,
    get_time_series_metadata,
    get_time_series_methods,
    get_time_series_revisions,
)
from dataretrieval.waterdata.types import _check_profiles
from dataretrieval.waterdata.utils import (
    OGC_API_URL,
    WATERDATA_DIALECT,
    _get_args,
)

_OGC_BASE = "https://api.waterdata.usgs.gov/ogcapi/v1"
#: The version the deprecated time-series-metadata filters are served from.
#: Written out independently of ``_OGC_BASE``, so that it still names
#: v0 once the default changes.
_V0_OGC_BASE = "https://api.waterdata.usgs.gov/ogcapi/v0"
_STATS_BASE = "https://api.waterdata.usgs.gov/statistics/v0"

#: Two real features per collection, captured from the live collection and trimmed.
#: Property names, nesting, and value types (including the numeric-looking
#: strings the API sends) are verbatim; only the row count is reduced.
#: Regenerate a collection by re-querying it with ``limit=2`` and replacing that
#: key; the getters' behavior depends only on the shape.
_OGC_FIXTURES = json.loads(
    (Path(__file__).parent / "data" / "waterdata_ogc_fixtures.json").read_text()
)
# Real features from USGS-05435943, one per sublocation; the site in
# ``_OGC_FIXTURES`` records none.
_SUBLOCATION_FIXTURES = json.loads(
    (Path(__file__).parent / "data" / "waterdata_sublocation_fixtures.json").read_text()
)


# The direct request-construction unit tests below bypass ``get_ogc_data``,
# which is what normally binds the Water Data base URL and dialect (the OGC
# package names no collection of its own). Bind them here the same way the
# engine does (explicitly, via ``functools.partial``) so the tests exercise
# the real Water Data behavior (monitoring-locations -> POST/CQL2; daily ->
# date-only time args).
_construct_api_requests = functools.partial(
    _construct_api_requests_explicit, base_url=OGC_API_URL, dialect=WATERDATA_DIALECT
)
_construct_cql_request = functools.partial(
    _construct_cql_request_explicit, base_url=OGC_API_URL
)


def mock_request(httpx_mock, request_url, file_path):
    """Mock request code"""
    with open(file_path, encoding="utf-8") as text:
        httpx_mock.add_response(
            method="GET",
            url=request_url,
            text=text.read(),
            headers={"mock_header": "value"},
        )


def test_mock_get_samples(httpx_mock):
    """Tests USGS Samples query"""
    request_url = (
        "https://api.waterdata.usgs.gov/samples-data/results/fullphyschem?"
        "activityMediaName=Water&activityStartDateLower=2020-01-01"
        "&activityStartDateUpper=2024-12-31&monitoringLocationIdentifier=USGS-05406500&mimeType=text%2Fcsv"
    )
    response_file_path = "tests/data/samples_results.txt"
    mock_request(httpx_mock, request_url, response_file_path)
    df, md = get_samples(
        service="results",
        profile="fullphyschem",
        activity_media_name="Water",
        activity_start_date_lower="2020-01-01",
        activity_start_date_upper="2024-12-31",
        monitoring_location_id="USGS-05406500",
    )
    assert type(df) is DataFrame
    # 181 source columns + 6 derived <prefix>DateTime columns
    assert df.shape == (79, 187)
    assert md.url == request_url
    assert isinstance(md.query_time, datetime.timedelta)
    assert md.header.get("mock_header") == "value"
    assert md.comment is None
    assert df["Activity_StartDateTime"].notna().any()
    # Recorded response codes keep their leading zeros: pcode 00061.
    assert "00061" in set(df["USGSpcode"])
    assert set(df["Location_HUCEightDigitCode"].dropna()) == {"07070005"}
    assert set(df["Location_HUCTwelveDigitCode"].dropna()) == {"070700050502"}


def test_mock_get_samples_summary(httpx_mock):
    """Tests USGS Samples summary query"""
    request_url = (
        "https://api.waterdata.usgs.gov/samples-data/summary/USGS-04183500"
        "?mimeType=text%2Fcsv"
    )
    response_file_path = "tests/data/samples_summary.txt"
    mock_request(httpx_mock, request_url, response_file_path)
    df, md = get_samples_summary(monitoring_location_id="USGS-04183500")
    assert type(df) is DataFrame
    expected_columns = {
        "monitoringLocationIdentifier",
        "characteristicGroup",
        "characteristic",
        "characteristicUserSupplied",
        "resultCount",
        "activityCount",
        "firstActivity",
        "mostRecentActivity",
    }
    assert expected_columns.issubset(df.columns)
    assert (df["monitoringLocationIdentifier"] == "USGS-04183500").all()
    assert md.url == request_url
    assert isinstance(md.query_time, datetime.timedelta)
    assert md.header.get("mock_header") == "value"
    assert md.comment is None


_SAMPLES_CODE_CSV = (
    "USGSpcode,Location_HUCEightDigitCode,stateFips,countyFips,"
    "MonitoringLocationIdentifier,OrganizationIdentifier,"
    "ResultMeasureValue,resultCount,AlternateLocation_IdentifierCount,"
    "Activity_StartDate,Activity_StartTime,Activity_StartTimeZone\n"
    "00060,07090002,01,003,00123,00007,1.5,2,2,2025-02-02,13:00:00,UTC\n"
    "00065,07090003,02,005,00456,00008,,0,0,2025-01-01,09:00:00,UTC\n"
)


def _mock_samples_code_csv(httpx_mock, endpoint):
    """Serve the two-row code fixture from one Samples endpoint; return its URL."""
    request_url = "https://api.waterdata.usgs.gov/samples-data/" + endpoint
    httpx_mock.add_response(
        method="GET",
        url=request_url,
        headers={"mock_header": "value"},
        text=_SAMPLES_CODE_CSV,
    )
    return request_url


def test_get_samples_preserves_identifiers(httpx_mock):
    """Codes keep their zeros, values stay numeric, rows sort by the derived time."""
    request_url = _mock_samples_code_csv(
        httpx_mock,
        "results/fullphyschem?monitoringLocationIdentifier=USGS-00123&mimeType=text%2Fcsv",
    )

    df, md = get_samples(monitoring_location_id="USGS-00123")

    # get_samples sorts by the derived Activity_StartDateTime, so the January row
    # (second in the response) comes first.
    assert isinstance(df, DataFrame)
    assert df["USGSpcode"].tolist() == ["00065", "00060"]
    assert df["Location_HUCEightDigitCode"].tolist() == ["07090003", "07090002"]
    assert df["stateFips"].tolist() == ["02", "01"]
    assert df["countyFips"].tolist() == ["005", "003"]
    assert df["MonitoringLocationIdentifier"].tolist() == ["00456", "00123"]
    assert df["OrganizationIdentifier"].tolist() == ["00008", "00007"]
    assert pd.api.types.is_numeric_dtype(df["ResultMeasureValue"])
    assert pd.isna(df["ResultMeasureValue"].iloc[0])
    assert df["ResultMeasureValue"].iloc[1] == 1.5
    assert df["resultCount"].tolist() == [0, 2]
    # Despite its name this field is a count.
    assert pd.api.types.is_numeric_dtype(df["AlternateLocation_IdentifierCount"])
    assert df["AlternateLocation_IdentifierCount"].tolist() == [0, 2]
    # The original triplet columns remain alongside the derived UTC column.
    assert df["Activity_StartDate"].tolist() == ["2025-01-01", "2025-02-02"]
    assert df["Activity_StartTime"].tolist() == ["09:00:00", "13:00:00"]
    assert df["Activity_StartTimeZone"].tolist() == ["UTC", "UTC"]
    assert df["Activity_StartDateTime"].tolist() == [
        pd.Timestamp("2025-01-01T09:00:00Z"),
        pd.Timestamp("2025-02-02T13:00:00Z"),
    ]
    assert md.url == request_url
    assert isinstance(md.query_time, datetime.timedelta)
    assert md.header.get("mock_header") == "value"
    assert md.comment is None


def test_get_samples_summary_preserves_identifiers(httpx_mock):
    """The summary path shares the parse: codes as text, counts numeric, rows in
    the order sent."""
    request_url = _mock_samples_code_csv(
        httpx_mock, "summary/USGS-00123?mimeType=text%2Fcsv"
    )

    df, md = get_samples_summary(monitoring_location_id="USGS-00123")

    assert isinstance(df, DataFrame)
    assert df["USGSpcode"].tolist() == ["00060", "00065"]
    assert df["Location_HUCEightDigitCode"].tolist() == ["07090002", "07090003"]
    assert df["stateFips"].tolist() == ["01", "02"]
    assert df["countyFips"].tolist() == ["003", "005"]
    assert df["MonitoringLocationIdentifier"].tolist() == ["00123", "00456"]
    assert df["OrganizationIdentifier"].tolist() == ["00007", "00008"]
    assert pd.api.types.is_numeric_dtype(df["ResultMeasureValue"])
    assert df["ResultMeasureValue"].iloc[0] == 1.5
    assert pd.isna(df["ResultMeasureValue"].iloc[1])
    assert df["resultCount"].tolist() == [2, 0]
    assert pd.api.types.is_numeric_dtype(df["AlternateLocation_IdentifierCount"])
    assert df["AlternateLocation_IdentifierCount"].tolist() == [2, 0]
    # The summary getter adds no derived column and does not reorder rows.
    assert "Activity_StartDateTime" not in df
    assert df["Activity_StartDate"].tolist() == ["2025-02-02", "2025-01-01"]
    assert md.url == request_url
    assert isinstance(md.query_time, datetime.timedelta)
    assert md.header.get("mock_header") == "value"
    assert md.comment is None


def test_get_samples_summary_rejects_list():
    """The summary endpoint accepts only one site; a list must raise TypeError."""
    with pytest.raises(TypeError, match="exactly one monitoring location"):
        get_samples_summary(monitoring_location_id=["USGS-04183500"])


def test_get_samples_raises_typed_error_on_429(httpx_mock):
    """Non-200 from the Samples endpoint now raises the module's typed error
    (RateLimited on 429), consistent with the OGC/stats path. It used to raise
    a bare httpx2.HTTPStatusError."""
    from dataretrieval.exceptions import RateLimited

    httpx_mock.add_response(status_code=429, headers={"Retry-After": "30"})
    with pytest.raises(RateLimited):
        get_samples(
            service="results",
            profile="fullphyschem",
            monitoring_location_id="USGS-05406500",
        )


def test_get_samples_summary_raises_typed_error_on_5xx(httpx_mock):
    """A 5xx from the Samples summary endpoint raises ServiceUnavailable."""
    from dataretrieval.exceptions import ServiceUnavailable

    httpx_mock.add_response(status_code=503)
    with pytest.raises(ServiceUnavailable):
        get_samples_summary(monitoring_location_id="USGS-04183500")


def test_get_samples_legacy_camelcase_kwargs_warn(httpx_mock):
    """Legacy camelCase kwargs still work but emit a DeprecationWarning that
    names the new snake_case parameter, and produce the same request URL as
    the snake_case call."""
    request_url = (
        "https://api.waterdata.usgs.gov/samples-data/results/fullphyschem?"
        "activityMediaName=Water&activityStartDateLower=2020-01-01"
        "&activityStartDateUpper=2024-12-31&monitoringLocationIdentifier=USGS-05406500&mimeType=text%2Fcsv"
    )
    response_file_path = "tests/data/samples_results.txt"
    mock_request(httpx_mock, request_url, response_file_path)
    with pytest.warns(DeprecationWarning, match="monitoring_location_id"):
        df, md = get_samples(
            service="results",
            profile="fullphyschem",
            activityMediaName="Water",
            activityStartDateLower="2020-01-01",
            activityStartDateUpper="2024-12-31",
            monitoringLocationIdentifier="USGS-05406500",
        )
    assert type(df) is DataFrame
    # The deprecated names map to the same camelCase query parameters: same URL.
    assert md.url == request_url


def test_get_samples_summary_legacy_camelcase_kwarg_warns(httpx_mock):
    """The deprecated ``monitoringLocationIdentifier`` keyword still works for
    the summary endpoint and warns, naming the new snake_case parameter."""
    request_url = (
        "https://api.waterdata.usgs.gov/samples-data/summary/USGS-04183500"
        "?mimeType=text%2Fcsv"
    )
    response_file_path = "tests/data/samples_summary.txt"
    mock_request(httpx_mock, request_url, response_file_path)
    with pytest.warns(DeprecationWarning, match="monitoring_location_id"):
        df, md = get_samples_summary(monitoringLocationIdentifier="USGS-04183500")
    assert type(df) is DataFrame
    assert md.url == request_url


def test_get_samples_rejects_both_legacy_and_new_kwarg():
    """Passing both the deprecated camelCase name and its snake_case
    replacement is ambiguous and must raise TypeError."""
    with pytest.raises(TypeError, match="monitoring_location_id"):
        get_samples(
            monitoringLocationIdentifier="USGS-05406500",
            monitoring_location_id="USGS-05406500",
        )


def test_accept_legacy_kwargs_passthrough_no_warning(recwarn):
    """Using only the new names emits no DeprecationWarning."""
    from dataretrieval.waterdata.utils import _accept_legacy_kwargs

    @_accept_legacy_kwargs({"oldName": "new_name"})
    def f(new_name=None):
        return new_name

    assert f(new_name="x") == "x"
    assert not [w for w in recwarn.list if w.category is DeprecationWarning]


def test_every_legacy_camelcase_samples_kwarg_is_backward_compatible():
    """Every deprecated camelCase ``get_samples`` parameter stays backward
    compatible: it is still accepted, is renamed to its snake_case replacement
    with a ``DeprecationWarning``, and resolves to the same Samples-API
    query parameter it always did, so existing camelCase call sites keep
    producing identical requests after the rename. Covers the whole mapping, so
    a future param renamed without a legacy alias fails here."""
    from dataretrieval.waterdata.api import (
        _SAMPLES_LEGACY_KWARGS,
        _SAMPLES_PARAM_TO_API,
    )
    from dataretrieval.waterdata.utils import _accept_legacy_kwargs

    assert _SAMPLES_LEGACY_KWARGS, "expected a non-empty legacy-kwarg mapping"

    received = {}

    @_accept_legacy_kwargs(_SAMPLES_LEGACY_KWARGS)
    def spy(**kwargs):
        received.clear()
        received.update(kwargs)

    for old_camel, new_snake in _SAMPLES_LEGACY_KWARGS.items():
        # The deprecated camelCase name is accepted, warns, and is translated to
        # the snake_case parameter the function now expects ...
        with pytest.warns(DeprecationWarning, match=new_snake):
            spy(**{old_camel: "sentinel"})
        assert received == {new_snake: "sentinel"}, (
            f"legacy {old_camel!r} did not map to {new_snake!r}"
        )
        # ... and that snake_case parameter resolves back to the same camelCase
        # query parameter name, so the request is byte-identical to the pre-rename
        # behavior.
        assert _SAMPLES_PARAM_TO_API[new_snake] == old_camel


def test_legacy_camelcase_kwargs_return_identical_to_snake_case(httpx_mock):
    """End-to-end: a legacy camelCase ``get_samples`` call returns results
    byte-identical to the equivalent snake_case call (same request URL and same
    DataFrame) for every renamed parameter at once. The camelCase shim changes nothing
    for the caller but the parameter names."""
    import warnings

    from dataretrieval.waterdata.api import _SAMPLES_LEGACY_KWARGS

    def value_for(snake):
        if snake == "monitoring_location_id":
            return "USGS-01646500"  # must satisfy the AGENCY-ID format check
        if snake in {
            "point_location_latitude",
            "point_location_longitude",
            "point_location_within_miles",
        }:
            return 42.5
        if snake == "bbox":
            return [-90.0, 30.0, -89.0, 31.0]
        return "x"

    with open("tests/data/samples_results.txt", encoding="utf-8") as fh:
        body = fh.read()
    # one mocked response per call; match any URL so both requests are captured.
    httpx_mock.add_response(text=body, headers={"mock_header": "v"})
    httpx_mock.add_response(text=body, headers={"mock_header": "v"})

    new_kwargs = {snake: value_for(snake) for snake in _SAMPLES_LEGACY_KWARGS.values()}
    legacy_kwargs = {
        camel: value_for(snake) for camel, snake in _SAMPLES_LEGACY_KWARGS.items()
    }

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        df_legacy, md_legacy = get_samples(
            service="results", profile="fullphyschem", **legacy_kwargs
        )
    df_new, md_new = get_samples(
        service="results", profile="fullphyschem", **new_kwargs
    )

    legacy_req, new_req = httpx_mock.get_requests()
    assert str(legacy_req.url) == str(new_req.url)
    assert md_legacy.url == md_new.url
    assert df_legacy.equals(df_new)


def test_check_profiles():
    """Tests that ``ValueError`` is raised for invalid profiles."""
    with pytest.raises(ValueError):
        _check_profiles(service="foo", profile="bar")
    with pytest.raises(ValueError):
        _check_profiles(service="results", profile="foo")


def test_construct_api_requests_multivalue_post():
    """Multi-value params are CQL2 ``in`` predicates in a POST body, on every
    collection: the API reads a comma-joined GET value as one value for most
    parameters and returns no rows."""
    req = _construct_api_requests(
        "daily",
        monitoring_location_id=["USGS-05427718", "USGS-05427719"],
        parameter_code=["00060", "00065"],
        statistic_id="00003",
    )
    assert req.method == "POST"
    assert _cql2_in(req) == {
        "monitoring_location_id": ["USGS-05427718", "USGS-05427719"],
        "parameter_code": ["00060", "00065"],
    }
    assert "statistic_id=00003" in str(req.url)


def test_construct_api_requests_omits_empty_list():
    """An empty list value is omitted from the URL because the server reads a
    filterless ``&parameter_code=`` as 'match empty'."""
    req = _construct_api_requests(
        "daily", monitoring_location_id="USGS-05427718", parameter_code=[]
    )
    assert "parameter_code" not in str(req.url)
    assert "monitoring_location_id=USGS-05427718" in str(req.url)


def test_construct_api_requests_monitoring_locations_post():
    """monitoring-locations uses POST+CQL2 for multi-value params (API limitation)."""
    req = _construct_api_requests(
        "monitoring-locations",
        hydrologic_unit_code=["010802050102", "010802050103"],
    )
    assert req.method == "POST"
    assert req.headers["Content-Type"] == "application/query-cql-json"

    # Body is serialized compactly (compact separators, no whitespace): the
    # body counts against the server's ~8 KB request-size cap and the
    # chunk planner's byte budget, so pretty-printing would needlessly
    # halve how many ids fit per chunk and double the chunk count.
    raw = req.content.decode()
    assert "\n" not in raw and ", " not in raw and ": " not in raw

    body = json.loads(req.content)
    # Top-level shape: AND over a list of per-param predicates.
    assert body["op"] == "and"
    assert isinstance(body["args"], list) and len(body["args"]) == 1

    # The single predicate is an IN over hydrologic_unit_code with both values.
    predicate = body["args"][0]
    assert predicate["op"] == "in"
    assert predicate["args"][0] == {"property": "hydrologic_unit_code"}
    assert predicate["args"][1] == ["010802050102", "010802050103"]


def test_construct_cql_request_post_verbatim_body():
    """get_cql's request builder POSTs the CQL2 body verbatim with the
    right content-type, and puts the OGC query parameters on the URL."""
    body = json.dumps(
        {"op": "like", "args": [{"property": "hydrologic_unit_code"}, "02070010%"]},
        separators=(",", ":"),
    )
    req = _construct_cql_request(
        "daily",
        body,
        properties=["id", "value"],
        bbox=[-90.0, 40.0, -89.0, 41.0],
        limit=10,
        skip_geometry=True,
    )
    assert req.method == "POST"
    assert req.headers["Content-Type"] == "application/query-cql-json"
    assert str(req.url).startswith(
        "https://api.waterdata.usgs.gov/ogcapi/v1/collections/daily/items"
    )
    # The body is sent through unchanged.
    assert req.content.decode() == body
    url = str(req.url)
    assert "skipGeometry=true" in url
    assert "limit=10" in url
    assert "bbox=-90.0%2C40.0%2C-89.0%2C41.0" in url
    assert "properties=id%2Cvalue" in url


def test_construct_cql_request_skip_geometry_none_omits_param():
    """skip_geometry=None leaves skipGeometry unset (server default), so it never
    appears in the URL, matching get_cql's default.
    """
    req = _construct_cql_request("daily", "{}")
    assert "skipGeometry" not in str(req.url)


def test_get_cql_service_keyword_is_deprecated_but_works():
    """``service=`` still resolves to ``collection`` for one deprecation window.

    ``service`` was the published name, and OGC API - Features calls the
    value a collection (the ``collectionId`` in ``/collections/{id}``).
    The rename must not change behavior for callers using the old name.
    """
    with pytest.warns(DeprecationWarning, match="use 'collection'"):
        with pytest.raises(ValueError, match="Invalid collection"):
            get_cql(service="not-a-collection", cql="a=1")

    # The new name emits nothing.
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        with pytest.raises(ValueError, match="Invalid collection"):
            get_cql(collection="not-a-collection", cql="a=1")

    # Passing both names is ambiguous and rejected, which the hand-written shim this
    # replaced did not do. That shim dropped ``service`` without a warning.
    with pytest.raises(TypeError, match="received both"):
        get_cql(service="daily", collection="daily", cql="a=1")


def test_get_cql_unknown_service_raises():
    """An unknown collection is rejected before any network call."""
    with pytest.raises(ValueError, match="Invalid collection"):
        get_cql("not-a-collection", {"op": "isNull", "args": [{"property": "x"}]})


def test_waterdata_services_literal_matches_output_id_map():
    """The WATERDATA_SERVICES Literal and _OUTPUT_ID_BY_COLLECTION must enumerate
    the same collections: get_cql validates against the dict while the Literal
    types the public signature, so drift would let one accept a collection the other
    rejects."""
    from typing import get_args

    from dataretrieval.waterdata.types import WATERDATA_SERVICES
    from dataretrieval.waterdata.utils import _OUTPUT_ID_BY_COLLECTION

    assert set(get_args(WATERDATA_SERVICES)) == set(_OUTPUT_ID_BY_COLLECTION)


def test_nonspatial_collections_are_known_collections():
    """``get_ogc_data`` reads ``_NONSPATIAL_COLLECTIONS`` only for a collection
    in ``_OUTPUT_ID_BY_COLLECTION``, so a name outside it, such as a misspelling,
    would be ignored and the collection treated as spatial."""
    from dataretrieval.waterdata.utils import (
        _NONSPATIAL_COLLECTIONS,
        _OUTPUT_ID_BY_COLLECTION,
    )

    assert _NONSPATIAL_COLLECTIONS.issubset(_OUTPUT_ID_BY_COLLECTION)


def test_construct_api_requests_single_value_stays_get():
    """A length-1 list (or scalar) appears in the URL as a plain value,
    so existing single-site callers see no change."""
    req = _construct_api_requests(
        "daily",
        monitoring_location_id="USGS-05427718",
        parameter_code="00060",
    )
    assert req.method == "GET"
    assert "monitoring_location_id=USGS-05427718" in str(req.url)
    assert "%2C" not in str(req.url)  # no comma-encoded multi-value


def test_construct_api_requests_folds_lists_into_a_text_filter():
    """With a CQL-text ``filter``, the API ignores a POST body, so the lists are
    added to the filter as ``IN`` clauses and sent by GET; each value is quoted,
    since every queryable is typed as a string."""
    req = _construct_api_requests(
        "daily",
        monitoring_location_id=["USGS-05427718", "USGS-0542'8500"],
        water_year=[2020, 2021],
        filter="time >= '2024-03-01' OR time < '2023-01-01'",
    )
    assert req.method == "GET"
    assert req.content == b""
    assert parse_qs(urlsplit(str(req.url)).query)["filter"] == [
        "monitoring_location_id IN ('USGS-05427718', \"USGS-0542'8500\") "
        "AND water_year IN ('2020', '2021') "
        "AND (time >= '2024-03-01' OR time < '2023-01-01')"
    ]


def test_construct_api_requests_rejects_a_folded_value_with_both_quotes():
    """A value with both ``'`` and ``"`` has no CQL-text literal the API reads."""
    with pytest.raises(ValueError, match="contains both .* Remove filter="):
        _construct_api_requests(
            "daily", site_type_code=["ST", "a'b\"c"], filter="x = '1'"
        )


@pytest.mark.parametrize("blank", ["", "  "])
def test_blank_filter_is_not_sent(httpx_mock, blank):
    """The API responds to ``filter=`` with HTTP 400, though it constrains nothing."""
    _mock_items(httpx_mock, "daily")

    get_daily(
        approval_status=["Approved", "Provisional"],
        filter=blank,
        filter_lang="cql-json",
    )

    sent = _sent(httpx_mock, "daily")[0]
    assert "filter" not in sent and "filter-lang" not in sent
    req = _items_requests(httpx_mock, "daily")[0]
    assert _cql2_in(req) == {"approval_status": ["Approved", "Provisional"]}


def test_construct_api_requests_comma_joins_without_lists_as_cql2():
    """An API whose dialect does not set ``lists_as_cql2`` (NGWMN, and the
    default) gets comma-joined GET values."""
    req = _construct_api_requests_explicit(
        "things",
        base_url=OGC_API_URL,
        dialect=OgcDialect(),
        monitoring_location_id=["USGS-A", "USGS-B"],
        filter="x = '1'",
    )
    assert req.method == "GET"
    assert "monitoring_location_id=USGS-A%2CUSGS-B" in str(req.url)


def test_construct_api_requests_sends_a_cql2_json_filter_as_the_body():
    """A ``filter_lang="cql-json"`` filter is the POST body, ANDed with any
    list predicates: both APIs respond to one in the URL with HTTP 400."""
    time_filter = {"op": ">=", "args": [{"property": "time"}, "2024-03-01"]}
    alone = _construct_api_requests(
        "daily",
        monitoring_location_id="USGS-05427718",
        filter=json.dumps(time_filter),
        filter_lang="cql-json",
    )
    assert alone.method == "POST"
    assert json.loads(alone.content) == time_filter
    assert "filter" not in parse_qs(urlsplit(str(alone.url)).query)

    with_list = _construct_api_requests(
        "daily",
        monitoring_location_id=["USGS-05427718", "USGS-05428500"],
        filter=json.dumps(time_filter),
        filter_lang="cql-json",
    )
    assert json.loads(with_list.content)["args"][-1] == time_filter
    assert _cql2_in(with_list) == {
        "monitoring_location_id": ["USGS-05427718", "USGS-05428500"]
    }


def test_construct_api_requests_keeps_comma_lists_beside_a_json_filter():
    """Without ``lists_as_cql2`` (NGWMN), lists stay comma-joined URL values
    beside the JSON filter body."""
    req = _construct_api_requests_explicit(
        "things",
        base_url=OGC_API_URL,
        dialect=OgcDialect(),
        monitoring_location_id=["USGS-A", "USGS-B"],
        filter='{"op": "=", "args": [{"property": "x"}, "1"]}',
        filter_lang="cql-json",
    )
    assert req.method == "POST"
    assert json.loads(req.content) == {"op": "=", "args": [{"property": "x"}, "1"]}
    assert "monitoring_location_id=USGS-A%2CUSGS-B" in str(req.url)


@pytest.mark.parametrize("bad", ["time >= '2024-03-01'", "[1, 2]"])
def test_construct_api_requests_rejects_a_json_filter_that_is_not_an_object(bad):
    with pytest.raises(ValueError, match="^filter is not a CQL2 JSON object"):
        _construct_api_requests("daily", filter=bad, filter_lang="cql-json")


def test_construct_api_requests_numeric_list_is_a_cql2_predicate():
    """Numeric-list params (e.g. ``water_year=[2020, 2021]`` on get_peaks) go in
    the CQL2 body with their values as given."""
    req = _construct_api_requests(
        "peaks",
        monitoring_location_id="USGS-05427718",
        water_year=[2020, 2021],
    )
    assert req.method == "POST"
    assert _cql2_in(req) == {"water_year": [2020, 2021]}


def test_get_args_materializes_numpy_and_series_numeric_params():
    """Regression: numeric (_NO_NORMALIZE_PARAMS) params given as a numpy array
    or pandas Series must be materialized to a list of native Python scalars so
    they stay JSON-serializable in the CQL2 body; previously the
    array/Series repr leaked into the query string."""
    for value in (np.array([2020, 2021]), pd.Series([2020, 2021])):
        args = _get_args({"water_year": value})
        assert args["water_year"] == [2020, 2021]
        # native Python ints (JSON-serializable, no np reprs)
        assert [type(x) for x in args["water_year"]] == [int, int]
        req = _construct_api_requests("peaks", **args)
        assert _cql2_in(req) == {"water_year": [2020, 2021]}

    # float coordinate arrays (e.g. bbox) likewise materialize to native floats
    args = _get_args({"bbox": np.array([-92.8, 44.2, -88.9, 46.0])})
    assert args["bbox"] == [-92.8, 44.2, -88.9, 46.0]
    assert all(type(x) is float for x in args["bbox"])
    req = _construct_api_requests("daily", **args)
    assert "bbox=-92.8%2C44.2%2C-88.9%2C46.0" in str(req.url)


def test_construct_api_requests_keeps_dotdot_for_an_open_start():
    """The Water Data API rejects an empty start (``time=/2024-01-31``) with
    HTTP 400, so its dialect keeps the default ``..``."""
    req = _construct_api_requests(
        "daily", monitoring_location_id="USGS-05427718", time=[None, "2024-01-31"]
    )
    assert "time=..%2F2024-01-31" in str(req.url)


def test_construct_api_requests_two_element_date_list_becomes_interval():
    """A two-element date list is interpreted as start/end of an OGC datetime
    interval (joined with '/'), NOT as two discrete dates. The OGC `datetime`
    parameter does not support "these N specific dates"; that would require
    a CQL filter. Verifying so this contract is pinned."""
    req = _construct_api_requests(
        "daily",
        monitoring_location_id="USGS-05427718",
        time=["2024-01-01", "2024-01-31"],
    )
    assert req.method == "GET"
    # `/` URL-encodes to %2F. Confirms _format_api_dates ran before the join.
    assert "time=2024-01-01%2F2024-01-31" in str(req.url)


def test_construct_api_requests_accepts_timestamp_bounds():
    """A ``pandas.Timestamp`` bound, as in ``time=[df.index.min(), None]``,
    builds the same request as its string form instead of raising
    ``AttributeError``."""
    req = _construct_api_requests(
        "daily",
        monitoring_location_id="USGS-05427718",
        time=[pd.Timestamp("2024-01-01", tz="UTC"), None],
    )
    assert "time=2024-01-01%2F.." in str(req.url)


# --- mocked getter smoke tests ------------------------------------------------
# These replace what used to be ~34 live calls to the Water Data API. Each one
# serves a committed fixture (``tests/data/waterdata_ogc_fixtures.json``, two
# real features per collection captured from the collection) and asserts what we
# control: that the request this package builds has the right params, and that
# the frame returned has the right columns, dtypes, and ordering.
#
# The assertions they replaced could not do that. ``len(df) > 0`` passes or fails on
# whether a particular gage reported yesterday; ``df.shape[1] == 97`` breaks when USGS
# adds a column, which is not a defect in this package. Upstream-drift detection is in
# ``waterdata_queryables_test.py`` (marked ``live``), which diffs each collection's
# queryables against a snapshot and reports what changed.


def _fixture(collection):
    """One collection's committed FeatureCollection, deep-copied.

    Copied because ``httpx_mock`` serializes whatever object it is handed and
    some tests trim the features; a shared mutable body would leak between
    tests.
    """
    return copy.deepcopy(_OGC_FIXTURES[collection])


def _items_url(collection, *, base=_OGC_BASE):
    return re.compile(rf"^{re.escape(base)}/collections/{re.escape(collection)}/items")


def _schema_url(collection, *, base=_OGC_BASE):
    return re.compile(
        rf"^{re.escape(base)}/collections/{re.escape(collection)}/schema$"
    )


def _mock_items(httpx_mock, collection, body=None, *, base=_OGC_BASE, **kwargs):
    """Serve ``collection``'s fixture for any ``/items`` request against it."""
    httpx_mock.add_response(
        method=None,
        url=_items_url(collection, base=base),
        json=_fixture(collection) if body is None else body,
        **kwargs,
    )


def _items_requests(httpx_mock, collection=None):
    """The ``/items`` requests sent (against ``collection``, if given), in order."""
    path = f"/collections/{collection}/items" if collection else "/items"
    return [r for r in httpx_mock.get_requests() if path in str(r.url)]


def _sent(httpx_mock, collection=None):
    """Parsed query strings of the ``/items`` requests sent, in order."""
    return [
        parse_qs(urlsplit(str(r.url)).query)
        for r in _items_requests(httpx_mock, collection)
    ]


def _cql2_in(request):
    """``{property: values}`` of the ``in`` predicates in a POST body, skipping
    a caller's own filter."""
    body = json.loads(request.content)
    return {
        p["args"][0]["property"]: p["args"][1]
        for p in body["args"]
        if p.get("op") == "in"
    }


def _filters(request):
    """``{name: values}`` a request filters on, from its URL and CQL2 body."""
    url = parse_qs(urlsplit(str(request.url)).query)
    return {**url, **_cql2_in(request)} if request.content else url


# --- samples (CSV) -----------------------------------------------------------
# The samples collection is CSV over a different host, so these use small CSV
# bodies.

_SAMPLES_RE = re.compile(r"^https://api\.waterdata\.usgs\.gov/samples-data/")

_RESULTS_CSV = (
    "Org_Identifier,Location_Identifier,Activity_ActivityIdentifier,"
    "Result_Characteristic,Result_Measure,Result_MeasureUnit\n"
    "USGS-WI,USGS-05288705,nwiswi.01.2024100112,Temperature water,12.4,deg C\n"
    "USGS-WI,USGS-05288705,nwiswi.01.2024100113,Temperature water,12.9,deg C\n"
)


def test_samples_results(httpx_mock):
    """A results query parses the CSV into the documented column names."""
    httpx_mock.add_response(method="GET", url=_SAMPLES_RE, text=_RESULTS_CSV)

    df, _ = get_samples(
        service="results",
        profile="narrow",
        monitoring_location_id="USGS-05288705",
        activity_start_date_lower="2024-10-01",
        activity_start_date_upper="2025-04-24",
    )

    assert all(
        col in df.columns
        for col in ["Location_Identifier", "Activity_ActivityIdentifier"]
    )
    assert len(df) == 2


@pytest.mark.parametrize(
    ("collection", "profile", "kwargs", "expect_path"),
    [
        (
            "activities",
            "sampact",
            {"monitoring_location_id": "USGS-06719505"},
            "/activities/sampact",
        ),
        (
            "locations",
            "site",
            {"state_code": "US:55", "usgs_pcode": "00010"},
            "/locations/site",
        ),
        (
            "projects",
            "project",
            {"state_code": "US:15"},
            "/projects/project",
        ),
        (
            "organizations",
            "count",
            {"state_code": "US:01"},
            "/organizations/count",
        ),
    ],
)
def test_samples_service_profile_routes_to_its_endpoint(
    httpx_mock, collection, profile, kwargs, expect_path
):
    """Each ``collection``/``profile`` pair addresses ``/<collection>/<profile>``.

    Previously one live test per collection asserted a column count against real
    data (``len(df.columns) == 97``), which broke whenever the collection added a
    field. What this package controls is the routing and the parse, so that is
    what this checks.
    """
    httpx_mock.add_response(
        method="GET",
        url=_SAMPLES_RE,
        text="Org_Identifier,Location_Identifier\nUSGS-WI,USGS-06719505\n",
    )

    df, _ = get_samples(service=collection, profile=profile, **kwargs)

    url = str(httpx_mock.get_requests()[0].url)
    assert expect_path in url
    assert len(df) == 1


# --- daily / continuous ------------------------------------------------------


def test_get_daily(httpx_mock):
    """A daily query returns rows with the collection id renamed to
    ``daily_id`` and moved last, dates as ``date`` objects, values numeric."""
    _mock_items(httpx_mock, "daily")

    df, md = get_daily(
        monitoring_location_id="USGS-05427718",
        parameter_code="00060",
        time="2025-01-01/..",
    )

    assert "daily_id" in df.columns and "id" not in df.columns
    assert df.columns[-1] == "daily_id"
    assert "geometry" in df.columns
    assert df.parameter_code.unique().tolist() == ["00060"]
    assert df["time"].apply(lambda x: isinstance(x, datetime.date)).all()
    assert df["value"].dtype == "float64"
    assert hasattr(md, "url") and hasattr(md, "query_time")


def test_get_daily_keeps_a_dotdot_open_bound_in_time(httpx_mock):
    """A ``..`` endpoint in a ``time`` list is an open bound, as in the string
    form ``"2025-01-01/.."``. It used to discard the whole range and send an
    empty ``time=``, which the service rejects as an invalid datetime."""
    _mock_items(httpx_mock, "daily")

    get_daily(
        monitoring_location_id="USGS-05427718",
        parameter_code="00060",
        time=["2025-01-01", ".."],
    )

    (sent,) = _sent(httpx_mock, "daily")
    assert sent["time"] == ["2025-01-01/.."]


@pytest.mark.parametrize(
    "time",
    ["2025-13-45", ["2025-01-01", "yesterday"], "not-a-date/also-bad"],
    ids=["single", "range", "interval_string"],
)
def test_get_daily_rejects_an_unreadable_time_before_any_request(httpx_mock, time):
    """A bound that matches no date format used to drop the whole filter, so
    the service received an empty ``time=`` and returned HTTP 400 without
    naming the argument. It now fails locally, naming ``time``."""
    with pytest.raises(ValueError, match=r"^time could not be read as a date"):
        get_daily(monitoring_location_id="USGS-05427718", time=time)
    assert httpx_mock.get_requests() == []


def test_get_daily_value_is_float_when_every_value_is_whole(httpx_mock):
    """Issue #428: whole-number values used to infer ``int64``, so ``value``
    changed dtype between calls. It is ``float64`` regardless of the data."""
    body = _fixture("daily")
    for feature in body["features"]:
        feature["properties"]["value"] = "42"
    _mock_items(httpx_mock, "daily", body=body)

    df, _ = get_daily(monitoring_location_id="USGS-05427718", parameter_code="00060")

    assert df["value"].dtype == "float64"


@pytest.mark.parametrize(
    ("getter", "collection", "qualifier", "sent"),
    [
        (get_daily, "daily", "ICE", ['["ICE"]']),
        (get_daily, "daily", ["ESTIMATED", "ICE"], ['["ESTIMATED","ICE"]']),
        (get_daily, "daily", '["ESTIMATED", "ICE"]', ['["ESTIMATED", "ICE"]']),
        (get_daily, "daily", [], None),
        (get_peaks, "peaks", "DIFFDATUM", ['["DIFFDATUM"]']),
    ],
    ids=["string", "list", "json-literal", "empty-list", "peaks"],
)
def test_qualifier_is_sent_as_a_json_array(
    httpx_mock, getter, collection, qualifier, sent
):
    """The service parses ``qualifier`` as JSON and responds with 400 to a bare
    word."""
    _mock_items(httpx_mock, collection)

    getter(monitoring_location_id="USGS-05427718", qualifier=qualifier)

    assert _sent(httpx_mock, collection)[0].get("qualifier") == sent


@pytest.mark.live
def test_qualifier_filter_matches_the_whole_list_in_order():
    kwargs = {
        "monitoring_location_id": "USGS-05420500",
        "parameter_code": "00060",
        "statistic_id": "00003",
        "time": "2022-12-01/2023-03-31",
        "skip_geometry": True,
    }
    both, _ = get_daily(qualifier=["ESTIMATED", "ICE"], **kwargs)
    reversed_, _ = get_daily(qualifier=["ICE", "ESTIMATED"], **kwargs)

    assert len(both) > 0
    assert all(q == ["ESTIMATED", "ICE"] for q in both["qualifier"])
    assert reversed_.empty


def test_get_daily_sends_date_only_time_interval(httpx_mock):
    """The Water Data dialect marks ``daily`` date-only, so an open-ended
    interval goes out as ``2025-01-01/..`` with no time component."""
    _mock_items(httpx_mock, "daily")

    get_daily(
        monitoring_location_id="USGS-05427718",
        parameter_code="00060",
        time="2025-01-01/..",
    )

    qs = _sent(httpx_mock, "daily")[0]
    assert qs["time"] == ["2025-01-01/.."]
    assert qs["parameter_code"] == ["00060"]


def test_get_daily_properties(httpx_mock):
    """``properties`` selects and orders the output columns, and is forwarded to
    the collection so it does the projection too."""
    requested = [
        "daily_id",
        "monitoring_location_id",
        "parameter_code",
        "time",
        "value",
        "geometry",
    ]
    _mock_items(httpx_mock, "daily")

    df, _ = get_daily(
        monitoring_location_id="USGS-05427718",
        parameter_code="00060",
        properties=requested,
    )

    assert df.columns[0] == "daily_id"
    assert df.columns[-1] == "geometry"
    assert df.shape[1] == len(requested)
    # ``daily_id`` is this package's name for the API's ``id`` and ``geometry`` is
    # governed by ``skipGeometry``. Neither is a real queryable, so neither may
    # be forwarded or the collection would reject the projection.
    sent = _sent(httpx_mock, "daily")[0]["properties"][0].split(",")
    assert "daily_id" not in sent and "geometry" not in sent
    assert sent == ["monitoring_location_id", "parameter_code", "time", "value"]


def test_get_daily_properties_id(httpx_mock):
    """``'id'`` in ``properties`` resolves to the collection-specific id column
    while keeping the caller's requested position."""
    _mock_items(httpx_mock, "daily")

    df, _ = get_daily(
        monitoring_location_id="USGS-05427718",
        properties=[
            "monitoring_location_id",
            "id",
            "parameter_code",
            "time",
            "value",
            "geometry",
        ],
    )

    assert df.columns[1] == "daily_id"


def test_get_daily_no_geometry(httpx_mock):
    """``skip_geometry=True`` is forwarded and drops the geometry column,
    yielding a plain DataFrame."""
    body = _fixture("daily")
    for feature in body["features"]:
        feature.pop("geometry", None)
    _mock_items(httpx_mock, "daily", body=body)

    df, _ = get_daily(monitoring_location_id="USGS-05427718", skip_geometry=True)

    assert "geometry" not in df.columns
    assert isinstance(df, DataFrame)
    assert _sent(httpx_mock, "daily")[0]["skipGeometry"] == ["true"]


def test_get_daily_empty_no_geometry(httpx_mock):
    """An empty skip-geometry request has the same plain shape as a non-empty result."""
    httpx_mock.add_response(
        method="GET",
        url=_schema_url("daily"),
        json={
            "properties": {
                "geometry": {},
                "id": {},
                "monitoring_location_id": {},
                "value": {},
            }
        },
    )
    _mock_items(httpx_mock, "daily", body={"features": [], "links": []})

    df, _ = get_daily(monitoring_location_id="USGS-NOT-FOUND", skip_geometry=True)

    assert type(df) is DataFrame
    assert "geometry" not in df.columns
    assert {"monitoring_location_id", "value"}.issubset(df.columns)


def test_get_continuous(httpx_mock):
    """Continuous observations are timestamped, so ``time``
    comes back as a UTC-aware datetime column."""
    _mock_items(httpx_mock, "continuous")

    df, _ = get_continuous(
        monitoring_location_id="USGS-06904500",
        parameter_code="00065",
        time="2025-01-01/2025-12-31",
    )

    assert isinstance(df, DataFrame)
    assert "geometry" in df.columns
    assert "continuous_id" in df.columns
    assert df["time"].dtype.name.startswith("datetime64[")
    assert "UTC" in df["time"].dtype.name
    # A code column stays the string the service sent.
    assert df["method_category"].tolist() == ["UNKWN", "UNKWN"]


def test_get_continuous_sends_method_category(httpx_mock):
    """The named ``method_category`` parameter is sent in the request as a filter."""
    _mock_items(httpx_mock, "continuous")

    get_continuous(
        monitoring_location_id="USGS-06904500",
        method_category=["STNRD", "LMTUS"],
    )

    req = _items_requests(httpx_mock, "continuous")[0]
    assert _cql2_in(req) == {"method_category": ["STNRD", "LMTUS"]}


def test_get_continuous_sends_bbox_and_skip_geometry(httpx_mock):
    """The ``continuous`` collection has point geometry, so ``bbox`` filters it
    and ``skip_geometry`` drops it, returning a plain frame."""
    _mock_items(httpx_mock, "continuous")

    df, _ = get_continuous(
        parameter_code="00065",
        bbox=[-77.2, 38.9, -77.1, 39.0],
        skip_geometry=True,
    )

    (sent,) = _sent(httpx_mock, "continuous")
    assert sent["bbox"] == ["-77.2,38.9,-77.1,39.0"]
    assert sent["skipGeometry"] == ["true"]
    assert type(df) is DataFrame
    assert "geometry" not in df.columns


def test_get_continuous_keeps_bbox_when_a_list_is_posted(httpx_mock):
    """A list of monitoring locations is sent as a CQL2 POST, and ``bbox`` and
    ``skipGeometry`` stay in its query string."""
    _mock_items(httpx_mock, "continuous")

    get_continuous(
        monitoring_location_id=["USGS-01646500", "USGS-01646305"],
        bbox=[-77.2, 38.9, -77.1, 39.0],
        skip_geometry=True,
    )

    (req,) = _items_requests(httpx_mock, "continuous")
    assert req.method == "POST"
    assert _cql2_in(req) == {
        "monitoring_location_id": ["USGS-01646500", "USGS-01646305"]
    }
    sent = parse_qs(urlsplit(str(req.url)).query)
    assert sent["bbox"] == ["-77.2,38.9,-77.1,39.0"]
    assert sent["skipGeometry"] == ["true"]


def test_get_latest_continuous(httpx_mock):
    _mock_items(httpx_mock, "latest-continuous")

    df, md = get_latest_continuous(
        monitoring_location_id=["USGS-05427718", "USGS-05427719"],
        parameter_code=["00060", "00065"],
    )

    assert df.columns[-1] == "latest_continuous_id"
    assert df["time"].dtype.name.startswith("datetime64[")
    assert "UTC" in df["time"].dtype.name
    # One fixture series is categorized and one is not.
    assert df["method_category"].iloc[0] == "UNKWN"
    assert pd.isna(df["method_category"].iloc[1])
    assert hasattr(md, "url")
    # Multi-value params go in one CQL2 POST when the request fits.
    sent = _items_requests(httpx_mock, "latest-continuous")
    assert len(sent) == 1
    assert _cql2_in(sent[0]) == {
        "monitoring_location_id": ["USGS-05427718", "USGS-05427719"],
        "parameter_code": ["00060", "00065"],
    }


def test_get_latest_daily(httpx_mock):
    _mock_items(httpx_mock, "latest-daily")

    df, md = get_latest_daily(
        monitoring_location_id=["USGS-05427718", "USGS-05427719"],
        parameter_code=["00060", "00065"],
    )

    assert "latest_daily_id" in df.columns
    assert hasattr(md, "url") and hasattr(md, "query_time")


def test_get_latest_daily_properties_geometry(httpx_mock):
    """Geometry is kept through an explicit ``properties`` list that omits it. The
    collection returns it regardless unless ``skip_geometry`` is set, so the
    projection must not drop it."""
    _mock_items(httpx_mock, "latest-daily")

    df, _ = get_latest_daily(
        monitoring_location_id=["USGS-05427718", "USGS-05427719"],
        properties=[
            "monitoring_location_id",
            "parameter_code",
            "time",
            "value",
            "unit_of_measure",
        ],
    )

    assert "geometry" in df.columns
    assert df.shape[1] == 6


# --- monitoring locations ----------------------------------------------------


def test_get_monitoring_locations(httpx_mock):
    _mock_items(httpx_mock, "monitoring-locations")

    df, md = get_monitoring_locations(state_name="Connecticut", site_type_code="GW")

    assert "monitoring_location_id" in df.columns
    assert hasattr(md, "url") and hasattr(md, "query_time")


def test_construction_date_keeps_every_precision(httpx_mock, recwarn):
    """Day, month, and year precision are all preserved: a datetime parse turned the
    month-precision values into NaT and warned that it could not infer a
    format."""
    body = _fixture("monitoring-locations")
    feature = body["features"][0]
    body["features"] = [
        {**feature, "id": f"USGS-{i}", "properties": {**feature["properties"]}}
        for i in range(3)
    ]
    for f, raw in zip(body["features"], ["19950812", "199508", "2005"], strict=True):
        f["properties"]["construction_date"] = raw
    _mock_items(httpx_mock, "monitoring-locations", body=body)

    df, _ = get_monitoring_locations(state_name="Iowa")

    assert df["construction_date"].tolist() == ["19950812", "199508", "2005"]
    assert not [w for w in recwarn.list if issubclass(w.category, UserWarning)]


def test_get_monitoring_locations_hucs_uses_post_cql(httpx_mock):
    """``monitoring-locations`` is a POST/CQL2 collection in the Water Data
    dialect, so a multi-value filter goes out as a CQL2 body rather than a
    comma-joined query param."""
    _mock_items(httpx_mock, "monitoring-locations")

    get_monitoring_locations(hydrologic_unit_code=["010802050102", "010802050103"])

    req = next(
        r
        for r in httpx_mock.get_requests()
        if "monitoring-locations/items" in str(r.url)
    )
    assert req.method == "POST"
    body = json.loads(req.content)
    assert "010802050102" in json.dumps(body)
    assert "010802050103" in json.dumps(body)


# --- generalized CQL ---------------------------------------------------------


def test_get_cql_compound_and_in(httpx_mock):
    """A compound AND-of-INs is sent as a CQL2 body and shaped like the typed
    getters: the API's ``id`` renamed and ordered last."""
    cql = {
        "op": "and",
        "args": [
            {"op": "in", "args": [{"property": "parameter_code"}, ["00060", "00065"]]},
            {
                "op": "in",
                "args": [{"property": "monitoring_location_id"}, ["USGS-05427718"]],
            },
        ],
    }
    _mock_items(httpx_mock, "latest-daily")

    df, md = get_cql("latest-daily", cql)

    assert "latest_daily_id" in df.columns and "id" not in df.columns
    assert df.columns[-1] == "latest_daily_id"
    assert hasattr(md, "url") and hasattr(md, "query_time")
    req = httpx_mock.get_requests()[0]
    assert req.method == "POST"
    # The CQL2 body is posted verbatim.
    assert json.loads(req.content) == cql


def test_get_cql_str_body_sent_verbatim(httpx_mock):
    """A ``str`` CQL2 body is forwarded verbatim and yields the same result as
    the equivalent ``dict``."""
    cql = {
        "op": "in",
        "args": [{"property": "monitoring_location_id"}, ["USGS-05427718"]],
    }
    _mock_items(httpx_mock, "latest-daily")

    df_dict, _ = get_cql("latest-daily", cql)
    df_str, _ = get_cql("latest-daily", json.dumps(cql))

    assert list(df_str.columns) == list(df_dict.columns)
    assert len(df_str) == len(df_dict)
    bodies = [json.loads(r.content) for r in httpx_mock.get_requests()]
    assert bodies[0] == bodies[1] == cql


def test_get_cql_properties_id_translation(httpx_mock):
    """``properties=['id', ...]`` resolves ``id`` to the collection's output id
    column, preserving the requested order."""
    cql = {
        "op": "in",
        "args": [{"property": "monitoring_location_id"}, ["USGS-05427718"]],
    }
    _mock_items(httpx_mock, "latest-daily")

    df, _ = get_cql(
        "latest-daily",
        cql,
        properties=["monitoring_location_id", "id", "parameter_code", "value"],
    )

    assert df.columns[1] == "latest_daily_id"


def test_get_cql_like_wildcard(httpx_mock):
    """``get_cql`` passes through predicates the typed getters cannot express,
    e.g. a LIKE with a ``%`` wildcard, which must not be escaped or rewritten."""
    cql = {
        "op": "like",
        "args": [{"property": "hydrologic_unit_code"}, "020700100101%"],
    }
    _mock_items(httpx_mock, "monitoring-locations")

    get_cql("monitoring-locations", cql)

    assert json.loads(httpx_mock.get_requests()[0].content) == cql


def test_get_cql_resume_returns_finalized_shape(httpx_mock):
    """A resumed ``get_cql`` returns the same finished ``(df, BaseMetadata)``
    shape as an uninterrupted call. The verbatim-CQL path runs through the shared
    executor with the same finalizer as the typed getters, so
    ``exc.call.resume()`` yields the shaped result, not a raw
    ``(frame, response)`` pair."""
    from dataretrieval.interruptions import QuotaExhausted
    from dataretrieval.utils import BaseMetadata

    cql = {
        "op": "in",
        "args": [{"property": "monitoring_location_id"}, ["USGS-05427718"]],
    }
    httpx_mock.add_response(
        method=None, url=_items_url("latest-daily"), status_code=429
    )
    _mock_items(httpx_mock, "latest-daily")

    with pytest.raises(QuotaExhausted) as excinfo:
        get_cql("latest-daily", cql)

    df, md = excinfo.value.call.resume()

    assert isinstance(md, BaseMetadata)
    assert "latest_daily_id" in df.columns and "id" not in df.columns


# --- field measurements ------------------------------------------------------


def test_get_field_measurements(httpx_mock):
    body = _fixture("field-measurements")
    for feature in body["features"]:
        feature.pop("geometry", None)
    _mock_items(httpx_mock, "field-measurements", body=body)

    df, md = get_field_measurements(
        monitoring_location_id="USGS-05427718",
        unit_of_measure="ft^3/s",
        time="2025-01-01/2025-10-01",
        skip_geometry=True,
    )

    assert "field_measurement_id" in df.columns
    assert "geometry" not in df.columns
    assert hasattr(md, "url") and hasattr(md, "query_time")
    qs = _sent(httpx_mock, "field-measurements")[0]
    assert qs["unit_of_measure"] == ["ft^3/s"]


def test_field_measurements_time_is_a_date_with_time_of_day_alongside(httpx_mock):
    """v1 sends ``time`` as a date and the time of day separately; the date
    parses to a tz-naive midnight, as ``get_daily``'s does."""
    _mock_items(httpx_mock, "field-measurements")

    df, _ = get_field_measurements(monitoring_location_id="USGS-05427718")

    assert df["time"].dt.tz is None
    assert (df["time"] == df["time"].dt.normalize()).all()
    assert df["time_of_day"].tolist() == ["16:00:27+00:00", "14:49:30+00:00"]


@pytest.mark.parametrize(
    ("getter", "collection", "value", "sent"),
    [
        (
            get_field_measurements,
            "field-measurements",
            ["Primary", "UPSTREAM"],
            ["Primary", "UPSTREAM"],
        ),
        (
            get_field_measurements_metadata,
            "field-measurements-metadata",
            "UPSTREAM",
            ["UPSTREAM"],
        ),
    ],
    ids=["measurements-list", "metadata-string"],
)
def test_sublocation_identifier_is_sent_as_a_filter(
    httpx_mock, getter, collection, value, sent
):
    """The named ``sublocation_identifier`` parameter is sent as a filter and
    returned as a column."""
    _mock_items(httpx_mock, collection, body=_SUBLOCATION_FIXTURES[collection])

    df, _ = getter(monitoring_location_id="USGS-05435943", sublocation_identifier=value)

    req = _items_requests(httpx_mock, collection)[0]
    assert _filters(req)["sublocation_identifier"] == sent
    assert sorted(df["sublocation_identifier"]) == ["Backup", "HWM", "Primary"]


def test_get_field_measurements_metadata(httpx_mock):
    _mock_items(httpx_mock, "field-measurements-metadata")

    df, md = get_field_measurements_metadata(
        monitoring_location_id="USGS-05427718", skip_geometry=True
    )

    assert "field_series_id" in df.columns
    assert "begin" in df.columns and "end" in df.columns
    assert hasattr(md, "url") and hasattr(md, "query_time")


def test_get_field_measurements_metadata_multi_site(httpx_mock):
    """Multiple sites and a parameter filter are sent in one request."""
    sites = ["USGS-07069000", "USGS-07064000", "USGS-07068000"]
    _mock_items(httpx_mock, "field-measurements-metadata")

    get_field_measurements_metadata(
        monitoring_location_id=sites, parameter_code="00060", skip_geometry=True
    )

    filters = _filters(_items_requests(httpx_mock, "field-measurements-metadata")[0])
    assert filters["monitoring_location_id"] == sites
    assert filters["parameter_code"] == ["00060"]


# --- metadata collections ----------------------------------------------------


def test_get_time_series_metadata(httpx_mock):
    _mock_items(httpx_mock, "time-series-metadata")

    df, md = get_time_series_metadata(
        bbox=[-89.840355, 42.853411, -88.818626, 43.422598],
        parameter_code=["00060", "00065", "72019"],
        skip_geometry=True,
    )

    assert "parameter_name" in df.columns
    assert hasattr(md, "url") and hasattr(md, "query_time")
    qs = _sent(httpx_mock, "time-series-metadata")[0]
    # bbox is a fixed 4-coord scalar param, comma-joined and never chunked.
    assert qs["bbox"] == ["-89.840355,42.853411,-88.818626,43.422598"]


def test_time_series_metadata_goes_to_v1_without_an_advisory(httpx_mock):
    _mock_items(httpx_mock, "time-series-metadata")

    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        get_time_series_metadata(
            monitoring_location_id="USGS-05427718", begin="1990-01-01/.."
        )

    (sent,) = httpx_mock.get_requests()
    assert str(sent.url).startswith(f"{_OGC_BASE}/collections/time-series-metadata")
    assert "begin=1990-01-01" in str(sent.url)


@pytest.mark.parametrize(
    ("kwargs", "spelled"),
    [
        ({"begin_utc": "1990-01-01/.."}, "begin_utc"),
        ({"end_utc": "../2020-01-01"}, "end_utc"),
        ({"state": "WI"}, "state"),
        ({"state_name": "Wisconsin"}, "state_name"),
        ({"hydrologic_unit_code": "07090002"}, "hydrologic_unit_code"),
        ({"properties": ["begin_utc", "id"]}, "begin_utc"),
    ],
)
def test_time_series_metadata_v0_only_filters_warn_and_go_to_v0(
    httpx_mock, kwargs, spelled
):
    """A call naming a field that v1 dropped, as a filter or in ``properties``,
    goes to v0, and the warning uses the argument name the caller used."""
    _mock_items(httpx_mock, "time-series-metadata", base=_V0_OGC_BASE)

    with pytest.warns(
        DeprecationWarning,
        match=rf"'{spelled}' argument.*on or after 2027-06-01.*sent to v0",
    ):
        get_time_series_metadata(monitoring_location_id="USGS-05427718", **kwargs)

    (sent,) = httpx_mock.get_requests()
    assert str(sent.url).startswith(f"{_V0_OGC_BASE}/collections/time-series-metadata")


@pytest.mark.parametrize("spelled", ["state", "state_name"])
def test_time_series_metadata_state_warning_points_to_the_same_argument(
    httpx_mock, spelled
):
    """get_combined_metadata accepts both names, so the remedy repeats the
    name the caller passed."""
    _mock_items(httpx_mock, "time-series-metadata", base=_V0_OGC_BASE)

    with pytest.warns(DeprecationWarning) as record:
        get_time_series_metadata(**{spelled: "Wisconsin"})

    (message,) = (str(w.message) for w in record if w.category is DeprecationWarning)
    assert f"get_combined_metadata({spelled}=...)" in message


def test_v0_routing_does_not_write_on_the_callers_configuration(httpx_mock):
    """The getter sets v0 on the request, not in the configuration, so the
    version the caller set still applies to every other call (ADR 0011)."""
    _mock_items(httpx_mock, "time-series-metadata", base=_V0_OGC_BASE)
    _mock_items(httpx_mock, "daily")

    with dataretrieval.configure(WaterdataConfiguration(api_version="v1")):
        with pytest.warns(DeprecationWarning):
            get_time_series_metadata(
                monitoring_location_id="USGS-05427718", begin_utc="1990-01-01/.."
            )
        # The caller's setting is unchanged.
        get_daily(monitoring_location_id="USGS-05427718")
        assert configuration.api_version(adapter="waterdata") == "v1"

    legacy, other = (str(r.url) for r in httpx_mock.get_requests())
    assert legacy.startswith(f"{_V0_OGC_BASE}/collections/time-series-metadata")
    assert other.startswith(f"{_OGC_BASE}/collections/daily")


def test_get_time_series_revisions(httpx_mock):
    """The collection is nonspatial: the frame is a plain DataFrame with no
    geometry column even with geopandas installed, and the record ``id`` is
    returned as ``time_series_revision_id``. The query is the documented
    overlap form, an open interval on each of ``begin`` and ``end``."""
    _mock_items(httpx_mock, "time-series-revisions")

    df, md = get_time_series_revisions(
        monitoring_location_id="USGS-01646500",
        begin="../2020-01-01",
        end="2018-01-01/..",
    )

    (sent,) = _sent(httpx_mock, "time-series-revisions")
    assert sent == {
        "monitoring_location_id": ["USGS-01646500"],
        "begin": ["../2020-01-01T00:00:00Z"],
        "end": ["2018-01-01T00:00:00Z/.."],
        "limit": ["50000"],
    }
    assert type(df) is pd.DataFrame
    assert "geometry" not in df.columns
    assert "id" not in df.columns
    assert df["time_series_revision_id"].notna().all()
    assert df["revision_note"].str.startswith("Revisions").all()
    assert isinstance(df["begin"].dtype, pd.DatetimeTZDtype)
    assert str(df["begin"].dtype.tz) == "UTC"
    assert hasattr(md, "url") and hasattr(md, "query_time")


def test_get_time_series_methods(httpx_mock):
    """An open-ended interval ends at 9999-12-31, which is kept as a timestamp
    rather than coerced to ``NaT``."""
    _mock_items(httpx_mock, "time-series-methods")

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        df, _ = get_time_series_methods(
            time_series_id="0003587a6a544f6aa37fe13dc2050985",
            method_category="STNRD",
        )

    (sent,) = _sent(httpx_mock, "time-series-methods")
    assert sent == {
        "time_series_id": ["0003587a6a544f6aa37fe13dc2050985"],
        "method_category": ["STNRD"],
        "limit": ["50000"],
    }
    assert type(df) is pd.DataFrame
    assert "geometry" not in df.columns
    assert df["time_series_method_id"].notna().all()
    assert df["end"].notna().all()
    assert df["end"].max().year == 9999


def test_get_time_series_methods_rejects_a_location_and_names_the_lookup(httpx_mock):
    """The collection has no ``monitoring_location_id`` queryable, and the
    server's 400 names no remedy, so the getter refuses the argument before
    sending anything and names the lookup that gives the location's series."""
    with pytest.raises(
        TypeError,
        match=(
            r"get_time_series_metadata\(monitoring_location_id='USGS-01646500'\); "
            r"get_time_series_methods\(time_series_id="
        ),
    ):
        get_time_series_methods(monitoring_location_id="USGS-01646500")

    assert httpx_mock.get_requests() == []


def test_get_time_series_methods_sends_a_list_of_series_as_cql2(httpx_mock):
    """The intended use is the ``time_series_id`` values of one location, looked
    up with ``get_time_series_metadata``, so a list must filter rather than be
    read as one comma-joined id."""
    _mock_items(httpx_mock, "time-series-methods")
    series = ["0003587a6a544f6aa37fe13dc2050985", "002e8c3bde4a4176a2711f8f98a99d90"]

    get_time_series_methods(time_series_id=series)

    filters = _filters(_items_requests(httpx_mock, "time-series-methods")[0])
    assert filters["time_series_id"] == series


@pytest.mark.parametrize(
    ("getter", "collection"),
    [
        (get_time_series_revisions, "time-series-revisions"),
        (get_time_series_methods, "time-series-methods"),
    ],
)
def test_nonspatial_getters_return_an_empty_plain_frame(httpx_mock, getter, collection):
    """An empty result has the same plain shape as a non-empty one: the schema's
    ``geometry`` is dropped even though ``skip_geometry`` was not passed."""
    httpx_mock.add_response(
        method="GET",
        url=_schema_url(collection),
        json={"properties": {"geometry": {}, "id": {}, "time_series_id": {}}},
    )
    _mock_items(httpx_mock, collection, body={"features": [], "links": []})

    df, _ = getter(time_series_id="none")

    assert type(df) is pd.DataFrame
    assert df.empty
    assert "geometry" not in df.columns
    assert "time_series_id" in df.columns


@pytest.mark.parametrize("collection", ["time-series-revisions", "time-series-methods"])
def test_get_cql_returns_a_plain_frame_for_a_nonspatial_collection(
    httpx_mock, collection
):
    """``get_cql`` shapes a nonspatial collection as its typed getter does:
    a plain DataFrame, with no column of null geometries."""
    _mock_items(httpx_mock, collection)

    df, _ = get_cql(collection, {"op": "isNull", "args": [{"property": "end"}]})

    assert type(df) is pd.DataFrame
    assert "geometry" not in df.columns


def test_get_combined_metadata(httpx_mock):
    _mock_items(httpx_mock, "combined-metadata")

    df, md = get_combined_metadata(
        monitoring_location_id="USGS-05427718", skip_geometry=True
    )

    for col in (
        "monitoring_location_id",
        "parameter_code",
        "data_type",
        "drainage_area",
    ):
        assert col in df.columns, col
    assert hasattr(md, "url") and hasattr(md, "query_time")


@pytest.mark.parametrize(
    ("kwargs", "property_name", "values"),
    [
        (
            {"monitoring_location_id": ["USGS-07069000", "USGS-07064000"]},
            "monitoring_location_id",
            ["USGS-07069000", "USGS-07064000"],
        ),
        ({"site_type_code": ["ST", "ST-TS"]}, "site_type_code", ["ST", "ST-TS"]),
        ({"agency_code": ["USGS", "USBR"]}, "agency_code", ["USGS", "USBR"]),
        (
            {"state": ["New York", "New Jersey"]},
            "state_name",
            ["New York", "New Jersey"],
        ),
    ],
)
def test_get_combined_metadata_iterables_use_post_cql(
    httpx_mock, kwargs, property_name, values
):
    """Iterable filters use CQL2 because comma-joined GET values match no rows."""
    _mock_items(httpx_mock, "combined-metadata")

    get_combined_metadata(parameter_code="00060", skip_geometry=True, **kwargs)

    req = next(
        r for r in httpx_mock.get_requests() if "combined-metadata/items" in str(r.url)
    )
    assert req.method == "POST"
    assert parse_qs(urlsplit(str(req.url)).query)["parameter_code"] == ["00060"]
    assert json.loads(req.content) == {
        "op": "and",
        "args": [
            {
                "op": "in",
                "args": [{"property": property_name}, values],
            }
        ],
    }


# --- peaks -------------------------------------------------------------------


def test_get_peaks(httpx_mock):
    _mock_items(httpx_mock, "peaks")

    df, md = get_peaks(monitoring_location_id="USGS-02238500", skip_geometry=True)

    assert "peak_id" in df.columns
    assert "value" in df.columns
    assert "water_year" in df.columns
    assert hasattr(md, "url") and hasattr(md, "query_time")


def test_get_peaks_water_year_filter(httpx_mock):
    """``water_year`` is forwarded as a CQL2 ``in`` filter.

    The live version of this test asserted only that the returned rows fell
    inside the requested years, which an empty frame satisfies, so it could
    not fail. Asserting on the outgoing request is what pins the
    behavior.
    """
    _mock_items(httpx_mock, "peaks")

    get_peaks(
        monitoring_location_id="USGS-02238500",
        parameter_code="00060",
        water_year=[2020, 2021, 2022],
        skip_geometry=True,
    )

    filters = _filters(_items_requests(httpx_mock, "peaks")[0])
    assert filters["water_year"] == [2020, 2021, 2022]
    assert filters["parameter_code"] == ["00060"]


# --- channel measurements ----------------------------------------------------


def test_get_channel(httpx_mock):
    _mock_items(httpx_mock, "channel-measurements")

    df, _ = get_channel(monitoring_location_id="USGS-02238500")

    assert "channel_measurements_id" in df.columns
    assert len(df) == 2


# --- reference tables --------------------------------------------------------


def test_get_reference_table(httpx_mock):
    _mock_items(httpx_mock, "agency-codes")

    df, md = get_reference_table("agency-codes")

    assert "agency_code" in df.columns
    assert df.shape[0] == 2
    assert hasattr(md, "url") and hasattr(md, "query_time")


def test_get_reference_table_rejects_unknown_collection_by_its_own_name(httpx_mock):
    """The rejection names ``collection``, the parameter passed.

    Regression: this check was copied from ``get_codes``, message and local
    variable name included, so an unknown ``collection=`` was reported as an
    invalid *code service*, a parameter this function does not have.
    """
    with pytest.raises(ValueError, match="Invalid collection: 'agency-codez'"):
        get_reference_table("agency-codez")
    assert not httpx_mock.get_requests(), "must reject before issuing a request"


def test_get_reference_table_serves_countries(httpx_mock):
    """``countries`` is a real reference collection and singularizes to
    ``country``.

    It is listed with ``counties`` in the service catalog but was missing from the
    accepted vocabulary, so the error message told a caller requesting a real collection
    that it did not exist. The shared ``-s`` rule would also have named its id column
    ``countrie``.
    """
    _mock_items(
        httpx_mock,
        "countries",
        body={
            "type": "FeatureCollection",
            "features": [
                {
                    "id": "AD",
                    "type": "Feature",
                    "geometry": None,
                    "properties": {"id": "AD", "country_name": "Andorra"},
                }
            ],
        },
    )

    df, _ = get_reference_table("countries")

    assert "country" in df.columns


# Each method and citation table and its ID column, named after the column that
# refers to it elsewhere. The fixtures are live records that refer to each other.
_METHOD_TABLES = {
    "methods": "method_id",
    "method-categories": "method_category",
    "method-citations": "citation_method_id",
    "citations": "citation_name",
    "combined-method-citations": "combined_method_citation_id",
}


@pytest.mark.parametrize(("collection", "output_id"), _METHOD_TABLES.items())
def test_get_reference_table_serves_method_tables(httpx_mock, collection, output_id):
    """The ID column does not collide with a property, as
    ``combined-method-citations`` would if it took ``method_id``."""
    _mock_items(httpx_mock, collection)

    df, _ = get_reference_table(collection)

    assert df.columns.is_unique
    assert "id" not in df.columns
    assert df[output_id].notna().all()


@pytest.mark.parametrize(
    ("table", "refers_to", "on"),
    [
        ("method-citations", "methods", "method_id"),
        ("combined-method-citations", "methods", "method_id"),
        ("methods", "method-categories", "method_category"),
        ("method-citations", "citations", "citation_name"),
        ("combined-method-citations", "method-citations", "citation_method_id"),
    ],
)
def test_get_reference_table_method_tables_join(httpx_mock, table, refers_to, on):
    """A table joins the one it refers to on a column of the same name."""
    _mock_items(httpx_mock, table)
    _mock_items(httpx_mock, refers_to)

    left, _ = get_reference_table(table)
    right, _ = get_reference_table(refers_to)

    assert not left.merge(right[[on]], on=on).empty


def test_metadata_collections_literal_matches_reference_id_map():
    """``METADATA_COLLECTIONS`` validates the ``collection`` argument and
    ``_OUTPUT_ID_BY_REFERENCE_COLLECTION`` names its ID column, so a table in
    only one of them is either rejected or fails with a ``KeyError``."""
    from typing import get_args

    from dataretrieval.waterdata.reference import _OUTPUT_ID_BY_REFERENCE_COLLECTION
    from dataretrieval.waterdata.types import METADATA_COLLECTIONS

    assert set(get_args(METADATA_COLLECTIONS)) == set(
        _OUTPUT_ID_BY_REFERENCE_COLLECTION
    )


def test_get_reference_table_with_query(httpx_mock):
    """A ``query`` dict is merged into the request's query params."""
    _mock_items(httpx_mock, "agency-codes")

    df, md = get_reference_table("agency-codes", query={"id": "AK001,AK008"})

    assert "agency_code" in df.columns
    assert df.shape[0] == 2
    assert _sent(httpx_mock, "agency-codes")[0]["id"] == ["AK001,AK008"]
    assert hasattr(md, "url") and hasattr(md, "query_time")


def test_get_daily_max_rows_is_excluded_from_request_and_forwarded():
    # ``max_rows`` is a client-side pagination cap and is never sent to the server,
    # so a getter must keep it out of the request ``args`` (which become query params)
    # and forward it to ``get_ogc_data`` as the keyword that sets the cap. This
    # pins that connection; the cap mechanism itself (stop following ``next`` once
    # the cap is met, then truncate the combined frame to exactly N) is covered
    # without a network round-trip by the ``_row_cap`` / ``_finalize_ogc`` tests in
    # tests/waterdata_utils_test.py.
    with mock.patch("dataretrieval.waterdata.time_series.get_ogc_data") as fake:
        fake.return_value = (pd.DataFrame(), mock.MagicMock(spec=[]))
        get_daily(
            monitoring_location_id="USGS-05427718",
            parameter_code="00060",
            max_rows=3,
        )
    args_dict = fake.call_args[0][0]
    assert "max_rows" not in args_dict  # not leaked into the query params
    assert fake.call_args.kwargs["max_rows"] == 3  # forwarded to the cap


def test_get_cql_max_rows_is_excluded_from_request_and_forwarded():
    """``get_cql`` caps the total like every other Water Data getter.

    It was the only one without ``max_rows``, and its ``limit`` is the page
    size, so asking for a few rows through ``limit`` paged the whole
    match a few rows at a time. A bounded probe written that way spent ~400
    requests of an hourly quota of 1000 before the service rejected it.
    """
    with mock.patch("dataretrieval.waterdata.cql.get_ogc_data") as fake:
        fake.return_value = (pd.DataFrame(), mock.MagicMock(spec=[]))
        get_cql(
            collection="daily",
            cql={"op": "=", "args": [{"property": "parameter_code"}, "00060"]},
            max_rows=3,
        )
    args_dict = fake.call_args[0][0]
    assert "max_rows" not in args_dict  # not leaked into the query params
    assert fake.call_args.kwargs["max_rows"] == 3  # forwarded to the cap


def test_get_reference_table_wrong_name():
    with pytest.raises(ValueError):
        get_reference_table("agency-cod")


@pytest.mark.parametrize("bad", [0, -1, 2.5, 10.0, True])
def test_get_reference_table_rejects_bad_max_rows(bad):
    # max_rows must be a positive int; a non-positive value, a float
    # (even integral like 10.0), or a bool must raise ValueError up front,
    # before any HTTP request (pandas .head() would raise later).
    with pytest.raises(ValueError, match="positive integer"):
        get_reference_table("agency-codes", max_rows=bad)


def test_get_reference_table_accepts_numpy_int_max_rows(httpx_mock):
    # numpy integers are valid caps: isinstance(np.int64, int) is False, so the
    # validation must accept numbers.Integral; otherwise a cap
    # derived from a numpy/pandas computation is wrongly rejected.
    _mock_items(httpx_mock, "agency-codes")

    df, _ = get_reference_table("agency-codes", max_rows=np.int64(2))

    assert len(df) == 2


# --- statistics --------------------------------------------------------------
# The statistics API nests its values two levels deep (feature -> data ->
# values); these pin the flattening, which is the part this package controls.


def _mock_stats(httpx_mock, collection):
    httpx_mock.add_response(
        method="GET",
        url=re.compile(rf"^{re.escape(_STATS_BASE)}/{collection}"),
        json=_fixture(collection),
    )


def test_get_stats_por(httpx_mock):
    """Period-of-record normals flatten to one row per computation, with
    ``percentile`` expanded into its own column by default."""
    _mock_stats(httpx_mock, "observationNormals")

    df, _ = get_stats_por(
        monitoring_location_id="USGS-12451000",
        parameter_code="00060",
        start_date="01-01",
        end_date="01-01",
    )

    assert "computation" in df.columns
    assert "percentile" in df.columns
    assert df["time_of_year"].isin(["01-01", "01"]).all()
    # The nesting is flattened.
    assert "data" not in df.columns and "values" not in df.columns
    # The single ``percentile`` entry expands into one row per percentile, so the
    # frame is longer than the nested value list: 4 scalar computations + 7
    # percentiles.
    assert set(df["computation"]) == {
        "arithmetic_mean",
        "maximum",
        "median",
        "minimum",
        "percentile",
    }
    assert len(df) == 11
    assert df.loc[df["computation"] == "minimum", "percentile"].tolist() == [0.0]
    assert df.loc[df["computation"] == "arithmetic_mean", "percentile"].isna().all()
    # Every row names the daily statistic its normals are computed from.
    assert (df["parent_statistic_id"] == "00003").all()
    assert (df["parent_statistic_name"] == "Mean").all()


def test_get_stats_por_expanded_false(httpx_mock):
    """``expand_percentiles=False`` keeps the raw ``percentiles`` list column
    instead of expanding it into one row per percentile."""
    _mock_stats(httpx_mock, "observationNormals")

    df, _ = get_stats_por(
        monitoring_location_id="USGS-12451000",
        parameter_code="00060",
        start_date="01-01",
        end_date="01-01",
        expand_percentiles=False,
        computation_type=["minimum", "percentile"],
    )

    assert "percentile" not in df.columns
    assert "percentiles" in df.columns
    # ``expand_percentiles`` is a client-side shaping flag; it is not sent.
    url = str(httpx_mock.get_requests()[0].url)
    assert "expand_percentiles" not in url
    # The statistics API takes repeated params; the OGC collections use the
    # comma-joined form.
    qs = parse_qs(urlsplit(url).query)
    assert qs["computation_type"] == ["minimum", "percentile"]


def test_get_stats_date_range(httpx_mock):
    """Interval statistics have an ``interval_type`` distinguishing month from
    calendar- and water-year rows."""
    _mock_stats(httpx_mock, "observationIntervals")

    df, _ = get_stats_date_range(
        monitoring_location_id="USGS-12451000",
        parameter_code="00060",
        start_date="2025-01-01",
        end_date="2025-01-01",
        computation_type="maximum",
    )

    assert "interval_type" in df.columns
    assert df["interval_type"].isin(["month", "calendar_year", "water_year"]).all()
    assert "data" not in df.columns and "values" not in df.columns


class TestCheckMonitoringLocationId:
    """Tests for the AGENCY-ID-specific layer over ``_normalize_str_iterable``.

    Generic type/iterable normalization is covered by
    ``TestNormalizeStrIterable`` below; this suite contains only the format
    check (``AGENCY-NUMBER`` shape) and the public-API integration smokes.

    Regression tests for GitHub issue #188.
    """

    def test_valid_string(self):
        """Happy-path smoke: the wrapper still routes through normalization
        for a well-formed AGENCY-ID string."""
        assert _check_monitoring_location_id("USGS-01646500") == "USGS-01646500"

    def test_integer_raises_type_error(self):
        """An integer ID raises TypeError with an AGENCY-ID format hint."""
        with pytest.raises(TypeError, match="not int") as exc_info:
            _check_monitoring_location_id(5129115)
        # The wrapper appends the AGENCY-ID format hint that the generic helper alone
        # does not include.
        assert "USGS-01646500" in str(exc_info.value)

    def test_missing_agency_prefix_raises_value_error(self):
        """A string without the AGENCY- prefix raises ValueError."""
        with pytest.raises(ValueError, match="Invalid monitoring_location_id"):
            _check_monitoring_location_id("dog")

    def test_bare_site_number_raises_value_error(self):
        """A bare site number string (no agency prefix) raises ValueError."""
        with pytest.raises(ValueError, match="Invalid monitoring_location_id"):
            _check_monitoring_location_id("01646500")

    def test_get_daily_integer_id_raises(self):
        """get_daily raises TypeError before making any network call."""
        with pytest.raises(TypeError):
            get_daily(monitoring_location_id=5129115, parameter_code="00060")

    def test_get_daily_malformed_id_raises(self):
        """get_daily raises ValueError for a malformed string ID."""
        with pytest.raises(ValueError):
            get_daily(monitoring_location_id="dog", parameter_code="00060")

    def test_per_item_format_check_in_list(self):
        """The AGENCY-ID format check runs on EVERY element of an
        iterable. Regression guard against a
        future ``_check_monitoring_location_id`` loop that stops after one
        valid item or only checks the head."""
        with pytest.raises(ValueError, match="Invalid monitoring_location_id"):
            _check_monitoring_location_id(["USGS-01646500", "badformat"])


class TestNormalizeStrIterable:
    """Tests for the generic _normalize_str_iterable helper.

    Matches TestCheckMonitoringLocationId for the type/iterable contract;
    the AGENCY-ID format check is monitoring_location_id-specific and is
    only in the _check_monitoring_location_id wrapper.
    """

    def test_none_passes(self):
        assert _normalize_str_iterable(None, "p") is None

    def test_string_returned_unchanged(self):
        assert _normalize_str_iterable("00060", "parameter_code") == "00060"
        # No hyphen requirement here; that's monitoring_location_id-specific.
        assert _normalize_str_iterable("dog", "parameter_code") == "dog"

    @pytest.mark.parametrize(
        "value",
        [
            ["00060", "00010"],
            ("00060", "00010"),
            pd.Series(["00060", "00010"]),
            np.array(["00060", "00010"]),
        ],
        ids=["list", "tuple", "series", "ndarray"],
    )
    def test_iterable_normalizes_to_list(self, value):
        """Any iterable of strings (list / tuple / Series / ndarray) comes back
        as a plain ``list``."""
        result = _normalize_str_iterable(value, "p")
        assert result == ["00060", "00010"]
        assert isinstance(result, list)

    def test_int_raises_type_error(self):
        with pytest.raises(TypeError, match="parameter_code must be a string"):
            _normalize_str_iterable(5129115, "parameter_code")

    def test_int_in_iterable_raises_type_error(self):
        with pytest.raises(TypeError, match="parameter_code elements must be strings"):
            _normalize_str_iterable(["00060", 5129115], "parameter_code")

    def test_dict_raises_type_error(self):
        with pytest.raises(TypeError, match="not dict"):
            _normalize_str_iterable({"00060": "discharge"}, "parameter_code")

    def test_get_daily_parameter_code_as_series(self):
        """Integration check: pd.Series for ``parameter_code`` is passed to the inner
        call as a list.

        Regression for the gap PR #229 originally left on every multi-value
        parameter other than ``monitoring_location_id``. Pre-fix, the Series
        was passed through to ``requests`` which str-serialized it into the
        URL (or POST body). Post-fix, ``_normalize_str_iterable`` materializes
        it to ``list`` at the function boundary.
        """
        with mock.patch("dataretrieval.waterdata.time_series.get_ogc_data") as fake:
            fake.return_value = (pd.DataFrame(), mock.MagicMock(spec=[]))
            get_daily(
                monitoring_location_id="USGS-05427718",
                parameter_code=pd.Series(["00060", "00010"]),
            )
        # _get_args(locals()) packs kwargs and passes them as `args` to
        # get_ogc_data; the first positional argument is the args dict.
        args_dict = fake.call_args[0][0]
        assert args_dict["parameter_code"] == ["00060", "00010"]
        assert isinstance(args_dict["parameter_code"], list)

    def test_list_of_ints_rejected_at_boundary(self):
        """List-of-non-strings must be caught client-side.

        Regression: an earlier pass through ``_get_args`` had a ``list-of-non-str``
        fast-path that bypassed normalization, so ``parameter_code=[60, 65]`` would be
        sent to the OGC API and be raised as an unclear JSONDecodeError on the malformed
        response.
        """
        with pytest.raises(TypeError, match="parameter_code elements must be strings"):
            get_daily(
                monitoring_location_id="USGS-05427718",
                parameter_code=[60, 65],
            )


def test_get_reference_table_forwards_limit_as_a_query_arg():
    """``limit`` is a server-side page size and belongs in the query, unlike
    ``max_rows``, which is a client-side cap the service never receives."""
    with mock.patch("dataretrieval.waterdata.reference.get_ogc_data") as fake:
        fake.return_value = (pd.DataFrame(), mock.MagicMock(spec=[]))
        get_reference_table("agency-codes", limit=25)
    assert fake.call_args.kwargs["args"]["limit"] == 25


def test_get_reference_table_docstring_lists_every_collection():
    """The docstring enumerates the vocabulary by hand, so it drifts as soon as a
    collection is added: ``countries`` was served, accepted, and absent from the docs.
    A reader who relies on the prose must not be told a real collection does not exist.
    """
    from typing import get_args

    from dataretrieval.waterdata.types import METADATA_COLLECTIONS

    doc = get_reference_table.__doc__ or ""
    missing = [c for c in get_args(METADATA_COLLECTIONS) if f'"{c}"' not in doc]
    assert not missing, f"collections served but undocumented: {missing}"


@pytest.mark.live
@pytest.mark.parametrize(
    "filters",
    [
        {},
        # The API ignores a POST body when the URL has a text filter.
        {"filter": "time >= '2024-01-03'"},
    ],
    ids=["no-filter", "text-filter"],
)
def test_a_multi_value_filter_returns_the_union_of_its_values(filters):
    """``approval_status=[a, b]`` returns the rows of ``a`` plus the rows of
    ``b``. A comma-joined GET returned no rows for it (2026-10-11), as for every
    parameter but a few identifiers and codes."""
    kwargs = {
        "bbox": [-89.6, 42.9, -89.2, 43.2],
        "time": "2024-01-01/2024-01-05",
        **filters,
    }
    values = ["Approved", "Provisional"]
    both, _ = get_daily(approval_status=values, **kwargs)
    singles = [len(get_daily(approval_status=v, **kwargs)[0]) for v in values]
    assert all(singles), singles
    assert len(both) == sum(singles)


@pytest.mark.live
def test_a_cql2_json_filter_selects_like_its_text_form():
    """A ``filter_lang="cql-json"`` filter, sent as the body, returns the same
    rows as the equivalent text filter. The filter is the one the error message
    for a malformed JSON filter suggests."""
    kwargs = {"bbox": [-89.6, 42.9, -89.2, 43.2], "time": "2024-01-01/2024-01-05"}
    as_json, _ = get_daily(
        filter='{"op": "=", "args": [{"property": "approval_status"}, "Approved"]}',
        filter_lang="cql-json",
        **kwargs,
    )
    as_text, _ = get_daily(filter="approval_status = 'Approved'", **kwargs)
    assert len(as_text) > 0
    assert sorted(as_json["daily_id"]) == sorted(as_text["daily_id"])


@pytest.mark.live
def test_a_list_value_with_an_apostrophe_folds_into_a_text_filter():
    """The API rejects the CQL2 ``''`` escape with HTTP 400 (2026-10-12), so a
    folded value containing ``'`` must be double-quoted."""
    names = [
        "DEVILS LAKE TRIBUTARY NEAR BARABOO, WI",
        "KOSHKONONG CR 50' DS STP OUTFALL SUN PRAIRIE, WI",
    ]
    df, _ = get_monitoring_locations(
        monitoring_location_name=names, filter="agency_code = 'USGS'"
    )
    assert sorted(df["monitoring_location_name"]) == names
