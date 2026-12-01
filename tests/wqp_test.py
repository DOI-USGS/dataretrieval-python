import datetime
from unittest import mock

import httpx
import pytest
from pandas import DataFrame
from pandas.testing import assert_frame_equal

import dataretrieval
import dataretrieval.wqp as wqp
from dataretrieval._csv import read_code_csv
from dataretrieval.exceptions import DataCurrencyWarning, DataRetrievalError
from dataretrieval.wqp import (
    WQP_Metadata,
    _check_kwargs,
    _wqp_error_detail,
    get_results,
    what_activities,
    what_activity_metrics,
    what_detection_limits,
    what_habitat_metrics,
    what_organizations,
    what_project_weights,
    what_projects,
    what_sites,
)


def mock_request(httpx_mock, request_url, file_path):
    with open(file_path, encoding="utf-8") as text:
        httpx_mock.add_response(
            method="GET",
            url=request_url,
            text=text.read(),
            headers={"mock_header": "value"},
        )


def _assert_wqp_metadata(md, request_url):
    """The metadata assertions shared by every mocked WQP query."""
    assert md.url == request_url
    assert isinstance(md.query_time, datetime.timedelta)
    assert md.header.get("mock_header") == "value"
    assert md.comment is None


def test_get_results_opts_into_retry(monkeypatch):
    """WQP explicitly enables retry at its shared query boundary."""
    response = mock.Mock(
        text="ResultIdentifier,ResultMeasureValue\nA,1.0\n",
        url="https://example.test",
        elapsed=datetime.timedelta(),
        headers={},
    )
    query = mock.Mock(return_value=response)
    monkeypatch.setattr(wqp, "_query_with_retry", query)

    df, _ = wqp.get_results(legacy=True)

    assert len(df) == 1
    assert query.call_count == 1


def test_get_results_preserves_leading_zero_codes(httpx_mock):
    """Regression: WQP code columns (HUCs, parameter codes, FIPS) have significant
    leading zeros; a bare ``read_csv`` inferred them as int/float and dropped the zeros
    (``"00060"`` -> ``60``). The getter reads code/identifier columns as ``str`` while
    leaving value columns numeric. The reader's own cases are in ``_csv_test.py``."""
    request_url = (
        "https://www.waterqualitydata.us/data/Result/Search?"
        "siteid=USGS-05427718&mimeType=csv"
    )
    httpx_mock.add_response(
        method="GET",
        url=request_url,
        text=(
            "Location_HUCEightDigitCode,USGSpcode,ResultMeasureValue\n"
            "07090002,00060,1.5\n"
        ),
    )

    df, _ = wqp.get_results(siteid="USGS-05427718")

    assert df["Location_HUCEightDigitCode"].iloc[0] == "07090002"
    assert df["USGSpcode"].iloc[0] == "00060"
    assert df["ResultMeasureValue"].iloc[0] == 1.5


def test_get_results(httpx_mock):
    """Tests water quality portal ratings query"""
    request_url = (
        "https://www.waterqualitydata.us/data/Result/Search?siteid=WIDNR_WQX-10032762"
        "&characteristicName=Specific+conductance&startDateLo=05-01-2011&startDateHi=09-30-2011"
        "&mimeType=csv"
    )
    response_file_path = "tests/data/wqp_results.txt"
    mock_request(httpx_mock, request_url, response_file_path)
    df, md = get_results(
        siteid="WIDNR_WQX-10032762",
        characteristicName="Specific conductance",
        startDateLo="05-01-2011",
        startDateHi="09-30-2011",
    )
    assert type(df) is DataFrame
    assert df.shape == (5, 65)
    _assert_wqp_metadata(md, request_url)
    assert df["ActivityStartDateTime"].notna().all()
    # Regression: the getter must pass the query kwargs into the metadata
    # (it previously built WQP_Metadata(response), dropping them), so that
    # md.site_info has a siteid to look up instead of always returning None.
    assert md._parameters.get("siteid") == "WIDNR_WQX-10032762"


def test_get_results_WQX3(httpx_mock):
    """Tests water quality portal results query with new WQX3.0 profile"""
    request_url = (
        "https://www.waterqualitydata.us/wqx3/Result/search?siteid=WIDNR_WQX-10032762"
        "&characteristicName=Specific+conductance&startDateLo=05-01-2011&startDateHi=09-30-2011"
        "&mimeType=csv"
        "&dataProfile=fullPhysChem"
    )
    response_file_path = "tests/data/wqp3_results.txt"
    mock_request(httpx_mock, request_url, response_file_path)
    df, md = get_results(
        legacy=False,
        siteid="WIDNR_WQX-10032762",
        characteristicName="Specific conductance",
        startDateLo="05-01-2011",
        startDateHi="09-30-2011",
    )
    assert type(df) is DataFrame
    assert df.shape == (5, 187)
    _assert_wqp_metadata(md, request_url)
    assert df["Activity_StartDateTime"].notna().all()
    # Recorded response codes keep their zeros: HUC8 07090002, county 025.
    assert set(df["Location_HUCEightDigitCode"]) == {"07090002"}
    assert set(df["Location_CountyCode"]) == {"025"}


@pytest.mark.parametrize("profile", wqp.activity_profiles_legacy)
def test_what_activities_accepts_documented_legacy_profiles(httpx_mock, profile):
    """Accept both Activity profiles published by the WQP OpenAPI document."""
    httpx_mock.add_response(method="GET", text="ActivityIdentifier\nA\n")

    with pytest.warns(DataCurrencyWarning):
        df, _ = what_activities(dataProfile=profile)

    assert df["ActivityIdentifier"].tolist() == ["A"]
    assert httpx_mock.get_requests()[-1].url.params["dataProfile"] == profile


def test_wqx3_get_results_repeats_list_query_parameters(httpx_mock):
    """WQX3 array filters use repeated keys rather than semicolons."""
    with open("tests/data/wqp3_results.txt", encoding="utf-8") as text:
        httpx_mock.add_response(method="GET", text=text.read())

    get_results(
        legacy=False,
        characteristicName=["Carbon", "Total carbon"],
        siteType=["Stream", "Well"],
        dataProfile="basicPhysChem",
    )

    params = httpx_mock.get_requests()[-1].url.params
    assert params.get_list("characteristicName") == ["Carbon", "Total carbon"]
    assert params.get_list("siteType") == ["Stream", "Well"]


@pytest.mark.parametrize(
    "values_factory",
    [
        pytest.param(lambda: ("Carbon", "Total carbon"), id="tuple"),
        pytest.param(
            lambda: (value for value in ("Carbon", "Total carbon")), id="generator"
        ),
        pytest.param(
            lambda: DataFrame({"value": ["Carbon", "Total carbon"]})["value"],
            id="series",
        ),
    ],
)
def test_wqx3_get_results_repeats_iterable_query_parameters(httpx_mock, values_factory):
    """WQX3 materializes non-list iterables before httpx serialization."""
    with open("tests/data/wqp3_results.txt", encoding="utf-8") as text:
        httpx_mock.add_response(method="GET", text=text.read())

    _df, md = get_results(
        legacy=False,
        characteristicName=values_factory(),
        dataProfile="basicPhysChem",
    )

    params = httpx_mock.get_requests()[-1].url.params
    assert params.get_list("characteristicName") == ["Carbon", "Total carbon"]
    assert params.get_list("dataProfile") == ["basicPhysChem"]
    assert list(md._parameters["characteristicName"]) == ["Carbon", "Total carbon"]


def test_legacy_get_results_preserves_generator_values_in_metadata(httpx_mock):
    """Legacy serialization must not leave an exhausted metadata iterator."""
    with open("tests/data/wqp_results.txt", encoding="utf-8") as text:
        httpx_mock.add_response(method="GET", text=text.read())

    _df, md = get_results(
        legacy=True,
        pCode=(value for value in ("00010", "00300")),
        dataProfile="narrowResult",
    )

    params = httpx_mock.get_requests()[-1].url.params
    assert params.get_list("pCode") == ["00010;00300"]
    assert md._parameters["pCode"] == ["00010", "00300"]


@pytest.mark.parametrize("legacy", [True, False])
def test_what_sites_sends_numbers_and_booleans_as_wqp_spells_them(httpx_mock, legacy):
    """Numbers are sent as-is and booleans as yes/no on both interfaces."""
    with open("tests/data/wqp_sites.txt", encoding="utf-8") as text:
        httpx_mock.add_response(method="GET", text=text.read())

    what_sites(legacy=legacy, lat=44.2, long=-88.9, within=2.5, sorted=False)

    params = httpx_mock.get_requests()[-1].url.params
    assert params["lat"] == "44.2"
    assert params["within"] == "2.5"
    assert params["sorted"] == "no"


@pytest.mark.parametrize("legacy", [True, False])
def test_what_sites_joins_a_sequence_bbox_with_commas(httpx_mock, legacy):
    """Both interfaces accept a box only as one comma-separated value."""
    with open("tests/data/wqp_sites.txt", encoding="utf-8") as text:
        httpx_mock.add_response(method="GET", text=text.read())

    what_sites(legacy=legacy, bBox=[-92.8, 44.2, -88.9, 46.0])

    params = httpx_mock.get_requests()[-1].url.params
    assert params.get_list("bBox") == ["-92.8,44.2,-88.9,46.0"]


def test_wqp_rejection_reason_is_in_the_raised_message(httpx_mock):
    """The legacy interface gives its reason in a Warning header only."""
    reason = "The value of bBox=-92.8;44.2 is not a valid bounding box."
    httpx_mock.add_response(
        method="GET", status_code=400, headers={"Warning": f'299 WQP "{reason}"'}
    )

    with pytest.raises(DataRetrievalError, match=r"HTTP 400 Bad Request: The value"):
        what_sites(siteid="USGS-01646500")


@pytest.mark.parametrize(
    ("headers", "body", "expected"),
    [
        pytest.param(
            {"Warning": '299 WQP "First reason.", 299 WQP "Second reason."'},
            "",
            "First reason.; Second reason.",
            id="two-warnings",
        ),
        pytest.param(
            [("Warning", '299 WQP "First reason."'), ("Warning", '299 WQP "Second."')],
            "",
            "First reason.; Second.",
            id="two-warning-headers",
        ),
        pytest.param(
            {"Content-Type": "text/plain"},
            "Invalid request (id 'a1'): The value of lat=nan is not between "
            "-90 and 90.\nmore detail\n",
            "Invalid request (id 'a1'): The value of lat=nan is not between "
            "-90 and 90.",
            id="wqx3-text-body",
        ),
        pytest.param(
            # As WQP sent it for sorted='a"b\"c'.
            {"Warning": r'''299 WQP "The value of sorted=a'b\'c is bad"'''},
            "",
            r"The value of sorted=a'b\'c is bad",
            id="backslash-kept",
        ),
        pytest.param(
            {"Warning": '299 WQP "Bad value." "Wed, 21 Oct 2026 07:28:00 GMT"'},
            "",
            "Bad value.",
            id="warn-date",
        ),
        pytest.param(
            {"Warning": '214 proxy "Changed"', "Content-Type": "text/plain"},
            "Invalid request (id 'a1'): The value of lat=nan is bad.\n",
            "Invalid request (id 'a1'): The value of lat=nan is bad.",
            id="proxy-warning-and-wqx3-body",
        ),
        pytest.param(
            {"Content-Type": "Text/Plain; charset=UTF-8"},
            "First line.\r\nSecond line.\r\n",
            "First line.",
            id="crlf-text-body",
        ),
        pytest.param({"Content-Type": "text/plain"}, "", None, id="empty-text-body"),
        pytest.param(
            {"Content-Type": "text/html"}, "<html>error</html>", None, id="html-body"
        ),
    ],
)
def test_wqp_error_detail(headers, body, expected):
    response = httpx.Response(500, headers=headers, text=body)
    assert _wqp_error_detail(response) == expected


def test_wqx3_what_sites_repeats_list_query_parameters(httpx_mock):
    """The WQX3 serializer also applies to metadata search endpoints."""
    with open("tests/data/wqp_sites.txt", encoding="utf-8") as text:
        httpx_mock.add_response(method="GET", text=text.read())

    what_sites(legacy=False, siteType=["Stream", "Well"])

    params = httpx_mock.get_requests()[-1].url.params
    assert params.get_list("siteType") == ["Stream", "Well"]


@pytest.mark.parametrize(
    ("builder", "service", "expected", "warning"),
    [
        (
            wqp.wqp_url,
            "Result",
            "https://www.waterqualitydata.us/data/Result/Search?",
            DataCurrencyWarning,
        ),
        (
            wqp.wqx3_url,
            "Result",
            "https://www.waterqualitydata.us/wqx3/Result/search?",
            UserWarning,
        ),
    ],
)
def test_wqp_url_profiles(builder, service, expected, warning):
    """Each profile keeps its warning policy and exact endpoint casing."""
    with pytest.warns(warning):
        assert builder(service) == expected


def test_a_configured_base_url_moves_both_interfaces():
    """The portal serves legacy and WQX3 from one host, so one root covers both paths.

    Redirecting only the interface a caller happened to use first would leave
    the other pointed at the service they were redirecting away from, which is
    the failure a redirect exists to prevent.
    """
    mirror = "https://mirror.example/wqp"

    with dataretrieval.configure(wqp.WqpConfiguration(base_url=mirror)):
        with pytest.warns(DataCurrencyWarning):
            legacy = wqp.wqp_url("Result")
        with pytest.warns(UserWarning):
            wqx3 = wqp.wqx3_url("Result")

    assert legacy == f"{mirror}/data/Result/Search?"
    assert wqx3 == f"{mirror}/wqx3/Result/search?"

    # Outside the block, the portal's own root again -- the redirect is scoped
    # to the ``with`` statement, not fixed at import.
    with pytest.warns(DataCurrencyWarning):
        assert wqp.wqp_url("Result").startswith("https://www.waterqualitydata.us/")


@pytest.mark.parametrize(
    ("builder", "profile", "valid_services", "warning"),
    [
        (wqp.wqp_url, "Legacy", wqp.services_legacy, DataCurrencyWarning),
        (wqp.wqx3_url, "WQX3.0", wqp.services_wqx3, UserWarning),
    ],
)
def test_wqp_url_profiles_reject_unknown_service(
    builder, profile, valid_services, warning
):
    """Shared validation names the offending service and its profile."""
    with pytest.warns(warning):
        with pytest.raises(
            ValueError,
            match=rf"^Invalid service: 'unknown' for {profile}\. Valid options are: ",
        ) as exc_info:
            builder("unknown")

    # Every valid service is offered, in declaration order.
    assert ", ".join(repr(s) for s in valid_services) in str(exc_info.value)


# Every WQP ``what_*`` wrapper issues the same query against its own service
# endpoint and returns the parsed DataFrame + metadata; they differ only by the
# service path segment and the response fixture. Each case names one column that
# is unique to that service's profile, which is what distinguishes "parsed the
# right response" from a row count -- a count only says the fixture has not been
# re-captured, and pinning one made the fixtures grow to tens of megabytes.
_WHAT_CASES = [
    (what_sites, "Station", "wqp_sites.txt", "MonitoringLocationIdentifier"),
    (what_organizations, "Organization", "wqp_organizations.txt", "OrganizationType"),
    (what_projects, "Project", "wqp_projects.txt", "ProjectName"),
    (what_activities, "Activity", "wqp_activities.txt", "ActivityTypeCode"),
    (
        what_detection_limits,
        "ResultDetectionQuantitationLimit",
        "wqp_detection_limits.txt",
        "DetectionQuantitationLimitTypeName",
    ),
    (
        what_habitat_metrics,
        "BiologicalMetric",
        "wqp_habitat_metrics.txt",
        "IndexTypeName",
    ),
    (
        what_project_weights,
        "ProjectMonitoringLocationWeighting",
        "wqp_project_weights.txt",
        "StatisticalStratumText",
    ),
    (
        what_activity_metrics,
        "ActivityMetric",
        "wqp_activity_metrics.txt",
        "ActivityMetricType/MetricTypeName",
    ),
]


@pytest.mark.parametrize(
    "func, service, fixture, profile_column",
    _WHAT_CASES,
    ids=[case[0].__name__ for case in _WHAT_CASES],
)
def test_what_query(httpx_mock, func, service, fixture, profile_column):
    """Each WQP ``what_*`` wrapper requests its own service endpoint and returns the
    parsed DataFrame + metadata."""
    request_url = (
        f"https://www.waterqualitydata.us/data/{service}/Search?"
        "statecode=US%3A34&characteristicName=Chloride&mimeType=csv"
    )
    mock_request(httpx_mock, request_url, f"tests/data/{fixture}")
    df, md = func(statecode="US:34", characteristicName="Chloride")
    assert type(df) is DataFrame
    assert not df.empty
    assert profile_column in df.columns
    # Only get_results post-processes: the shared query path must return each
    # what_* response exactly as parsed, with no DateTime columns and no sort.
    with open(f"tests/data/{fixture}", encoding="utf-8") as text:
        assert_frame_equal(df, read_code_csv(text.read()))
    _assert_wqp_metadata(md, request_url)


def test_check_kwargs():
    """An unsupported mimetype raises ``NotImplementedError``; an unknown one
    raises ``ValueError``."""
    kwargs = {"mimeType": "geojson"}
    with pytest.raises(NotImplementedError):
        kwargs = _check_kwargs(kwargs)
    kwargs = {"mimeType": "foo"}
    with pytest.raises(ValueError):
        kwargs = _check_kwargs(kwargs)


@pytest.mark.parametrize("value", [True, "yes", "YES", "Yes"])
def test_check_kwargs_refuses_a_zip_archive(value):
    """WQP returns a zip archive for zip=yes, and the CSV parser cannot read it."""
    with pytest.raises(NotImplementedError, match="Omit zip"):
        _check_kwargs({"zip": value})


@pytest.mark.parametrize("value", [False, "no", 1])
def test_check_kwargs_keeps_zip_off(value):
    assert _check_kwargs({"zip": value})["zip"] == value


@pytest.mark.parametrize(
    "name", ["api_key", "x_api_key", "access_token", "password", "pat", "auth"]
)
def test_credential_shaped_wqp_kwargs_are_rejected(name):
    """WQP has the widest ``**kwargs`` passthrough in the package.

    Its ten getters forward whatever the caller names straight into the query
    string, so ``api_key=`` -- the plausible guess now that ``configure()``
    takes ``Configuration(api_key=...)`` -- would put a secret in a URL that
    clients, proxies and logs retain. Same predicate and same message as Water
    Data's ``**queryables`` guard, because it is the same mistake.
    """
    with pytest.raises(TypeError, match="Credentials cannot be passed"):
        _check_kwargs({name: "SECRET"})


@pytest.mark.parametrize(
    "name", ["siteid", "characteristicName", "statecode", "providers", "pCode"]
)
def test_real_wqp_filters_still_pass_through(name):
    """The denylist must not include names the portal defines."""
    assert _check_kwargs({name: "v"})[name] == "v"


def test_get_results_wqx3_preserves_user_dataProfile(httpx_mock):
    """A valid user-supplied WQX3.0 profile must not be overwritten.

    Regression: previously the `else` branch of the `dataProfile` validation
    triggered whenever the value was *not invalid*, including any valid
    user-supplied profile, overwriting it with 'fullPhysChem'.
    """
    request_url = (
        "https://www.waterqualitydata.us/wqx3/Result/search?"
        "siteid=UTAHDWQ_WQX-4993795&mimeType=csv&dataProfile=narrow"
    )
    response_file_path = "tests/data/wqp3_results.txt"
    mock_request(httpx_mock, request_url, response_file_path)

    df, _md = get_results(
        legacy=False, siteid="UTAHDWQ_WQX-4993795", dataProfile="narrow"
    )
    assert isinstance(df, DataFrame)
    sent = httpx_mock.get_requests()[-1]
    assert sent.url.params.get("dataProfile") == "narrow"


def _wqp_metadata(**parameters):
    """Build a ``WQP_Metadata`` from a lightweight mock response."""
    resp = mock.Mock(
        url="https://www.waterqualitydata.us/",
        elapsed=datetime.timedelta(seconds=0.01),
        headers={},
    )
    return WQP_Metadata(resp, **parameters)


def test_wqp_metadata_site_info_is_accessible_property():
    """B2 regression: ``WQP_Metadata.site_info`` was accidentally defined
    *inside* ``__init__`` (a discarded local function), so the attribute
    did not exist and accessing it fell through to
    ``BaseMetadata.site_info``, which raises ``NotImplementedError``. It
    must now be a real property that returns ``None`` (no site param)
    without raising."""
    assert isinstance(type(_wqp_metadata()).site_info, property)
    assert _wqp_metadata().site_info is None  # must NOT raise


def test_wqp_metadata_site_info_routes_to_what_sites(monkeypatch):
    """When the query included a ``siteid`` (WQP's site identifier),
    ``site_info`` delegates to ``wqp.what_sites`` with that identifier."""
    import dataretrieval.wqp as wqp_mod

    captured = {}

    def fake_what_sites(**kwargs):
        captured.update(kwargs)
        return "SENTINEL"

    monkeypatch.setattr(wqp_mod, "what_sites", fake_what_sites)
    assert _wqp_metadata(siteid="USGS-05427718").site_info == "SENTINEL"
    assert captured == {"siteid": "USGS-05427718"}
