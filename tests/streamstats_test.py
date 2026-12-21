"""Tests for ``dataretrieval.streamstats``."""

import copy
import json
import math
import re
from pathlib import Path

import pandas as pd
import pytest

import dataretrieval
from dataretrieval import streamstats
from dataretrieval._deprecation import REMOVALS
from dataretrieval.streamstats import (
    StreamstatsConfiguration,
    Watershed,
    get_watershed,
)

_DATA = Path(__file__).parent / "data"
# Trimmed from live responses for the documented NY sample point: the basin
# ring is cut to five vertices and the characteristics to two.
_DELINEATION = json.loads((_DATA / "streamstats_delineation.json").read_text())
_CHARACTERISTICS = json.loads(
    (_DATA / "streamstats_basin_characteristics.json").read_text()
)

_DELINEATE_URL = re.compile(
    r"^https://streamstats\.usgs\.gov/ss-delineate/v1/delineate/sshydro/NY\?"
)
_HYDRO_URL = "https://streamstats.usgs.gov/ss-hydro/v1/basin-characteristics/calculate"


def _mock_delineate(httpx_mock):
    httpx_mock.add_response(method="GET", url=_DELINEATE_URL, json=_DELINEATION)


def _mock_services(httpx_mock, characteristics=_CHARACTERISTICS):
    _mock_delineate(httpx_mock)
    httpx_mock.add_response(method="POST", url=_HYDRO_URL, json=characteristics)


def _posted_labels(httpx_mock):
    (post,) = httpx_mock.get_requests(method="POST")
    return json.loads(post.content)["bcrequest"]["bcLabels"]


def test_default_format_returns_the_raw_delineation(httpx_mock):
    """``format='geojson'`` sends one request, so it computes no characteristics."""
    _mock_delineate(httpx_mock)

    response = get_watershed("NY", -74.524, 43.939)

    assert response.json() == _DELINEATION
    (request,) = httpx_mock.get_requests()
    assert request.url.params["lat"] == "43.939"
    assert request.url.params["lon"] == "-74.524"


def test_object_format_delineates_and_computes_every_characteristic(httpx_mock):
    _mock_services(httpx_mock)

    watershed = get_watershed("NY", -74.524, 43.939, format="object")

    assert isinstance(watershed, Watershed)
    point = watershed.watershed_point["features"][0]["geometry"]
    assert point["type"] == "Point"
    basin = watershed.watershed_polygon["features"][0]["geometry"]
    assert basin["type"] == "Polygon"
    assert watershed.parameters == _CHARACTERISTICS
    assert watershed._workspaceID == ""
    # SS-Hydro computes from the whole delineation, with bcLabels set.
    (post,) = httpx_mock.get_requests(method="POST")
    body = json.loads(post.content)
    assert body["stateAbbreviation"] == "ny"
    assert body["bcrequest"]["wsresp"] == _DELINEATION["bcrequest"]["wsresp"]
    assert body["bcrequest"]["bcLabels"] == "*"


@pytest.mark.parametrize(
    ("basin_characteristics", "labels"),
    [
        (["DRNAREA", "FOREST"], "DRNAREA;FOREST"),
        # The StreamStats Services took a comma-separated string.
        ("DRNAREA, FOREST", "DRNAREA;FOREST"),
        ("DRNAREA,", "DRNAREA"),
    ],
)
def test_named_characteristics_are_sent_separated_by_semicolons(
    httpx_mock, basin_characteristics, labels
):
    _mock_services(httpx_mock)

    get_watershed(
        "NY",
        -74.524,
        43.939,
        basin_characteristics=basin_characteristics,
        format="object",
    )

    assert _posted_labels(httpx_mock) == labels


@pytest.mark.parametrize("basin_characteristics", [False, [], [" "], ""])
def test_no_characteristics_sends_only_the_delineation(
    httpx_mock, basin_characteristics
):
    _mock_delineate(httpx_mock)

    watershed = get_watershed(
        "NY",
        -74.524,
        43.939,
        basin_characteristics=basin_characteristics,
        format="object",
    )

    assert watershed.parameters == []
    assert len(httpx_mock.get_requests()) == 1


def _point_only():
    delineation = copy.deepcopy(_DELINEATION)
    (group,) = delineation["bcrequest"]["wsresp"]["featurecollection"]
    del group[1]
    return {"json": delineation}


@pytest.mark.parametrize(
    "body", [_point_only(), {"text": "<html>Down for maintenance</html>"}]
)
def test_a_response_with_no_delineation_raises_before_ss_hydro(httpx_mock, body):
    """A changed service response is a service failure, not a bad argument."""
    httpx_mock.add_response(method="GET", url=_DELINEATE_URL, **body)

    with pytest.raises(dataretrieval.DataRetrievalError, match="format='geojson'"):
        get_watershed("NY", -74.524, 43.939, format="object")
    assert httpx_mock.get_requests(method="POST") == []


@pytest.mark.parametrize(
    "body",
    [{"text": "<html>Down for maintenance</html>"}, {"json": {"detail": "Busy"}}],
)
def test_a_response_with_no_characteristics_raises(httpx_mock, body):
    _mock_delineate(httpx_mock)
    httpx_mock.add_response(method="POST", url=_HYDRO_URL, **body)

    with pytest.raises(
        dataretrieval.DataRetrievalError, match="basin_characteristics=False"
    ):
        get_watershed("NY", -74.524, 43.939, format="object")


def test_the_region_code_is_escaped_in_the_path(httpx_mock):
    httpx_mock.add_response(method="GET", json=_DELINEATION)

    get_watershed("NY?x=1", -74.524, 43.939)

    (request,) = httpx_mock.get_requests()
    assert request.url.raw_path.startswith(b"/ss-delineate/v1/delineate/sshydro/NY%3F")
    assert "x" not in request.url.params


_NOT_FOUND = {
    "name": "",
    "description": "",
    "code": "NOTACODE",
    "unit": "",
    "value": -999.0,
    "msg": "Basin Characteristic not found in database",
}


@pytest.mark.parametrize(
    "call",
    [
        lambda: get_watershed(
            "NY",
            -74.524,
            43.939,
            basin_characteristics=["DRNAREA", "NOTACODE"],
            format="object",
        ),
        lambda: get_watershed("NY", -74.524, 43.939, format="object"),
        lambda: Watershed("NY", -74.524, 43.939),
    ],
    ids=["named", "every", "constructor"],
)
def test_a_characteristic_ss_hydro_did_not_compute_is_nan_with_a_warning(
    httpx_mock, call
):
    """SS-Hydro reports an uncomputed code as -999; the others are kept."""
    _mock_services(httpx_mock, characteristics=[*_CHARACTERISTICS, _NOT_FOUND])

    with pytest.warns(
        UserWarning, match=r"NOTACODE \(Basin Characteristic not found"
    ) as record:
        watershed = call()

    assert record[0].filename == __file__
    *computed, not_found = watershed.parameters
    assert computed == _CHARACTERISTICS
    assert math.isnan(not_found["value"])
    assert not_found["msg"] == _NOT_FOUND["msg"]


def test_the_not_computed_warning_names_the_redirected_code_list(httpx_mock):
    mirror = "https://mirror.example/streamstats"
    httpx_mock.add_response(method="GET", json=_DELINEATION)
    httpx_mock.add_response(method="POST", json=[_NOT_FOUND])

    with dataretrieval.configure(StreamstatsConfiguration(base_url=mirror)):
        with pytest.warns(UserWarning) as record:
            get_watershed("NY", -74.524, 43.939, format="object")

    assert f"{mirror}/ss-hydro/v1/basin-characteristics/ny." in str(record[0].message)


def test_a_series_of_codes_names_the_characteristics(httpx_mock):
    """A column of codes, like the other getters accept, is not truth-tested."""
    _mock_services(httpx_mock)

    get_watershed(
        "NY",
        -74.524,
        43.939,
        basin_characteristics=pd.Series(["DRNAREA", "FOREST"]),
        format="object",
    )

    assert _posted_labels(httpx_mock) == "DRNAREA;FOREST"


@pytest.mark.parametrize("crs", [4326, "4326", "EPSG:4326"])
def test_wgs84_is_accepted(httpx_mock, crs):
    _mock_delineate(httpx_mock)
    assert get_watershed("NY", -74.524, 43.939, crs=crs).status_code == 200


@pytest.mark.parametrize("basin_characteristics", [["DRNAREA"], "DRNAREA"])
def test_characteristics_with_the_raw_response_raise_before_any_request(
    httpx_mock, basin_characteristics
):
    """The raw SS-Delineate response has no basin characteristics to return."""
    with pytest.raises(ValueError, match="Pass format='object'"):
        get_watershed(
            "NY", -74.524, 43.939, basin_characteristics=basin_characteristics
        )
    assert httpx_mock.get_requests() == []


@pytest.mark.parametrize(
    "call",
    [
        lambda: get_watershed("NY", -74.524, 43.939, basin_characteristics=True),
        lambda: get_watershed("NY", -74.524, 43.939, 4326, True),
    ],
    ids=["keyword", "positional"],
)
def test_every_characteristic_with_the_raw_response_only_warns(httpx_mock, call):
    """``includeparameters=True`` was the default, so passing it still works."""
    _mock_delineate(httpx_mock)

    with pytest.warns(UserWarning, match="has no effect") as record:
        response = call()

    assert record[0].filename == __file__
    assert response.json() == _DELINEATION


def test_no_characteristics_with_the_raw_response_is_accepted(httpx_mock, recwarn):
    _mock_delineate(httpx_mock)

    response = get_watershed("NY", -74.524, 43.939, basin_characteristics=False)

    assert response.json() == _DELINEATION
    assert len(recwarn) == 0


def test_the_former_default_includeparameters_still_works(httpx_mock):
    _mock_delineate(httpx_mock)
    with pytest.warns(DeprecationWarning, match="'includeparameters'"):
        with pytest.warns(UserWarning, match="has no effect"):
            response = get_watershed("NY", -74.524, 43.939, includeparameters=True)
    assert response.status_code == 200


def test_another_crs_raises_before_any_request(httpx_mock):
    with pytest.raises(ValueError, match="reproject the point to EPSG:4326"):
        get_watershed("NY", 586000, 4865000, crs=26918)
    assert httpx_mock.get_requests() == []


def test_flow_statistics_are_refused_before_any_request(httpx_mock):
    with pytest.raises(ValueError, match="National Streamflow Statistics"):
        get_watershed("NY", -74.524, 43.939, includeflowtypes=True)
    assert httpx_mock.get_requests() == []


@pytest.mark.parametrize(
    "option",
    [{"includeflowtypes": False}, {"includefeatures": True}, {"simplify": False}],
)
def test_a_streamstats_services_option_is_deprecated(httpx_mock, option):
    _mock_delineate(httpx_mock)
    (name,) = option
    horizon = REMOVALS["streamstats.get_watershed(retired parameters)"]

    with pytest.warns(DeprecationWarning, match=rf"\({name}=\).*{horizon}") as record:
        get_watershed("NY", -74.524, 43.939, **option)

    assert record[0].filename == __file__


@pytest.mark.parametrize(
    ("old", "new"),
    [("rcode", "region"), ("xlocation", "lon"), ("ylocation", "lat")],
)
def test_a_streamstats_services_name_still_works_with_a_warning(httpx_mock, old, new):
    """The names of the retired service map to SS-Delineate's names."""
    _mock_delineate(httpx_mock)
    point = {"region": "NY", "lon": -74.524, "lat": 43.939}
    point[old] = point.pop(new)
    horizon = REMOVALS["streamstats.get_watershed(renamed parameters)"]

    with pytest.warns(
        DeprecationWarning, match=rf"'{old}'.*{horizon}.*'{new}'"
    ) as record:
        response = get_watershed(**point)

    assert record[0].filename == __file__
    assert response.status_code == 200


def test_includeparameters_still_names_the_basin_characteristics(httpx_mock):
    _mock_services(httpx_mock)
    with pytest.warns(DeprecationWarning, match="'basin_characteristics'"):
        get_watershed(
            "NY", -74.524, 43.939, includeparameters=["DRNAREA"], format="object"
        )
    assert _posted_labels(httpx_mock) == "DRNAREA"


def test_an_old_and_a_new_name_for_one_parameter_raise(httpx_mock):
    with pytest.raises(TypeError, match="'rcode'.*'region'"):
        get_watershed(region="NY", rcode="NY", lon=-74.524, lat=43.939)
    assert httpx_mock.get_requests() == []


def test_the_watershed_constructor_takes_the_old_names(httpx_mock):
    _mock_services(httpx_mock)
    with pytest.warns(DeprecationWarning, match="'xlocation'") as record:
        Watershed("NY", xlocation=-74.524, lat=43.939)
    assert record[0].filename == __file__


def test_an_unknown_format_raises_before_any_request(httpx_mock):
    with pytest.raises(ValueError, match="'geojson', 'object', 'shape'"):
        get_watershed("NY", -74.524, 43.939, format="obj")
    assert httpx_mock.get_requests() == []


def test_shape_format_raises_not_implemented(httpx_mock):
    with pytest.raises(NotImplementedError):
        get_watershed("NY", -74.524, 43.939, format="shape")
    assert httpx_mock.get_requests() == []


@pytest.mark.parametrize(
    ("body", "message"),
    [
        (
            {"detail": "Delineation not allowed."},
            r": Delineation not allowed\. \(URL: ",
        ),
        (
            {"detail": [{"msg": "Input should be a number"}]},
            r": Input should be a number \(",
        ),
        (["not", "an", "object"], r"^HTTP 422 [\w ]+ \(URL: "),
    ],
)
def test_the_service_reason_is_in_the_error(httpx_mock, body, message):
    httpx_mock.add_response(url=_DELINEATE_URL, status_code=422, json=body)

    with pytest.raises(dataretrieval.HTTPError, match=message):
        get_watershed("NY", -74.524, 43.939)


def test_get_watershed_does_not_retry_a_rejected_query(httpx_mock, monkeypatch):
    """SS-Delineate responds to an unknown region code with a 500, so re-sending
    only multiplies load on a failing service and delays the caller's error."""
    import dataretrieval.transport.retry as retry

    httpx_mock.add_response(status_code=500)
    monkeypatch.setenv("API_USGS_RETRIES", "4")
    monkeypatch.setattr(retry, "_RETRY_BASE_BACKOFF", 0.0)
    monkeypatch.setattr(retry, "_RETRY_MAX_BACKOFF", 0.0)

    with pytest.raises(dataretrieval.ServiceUnavailable):
        get_watershed("XX", -74.524, 43.939)

    assert len(httpx_mock.get_requests()) == 1


@pytest.mark.parametrize(
    ("method", "url"), [("GET", _DELINEATE_URL), ("POST", _HYDRO_URL)]
)
def test_each_request_retries_a_transient_failure(httpx_mock, monkeypatch, method, url):
    import dataretrieval.transport.retry as retry

    httpx_mock.add_response(method=method, url=url, status_code=503)
    _mock_services(httpx_mock)
    monkeypatch.setenv("API_USGS_RETRIES", "1")
    monkeypatch.setattr(retry, "_RETRY_BASE_BACKOFF", 0.0)
    monkeypatch.setattr(retry, "_RETRY_MAX_BACKOFF", 0.0)

    watershed = get_watershed("NY", -74.524, 43.939, format="object")

    assert watershed.parameters == _CHARACTERISTICS
    assert len(httpx_mock.get_requests(method=method)) == 2


def test_a_base_url_redirects_both_services(httpx_mock):
    mirror = "https://mirror.example/streamstats"
    httpx_mock.add_response(method="GET", json=_DELINEATION)
    httpx_mock.add_response(method="POST", json=_CHARACTERISTICS)

    with dataretrieval.configure(StreamstatsConfiguration(base_url=mirror)):
        get_watershed("NY", -74.524, 43.939, format="object")

    get, post = httpx_mock.get_requests()
    assert str(get.url).startswith(f"{mirror}/ss-delineate/v1/delineate/sshydro/NY?")
    assert str(post.url) == f"{mirror}/ss-hydro/v1/basin-characteristics/calculate"


def test_from_streamstats_json_builds_independent_instances():
    """Each parse returns its own populated instance, with no shared class state."""
    w1 = Watershed.from_streamstats_json(_DELINEATION)
    w2 = Watershed.from_streamstats_json(_DELINEATION)
    w1.parameters.append({"code": "DRNAREA"})

    assert w1 is not w2
    assert w2.parameters == []


def test_a_streamstats_services_response_is_rejected():
    legacy = {"featurecollection": [], "parameters": [], "workspaceID": "WS"}
    with pytest.raises(ValueError, match="not an SS-Delineate response"):
        Watershed.from_streamstats_json(legacy)


def test_watershed_constructor_delineates_and_computes_every_characteristic(
    httpx_mock,
):
    _mock_services(httpx_mock)

    watershed = Watershed(region="NY", lon=-74.524, lat=43.939)

    assert watershed.parameters == _CHARACTERISTICS
    assert _posted_labels(httpx_mock) == "*"


def test_get_sample_watershed_uses_the_documented_sample_location(monkeypatch):
    """The sample helper exists so a new user can get a real object in one
    call; it must keep requesting the location the docstring documents."""
    captured = {}

    def fake_get_watershed(region, lon, lat, **kwargs):
        captured.update(region=region, lon=lon, lat=lat, format=kwargs.get("format"))
        return "sentinel"

    monkeypatch.setattr(streamstats, "get_watershed", fake_get_watershed)

    assert streamstats.get_sample_watershed() == "sentinel"
    assert captured == {
        "region": "NY",
        "lon": -74.524,
        "lat": 43.939,
        "format": "object",
    }


def test_download_workspace_is_deprecated_and_raises(httpx_mock):
    horizon = REMOVALS["streamstats.download_workspace"]
    with pytest.warns(DeprecationWarning, match=horizon):
        with pytest.raises(dataretrieval.DataRetrievalError, match="get_watershed"):
            streamstats.download_workspace("WS-ABC")
    assert httpx_mock.get_requests() == []


# --- live upstream monitor ---------------------------------------------------


@pytest.mark.live
def test_the_sample_point_still_delineates_and_computes_drainage_area():
    """Fails when SS-Delineate or SS-Hydro moves or changes its response shape."""
    watershed = get_watershed(
        "NY", -74.524, 43.939, basin_characteristics=["DRNAREA"], format="object"
    )

    basin = watershed.watershed_polygon["features"][0]["geometry"]
    assert basin["type"] == "Polygon"
    (drainage_area,) = watershed.parameters
    assert drainage_area["code"] == "DRNAREA"
    assert drainage_area["value"] > 0
