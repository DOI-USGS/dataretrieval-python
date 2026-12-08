"""``waterdata.catalog.search_items``: the raw items of the STAC catalog."""

import inspect
import re
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from dataretrieval._response_metadata import BaseMetadata
from dataretrieval.waterdata import catalog
from dataretrieval.waterdata.bulk import get_urls
from dataretrieval.waterdata.catalog import search_items

SEARCH = "https://api.waterdata.usgs.gov/stac/v0/search"
SEARCH_RE = re.compile(rf"^{re.escape(SEARCH)}(\?.*)?$")


def _item(collection, site, **extra):
    return {
        "type": "Feature",
        "id": f"{collection}-{site}",
        "collection": collection,
        "geometry": {"type": "Point", "coordinates": [-77.0, 38.9]},
        "properties": {"monitoring_location_id": site},
        "assets": {
            "data": {
                "href": f"https://example.test/{collection}/{site}.parquet",
                "type": "application/vnd.apache.parquet",
                "roles": ["data"],
                "unexpected": "kept",
            }
        },
        **extra,
    }


def _queries(httpx_mock):
    return [
        parse_qs(urlsplit(str(request.url)).query)
        for request in httpx_mock.get_requests()
    ]


def _respond_by_collection(httpx_mock, items_by_collection):
    """Respond to each search with the items of the collection it names."""

    def respond(request):
        (name,) = parse_qs(urlsplit(str(request.url)).query)["collections"]
        return httpx.Response(200, json={"features": items_by_collection[name]})

    httpx_mock.add_callback(respond, url=SEARCH_RE, is_reusable=True)


def test_the_public_surface_is_search_items_alone():
    assert catalog.__all__ == ["search_items"]


def test_items_are_returned_exactly_as_the_catalog_served_them(httpx_mock):
    served = [_item("daily", "USGS-01"), _item("daily", "USGS-02")]
    httpx_mock.add_response(url=SEARCH_RE, json={"features": served})

    items, md = search_items("daily", monitoring_location_id=["USGS-01", "USGS-02"])

    assert items == served
    assert isinstance(md, BaseMetadata)
    assert md.url.startswith(SEARCH)


def test_a_collection_sends_one_scoped_search(httpx_mock):
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []})

    items, _ = search_items("daily", state="Ohio", site_type_code="ST")

    assert items == []
    (query,) = _queries(httpx_mock)
    assert query["collections"] == ["daily"]
    assert query["filter"] == ["state_code = '39' AND site_type_code = 'ST'"]
    assert query["limit"] == ["10000"]


def test_several_collections_search_each_on_its_own_and_keep_their_order(httpx_mock):
    _respond_by_collection(
        httpx_mock,
        {
            "daily": [_item("daily", "USGS-01")],
            "continuous": [_item("continuous", "USGS-01")],
            "ratings": [_item("ratings", "USGS-01")],
        },
    )

    items, md = search_items(
        ["ratings", "daily", "continuous"], monitoring_location_id="USGS-01"
    )

    assert [item["collection"] for item in items] == ["ratings", "daily", "continuous"]
    queries = _queries(httpx_mock)
    assert sorted(q["collections"][0] for q in queries) == [
        "continuous",
        "daily",
        "ratings",
    ]
    assert all(
        q["filter"] == ["monitoring_location_id IN ('USGS-01')"] for q in queries
    )
    assert isinstance(md, BaseMetadata)


def test_a_repeated_collection_is_searched_once(httpx_mock):
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []})

    search_items(("daily", "daily"))

    assert len(httpx_mock.get_requests()) == 1


def test_the_same_location_in_two_collections_is_two_items(httpx_mock):
    """Items are de-duplicated by collection and id, so one location's ``daily``
    and ``ratings`` items both survive."""
    _respond_by_collection(
        httpx_mock,
        {
            "daily": [_item("daily", "USGS-01")],
            "ratings": [_item("ratings", "USGS-01")],
        },
    )

    items, _ = search_items(["daily", "ratings"], monitoring_location_id="USGS-01")

    assert [item["id"] for item in items] == ["daily-USGS-01", "ratings-USGS-01"]


def test_clauses_are_anded_with_the_parenthesized_filter_and_the_ids(httpx_mock):
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []})

    search_items(
        "daily",
        monitoring_location_id="USGS-01",
        state="OH",
        site_type_code="ST",
        filter="county_code = '035' OR county_code = '093'",
        time=["2004-01-01", None],
        bbox=[-85.0, 38.0, -80.0, 42.0],
    )

    (query,) = _queries(httpx_mock)
    assert query["filter"] == [
        "monitoring_location_id IN ('USGS-01') AND "
        "state_code = '39' AND site_type_code = 'ST' AND "
        "(county_code = '035' OR county_code = '093')"
    ]
    assert query["datetime"] == ["2004-01-01T00:00:00Z/.."]
    assert query["bbox"] == ["-85.0,38.0,-80.0,42.0"]


def test_ratings_can_be_selected_by_location_id_and_agency(httpx_mock):
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []})

    search_items("ratings", monitoring_location_id="USGS-01646500", agency_code="USGS")

    (query,) = _queries(httpx_mock)
    assert query["collections"] == ["ratings"]
    assert query["filter"] == [
        "monitoring_location_id IN ('USGS-01646500') AND agency_code = 'USGS'"
    ]


@pytest.mark.parametrize("collection", ["ratings", ["daily", "ratings"]])
def test_ratings_refuses_a_filter_it_cannot_be_queried_by_before_any_request(
    httpx_mock, collection
):
    with pytest.raises(ValueError, match="`state`, `site_type_code`") as exc:
        search_items(collection, state="OH", site_type_code="ST", agency_code="USGS")

    message = str(exc.value)
    assert "`monitoring_location_id` and `agency_code` only" in message
    assert "collection='ratings'" in message
    assert httpx_mock.get_requests() == []


def test_an_empty_unsupported_argument_is_not_refused_for_ratings(httpx_mock):
    httpx_mock.add_response(url=SEARCH_RE, json={"features": []})

    search_items("ratings", state_code=[], county_name=None)

    assert len(httpx_mock.get_requests()) == 1


def test_a_bad_collection_names_the_valid_ones_before_any_request(httpx_mock):
    with pytest.raises(
        ValueError, match="collection.*'daily', 'continuous', 'ratings'"
    ):
        search_items(["daily", "peaks"])
    assert httpx_mock.get_requests() == []


@pytest.mark.parametrize("missing", [None, [], ()])
def test_no_collection_is_refused(httpx_mock, missing):
    with pytest.raises(ValueError, match="collection is required"):
        search_items(missing)
    assert httpx_mock.get_requests() == []


def test_a_duration_is_refused_before_any_request(httpx_mock):
    with pytest.raises(ValueError, match=r"durations.*not supported"):
        search_items("daily", time="P7D")
    assert httpx_mock.get_requests() == []


def test_every_page_is_followed_for_each_collection(httpx_mock):
    next_href = f"{SEARCH}?collections=daily&token=2"
    httpx_mock.add_response(
        url=re.compile(r".*collections=daily&limit.*|.*collections=daily$"),
        json={
            "features": [_item("daily", "USGS-01")],
            "links": [{"rel": "next", "href": next_href}],
        },
    )
    httpx_mock.add_response(
        url=next_href, json={"features": [_item("daily", "USGS-02")]}
    )

    items, _ = search_items("daily")

    assert [item["id"] for item in items] == ["daily-USGS-01", "daily-USGS-02"]


def test_search_items_signature_has_one_required_argument():
    parameters = inspect.signature(search_items).parameters.values()
    required = [p.name for p in parameters if p.default is p.empty]
    positional = [p.name for p in parameters if p.kind is p.POSITIONAL_OR_KEYWORD]
    assert required == positional == ["collection"]


def test_get_urls_flattens_the_items_search_items_returns(httpx_mock):
    httpx_mock.add_response(
        url=SEARCH_RE,
        json={"features": [_item("daily", "USGS-02"), _item("daily", "USGS-01")]},
        is_reusable=True,
    )

    items, _ = search_items("daily", state="OH")
    files, _ = get_urls("daily", state="OH")

    assert list(files["monitoring_location_id"]) == ["USGS-01", "USGS-02"]
    assert sorted(files["url"]) == sorted(
        item["assets"]["data"]["href"] for item in items
    )
