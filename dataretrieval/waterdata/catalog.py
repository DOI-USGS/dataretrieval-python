"""Item search over the Water Data STAC catalog.

The catalog at ``https://api.waterdata.usgs.gov/stac/v0`` indexes several
collections: ``ratings`` (RDB rating-curve files), and ``daily`` and
``continuous`` (one Parquet file set per monitoring location). Every getter
that reads the catalog searches it the same way (a CQL2-text ``filter``, a
STAC ``datetime`` interval, a ``bbox``, and the ``next`` link followed until it
runs out), so that pagination is defined once here, behind :func:`_search`.
:func:`search_items` is its public form: it returns the items in the form the
catalog returns them, and :func:`~dataretrieval.waterdata.bulk.get_urls`
flattens the same search to one row per file. Everything else here is internal.

The catalog's firewall rejects a search URL over :data:`FIREWALL_URL_LIMIT`
characters. :func:`_search` enforces that limit: it splits a long
``monitoring_location_id`` list across concurrent searches that each fit, and
raises before any request when the rest of the query cannot fit. A caller
passes its identifiers and expressions and never sizes a URL itself.

Each search names its collection. ``/search`` spans every collection, and an
unscoped search for one monitoring location returns that location's rating
files and its ``daily`` and ``continuous`` items together.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from typing import Any
from urllib.parse import quote_plus

import httpx
import pandas as pd

from dataretrieval._response_metadata import BaseMetadata
from dataretrieval._validation import render_options, require_argument, require_one_of
from dataretrieval.ogc.dates import _DURATION_RE, _coerce_to_list, _format_api_dates
from dataretrieval.ogc.errors import _raise_for_non_200
from dataretrieval.ogc.filters import _cql_in_clause, _cql_text_literal
from dataretrieval.ogc.planning import _try_build
from dataretrieval.ogc.requests import _check_monitoring_location_id
from dataretrieval.transport.http import default_headers
from dataretrieval.transport.links import resolve_next_url
from dataretrieval.transport.pagination import run_paginated
from dataretrieval.waterdata.endpoints import ratings_catalog_url
from dataretrieval.waterdata.utils import _with_state

#: Only what a caller of the library should use. The un-underscored helpers
#: below are shared with the sibling modules that read the catalog and are not
#: part of the public surface.
__all__ = ["search_items"]

#: The largest page ``/search`` serves.
MAX_PAGE_SIZE = 10000

#: The longest ``/search`` URL, in characters, that the catalog's firewall accepts.
#: Measured by bisection on 2026-11-22: a GET of 2,094 characters is served and
#: one of 2,095 is answered with HTTP 403 and an HTML "Forbidden" page. The
#: firewall counts the whole URL, so the endpoint, ``collections``, ``limit``,
#: ``datetime``, ``bbox`` and the caller's ``filter`` all share it.
FIREWALL_URL_LIMIT = 2094

#: Characters kept free below :data:`FIREWALL_URL_LIMIT`, so that a small
#: difference in how a client escapes a query cannot push a request over.
_URL_MARGIN = 64

#: The collections :func:`search_items` can search.
_COLLECTIONS = ("daily", "continuous", "ratings")

#: The location arguments ``ratings`` items can be selected by. The collection
#: is queryable by ``agency_code`` and ``monitoring_location_id`` (verified
#: against ``/collections/ratings/queryables`` on 2026-12-02); the other
#: location properties exist on ``daily`` and ``continuous`` items only.
_RATINGS_LOCATION_ARGUMENTS = ("agency_code",)

_ID_PROPERTY = "monitoring_location_id"
_ID_REMEDY = "Pass an 'AGENCY-ID' id, e.g., 'USGS-01646500'."


def location_of(item: dict[str, Any]) -> str:
    """The monitoring location a catalog item describes."""
    return str(item.get("properties", {}).get(_ID_PROPERTY, item.get("id")))


def data_assets(
    items: Iterable[dict[str, Any]],
) -> Iterator[tuple[dict[str, Any], str, str]]:
    """``(item, asset name, href)`` for each data file the items list."""
    for item in items:
        for name, asset in item.get("assets", {}).items():
            if "data" in asset.get("roles", []) and asset.get("href"):
                yield item, name, asset["href"]


def format_time(time: Any, *, service: str) -> str | None:
    """Return *time* as a STAC ``datetime`` interval, or ``None`` if not given.

    ``service`` names the catalog collection in the error message, because
    the caller called a getter for it, not this helper.

    Raises
    ------
    ValueError
        For an ISO 8601 duration, which the catalog does not accept, or for a
        value that is not a date.
    """
    if time is None:
        return None
    # ``_coerce_to_list`` keeps a lone ``date``/``Timestamp`` whole.
    values = _coerce_to_list(time, "time")
    if any(isinstance(v, str) and _DURATION_RE.match(v) for v in values):
        raise ValueError(
            "ISO 8601 durations (e.g. 'P7D') are not supported in `time` "
            f"for the {service} service. Provide a date or interval instead."
        )
    return _format_api_dates(
        time,
        name="time",
        single_value_hint="an instant ('2020-01-01')",
        # The STAC firewall rejects ``datetime=../2026-01-01`` with HTTP
        # 403; STAC treats an empty start (``/2026-01-01``) as open.
        open_start="",
    )


def _search_params(
    collection: str,
    limit: int,
    *,
    time_str: str | None,
    bbox: list[float] | None,
) -> dict[str, Any]:
    """The query parameters every ``/search`` request of one search shares."""
    query_params: dict[str, Any] = {
        "collections": collection,
        "limit": min(limit, MAX_PAGE_SIZE),
    }
    if time_str is not None:
        query_params["datetime"] = time_str
    if bbox is not None:
        query_params["bbox"] = ",".join(map(str, bbox))
    return query_params


def _with_filter(base: dict[str, Any], filter_str: str | None) -> dict[str, Any]:
    """``base`` with ``filter_str`` as its ``filter``, if there is one."""
    return base if filter_str is None else {**base, "filter": filter_str}


def _search_request(params: dict[str, Any]) -> httpx.Request:
    url = f"{ratings_catalog_url()}/search"
    return httpx.Request("GET", url, params=params, headers=default_headers(url))


def _run_search(
    params: list[dict[str, Any]], *, ssl_check: bool, service: str
) -> tuple[list[dict[str, Any]], httpx.Response]:
    """Run one ``/search`` per entry of *params*, as chunks of one fan-out.

    Every request goes to a single
    :func:`~dataretrieval.transport.pagination.run_paginated` call, so the
    searches run concurrently, and each follows its own ``next`` links until
    they run out. That pagination retries, reports progress, and raises a resumable
    interruption like every other multi-request path. Pages contain items rather
    than rows, so each page frame wraps the raw item dicts in a single
    ``feature`` column.

    Returns the items of every search, in request order, and the aggregate
    response, from which a getter builds its metadata.
    """

    def parse_response(resp: httpx.Response) -> tuple[pd.DataFrame, str | None]:
        body = resp.json()
        page = pd.DataFrame({"feature": body.get("features", [])})
        # The STAC ``next`` link is a complete GET href that includes the
        # limit/filter/bbox and a continuation token, so it becomes the
        # cursor verbatim. The href is response data, so the shared safety
        # policy checks it before it becomes a request. A link
        # to another host would send this request's API key to a host
        # other than the authorized one, and one with ``user:pass@`` would
        # produce an ``Authorization: Basic`` header the caller never configured.
        href = next(
            (lnk["href"] for lnk in body.get("links", []) if lnk.get("rel") == "next"),
            None,
        )
        cursor = None if href is None else resolve_next_url(href, resp, service=service)
        return page, cursor

    async def follow_up(cursor: str, sess: httpx.AsyncClient) -> httpx.Response:
        return await sess.get(cursor, headers=default_headers(cursor))

    df, response = run_paginated(
        [_search_request(p) for p in params],
        parse_response=parse_response,
        follow_up=follow_up,
        raise_for_status=_raise_for_non_200,
        client_options={"verify": ssl_check},
        service=service,
        adapter="waterdata",
    )
    # Every page frame is built with a ``feature`` column, and the combine
    # helpers preserve it, so the empty case needs no special branch.
    return list(df["feature"]), response


def _search(
    collection: str | Sequence[str],
    monitoring_location_id: str | Iterable[str] | None = None,
    *,
    condition: str | None = None,
    time_str: str | None = None,
    bbox: list[float] | None = None,
    limit: int,
    ssl_check: bool,
    service: str,
    remedy: str,
) -> tuple[list[dict[str, Any]], httpx.Response]:
    """Search the catalog, one scoped search per collection, and return the items.

    ``collection`` is one name or several. Each collection is searched on its
    own, because ``/search`` spans every collection and an unscoped search
    returns items the caller did not ask for. All the searches, for every
    collection and every identifier chunk, run as concurrent chunks of one
    fan-out, and the items come back in collection order.

    The filter is ``monitoring_location_id IN (...)`` joined by ``AND`` to the
    CQL2-text expression ``condition``. Either may be omitted; with neither,
    the search has no filter.

    ``limit`` is the page size, clamped to the service maximum. Each search
    follows its ``next`` link until it runs out, so a result larger than one
    page is not truncated (see :func:`_run_search`). An identifier list too
    long for one URL is split across searches that run concurrently, and an
    item that more than one of them returned is kept once.

    Returns the items and the aggregate response, from which a getter builds
    its metadata.

    Raises
    ------
    ValueError
        Before any request, if the query without identifiers is already over
        :data:`FIREWALL_URL_LIMIT`, or an identifier cannot be written as a
        CQL-text literal. ``remedy`` ends the first message with the action
        the getter's caller can take.
    """
    collections = [collection] if isinstance(collection, str) else list(collection)
    # The URL differs between collections only by the name's length, so the
    # longest name sizes every search.
    base = _search_params(
        max(collections, key=len), limit, time_str=time_str, bbox=bbox
    )
    if monitoring_location_id is None:
        _require_url_fits(base, condition, remedy=remedy)
        filters: list[str | None] = [condition]
    else:
        ids = _as_list(monitoring_location_id)
        filters = [*_chunk_in_filters(ids, base, condition=condition, remedy=remedy)]
    params = [
        _with_filter({**base, "collections": c}, f)
        for c in collections
        for f in filters
    ]
    items, response = _run_search(params, ssl_check=ssl_check, service=service)
    if len(params) > 1:
        unique = {(item.get("collection"), item.get("id")): item for item in items}
        items = list(unique.values())
    return items, response


def _clause(name: str, values: list[str], remedy: str) -> str:
    """``name = 'v'`` for one value, ``name IN ('a', 'b')`` for several."""
    if len(values) == 1:
        return f"{name} = {_cql_text_literal(str(values[0]), remedy=remedy)}"
    return _cql_in_clause(name, values, remedy=remedy)


def _given(named: dict[str, Any]) -> dict[str, list[str]]:
    """The entries of *named* that have a value, as lists, without ``None`` or empty."""
    lists = {
        name: [] if value is None else _as_list(value) for name, value in named.items()
    }
    return {name: values for name, values in lists.items() if values}


def _location_filter(filter: str | None, named: dict[str, Any]) -> str | None:
    """The location arguments and ``filter`` as one CQL2-text expression.

    *named* maps each location argument to what the caller passed, and its
    order is the order of the clauses. ``state`` is resolved to a
    ``state_code`` first. Each given argument is ``name = 'v'`` or
    ``name IN ('a', 'b')``, matched exactly. The clauses and the caller's
    ``filter`` are joined by ``AND``; the filter is parenthesized so an ``OR``
    in it stays inside it. ``None`` when nothing was given. A ``None`` or empty
    value counts as not given.

    Raises
    ------
    ValueError
        For an unrecognized ``state``, ``state`` together with ``state_code``
        or ``state_name``, or a value no CQL-text literal can represent.
    """
    parts = [
        _clause(name, values, f"Remove that value from `{name}`.")
        for name, values in _given(
            _with_state(named, to="fips", into="state_code")
        ).items()
    ]
    if filter is not None and filter.strip():
        parts.append(f"({filter})")
    return " AND ".join(parts) or None


def search_items(
    collection: str | Iterable[str],
    *,
    monitoring_location_id: str | Iterable[str] | None = None,
    agency_code: str | Iterable[str] | None = None,
    state: str | Iterable[str] | None = None,
    state_code: str | Iterable[str] | None = None,
    state_name: str | Iterable[str] | None = None,
    county_code: str | Iterable[str] | None = None,
    county_name: str | Iterable[str] | None = None,
    site_type_code: str | Iterable[str] | None = None,
    site_type: str | Iterable[str] | None = None,
    hydrologic_unit_code: str | Iterable[str] | None = None,
    time: Any = None,
    bbox: list[float] | None = None,
    filter: str | None = None,
    limit: int = MAX_PAGE_SIZE,
    ssl_check: bool = True,
) -> tuple[list[dict[str, Any]], BaseMetadata]:
    """Search the Water Data STAC catalog and return the matching items.

    The counterpart of R dataRetrieval's ``search_stac``. Each item is returned
    in the form the catalog returns it: a GeoJSON Feature ``dict`` with ``id``,
    ``collection``, ``geometry``, ``properties`` and ``assets``, where
    ``assets`` maps an asset name to its ``href``, ``type``, ``roles`` and
    other fields. Nothing is downloaded.
    :func:`dataretrieval.waterdata.bulk.get_urls` runs the same search for the
    ``daily`` and ``continuous`` collections and flattens it to one row per
    Parquet file.

    Select items by monitoring location (``monitoring_location_id`` or the
    named location arguments such as ``state`` and ``site_type_code``) or with
    a CQL2 ``filter``. Each collection is searched on its own, so a call
    naming several collections sends one search per collection, concurrently,
    and returns their items in the order the collections were named.

    The search is sent the key from the ``stac_api_key`` setting when it is
    set, else ``api_key``, and counts against that key's hourly rate limit.

    Parameters
    ----------
    collection : {"daily", "continuous", "ratings"} or iterable of them
        Which collection or collections to search.
    monitoring_location_id : string or iterable of strings, optional
        One or more identifiers in ``AGENCY-ID`` form (e.g.
        ``"USGS-01646500"``). If omitted, the other filters select the
        monitoring locations.
    agency_code : string or iterable of strings, optional
        The agency that is reporting the data. Agency codes are fixed values
        assigned by the National Water Information System (NWIS).
    state : string or iterable of strings, optional
        State/territory filter (the recommended parameter). Accepts a full name
        (``"Wisconsin"``), a two-letter postal code (``"WI"``), or a two-digit
        ANSI/FIPS code (``"55"``). A dataretrieval argument rather than a
        catalog field: it is sent as ``state_code``. Cannot be combined with
        ``state_code`` or ``state_name``.
    state_code : string or iterable of strings, optional
        State code. A two-digit ANSI code (formerly FIPS code) as defined by
        the American National Standards Institute, to define States and
        equivalents. The Mexican states have US state codes ranging from 81-86
        and Canadian provinces have state codes ranging from 90-98.
    state_name : string or iterable of strings, optional
        The name of the state or state equivalent in which the monitoring location
        is located.
    county_code : string or iterable of strings, optional
        The code for the county or county equivalent (parish, borough, etc.) in which
        the monitoring location is located. A `lookup table
        <https://help.waterdata.usgs.gov/code/county_query?fmt=html>`__ is available.
    county_name : string or iterable of strings, optional
        The name of the county or county equivalent (parish, borough, etc.) in which
        the monitoring location is located. A `lookup table
        <https://help.waterdata.usgs.gov/code/county_query?fmt=html>`__ is available.
    site_type_code : string or iterable of strings, optional
        A code describing the hydrologic setting of the monitoring location.
    site_type : string or iterable of strings, optional
        A description of the hydrologic setting of the monitoring location.
    hydrologic_unit_code : string or iterable of strings, optional
        A unique hydrologic unit code (HUC) of two to eight digits. The match is
        exact, as in :func:`~dataretrieval.waterdata.get_monitoring_locations`,
        not by prefix: ``"07090002"`` selects only locations whose code is that
        HUC8. For every location inside a HUC8, pass
        ``filter="hydrologic_unit_code LIKE '07090002%'"``.
    time : string, date, datetime, or pandas.Timestamp, or a list of them, optional
        Keep only items whose records overlap this interval: a single instant,
        an interval (``"start/end"``, optionally half-bounded with ``..``), or a
        list of two values with ``None`` for an open end. A naive value is UTC.
        ISO 8601 durations (``"P1M"``) are not supported.
    bbox : list of numbers, optional
        Only items inside the bounding box ``[xmin, ymin, xmax, ymax]``, in
        longitude and latitude (CRS 4326).
    filter : string, optional
        A CQL2-text expression over the collection's queryable properties.
        Combined with the other arguments by ``AND``; it is parenthesized
        first, so an ``OR`` stays inside it. The catalog rejects a property
        the collection does not have.
    limit : int, default 10000
        Page size of the catalog search, capped at 10000. Every page is
        fetched, so this does not cap the number of items returned.
    ssl_check : bool, default True
        Verify the server's TLS certificate.

    Returns
    -------
    items : list of dict
        The catalog items, unchanged, in the order of ``collection``.
    md : BaseMetadata
        Metadata of the catalog search. With several collections, the URL is
        the first search's, the time is the sum of every search's, and the
        headers are those of the response with the lowest remaining quota.

    Raises
    ------
    ValueError
        For a ``collection`` other than ``"daily"``, ``"continuous"`` or
        ``"ratings"``, a location argument other than ``monitoring_location_id``
        and ``agency_code`` together with ``"ratings"``, an ISO 8601 duration
        or non-date in ``time``, a malformed ``monitoring_location_id``, an
        unrecognized ``state``, ``state`` together with ``state_code`` or
        ``state_name``, a value no CQL-text literal can represent, or a search too
        long for one URL.
    DataRetrievalError
        The typed subclass for an HTTP error response from the catalog, or
        :class:`~dataretrieval.exceptions.NetworkError` if a request can't
        reach the service in a way retrying cannot fix.
    FanOutInterrupted
        A transient failure (429 / 5xx / timeout) was not resolved by the
        built-in retries. ``exc.call.resume()`` finishes the search.

    Notes
    -----
    ``ratings`` items are queryable by ``agency_code`` and
    ``monitoring_location_id`` only, so the other location arguments are
    rejected for it. To select rating files by state, search ``daily`` for the
    locations, then pass their ``monitoring_location_id`` values here.

    A client such as ``pystac`` can read an item: ``pystac.Item.from_dict(item)``
    converts one.

    Examples
    --------
    .. code::

        >>> # The daily-value items of Ohio stream gages
        >>> items, md = dataretrieval.waterdata.catalog.search_items(
        ...     "daily", state="Ohio", site_type_code="ST"
        ... )
        >>> items[0]["assets"]["data"]["href"]

        >>> # One location's rating-curve items
        >>> items, md = dataretrieval.waterdata.catalog.search_items(
        ...     "ratings", monitoring_location_id="USGS-01646500"
        ... )

    """
    collections = _validated_collections(collection)
    monitoring_location_id = _check_monitoring_location_id(monitoring_location_id)
    named = {
        "state": state,
        "state_code": state_code,
        "state_name": state_name,
        "agency_code": agency_code,
        "county_code": county_code,
        "county_name": county_name,
        "site_type_code": site_type_code,
        "site_type": site_type,
        "hydrologic_unit_code": hydrologic_unit_code,
    }
    if "ratings" in collections:
        _require_ratings_filters(named)
    time_str = format_time(time, service="catalog search")
    condition = _location_filter(filter, named)
    items, response = _search(
        collections,
        monitoring_location_id,
        condition=condition,
        time_str=time_str,
        bbox=bbox,
        limit=limit,
        ssl_check=ssl_check,
        service=", ".join(collections),
        remedy=(
            "Shorten `filter`, `time` or `bbox`, or split the call into several "
            "calls, each with a shorter `filter` or fewer `monitoring_location_id` "
            "values."
        ),
    )
    return items, BaseMetadata(response)


def _validated_collections(collection: str | Iterable[str]) -> list[str]:
    """The distinct collection names, in the order given; ``ValueError`` if bad."""
    given = [] if collection is None else _as_list(collection)
    names = require_argument(
        "collection",
        list(dict.fromkeys(given)) or None,
        remedy=f"Pass one or more of {render_options(_COLLECTIONS)}.",
    )
    for name in names:
        require_one_of(name, _COLLECTIONS, name="collection")
    return names


def _require_ratings_filters(named: dict[str, Any]) -> None:
    """Reject location arguments the ``ratings`` collection cannot be queried by.

    Called before any request, so a search the catalog would reject, or return
    nothing for, uses no quota. An empty value counts as not given, as in
    :func:`_location_filter`.
    """
    unsupported = [
        name for name in _given(named) if name not in _RATINGS_LOCATION_ARGUMENTS
    ]
    if unsupported:
        names = ", ".join(f"`{name}`" for name in unsupported)
        raise ValueError(
            f"The 'ratings' collection cannot be selected by {names}: it is "
            "queryable by `monitoring_location_id` and `agency_code` only. "
            "Search 'daily' with these arguments for the locations, then pass "
            "their `monitoring_location_id` values with collection='ratings'."
        )


def _as_list(value: str | Iterable[str]) -> list[str]:
    """Normalize a string or iterable-of-strings to a list."""
    return [value] if isinstance(value, str) else list(value)


def _require_url_fits(
    base: dict[str, Any], filter_str: str | None, *, remedy: str
) -> int:
    """The length of the search ``base`` with *filter_str*; ``ValueError`` if over.

    Called before any request, because the firewall responds to an over-long URL with
    an HTTP 403 that names no cause. ``remedy`` ends the message with the
    action the caller can take.
    """
    # httpx does not build a URL component over 64 KB.
    request = _try_build(_search_request, {"params": _with_filter(base, filter_str)})
    length = None if request is None else len(str(request.url))
    if length is None or length > FIREWALL_URL_LIMIT:
        size = "over 64 KB" if length is None else f"{length:,} characters"
        raise ValueError(
            f"The catalog search URL would be {size}, and the Water Data "
            f"catalog accepts at most {FIREWALL_URL_LIMIT:,} characters. {remedy}"
        )
    return length


def _encoded_length(text: str) -> int:
    return len(quote_plus(text))


def _chunk_in_filters(
    ids: Iterable[str],
    base: dict[str, Any],
    *,
    condition: str | None,
    remedy: str,
) -> list[str]:
    """Split a ``monitoring_location_id IN (...)`` search into filters that fit.

    One filter is returned per chunk of the search, each of the form
    ``monitoring_location_id IN ('a', 'b') AND {condition}``. A chunk contains as many
    ids as keep the URL within :data:`FIREWALL_URL_LIMIT` less a small margin,
    sized by each id's URL-encoded length (ids run 13 to 21 characters), and
    at most one page of them, so one page contains a chunk. A repeated
    id is sent once. An empty *ids* gives one filter with an empty list, as
    before.

    ``condition`` and the rest of the search, ``base``, are counted too.

    Raises
    ------
    ValueError
        If everything but the ids already leaves no room for one id, or an id
        cannot be written as a CQL-text literal. ``remedy`` ends the message.
    """
    unique = list(dict.fromkeys(str(i) for i in ids))
    page = max(1, base["limit"])

    def build(chunk: Sequence[str]) -> str:
        ids = _cql_in_clause(_ID_PROPERTY, chunk, remedy=_ID_REMEDY)
        return f"{ids} AND {condition}" if condition else ids

    rest = _require_url_fits(base, build([]), remedy=remedy)
    budget = FIREWALL_URL_LIMIT - _URL_MARGIN - rest
    separator = _encoded_length(", ")

    chunks: list[list[str]] = [[]]
    used = 0
    for value in unique:
        cost = _encoded_length(_cql_text_literal(value, remedy=_ID_REMEDY)) + separator
        if chunks[-1] and (used + cost - separator > budget or len(chunks[-1]) >= page):
            chunks.append([])
            used = 0
        chunks[-1].append(value)
        used += cost
    return [build(chunk) for chunk in chunks]
