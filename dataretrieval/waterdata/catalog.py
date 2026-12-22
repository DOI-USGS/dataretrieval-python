"""Item search over the Water Data STAC catalog.

The catalog at ``https://api.waterdata.usgs.gov/stac/v0`` indexes several
collections: ``ratings`` (RDB rating-curve files), and ``daily`` and
``continuous`` (one Parquet file set per monitoring location). Every getter
that reads the catalog searches it the same way (a CQL2-text ``filter``, a
STAC ``datetime`` interval, a ``bbox``, and the ``next`` link followed until it
runs out), so that pagination is defined once here, behind :func:`search`.

The catalog's firewall rejects a search URL over :data:`FIREWALL_URL_LIMIT`
characters. :func:`search` enforces that limit: it splits a long
``monitoring_location_id`` list across concurrent searches that each fit, and
raises before any request when the rest of the query cannot fit. A caller
passes its identifiers and expressions and never sizes a URL itself.

Each search names its collection. ``/search`` spans every collection, and an
unscoped search for one monitoring location returns that location's rating
files and its ``daily`` and ``continuous`` items together.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from typing import TYPE_CHECKING, Any
from urllib.parse import quote_plus

import httpx2
import pandas as pd

from dataretrieval.ogc import (
    DURATION_RE,
    coerce_to_list,
    cql_in_clause,
    cql_text_literal,
    format_api_dates,
    raise_for_non_200,
)
from dataretrieval.transport.http import _try_build, default_headers
from dataretrieval.transport.links import resolve_next_url
from dataretrieval.transport.pagination import paginated_call
from dataretrieval.waterdata.endpoints import ratings_catalog_url

if TYPE_CHECKING:
    from dataretrieval.transport.fanout import FanOut

__all__ = [
    "FIREWALL_URL_LIMIT",
    "MAX_PAGE_SIZE",
    "data_assets",
    "format_time",
    "found_items",
    "location_of",
    "search",
    "search_call",
]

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
    # ``coerce_to_list`` keeps a lone ``date``/``Timestamp`` whole.
    values = coerce_to_list(time, "time")
    if any(isinstance(v, str) and DURATION_RE.match(v) for v in values):
        raise ValueError(
            "ISO 8601 durations (e.g. 'P7D') are not supported in `time` "
            f"for the {service} service. Provide a date or interval instead."
        )
    return format_api_dates(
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


def _search_request(params: dict[str, Any]) -> httpx2.Request:
    url = f"{ratings_catalog_url()}/search"
    return httpx2.Request("GET", url, params=params, headers=default_headers(url))


def _searches(
    params: list[dict[str, Any]], *, ssl_check: bool, service: str
) -> FanOut[httpx2.Request]:
    """One ``/search`` per entry of *params*, as chunks of one fan-out.

    Every request goes to a single
    :func:`~dataretrieval.transport.pagination.paginated_call` call, so the
    searches run concurrently, and each follows its own ``next`` links until
    they run out. That pagination retries, reports progress, and raises a resumable
    interruption like every other multi-request path. Pages contain items rather
    than rows, so each page frame wraps the raw item dicts in a single
    ``feature`` column.
    """

    def parse_response(resp: httpx2.Response) -> tuple[pd.DataFrame, str | None]:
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

    async def follow_up(cursor: str, sess: httpx2.AsyncClient) -> httpx2.Response:
        return await sess.get(cursor, headers=default_headers(cursor))

    return paginated_call(
        [_search_request(p) for p in params],
        parse_response=parse_response,
        follow_up=follow_up,
        raise_for_status=raise_for_non_200,
        client_options={"verify": ssl_check},
        service=service,
        adapter="waterdata",
    )


def search(
    collection: str,
    monitoring_location_id: str | Iterable[str] | None = None,
    *,
    condition: str | None = None,
    time_str: str | None = None,
    bbox: list[float] | None = None,
    limit: int,
    ssl_check: bool,
    service: str,
    remedy: str = "",
) -> tuple[list[dict[str, Any]], httpx2.Response]:
    """Search one collection of the catalog and return every matching item.

    The filter is ``monitoring_location_id IN (...)`` joined by ``AND`` to the
    CQL2-text expression ``condition``. Either may be omitted; with neither,
    the search has no filter.

    ``limit`` is the page size, clamped to the service maximum. Each search
    follows its ``next`` link until it runs out, so a result larger than one
    page is not truncated (see :func:`_searches`). An identifier list too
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
        the getter's caller can take. A search by identifiers alone needs none,
        because its identifiers are split to fit.
    """
    call = search_call(
        collection,
        monitoring_location_id,
        condition=condition,
        time_str=time_str,
        bbox=bbox,
        limit=limit,
        ssl_check=ssl_check,
        service=service,
        remedy=remedy,
    )
    features, response = call.resume()
    return found_items(features), response


def search_call(
    collection: str,
    monitoring_location_id: str | Iterable[str] | None = None,
    *,
    condition: str | None = None,
    time_str: str | None = None,
    bbox: list[float] | None = None,
    limit: int,
    ssl_check: bool,
    service: str,
    remedy: str = "",
) -> FanOut[httpx2.Request]:
    """The call :func:`search` runs, for a caller that runs it with others.

    The parameters are the same. :func:`found_items` reads its frame.
    """
    base = _search_params(collection, limit, time_str=time_str, bbox=bbox)
    if monitoring_location_id is None:
        _require_url_fits(base, condition, remedy=remedy)
        params = [_with_filter(base, condition)]
    else:
        ids = _as_list(monitoring_location_id)
        params = [
            _with_filter(base, f)
            for f in _chunk_in_filters(ids, base, condition=condition, remedy=remedy)
        ]
    return _searches(params, ssl_check=ssl_check, service=service)


def found_items(features: pd.DataFrame) -> list[dict[str, Any]]:
    """The items in a search's frame, in request order.

    One that several of its searches returned is kept once.
    """
    # Every page frame is built with a ``feature`` column, and the combine
    # helpers preserve it, so the empty case needs no special branch.
    items = list(features["feature"])
    unique = {(item.get("collection"), item.get("id")): item for item in items}
    return list(unique.values())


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
    # httpx2 does not build a URL component over 64 KB.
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
        ids = cql_in_clause(_ID_PROPERTY, chunk, remedy=_ID_REMEDY)
        return f"{ids} AND {condition}" if condition else ids

    rest = _require_url_fits(base, build([]), remedy=remedy)
    budget = FIREWALL_URL_LIMIT - _URL_MARGIN - rest
    separator = _encoded_length(", ")

    chunks: list[list[str]] = [[]]
    used = 0
    for value in unique:
        cost = _encoded_length(cql_text_literal(value, remedy=_ID_REMEDY)) + separator
        if chunks[-1] and (used + cost - separator > budget or len(chunks[-1]) >= page):
            chunks.append([])
            used = 0
        chunks[-1].append(value)
        used += cost
    return [build(chunk) for chunk in chunks]
