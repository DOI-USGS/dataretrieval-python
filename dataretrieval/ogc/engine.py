"""Generic OGC API engine shared by the Water Data and NGWMN getters.

This module contains OGC API Features orchestration: OGC cursor/response
strategies and the chunked fetch entry point :func:`get_ogc_data`. Generic
pagination and sync dispatch are in :mod:`dataretrieval.transport`; request
construction is in :mod:`~dataretrieval.ogc.requests`. The surrounding
concerns are in sibling modules this one composes, each with its own reason
to change: :mod:`~dataretrieval.ogc.dates` (time-parameter marshalling),
:mod:`~dataretrieval.ogc.errors` (HTTP error mapping), and
:mod:`~dataretrieval.ogc.shaping` (GeoJSON features to DataFrame and result
finalization). It contains no Water-Data-specific constants,
so a sibling package (e.g. NGWMN) can use it without importing
``dataretrieval.waterdata``.

API-specific behavior is supplied by the caller:

* ``output_id``: the user-facing column the API's ``id`` is renamed to,
  passed explicitly (no collection map is defined here).
* ``base_url``: the OGC API base to target.
* ``extra_id_cols``: synthetic id columns to move to the end of a result.
* ``dialect``: an :class:`OgcDialect` describing how lists are sent and
  which collections use date-only (vs. full datetime) time arguments.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

import httpx2
import pandas as pd

import dataretrieval.ogc.chunking as chunking
from dataretrieval.ogc.errors import raise_for_non_200
from dataretrieval.ogc.policy import (
    DEFAULT_DIALECT,
    OgcDialect,
    _require_positive_int,
)

# Request construction is defined in its canonical module; the engine imports only
# the symbols its orchestration uses.
from dataretrieval.ogc.requests import (
    _construct_api_requests,
    _construct_cql_request,
    _switch_arg_id,
    _switch_properties_id,
)
from dataretrieval.ogc.shaping import GEOPANDAS, _finalize_ogc, _get_resp_data
from dataretrieval.transport.fanout import FanOut
from dataretrieval.transport.links import resolve_next_url
from dataretrieval.transport.pagination import paginate
from dataretrieval.transport.retry import RetryPolicy

if TYPE_CHECKING:
    from dataretrieval._response_metadata import BaseMetadata

# Set up logger for this module
logger = logging.getLogger(__name__)


def _next_req_url(
    resp: httpx2.Response, *, body: dict[str, Any] | None = None
) -> str | None:
    """
    Extracts the next-page URL from a water data endpoint's HTTP response.

    Parameters
    ----------
    resp : httpx2.Response
        The HTTP response object containing JSON data and headers.
    body : dict, optional
        Pre-parsed JSON body for ``resp``. When provided, skips the
        ``resp.json()`` call, which avoids a second parse when the caller
        has already decoded the body.

    Returns
    -------
    Optional[str]
        The URL for the next page of results if available, otherwise None.

    Notes
    -----
    - Returns None when the response contains no features.
    - Expects the response JSON to contain a "links" list with objects having
      "rel" and "href" keys.
    - Checks for the "next" relation in the "links" to determine the next URL.
    """
    if body is None:
        body = resp.json()
    # Stop paging when the response contains no features. Key off ``features``
    # rather than ``numberReturned``: the main Water Data API reports
    # ``numberReturned`` but the NGWMN OGC API omits it, so relying on it would
    # stop following ``next`` links on a page that has
    # features (the same check as in :func:`_get_resp_data`).
    if not (body.get("features") or []):
        return None
    for link in body.get("links", []):
        if link.get("rel") != "next":
            continue
        href = link.get("href")
        if not href:
            return None
        # The link is response data: parsing it, resolving a relative
        # reference, rejecting a foreign host and stripping embedded
        # credentials is one shared policy, so this pagination cannot drift from
        # the other two. ``RuntimeError`` rather than the taxonomy's
        # ``DataRetrievalError`` because that is what this pagination has always
        # raised; retyping it is a released behavior change to make
        # deliberately, not a side effect of sharing the check.
        return resolve_next_url(href, resp, service="OGC", error=RuntimeError)
    return None


def _ogc_parse_response(
    resp: httpx2.Response,
    *,
    geopd: bool,
    include_geometry: bool = True,
) -> tuple[pd.DataFrame, str | None]:
    """Parse one OGC API page: extract the DataFrame and the next-page URL.

    The parse strategy :func:`_walk_pages` passes to
    :func:`~dataretrieval.transport.pagination.paginate`. Coerces falsy
    cursors (empty href, etc.) to ``None`` so the paginate loop's
    ``while cursor is not None`` terminates, because an empty href
    ``is not None`` and would never end pagination.
    """
    body = resp.json()
    return (
        _get_resp_data(
            resp,
            geopd=geopd,
            include_geometry=include_geometry,
            body=body,
        ),
        _next_req_url(resp, body=body) or None,
    )


async def _walk_pages(
    geopd: bool,
    req: httpx2.Request,
    client: httpx2.AsyncClient | None = None,
    *,
    include_geometry: bool = True,
    row_cap: int | None = None,
) -> tuple[pd.DataFrame, httpx2.Response]:
    """
    Iterate paginated OGC API responses and aggregate them into one DataFrame.

    Thin wrapper that delegates to
    :func:`~dataretrieval.transport.pagination.paginate` with
    OGC-specific strategies: pages are parsed via :func:`_get_resp_data`
    (through :func:`_ogc_parse_response`) and the next-page cursor is the
    URL from the response's ``links`` array (per :func:`_next_req_url`).

    Parameters
    ----------
    geopd : bool
        Whether this request's pages use an active GeoDataFrame.
    include_geometry : bool, optional
        Whether plain-DataFrame pages retain raw coordinate lists. False for
        nonspatial collections and requests using ``skip_geometry=True``.
    req : httpx2.Request
        The initial HTTP request to send.
    client : httpx2.AsyncClient, optional
        Caller-supplied client; ``None`` leaves client management to
        :func:`~dataretrieval.transport.pagination.paginate`.
    row_cap : int, optional
        Stop following pages once this many rows have accumulated and
        truncate to exactly this many. ``None`` (default) fetches every page.
        An early-stop download bound only; the combined-result cap is
        applied in :func:`~dataretrieval.ogc.shaping._finalize_ogc`.

    Returns
    -------
    pd.DataFrame
        A DataFrame containing the aggregated results from all pages.
    httpx2.Response
        Aggregated response: initial-request URL (for query identity), final page's
        headers (so downstream code receives current rate-limit state), and cumulative
        ``elapsed`` summed across pages.

    Raises
    ------
    DataRetrievalError
        See :func:`~dataretrieval.transport.pagination.paginate`.
    httpx2.HTTPError
        See :func:`~dataretrieval.transport.pagination.paginate`.
    """
    method = req.method  # ``httpx2.Request.method`` is already upper-cased.
    headers = req.headers
    content = req.content if method == "POST" else None

    async def follow_up(cursor: str, sess: httpx2.AsyncClient) -> httpx2.Response:
        return await sess.request(method, cursor, headers=headers, content=content)

    return await paginate(
        req,
        parse_response=functools.partial(
            _ogc_parse_response,
            geopd=geopd,
            include_geometry=include_geometry,
        ),
        follow_up=follow_up,
        client=client,
        raise_for_status=raise_for_non_200,
        row_cap=row_cap,
    )


def get_ogc_data(
    args: dict[str, Any],
    collection: str,
    output_id: str,
    *,
    base_url: str,
    spatial: bool,
    max_rows: int | None = None,
    extra_id_cols: frozenset[str] | set[str] = frozenset(),
    dialect: OgcDialect | None = None,
    cql_body: str | None = None,
    adapter: str | None = None,
    include_id: bool = True,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """
    Retrieves OGC (Open Geospatial Consortium) data as a DataFrame with metadata.

    Prepares request arguments, constructs API requests, handles pagination,
    processes the results, and formats output according to the specified
    parameters.

    Parameters
    ----------
    args : Dict[str, Any]
        Dictionary of request arguments for the OGC collection.
    collection : str
        The OGC API collection name (e.g., ``"daily"``,
        ``"monitoring-locations"``, ``"continuous"``).
    output_id : str
        The user-facing id column the API's ``id`` is renamed to. Required.
        The caller supplies the per-API collection-to-id map.
    max_rows : int, optional
        Stop paginating once this many rows have been collected and
        truncate the result to exactly ``max_rows``. ``None`` (default)
        fetches the full result. Intended for few-request previews of large,
        un-chunked tables (e.g. :func:`get_reference_table`).
    base_url : str
        OGC API base URL to target. Required: this package is API-neutral and
        names no API of its own, so each adapter passes its own base (e.g.
        ``waterdata.utils.OGC_API_URL``, ``ngwmn.NGWMN_OGC_API_URL``).
    spatial : bool
        Whether this collection's result contract includes feature geometry.
        The adapter supplies this semantic fact; ``skip_geometry`` and
        geopandas availability then select the concrete frame representation.
    extra_id_cols : set or frozenset, optional
        Synthetic id columns to move to the end of a result frame (see
        :func:`_arrange_cols`). Defaults to an empty set.
    dialect : OgcDialect, optional
        Per-API request differences (how lists are sent, date-only collections).
        Defaults to a plain OGC API.
    cql_body : str, optional
        A verbatim CQL2 JSON body to POST against ``collection``. With a body, only the
        ``properties``, ``bbox``, ``limit``, ``skip_geometry``, and
        ``convert_type`` keys of ``args`` are read; there are no
        multi-value axes to chunk, and the body's size is for the server
        to accept or reject, as with the planner's cql-json passthrough.
    adapter : str, optional
        The settings table the call reads (ADR 0010).
    include_id : bool, optional
        Whether a result has the ``output_id`` column when ``properties`` is
        not given. A ``properties`` list decides for itself.

    Returns
    -------
    pd.DataFrame or gpd.GeoDataFrame
        A DataFrame containing the retrieved and processed OGC data.
    BaseMetadata
        A metadata object containing request information including URL and query time.

    Notes
    -----
    - The function does not mutate the input `args` dictionary.
    - Handles optional arguments such as `convert_type`.
    - Applies column cleanup and reordering based on collection and properties.
    """
    return ogc_call(
        args,
        collection,
        output_id,
        base_url=base_url,
        spatial=spatial,
        max_rows=max_rows,
        extra_id_cols=extra_id_cols,
        dialect=dialect,
        cql_body=cql_body,
        adapter=adapter,
        include_id=include_id,
    ).resume()


def ogc_call(
    args: dict[str, Any],
    collection: str,
    output_id: str,
    *,
    base_url: str,
    spatial: bool,
    max_rows: int | None = None,
    extra_id_cols: frozenset[str] | set[str] = frozenset(),
    dialect: OgcDialect | None = None,
    cql_body: str | None = None,
    adapter: str | None = None,
    include_id: bool = True,
    requests: Sequence[dict[str, Any]] | None = None,
) -> FanOut[Any]:
    """The call :func:`get_ogc_data` runs, for a caller that runs it with others.

    Its ``resume()`` returns what :func:`get_ogc_data` does. The parameters are
    the same, and one more.

    Parameters
    ----------
    requests : sequence of dict, optional
        For an adapter function that divides its own query: the arguments each
        request adds to ``args``. The chunker splits one further only to fit the
        byte limit, and the ``parallel_chunks`` setting does not apply.
    """
    # Enforce a positive integer before any request: a float (even ``10.0``) or
    # ``bool`` would pass a bare ``< 1`` check and then raise an unclear
    # ``TypeError`` from ``pd.DataFrame.head`` after the HTTP requests have
    # already been sent. Shared with ``parallel_chunks(n)`` via the helper.
    if max_rows is not None:
        _require_positive_int(max_rows, "max_rows")

    if dialect is None:
        dialect = DEFAULT_DIALECT
    args = args.copy()
    args["collection"] = collection
    args = _switch_arg_id(args, id_name=output_id, collection=collection)
    # Capture `properties` before the id-switch so post-processing receives the
    # user-facing names.
    properties = args.get("properties")
    args["properties"] = _switch_properties_id(
        properties, id_name=output_id, collection=collection
    )
    convert_type = args.pop("convert_type", False)
    args = {k: v for k, v in args.items() if v is not None}
    if isinstance(args.get("filter"), str) and not args["filter"].strip():
        # The APIs return HTTP 400 for a blank filter.
        del args["filter"]
        args.pop("filter_lang", None)

    # Choose one semantic frame shape for the whole request. Every page and
    # the all-empty finalizer receive these same values, so frame type never
    # depends on whether a particular page includes geometry.
    include_geometry = spatial and not bool(args.get("skip_geometry", False))
    geopd = GEOPANDAS and include_geometry

    # Post-processing is injected into the chunker rather than applied here,
    # so it runs on every exit: the normal return and a later
    # ``exc.call.resume()`` after a ChunkInterrupted (which never re-enters
    # this function). ``_finalize_ogc`` is the one place result shape is applied;
    # it also applies ``max_rows`` to the *combined* frame so the cap is the
    # exact total even when the plan chunks or the call is resumed, while
    # the per-chunk ``row_cap`` bound below only early-stops each chunk's
    # pagination.
    finalize = functools.partial(
        _finalize_ogc,
        properties=properties,
        output_id=output_id,
        convert_type=convert_type,
        collection=collection,
        geopd=geopd,
        include_geometry=include_geometry,
        max_rows=max_rows,
        extra_id_cols=extra_id_cols,
        dialect=dialect,
        base_url=base_url,
        include_id=include_id,
    )

    if cql_body is not None:
        # ``args["properties"]`` is the property list sent to the API after the
        # id-switch above; ``finalize`` has the pre-switch, user-facing
        # list, as on the chunked path.
        req = _construct_cql_request(
            collection,
            cql_body,
            base_url=base_url,
            properties=args.get("properties"),
            bbox=args.get("bbox"),
            limit=args.get("limit"),
            skip_geometry=args.get("skip_geometry"),
        )

        # A one-item fan-out: same executor, retry, progress line, and
        # resumable-interruption semantics as the chunked path, and the same
        # ``finalize``, so a later ``exc.call.resume()`` returns the finished
        # ``(df, BaseMetadata)`` shape.
        return FanOut(
            [req],
            functools.partial(
                _walk_pages,
                geopd,
                include_geometry=include_geometry,
                row_cap=max_rows,
            ),
            RetryPolicy.from_configuration(adapter=adapter),
            finalize,
            canonical_url=str(req.url),
            service=collection,
            adapter=adapter,
        )

    # Bind the API target and dialect into the request builder and fetcher the
    # same way ``finalize`` binds its own state: with ``functools.partial``.
    # The plan sizes candidate chunks and a later ``exc.call.resume()``
    # rebuilds them through these same bound callables, so the values the
    # call was created with apply to every chunk, even on a resume invoked long
    # after this function returned, without any ambient state to snapshot.
    build_request = functools.partial(
        _construct_api_requests, base_url=base_url, dialect=dialect
    )
    fetch = functools.partial(
        _fetch_once,
        build_request=build_request,
        geopd=geopd,
        include_geometry=include_geometry,
        row_cap=max_rows,
    )
    # No progress block here: the executor that emits the events manages the progress
    # line (see :meth:`~dataretrieval.transport.fanout.FanOut.resume`).
    return chunking.chunked_call(
        args,
        fetch,
        build_request=build_request,
        adapter=adapter,
        finalize=finalize,
        requests=requests,
    )


async def _fetch_once(
    args: dict[str, Any],
    *,
    build_request: Callable[..., httpx2.Request],
    geopd: bool,
    include_geometry: bool,
    row_cap: int | None = None,
) -> tuple[pd.DataFrame, httpx2.Response]:
    """Send one prepared-args OGC request asynchronously; return (frame, response).

    The undecorated per-chunk fetcher: ``get_ogc_data`` binds
    ``build_request`` (the target API's request builder) and ``row_cap``,
    then passes the result to ``chunking.chunked_call``, which models
    every multi-value list parameter and the cql-text filter as a chunkable
    axis, greedy-halves the biggest chunk across all axes until each chunk
    URL fits, and iterates the cartesian product. With no chunkable inputs
    the decorator passes args through unchanged. The decorator gathers every
    chunk over one shared :class:`httpx2.AsyncClient` (concurrency
    bounded by a semaphore, sized from the effective ``concurrency``
    setting) and returns a *synchronous* wrapper, so ``get_ogc_data`` calls
    it synchronously. The return shape is ``(frame, response)``.
    """
    req = build_request(**args)
    return await _walk_pages(
        geopd=geopd,
        req=req,
        include_geometry=include_geometry,
        row_cap=row_cap,
    )
