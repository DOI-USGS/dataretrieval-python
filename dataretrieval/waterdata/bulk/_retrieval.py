"""Bulk retrieval: the nightly Parquet files for history, the API for changes.

A caller turns a getter's request arguments into a :class:`Query` with
:func:`parse`, then answers it with :func:`read`. In short:

1. Search the STAC catalog for each location's files, as concurrent chunks.
2. Download every file, one fan-out chunk per file, reading only the rows that
   match ``time`` and the query's filters on immutable columns.
3. Take each location's *cutoff*: the largest ``last_modified`` in its
   ``current`` file, or in its only file, which is the newest change the
   snapshot contains. A record changed later has a larger ``last_modified``.
4. Send one OGC query, the *change query*: a CQL ``OR`` clause per cutoff
   day selecting the changes, one per gap between a location's two files,
   and one for the whole query at locations without a file. The OGC
   chunker splits it at ``OR`` and fans the chunks out. A ``time`` the API
   would reject is sent as comparisons in every clause instead.
5. Combine, keeping the API's version of any record in both, then apply the
   filters on mutable columns, which a record can change after it is written.

Limits: the result has no ``daily_id`` / ``continuous_id`` column, which the
files do not contain, and a record removed from the API since the files were
written is still returned.
"""

from __future__ import annotations

import contextlib
import importlib.util
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from datetime import timedelta
from functools import cached_property
from typing import Any

import anyio
import httpx2
import numpy as np
import pandas as pd

from dataretrieval import configuration, credentials
from dataretrieval._response_metadata import BaseMetadata
from dataretrieval._validation import require_argument
from dataretrieval.combining import (
    _combine_chunk_responses,
    _infer_object_cols,
    _lowest_remaining,
    _merge_response,
)
from dataretrieval.exceptions import HTTPError, TransientError
from dataretrieval.ogc import (
    GEOPANDAS,
    cql_in_clause,
    format_one,
    is_blank,
    raise_for_non_200,
    sort_rows,
)
from dataretrieval.transport.fanout import FanOut, active_client, empty_response
from dataretrieval.transport.http import default_headers
from dataretrieval.transport.retry import RetryPolicy
from dataretrieval.waterdata.catalog import (
    _ID_REMEDY,
    MAX_PAGE_SIZE,
    _as_list,
    data_assets,
    format_time,
    location_of,
    search,
)
from dataretrieval.waterdata.configuration import WaterdataConfiguration
from dataretrieval.waterdata.utils import (
    _OUTPUT_ID_BY_COLLECTION,
    WATERDATA_DIALECT,
    get_ogc_data,
)

__all__ = ["Query", "accepts", "parse", "read"]

#: The install command for pyarrow, which reads the files.
INSTALL_PYARROW = 'pip install "dataretrieval[pyarrow]"'

#: Row filters the bulk getters accept on immutable columns, fixed when a record
#: is written.
_IMMUTABLE_FILTERS = frozenset(
    {"parameter_code", "statistic_id", "time_series_id", "unit_of_measure"}
)
#: Row filters on mutable columns, which a record can change later: applied after
#: the merge.
_MUTABLE_FILTERS = frozenset({"approval_status", "method_category"})
#: The other arguments the bulk getters accept.
_ACCEPTED = frozenset({"monitoring_location_id", "time", "skip_geometry"})

#: The maximum number of monitoring locations in one ``IN`` clause of the change
#: query. The OGC chunker splits a filter only at top-level ``OR``, so each
#: clause must fit one ~8 KB request; 100 of the longest ids
#: (``OH015-383638082103300``) are about 2.5 KB.
_LOCATIONS_PER_CLAUSE = 100

#: A change query is split into up to ``_CHANGE_REQUESTS`` concurrent requests,
#: then into requests of ``_LOCATIONS_PER_CHANGE_REQUEST`` locations, but no more
#: requests than the concurrency cap: the API's time to answer one grows with
#: the locations it names.
_CHANGE_REQUESTS = 8
_LOCATIONS_PER_CHANGE_REQUEST = 10

#: ``current`` contains about the last 150 days. Skip ``historical`` only when the
#: query starts well inside that window.
_CURRENT_WINDOW = timedelta(days=120)

#: A location's ``current`` file starts at the value after its ``historical``
#: file ends. A wider space between them means the two were written on
#: different nights, or the gage recorded nothing; the API is asked which.
_BOUNDARY_GAP = timedelta(hours=12)


@dataclass(frozen=True)
class _Layout:
    """How one collection is published as files, and how its API rows differ.

    Everything the bulk getters do differently for ``daily`` and ``continuous``
    is a field here, so the steps below do not test the collection's name.
    """

    #: Row filters the collection's files and API both have a column for.
    row_filters: frozenset[str]
    #: ``time`` is a calendar date in the files, a timestamp otherwise.
    dated: bool
    #: Each location has a second, large file for records older than
    #: ``_CURRENT_WINDOW``.
    has_historical: bool
    #: The widest ``time`` argument the API accepts, in days. It rejects a
    #: wider or open-started one with HTTP 400 (measured 2026-11-23).
    max_days: int | None
    #: Whether the change clauses include the query's ``time``. Without it, a
    #: daily change query is faster and a continuous one far slower
    #: (measured 2026-11-24).
    bounds_changes: bool


_ROW_FILTERS = _IMMUTABLE_FILTERS | _MUTABLE_FILTERS
_LAYOUTS = {
    "daily": _Layout(
        # ``daily`` has no ``method_category`` column.
        row_filters=_ROW_FILTERS - {"method_category"},
        dated=True,
        has_historical=False,
        max_days=None,
        bounds_changes=False,
    ),
    "continuous": _Layout(
        row_filters=_ROW_FILTERS,
        dated=False,
        has_historical=True,
        max_days=1100,
        bounds_changes=True,
    ),
}


def accepts(collection: str) -> frozenset[str]:
    """Every request argument the bulk getters can answer for ``collection``."""
    return _ACCEPTED | _LAYOUTS[collection].row_filters


@dataclass(frozen=True)
class Query:
    """One getter call the files can answer, with its arguments parsed once."""

    collection: str
    #: The getter's request arguments, as built by ``_get_args``.
    args: dict[str, Any]
    locations: list[str]
    #: The inclusive ``time`` interval in UTC; ``None`` for an open side.
    start: pd.Timestamp | None
    end: pd.Timestamp | None

    @property
    def layout(self) -> _Layout:
        """How the query's collection is published as files."""
        return _LAYOUTS[self.collection]

    def filters(self, names: frozenset[str]) -> dict[str, list[str]]:
        """The values of each argument in ``names`` the query was given."""
        return {
            name: _as_list(self.args[name]) for name in sorted(names & self.args.keys())
        }

    @property
    def span(self) -> pd.Timedelta | None:
        """The length of the ``time`` interval, to now for an open end;
        ``None`` for an open start."""
        if self.start is None:
            return None
        end = self.end if self.end is not None else pd.Timestamp.now(tz="UTC")
        return end - self.start

    @property
    def needs_historical(self) -> bool:
        """Whether the query reaches back past ``current`` (about 150 days)."""
        if not self.layout.has_historical:
            return False
        now = pd.Timestamp.now(tz="UTC")
        return self.start is None or self.start < now - _CURRENT_WINDOW

    @cached_property
    def time_fits_api(self) -> bool:
        """Whether the API accepts the query's ``time`` argument.

        When it does not, only the files can answer the query. The limit has
        a day's margin, since the API measures an open end from its own clock.
        """
        limit = self.layout.max_days
        if limit is None or self.args.get("time") is None:
            return True
        span = self.span
        return span is not None and bool(span <= timedelta(days=limit - 1))

    @property
    def time_clauses(self) -> list[str]:
        """The ``time`` interval as CQL-text comparisons."""
        bounds = ((">=", self.start), ("<=", self.end))
        return [f"time {op} '{_cql_time(t)}'" for op, t in bounds if t is not None]


@dataclass(frozen=True)
class _File:
    """One Parquet file to download: a plan item of the fan-out."""

    monitoring_location_id: str
    url: str
    #: The catalog's name for the file: ``current``, ``historical``, ``data``.
    asset: str


@dataclass(frozen=True)
class _FileMetadata:
    """The metadata of one whole file, whichever of its rows the query read."""

    #: The largest ``last_modified``: the newest change the file contains.
    cutoff: pd.Timestamp
    #: The smallest and largest ``time``.
    first: pd.Timestamp
    last: pd.Timestamp


@dataclass
class _Downloads:
    """The metadata of the downloaded files, by location and asset."""

    files: dict[str, dict[str, _FileMetadata]] = field(default_factory=dict)
    #: Locations with a catalog entry whose file could not be read.
    failed: set[str] = field(default_factory=set)

    def cutoffs(self) -> dict[str, pd.Timestamp]:
        """Each location's cutoff: its ``current`` file's, else its only file's.

        ``current`` is rewritten every night and ``historical`` only after
        one of its records changes, so ``current`` says when the pair was
        last brought up to date.
        """
        return {
            location: (
                by_asset.get("current")
                or max(by_asset.values(), key=lambda metadata: metadata.cutoff)
            ).cutoff
            for location, by_asset in self.files.items()
        }

    def gaps(self) -> list[tuple[str, pd.Timestamp, pd.Timestamp]]:
        """``(location, after, before)`` where its two files leave a gap."""
        found: list[tuple[str, pd.Timestamp, pd.Timestamp]] = []
        for location, by_asset in sorted(self.files.items()):
            old, new = by_asset.get("historical"), by_asset.get("current")
            if old and new and new.first - old.last > _BOUNDARY_GAP:
                found.append((location, old.last, new.first))
        return found


def has_pyarrow() -> bool:
    """Whether pyarrow, which reads the files, is installed."""
    return importlib.util.find_spec("pyarrow") is not None


def read(query: Query) -> tuple[pd.DataFrame, BaseMetadata]:
    """Return ``(df, md)`` for ``query`` from the files plus the API.

    Raises
    ------
    ImportError
        Without pyarrow, before any request.
    """
    if not has_pyarrow():
        raise ImportError(
            "Reading the published files needs pyarrow, which is not installed. "
            f"Install it with {INSTALL_PYARROW}."
        )
    items, searched = _search(query)
    files = _plan(items, skip_historical=not query.needs_historical)
    points = _points(items)
    downloads = _Downloads()

    def complete(
        file_rows: pd.DataFrame, downloaded: httpx2.Response | None
    ) -> tuple[pd.DataFrame, BaseMetadata]:
        """The rest of the query, once every file is read.

        It is the download call's ``finalize`` callback (ADR 0008), so
        ``exc.call.resume()`` after an interruption returns the whole
        result, not only the files.
        """
        # A location whose only file failed has no cutoff; one with two files
        # and one failure has a cutoff but incomplete rows. Both get the whole
        # query.
        cutoffs = downloads.cutoffs()
        missing = (set(query.locations) - cutoffs.keys()) | downloads.failed
        api, md = _query_api(query, cutoffs, missing, downloads.gaps())
        return _merge(file_rows, api, query, points), _metadata(
            md, searched, downloaded
        )

    if not files:
        return complete(pd.DataFrame(), None)
    call = FanOut(
        files,
        _fetcher(downloads, query),
        RetryPolicy.from_configuration(adapter="waterdata"),
        finalize=complete,
        canonical_url=files[0].url,
        service=f"bulk {query.collection}",
        adapter="waterdata",
    )
    return call.resume()


# --- arguments --------------------------------------------------------------


def parse(collection: str, args: dict[str, Any]) -> Query:
    """``args``, request arguments the bulk getters accept, as a :class:`Query`.

    Raises
    ------
    ValueError
        For no ``monitoring_location_id``, or a ``time`` the files cannot
        answer, such as an ISO 8601 duration.
    """
    locations = require_argument(
        "monitoring_location_id",
        args.get("monitoring_location_id") or None,
        context="because the files are published per location",
        remedy=(
            "Pass one or more ids, e.g., monitoring_location_id='USGS-01646500', "
            "or find them with waterdata.get_monitoring_locations()."
        ),
    )
    start, end = _time_bounds(args.get("time"), collection)
    return Query(collection, args, _as_list(locations), start, end)


def _time_bounds(
    time: Any, collection: str
) -> tuple[pd.Timestamp | None, pd.Timestamp | None]:
    """The inclusive ``time`` interval as UTC timestamps, ``None`` if open."""
    text = format_time(time, service=f"bulk {collection}")
    if text is None:
        return None, None
    start, sep, end = text.partition("/")
    end = end if sep else start

    def parse(side: str) -> pd.Timestamp | None:
        return None if is_blank(side) else pd.Timestamp(side).tz_convert("UTC")

    return parse(start), parse(end)


# --- discovery ----------------------------------------------------------------


def _search(query: Query) -> tuple[list[dict[str, Any]], httpx2.Response]:
    """The catalog items for the query's locations, one per location."""
    try:
        return search(
            query.collection,
            query.locations,
            limit=MAX_PAGE_SIZE,
            ssl_check=True,
            service=f"bulk {query.collection}",
            remedy="Pass fewer or shorter monitoring_location_id values.",
        )
    except TransientError:
        raise
    except HTTPError as e:
        raise _refused(e, query.collection) from e


def _refused(error: HTTPError, collection: str) -> HTTPError:
    """A rejected catalog or file request, with the call that pages the API."""
    remedy = (
        f"To page the API instead, call waterdata.get_{collection}() with the "
        "same arguments."
    )
    return HTTPError(f"{error} {remedy}", status_code=error.status_code or 0)


def _parts(locations: list[str], step: int = _LOCATIONS_PER_CLAUSE) -> list[list[str]]:
    """``locations`` in lists of at most ``step``."""
    return [locations[i : i + step] for i in range(0, len(locations), step)]


def _plan(items: list[dict[str, Any]], *, skip_historical: bool) -> list[_File]:
    """One plan item per file the query needs."""
    return [
        _File(location_of(item), href, name)
        for item, name, href in data_assets(items)
        if not (skip_historical and name == "historical")
    ]


# --- download -----------------------------------------------------------------


def _fetcher(
    downloads: _Downloads, query: Query
) -> Callable[[_File], Awaitable[tuple[pd.DataFrame, httpx2.Response]]]:
    """The fan-out's per-file fetch: the file's matching rows.

    The run combines the rows of every file; the file's metadata goes to
    ``downloads``, since it describes the whole file rather than those rows.
    """
    filters, dated = _arrow_filters(query), query.layout.dated

    async def fetch(item: _File) -> tuple[pd.DataFrame, httpx2.Response]:
        client = active_client()
        if client is None:
            raise RuntimeError("fetch must run inside a FanOut run.")
        response = await client.get(item.url, headers=default_headers(item.url))
        # The run keeps every response; an empty one keeps it from
        # holding every file in memory.
        empty = empty_response(
            response.status_code, item.url, response.headers, response.elapsed
        )
        location = item.monitoring_location_id
        if not _file_exists(response, query.collection):
            downloads.failed.add(location)
            return pd.DataFrame(), empty
        content = response.content
        del response  # only ``empty`` is kept; the body is released with ``content``
        rows, metadata = await anyio.to_thread.run_sync(
            _read_file, content, filters, dated
        )
        if metadata is not None:
            downloads.files.setdefault(location, {})[item.asset] = metadata
        return rows, empty

    return fetch


def _file_exists(response: httpx2.Response, collection: str) -> bool:
    """Whether a download found its file; ``False`` for a 404.

    A catalog entry whose file is gone sends the location to the API. Any
    other failure (a rejected key, a firewall) is raised to the caller, and the
    fan-out retries a transient one.
    """
    try:
        raise_for_non_200(response)
    except TransientError:
        raise
    except HTTPError as e:
        if e.status_code == 404:
            return False
        raise _refused(e, collection) from e
    return True


def _arrow_filters(query: Query) -> list[tuple[str, str, Any]]:
    """pyarrow row filters for the query's ``time`` and immutable-column filters.

    Mutable columns are filtered after the merge instead: a file row that
    fails the filter now may have been revised to pass it.
    """
    filters: list[tuple[str, str, Any]] = [
        (column, "in", values)
        for column, values in query.filters(_IMMUTABLE_FILTERS).items()
    ]
    for op, bound in ((">=", query.start), ("<=", query.end)):
        if bound is not None:
            value = bound.date() if query.layout.dated else bound.to_pydatetime()
            filters.append(("time", op, value))
    return filters


def _read_file(
    content: bytes, filters: list[tuple[str, str, Any]], dated: bool
) -> tuple[pd.DataFrame, _FileMetadata | None]:
    """The matching rows of one file, and the file's metadata.

    The filters are applied while reading, so row groups outside them are not
    decoded. The metadata describes the whole file, not those rows; an empty file
    has none. Runs in a worker thread, so the rows are shaped here.
    """
    # pyarrow is optional; ``read`` checked it is installed.
    import pyarrow as pa
    import pyarrow.parquet as pq

    # ``BufferReader`` reads the downloaded bytes in place, without a copy.
    table = pq.read_table(pa.BufferReader(content), filters=filters or None)
    source = pq.ParquetFile(pa.BufferReader(content))
    metadata = None
    if source.metadata.num_rows:
        first, last = _column_range(source, "time")
        metadata = _FileMetadata(
            cutoff=pd.Timestamp(_column_range(source, "last_modified")[1]).tz_convert(
                "UTC"
            ),
            first=pd.Timestamp(first),
            last=pd.Timestamp(last),
        )
    return _frame(table, dated), metadata


def _frame(table: Any, dated: bool) -> pd.DataFrame:
    """A file's rows in the getter's column types, converted while in Arrow."""
    import pyarrow as pa
    import pyarrow.compute as pc

    # The API returns ``qualifier`` as lists and ``value`` as floats.
    qualifier = _python_lists(table["qualifier"])
    # A value that is not a float fails the cast; ``to_numeric`` makes it NaN.
    with contextlib.suppress(pa.ArrowInvalid):
        value = pc.cast(table["value"], pa.float64())
        table = table.set_column(table.schema.get_field_index("value"), "value", value)
    df = table.drop_columns(["qualifier"]).to_pandas(date_as_object=False)
    df["value"] = pd.to_numeric(df["value"], errors="coerce").astype("float64")
    df["qualifier"] = qualifier
    if dated:
        df["time"] = df["time"].astype("datetime64[us]")
    return df


def _python_lists(column: Any) -> np.ndarray:
    """A list column as Python lists, converting only its non-null values."""
    import pyarrow.compute as pc

    lists = np.full(len(column), None, dtype=object)
    valid = pc.is_valid(column)
    # A Series is always 1-D, so equal-length lists are not read as a 2-D array.
    values = pd.Series(column.filter(valid).to_pylist(), dtype=object)
    lists[np.flatnonzero(valid.to_numpy())] = values.to_numpy()
    return lists


def _column_range(source: Any, column: str) -> tuple[Any, Any]:
    """The smallest and largest value of a column over a whole Parquet file.

    From the row-group statistics when every group has them, otherwise from
    the column alone.
    """
    meta = source.metadata
    index = source.schema_arrow.get_field_index(column)
    stats = [
        meta.row_group(i).column(index).statistics for i in range(meta.num_row_groups)
    ]
    if all(s is not None and s.has_min_max for s in stats):
        return min(s.min for s in stats), max(s.max for s in stats)
    import pyarrow.compute as pc

    span = pc.min_max(source.read(columns=[column])[column]).as_py()
    return span["min"], span["max"]


# --- the API part ---------------------------------------------------------------


def _cql_time(time: pd.Timestamp) -> str:
    return format_one(time, date=False, name="time")


def _clause(locations: list[str], *conditions: str) -> str:
    """One top-level ``OR`` clause: ``locations`` and every condition."""
    ids = cql_in_clause("monitoring_location_id", locations, remedy=_ID_REMEDY)
    return f"({' AND '.join([ids, *conditions])})"


def _change_clauses(
    cutoffs: dict[str, pd.Timestamp], missing: set[str], bounds: list[str]
) -> list[str]:
    """One clause per cutoff day: the records changed since the snapshot."""
    changing = {
        location: cutoff
        for location, cutoff in cutoffs.items()
        if location not in missing
    }
    days = pd.DatetimeIndex(list(changing.values())).floor("D")
    by_day: dict[pd.Timestamp, list[str]] = {}
    for location, day in zip(changing, days, strict=True):
        by_day.setdefault(day, []).append(location)
    step = _change_step(len(changing))
    return [
        _clause(part, f"last_modified >= '{_cql_time(day)}'", *bounds)
        for day, locations in sorted(by_day.items())
        for part in _parts(locations, step)
    ]


def _change_step(changing: int) -> int:
    """How many locations each change clause names."""
    step = min(_LOCATIONS_PER_CHANGE_REQUEST, -(-changing // _CHANGE_REQUESTS))
    # Requests beyond the concurrency cap wait their turn, so they add only quota.
    cap = configuration.concurrency(adapter="waterdata")
    if cap is not None:
        step = max(step, -(-changing // cap))
    return min(step, _LOCATIONS_PER_CLAUSE)


def _gap_clauses(
    gaps: Iterable[tuple[str, pd.Timestamp, pd.Timestamp]], bounds: list[str]
) -> list[str]:
    """One clause per gap between a location's two files: every record in it."""
    return [
        _clause(
            [location],
            f"time > '{_cql_time(after)}'",
            f"time < '{_cql_time(before)}'",
            *bounds,
        )
        for location, after, before in gaps
    ]


def _query_api(
    query: Query,
    cutoffs: dict[str, pd.Timestamp],
    missing: set[str],
    gaps: Iterable[tuple[str, pd.Timestamp, pd.Timestamp]],
) -> tuple[pd.DataFrame, BaseMetadata]:
    """The API rows: changes since each snapshot, and what the files lack.

    One query, whose CQL filter has one top-level ``OR`` clause per cutoff
    day, one per gap between a location's two files, and one for the
    locations without a usable file. The OGC chunker splits a filter too long
    for one URL at its top-level ``OR`` and fans the chunks out under the
    concurrency cap, so the clauses run concurrently without a fan-out of our
    own. Cutoffs are floored to the day, which gives the window a margin and
    keeps a few stale files from widening the change window for every other
    location.

    Filters on mutable columns are sent only in the clause for locations
    without a file. A change query must also return a record that has just
    left the filter, so the merge can drop the file's stale copy; the merge
    applies them.

    How ``time`` is sent depends on the collection
    (:attr:`_Layout.bounds_changes`). A ``daily`` request sends none and its
    change clauses include no bounds, so the rows are kept to the interval
    here; the missing-location clause includes the bounds. A ``continuous``
    request sends ``time``, or, when the API rejects it, every clause
    includes the bounds instead.
    """
    sends_time = query.layout.bounds_changes and query.time_fits_api
    bounds = [] if sends_time else query.time_clauses
    mutable = [
        cql_in_clause(column, values, remedy=f"Remove that value from {column}.")
        for column, values in query.filters(_MUTABLE_FILTERS).items()
    ]
    clauses = [
        *_change_clauses(
            cutoffs, missing, bounds if query.layout.bounds_changes else []
        ),
        *_gap_clauses(gaps, bounds),
        *(_clause(part, *mutable, *bounds) for part in _parts(sorted(missing))),
    ]
    dropped = {"monitoring_location_id", *_MUTABLE_FILTERS}
    if not sends_time:
        dropped.add("time")
    request = {k: v for k, v in query.args.items() if k not in dropped}
    # The merge needs the API's types; the engine converts only when asked.
    request["convert_type"] = True
    request["filter"] = " OR ".join(clauses)
    request["filter_lang"] = "cql-text"
    # One request per clause: the chunker splits a filter at top-level ``OR``,
    # and never into more chunks than it has clauses, so a larger
    # ``parallel_chunks`` the caller set changes nothing.
    chunks = WaterdataConfiguration(parallel_chunks=max(len(clauses), 1))
    with configuration.configure(chunks):
        api, md = get_ogc_data(request, query.collection)
    return _within(api, query), md


def _within(api: pd.DataFrame, query: Query) -> pd.DataFrame:
    """The rows inside the query's ``time`` interval.

    A change clause without bounds also returns records outside it that
    changed since the snapshot, and the merge would keep them.
    """
    if api.empty or (query.start is None and query.end is None):
        return api
    time = pd.to_datetime(api["time"], utc=True)
    inside = pd.Series(True, index=api.index)
    if query.start is not None:
        inside &= time >= query.start
    if query.end is not None:
        inside &= time <= query.end
    return api[inside]


def _metadata(
    md: BaseMetadata, searched: httpx2.Response, *responses: httpx2.Response | None
) -> BaseMetadata:
    """``md`` for the whole call, as the API reports a query it splits.

    The URL is the catalog search's, the first request the call sends, and the
    time is every request's summed. The headers are those with the lowest
    remaining quota among the requests sent the change query's key: with
    ``stac_api_key``, the files and their catalog have a count of their own.
    """
    changes = empty_response(200, md.url, md.header, md.query_time)
    sent = [r for r in (searched, *responses, changes) if r is not None]
    whole = _combine_chunk_responses(sent, str(searched.url))
    key = credentials.api_key(changes.url)
    same_key = [r for r in sent if credentials.api_key(r.url) == key]
    return BaseMetadata(
        _merge_response(
            whole, headers_from=_lowest_remaining(same_key), elapsed=whole.elapsed
        )
    )


# --- shaping and merging ----------------------------------------------------------


def _points(items: list[dict[str, Any]]) -> dict[str, Any]:
    """Each location's GeoJSON point, from its catalog item.

    The catalog rounds coordinates to 9 decimal places, under a millimeter
    from the API's.
    """
    return {
        location_of(item): item["geometry"] for item in items if item.get("geometry")
    }


def _merge(
    file_rows: pd.DataFrame,
    api: pd.DataFrame,
    query: Query,
    points: dict[str, Any],
) -> pd.DataFrame:
    """Concatenate, keep the newest version of shared records, filter, sort.

    The API's version takes precedence over a file's, and a newer file's over an
    older file's.
    """
    if not (file_rows.empty or api.empty):
        api = _typed_like(api, file_rows)
    combined = api.reset_index(drop=True)
    keep = pd.Series(True, index=combined.index)
    if not file_rows.empty:
        # An empty API frame has placeholder types, and concatenating it would
        # widen every file column to ``object``.
        file_rows = _with_geometry(file_rows, api, points)
        parts = [file_rows] if api.empty else [combined, file_rows]
        combined = pd.concat(parts, ignore_index=True)
        keep = _newest(combined, api_rows=len(api))
    for column, values in query.filters(_MUTABLE_FILTERS).items():
        keep &= combined[column].isin(values)
    combined = combined[keep]
    api = api.drop(columns=_OUTPUT_ID_BY_COLLECTION[query.collection], errors="ignore")
    combined = combined.reindex(columns=api.columns)
    if api.empty:
        # A file's strings may arrive as ``object`` with no API row to give
        # ``_match_types`` a template.
        combined = _infer_object_cols(combined)
    else:
        combined = _match_types(combined, api)
    return sort_rows(combined, WATERDATA_DIALECT)


def _newest(combined: pd.DataFrame, api_rows: int) -> pd.Series:
    """Which rows to keep: of a record in several rows, the newest version.

    The first ``api_rows`` rows are the API's, whose version takes precedence;
    among files, the larger ``last_modified`` does. ``current`` and
    ``historical`` can both contain a record. Only the repeated records are
    sorted, not the whole result.
    """
    key = ["time_series_id", "time"]
    repeated = combined.duplicated(key, keep=False)
    keep = ~repeated
    if repeated.any():
        rows = combined.loc[repeated, [*key, "last_modified"]]
        rows = rows.assign(api=rows.index < api_rows).sort_values(
            ["api", "last_modified"], ascending=False, kind="stable"
        )
        keep.loc[rows.index[~rows.duplicated(key, keep="first")]] = True
    return keep


def _typed_like(api: pd.DataFrame, file_rows: pd.DataFrame) -> pd.DataFrame:
    """The API frame, its all-null ``object`` columns given the files' types.

    A text column null in every changed row is ``object``, and the concat
    would widen the files' strings to match.
    """
    types = {
        column: file_rows[column].dtype
        for column in api.columns.intersection(file_rows.columns)
        if api[column].dtype == object
        and file_rows[column].dtype != object
        and api[column].isna().all()
    }
    return api.astype(types) if types else api


def _match_types(combined: pd.DataFrame, api: pd.DataFrame) -> pd.DataFrame:
    """Give every column the API frame's type and null.

    The concat widens a column that is null in the file rows (an
    uncategorized ``method_category``) to ``object``, and a file's string null
    is ``nan`` where the API's is ``None``.
    """
    for column in api.columns.drop("geometry", errors="ignore"):
        values = combined[column]
        if values.dtype == api[column].dtype and values.dtype != object:
            continue
        if values.dtype == object:
            values = values.where(values.notna(), None)
        combined[column] = values.astype(api[column].dtype)
    return combined


def _with_geometry(
    file_rows: pd.DataFrame, api: pd.DataFrame, points: dict[str, Any]
) -> pd.DataFrame:
    """File rows with the API frame's geometry column, so the concat keeps it.

    Without geopandas the API's geometry is the GeoJSON coordinate list
    (``ogc.shaping._attach_coordinates``), so the file rows get the same.
    """
    if "geometry" not in api.columns:
        return file_rows
    # One geometry per location, not per row.
    codes, locations = pd.factorize(file_rows["monitoring_location_id"])
    if not GEOPANDAS:
        # The last slot is ``None``, which a code of -1 selects.
        coordinates = np.full(len(locations) + 1, None, dtype=object)
        for i, location in enumerate(locations):
            coordinates[i] = points.get(location, {}).get("coordinates")
        return file_rows.assign(geometry=coordinates[codes])
    import geopandas as gpd
    from shapely.geometry import shape

    shapes = gpd.array.from_shapely(
        [
            shape(points[location]) if location in points else None
            for location in locations
        ]
    )
    return gpd.GeoDataFrame(
        file_rows,
        geometry=shapes.take(codes, allow_fill=True),
        crs=getattr(api, "crs", None),
    )
