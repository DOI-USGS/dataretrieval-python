"""The change query, and merging its rows with the files' rows.

Steps 4 and 5 of :mod:`~dataretrieval.waterdata.bulk._retrieval`.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import timedelta
from typing import Any

import httpx2
import numpy as np
import pandas as pd

from dataretrieval import configuration, credentials
from dataretrieval._response_metadata import BaseMetadata
from dataretrieval.combining import (
    _combine_chunk_responses,
    _infer_object_cols,
    _lowest_remaining,
    _merge_response,
)
from dataretrieval.ogc import (
    GEOPANDAS,
    cql_in_clause,
    sort_rows,
)
from dataretrieval.transport.fanout import empty_response
from dataretrieval.waterdata.bulk._query import (
    IMMUTABLE_FILTERS,
    MUTABLE_FILTERS,
    Query,
    cql_time,
)
from dataretrieval.waterdata.catalog import _ID_REMEDY
from dataretrieval.waterdata.utils import (
    _OUTPUT_ID_BY_COLLECTION,
    WATERDATA_DIALECT,
    get_ogc_data,
)

__all__ = ["api_starts", "call_metadata", "merge", "query_api"]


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


#: The most values of one filter a windowed clause sends. Each clause must fit
#: one request, so a longer filter is applied by :func:`merge` instead.
_VALUES_PER_CLAUSE = 50


def _parts(locations: list[str], step: int = _LOCATIONS_PER_CLAUSE) -> list[list[str]]:
    """``locations`` in lists of at most ``step``."""
    return [locations[i : i + step] for i in range(0, len(locations), step)]


def _clause(locations: list[str], *conditions: str) -> str:
    """One top-level ``OR`` clause: ``locations`` and every condition."""
    ids = cql_in_clause("monitoring_location_id", locations, remedy=_ID_REMEDY)
    return f"({' AND '.join([ids, *conditions])})"


def _change_clauses(
    cutoffs: dict[str, pd.Timestamp], bounds: list[str], step: int
) -> list[str]:
    """One clause per cutoff day: the records changed since the snapshot."""
    days = pd.DatetimeIndex(list(cutoffs.values())).floor("D")
    by_day: dict[pd.Timestamp, list[str]] = {}
    for location, day in zip(cutoffs, days, strict=True):
        by_day.setdefault(day, []).append(location)
    return [
        _clause(part, f"last_modified >= '{cql_time(day)}'", *bounds)
        for day, locations in sorted(by_day.items())
        for part in _parts(locations, step)
    ]


def _shared_change_clauses(
    cutoffs: dict[str, pd.Timestamp], bounds: list[str], step: int
) -> list[str]:
    """One clause per ``step`` locations, whose cutoff days may differ.

    Every clause of a windowed query is a request, so a clause per cutoff day
    would send one for nearly every location. The outer parentheses keep the
    chunker from splitting the days apart.
    """
    ordered = sorted(cutoffs, key=lambda location: (cutoffs[location], location))
    clauses = []
    for part in _parts(ordered, step):
        days = _change_clauses({k: cutoffs[k] for k in part}, [], step)
        clauses.append(f"(({' OR '.join(days)}) AND {' AND '.join(bounds)})")
    return clauses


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
            f"time > '{cql_time(after)}'",
            f"time < '{cql_time(before)}'",
            *bounds,
        )
        for location, after, before in gaps
    ]


def api_starts(query: Query, locations: set[str]) -> dict[str, pd.Timestamp]:
    """The first ``time`` the API has for each location, if it has one."""
    if not locations:
        return {}
    request = {
        "monitoring_location_id": sorted(locations),
        "statistic_id": [query.layout.metadata_statistic],
        **query.filters(frozenset({"parameter_code"})),
        "properties": ["monitoring_location_id", "begin"],
        "skip_geometry": True,
        "convert_type": True,
    }
    df, _ = get_ogc_data(request, "time-series-metadata")
    if df.empty:
        return {}
    begin = pd.to_datetime(df["begin"], utc=True)
    first = begin.groupby(df["monitoring_location_id"]).min().dropna()
    return {str(location): time for location, time in first.items()}


def _windows(
    query: Query, starts: dict[str, pd.Timestamp]
) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """The query's ``time`` in windows one request can cover, newest first.

    An open start is the earliest of ``starts``. There is always one window, so
    the answer has the API's columns when no location has a record.
    """
    width = timedelta(days=query.layout.max_days or 0)
    # An open end is a day from now, for a record newer than this clock.
    end = (
        query.end
        if query.end is not None
        else pd.Timestamp.now(tz="UTC") + timedelta(days=1)
    )
    start = (
        query.start if query.start is not None else min(starts.values(), default=end)
    )
    windows: list[tuple[pd.Timestamp, pd.Timestamp]] = []
    while not windows or end > start:
        windows.append((max(start, end - width), end))
        end = windows[-1][0]
    return windows


def _gaps_within(
    gaps: list[tuple[str, pd.Timestamp, pd.Timestamp]],
    start: pd.Timestamp,
    end: pd.Timestamp,
) -> list[tuple[str, pd.Timestamp, pd.Timestamp]]:
    """The gaps that overlap a window."""
    return [gap for gap in gaps if gap[1] < end and gap[2] > start]


def _missing_clauses(
    missing: set[str], conditions: list[str], step: int = _LOCATIONS_PER_CLAUSE
) -> list[str]:
    """The whole query, for the locations without a usable file."""
    return [_clause(part, *conditions) for part in _parts(sorted(missing), step)]


def _windowed_clauses(
    query: Query,
    cutoffs: dict[str, pd.Timestamp],
    missing: set[str],
    gaps: list[tuple[str, pd.Timestamp, pd.Timestamp]],
    starts: dict[str, pd.Timestamp],
) -> list[str]:
    """The change query's clauses, repeated for each window of its ``time``.

    The API measures conditions joined by ``OR`` from the earliest time to the
    latest, so a request can hold only one window. Each clause is therefore a
    request of its own, and includes every filter: a list left to the chunker
    would take chunks from the clauses. A window names only the locations whose
    records reach it.
    """
    windows = _windows(query, starts)
    fixed = _in_clauses(query, IMMUTABLE_FILTERS)
    mutable = _in_clauses(query, MUTABLE_FILTERS)
    step = _windowed_step(len(cutoffs), len(windows))
    # The windows share a boundary, which only the later one includes.
    ends = ["<=", *["<"] * (len(windows) - 1)]
    clauses: list[str] = []
    for (start, end), op in zip(windows, ends, strict=True):
        bounds = [f"time >= '{cql_time(start)}'", f"time {op} '{cql_time(end)}'"]
        bounds += fixed
        reached = {location for location, first in starts.items() if first <= end}
        changing = {k: v for k, v in cutoffs.items() if k in reached}
        clauses += _shared_change_clauses(changing, bounds, step)
        clauses += _gap_clauses(_gaps_within(gaps, start, end), bounds)
        # The newest window names every location without a file, for one the
        # metadata does not list.
        clauses += _missing_clauses(
            missing if op == "<=" else missing & reached,
            [*mutable, *bounds],
            _LOCATIONS_PER_CHANGE_REQUEST,
        )
    return clauses


def _windowed_step(changing: int, windows: int) -> int:
    """How many locations each windowed change clause names.

    As few as the concurrency cap allows, and never many: over an old window
    the API took 3 s for 1 location, 16 s for 20, and over 58 s for 100 (cold,
    2026-12-21).
    """
    cap = configuration.concurrency(adapter="waterdata")
    step = 1 if cap is None else -(-changing * windows // cap)
    return max(1, min(step, _LOCATIONS_PER_CHANGE_REQUEST))


def _in_clauses(query: Query, names: frozenset[str]) -> list[str]:
    """The query's filters in ``names`` as CQL.

    :func:`merge` applies a filter left out here as too long for a clause.
    """
    return [
        cql_in_clause(column, values, remedy=f"Remove that value from {column}.")
        for column, values in query.filters(names).items()
        if 0 < len(values) <= _VALUES_PER_CLAUSE
    ]


def query_api(
    query: Query,
    cutoffs: dict[str, pd.Timestamp],
    missing: set[str],
    gaps: list[tuple[str, pd.Timestamp, pd.Timestamp]],
    starts: dict[str, pd.Timestamp],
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
    change clauses include no bounds, so :func:`merge` keeps the rows to the
    interval; the missing-location clause includes the bounds. A ``continuous``
    request sends ``time``. When one request cannot cover it, the clauses are
    repeated for each window of it (:func:`_windowed_clauses`), and ``starts``
    says how far back each location's records go.
    """
    changing = {k: v for k, v in cutoffs.items() if k not in missing}
    dropped = {"monitoring_location_id", *MUTABLE_FILTERS}
    if query.needs_windows:
        clauses = _windowed_clauses(query, changing, missing, gaps, starts)
        dropped |= {"time", *IMMUTABLE_FILTERS}
    else:
        bounds: list[str] = []
        if not query.layout.bounds_changes:
            bounds = query.time_clauses
            dropped.add("time")
        mutable = _in_clauses(query, MUTABLE_FILTERS)
        clauses = [
            *_change_clauses(changing, [], _change_step(len(changing))),
            *_gap_clauses(gaps, bounds),
            *_missing_clauses(missing, [*mutable, *bounds]),
        ]
    request = {k: v for k, v in query.args.items() if k not in dropped}
    # The merge needs the API's types; the engine converts only when asked.
    request["convert_type"] = True
    request["filter"] = " OR ".join(clauses)
    request["filter_lang"] = "cql-text"
    # The cap is the clause count and replaces the caller's ``parallel_chunks``.
    # A list such as ``parameter_code`` takes its chunks from the same cap.
    return get_ogc_data(request, query.collection, max_chunks=len(clauses))


def _within(api: pd.DataFrame, query: Query) -> pd.DataFrame:
    """The rows the query asked for, where the change query asked for more.

    A change clause without bounds also returns records outside ``time`` that
    changed since the snapshot, and a windowed one leaves out a filter too long
    to send. The merge would keep them.
    """
    if api.empty:
        return api
    for column, values in query.filters(IMMUTABLE_FILTERS).items():
        if len(values) > _VALUES_PER_CLAUSE:
            api = api[api[column].isin(values)]
    if query.start is None and query.end is None:
        return api
    time = pd.to_datetime(api["time"], utc=True)
    inside = pd.Series(True, index=api.index)
    if query.start is not None:
        inside &= time >= query.start
    if query.end is not None:
        inside &= time <= query.end
    return api[inside]


def call_metadata(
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


def merge(
    file_rows: pd.DataFrame,
    api: pd.DataFrame,
    query: Query,
    points: dict[str, Any],
) -> pd.DataFrame:
    """Concatenate, keep the newest version of shared records, filter, sort.

    The API's version takes precedence over a file's, and a newer file's over an
    older file's. ``api`` is the change query's result as the engine returned
    it, so its rows outside the query's ``time`` are dropped first.
    """
    api = _within(api, query)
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
    for column, values in query.filters(MUTABLE_FILTERS).items():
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
