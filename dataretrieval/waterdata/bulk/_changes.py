"""The change query, and merging its rows with the files' rows.

Steps 4 and 5 of :mod:`~dataretrieval.waterdata.bulk._retrieval`.
"""

from __future__ import annotations

from collections.abc import Iterable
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
from dataretrieval.waterdata.bulk._query import MUTABLE_FILTERS, Query, cql_time
from dataretrieval.waterdata.catalog import _ID_REMEDY
from dataretrieval.waterdata.utils import (
    _OUTPUT_ID_BY_COLLECTION,
    WATERDATA_DIALECT,
    get_ogc_data,
)

__all__ = ["call_metadata", "merge", "query_api"]


#: The maximum number of monitoring locations in one ``IN`` clause of the change
#: query. The OGC chunker splits a filter only at top-level ``OR``, so each
#: clause must fit one ~8 KB request; 100 of the longest ids
#: (``OH015-383638082103300``) are about 2.5 KB.
_LOCATIONS_PER_CLAUSE = 100


#: The API takes longer to answer a change request the more locations it names, so
#: the locations are spread over requests that run at once. Up to 80 locations
#: are spread evenly over 8 requests (``_CHANGE_REQUESTS``). More are sent 10 to a
#: request (``_LOCATIONS_PER_CHANGE_REQUEST``), or more than 10 when that would take
#: more requests than the concurrency cap allows at once.
_CHANGE_REQUESTS = 8


_LOCATIONS_PER_CHANGE_REQUEST = 10


def _parts(locations: list[str], step: int = _LOCATIONS_PER_CLAUSE) -> list[list[str]]:
    """``locations`` in lists of at most ``step``."""
    return [locations[i : i + step] for i in range(0, len(locations), step)]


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
        _clause(part, f"last_modified >= '{cql_time(day)}'", *bounds)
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
            f"time > '{cql_time(after)}'",
            f"time < '{cql_time(before)}'",
            *bounds,
        )
        for location, after, before in gaps
    ]


def query_api(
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
    change clauses include no bounds, so :func:`merge` keeps the rows to the
    interval; the missing-location clause includes the bounds. A ``continuous``
    request sends ``time``, or, when the API rejects it, every clause
    includes the bounds instead.
    """
    sends_time = query.layout.bounds_changes and query.time_fits_api
    bounds = [] if sends_time else query.time_clauses
    mutable = [
        cql_in_clause(column, values, remedy=f"Remove that value from {column}.")
        for column, values in query.filters(MUTABLE_FILTERS).items()
    ]
    clauses = [
        *_change_clauses(
            cutoffs, missing, bounds if query.layout.bounds_changes else []
        ),
        *_gap_clauses(gaps, bounds),
        *(_clause(part, *mutable, *bounds) for part in _parts(sorted(missing))),
    ]
    dropped = {"monitoring_location_id", *MUTABLE_FILTERS}
    if not sends_time:
        dropped.add("time")
    request = {k: v for k, v in query.args.items() if k not in dropped}
    # The merge needs the API's types; the engine converts only when asked.
    request["convert_type"] = True
    request["filter"] = " OR ".join(clauses)
    request["filter_lang"] = "cql-text"
    # The cap is the clause count and replaces the caller's ``parallel_chunks``.
    # A list such as ``parameter_code`` takes its chunks from the same cap.
    return get_ogc_data(request, query.collection, max_chunks=len(clauses))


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


def call_metadata(
    md: BaseMetadata, searched: httpx2.Response, *responses: httpx2.Response | None
) -> BaseMetadata:
    """``md`` for the whole call, as the API reports a query it splits.

    The URL returned is the catalog search's, and the time is the sum of every
    request's. The headers are those with the lowest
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
