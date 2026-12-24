"""The change query, and merging its rows with the files' rows.

The change query of steps 1 and 4 of
:mod:`~dataretrieval.waterdata.bulk._retrieval`, and the merge of step 5.
"""

from __future__ import annotations

from collections.abc import Sequence, Set
from datetime import timedelta
from functools import cached_property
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
from dataretrieval.exceptions import NetworkError, TransientError
from dataretrieval.ogc import (
    GEOPANDAS,
    cql_in_clause,
    sort_rows,
)
from dataretrieval.transport.fanout import FanOut, empty_response
from dataretrieval.transport.retry import retry_sync
from dataretrieval.waterdata.bulk._query import (
    MUTABLE_FILTERS,
    Query,
    cql_time,
)
from dataretrieval.waterdata.catalog import _ID_REMEDY
from dataretrieval.waterdata.utils import (
    _OUTPUT_ID_BY_COLLECTION,
    WATERDATA_DIALECT,
    ogc_call,
)

__all__ = [
    "ChangeQuery",
    "call_metadata",
    "changes_since",
    "merge",
]


#: How far back the change query asks before the files are read. An active
#: location's cutoff is at most this old: its file is written every night, and the
#: cutoff is at most ``_files._WRITE_MARGIN`` before that. A longer guess saved the
#: second request at other locations, but its larger answer took more time
#: (measured 2026-12-21).
_CHANGES_GUESS = timedelta(days=2)


#: The most monitoring locations one request names.
_LOCATIONS_PER_REQUEST = 100


#: The API takes longer to answer a change request the more locations it names, so
#: the locations are spread over requests that run at once. Up to 80 locations
#: are spread evenly over 8 requests (``_CHANGE_REQUESTS``). More are sent 10 to a
#: request (``_LOCATIONS_PER_CHANGE_REQUEST``), or more than 10 when that would take
#: more requests than the concurrency cap allows at once, up to
#: ``_CUTOFFS_PER_REQUEST`` or ``_LOCATIONS_PER_REQUEST``.
_CHANGE_REQUESTS = 8


_LOCATIONS_PER_CHANGE_REQUEST = 10


#: The most locations one change request names when their cutoffs differ. Its
#: filter then has a clause for each, about 130 bytes once encoded, and the API
#: rejects a request over 8,200. The rest is for the query's other filters.
_CUTOFFS_PER_REQUEST = 25


def _parts(locations: list[str], step: int = _LOCATIONS_PER_REQUEST) -> list[list[str]]:
    """``locations`` in lists of at most ``step``."""
    return [locations[i : i + step] for i in range(0, len(locations), step)]


def _changed_since(
    cutoffs: dict[str, pd.Timestamp], locations: list[str]
) -> dict[str, Any]:
    """The request for the records of ``locations`` changed after their cutoffs."""
    by_cutoff: dict[pd.Timestamp, list[str]] = {}
    for location in locations:
        by_cutoff.setdefault(cutoffs[location], []).append(location)
    since = [
        (f"last_modified > '{cql_time(cutoff)}'", locations)
        for cutoff, locations in sorted(by_cutoff.items())
    ]
    text = since[0][0]
    if len(since) > 1:
        each = (
            f"({cql_in_clause('monitoring_location_id', ids, remedy=_ID_REMEDY)}"
            f" AND {changed})"
            for changed, ids in since
        )
        # The parentheses keep the chunker from splitting the cutoffs apart.
        text = f"({' OR '.join(each)})"
    return {
        "monitoring_location_id": locations,
        "filter": text,
        "filter_lang": "cql-text",
    }


def _change_step(cutoffs: dict[str, pd.Timestamp]) -> int:
    """How many locations each change request names."""
    changing = len(cutoffs)
    most = (
        _CUTOFFS_PER_REQUEST
        if len(set(cutoffs.values())) > 1
        else _LOCATIONS_PER_REQUEST
    )
    step = min(_LOCATIONS_PER_CHANGE_REQUEST, -(-changing // _CHANGE_REQUESTS))
    # Requests beyond the concurrency cap wait their turn, so they add only quota.
    cap = configuration.concurrency(adapter="waterdata")
    if cap is not None:
        step = max(step, -(-changing // cap))
    return max(1, min(step, most))


def _interval(start: pd.Timestamp | None, end: pd.Timestamp | None) -> str:
    """A closed ``time`` argument. Two requests may share a boundary: the engine
    drops a record that several return."""
    sides = ("" if side is None else cql_time(side) for side in (start, end))
    return "/".join(sides)


def _starts_call(query: Query) -> FanOut[Any]:
    """The call for the first ``time`` of each series the query asks for."""
    request = {
        "monitoring_location_id": query.locations,
        "statistic_id": [query.layout.metadata_statistic],
        **query.filters(frozenset({"parameter_code"})),
        "properties": ["monitoring_location_id", "begin"],
        "skip_geometry": True,
        "convert_type": True,
    }
    return ogc_call(request, "time-series-metadata")


def _first_times(series: pd.DataFrame) -> dict[str, pd.Timestamp]:
    """Each location's first ``time``, from the frame of :func:`_starts_call`."""
    if series.empty:
        return {}
    begin = pd.to_datetime(series["begin"], utc=True)
    first = begin.groupby(series["monitoring_location_id"]).min().dropna()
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


def _windowed_step(changing: int, windows: int) -> int:
    """How many locations each windowed change request names.

    As few as the concurrency cap allows, and never many: over an old window
    the API took 3 s for 1 location, 16 s for 20, and over 58 s for 100 (cold,
    2026-12-21).
    """
    cap = configuration.concurrency(adapter="waterdata")
    step = 1 if cap is None else -(-changing * windows // cap)
    return max(1, min(step, _LOCATIONS_PER_CHANGE_REQUEST))


def _whole_query(
    query: Query, missing: Set[str], step: int, **time: Any
) -> list[dict[str, Any]]:
    """The whole query, for the locations without a usable file."""
    mutable = {k: v for k, v in query.filters(MUTABLE_FILTERS).items() if v}
    return [
        {"monitoring_location_id": part, **mutable, **time}
        for part in _parts(sorted(missing), step)
    ]


def _gap_requests(
    gaps: Sequence[tuple[str, pd.Timestamp, pd.Timestamp]],
    start: pd.Timestamp | None,
    end: pd.Timestamp | None,
) -> list[dict[str, Any]]:
    """Every record between a location's two files, within ``start`` and ``end``."""
    requests = []
    for location, after, before in gaps:
        first = after if start is None else max(after, start)
        last = before if end is None else min(before, end)
        if first < last:
            time = _interval(first, last)
            requests.append({"monitoring_location_id": [location], "time": time})
    return requests


def _whole_requests(
    query: Query,
    cutoffs: dict[str, pd.Timestamp],
    missing: Set[str],
    gaps: Sequence[tuple[str, pd.Timestamp, pd.Timestamp]],
) -> list[dict[str, Any]]:
    """The change query's requests, each for the query's whole ``time``."""
    time = {"time": query.args.get("time")}
    return [
        *(
            {
                **_changed_since(cutoffs, part),
                **(time if query.layout.bounds_changes else {}),
            }
            for part in _parts(sorted(cutoffs), _change_step(cutoffs))
        ),
        *_gap_requests(gaps, query.start, query.end),
        *_whole_query(query, missing, _LOCATIONS_PER_REQUEST, **time),
    ]


def _windowed_requests(
    query: Query,
    cutoffs: dict[str, pd.Timestamp],
    missing: Set[str],
    gaps: Sequence[tuple[str, pd.Timestamp, pd.Timestamp]],
    starts: dict[str, pd.Timestamp],
) -> list[dict[str, Any]]:
    """The change query's requests for each window of its ``time``.

    A request for a window names only the locations whose records begin before the
    window ends: the others have nothing in it. The newest window names every
    location, because the first record of some may not be known. The query's filters
    do not affect which locations a window names.
    """
    windows = _windows(query, starts)
    step = _windowed_step(len(cutoffs), len(windows))
    newest, *older = windows
    named = [(newest, set(query.locations))]
    named += [(w, {k for k, first in starts.items() if first <= w[1]}) for w in older]
    requests: list[dict[str, Any]] = []
    for (start, end), reached in named:
        time = _interval(start, end)
        changing = _parts(sorted(cutoffs.keys() & reached), step)
        requests += [{**_changed_since(cutoffs, p), "time": time} for p in changing]
        requests += _gap_requests(gaps, start, end)
        requests += _whole_query(
            query, missing & reached, _LOCATIONS_PER_CHANGE_REQUEST, time=time
        )
    return requests


def change_requests(
    query: Query,
    cutoffs: dict[str, pd.Timestamp],
    starts: dict[str, pd.Timestamp],
    *,
    missing: Set[str] = frozenset(),
    gaps: Sequence[tuple[str, pd.Timestamp, pd.Timestamp]] = (),
) -> list[dict[str, Any]]:
    """The requests for the changes after each of ``cutoffs``, and what the files lack.

    Some are for the changes, one is for each gap between a location's two
    files, and some are for the locations without a usable file.

    Filters on mutable columns are sent only for locations without a file. A
    change request must also return a record that has just left the filter, so the
    merge can drop the file's stale copy; the merge applies them.

    A ``daily`` change request sends no ``time``
    (:attr:`_Layout.bounds_changes`), so :func:`merge` keeps the rows to the
    interval. When one request cannot cover the query's ``time``, the requests
    are repeated for each window of it, and ``starts`` says how far back each
    location's records go.
    """
    if query.needs_windows:
        return _windowed_requests(query, cutoffs, missing, gaps, starts)
    return _whole_requests(query, cutoffs, missing, gaps)


def _finished(call: FanOut[Any]) -> tuple[pd.DataFrame, BaseMetadata]:
    """The whole call's rows and metadata.

    When nothing has changed, the engine asks for the collection's schema once
    every request is done. The fan-out neither retries that request nor makes
    its failure resumable, so it is done here, to keep the downloads.
    """
    try:
        return retry_sync(call.resume, call.retry_policy)
    except (TransientError, NetworkError) as e:
        interrupted = call.wrap_failure(e)
        if interrupted is None:
            raise
        raise interrupted from e


def changes_since(
    query: Query, cutoffs: dict[str, pd.Timestamp], missing: Set[str]
) -> pd.DataFrame:
    """The API's rows changed after ``cutoffs``, and every row of ``missing``.

    As published, without type conversion or geometry, for a caller that has read
    the files itself.
    """
    requests = change_requests(query, cutoffs, {}, missing=missing)
    as_published = {"convert_type": False, "skip_geometry": True}
    return _finished(ogc_call(as_published, query.collection, requests=requests))[0]


class ChangeQuery:
    """The change query, sent in two rounds.

    ``call`` runs beside the downloads, for the records changed since a guess at
    the files' age. :meth:`complete` adds what the files turned out to need.
    Either can run again after an interruption.
    """

    def __init__(self, query: Query) -> None:
        self.query = query
        self.guess = (pd.Timestamp.now(tz="UTC") - _CHANGES_GUESS).floor("D")
        #: Asks for each location's first record. ``call`` needs the answer, so a
        #: caller with other requests to send runs it with them first. ``None``
        #: when one request can cover the query's ``time``.
        self.first_records = _starts_call(query) if query.needs_windows else None
        self._completed = False

    @cached_property
    def _starts(self) -> dict[str, pd.Timestamp]:
        if self.first_records is None:
            return {}
        return _first_times(self.first_records.resume()[0])

    @cached_property
    def call(self) -> FanOut[Any]:
        """The first round. Reading this sends ``first_records`` if it has not run."""
        guess = dict.fromkeys(self.query.locations, self.guess)
        return self._divided(change_requests(self.query, guess, self._starts))

    def complete(
        self,
        cutoffs: dict[str, pd.Timestamp],
        gaps: Sequence[tuple[str, pd.Timestamp, pd.Timestamp]],
    ) -> tuple[pd.DataFrame, BaseMetadata]:
        """The rows and metadata, once the files are read.

        A location without a cutoff has no usable file, and gets the whole query.
        """
        if not self._completed:
            older = {
                location: cutoff
                for location, cutoff in cutoffs.items()
                if cutoff < self.guess
            }
            requests = change_requests(
                self.query,
                older,
                self._starts,
                missing=set(self.query.locations) - cutoffs.keys(),
                gaps=gaps,
            )
            if requests:
                self.call.add(self._divided(requests).plan)
            self._completed = True
        return _finished(self.call)

    def _divided(self, requests: list[dict[str, Any]]) -> FanOut[Any]:
        """The change query, divided into ``requests``."""
        divided = {"monitoring_location_id", "time", *MUTABLE_FILTERS}
        shared = {k: v for k, v in self.query.args.items() if k not in divided}
        # The merge needs the API's types; the engine converts only when asked.
        shared["convert_type"] = True
        return ogc_call(shared, self.query.collection, requests=requests)


def _within(api: pd.DataFrame, query: Query) -> pd.DataFrame:
    """The rows the query asked for, where the change query asked for more.

    A change request without ``time`` also returns records outside ``time`` that
    changed since the snapshot. The merge would keep them.
    """
    if api.empty:
        return api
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
