"""Which path returns the result of a ``get_daily`` or ``get_continuous`` query.

The Water Data ``bulk`` setting (``WaterdataConfiguration(bulk=...)``)
chooses. ``"off"`` pages the API. ``"auto"``, the default, estimates the rows
the API would page through, without a request, and sends a large query the
files can serve to the files route of :mod:`dataretrieval.waterdata.bulk`,
which :func:`~dataretrieval.waterdata.bulk.get_daily` and
:func:`~dataretrieval.waterdata.bulk.get_continuous` use for every query. The
rule and its measurements are recorded in ADR 0014.
"""

from __future__ import annotations

import sys
import warnings
from dataclasses import dataclass
from types import FrameType
from typing import TYPE_CHECKING, Any, cast

import httpx2
import pandas as pd

from dataretrieval import configuration
from dataretrieval.interruptions import FanOutInterrupted
from dataretrieval.waterdata.bulk._getters import refused_remedy
from dataretrieval.waterdata.bulk._query import Query, files_query
from dataretrieval.waterdata.bulk._retrieval import (
    INSTALL_PYARROW,
    files_only_error,
    has_pyarrow,
    read,
)
from dataretrieval.waterdata.utils import _OUTPUT_ID_BY_COLLECTION, get_ogc_data

if TYPE_CHECKING:
    from dataretrieval._response_metadata import BaseMetadata
    from dataretrieval.transport.fanout import FanOut

__all__ = ["get_data"]


#: The ``bulk`` mode when nothing configured one: choose per query. Declared
#: here, where the choice is made, as ``api_version``'s default is declared
#: where the path is built.
_DEFAULT_BULK = "auto"


@dataclass(frozen=True)
class _Estimate:
    """The terms of one collection's row estimate."""

    #: The rows the API pages in the time the files route takes before its
    #: first file: about 1.5 s for ``daily``, 2 to 2.5 s for ``continuous``.
    base_rows: int
    #: Values per series per day.
    values_per_day: int
    #: Series per location when the query names no parameter (measured on
    #: discharge gages: all daily parameters returned 1.6-2x the rows of
    #: discharge alone).
    series_per_location: int
    #: Days assumed for an open-ended ``time``: the typical record length.
    open_ended_days: int


_ESTIMATES = {
    # The base is low, because a location with many series is underestimated
    # severalfold.
    "daily": _Estimate(5_000, 1, 2, 40 * 365),
    # Mostly 15-minute values.
    "continuous": _Estimate(10_000, 96, 3, 20 * 365),
}

# The routing rule (ADR 0014), measured against the live services with fresh
# monitoring locations for every run. Paging the API costs about 0.4 s plus
# 1 s per 5,000 rows (2026-11-24); the files cost a fixed time
# (``_Estimate.base_rows``), plus per file the rows the API would page through
# in the same time: a daily or ``current`` continuous file is small (20 of
# them added 0.4 s), a ``historical`` one is 5-15 MB.
_ROWS_PER_SMALL_FILE = 100
_ROWS_PER_HISTORICAL_FILE = 10_000


def get_data(
    args: dict[str, Any], collection: str, *, max_rows: int | None = None
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Return ``(df, md)`` for a ``daily`` or ``continuous`` query.

    :func:`~dataretrieval.waterdata.utils.get_ogc_data` with the Water Data
    ``bulk`` setting applied: the files plus the API's changes when the
    setting sends the query there, the API alone otherwise. ``args`` are the
    getter's request arguments, as built by ``_get_args``.

    Choosing a path includes keeping the result's columns independent of the
    choice. Under ``"auto"``, the record id, which the files do not contain, is
    left out of an API result too, unless ``properties`` names it; otherwise
    adding a location to a query could add or remove a column. This is why the
    router, and not the getter, drops it. Without pyarrow, a query for the
    files pages the API, with a warning.
    """
    if configuration.bulk(adapter="waterdata", default=_DEFAULT_BULK) == "off":
        return get_ogc_data(args, collection, max_rows=max_rows)
    query = _files_route(args, collection, max_rows)
    if query is not None:
        if has_pyarrow():
            return read(query, refused_remedy=refused_remedy(collection))
        error = files_only_error(query)
        if error is not None:
            raise error
        _warn_without_pyarrow()
    try:
        answer = get_ogc_data(args, collection, max_rows=max_rows)
    except FanOutInterrupted as exc:
        _drop_id_on_resume(exc, args, collection)
        raise
    return _without_id(answer, args, collection)


def _files_route(
    args: dict[str, Any], collection: str, max_rows: int | None
) -> Query | None:
    """The query to read from the files under ``"auto"``, ``None`` for the API."""
    if max_rows is not None:
        return None
    query = files_query(collection, args)
    return query if query is not None and _prefers_files(query) else None


def _prefers_files(query: Query) -> bool:
    """Whether the ``"auto"`` bulk mode should read the files for ``query``.

    The files win when the estimated rows exceed the collection's
    ``base_rows`` plus a per-location download cost. The estimate needs no
    request: locations x series x values per day x days.
    """
    per_file = (
        _ROWS_PER_HISTORICAL_FILE if query.needs_historical else _ROWS_PER_SMALL_FILE
    )
    base = _ESTIMATES[query.collection].base_rows
    return _estimated_rows(query) >= base + per_file * len(query.locations)


#: The arguments that say how many series a location has.
_SERIES_ARGUMENTS = frozenset({"time_series_id", "parameter_code", "statistic_id"})


def _estimated_rows(query: Query) -> float:
    estimate, locations = _ESTIMATES[query.collection], len(query.locations)
    # An empty list filters nothing: the API returns every series.
    given = {
        name: len(values)
        for name, values in query.filters(_SERIES_ARGUMENTS).items()
        if values
    }
    series: float = estimate.series_per_location
    if "time_series_id" in given:
        series = given["time_series_id"] / locations
    elif "parameter_code" in given:
        series = given["parameter_code"] * given.get("statistic_id", 1)
    span = query.span
    days = (
        float(estimate.open_ended_days)
        if span is None
        else max(span.total_seconds() / 86400, 1.0)
    )
    return locations * series * estimate.values_per_day * days


def _without_id(
    answer: tuple[pd.DataFrame, BaseMetadata], args: dict[str, Any], collection: str
) -> tuple[pd.DataFrame, BaseMetadata]:
    """An API answer without the record id, unless ``properties`` names it."""
    df, md = answer
    column = _OUTPUT_ID_BY_COLLECTION[collection]
    # ``properties`` may name it by the API's name, ``id``.
    if {column, "id"} & set(args.get("properties") or []):
        return df, md
    return df.drop(columns=column, errors="ignore"), md


class _WithoutIdCall:
    """An interrupted API call whose resumed result has no record id either.

    ``exc.call.resume()`` returns the engine's own result, so without this an
    interrupted call would return the id column that an uninterrupted one does
    not. ``partial_frame`` is raw, before the id is renamed, so it passes through.
    """

    def __init__(self, inner: FanOut[Any], args: dict[str, Any], collection: str):
        self._inner = inner
        self._args = args
        self._collection = collection

    @property
    def partial_frame(self) -> pd.DataFrame:
        return self._inner.partial_frame

    @property
    def partial_response(self) -> httpx2.Response | None:
        return self._inner.partial_response

    def resume(self) -> tuple[pd.DataFrame, BaseMetadata]:
        try:
            answer = self._inner.resume()
        except FanOutInterrupted as exc:
            _drop_id_on_resume(exc, self._args, self._collection)
            raise
        return _without_id(answer, self._args, self._collection)


def _drop_id_on_resume(
    exc: FanOutInterrupted, args: dict[str, Any], collection: str
) -> None:
    """Make ``exc.call.resume()`` return the columns the call would have."""
    if exc.call is not None:
        # ``exc.call`` is typed as the fan-out; this wrapper has its interface.
        # An interruption raised inside the wrapper is bound to the inner call,
        # so this never wraps a wrapper.
        cast("Any", exc).call = _WithoutIdCall(exc.call, args, collection)


def _warn_without_pyarrow() -> None:
    """Warn that a query for the files pages the API instead."""
    warnings.warn(
        "The bulk setting sent this query to the published files, but reading "
        "them needs pyarrow, which is not installed, so it paged the API. "
        f"Install it with {INSTALL_PYARROW}.",
        stacklevel=_caller_stacklevel(),
    )


def _caller_stacklevel() -> int:
    """The ``stacklevel`` of the first frame outside ``dataretrieval``.

    For a warning raised by the function that calls this one, so the warning
    names the caller's line however many of the package's functions are
    between them. ``warnings.warn``'s ``skip_file_prefixes`` does the same
    from Python 3.12, and the package supports 3.11.
    """
    frame = sys._getframe(1)  # the function that warns: stacklevel 1
    level = 1
    while frame.f_back is not None and _in_package(frame):
        frame, level = frame.f_back, level + 1
    return level


def _in_package(frame: FrameType) -> bool:
    name = str(frame.f_globals.get("__name__", ""))
    return name == "dataretrieval" or name.startswith("dataretrieval.")
