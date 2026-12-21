"""Which path returns the result of a ``get_daily`` or ``get_continuous`` query.

The Water Data ``auto_routing`` setting
(``WaterdataConfiguration(auto_routing=...)``) chooses. ``False``, the default,
pages the API. ``True`` estimates the rows
the API would page through, without a request, and sends a large query the
files can serve to the files route of :mod:`dataretrieval.waterdata.bulk`,
which :func:`~dataretrieval.waterdata.bulk.get_daily` and
:func:`~dataretrieval.waterdata.bulk.get_continuous` use for every query. The
rule and its measurements are recorded in ADR 0014.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pandas as pd

from dataretrieval import configuration
from dataretrieval.waterdata.bulk._retrieval import (
    INSTALL_PYARROW,
    Query,
    files_only_error,
    files_query,
    has_pyarrow,
    read,
)
from dataretrieval.waterdata.utils import get_ogc_data

if TYPE_CHECKING:
    from dataretrieval._response_metadata import BaseMetadata

__all__ = ["get_data"]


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
    ``auto_routing`` setting applied: the files plus the API's changes when the
    setting sends the query there, the API alone otherwise. ``args`` are the
    getter's request arguments, as built by ``_get_args``.

    With ``auto_routing``, an API result has no record id unless ``properties``
    names it. The files do not contain one, and otherwise adding a location to
    a query could remove a column. Without pyarrow, a query for the files pages
    the API, with a warning.
    """
    # Off by default, because the files can return a record the API has deleted
    # (ADR 0014).
    if not configuration.auto_routing(adapter="waterdata"):
        return get_ogc_data(args, collection, max_rows=max_rows)
    query = _files_route(args, collection, max_rows)
    if query is not None:
        if has_pyarrow():
            return read(query)
        error = files_only_error(query)
        if error is not None:
            raise error
        _warn_without_pyarrow()
    return get_ogc_data(args, collection, max_rows=max_rows, include_id=False)


def _files_route(
    args: dict[str, Any], collection: str, max_rows: int | None
) -> Query | None:
    """The query to read from the files with ``auto_routing``, ``None`` for the API."""
    if max_rows is not None:
        return None
    query = files_query(collection, args)
    if query is None:
        return None
    if query.layout.api_defaults_to_year and query.start is None and query.end is None:
        # The setting must not change which records the query requests.
        return None
    return query if _prefers_files(query) else None


def _prefers_files(query: Query) -> bool:
    """Whether ``auto_routing`` should read the files for ``query``.

    They do when the API rejects the query's ``time``, or when the estimated
    rows exceed the collection's ``base_rows`` plus a per-location download
    cost. The estimate needs no request: locations x series x values per day x
    days.
    """
    if not query.time_fits_api:
        return True
    per_file = (
        _ROWS_PER_HISTORICAL_FILE if query.needs_historical else _ROWS_PER_SMALL_FILE
    )
    base = _ESTIMATES[query.collection].base_rows
    return _estimated_rows(query) >= base + per_file * len(query.locations)


#: The arguments that say how many series a location has.
_SERIES_ARGUMENTS = frozenset({"time_series_id", "parameter_code", "statistic_id"})


def _estimated_rows(query: Query) -> float:
    estimate, locations = _ESTIMATES[query.collection], len(query.locations)
    given = {
        name: len(values) for name, values in query.filters(_SERIES_ARGUMENTS).items()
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


def _warn_without_pyarrow() -> None:
    """Warn that a query for the files pages the API instead."""
    warnings.warn(
        "The auto_routing setting sent this query to the published files, but reading "
        "them needs pyarrow, which is not installed, so it paged the API. "
        f"Install it with {INSTALL_PYARROW}.",
        stacklevel=4,  # the getter's caller: this, get_data, the getter
    )
