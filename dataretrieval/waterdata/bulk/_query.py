"""A bulk getter call, parsed once: its locations, filters, and ``time``.

Also how each collection is published as files (:class:`_Layout`), so the
steps that read them do not test the collection's name.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from functools import cached_property
from typing import Any

import pandas as pd

from dataretrieval._validation import require_argument
from dataretrieval.ogc import format_one, is_blank
from dataretrieval.waterdata.catalog import _as_list, format_time

__all__ = [
    "IMMUTABLE_FILTERS",
    "MUTABLE_FILTERS",
    "Query",
    "accepts",
    "cql_time",
    "files_query",
    "parse",
]


#: Row filters the bulk getters accept on immutable columns, fixed when a record
#: is written.
IMMUTABLE_FILTERS = frozenset(
    {"parameter_code", "statistic_id", "time_series_id", "unit_of_measure"}
)


#: Row filters on mutable columns, which a record can change later: applied after
#: the merge.
MUTABLE_FILTERS = frozenset({"approval_status", "method_category"})


#: The other arguments the bulk getters accept.
_ACCEPTED = frozenset({"monitoring_location_id", "time", "skip_geometry"})


#: ``current`` contains about the last 150 days. Skip ``historical`` only when the
#: query starts well inside that window.
_CURRENT_WINDOW = timedelta(days=120)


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
    #: The widest ``time`` the API accepts, in days, as the argument or in a
    #: filter. It rejects a wider or open-started one with HTTP 400, and
    #: without a ``time`` searches only the last year (measured 2026-12-21).
    max_days: int | None
    #: Whether the change clauses include the query's ``time``. Without it, a
    #: daily change query is faster and a continuous one far slower
    #: (measured 2026-11-24).
    bounds_changes: bool
    #: The API returns only the most recent year when ``time`` is omitted,
    #: where the files contain the whole record.
    api_defaults_to_year: bool


_ROW_FILTERS = IMMUTABLE_FILTERS | MUTABLE_FILTERS


_LAYOUTS = {
    "daily": _Layout(
        # ``daily`` has no ``method_category`` column.
        row_filters=_ROW_FILTERS - {"method_category"},
        dated=True,
        has_historical=False,
        max_days=None,
        bounds_changes=False,
        api_defaults_to_year=False,
    ),
    "continuous": _Layout(
        row_filters=_ROW_FILTERS,
        dated=False,
        has_historical=True,
        max_days=1100,
        bounds_changes=True,
        api_defaults_to_year=True,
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
        """The values of each argument in ``names`` the query was given.

        An empty list is left out: as on the API path, it filters nothing.
        """
        given = {
            name: _as_list(self.args[name]) for name in sorted(names & self.args.keys())
        }
        return {name: values for name, values in given.items() if values}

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

        When it does not, only the files can answer the query. An open end has
        a day's margin, since the API measures it from its own clock.
        """
        limit = self.layout.max_days
        if limit is None or self.args.get("time") is None:
            return True
        span = self.span
        margin = 0 if self.end is not None else 1
        return span is not None and bool(span <= timedelta(days=limit - margin))

    @property
    def needs_windows(self) -> bool:
        """Whether one API request cannot cover the query's ``time``."""
        no_time = self.start is None and self.end is None
        return self.layout.max_days is not None and (no_time or not self.time_fits_api)

    @property
    def time_clauses(self) -> list[str]:
        """The ``time`` interval as CQL-text comparisons."""
        bounds = ((">=", self.start), ("<=", self.end))
        return [f"time {op} '{cql_time(t)}'" for op, t in bounds if t is not None]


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


def files_query(collection: str, args: dict[str, Any]) -> Query | None:
    """``args`` as a :class:`Query` if the files can answer it, else ``None``.

    For a caller that pages the API when the files cannot answer, so it need
    not know which arguments the files take or how :func:`parse` rejects one.
    The files cannot answer an argument the bulk getters do not take, untyped
    columns (``convert_type=False``), a query without
    ``monitoring_location_id``, a ``time`` they cannot read, such as an ISO
    8601 duration, or one string of comma-joined values, which the API splits.
    """
    if args.get("convert_type") is False:
        return None
    if set(args) - accepts(collection) - {"convert_type"}:
        return None
    if any(_is_comma_joined(value) for name, value in args.items() if name != "time"):
        return None
    try:
        return parse(collection, args)
    except ValueError:
        return None


def _is_comma_joined(value: Any) -> bool:
    """Whether ``value`` is one string with a comma, alone or in a list."""
    if isinstance(value, list) and len(value) == 1:
        value = value[0]
    return isinstance(value, str) and "," in value


def _time_bounds(
    time: Any, collection: str
) -> tuple[pd.Timestamp | None, pd.Timestamp | None]:
    """The inclusive ``time`` interval as UTC timestamps, ``None`` if open.

    For a collection of dates, each side is its UTC date, as the API path sends.
    """
    text = format_time(time, service=f"bulk {collection}")
    if text is None:
        return None, None
    start, sep, end = text.partition("/")
    end = end if sep else start

    def parse(side: str) -> pd.Timestamp | None:
        if is_blank(side):
            return None
        bound = pd.Timestamp(side).tz_convert("UTC")
        return bound.floor("D") if _LAYOUTS[collection].dated else bound

    return parse(start), parse(end)


def cql_time(time: pd.Timestamp) -> str:
    return format_one(time, date=False, name="time")
