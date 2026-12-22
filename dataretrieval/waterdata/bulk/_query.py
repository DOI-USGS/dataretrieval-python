"""A bulk getter call, parsed once: its locations, filters, and ``time``.

Also how each collection is published as files (:class:`_Layout`), so the
steps that read them do not test the collection's name.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import timedelta
from functools import cached_property
from typing import Any

import pandas as pd

from dataretrieval._validation import require_argument
from dataretrieval.ogc import cql_in_clause, cql_text_literal, format_one, is_blank
from dataretrieval.waterdata.catalog import _as_list, format_time
from dataretrieval.waterdata.utils import _with_state

__all__ = [
    "IMMUTABLE_FILTERS",
    "LOCATION_FILTERS",
    "MUTABLE_FILTERS",
    "Query",
    "accepts",
    "cql_time",
    "location_condition",
    "parse",
    "with_state_code",
]


#: Row filters the bulk getters accept on immutable columns, fixed when a record
#: is written.
IMMUTABLE_FILTERS = frozenset(
    {"parameter_code", "statistic_id", "time_series_id", "unit_of_measure"}
)


#: Row filters on mutable columns, which a record can change later: applied after
#: the merge.
MUTABLE_FILTERS = frozenset({"approval_status", "method_category"})


#: The arguments that select monitoring locations by a property the catalog has.
#: The getters also take ``state``, which is sent as ``state_code``.
LOCATION_FILTERS = (
    "agency_code",
    "state_code",
    "state_name",
    "county_code",
    "county_name",
    "site_type_code",
    "site_type",
    "hydrologic_unit_code",
)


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
    #: Whether the change requests include the query's ``time``. Without it, a
    #: daily change query is faster and a continuous one far slower
    #: (measured 2026-11-24).
    bounds_changes: bool
    #: The ``statistic_id`` the collection's series have in
    #: ``time-series-metadata``, or ``None`` for one that is never windowed.
    metadata_statistic: str | None


_ROW_FILTERS = IMMUTABLE_FILTERS | MUTABLE_FILTERS


_LAYOUTS = {
    "daily": _Layout(
        # ``daily`` has no ``method_category`` column.
        row_filters=_ROW_FILTERS - {"method_category"},
        dated=True,
        has_historical=False,
        max_days=None,
        bounds_changes=False,
        metadata_statistic=None,
    ),
    "continuous": _Layout(
        row_filters=_ROW_FILTERS,
        dated=False,
        has_historical=True,
        max_days=1100,
        bounds_changes=True,
        metadata_statistic="00011",
    ),
}


def accepts(collection: str) -> frozenset[str]:
    """The request arguments the files can answer for ``collection``, once its
    locations are known: :data:`LOCATION_FILTERS` are not among them."""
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
    #: The CQL-text expression that selects locations in the catalog, ``None``
    #: when ``locations`` names them all. With it, ``locations`` is what the
    #: caller named, possibly nothing, until :meth:`at` gives those it matched.
    condition: str | None = None

    def at(self, locations: list[str]) -> Query:
        """The same query for ``locations``."""
        return replace(self, locations=locations)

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
    def needs_windows(self) -> bool:
        """Whether one API request cannot cover the query's ``time``."""
        no_time = self.start is None and self.end is None
        return self.layout.max_days is not None and (no_time or not self.time_fits_api)


def parse(collection: str, args: dict[str, Any]) -> Query:
    """``args``, request arguments the bulk getters accept, as a :class:`Query`.

    Raises
    ------
    ValueError
        For neither a ``monitoring_location_id`` nor one of
        :data:`LOCATION_FILTERS`, an empty list of ids, or a ``time`` the files
        cannot answer, such as an ISO 8601 duration.
    """
    condition = location_condition(args)
    locations = args.get("monitoring_location_id")
    # An empty list of ids selects nothing. Ignoring it beside a location filter
    # would select every location the filter matches.
    if condition is None or locations is not None:
        locations = require_argument(
            "monitoring_location_id",
            locations or None,
            context="because the files are published per location",
            remedy=(
                "Pass one or more ids, e.g., monitoring_location_id='USGS-01646500', "
                "or omit it and select locations with an argument such as state='OH'."
            ),
        )
    start, end = _time_bounds(args.get("time"), collection)
    args = {k: v for k, v in args.items() if k not in LOCATION_FILTERS}
    return Query(collection, args, _as_list(locations or []), start, end, condition)


def with_state_code(args: dict[str, Any]) -> dict[str, Any]:
    """``args`` with ``state`` as the ``state_code`` the catalog has.

    Raises ``ValueError`` for an unrecognized ``state``, or one beside
    ``state_code`` or ``state_name``.
    """
    return _with_state(args, to="fips", into="state_code")


def location_condition(args: Mapping[str, Any]) -> str | None:
    """The :data:`LOCATION_FILTERS` in ``args`` as one CQL-text expression.

    Each is ``name = 'v'`` or ``name IN ('a', 'b')``, matched exactly, and they are
    joined by ``AND``. One that is ``None`` or empty counts as not given; with none
    given, the result is ``None``.
    """
    clauses = []
    for name in LOCATION_FILTERS:
        value = args.get(name)
        values = [] if value is None else _as_list(value)
        remedy = f"Remove that value from `{name}`."
        if len(values) == 1:
            literal = cql_text_literal(str(values[0]), remedy=remedy)
            clauses.append(f"{name} = {literal}")
        elif values:
            clauses.append(cql_in_clause(name, values, remedy=remedy))
    return " AND ".join(clauses) or None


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


def cql_time(time: pd.Timestamp) -> str:
    return format_one(time, date=False, name="time")
