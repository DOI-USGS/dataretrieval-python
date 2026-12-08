"""Low-level OGC policy: the dialect type and control validation.

This module is the one definition of the :class:`OgcDialect` type
(the per-API differences the generic request builder needs) and OGC control validation.
It depends only on the stdlib, so any OGC submodule can import it without
creating cycles.

It names no endpoint: which API an OGC call targets is the *adapter's*
policy, supplied per call as ``base_url``. A default here would
direct every generic OGC caller to one API.

It must not import engine, shaping, or any collection adapter.
"""

from __future__ import annotations

import numbers
from collections.abc import Mapping
from dataclasses import dataclass, field


def _require_positive_int(
    value: int, name: str, *, examples: str | None = None
) -> None:
    """Validate a positive-integer OGC count control.

    Any :class:`numbers.Integral` is accepted, including NumPy and pandas
    integers, but ``bool`` is rejected despite being an ``Integral`` subtype.
    """
    if not isinstance(value, numbers.Integral) or isinstance(value, bool) or value < 1:
        eg = f", e.g. {examples}" if examples else ""
        raise ValueError(f"{name} must be a positive integer{eg} (got {value!r}).")


# ---------------------------------------------------------------------------
# Dialect type
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class OgcDialect:
    """Per-API differences the generic request builder must handle.

    Attributes
    ----------
    lists_as_cql2 : bool
        Whether a filter with more than one value is sent as a CQL2 ``in``
        predicate, rather than as a comma-joined GET value (``site=A,B``, the
        default) that the API would read as one value.
    date_only_services : frozenset[str]
        Collections whose time arguments are rendered date-only
        (``YYYY-MM-DD``) rather than as a full UTC datetime. The
        ``last_modified`` parameter is always rendered as a full datetime
        regardless of this set.
    time_cols : frozenset[str]
        Result columns to coerce to datetime when ``convert_type`` is set. Empty by
        default, so the generic engine has no API-specific column list; each API
        supplies its own.
    numerical_cols : frozenset[str]
        Result columns to coerce to numeric when ``convert_type`` is set.
    sort_cols : tuple[str, ...]
        Columns to sort the combined result by, in priority order. Sorting
        is applied only when the first (primary) column is present; any
        later columns also present are added as secondary keys.
    open_start : str
        The string written for the open start of a date range: ``".."``
        (``"../2024-01-01"``, the default) or ``""`` (``"/2024-01-01"``).
        OGC API Features allows both, but each service accepts only one: the
        Water Data API rejects an empty start with HTTP 400, and the NGWMN
        firewall rejects ``"../"`` with HTTP 403.
    time_chunk_days : Mapping[str, int]
        Collections whose closed ``time_param`` interval a ``parallel_chunks``
        setting above 1 divides, each mapped to its minimum chunk length in
        days. An interval in a collection not listed is never divided. Empty by
        default.
    time_param : str
        The argument that contains the time interval ``time_chunk_days`` divides:
        ``datetime`` (the default, the OGC API Features name) or the API's own
        name for it.
    """

    lists_as_cql2: bool = False
    date_only_services: frozenset[str] = field(default_factory=frozenset)
    # Out of the hash so the frozen dialect stays hashable.
    time_chunk_days: Mapping[str, int] = field(default_factory=dict, hash=False)
    time_param: str = "datetime"
    time_cols: frozenset[str] = field(default_factory=frozenset)
    numerical_cols: frozenset[str] = field(default_factory=frozenset)
    sort_cols: tuple[str, ...] = field(default_factory=tuple)
    open_start: str = ".."


# Default dialect: a plain OGC API, with lists comma-joined in the URL and every
# time argument rendered as a full UTC datetime.
DEFAULT_DIALECT = OgcDialect()
