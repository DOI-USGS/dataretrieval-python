"""Data-shaping helpers, plus re-exports for names documented at this path.

What is *defined* here is frame reshaping that names no service: building a UTC
datetime column out of the separate date/time/zone columns a caller names.
The one-shot HTTP query path is in :mod:`dataretrieval._querying` and the
WQX3 / legacy-WQP column conventions in :mod:`dataretrieval._wqx`; nothing here
depends on either; the names below are re-exported so their documented
``dataretrieval.utils`` paths keep resolving.

By default, do not add new service-specific behavior here (ADR 0001).
"""

from __future__ import annotations

import warnings

import pandas as pd

import dataretrieval._deprecation as _deprecation
import dataretrieval._querying as _querying
import dataretrieval.transport.http as _transport_http
from dataretrieval._ambient import Ambient  # noqa: F401 # compatibility re-export
from dataretrieval._response_metadata import (
    BaseMetadata,  # noqa: F401 # compatibility re-export; defined there now
)
from dataretrieval.codes import tz

# Compatibility names retained at their historical utility paths.
HTTPX_DEFAULTS = _transport_http.HTTPX_DEFAULTS
USER_AGENT = _transport_http.USER_AGENT
_default_headers = _transport_http.default_headers
_get = _transport_http.get
# Public functions whose implementation moved to the private query module; this
# is the path they are documented at.
query = _querying.query
to_str = _querying.to_str


def format_datetime(
    df: pd.DataFrame, date_field: str, time_field: str, tz_field: str
) -> pd.DataFrame:
    """Create a datetime field from separate date, time, and time zone fields.

    Deprecated: convert the time zone abbreviations to UTC offsets with
    ``dataretrieval.codes.tz``, then combine the columns with
    :func:`pandas.to_datetime`, which rejects most abbreviations::

        from dataretrieval.codes import tz

        pd.to_datetime(
            df[date_field] + " " + df[time_field] + " " + df[tz_field].map(tz),
            format="mixed",
            utc=True,
        )

    Assumes ISO 8601.

    Parameters
    ----------
    df: ``pandas.DataFrame``
        A data frame containing date, time, and timezone fields.
    date_field: string
        Name of the date column in ``df``.
    time_field: string
        Name of the time column in ``df``.
    tz_field: string
        Name of the time zone column in ``df``.

    Returns
    -------
    df: ``pandas.DataFrame``
        The data frame with a formatted 'datetime' column.

    """
    _deprecation.warn_deprecated(
        "`utils.format_datetime`",
        replacement=(
            f"`pandas.to_datetime(df[{date_field!r}] + ' ' + df[{time_field!r}] "
            f"+ ' ' + df[{tz_field!r}].map(dataretrieval.codes.tz), "
            "format='mixed', utc=True)`"
        ),
        removal=_deprecation.REMOVALS["utils.format_datetime"],
        detail=(
            "The `map` converts time zone abbreviations to UTC offsets, because "
            "pandas rejects most abbreviations."
        ),
    )
    df[tz_field] = df[tz_field].map(tz)

    df["datetime"] = pd.to_datetime(
        df[date_field] + " " + df[time_field] + " " + df[tz_field],
        format="mixed",
        utc=True,
    )

    # if there are any incomplete dates, warn the user
    if df["datetime"].isna().any():
        count = df["datetime"].isna().sum()
        warnings.warn(
            f"{count} incomplete dates found; those rows are NaT in 'datetime'. "
            f"Check their {date_field!r}, {time_field!r}, and {tz_field!r} values.",
            UserWarning,
            stacklevel=2,
        )

    return df
