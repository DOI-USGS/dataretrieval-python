"""Parser for the USGS RDB tab-separated text format.

RDB (Relational DataBase) is the text format used by NWIS web services
and by the Water Data STAC catalog's rating-curve assets. Every RDB
file has the same shape:

- One or more ``#``-prefixed comment lines containing provenance metadata
  (data source, retrieval timestamp, station name, parameter codes, etc.).
- A tab-separated header row naming each column.
- A second tab-separated row giving column format specs (e.g. ``5s 15s``);
  it is informational only and skipped during parsing.
- Tab-separated data rows. RDB has no quoting, so a quote is part of the value.

This module exposes the parsing primitives used by
``dataretrieval.waterdata.get_ratings``. Callers apply their own
post-processing (such as ``df.attrs`` provenance) to the raw frame.
"""

from __future__ import annotations

import csv
from io import StringIO

import pandas as pd

from dataretrieval._csv import code_columns


def read_rdb(text: str, dtypes: dict[str, type] | None = None) -> pd.DataFrame:
    """Parse an RDB text response into a ``pandas.DataFrame``.

    Every column whose name marks it as a code is read as ``str`` so its
    leading zeros are preserved: ``huc_cd`` ``02060005`` would otherwise read as
    ``2060005``.
    See :func:`dataretrieval._csv.code_columns` for which names those are.

    Parameters
    ----------
    text : str
        The RDB text response from a USGS web service.
    dtypes : dict[str, type] or None, optional
        Column-name to dtype hints, forwarded to ``pandas.read_csv`` and
        applied over the code columns detected from the header. Unknown
        column names are ignored, so callers can pass a dict of every
        column they might be interested in.

    Returns
    -------
    pandas.DataFrame
        The parsed data. An RDB consisting only of comment lines returns an
        empty DataFrame rather than raising.

    Raises
    ------
    ValueError
        If the response body looks like HTML, which usually means the
        service has been moved, is degraded, or returned an error page; or if
        the header has an empty field before a named column or a data row has
        more fields than the header names, because the values cannot be matched
        to columns.
    """
    if "<html>" in text.lower() or "<!doctype html>" in text.lower():
        raise ValueError(
            "Received an HTML response instead of RDB, which usually means "
            "the service is degraded, has moved, or returned an error page "
            "rather than that the query was wrong. Retry once after a short "
            "wait; if the same HTML comes back, the endpoint has most likely "
            "moved -- report it at "
            "https://github.com/DOI-USGS/dataretrieval-python/issues."
        )

    # Unlike ``str.splitlines``, this splits only at the ends of lines, not at the
    # other separators a value can hold, such as ``\x85``.
    lines = [
        line.rstrip("\n")
        for line in StringIO(text, newline=None)
        if not line.startswith("#")
    ]
    if not lines:
        # All lines are comments: a legitimate empty result.
        return pd.DataFrame()

    fields = [f.replace(",", "").strip() for f in lines[0].split("\t")]
    while fields and not fields[-1]:
        fields.pop()  # A trailing tab adds an empty field.
    if "" in fields:
        raise ValueError(
            f"RDB header field {fields.index('') + 1} is empty but a named column "
            "follows it, so values cannot be matched to columns. "
            "Retrying will not help; report the response at "
            "https://github.com/DOI-USGS/dataretrieval-python/issues."
        )
    # lines[1] is the format-spec row.
    rows = [_fit_row(line, i, len(fields)) for i, line in enumerate(lines[2:], start=1)]

    return pd.read_csv(
        StringIO("\n".join(rows)),
        delimiter="\t",
        names=fields,
        na_values="NaN",
        dtype=code_columns(fields) | (dtypes or {}),
        quoting=csv.QUOTE_NONE,
    )


def _fit_row(line: str, number: int, width: int) -> str:
    """Return a data row without the empty fields that follow its last column.

    pandas reads the first field of a longer row as the index, which moves
    every value one column to the left with no error.
    """
    values = line.split("\t")
    if any(value.strip() for value in values[width:]):
        raise ValueError(
            f"RDB data row {number} has {len(values)} fields, but the header "
            f"names {width} columns, so its values cannot be matched to columns. "
            "Retrying will not help; report the response at "
            "https://github.com/DOI-USGS/dataretrieval-python/issues."
        )
    return "\t".join(values[:width])


def extract_rdb_comment(text: str) -> list[str]:
    """Return the RDB ``#``-prefixed comment block, raw and in original order.

    Each entry includes its leading ``#`` and any whitespace, matching what R's
    ``dataRetrieval`` returns from ``comment(df)``. The comment block contains
    provenance metadata that is otherwise lost during parsing: data source, retrieval
    timestamp, parameter codes, rating id and last-shifted timestamp for ratings, etc.
    """
    return [line for line in text.splitlines() if line.startswith("#")]
