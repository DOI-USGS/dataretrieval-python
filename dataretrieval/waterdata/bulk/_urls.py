"""``bulk.get_urls``: the Water Data Parquet files indexed by the STAC catalog.

USGS publishes the ``daily`` and ``continuous`` collections a second way: as
Parquet files, one set per monitoring location, served from
``https://api.waterdata.usgs.gov/stac-files/`` and indexed by the STAC
catalog (https://waterdata.usgs.gov/blog/api-faster-access/). Downloading a
location's file is far faster than paging through the OGC API for the same
records, which makes the files the better source for bulk downloads.

The file host cannot be listed, so the catalog is the only way to learn which
files exist. :func:`get_urls` searches it and returns one row per file. It
downloads nothing: the URLs go to whatever reads Parquet over HTTP, such as
DuckDB, Dask, pandas, or pyarrow.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Literal, get_args

import pandas as pd

from dataretrieval._response_metadata import BaseMetadata
from dataretrieval._validation import require_one_of
from dataretrieval.ogc.filters import _cql_in_clause, _cql_text_literal
from dataretrieval.ogc.requests import _check_monitoring_location_id
from dataretrieval.waterdata.catalog import (
    MAX_PAGE_SIZE,
    _as_list,
    data_assets,
    format_time,
    location_of,
    search,
)
from dataretrieval.waterdata.utils import _with_state

__all__ = ["get_urls"]

PARQUET_COLLECTION = Literal["daily", "continuous"]
_PARQUET_COLLECTIONS = get_args(PARQUET_COLLECTION)

#: The columns of the returned frame, in order. An empty result has them too.
_COLUMNS = [
    "monitoring_location_id",
    "asset",
    "url",
    "start_datetime",
    "end_datetime",
]


def get_urls(
    collection: PARQUET_COLLECTION,
    *,
    monitoring_location_id: str | Iterable[str] | None = None,
    agency_code: str | Iterable[str] | None = None,
    state: str | Iterable[str] | None = None,
    state_code: str | Iterable[str] | None = None,
    state_name: str | Iterable[str] | None = None,
    county_code: str | Iterable[str] | None = None,
    county_name: str | Iterable[str] | None = None,
    site_type_code: str | Iterable[str] | None = None,
    site_type: str | Iterable[str] | None = None,
    hydrologic_unit_code: str | Iterable[str] | None = None,
    time: Any = None,
    bbox: list[float] | None = None,
    filter: str | None = None,
    limit: int = MAX_PAGE_SIZE,
    ssl_check: bool = True,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """List the Parquet files that hold a Water Data collection.

    The counterpart of R dataRetrieval's ``search_stac``. Searches the Water
    Data STAC catalog and returns one row per Parquet file, with its URL and
    the time span the monitoring location covers. Select monitoring locations
    by name (``state``, ``site_type_code``, and the other location arguments)
    or with a CQL2 ``filter``. Nothing is downloaded. Pass the ``url`` column
    to a Parquet reader: one that reads over HTTP with range requests, such as
    DuckDB, fetches only the row groups a query needs (see the examples).

    The files mirror the ``daily`` and ``continuous`` OGC collections.
    :func:`get_daily` and :func:`get_continuous` read them and add the
    records changed since from the API; this function is for a reader of your
    own. USGS recommends the files for bulk downloads: every value for a state,
    or for a multi-year period. The files are rewritten every night, so they
    lack the newest observations and every revision since.

    For ``continuous``, a location's ``current`` and ``historical`` files can
    both hold the same ``(time_series_id, time)``. Keep the row with the
    newest ``last_modified``; :func:`get_continuous` drops such duplicates
    itself. In pandas:
    ``df.sort_values("last_modified").drop_duplicates(["time_series_id",
    "time"], keep="last")``. In DuckDB, add ``QUALIFY row_number() OVER
    (PARTITION BY time_series_id, time ORDER BY last_modified DESC) = 1``.

    ``daily`` has one file per monitoring location, with asset ``"data"``.
    ``continuous`` splits each location in two: ``"current"`` contains about the
    last 150 days and ``"historical"`` everything older. A location may have
    only one of them.

    The files are served from the same host as the API, and each download
    counts against the API key's hourly rate limit, like an API request.
    Send the key with the reader's requests (see the examples), or the
    anonymous limit applies.

    Parameters
    ----------
    collection : {"daily", "continuous"}
        Which collection's files to list.
    monitoring_location_id : string or iterable of strings, optional
        One or more identifiers in ``AGENCY-ID`` form (e.g.
        ``"USGS-01646500"``). If omitted, the other filters select the
        monitoring locations.
    agency_code : string or iterable of strings, optional
        The agency that is reporting the data. Agency codes are fixed values
        assigned by the National Water Information System (NWIS).
    state : string or iterable of strings, optional
        State/territory filter (the recommended parameter). Accepts a full name
        (``"Wisconsin"``), a two-letter postal code (``"WI"``), or a two-digit
        ANSI/FIPS code (``"55"``). A dataretrieval argument rather than a
        catalog field: it is sent as ``state_code``. Cannot be combined with
        ``state_code`` or ``state_name``.
    state_code : string or iterable of strings, optional
        State code. A two-digit ANSI code (formerly FIPS code) as defined by
        the American National Standards Institute, to define States and
        equivalents. The Mexican states have US state codes ranging from 81-86
        and Canadian provinces have state codes ranging from 90-98.
    state_name : string or iterable of strings, optional
        The name of the state or state equivalent in which the monitoring location
        is located.
    county_code : string or iterable of strings, optional
        The code for the county or county equivalent (parish, borough, etc.) in which
        the monitoring location is located. A `lookup table
        <https://help.waterdata.usgs.gov/code/county_query?fmt=html>`__ is available.
    county_name : string or iterable of strings, optional
        The name of the county or county equivalent (parish, borough, etc.) in which
        the monitoring location is located. A `lookup table
        <https://help.waterdata.usgs.gov/code/county_query?fmt=html>`__ is available.
    site_type_code : string or iterable of strings, optional
        A code describing the hydrologic setting of the monitoring location.
    site_type : string or iterable of strings, optional
        A description of the hydrologic setting of the monitoring location.
    hydrologic_unit_code : string or iterable of strings, optional
        A unique hydrologic unit code (HUC) of two to eight digits, based on the
        four levels of classification in the hydrologic unit system. The match is
        exact, as in :func:`~dataretrieval.waterdata.get_monitoring_locations`,
        not by prefix: ``"07090002"`` selects only locations whose code is that
        HUC8. For every location inside a HUC8, pass
        ``filter="hydrologic_unit_code LIKE '07090002%'"``.
    time : string, date, datetime, or pandas.Timestamp, or a list of them, optional
        Keep only monitoring locations whose records overlap this interval: a
        single instant, an interval (``"start/end"``, optionally half-bounded
        with ``..``), or a list of two values with ``None`` for an open end.
        A naive value is UTC. ISO 8601 durations (``"P1M"``) are not
        supported. This selects *files*; it does not trim the records inside
        them, so filter the rows when you read them.
    bbox : list of numbers, optional
        Only monitoring locations inside the bounding box
        ``[xmin, ymin, xmax, ymax]``, in longitude and latitude (CRS 4326).
    filter : string, optional
        A CQL2-text expression over the catalog's queryable properties, which
        are the monitoring-location fields of
        :func:`dataretrieval.waterdata.get_monitoring_locations`
        (``state_code``, ``county_code``, ``hydrologic_unit_code``,
        ``site_type_code``, and others), for example
        ``"state_code = '39' OR state_code = '18'"``. Combined with the other
        arguments by ``AND``; it is parenthesized first, so an ``OR`` stays
        inside it.
    limit : int, default 10000
        Page size of the catalog search, capped at 10000. Every page is
        fetched, so this does not cap the number of files returned.
    ssl_check : bool, default True
        Verify the server's TLS certificate.

    Returns
    -------
    df : pandas.DataFrame
        One row per file, with columns ``monitoring_location_id``, ``asset``
        (``"data"``, ``"current"``, or ``"historical"``), ``url``, and
        ``start_datetime`` and ``end_datetime`` (UTC), the span of the
        location's records in the collection.
    md : BaseMetadata
        Metadata of the catalog search.

    Raises
    ------
    ValueError
        For a ``collection`` other than ``"daily"`` or ``"continuous"``, an
        ISO 8601 duration or non-date in ``time``, a malformed
        ``monitoring_location_id``, an unrecognized ``state``, ``state``
        together with ``state_code`` or ``state_name``, a value no CQL-text
        literal can represent, or a search too long for one URL.
    DataRetrievalError
        The typed subclass for an HTTP error response from the catalog, or
        :class:`~dataretrieval.exceptions.NetworkError` if a request can't
        reach the service in a way retrying cannot fix.
    FanOutInterrupted
        A transient failure (429 / 5xx / timeout) was not resolved by the
        built-in retries. ``exc.call.resume()`` finishes the search.

    Examples
    --------
    .. code::

        >>> # Daily-value files for Ohio stream gages with records since 2004
        >>> files, md = dataretrieval.waterdata.bulk.get_urls(
        ...     "daily",
        ...     state="Ohio",
        ...     site_type_code="ST",
        ...     time=["2004-01-01", None],
        ... )

        >>> # Every location inside a HUC8. hydrologic_unit_code matches
        >>> # exactly, so select by prefix with a raw CQL2 filter.
        >>> files, md = dataretrieval.waterdata.bulk.get_urls(
        ...     "daily",
        ...     filter="hydrologic_unit_code LIKE '07090002%'",
        ... )

        >>> # Read them as one table with DuckDB, which reads only the row
        >>> # groups the WHERE clause needs. Send the key with each read:
        >>> # stac_api_key when it is set, else api_key. SCOPE limits the
        >>> # secret to the Water Data host, so DuckDB sends the key nowhere else.
        >>> import duckdb
        >>> from dataretrieval import configuration
        >>> con = duckdb.connect()
        >>> key = configuration.stac_api_key() or configuration.api_key()
        >>> con.execute(
        ...     "CREATE SECRET (TYPE http, "
        ...     "SCOPE 'https://api.waterdata.usgs.gov/', "
        ...     f"EXTRA_HTTP_HEADERS MAP {{'X-Api-Key': '{key}'}})"
        ... )
        >>> df = con.execute(
        ...     "SELECT * FROM read_parquet(?, union_by_name = true) "
        ...     "WHERE parameter_code = '00060' AND time >= DATE '2004-01-01'",
        ...     [files["url"].tolist()],
        ... ).df()

        >>> # Or one Dask partition per file. pandas sends ``storage_options``
        >>> # as request headers for an HTTP(S) URL, and every URL here is on
        >>> # the Water Data host, so the key goes only there.
        >>> import dask.dataframe as dd
        >>> import pandas as pd
        >>> ddf = dd.from_map(
        ...     pd.read_parquet,
        ...     files["url"].tolist(),
        ...     storage_options={"X-Api-Key": key},
        ... )

    """
    require_one_of(collection, _PARQUET_COLLECTIONS, name="collection")
    monitoring_location_id = _check_monitoring_location_id(monitoring_location_id)
    time_str = format_time(time, service=f"{collection} Parquet file")
    condition = _location_expression(
        filter,
        _with_state(
            {
                "state": state,
                "state_code": state_code,
                "state_name": state_name,
                "agency_code": agency_code,
                "county_code": county_code,
                "county_name": county_name,
                "site_type_code": site_type_code,
                "site_type": site_type,
                "hydrologic_unit_code": hydrologic_unit_code,
            },
            to="fips",
            into="state_code",
        ),
    )
    items, response = search(
        collection,
        monitoring_location_id,
        condition=condition,
        time_str=time_str,
        bbox=bbox,
        limit=limit,
        ssl_check=ssl_check,
        service=collection,
        remedy=(
            "Shorten `filter`, `time` or `bbox`, or split the call into several "
            "calls, each with a shorter `filter` or fewer `monitoring_location_id` "
            "values."
        ),
    )
    return _files_frame(items), BaseMetadata(response)


def _clause(name: str, values: list[str], remedy: str) -> str:
    """``name = 'v'`` for one value, ``name IN ('a', 'b')`` for several."""
    if len(values) == 1:
        return f"{name} = {_cql_text_literal(str(values[0]), remedy=remedy)}"
    return _cql_in_clause(name, values, remedy=remedy)


def _location_expression(filter: str | None, named: dict[str, Any]) -> str | None:
    """The location arguments and ``filter`` as one CQL2-text expression.

    Each given argument is ``name = 'v'`` or ``name IN ('a', 'b')``, matched
    exactly. The clauses and the caller's ``filter`` are joined by ``AND``; the
    filter is parenthesized so an ``OR`` in it stays inside it. ``None`` when
    nothing was given. A ``None`` or empty value counts as not given.
    """
    parts = []
    for name, value in named.items():
        values = [] if value is None else _as_list(value)
        if values:
            remedy = f"Remove that value from `{name}`."
            parts.append(_clause(name, values, remedy))
    if filter is not None and filter.strip():
        parts.append(f"({filter})")
    return " AND ".join(parts) or None


def _files_frame(items: list[dict[str, Any]]) -> pd.DataFrame:
    """One row per data asset of each catalog item, sorted by location."""
    rows = [
        {
            "monitoring_location_id": location_of(item),
            "asset": name,
            "url": href,
            "start_datetime": item.get("properties", {}).get("start_datetime"),
            "end_datetime": item.get("properties", {}).get("end_datetime"),
        }
        for item, name, href in data_assets(items)
    ]
    df = pd.DataFrame(rows, columns=_COLUMNS)
    for column in ("start_datetime", "end_datetime"):
        df[column] = pd.to_datetime(df[column], utc=True, format="ISO8601")
    return df.sort_values(["monitoring_location_id", "asset"], ignore_index=True)
