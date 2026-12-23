"""``bulk.get_daily`` and ``bulk.get_continuous``: every query from the files."""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

import pandas as pd

from dataretrieval.waterdata.bulk._retrieval import parse, read
from dataretrieval.waterdata.utils import _get_args

if TYPE_CHECKING:
    from dataretrieval._response_metadata import BaseMetadata

__all__ = ["get_continuous", "get_daily"]


def get_daily(
    monitoring_location_id: str | Iterable[str],
    *,
    parameter_code: str | Iterable[str] | None = None,
    statistic_id: str | Iterable[str] | None = None,
    time_series_id: str | Iterable[str] | None = None,
    approval_status: str | Iterable[str] | None = None,
    unit_of_measure: str | Iterable[str] | None = None,
    time: str | Iterable[str] | None = None,
    skip_geometry: bool | None = None,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Get daily values in bulk, from Parquet files updated from the OGC API.

    Intended for full periods of record and other large downloads. Combines the
    historical data in the Parquet files USGS publishes with the latest additions and
    revisions from the OGC API. Without ``time``, the whole period of record of each
    monitoring location is returned. A location without a file is read from the API.

    Returns the columns and types of :func:`dataretrieval.waterdata.get_daily`, less
    ``daily_id``; ``(time_series_id, time)`` identifies a unique record. This is much
    faster than :func:`dataretrieval.waterdata.get_daily` for a large query, and
    slower for a few locations over a short ``time``.

    When a record has changed since its file was written, for example from
    ``"Provisional"`` to ``"Approved"``, the API's version is returned. A record
    deleted from the API is still returned until its location's file is next
    written, which can take weeks.

    Point geometries come from the STAC catalog and agree with the API's to 9 decimal
    places. Pass ``skip_geometry=True`` to leave them out.

    Parameters
    ----------
    monitoring_location_id : string or iterable of strings
        One or more identifiers in ``AGENCY-ID`` form (e.g.
        ``"USGS-02238500"``). The files are published per location, so at
        least one is required.
    parameter_code : string or iterable of strings, optional
        5-digit codes of the constituents measured (e.g. ``"00060"``,
        discharge). See
        https://help.waterdata.usgs.gov/codes-and-parameters/parameters.
    statistic_id : string or iterable of strings, optional
        Codes of the statistic each value represents, such as ``"00001"``
        (maximum), ``"00002"`` (minimum), and ``"00003"`` (mean).
    time_series_id : string or iterable of strings, optional
        Identifiers of time series, the ``id`` field of
        :func:`dataretrieval.waterdata.get_time_series_metadata`.
    approval_status : string or iterable of strings, optional
        ``"Approved"`` or ``"Provisional"``. Applied after the changes are
        merged, because a record can be approved after its file was written.
    unit_of_measure : string or iterable of strings, optional
        Units of measurement, as the API writes them (e.g. ``"ft^3/s"``).
    time : string or list of two, optional
        Omitted, the full period of record is returned. Otherwise the dates to
        return: a single date, an interval (``"start/end"``, optionally
        half-bounded with ``..``), or a list of two values with ``None`` for
        an open end, such as ``["2000-01-01", None]``. A naive value is UTC.
        ISO 8601 durations (``"P7D"``) are not supported.
    skip_geometry : boolean, optional
        If True, return a ``pandas.DataFrame`` without the point geometry of each
        record.

    Returns
    -------
    df : ``pandas.DataFrame`` or ``geopandas.GeoDataFrame``
        The records, sorted as :func:`dataretrieval.waterdata.get_daily`
        sorts them.
    md : :obj:`dataretrieval.utils.BaseMetadata`
        ``md.url`` is the URL of the catalog search, the first request the
        call sends; ``md.query_time`` the sum of every request's time; and
        ``md.header`` the headers reporting the lowest remaining quota.

    Raises
    ------
    ImportError
        Without pyarrow, which reads the files:
        ``pip install "dataretrieval[pyarrow]"``.
    ValueError
        For no ``monitoring_location_id``, or an ISO 8601 duration in
        ``time``.
    ResultTooLarge
        The rows read from the files take more memory than the
        ``max_result_size`` setting allows. See
        :class:`~dataretrieval.waterdata.WaterdataConfiguration`.
    DataRetrievalError
        The typed subclass for an HTTP error response from the catalog, a
        file, or the API.
    FanOutInterrupted
        A transient failure (429 / 5xx / timeout) was not resolved by the
        built-in retries. ``exc.call.resume()`` returns the whole result.

    Examples
    --------
    .. code::

        >>> # The whole discharge record (no ``time``) of every stream gage in Ohio
        >>> locations, _ = dataretrieval.waterdata.get_monitoring_locations(
        ...     state="Ohio", site_type="Stream"
        ... )
        >>> df, md = dataretrieval.waterdata.bulk.get_daily(
        ...     locations["monitoring_location_id"].tolist(),
        ...     parameter_code="00060",
        ... )

        >>> # The same, since 1990
        >>> df, md = dataretrieval.waterdata.bulk.get_daily(
        ...     locations["monitoring_location_id"].tolist(),
        ...     parameter_code="00060",
        ...     time="1990-01-01/..",
        ... )
    """
    return read(parse("daily", _get_args(locals())))


def get_continuous(
    monitoring_location_id: str | Iterable[str],
    *,
    parameter_code: str | Iterable[str] | None = None,
    statistic_id: str | Iterable[str] | None = None,
    time_series_id: str | Iterable[str] | None = None,
    approval_status: str | Iterable[str] | None = None,
    unit_of_measure: str | Iterable[str] | None = None,
    method_category: str | Iterable[str] | None = None,
    time: str | Iterable[str] | None = None,
    skip_geometry: bool | None = None,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Get continuous values in bulk, from Parquet files updated from the OGC API.

    Intended for full periods of record and other large downloads. USGS publishes two
    Parquet files for each monitoring location: ``historical``, which ends about 150
    days before it was written, and ``current``, which holds the data since. This
    function combines them, then uses the API to add the records changed since the
    files were written. A location without a file is read from the API.

    Returns the columns and types of
    :func:`dataretrieval.waterdata.get_continuous`, less ``continuous_id``;
    ``(time_series_id, time)`` identifies a unique record. Without ``time``, the whole
    period of record is returned. ``time`` may span more than the 1,100 days the API
    accepts, or have an open start. ``historical`` is not downloaded when ``time``
    starts within the last 120 days. The query for changes is sent for each 1,100 days
    of the record, 10 or fewer locations at a time, and again for locations whose
    files are over 2 days old, so a long record at many locations can use much of the
    API key's hourly quota. This is much faster than
    :func:`dataretrieval.waterdata.get_continuous` for a large query, and slower for
    one location over a few days.

    When a record has changed since its file was written, for example from
    ``"Provisional"`` to ``"Approved"``, the API's version is returned. A record
    deleted from the API is still returned until its location's file is next
    written, which can take weeks.

    Point geometries come from the STAC catalog and agree with the API's to 9 decimal
    places. Pass ``skip_geometry=True`` to leave them out.

    Parameters
    ----------
    monitoring_location_id : string or iterable of strings
        One or more identifiers in ``AGENCY-ID`` form (e.g.
        ``"USGS-02238500"``). The files are published per location, so at
        least one is required.
    parameter_code : string or iterable of strings, optional
        5-digit codes of the constituents measured (e.g. ``"00060"``,
        discharge). See
        https://help.waterdata.usgs.gov/codes-and-parameters/parameters.
    statistic_id : string or iterable of strings, optional
        Codes of the statistic each value represents. Continuous data are
        nearly always ``"00011"``.
    time_series_id : string or iterable of strings, optional
        Identifiers of time series, the ``id`` field of
        :func:`dataretrieval.waterdata.get_time_series_metadata`.
    approval_status : string or iterable of strings, optional
        ``"Approved"`` or ``"Provisional"``. Applied after the changes are
        merged, because a record can be approved after its file was written.
    unit_of_measure : string or iterable of strings, optional
        Units of measurement, as the API writes them (e.g. ``"ft^3/s"``).
    method_category : string or iterable of strings, optional
        The RLMS method category code for the method in effect over each
        value's interval: ``"STNRD"``, ``"LMTUS"``, ``"EXPER"``, or
        ``"UNKWN"``. Applied after the changes are merged, like
        ``approval_status``.
    time : string or list of two, optional
        Omitted, the full period of record is returned. Otherwise the times to
        return: a single instant, an interval (``"start/end"``, optionally
        half-bounded with ``..``), or a list of two values with ``None`` for
        an open end, such as ``["2025-07-01", None]``. A naive value is UTC.
        ISO 8601 durations (``"P7D"``) are not supported.
    skip_geometry : boolean, optional
        If True, return a ``pandas.DataFrame`` without the point geometry of each
        record.

    Returns
    -------
    df : ``pandas.DataFrame`` or ``geopandas.GeoDataFrame``
        The records, sorted as :func:`dataretrieval.waterdata.get_continuous`
        sorts them.
    md : :obj:`dataretrieval.utils.BaseMetadata`
        ``md.url`` is the URL of the catalog search, the first request the
        call sends; ``md.query_time`` the sum of every request's time; and
        ``md.header`` the headers reporting the lowest remaining quota.

    Raises
    ------
    ImportError
        Without pyarrow, which reads the files:
        ``pip install "dataretrieval[pyarrow]"``.
    ValueError
        For no ``monitoring_location_id``, or an ISO 8601 duration in
        ``time``.
    ResultTooLarge
        The rows read from the files take more memory than the
        ``max_result_size`` setting allows. See
        :class:`~dataretrieval.waterdata.WaterdataConfiguration`.
    DataRetrievalError
        The typed subclass for an HTTP error response from the catalog, a
        file, or the API.
    FanOutInterrupted
        A transient failure (429 / 5xx / timeout) was not resolved by the
        built-in retries. ``exc.call.resume()`` returns the whole result.

    Examples
    --------
    .. code::

        >>> # The whole continuous record (no ``time``) of one gage
        >>> df, md = dataretrieval.waterdata.bulk.get_continuous("USGS-0208458892")

        >>> # Every discharge value since July 2025 at two gages
        >>> df, md = dataretrieval.waterdata.bulk.get_continuous(
        ...     ["USGS-01646500", "USGS-01638500"],
        ...     parameter_code="00060",
        ...     time="2025-07-01/..",
        ... )
    """
    return read(parse("continuous", _get_args(locals())))
