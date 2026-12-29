"""Retrieve data from the National Ground-Water Monitoring Network (NGWMN).

The NGWMN exposes its data through a dedicated OGC API
(``https://api.waterdata.usgs.gov/ngwmn/ogcapi``) with five collections:
``sites``, ``waterLevelObs``, ``lithologyObs``, ``constructionObs``, and
``providers``. Each getter below delegates to the shared OGC facade
(:func:`~dataretrieval.ogc.get_ogc_data`) with ``base_url=NGWMN_OGC_API_URL``.
Multi-value chunking, pagination, retry/resume, and result shaping therefore
behave as they do for the main Water Data getters.

Unlike the main Water Data collections, NGWMN aggregates monitoring locations
from many agencies, so ``monitoring_location_id`` values use other agency
prefixes besides ``USGS-`` (e.g. ``MBMG-702934``, ``AKDNR-535134236016630``).

See https://api.waterdata.usgs.gov/ngwmn/ogcapi for the API reference.
"""

from __future__ import annotations

from collections.abc import Iterable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar

import pandas as pd

from dataretrieval import configuration as _configuration
from dataretrieval.codes.states import apply_state
from dataretrieval.configuration import (
    BaseConfiguration,
    _Chunked,
    _Concurrent,
    _Redirectable,
    _register,
    _Retrying,
)
from dataretrieval.credentials import WATERDATA_BASE_URL
from dataretrieval.ogc import OgcDialect, get_ogc_data, prepare_request_args

if TYPE_CHECKING:
    from dataretrieval._response_metadata import BaseMetadata

__all__ = [
    "NgwmnConfiguration",
    "get_sites",
    "get_water_level",
    "get_lithology",
    "get_well_construction",
    "get_providers",
    "target_chunks",
]


# The Water Data API base URL, from the credentials leaf, the only place the
# API-key host is named (ADR 0006).
BASE_URL = WATERDATA_BASE_URL

# The National Ground-Water Monitoring Network exposes its own OGC API at a
# separate, unversioned base.
NGWMN_OGC_API_URL = f"{BASE_URL}/ngwmn/ogcapi"

# --- state-filter shim -------------------------------------------------------
# NGWMN's collections expose different state queryables: ``sites`` filters on
# the full ``state_name`` (e.g. "Wisconsin"), while ``providers`` filters on the
# two-letter postal ``state`` (uppercase, e.g. "WI"). The state-aware getters
# take a single ``state`` parameter accepting any US-state encoding (full name,
# postal code, or FIPS code); ``_get`` resolves it into the one queryable each
# collection accepts via the shared ``codes.states.apply_state``, keyed by
# ``_STATE_QUERYABLE`` below.
#
# This shim exists only to handle that upstream asymmetry.
# ``tests/ngwmn_test.py::test_state_queryables_still_diverge_upstream`` fails
# if the API ever unifies the two queryables; the shim can then be removed.
_STATE_QUERYABLE = {
    # service -> ``apply_state`` kwargs (destination queryable + to_state format)
    "sites": {"into": "state_name", "to": "name"},
    "providers": {"into": "state", "to": "postal"},
}


# The NGWMN OGC API exposes the feature id under the generic ``id`` column
# (there is no service-specific id name as there is for the main collections).
_NGWMN_OUTPUT_ID = "id"

# NGWMN reads comma-joined GET values as lists, and its firewall rejects a text
# filter naming a site, so a list could not be folded into one. It has no
# date-only collections, but its result columns need their own coercion and
# sort vocabulary: water-level observations are timestamped by ``sample_time``
# (Water Data uses ``time``) and report depths/levels in feet. Its firewall
# rejects ``datetime=../2016-01-01`` with HTTP 403, so an open start is sent
# empty (``/2016-01-01``), which NGWMN treats as open. It answers a duration
# (``datetime=P7D``) with HTTP 400. It leaves out a value at the exact start of an
# interval, which many are, because many wells have one value a day, at midnight.
NGWMN_DIALECT = OgcDialect(
    time_cols=frozenset({"sample_time"}),
    numerical_cols=frozenset(
        {
            "water_depth_below_land_surface_ft",
            "water_level_above_site_datum_ft",
            "water_level_above_navd88_ft",
        }
    ),
    sort_cols=("sample_time", "monitoring_location_id"),
    open_start="",
    durations=False,
    start_excluded=True,
)


def _get(service: str, local_vars: dict[str, Any]) -> tuple[pd.DataFrame, BaseMetadata]:
    """Marshal a getter's arguments and dispatch to the shared OGC facade.

    Every NGWMN getter ends with this same call; centralizing it keeps the
    NGWMN base URL, output id, and dialect set in one place.
    """
    queryable = _STATE_QUERYABLE.get(service)
    if queryable is not None:
        apply_state(local_vars, to=queryable["to"], into=queryable["into"])
    args = prepare_request_args(local_vars)
    return get_ogc_data(
        args,
        service,
        output_id=_NGWMN_OUTPUT_ID,
        # A ``NgwmnConfiguration(base_url=...)`` from an enclosing block, or
        # this service's own base. Read here because this is the one place the
        # NGWMN base is named (ADR 0011).
        base_url=_configuration.base_url(adapter="ngwmn", default=NGWMN_OGC_API_URL),
        spatial=service == "sites",
        dialect=NGWMN_DIALECT,
        adapter="ngwmn",
    )


def get_sites(
    monitoring_location_id: str | Iterable[str] | None = None,
    agency_code: str | Iterable[str] | None = None,
    monitoring_location_number: str | Iterable[str] | None = None,
    altitude: str | Iterable[str] | None = None,
    national_aquifer_code: str | Iterable[str] | None = None,
    national_aquifer_description: str | Iterable[str] | None = None,
    country_code: str | Iterable[str] | None = None,
    country_name: str | Iterable[str] | None = None,
    state: str | Iterable[str] | None = None,
    county_name: str | Iterable[str] | None = None,
    aquifer_name: str | Iterable[str] | None = None,
    site_type: str | Iterable[str] | None = None,
    aquifer_type_code: str | Iterable[str] | None = None,
    qw_sys_name: str | Iterable[str] | None = None,
    qw_sn_flag: str | Iterable[str] | None = None,
    qw_baseline_flag: str | Iterable[str] | None = None,
    qw_well_chars: str | Iterable[str] | None = None,
    qw_well_type: str | Iterable[str] | None = None,
    qw_well_purpose: str | Iterable[str] | None = None,
    wl_sys_name: str | Iterable[str] | None = None,
    wl_sn_flag: str | Iterable[str] | None = None,
    wl_baseline_flag: str | Iterable[str] | None = None,
    wl_well_chars: str | Iterable[str] | None = None,
    wl_well_type: str | Iterable[str] | None = None,
    wl_well_purpose: str | Iterable[str] | None = None,
    properties: str | Iterable[str] | None = None,
    skip_geometry: bool | None = None,
    bbox: list[float] | None = None,
    limit: int | None = None,
    convert_type: bool = True,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Get NGWMN monitoring-location (site) metadata.

    Site records describe each NGWMN monitoring location: its identifier,
    responsible agency, location, aquifer, and whether it participates in the
    network's water-quality (``qw_*``) and water-level (``wl_*``) sub-networks.

    Parameters
    ----------
    monitoring_location_id : str or iterable of str, optional
        One or more agency-qualified site identifiers in ``AGENCY-ID`` form
        (e.g. ``"USGS-423114090161101"``, ``"MBMG-702934"``).
    agency_code : str or iterable of str, optional
        Code of the agency that manages the site.
    monitoring_location_number : str or iterable of str, optional
        Agency-assigned site number.
    altitude : str or iterable of str, optional
        Land-surface altitude at the site.
    national_aquifer_code, national_aquifer_description : str or iterable, optional
        National aquifer code / description.
    country_code, country_name : str or iterable, optional
        Country filters.
    state : str or iterable of str, optional
        State filter. Accepts a full name (``"Wisconsin"``), a two-letter
        postal code (``"WI"``), or a two-digit ANSI/FIPS code (``"55"``).
        The 50 states, DC, and the five US territories. Sent as the API's
        ``state_name`` field.
    county_name : str or iterable of str, optional
        County name filter.
    aquifer_name, site_type, aquifer_type_code : str or iterable, optional
        Aquifer name, site type, and aquifer-type code.
    qw_sys_name, qw_sn_flag, qw_baseline_flag : str or iterable, optional
        Water-quality sub-network membership flags.
    qw_well_chars, qw_well_type, qw_well_purpose : str or iterable, optional
        Water-quality well characteristics, type, and purpose.
    wl_sys_name, wl_sn_flag, wl_baseline_flag : str or iterable, optional
        Water-level sub-network membership flags.
    wl_well_chars, wl_well_type, wl_well_purpose : str or iterable, optional
        Water-level well characteristics, type, and purpose.
    properties : str or iterable of str, optional
        Subset of columns to return. ``None`` (default) returns all columns.
    skip_geometry : bool, optional
        When ``True``, omit the geometry column. ``None`` (default) leaves the
        server default (geometry included).
    bbox : list of float, optional
        Bounding box ``[minx, miny, maxx, maxy]`` (CRS 4326) to spatially
        filter sites.
    limit : int, optional
        Per-page size; pagination still follows ``next`` links to completion.
    convert_type : bool, optional
        Whether to coerce column dtypes (default ``True``).

    Returns
    -------
    pandas.DataFrame or geopandas.GeoDataFrame
        Site metadata, one row per monitoring location.
    BaseMetadata
        Metadata object with the request URL and query time.

    Examples
    --------
    .. code::

        >>> # All NGWMN sites in Wisconsin
        >>> # state accepts a full name, postal code ("WI"), or FIPS ("55")
        >>> df, md = dataretrieval.ngwmn.get_sites(state="Wisconsin")

        >>> # Specific sites, geometry omitted
        >>> df, md = dataretrieval.ngwmn.get_sites(
        ...     monitoring_location_id=["USGS-423114090161101", "MBMG-702934"],
        ...     skip_geometry=True,
        ... )
    """
    return _get("sites", locals())


def get_water_level(
    monitoring_location_id: str | Iterable[str] | None = None,
    monitoring_location_obs_number: str | Iterable[str] | None = None,
    sample_time: str | Iterable[str] | None = None,
    data_provided_by: str | Iterable[str] | None = None,
    water_depth_below_land_surface_ft: str | Iterable[str] | None = None,
    water_level_above_site_datum_ft: str | Iterable[str] | None = None,
    monitoring_location_vertical_datum: str | Iterable[str] | None = None,
    water_level_above_navd88_ft: str | Iterable[str] | None = None,
    datetime: str | Iterable[str] | None = None,
    properties: str | Iterable[str] | None = None,
    limit: int | None = None,
    convert_type: bool = True,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Get NGWMN water-level observations.

    Parameters
    ----------
    monitoring_location_id : str or iterable of str, optional
        One or more agency-qualified site identifiers (``AGENCY-ID`` form).
    monitoring_location_obs_number : str or iterable of str, optional
        Per-site observation number; use to subset a site's observations.
    sample_time : str or iterable of str, optional
        Exact sample-time value(s) to match. For a time *range*, use
        ``datetime`` instead.
    data_provided_by : str or iterable of str, optional
        Source organization for the observation.
    water_depth_below_land_surface_ft : str or iterable, optional
        Depth-to-water value filter (feet below land surface).
    water_level_above_site_datum_ft : str or iterable, optional
        Water-level value filter (feet above the site datum).
    water_level_above_navd88_ft : str or iterable, optional
        Water-level value filter (feet above NAVD 88).
    monitoring_location_vertical_datum : str or iterable of str, optional
        Vertical datum of the reported water level.
    datetime : str or iterable of str, optional
        Temporal filter: a single instant or a two-element ``[start, end]``
        range (ISO-8601 dates/datetimes); ``None`` or ``".."`` denotes an
        open end. NGWMN leaves out a value at the exact start of an interval,
        so the request starts a microsecond earlier and the result includes it.
    properties : str or iterable of str, optional
        Subset of columns to return. ``None`` (default) returns all columns.
    limit : int, optional
        Per-page size; pagination still follows ``next`` links to completion.
    convert_type : bool, optional
        Whether to coerce column dtypes (default ``True``).

    Returns
    -------
    pandas.DataFrame
        Water-level observations, one row per measurement.
        If the times returned have different UTC offsets, or only some have an
        offset, ``sample_time`` is converted to UTC. Times without an offset are
        then assumed to be UTC, with a warning. If no time has an offset, the
        column has no time zone.
    BaseMetadata
        Metadata object with the request URL and query time.

    Examples
    --------
    .. code::

        >>> site = "USGS-272838082142201"
        >>> df, md = dataretrieval.ngwmn.get_water_level(
        ...     monitoring_location_id=site
        ... )

        >>> # Restrict to a date range
        >>> df, md = dataretrieval.ngwmn.get_water_level(
        ...     monitoring_location_id=site, datetime=["2022-01-01", "2024-01-01"]
        ... )

        >>> # Multiple sites across agencies
        >>> df, md = dataretrieval.ngwmn.get_water_level(
        ...     monitoring_location_id=["USGS-272838082142201", "MBMG-702934"]
        ... )
    """
    return _get("waterLevelObs", locals())


def get_lithology(
    monitoring_location_id: str | Iterable[str] | None = None,
    monitoring_location_obs_number: str | Iterable[str] | None = None,
    properties: str | Iterable[str] | None = None,
    limit: int | None = None,
    convert_type: bool = True,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Get NGWMN lithology observations.

    Lithology records describe the geologic materials logged at a monitoring
    location, with depth intervals and controlled lithology concepts.

    Parameters
    ----------
    monitoring_location_id : str or iterable of str, optional
        One or more agency-qualified site identifiers (``AGENCY-ID`` form).
    monitoring_location_obs_number : str or iterable of str, optional
        Per-site observation number; use to subset a site's records.
    properties : str or iterable of str, optional
        Subset of columns to return. ``None`` (default) returns all columns.
    limit : int, optional
        Per-page size; pagination still follows ``next`` links to completion.
    convert_type : bool, optional
        Whether to coerce column dtypes (default ``True``).

    Returns
    -------
    pandas.DataFrame
        Lithology observations, one row per logged interval.
    BaseMetadata
        Metadata object with the request URL and query time.

    Examples
    --------
    .. code::

        >>> df, md = dataretrieval.ngwmn.get_lithology(
        ...     monitoring_location_id="AKDNR-535134236016630"
        ... )
    """
    return _get("lithologyObs", locals())


def get_well_construction(
    monitoring_location_id: str | Iterable[str] | None = None,
    monitoring_location_obs_number: str | Iterable[str] | None = None,
    material: str | Iterable[str] | None = None,
    properties: str | Iterable[str] | None = None,
    limit: int | None = None,
    convert_type: bool = True,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Get NGWMN well-construction observations.

    Construction records describe a well's physical build-out (casing,
    screens, and similar elements) with depth intervals, materials, and
    diameters.

    Parameters
    ----------
    monitoring_location_id : str or iterable of str, optional
        One or more agency-qualified site identifiers (``AGENCY-ID`` form).
    monitoring_location_obs_number : str or iterable of str, optional
        Per-site observation number; use to subset a site's records.
    material : str or iterable of str, optional
        Construction-material filter.
    properties : str or iterable of str, optional
        Subset of columns to return. ``None`` (default) returns all columns.
    limit : int, optional
        Per-page size; pagination still follows ``next`` links to completion.
    convert_type : bool, optional
        Whether to coerce column dtypes (default ``True``).

    Returns
    -------
    pandas.DataFrame
        Well-construction observations, one row per construction element.
    BaseMetadata
        Metadata object with the request URL and query time.

    Examples
    --------
    .. code::

        >>> df, md = dataretrieval.ngwmn.get_well_construction(
        ...     monitoring_location_id="USGS-272838082142201"
        ... )
    """
    return _get("constructionObs", locals())


def get_providers(
    state: str | Iterable[str] | None = None,
    agency_code: str | Iterable[str] | None = None,
    organization_type: str | Iterable[str] | None = None,
    properties: str | Iterable[str] | None = None,
    limit: int | None = None,
    convert_type: bool = True,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Get NGWMN data-provider records.

    Providers are the organizations that contribute data to the network.

    Parameters
    ----------
    state : str or iterable of str, optional
        State filter. Accepts a full name (``"Wisconsin"``), a two-letter
        postal code (``"WI"``), or a two-digit ANSI/FIPS code (``"55"``).
        The 50 states, DC, and the five US territories. Sent as the API's
        ``state`` field, as a postal code. Only one
        state at a time. A multi-value state filter
        returns no records for this collection.
    agency_code : str or iterable of str, optional
        Provider agency code.
    organization_type : str or iterable of str, optional
        Provider organization type, e.g. ``"NWIS"``.
    properties : str or iterable of str, optional
        Subset of columns to return. ``None`` (default) returns all columns.
    limit : int, optional
        Per-page size; pagination still follows ``next`` links to completion.
    convert_type : bool, optional
        Whether to coerce column dtypes (default ``True``).

    Returns
    -------
    pandas.DataFrame
        Provider records, one row per provider.
    BaseMetadata
        Metadata object with the request URL and query time.

    Examples
    --------
    .. code::

        >>> df, md = dataretrieval.ngwmn.get_providers(state="WI")

        >>> # a full name (or FIPS code) works too
        >>> df, md = dataretrieval.ngwmn.get_providers(
        ...     organization_type="NWIS", state="Wisconsin"
        ... )
    """
    return _get("providers", locals())


@dataclass(frozen=True)
class NgwmnConfiguration(
    _Chunked, _Concurrent, _Redirectable, _Retrying, BaseConfiguration
):
    """Settings for NGWMN calls alone.

    NGWMN is a second OGC API on the Water Data host, so its queries
    divide along the same URL byte budget and take the same two fan-out
    settings. The API key is not among them: one gateway handles requests for
    both adapters, so they share one key and one quota pool (ADR 0010).

    Declared here, in the module that reads it (ADR 0011).

    Parameters
    ----------
    retries : int, optional
        Retries attempted after a transient failure; ``0`` disables retrying.
    stall_timeout : float, optional
        Seconds a call may go without receiving any data before retrying
        stops.
    base_url : str, optional
        OGC API base to send NGWMN requests to, replacing
        ``NGWMN_OGC_API_URL``. Code only: the file and the
        environment reject it. The API key is scoped to the host that
        accepts it, so a redirected call sends no key.
    concurrency : int or str, optional
        Maximum number of chunks fetched concurrently, or ``"unbounded"``.
    target_chunks : int, optional
        The number of chunks to aim for when splitting a multi-value query. Each
        chunk counts against the rate limit, so raise it only for large queries.
    """

    adapter: ClassVar[str] = "ngwmn"


_register(NgwmnConfiguration)


def target_chunks(n: int) -> AbstractContextManager[None]:
    """Split the NGWMN getters' multi-value queries into about ``n`` chunks.

    Applies to the NGWMN calls inside the ``with`` block; Water Data calls are
    unaffected. When a finer split helps, what it costs in quota, and how it
    changes ``max_rows``, resuming, and deduplication are described under
    :func:`dataretrieval.waterdata.target_chunks`, which sets the same setting
    for Water Data calls.

    Parameters
    ----------
    n : int
        The number of chunks to aim for across the whole call: a positive
        integer such as ``2``, ``8``, or ``32``. ``n=1`` requests no extra
        splitting.

    Returns
    -------
    contextlib.AbstractContextManager
        A context manager to use in a ``with`` statement.

    Raises
    ------
    ValueError
        If ``n`` is not a positive integer. Raised on ``with`` entry, before
        any request is issued.

    Examples
    --------
    >>> from dataretrieval import ngwmn
    >>> with ngwmn.target_chunks(8):
    ...     df, md = ngwmn.get_water_level(
    ...         monitoring_location_id=many_wells
    ...     )  # doctest: +SKIP
    """
    return _configuration._target_chunks_block(
        n, scope=NgwmnConfiguration, label="ngwmn.target_chunks(n)"
    )
