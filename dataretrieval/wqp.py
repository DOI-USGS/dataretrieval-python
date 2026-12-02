"""Download data from the Water Quality Portal (https://waterqualitydata.us).

See https://waterqualitydata.us/webservices_documentation for the API reference.

.. todo::

    - implement other collections like Organization, Activity, etc.

"""

from __future__ import annotations

import re
import warnings
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, NamedTuple

from dataretrieval import configuration as _configuration
from dataretrieval._csv import read_code_csv
from dataretrieval._response_metadata import BaseMetadata
from dataretrieval._validation import require_one_of
from dataretrieval.configuration import (
    BaseConfiguration,
    _Redirectable,
    _register,
    _Retrying,
)
from dataretrieval.credentials import refuse_credential_keywords
from dataretrieval.exceptions import DataCurrencyWarning

from ._querying import _materialize_query_iterables, _query_with_retry, to_str
from ._wqx import _attach_datetime_columns

__all__ = [
    "WqpConfiguration",
    "get_results",
    "what_sites",
    "what_organizations",
    "what_projects",
    "what_activities",
    "what_detection_limits",
    "what_habitat_metrics",
    "what_project_weights",
    "what_activity_metrics",
    "wqp_url",
    "wqx3_url",
    "WQP_Metadata",
]


if TYPE_CHECKING:
    import httpx
    from pandas import DataFrame


#: Root the Water Quality Portal serves both its interfaces from. Private
#: because the two builders below are the documented way to name a WQP URL;
#: this is only the part they share, and the part a redirect replaces.
_WQP_BASE_URL = "https://www.waterqualitydata.us"

result_profiles_wqx3 = ["basicPhysChem", "fullPhysChem", "narrow"]
result_profiles_legacy = ["biological", "narrowResult", "resultPhysChem"]
activity_profiles_legacy = ["activity", "activityAll"]
services_wqx3 = ["Activity", "Result", "Station"]
services_legacy = [
    "Activity",
    "ActivityMetric",
    "BiologicalMetric",
    "Organization",
    "Project",
    "ProjectMonitoringLocationWeighting",
    "Result",
    "ResultDetectionQuantitationLimit",
    "Station",
]


class _ProfileRule(NamedTuple):
    """The ``dataProfile`` contract for one ``(service, legacy)`` pair."""

    valid: list[str]
    default: str | None = None


# The dataProfile vocabulary, and any default, per service and profile.
# An absent key means the service does not accept dataProfile at all.
_PROFILE_RULES: dict[tuple[str, bool], _ProfileRule] = {
    ("Result", True): _ProfileRule(result_profiles_legacy),
    ("Result", False): _ProfileRule(result_profiles_wqx3, default="fullPhysChem"),
    ("Activity", True): _ProfileRule(activity_profiles_legacy),
}


def _resolve_profile(
    service: str, legacy: bool, kwargs: dict[str, Any]
) -> dict[str, Any]:
    """Validate ``dataProfile`` for a WQP service and apply the service default."""
    rule = _PROFILE_RULES.get((service, legacy))
    profile = kwargs.get("dataProfile")

    if profile is None:
        if rule is not None and rule.default is not None:
            kwargs["dataProfile"] = rule.default
        return kwargs

    if rule is None:
        raise ValueError(
            f"The {service!r} service does not accept a dataProfile parameter. "
            f"Remove dataProfile={profile!r} from your call."
        )

    kind = "legacy" if legacy else "WQX3.0"
    require_one_of(
        profile,
        rule.valid,
        name="dataProfile",
        context=f"{kind} {service} service",
    )
    return kwargs


def _query_wqp(
    service: str,
    *,
    ssl_check: bool,
    legacy: bool,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Run one WQP getter query against the selected collection.

    Collections with a WQX3.0 equivalent (those in :data:`services_wqx3`,
    which keeps its legacy name) use :func:`wqx3_url` when ``legacy=False``
    and :func:`wqp_url` otherwise. Legacy-only collections route through
    :func:`_legacy_only_url`, which warns and falls back to the legacy
    profile. ``dataProfile`` is validated against :data:`_PROFILE_RULES`, and
    the CSV response is parsed via :func:`dataretrieval._csv.read_code_csv`.
    """
    kwargs = _check_kwargs(kwargs)
    kwargs = _resolve_profile(service, legacy, kwargs)

    # WQX3 rejects semicolon-joined array filters, so only the legacy
    # interface gets a delimiter; delimiter=None repeats the key instead.
    if service not in services_wqx3:
        url = _legacy_only_url(service, legacy=legacy)
        delimiter = ";"
    elif legacy:
        url = wqp_url(service)
        delimiter = ";"
    else:
        url = wqx3_url(service)
        delimiter = None

    # The legacy interface rejects true/false with HTTP 400; both accept yes/no.
    payload = {
        key: ("yes" if value else "no") if isinstance(value, bool) else value
        for key, value in kwargs.items()
    }
    response = _query_with_retry(
        url,
        payload=payload,
        delimiter=delimiter,
        ssl_check=ssl_check,
        detail_from=_wqp_error_detail,
        adapter="wqp",
    )
    df = read_code_csv(response.text)
    # Only get_results documents the appended DateTime columns and the
    # activity-start sort, so the other collections keep their parsed shape.
    if service == "Result":
        df = _attach_datetime_columns(df)
    return df, WQP_Metadata(response, **kwargs)


def get_results(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Query the WQP for results.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool, optional
        Whether to check the SSL certificate. Default is True.
    legacy : bool, optional
        Return the legacy WQX data profile. Default is True.
    dataProfile : string, optional
        Data fields returned by the query.
        WQX3.0 profiles include 'fullPhysChem', 'narrow', and 'basicPhysChem'.
        Legacy profiles include 'resultPhysChem', 'biological', and
        'narrowResult'. For WQX3.0 queries (``legacy=False``), defaults to
        'fullPhysChem'; legacy queries have no default profile.
    siteid : string
        Monitoring location identifier: an agency code, a hyphen, and an
        identification number (Example: "USGS-05586100").
    statecode : string
        US state FIPS code (Example: Illinois is "US:17").
    countycode : string
        US county FIPS code.
    huc : string or iterable of strings
        Eight-digit hydrologic unit (HUC).
    bBox : string or sequence of four numbers
        Search bounding box as west, south, east and north, in WGS84 decimal
        degrees (Example: bBox="-92.8,44.2,-88.9,46.0" or
        bBox=[-92.8, 44.2, -88.9, 46.0]).
    lat : string or number
        Radial-search central latitude in WGS84 decimal degrees.
    long : string or number
        Radial-search central longitude in WGS84 decimal degrees.
    within : string or number
        Radial-search distance in decimal miles.
    pCode : string or iterable of strings
        Five-digit USGS parameter code. NWIS only.
    startDateLo : string
        Date of the earliest desired data-collection activity,
        expressed as 'MM-DD-YYYY'.
    startDateHi : string
        Date of the last desired data-collection activity,
        expressed as 'MM-DD-YYYY'.
    characteristicName : string or iterable of strings
        One or more case-sensitive characteristic names
        (https://www.waterqualitydata.us/public_srsnames/).
    mimeType : string
        Output format. Only 'csv' is supported at this time.

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query. For each
        ``<prefix>Date`` / ``<prefix>Time`` / ``<prefix>TimeZone`` triplet in
        the response (legacy WQP uses ``<prefix>Time/Time`` and
        ``<prefix>Time/TimeZoneCode``), an additional ``<prefix>DateTime``
        column is appended holding a UTC ``Timestamp``. Original triplet
        columns are preserved; unrecognized timezone codes yield ``NaT``.
        Rows are sorted by ``ActivityStartDateTime`` (or ``Activity_StartDateTime``
        for WQX3 responses) when present.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom ``dataretrieval`` metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get results within a radial distance of a point
        >>> df, md = dataretrieval.wqp.get_results(
        ...     lat="44.2", long="-88.9", within="0.5"
        ... )

        >>> # Get results within a bounding box
        >>> df, md = dataretrieval.wqp.get_results(bBox="-92.8,44.2,-88.9,46.0")

        >>> # Get results using a new WQX3.0 profile
        >>> df, md = dataretrieval.wqp.get_results(
        ...     legacy=False, siteid="UTAHDWQ_WQX-4993795", dataProfile="narrow"
        ... )

    """
    return _query_wqp("Result", ssl_check=ssl_check, legacy=legacy, **kwargs)


def what_sites(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Search WQP for sites within a region with specific data.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool, optional
        Whether to check the SSL certificate. Default is True.
    legacy : bool, optional
        If True, return the legacy WQX data profile and warn the user about
        the issues associated with it. If False, return the new WQX3.0
        profile when one is available. Defaults to True.
    **kwargs : optional
        Accepts the same parameters as :obj:`dataretrieval.wqp.get_results`

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get sites within a radial distance of a point
        >>> df, md = dataretrieval.wqp.what_sites(
        ...     lat="44.2", long="-88.9", within="2.5"
        ... )

    """

    return _query_wqp("Station", ssl_check=ssl_check, legacy=legacy, **kwargs)


def what_organizations(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Search WQP for organizations within a region with specific data.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool, optional
        Whether to check the SSL certificate. Default is True.
    legacy : bool, optional
        Return the legacy WQX data profile. Default is True.
    **kwargs : optional
        Accepts the same parameters as :obj:`dataretrieval.wqp.get_results`

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get all organizations in the WQP
        >>> df, md = dataretrieval.wqp.what_organizations()

    """

    return _query_wqp("Organization", ssl_check=ssl_check, legacy=legacy, **kwargs)


def what_projects(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Search WQP for projects within a region with specific data.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool, optional
        Whether to check the SSL certificate. Default is True.
    legacy : bool, optional
        Return the legacy WQX data profile. Default is True.
    **kwargs : optional
        Accepts the same parameters as :obj:`dataretrieval.wqp.get_results`

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get projects within a HUC region
        >>> df, md = dataretrieval.wqp.what_projects(huc="19")

    """

    return _query_wqp("Project", ssl_check=ssl_check, legacy=legacy, **kwargs)


def what_activities(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Search WQP for activities within a region with specific data.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool, optional
        Whether to check the SSL certificate. Default is True.
    legacy : bool, optional
        Return the legacy WQX data profile. Default is True.
    **kwargs : optional
        Accepts the same parameters as :obj:`dataretrieval.wqp.get_results`

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get activities within Washington D.C.
        >>> # during a specific time period
        >>> df, md = dataretrieval.wqp.what_activities(
        ...     statecode="US:11",
        ...     startDateLo="12-30-2019",
        ...     startDateHi="01-01-2020",
        ... )

        >>> # Get activities within Washington D.C.
        >>> # using the WQX3.0 profile during a specific time period
        >>> df, md = dataretrieval.wqp.what_activities(
        ...     legacy=False,
        ...     statecode="US:11",
        ...     startDateLo="12-30-2019",
        ...     startDateHi="01-01-2020",
        ... )
    """

    return _query_wqp("Activity", ssl_check=ssl_check, legacy=legacy, **kwargs)


def what_detection_limits(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Search WQP for result detection limits within a region with specific data.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool
        Whether to check the SSL certificate. Default is True.
    legacy : bool
        Return the legacy WQX data profile. Default is True.
    **kwargs : optional
        Accepts the same parameters as :obj:`dataretrieval.wqp.get_results`

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get detection limits for Nitrite measurements in Rhode Island
        >>> # between specific dates
        >>> df, md = dataretrieval.wqp.what_detection_limits(
        ...     statecode="US:44",
        ...     characteristicName="Nitrite",
        ...     startDateLo="01-01-2021",
        ...     startDateHi="02-20-2021",
        ... )

    """

    return _query_wqp(
        "ResultDetectionQuantitationLimit",
        ssl_check=ssl_check,
        legacy=legacy,
        **kwargs,
    )


def what_habitat_metrics(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Search WQP for habitat metrics within a region with specific data.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool
        Whether to check the SSL certificate. Default is True.
    legacy : bool
        Return the legacy WQX data profile. Default is True.
    **kwargs : optional
        Accepts the same parameters as :obj:`dataretrieval.wqp.get_results`

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get habitat metrics for a state (Rhode Island in this case)
        >>> df, md = dataretrieval.wqp.what_habitat_metrics(statecode="US:44")

    """

    return _query_wqp("BiologicalMetric", ssl_check=ssl_check, legacy=legacy, **kwargs)


def what_project_weights(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Search WQP for project weights within a region with specific data.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool
        Whether to check the SSL certificate. Default is True.
    legacy : bool
        Return the legacy WQX data profile. Default is True.
    **kwargs : optional
        Accepts the same parameters as :obj:`dataretrieval.wqp.get_results`

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get project weights for a state (North Dakota in this case)
        >>> # within a set time period
        >>> df, md = dataretrieval.wqp.what_project_weights(
        ...     statecode="US:38",
        ...     startDateLo="01-01-2006",
        ...     startDateHi="01-01-2009",
        ... )

    """

    return _query_wqp(
        "ProjectMonitoringLocationWeighting",
        ssl_check=ssl_check,
        legacy=legacy,
        **kwargs,
    )


def what_activity_metrics(
    ssl_check: bool = True,
    legacy: bool = True,
    **kwargs: Any,
) -> tuple[DataFrame, WQP_Metadata]:
    """Search WQP for activity metrics within a region with specific data.

    Any WQP API parameter can be passed as a keyword argument to this function.
    More information about the API can be found at:
    https://www.waterqualitydata.us/#advanced=true
    or the beta version of the WQX3.0 API at:
    https://www.waterqualitydata.us/beta/#mimeType=csv&providers=NWIS&providers=STORET
    or the Swagger documentation at:
    https://www.waterqualitydata.us/data/swagger-ui/index.html?docExpansion=none&url=/data/v3/api-docs#/

    Parameters
    ----------
    ssl_check : bool
        Whether to check the SSL certificate. Default is True.
    legacy : bool
        Return the legacy WQX data profile. Default is True.
    **kwargs : optional
        Accepts the same parameters as :obj:`dataretrieval.wqp.get_results`

    Returns
    -------
    df : ``pandas.DataFrame``
        Formatted data returned from the API query.
    md : :obj:`dataretrieval.wqp.WQP_Metadata`
        Custom metadata object pertaining to the query.

    Examples
    --------
    .. code::

        >>> # Get activity metrics for a state (North Dakota in this case)
        >>> # within a set time period
        >>> df, md = dataretrieval.wqp.what_activity_metrics(
        ...     statecode="US:38",
        ...     startDateLo="07-01-2006",
        ...     startDateHi="12-01-2006",
        ... )

    """

    return _query_wqp("ActivityMetric", ssl_check=ssl_check, legacy=legacy, **kwargs)


def _validate_service(service: str, valid_services: list[str], profile: str) -> None:
    """Validate a service against one WQP profile's supported endpoints."""
    require_one_of(service, valid_services, name="service", context=profile)


def _service_base() -> str:
    """The WQP root this call targets: a block's redirect, or the portal's own.

    The portal serves the legacy and WQX3 interfaces from one root under
    different paths, so a ``WqpConfiguration(base_url=...)`` names that root and
    both use it (ADR 0011).
    """
    return _configuration.base_url(adapter="wqp", default=_WQP_BASE_URL)


def wqp_url(service: str) -> str:
    """Construct the WQP URL for a given service."""

    _warn_legacy_use()
    _validate_service(service, services_legacy, "Legacy")
    return f"{_service_base()}/data/{service}/Search?"


def wqx3_url(service: str) -> str:
    """Construct the WQP URL for a given WQX 3.0 service."""

    _warn_wqx3_use()
    _validate_service(service, services_wqx3, "WQX3.0")
    return f"{_service_base()}/wqx3/{service}/search?"


class WQP_Metadata(BaseMetadata):
    """Metadata class for WQP service, derived from BaseMetadata.

    Attributes
    ----------
    url : str
        Response url
    query_time : datetime.timedelta
        Response elapsed time
    header : httpx.Headers
        Response headers
    comment : None
        WQP does not return comments.
    site_info : tuple[pd.DataFrame, WQP_Metadata] | None
        Site information (via ``what_sites``) if the query included a ``siteid``.
    """

    def __init__(self, response: httpx.Response, **parameters: Any) -> None:
        """Generate the standard metadata set, plus WQP-specific metadata.

        Parameters
        ----------
        response : ``httpx.Response``
            Response object from the ``httpx`` module.

        parameters : dict
            Unpacked dictionary of the parameters supplied in the request.

        """

        super().__init__(response)

        self._parameters = parameters

    @property
    def site_info(self) -> tuple[DataFrame, WQP_Metadata] | None:
        """Site information for the query.

        Populated (via :func:`dataretrieval.wqp.what_sites`) when the query
        included a ``siteid`` (the WQP site identifier, e.g.
        ``"USGS-05586100"``); ``None`` otherwise.

        Returns
        -------
        df : ``pandas.DataFrame``
            Site data returned by ``wqp.what_sites``.
        md : :obj:`dataretrieval.wqp.WQP_Metadata`
            A WQP_Metadata object.
        """
        siteid = self._parameters.get("siteid")
        if siteid is None:
            return None
        return what_sites(siteid=siteid)


def _check_kwargs(kwargs: dict[str, Any]) -> dict[str, Any]:
    """Check kwargs for unsupported parameters.

    Every WQP getter's ``**kwargs`` passes through here before it becomes the
    query payload, so this is the one place where a credential-shaped name is
    refused. The predicate is the credentials leaf's, shared with Water Data's
    ``**queryables`` passthrough: ``api_key=`` is a plausible guess on any
    getter now that ``configure(Configuration(api_key=...))`` is the documented form,
    and this is the adapter with the widest passthrough -- ten getters, whose
    filter names the portal rather than this package defines. The returned
    payload materializes non-string iterables as lists so one-shot iterators
    remain reusable by both request serialization and response metadata, except
    ``bBox``, which is joined into one comma-separated value, the only form WQP
    accepts. ``zip=True``, and ``zip="yes"`` in any case, raise
    :class:`NotImplementedError`, because WQP then returns a zip archive and the
    response is parsed as CSV.
    """
    refuse_credential_keywords(kwargs)

    mimetype = kwargs.get("mimeType")
    if mimetype == "geojson":
        raise NotImplementedError(
            "GeoJSON is not supported by this package. Pass mimeType='csv' "
            "(the default); coordinates are not in the default Result "
            "profile -- get them from dataretrieval.wqp.what_sites "
            "(LatitudeMeasure/LongitudeMeasure), from the returned "
            "metadata's .site_info, or by passing legacy=False, whose "
            "WQX3.0 profiles include Location_Latitude/Location_Longitude."
        )
    elif mimetype != "csv" and mimetype is not None:
        raise ValueError(
            f"Invalid mimeType: {mimetype!r}. Pass mimeType='csv', or omit it "
            "-- csv is the only format this package parses."
        )
    else:
        kwargs["mimeType"] = "csv"

    # ``is True``, because zip=1 equals True and does not request an archive.
    # WQX3 returns an archive for "yes" in any case.
    zip_flag = kwargs.get("zip")
    if zip_flag is True or str(zip_flag).lower() == "yes":
        raise NotImplementedError(
            f"zip={kwargs['zip']!r} requests a zip archive, which this package "
            "cannot parse. Omit zip, or pass zip='no', to receive the CSV."
        )

    kwargs = _materialize_query_iterables(kwargs)
    if isinstance(kwargs.get("bBox"), list):
        # Both interfaces accept a box only as one comma-separated value.
        kwargs["bBox"] = to_str(kwargs["bBox"])
    return kwargs


# WQP sends ``299 WQP "text"``, with a ``"`` in the text replaced by ``'`` and
# no backslash escapes; httpx joins repeated headers with ", ". Warnings from
# other agents, such as a proxy, are not WQP's reason.
_WARNING_TEXT = re.compile(r'299\s+WQP\s+"([^"]*)"')


def _wqp_error_detail(response: httpx.Response) -> str | None:
    """Read WQP's reason for rejecting a query, if it gives one.

    The legacy interface gives it in a ``Warning`` header, such as
    ``299 WQP "The value of sorted=true must match the format yes|no"``, with
    an empty body. WQX3 gives it as the first line of a ``text/plain`` body.
    Passed to :func:`~dataretrieval._querying._raise_for_status` as
    ``detail_from``, so the raised message includes it.
    """
    reasons = _WARNING_TEXT.findall(response.headers.get("warning", ""))
    if reasons:
        return "; ".join(reasons)
    if response.headers.get("content-type", "").lower().startswith("text/plain"):
        first_line, _, _ = response.text.strip().partition("\n")
        return first_line.rstrip() or None
    return None


def _warn_wqx3_use() -> None:
    message = (
        "Support for the WQX3.0 profiles is experimental. "
        "Queries may be slow or fail intermittently."
    )
    warnings.warn(message, UserWarning, stacklevel=2)


def _warn_legacy_use() -> None:
    message = (
        "This function call will return the legacy WQX format, "
        "which means USGS data have not been updated since March 2024. "
        "Please review the dataretrieval-python documentation for more "
        "information on updated WQX3.0 profiles. Setting `legacy=False` "
        "will remove this warning."
    )
    warnings.warn(message, DataCurrencyWarning, stacklevel=2)


def _warn_wqx3_unavailable() -> None:
    # stacklevel=4: warn -> _warn_wqx3_unavailable -> _legacy_only_url ->
    # _query_wqp -> what_*, so the warning is attributed to the public call.
    warnings.warn(
        "WQX3.0 profile not available, returning legacy profile.",
        UserWarning,
        stacklevel=4,
    )


def _legacy_only_url(service: str, legacy: bool) -> str:
    """URL builder for WQP services that have no WQX3.0 equivalent.

    Passing ``legacy=False`` to one of these helpers emits a ``UserWarning``
    explaining the fallback and *also* suppresses the legacy
    :class:`~dataretrieval.exceptions.DataCurrencyWarning` that ``wqp_url``
    would otherwise raise. That warning's message states that setting
    ``legacy=False`` removes it, which is false for endpoints that have no
    WQX3.0 alternative.
    """
    with warnings.catch_warnings():
        if not legacy:
            _warn_wqx3_unavailable()
            warnings.simplefilter("ignore", DataCurrencyWarning)
        return wqp_url(service)


@dataclass(frozen=True)
class WqpConfiguration(_Redirectable, _Retrying, BaseConfiguration):
    """Settings for Water Quality Portal calls alone.

    No fan-out settings: a WQP query is served by a single request, so a
    concurrency cap could only report a number nothing reads.

    Declared here rather than in :mod:`dataretrieval.configuration`
    (ADR 0011).

    Parameters
    ----------
    retries : int, optional
        Retries attempted after a transient failure; ``0`` disables retrying.
    stall_timeout : float, optional
        Seconds a call may go without receiving any data before retrying
        stops.
    base_url : str, optional
        Root to send WQP requests to, instead of the portal's own. Both
        interfaces are built on it, so one value redirects the legacy ``/data/``
        and the WQX3 ``/wqx3/`` paths together. Code only: the file and
        the environment refuse it.
    """

    adapter: ClassVar[str] = "wqp"


_register(WqpConfiguration)
