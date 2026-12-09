"""Wrapper for the StreamStats services `SS-Delineate`_ and `SS-Hydro`_.

SS-Delineate delineates the watershed that drains to a point on a stream, and
SS-Hydro computes basin characteristics for that watershed. On January 30,
2026 the two replaced the StreamStats Services, which this module called
before. Flow statistics are computed by the National Streamflow Statistics
(`NSS`_) services, which this module does not wrap; the StreamStats example
notebook calls them directly.

.. _SS-Delineate: https://streamstats.usgs.gov/ss-delineate/docs
.. _SS-Hydro: https://streamstats.usgs.gov/ss-hydro/docs
.. _NSS: https://streamstats.usgs.gov/docs/nssservices/

"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, ClassVar, NoReturn, cast

import httpx2

from dataretrieval import configuration as _configuration
from dataretrieval._deprecation import REMOVALS, warn_deprecated
from dataretrieval._querying import _get_with_retry, _post_with_retry
from dataretrieval._validation import require_one_of
from dataretrieval.configuration import (
    BaseConfiguration,
    _Redirectable,
    _register,
    _Retrying,
)
from dataretrieval.exceptions import DataRetrievalError
from dataretrieval.transport.http import HTTPX_DEFAULTS, default_headers

__all__ = [
    "StreamstatsConfiguration",
    "Watershed",
    "download_workspace",
    "get_sample_watershed",
    "get_watershed",
]

STREAMSTATS_URL = "https://streamstats.usgs.gov"

#: The ``crs`` values accepted. SS-Delineate takes only longitude and latitude.
_WGS84 = (4326, "4326", "EPSG:4326")

#: The value SS-Hydro reports for a basin characteristic it did not compute.
_NOT_COMPUTED = -999.0

#: Arguments of the StreamStats Services that SS-Delineate has no counterpart
#: for, each with what to use instead.
_RETIRED_OPTIONS = {
    "includeflowtypes": "the National Streamflow Statistics services",
    "includefeatures": "the features of the returned Watershed",
    "simplify": "shapely.simplify() on the geometry in Watershed.watershed_polygon",
}
_RETIRED_OPTIONS_REMOVAL = REMOVALS[
    "streamstats.get_watershed(includeflowtypes=, includefeatures=, simplify=)"
]


def _service_base() -> str:
    """The StreamStats base this call targets: a block's redirect, or its own.

    Both endpoints below are built on this, so a
    ``StreamstatsConfiguration(base_url=...)`` redirects the whole service
    (ADR 0011).
    """
    return _configuration.base_url(adapter="streamstats", default=STREAMSTATS_URL)


def _error_detail(response: httpx2.Response) -> str | None:
    """Read the reason from a StreamStats ``{"detail": ...}`` error body, if any.

    ``detail`` is a message, or for an argument the service cannot parse, a
    list of validation errors that each have a ``msg``.
    """
    try:
        body = response.json()
    except ValueError:
        return None
    detail = body.get("detail") if isinstance(body, dict) else None
    if isinstance(detail, list):
        return "; ".join(
            str(item.get("msg")) for item in detail if isinstance(item, dict)
        )
    return detail if isinstance(detail, str) else None


# The arguments are kept so that existing calls reach the error below.
def download_workspace(workspaceID: str, format: str = "") -> NoReturn:  # noqa: ARG001
    """Raise an error, because StreamStats no longer keeps workspaces.

    The StreamStats Services kept each delineation in a workspace that this
    function downloaded. SS-Delineate, which replaced them on January 30,
    2026, keeps none. Deprecated; see
    :data:`dataretrieval._deprecation.REMOVALS` for the removal date.

    Parameters
    ----------
    workspaceID: string
        Ignored.
    format: string
        Ignored.

    Raises
    ------
    DataRetrievalError
        Always, after a ``DeprecationWarning``.

    """
    warn_deprecated(
        "streamstats.download_workspace",
        replacement="the GeoJSON in the Watershed that get_watershed() returns",
        removal=REMOVALS["streamstats.download_workspace"],
    )
    raise DataRetrievalError(
        "StreamStats has no workspace to download. SS-Delineate, which replaced "
        "the StreamStats Services on 2026-01-30, does not keep one. Call "
        "get_watershed(rcode, xlocation, ylocation, format='object') and save "
        "the basin it returns, for example with geopandas: "
        "geopandas.GeoDataFrame.from_features(watershed.watershed_polygon, "
        "crs=4326).to_file('basin.gpkg')."
    )


def get_sample_watershed() -> Watershed:
    """Get a watershed object for a sample location in NY.

    Calls :obj:`dataretrieval.streamstats.get_watershed` with the parameters
    'NY', -74.524, and 43.939, and returns the resulting watershed object.

    Returns
    -------
    Watershed: :obj:`dataretrieval.streamstats.Watershed`
        Custom object that contains the watershed information as extracted
        from the StreamStats JSON object.

    """
    return cast(
        "Watershed",
        get_watershed("NY", -74.524, 43.939, format="object"),
    )


def get_watershed(
    rcode: str,
    xlocation: float,
    ylocation: float,
    crs: int | str = 4326,
    includeparameters: bool | str | Iterable[str] = True,
    includeflowtypes: bool | None = None,
    includefeatures: bool | None = None,
    simplify: bool | None = None,
    format: str = "geojson",
) -> httpx2.Response | Watershed:
    """Delineate the watershed that drains to a point on a stream.

    SS-Delineate snaps the point to the nearest stream and delineates the
    watershed upstream of it. For ``format='object'``, SS-Hydro then computes
    the basin characteristics that ``includeparameters`` names.

    Parameters
    ----------
    rcode: string
        StreamStats 2-3 character code that identifies the Study Area:
        either a State or a Regional Study.
    xlocation: float
        Longitude of the most downstream point of desired study area.
    ylocation: float
        Latitude of the most downstream point of desired study area.
    crs: integer, string, optional
        EPSG code of ``xlocation`` and ``ylocation``. SS-Delineate accepts only
        4326 (longitude and latitude), the default.
    includeparameters: bool, string, or list of strings, optional
        Basin characteristics to compute for ``format='object'``: ``True``
        (the default) for every characteristic of the region, ``False`` for
        none, or the codes of the ones to compute (``["DRNAREA", "FOREST"]``,
        or a comma-separated string). Computing a few is faster than computing
        all of them.
    includeflowtypes: bool, optional
        Deprecated. ``True`` raises ``ValueError``, because SS-Delineate does
        not compute flow statistics; the National Streamflow Statistics
        services compute them.
    includefeatures: bool, optional
        Deprecated, with no effect, because SS-Delineate returns the
        delineation point and basin polygon for every request.
    simplify: bool, optional
        Deprecated, with no effect, because SS-Delineate has no
        simplification option.
    format: string, optional
        Controls the return type, default is 'geojson'. 'geojson' returns the
        raw SS-Delineate ``httpx2.Response``, which has no basin
        characteristics; 'object' parses it into a
        :obj:`dataretrieval.streamstats.Watershed` that includes them.
        'shape' is not implemented and raises ``NotImplementedError``.

    Returns
    -------
    r: ``httpx2.Response`` or :obj:`dataretrieval.streamstats.Watershed`
        The raw response when ``format='geojson'`` (the default), or a
        ``Watershed`` with the delineation and its basin characteristics
        when ``format='object'``.

    Raises
    ------
    NotImplementedError
        If ``format='shape'``, which is not yet implemented.
    ValueError
        If ``crs`` is not 4326, if ``includeflowtypes`` is true, or if
        SS-Hydro did not compute a basin characteristic that
        ``includeparameters`` names.

    Examples
    --------
    .. doctest::

        >>> # Delineate a basin in New York and compute its drainage area
        >>> watershed = dataretrieval.streamstats.get_watershed(
        ...     "NY",
        ...     -74.524,
        ...     43.939,
        ...     includeparameters=["DRNAREA"],
        ...     format="object",
        ... )
        >>> drainage_area = watershed.parameters[0]["value"]

    """
    _check_retired_options(
        includeflowtypes=includeflowtypes,
        includefeatures=includefeatures,
        simplify=simplify,
    )
    require_one_of(
        crs,
        _WGS84,
        name="crs",
        remedy="SS-Delineate accepts only longitude and latitude, so reproject "
        "the point to EPSG:4326 and pass its longitude as xlocation and its "
        "latitude as ylocation.",
    )
    if format == "shape":
        # Returning a shapefile/Fiona object isn't implemented; raise
        # instead of falling through to a Watershed.
        raise NotImplementedError(
            "format='shape' is not implemented. Use format='geojson' "
            "(default) for the raw response, or format='object' for a "
            "parsed Watershed."
        )

    response = _delineate(rcode, xlocation, ylocation)
    if format == "geojson":
        return response

    # format == "object" (and any other value): parse into a Watershed.
    delineation = response.json()
    return Watershed.from_streamstats_json(
        delineation, parameters=_basin_characteristics(delineation, includeparameters)
    )


def _check_retired_options(**options: bool | None) -> None:
    """Reject ``includeflowtypes=True``, and warn for each argument passed."""
    if options["includeflowtypes"]:
        raise ValueError(
            "includeflowtypes requests flow statistics, which SS-Delineate does "
            "not compute. Remove includeflowtypes, and compute flow statistics "
            "with the National Streamflow Statistics services "
            "(https://streamstats.usgs.gov/docs/nssservices/), as the "
            "StreamStats example notebook does."
        )
    for name, value in options.items():
        if value is not None:
            warn_deprecated(
                f"streamstats.get_watershed({name}=)",
                replacement=_RETIRED_OPTIONS[name],
                removal=_RETIRED_OPTIONS_REMOVAL,
                detail="SS-Delineate, which replaced the StreamStats Services, "
                "has no such option, so it has no effect.",
                stacklevel=3,
            )


def _delineate(rcode: str, xlocation: float, ylocation: float) -> httpx2.Response:
    """Request the delineation of the watershed at a point from SS-Delineate."""
    url = f"{_service_base()}/ss-delineate/v1/delineate/sshydro/{rcode}"
    return _get_with_retry(
        url,
        params={"lat": ylocation, "lon": xlocation},
        headers=default_headers(url),
        detail_from=_error_detail,
        adapter="streamstats",
        **HTTPX_DEFAULTS,
    )


def _basin_characteristics(
    delineation: dict[str, Any], includeparameters: bool | str | Iterable[str]
) -> list[dict[str, Any]]:
    """Compute basin characteristics for a delineation with SS-Hydro.

    SS-Hydro reads them from the whole SS-Delineate response, whose
    ``bcrequest.bcLabels`` names the characteristics: ``*`` for every one, or
    codes separated by semicolons.
    """
    if not includeparameters:
        return []
    if includeparameters is True:
        labels = "*"
    else:
        codes = (
            includeparameters.split(",")
            if isinstance(includeparameters, str)
            else includeparameters
        )
        labels = ";".join(code.strip() for code in codes)
    url = f"{_service_base()}/ss-hydro/v1/basin-characteristics/calculate"
    request = {
        **delineation,
        "bcrequest": {**delineation["bcrequest"], "bcLabels": labels},
    }
    response = _post_with_retry(
        url,
        json=request,
        headers=default_headers(url),
        detail_from=_error_detail,
        adapter="streamstats",
        **HTTPX_DEFAULTS,
    )
    parameters: list[dict[str, Any]] = response.json()
    if labels != "*":
        _require_computed(parameters, region=delineation["stateAbbreviation"])
    return parameters


def _require_computed(parameters: list[dict[str, Any]], *, region: str) -> None:
    """Raise if SS-Hydro did not compute a basin characteristic the caller named."""
    missing = [
        f"{parameter['code']} ({parameter['msg']})"
        for parameter in parameters
        if parameter.get("value") == _NOT_COMPUTED
    ]
    if missing:
        raise ValueError(
            "SS-Hydro did not compute these basin characteristics in "
            f"includeparameters: {', '.join(missing)}. Use codes from "
            f"{STREAMSTATS_URL}/ss-hydro/v1/basin-characteristics/{region}, "
            "or pass includeparameters=True to receive every characteristic "
            "with the value SS-Hydro reports."
        )


def _features_by_name(delineation: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Map each feature collection in an SS-Delineate response to its name."""
    try:
        groups = delineation["bcrequest"]["wsresp"]["featurecollection"]
    except (KeyError, TypeError) as exc:
        raise ValueError(
            "streamstats_json is not an SS-Delineate response: it has no "
            "bcrequest.wsresp.featurecollection. Pass the JSON body of "
            "get_watershed(..., format='geojson')."
        ) from exc
    return {item["name"]: item["feature"] for group in groups for item in group}


class Watershed:
    """A delineated StreamStats watershed and its basin characteristics.

    Stores the delineation point and basin polygon from an SS-Delineate
    response, and the basin characteristics SS-Hydro computed for them. Build
    one from an already-fetched response with :meth:`from_streamstats_json`,
    or construct one from a location to fetch and parse in a single step.

    Attributes
    ----------
    watershed_point : dict
        GeoJSON FeatureCollection with the delineation (pour) point, snapped
        to the stream.
    watershed_polygon : dict
        GeoJSON FeatureCollection with the delineated basin polygon.
    parameters : list
        Basin characteristics, each a dict with ``code``, ``name``,
        ``description``, ``unit``, ``value``, and ``msg``. Empty when none
        were requested.
    _workspaceID : str
        The ``workspace_id`` of the response, which SS-Delineate leaves empty.
    """

    def __init__(self, rcode: str, xlocation: float, ylocation: float) -> None:
        """Delineate the watershed at ``(xlocation, ylocation)``.

        Computes every basin characteristic of the region and parses both
        responses onto this instance.
        """
        delineation = _delineate(rcode, xlocation, ylocation).json()
        self._populate(delineation, _basin_characteristics(delineation, True))

    @classmethod
    def from_streamstats_json(
        cls,
        streamstats_json: dict[str, Any],
        parameters: list[dict[str, Any]] | None = None,
    ) -> Watershed:
        """Create a :class:`Watershed` from a parsed SS-Delineate response.

        No new request is issued. ``streamstats_json`` is the JSON body of
        ``get_watershed(..., format='geojson')``, and ``parameters`` the basin
        characteristics already computed for it, if any. Builds a new instance
        (via ``__new__``, so the network-fetching ``__init__`` is bypassed)
        and populates it; each call returns an independent object.
        """
        self = cls.__new__(cls)
        self._populate(streamstats_json, [] if parameters is None else parameters)
        return self

    def _populate(
        self, delineation: dict[str, Any], parameters: list[dict[str, Any]]
    ) -> None:
        """Extract watershed fields from ``delineation`` onto this instance."""
        features = _features_by_name(delineation)
        self.watershed_point = features["globalwatershedpoint"]
        self.watershed_polygon = features["globalwatershed"]
        self.parameters = parameters
        self._workspaceID = delineation["bcrequest"]["wsresp"].get("workspace_id", "")


@dataclass(frozen=True)
class StreamstatsConfiguration(_Redirectable, _Retrying, BaseConfiguration):
    """Settings for StreamStats calls alone.

    No fan-out settings: a StreamStats call sends at most two requests, one
    after the other.

    Declared here, in the module that reads it (ADR 0011).

    Parameters
    ----------
    retries : int, optional
        Retries attempted after a transient failure; ``0`` disables retrying.
    stall_timeout : float, optional
        Seconds a call may go without receiving any data before retrying
        stops.
    base_url : str, optional
        Host to send StreamStats requests to, replacing ``STREAMSTATS_URL``.
        Both the SS-Delineate and SS-Hydro endpoints are built on it. Code
        only: the file and the environment reject it.
    """

    adapter: ClassVar[str] = "streamstats"


_register(StreamstatsConfiguration)
