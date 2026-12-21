"""Delineate watersheds and compute basin characteristics with StreamStats.

`SS-Delineate`_ delineates the watershed that drains to a point on a stream,
and `SS-Hydro`_ computes basin characteristics for that watershed. On January 30,
2026 the two replaced the StreamStats Services, which this module called
before. Flow statistics are computed by the National Streamflow Statistics
(`NSS`_) services, which this module does not wrap; the StreamStats example
notebook calls them directly.

.. _SS-Delineate: https://streamstats.usgs.gov/ss-delineate/docs
.. _SS-Hydro: https://streamstats.usgs.gov/ss-hydro/docs
.. _NSS: https://streamstats.usgs.gov/docs/nssservices/

"""

from __future__ import annotations

import math
import warnings
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, ClassVar, NoReturn, cast
from urllib.parse import quote

import httpx2

from dataretrieval import configuration as _configuration
from dataretrieval._deprecation import REMOVALS, _accept_legacy_kwargs, warn_deprecated
from dataretrieval._querying import _json_detail, _request_with_retry
from dataretrieval._validation import reject_together, require_one_of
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

#: The ``format`` values get_watershed accepts.
_FORMATS = ("geojson", "object", "shape")

#: Parameters of get_watershed that SS-Delineate has no counterpart for, each
#: with what to use instead.
_RETIRED_OPTIONS = {
    "includeflowtypes": "the National Streamflow Statistics services",
    "includefeatures": "the features of the returned Watershed",
    "simplify": "shapely.simplify() on the geometry in Watershed.watershed_polygon",
}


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
    detail = _json_detail(response)
    if isinstance(detail, list):
        return "; ".join(
            str(item["msg"])
            for item in detail
            if isinstance(item, dict) and item.get("msg")
        )
    return detail if isinstance(detail, str) else None


# The parameters are kept so that existing calls reach the error below.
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
        "get_watershed(region, lon, lat, format='object') and save "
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


#: Parameter names of the retired StreamStats Services, mapped to the names
#: SS-Delineate and SS-Hydro use.
_ACCEPT_RENAMED = _accept_legacy_kwargs(
    {
        "rcode": "region",
        "xlocation": "lon",
        "ylocation": "lat",
        "includeparameters": "basin_characteristics",
    },
    removal=REMOVALS["streamstats.get_watershed(renamed parameters)"],
    detail="The parameter names are those of SS-Delineate and SS-Hydro.",
)


@_ACCEPT_RENAMED
def get_watershed(
    region: str,
    lon: float,
    lat: float,
    crs: int | str = 4326,
    basin_characteristics: bool | str | Iterable[str] | None = None,
    includeflowtypes: bool | None = None,
    includefeatures: bool | None = None,
    simplify: bool | None = None,
    format: str = "geojson",
) -> httpx2.Response | Watershed:
    """Delineate the watershed that drains to a point on a stream.

    SS-Delineate snaps the point to the nearest stream and delineates the
    watershed upstream of it. For ``format='object'``, SS-Hydro then computes
    the basin characteristics that ``basin_characteristics`` names.

    The parameter names are those of SS-Delineate and SS-Hydro. The names of
    the retired StreamStats Services (``rcode``, ``xlocation``, ``ylocation``,
    and ``includeparameters``) still work, with a ``DeprecationWarning``; see
    :data:`dataretrieval._deprecation.REMOVALS` for the removal date.

    Parameters
    ----------
    region: string
        StreamStats 2-3 character code that identifies the Study Area:
        either a State or a Regional Study.
    lon: float
        Longitude of the most downstream point of desired study area.
    lat: float
        Latitude of the most downstream point of desired study area.
    crs: integer, string, optional
        EPSG code of ``lon`` and ``lat``. SS-Delineate accepts only
        4326 (longitude and latitude), the default.
    basin_characteristics: bool, string, or list of strings, optional
        Basin characteristics to compute for ``format='object'``: ``None``
        (the default) or ``True`` for every characteristic of the region,
        ``False`` for none, or the codes of the ones to compute
        (``["DRNAREA", "FOREST"]``, or a comma-separated string). Computing a
        few is faster than computing all of them. A characteristic SS-Hydro
        could not compute has a ``value`` of NaN. Naming codes with
        ``format='geojson'`` raises ``ValueError``; ``True`` warns that it
        has no effect.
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
        'shape' is not implemented and raises ``NotImplementedError``; any
        other value raises ``ValueError``.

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
        If ``format`` is not one of 'geojson', 'object', or 'shape', if
        ``crs`` is not 4326, if ``includeflowtypes`` is true, or if
        ``basin_characteristics`` names characteristics with
        ``format='geojson'``.
    DataRetrievalError
        For ``format='object'``, if the SS-Delineate response has no
        delineation point and basin polygon, or the SS-Hydro response has no
        list of basin characteristics.

    Warns
    -----
    UserWarning
        If SS-Hydro did not compute a basin characteristic, naming each one
        and its reason, or if ``basin_characteristics=True`` is passed with
        ``format='geojson'``, where it has no effect.

    Examples
    --------
    .. doctest::

        >>> # Delineate a basin in New York and compute its drainage area
        >>> watershed = dataretrieval.streamstats.get_watershed(
        ...     "NY",
        ...     -74.524,
        ...     43.939,
        ...     basin_characteristics=["DRNAREA"],
        ...     format="object",
        ... )
        >>> drainage_area = watershed.parameters[0]["value"]

    """
    require_one_of(
        crs,
        _WGS84,
        name="crs",
        remedy="SS-Delineate accepts only longitude and latitude, so reproject "
        "the point to EPSG:4326 and pass its longitude as lon and its "
        "latitude as lat.",
    )
    _check_format(format, basin_characteristics)
    _check_retired_options(
        includeflowtypes=includeflowtypes,
        includefeatures=includefeatures,
        simplify=simplify,
    )

    response = _delineate(region, lon, lat)
    if format == "geojson":
        return response
    watershed: Watershed = Watershed.__new__(Watershed)
    watershed._fill(response, basin_characteristics)
    return watershed


def _check_format(
    format: str, basin_characteristics: bool | str | Iterable[str] | None
) -> None:
    """Reject a format that cannot return what the call requests.

    ``basin_characteristics=True`` with ``format='geojson'`` only warns: it was
    the default of the ``includeparameters`` it replaces, so a call that
    passed it explicitly keeps working.
    """
    require_one_of(format, _FORMATS, name="format")
    if format == "shape":
        # Returning a shapefile/Fiona object isn't implemented; raise
        # instead of falling through to a Watershed.
        raise NotImplementedError(
            "format='shape' is not implemented. Use format='geojson' "
            "(default) for the raw response, or format='object' for a "
            "parsed Watershed."
        )
    if format != "geojson" or basin_characteristics is None:
        return
    if basin_characteristics is True:
        warnings.warn(
            "basin_characteristics=True has no effect with format='geojson', "
            "because the raw SS-Delineate response has no basin "
            "characteristics. Pass format='object' to compute them, or omit "
            "basin_characteristics.",
            UserWarning,
            # This function, get_watershed, the wrapper that accepts the old
            # parameter names, then the caller.
            stacklevel=4,
        )
    elif _bc_labels(basin_characteristics):
        reject_together(
            {"format": format, "basin_characteristics": basin_characteristics},
            context="format='geojson' returns the raw SS-Delineate response, "
            "which has no basin characteristics",
            remedy="Pass format='object' to compute them, or omit "
            "basin_characteristics.",
        )


def _check_retired_options(**options: bool | None) -> None:
    """Reject ``includeflowtypes=True``, and warn for each argument passed."""
    require_one_of(
        options["includeflowtypes"],
        (None, False),
        name="includeflowtypes",
        remedy="includeflowtypes requests flow statistics, which SS-Delineate "
        "does not compute. Remove includeflowtypes, and compute flow statistics "
        "with the National Streamflow Statistics services "
        "(https://streamstats.usgs.gov/docs/nssservices/), as the "
        "StreamStats example notebook does.",
    )
    for name, value in options.items():
        if value is not None:
            warn_deprecated(
                f"streamstats.get_watershed({name}=)",
                replacement=_RETIRED_OPTIONS[name],
                removal=REMOVALS["streamstats.get_watershed(retired parameters)"],
                detail="SS-Delineate, which replaced the StreamStats Services, "
                "has no such option, so it has no effect.",
                # This function, get_watershed, the wrapper that accepts the
                # old parameter names, then the caller.
                stacklevel=4,
            )


def _request(method: str, path: str, **kwargs: Any) -> httpx2.Response:
    """Send a request to ``path`` on the StreamStats host, with retry."""
    url = f"{_service_base()}/{path}"
    return _request_with_retry(
        method,
        url,
        headers=default_headers(url),
        detail_from=_error_detail,
        adapter="streamstats",
        **HTTPX_DEFAULTS,
        **kwargs,
    )


def _delineate(region: str, lon: float, lat: float) -> httpx2.Response:
    """Request the delineation of the watershed at a point from SS-Delineate."""
    return _request(
        "GET",
        f"ss-delineate/v1/delineate/sshydro/{quote(region, safe='')}",
        params={"lat": lat, "lon": lon},
    )


def _unreadable_response(
    response: httpx2.Response, *, service: str, expected: str, remedy: str
) -> DataRetrievalError:
    """The error for a StreamStats response that lacks what was requested."""
    return DataRetrievalError(
        f"{service} returned a response with no {expected} (URL: {response.url}). "
        f"The service may have changed its response. {remedy}, and report the "
        "change at https://github.com/DOI-USGS/dataretrieval-python/issues."
    )


def _basin_characteristics(
    delineation: dict[str, Any],
    basin_characteristics: bool | str | Iterable[str] | None,
) -> list[dict[str, Any]]:
    """Compute basin characteristics for a delineation with SS-Hydro.

    SS-Hydro reads them from the whole SS-Delineate response, whose
    ``bcrequest.bcLabels`` names the characteristics: ``*`` for every one, or
    codes separated by semicolons.
    """
    labels = _bc_labels(basin_characteristics)
    if not labels:
        return []
    body = {
        **delineation,
        "bcrequest": {**delineation["bcrequest"], "bcLabels": labels},
    }
    response = _request(
        "POST", "ss-hydro/v1/basin-characteristics/calculate", json=body
    )
    parameters = _read_characteristics(response)
    missing = _mark_not_computed(parameters)
    if missing:
        region = quote(str(delineation.get("stateAbbreviation", "")), safe="")
        warnings.warn(
            "SS-Hydro did not compute these basin characteristics, so their "
            f"value is NaN: {', '.join(missing)}. Check the codes against "
            f"{_service_base()}/ss-hydro/v1/basin-characteristics/{region}.",
            UserWarning,
            # This function, Watershed._fill, get_watershed or
            # Watershed.__init__, the wrapper that accepts the old parameter
            # names, then the caller.
            stacklevel=5,
        )
    return parameters


def _read_characteristics(response: httpx2.Response) -> list[dict[str, Any]]:
    """Parse an SS-Hydro response, a list of basin characteristics."""
    try:
        parameters = response.json()
    except ValueError:
        parameters = None
    if isinstance(parameters, list) and all(
        isinstance(item, dict) for item in parameters
    ):
        return parameters
    raise _unreadable_response(
        response,
        service="SS-Hydro",
        expected="list of basin characteristics",
        remedy="Call get_watershed() with format='object' and "
        "basin_characteristics=False to receive the delineation without them",
    )


def _bc_labels(basin_characteristics: bool | str | Iterable[str] | None) -> str:
    """Render ``basin_characteristics`` as ``bcLabels``, or ``""`` for none.

    ``None``, the default, requests every one. A blank code, as in
    ``"DRNAREA,"``, is dropped.
    """
    if basin_characteristics is None or basin_characteristics is True:
        return "*"
    if basin_characteristics is False:
        return ""
    codes = (
        basin_characteristics.split(",")
        if isinstance(basin_characteristics, str)
        else basin_characteristics
    )
    return ";".join(code.strip() for code in codes if code.strip())


def _mark_not_computed(parameters: list[dict[str, Any]]) -> list[str]:
    """Replace SS-Hydro's -999 with NaN, and name each such characteristic.

    SS-Hydro reports a characteristic it could not compute, such as an unknown
    code, as a value of -999 with its reason in ``msg``. The others are still
    returned, so a missing value does not discard them.
    """
    missing = []
    for parameter in parameters:
        if parameter.get("value") == _NOT_COMPUTED:
            parameter["value"] = math.nan
            missing.append(f"{parameter.get('code')} ({parameter.get('msg', '')})")
    return missing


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
        ``description``, ``unit``, ``value``, and ``msg``. ``value`` is NaN
        for a characteristic SS-Hydro could not compute, and ``msg`` gives the
        reason. Empty when none were requested.
    _workspaceID : str
        The ``workspace_id`` of the response, which SS-Delineate leaves empty.
    """

    @_ACCEPT_RENAMED
    def __init__(self, region: str, lon: float, lat: float) -> None:
        """Delineate the watershed at ``(lon, lat)``.

        Computes every basin characteristic of the region and parses both
        responses onto this instance.
        """
        self._fill(_delineate(region, lon, lat), True)

    @classmethod
    def from_streamstats_json(cls, streamstats_json: dict[str, Any]) -> Watershed:
        """Create a :class:`Watershed` from a parsed SS-Delineate response.

        No new request is issued. ``streamstats_json`` is the JSON body of
        ``get_watershed(..., format='geojson')``, which has no basin
        characteristics, so ``parameters`` is empty; ``get_watershed(...,
        format='object')`` computes them. Builds a new instance (via
        ``__new__``, so the network-fetching ``__init__`` is bypassed) and
        populates it; each call returns an independent object.

        Raises
        ------
        ValueError
            If ``streamstats_json`` has no delineation point and basin polygon.
        """
        self = cls.__new__(cls)
        self._populate(streamstats_json)
        return self

    def _fill(
        self,
        response: httpx2.Response,
        basin_characteristics: bool | str | Iterable[str] | None,
    ) -> None:
        """Parse an SS-Delineate ``response``, then compute its characteristics.

        Parsed first, so a response of another shape raises before SS-Hydro is
        called.
        """
        try:
            delineation = response.json()
            self._populate(delineation)
        except ValueError as exc:
            raise _unreadable_response(
                response,
                service="SS-Delineate",
                expected="delineation point and basin polygon",
                remedy="Call get_watershed() with format='geojson' and without "
                "basin_characteristics to receive the raw response",
            ) from exc
        self.parameters = _basin_characteristics(delineation, basin_characteristics)

    def _populate(self, delineation: dict[str, Any]) -> None:
        """Extract watershed fields from ``delineation`` onto this instance."""
        try:
            wsresp = delineation["bcrequest"]["wsresp"]
            features = {
                item["name"]: item["feature"]
                for group in wsresp["featurecollection"]
                for item in group
            }
            self.watershed_point = features["globalwatershedpoint"]
            self.watershed_polygon = features["globalwatershed"]
        except (KeyError, TypeError) as exc:
            raise ValueError(
                "streamstats_json is not an SS-Delineate response: it has no "
                "bcrequest.wsresp.featurecollection with the globalwatershedpoint "
                "and globalwatershed features. Pass the JSON body of "
                "get_watershed(..., format='geojson')."
            ) from exc
        self.parameters = []
        self._workspaceID = wsresp.get("workspace_id", "")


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
