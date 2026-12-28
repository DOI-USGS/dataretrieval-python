"""Retrieve hydrologic network features from the Network Linked Data Index (NLDI).

The getters below navigate the hydrologic network from an origin (a feature
source and id, a ``comid``, or a lat/long point) and return flowlines, basins,
or registered features as a ``geopandas.GeoDataFrame``, or as raw JSON when
``as_json=True``. This module requires geopandas.

See https://api.water.usgs.gov/nldi/linked-data for the API reference.
"""

from __future__ import annotations

from dataclasses import dataclass
from json import JSONDecodeError
from typing import Any, ClassVar, Literal, cast

from dataretrieval import configuration as _configuration
from dataretrieval._querying import _query_with_retry
from dataretrieval._validation import (
    reject_together,
    render_options,
    require_argument,
    require_exactly_one,
    require_one_of,
    require_together,
)
from dataretrieval.configuration import (
    BaseConfiguration,
    _Redirectable,
    _register,
    _Retrying,
)

__all__ = [
    "NldiConfiguration",
    "get_flowlines",
    "get_basin",
    "get_features",
    "get_features_by_data_source",
    "search",
]


try:
    import geopandas as gpd
except ImportError as err:
    raise ImportError(
        "The NLDI module requires geopandas, which is not installed. "
        "Install it with `pip install 'dataretrieval[nldi]'` "
        "(quoted, so the shell does not glob the brackets)."
    ) from err

NLDI_API_BASE_URL = "https://api.water.usgs.gov/nldi/linked-data"
_AVAILABLE_DATA_SOURCES = None
_CRS = "EPSG:4326"
_VALID_NAVIGATION_MODES = ("UM", "DM", "UT", "DD")
#: Kilometers navigated by ``get_features`` and ``search`` when ``distance`` is
#: omitted. Their signatures default to ``None``, so that a ``distance`` the
#: query cannot use can be rejected.
_DEFAULT_DISTANCE = 50
#: Built from the tuple above, so a mode added there cannot go unmentioned.
_NAVIGATION_MODES_HINT = f"Pass one of {render_options(_VALID_NAVIGATION_MODES)}."
#: Shared by the conflict check and the nothing-supplied check, so both
#: offer the same remedy.
_ORIGIN_HINT = (
    "Navigate from a comid, e.g. comid=13294314, or from a "
    "feature_source/feature_id pair -- not both"
)
_ORIGIN_REMEDY = f"{_ORIGIN_HINT}."
_ORIGIN_REMEDY_NEITHER = f"{_ORIGIN_HINT}, and not neither."


def _api_base() -> str:
    """The NLDI base this call targets: a block's redirect, or the service's.

    Every URL below is built from this, so a ``NldiConfiguration(base_url=...)``
    applies to every navigation, basin, and catalog request alike (ADR 0011).
    """
    return _configuration.base_url(adapter="nldi", default=NLDI_API_BASE_URL)


def _query_nldi(
    url: str,
    query_params: dict[str, str],
) -> dict[str, Any] | list[Any]:
    # A helper function to query the NLDI API. ``query()`` already raises a typed
    # ``DataRetrievalError`` for any HTTP error response, so a returned response is a
    # success that only needs parsing.
    response = _query_with_retry(url, payload=query_params, adapter="nldi")
    response_data: dict[str, Any] | list[Any] = {}
    try:
        response_data = response.json()
    except JSONDecodeError:
        # even with a 200 status code, the response sometimes does not return JSON
        # data which causes a JSONDecodeError
        pass
    return response_data


def _features_to_gdf(feature_collection: dict[str, Any]) -> gpd.GeoDataFrame:
    """Build a GeoDataFrame from an NLDI FeatureCollection, accepting an empty
    collection.

    NLDI can validly return no features (e.g. a feature with nothing upstream), and
    :func:`_query_nldi` returns ``{}`` when a 200 response has no JSON body.
    ``GeoDataFrame.from_features`` raises on both cases (there's no geometry column to
    attach the CRS to), so return an empty GeoDataFrame with ``_CRS`` set.
    """
    features = feature_collection.get("features") if feature_collection else None
    if not features:
        return gpd.GeoDataFrame(geometry=[], crs=_CRS)
    return gpd.GeoDataFrame.from_features(feature_collection, crs=_CRS)


def _query_features(
    url: str, query_params: dict[str, str], as_json: bool
) -> gpd.GeoDataFrame | dict[str, Any]:
    """Run an NLDI query and return the raw FeatureCollection or a GeoDataFrame."""
    feature_collection = cast("dict[str, Any]", _query_nldi(url, query_params))
    return feature_collection if as_json else _features_to_gdf(feature_collection)


def get_flowlines(
    navigation_mode: str,
    distance: int = 5,
    feature_source: str | None = None,
    feature_id: str | None = None,
    comid: int | None = None,
    stop_comid: int | None = None,
    trim_start: bool = False,
    as_json: bool = False,
) -> gpd.GeoDataFrame | dict[str, Any]:
    """Get the flowlines for a navigation, either by comid or by feature source.

    Flowlines are returned in WGS84 lat/long coordinates as a GeoDataFrame
    containing a polyline geometry.

    Parameters
    ----------
    navigation_mode: string, navigation mode, allowed values are 'UM', 'DM', 'UT', 'DD'
    distance: int, distance in kilometers, default is 5
    feature_source: string, optional, name of the feature source,
                    required if comid is not provided
    feature_id: string, optional, identifier of the feature,
                required if comid is not provided
    comid: integer, optional, comid, required if feature source is not provided
    stop_comid: integer, optional, stop comid
    trim_start: bool, trim start, default is False
    as_json: bool, optional, return flowlines as JSON if set to True,
             otherwise return as GeoDataFrame, default is False

    Returns
    -------
    gdf: GeoDataFrame or dict
        GeoDataFrame/dict of flowlines

    Examples
    --------
    .. doctest::

        >>> # Get flowlines for a feature source: WQP and
        >>> # feature id: USGS-01031500 in the upstream main
        >>> gdf = dataretrieval.nldi.get_flowlines(
        ...     feature_source="WQP",
        ...     feature_id="USGS-01031500",
        ...     navigation_mode="UM",
        ... )
        >>> # Get flowlines for comid: 13294314 in the upstream main
        >>> gdf = dataretrieval.nldi.get_flowlines(
        ...     comid=13294314, navigation_mode="UM"
        ... )
    """
    navigation_mode = _validate_navigation_mode(navigation_mode)
    _validate_feature_source_comid(feature_source, feature_id, comid)
    if feature_source is not None:
        _validate_data_source(feature_source, name="feature source")
    url, query_params = _navigation_request(
        feature_source=feature_source,
        feature_id=feature_id,
        comid=comid,
        navigation_mode=navigation_mode,
        distance=distance,
        tail="flowlines",
    )
    query_params["trimStart"] = str(trim_start).lower()
    if stop_comid is not None:
        query_params["stopComid"] = str(stop_comid)

    return _query_features(url, query_params, as_json)


def get_basin(
    feature_source: str,
    feature_id: str,
    simplified: bool = True,
    split_catchment: bool = False,
    as_json: bool = False,
) -> gpd.GeoDataFrame | dict[str, Any]:
    """Get the aggregated basin for the specified feature.

    The basin is returned in WGS84 lat/lon as a GeoDataFrame or as JSON,
    containing a polygon geometry.

    Parameters
    ----------
    feature_source: string, name of the feature source
    feature_id: string, identifier of the feature
    simplified: bool, simplified, default is True
    split_catchment: bool, split catchment, default is False
    as_json: bool, return basin as JSON if set to True, otherwise return
             as GeoDataFrame, default is False

    Returns
    -------
    gdf: GeoDataFrame or dict
        GeoDataFrame/dict of basin

    Examples
    --------
    .. doctest::

        >>> # Get basin for a feature source: WQP and feature id: USGS-01031500
        >>> gdf = dataretrieval.nldi.get_basin(
        ...     feature_source="WQP", feature_id="USGS-01031500"
        ... )
    """
    # validate the feature source
    _validate_data_source(feature_source, name="feature source")
    require_argument(
        "feature_id",
        feature_id or None,
        context=f"to identify the {feature_source} feature the basin drains to",
        remedy=("Pass the id in its source's format, e.g. feature_id='USGS-01031500'."),
    )

    url = f"{_api_base()}/{feature_source}/{feature_id}/basin"
    simplified_str = str(simplified).lower()
    split_catchment_str = str(split_catchment).lower()
    query_params = {
        "simplified": simplified_str,
        "splitCatchment": split_catchment_str,
    }
    return _query_features(url, query_params, as_json)


def get_features(
    data_source: str | None = None,
    navigation_mode: str | None = None,
    distance: int | None = None,
    feature_source: str | None = None,
    feature_id: str | None = None,
    comid: int | None = None,
    lat: float | None = None,
    long: float | None = None,
    stop_comid: int | None = None,
    as_json: bool = False,
) -> gpd.GeoDataFrame | dict[str, Any]:
    """Get the features along a navigation, one feature, or the flowline at a point.

    Features are returned as a GeoDataFrame of point geometries in WGS84
    lat/long coordinates. With ``lat`` and ``long``, the GeoDataFrame has the
    flowline at that point instead, whose geometry is a LineString. To navigate
    from the point, get that flowline first, then call this function again with the
    flowline's ``comid`` as the origin.

    Parameters
    ----------
    feature_source: string, optional, name of the feature source,
                    required if comid is not provided
    feature_id: string, optional, identifier of the feature,
                required if comid is not provided
    navigation_mode: string, navigation mode, allowed values are 'UM', 'DM', 'UT', 'DD'
    data_source: string, data source
    distance: int, optional, distance in kilometers, default is 50, only with a
              navigation_mode
    comid: integer, optional, comid, required if feature source is not provided
    lat: float, optional, latitude, if provided, long is also required, and no
         other argument but as_json can be given
    long: float, optional, longitude, if provided, lat is also required
    stop_comid: integer, optional, stop comid
    as_json: bool, optional, return features as JSON if set to True,
             otherwise return as GeoDataFrame, default is False

    Returns
    -------
    gdf: GeoDataFrame or dict
        GeoDataFrame/dict of features

    Examples
    --------
    .. doctest::

        >>> # Get registered features for a feature source: WQP,
        >>> # feature id: USGS-01031500
        >>> gdf = dataretrieval.nldi.get_features(
        ...     feature_source="WQP", feature_id="USGS-01031500"
        ... )
        >>> # Get features for a feature source: WQP, feature id: USGS-01031500,
        >>> # and data source: nwissite in the upstream main
        >>> gdf = dataretrieval.nldi.get_features(
        ...     feature_source="WQP",
        ...     feature_id="USGS-01031500",
        ...     navigation_mode="UM",
        ...     data_source="nwissite",
        ...     distance=50,
        ... )
        >>> # Get features for a comid: 13294314, and data source: nwissite
        >>> # in the upstream main
        >>> gdf = dataretrieval.nldi.get_features(
        ...     comid=13294314,
        ...     navigation_mode="UM",
        ...     data_source="nwissite",
        ...     distance=50,
        ... )
        >>> # Get the flowline at a latitude: 43.073051 and longitude: -89.401230
        >>> gdf = dataretrieval.nldi.get_features(lat=43.073051, long=-89.401230)
    """

    url, query_params = _get_features_request(
        data_source=data_source,
        navigation_mode=navigation_mode,
        distance=distance,
        feature_source=feature_source,
        feature_id=feature_id,
        comid=comid,
        lat=lat,
        long=long,
        stop_comid=stop_comid,
    )

    return _query_features(url, query_params, as_json)


def _navigation_request(
    *,
    feature_source: str | None,
    feature_id: str | None,
    comid: int | None,
    navigation_mode: str,
    distance: int,
    tail: str,
) -> tuple[str, dict[str, str]]:
    """URL and query params for an NLDI navigation from a validated origin.

    The only definition of the navigation path grammar (``{origin}/navigation/
    {mode}/{tail}``) and its ``distance`` parameter. Callers add the
    parameters specific to their endpoint (``trimStart``, ``stopComid``)
    afterwards, so the query string keeps its documented parameter order.
    """
    origin = f"{feature_source}/{feature_id}" if feature_source else f"comid/{comid}"
    url = f"{_api_base()}/{origin}/navigation/{navigation_mode}/{tail}"
    return url, {"distance": str(distance)}


def _get_features_request(
    *,
    data_source: str | None,
    navigation_mode: str | None,
    distance: int | None,
    feature_source: str | None,
    feature_id: str | None,
    comid: int | None,
    lat: float | None,
    long: float | None,
    stop_comid: int | None,
) -> tuple[str, dict[str, str]]:
    """Validate a feature origin and build its NLDI request parameters."""
    require_together(
        {"lat": lat, "long": long},
        context="to name a point",
        remedy="Pass both, e.g. lat=43.087, long=-89.509.",
    )

    if lat is not None:
        # The service ignores every other argument beside a point, and the caller
        # would receive one flowline in place of the features asked for.
        reject_together(
            {
                "lat/long": lat,
                "comid": comid,
                "feature_source": feature_source,
                "feature_id": feature_id,
                "data_source": data_source,
                "navigation_mode": navigation_mode,
                "distance": distance,
            },
            context="a point returns only the flowline there",
            remedy=(
                "Pass lat and long alone to get that flowline. To navigate, pass "
                "a comid, such as that flowline's, or a feature_source/feature_id "
                "pair in place of lat and long."
            ),
        )
        return f"{_api_base()}/comid/position", {"coords": f"POINT({long} {lat})"}

    if comid is not None or data_source is not None or distance is not None:
        require_argument(
            "navigation_mode",
            navigation_mode,
            context="when comid, data_source or distance is given",
            remedy=(
                f"{_NAVIGATION_MODES_HINT} A navigation also needs a data_source; "
                "for one feature, pass feature_source and feature_id alone."
            ),
        )

    _validate_feature_source_comid(feature_source, feature_id, comid)
    if data_source is not None:
        _validate_data_source(data_source)
    if feature_source is not None:
        _validate_data_source(feature_source, name="feature source")

    if navigation_mode is None:
        return f"{_api_base()}/{feature_source}/{feature_id}", {}

    # Before the data_source check below: a caller who mistyped the mode should
    # be told about the mode first.
    navigation_mode = _validate_navigation_mode(navigation_mode)
    # The navigation's tail is the data source, so a missing one is written as
    # "None" into the path and the service returns 200 with zero features.
    data_source = require_argument(
        "data_source",
        data_source,
        context=(
            "when navigation_mode is given -- it names which features to "
            "return along the navigation"
        ),
        remedy=(
            "Pass the source of the features, e.g. data_source='nwissite'. "
            "For the flowlines themselves call get_flowlines() instead."
        ),
    )
    url, query_params = _navigation_request(
        feature_source=feature_source,
        feature_id=feature_id,
        comid=comid,
        navigation_mode=navigation_mode,
        distance=_DEFAULT_DISTANCE if distance is None else distance,
        tail=data_source,
    )
    if stop_comid is not None:
        query_params["stopComid"] = str(stop_comid)
    return url, query_params


# TODO: This function can cause a timeout error for some data sources;
#  maybe we shouldn't provide this function?
def get_features_by_data_source(data_source: str) -> gpd.GeoDataFrame:
    """Get all features for the specified data source.

    Features are returned as a GeoDataFrame of point geometries in WGS84
    lat/long coordinates.

    Parameters
    ----------
    data_source: string, data source

    Returns
    -------
    gdf: GeoDataFrame
        GeoDataFrame of features

    Examples
    --------
    .. doctest::

        >>> # "nwissite" returns every NWIS site nationwide, so this example is
        >>> # skipped in the doctest build to avoid the large download.
        >>> gdf = dataretrieval.nldi.get_features_by_data_source(  # doctest: +SKIP
        ...     data_source="nwissite"
        ... )
    """
    # validate the data source
    _validate_data_source(data_source)
    url = f"{_api_base()}/{data_source}"
    feature_collection = cast("dict[str, Any]", _query_nldi(url, {}))
    gdf = _features_to_gdf(feature_collection)
    return gdf


def _search_basin(feature_source: str | None, feature_id: str | None) -> dict[str, Any]:
    """Handle ``find='basin'`` for :func:`search`."""
    remedy = (
        "Pass both, e.g. feature_source='WQP', feature_id='USGS-01031500'; "
        "a basin has no other origin."
    )
    require_together(
        {"feature_source": feature_source, "feature_id": feature_id},
        context="for find='basin'",
        remedy=remedy,
    )
    feature_source = require_argument(
        "feature_source", feature_source, context="for find='basin'", remedy=remedy
    )
    # require_together above: feature_id is present iff feature_source is.
    return get_basin(
        feature_source=feature_source,
        feature_id=cast("str", feature_id),
        as_json=True,
    )


def _search_flowlines(
    *,
    navigation_mode: str | None,
    distance: int | None,
    feature_source: str | None,
    feature_id: str | None,
    comid: int | None,
) -> dict[str, Any]:
    """Handle ``find='flowlines'`` for :func:`search`."""
    navigation_mode = require_argument(
        "navigation_mode",
        navigation_mode,
        context="for find='flowlines'",
        remedy=_NAVIGATION_MODES_HINT,
    )
    return get_flowlines(
        navigation_mode=navigation_mode,
        distance=_DEFAULT_DISTANCE if distance is None else distance,
        feature_source=feature_source,
        feature_id=feature_id,
        comid=comid,
        as_json=True,
    )


def search(
    feature_source: str | None = None,
    feature_id: str | None = None,
    navigation_mode: str | None = None,
    data_source: str | None = None,
    find: Literal["basin", "flowlines", "features"] = "features",
    comid: int | None = None,
    lat: float | None = None,
    long: float | None = None,
    distance: int | None = None,
) -> dict[str, Any]:
    """Search NLDI for the specified feature and return the results as a dict.

    An argument that the search cannot use raises a ``ValueError``: a basin takes
    only ``feature_source`` and ``feature_id``, and flowlines take no
    ``data_source``.

    Parameters
    ----------
    feature_source: string, name of the feature source
    feature_id: string, identifier of the feature
    navigation_mode: string, optional, navigation mode,
                     allowed values are 'UM', 'DM', 'UT', 'DD'
    data_source: string, optional, data source
    find: string, search for 'basin', 'flowlines', or 'features', default is 'features'
    comid: int, optional, comid, default is None
    lat: float, optional, latitude, default is None. With lat and long, the result
         is the flowline at the point, and no other argument but find='features'
         can be given
    long: float, optional, longitude, default is None
    distance: int, optional, distance in kilometers, default is 50, only with a
              navigation_mode

    Returns
    -------
    dict: search results

    Examples
    --------
    .. doctest::

        >>> # Search for aggregated basin for feature source: WQP
        >>> # and feature id: USGS-01031500
        >>> search_results = dataretrieval.nldi.search(
        ...     feature_source="WQP", feature_id="USGS-01031500", find="basin"
        ... )
        >>> # Search for flowlines for feature source: WQP and
        >>> # feature id: USGS-01031500 in the upstream main
        >>> search_results = dataretrieval.nldi.search(
        ...     feature_source="WQP",
        ...     feature_id="USGS-01031500",
        ...     navigation_mode="UM",
        ...     find="flowlines",
        ... )
        >>> # Get registered features for a feature source: WQP,
        >>> # feature id: USGS-01031500
        >>> gdf = dataretrieval.nldi.get_features(
        ...     feature_source="WQP", feature_id="USGS-01031500"
        ... )
        >>> # Search for features for feature source: WQP, feature id: USGS-01031500,
        >>> # and data source: census2020-nhdpv2 in the upstream main
        >>> search_results = dataretrieval.nldi.search(
        ...     feature_source="WQP",
        ...     feature_id="USGS-01031500",
        ...     data_source="census2020-nhdpv2",
        ...     navigation_mode="UM",
        ...     find="features",
        ... )
        >>> # Search for features for comid: 13294314,
        >>> # and data source: census2020-nhdpv2 in the upstream main
        >>> search_results = dataretrieval.nldi.search(
        ...     comid=13294314,
        ...     data_source="census2020-nhdpv2",
        ...     navigation_mode="UM",
        ... )
        >>> # Search for flowlines for comid: 13294314 in the upstream main
        >>> search_results = dataretrieval.nldi.search(
        ...     comid=13294314, navigation_mode="UM", find="flowlines"
        ... )
        >>> # Search for the flowline at latitude: 43.073051 and longitude: -89.401230
        >>> search_results = dataretrieval.nldi.search(
        ...     lat=43.073051, long=-89.401230
        ... )

    """
    find = cast("Literal['basin', 'flowlines', 'features']", find.lower())
    require_one_of(find, ("basin", "flowlines", "features"), name="find")
    if (lat is not None or long is not None) and find != "features":
        raise ValueError(
            f"find={find!r} cannot be combined with lat/long -- a point "
            "returns only the flowline there. Pass find='features' with lat and long "
            "alone to get that flowline, or drop lat and long and pass the origin "
            f"{find} takes: feature_source and feature_id"
            f"{' or comid' if find == 'flowlines' else ''}."
        )
    if find == "basin":
        reject_together(
            {
                "find='basin'": find,
                "comid": comid,
                "navigation_mode": navigation_mode,
                "data_source": data_source,
                "distance": distance,
            },
            context="a basin is the whole area upstream of a feature",
            remedy=(
                "Pass feature_source and feature_id alone to return the basin. To "
                "navigate, pass a navigation_mode with find='flowlines', or with "
                "find='features' and a data_source."
            ),
        )
        return _search_basin(feature_source, feature_id)

    if find == "flowlines":
        reject_together(
            {"find='flowlines'": find, "data_source": data_source},
            context="flowlines are the river itself, not the features of a source",
            remedy=(
                "Drop data_source, or pass find='features' to get the features of "
                "that source along the river."
            ),
        )
        return _search_flowlines(
            navigation_mode=navigation_mode,
            distance=distance,
            feature_source=feature_source,
            feature_id=feature_id,
            comid=comid,
        )

    # find == 'features'
    return get_features(
        data_source=data_source,
        navigation_mode=navigation_mode,
        distance=distance,
        feature_source=feature_source,
        feature_id=feature_id,
        comid=comid,
        lat=lat,
        long=long,
        as_json=True,
    )


def _validate_data_source(data_source: str, *, name: str = "data source") -> None:
    # A helper function to validate user specified data source/feature source

    global _AVAILABLE_DATA_SOURCES

    # get the available data/feature sources, if not already cached
    if _AVAILABLE_DATA_SOURCES is None:
        url = f"{_api_base()}/"
        available_data_sources = _query_nldi(url, {})
        if not isinstance(available_data_sources, list) or not all(
            isinstance(ds, dict) and "source" in ds for ds in available_data_sources
        ):
            raise ValueError(
                "NLDI data-source catalog returned an unexpected shape; "
                "expected a list of {'source': ..., ...} objects, got: "
                f"{available_data_sources!r}. If you set "
                "NldiConfiguration(base_url=...), set it to the linked-data "
                "root, e.g. base_url='https://api.water.usgs.gov/nldi/"
                "linked-data'; otherwise the service returned an unexpected "
                "body -- retry later."
            )
        _AVAILABLE_DATA_SOURCES = [ds["source"] for ds in available_data_sources]

    require_one_of(data_source, _AVAILABLE_DATA_SOURCES, name=name)


def _validate_navigation_mode(navigation_mode: str | None) -> str:
    navigation_mode = require_argument(
        "navigation_mode",
        navigation_mode,
        remedy=_NAVIGATION_MODES_HINT,
    )
    normalized = navigation_mode.upper()
    require_one_of(normalized, _VALID_NAVIGATION_MODES, name="navigation_mode")
    return normalized


def _validate_feature_source_comid(
    feature_source: str | None, feature_id: str | None, comid: int | None
) -> None:
    if comid is not None:
        # Half a feature pair with a comid is a conflict, not a missing argument,
        # because advising the caller to complete the pair would only raise the
        # conflict next.
        reject_together(
            {
                "comid": comid,
                "feature_source": feature_source,
                "feature_id": feature_id,
            },
            context="they name different origins",
            remedy=_ORIGIN_REMEDY,
        )
    require_together(
        {"feature_source": feature_source, "feature_id": feature_id},
        context="to name one feature between them",
        remedy=("Pass both, e.g. feature_source='WQP', feature_id='USGS-01031500'."),
    )
    require_exactly_one(
        {"comid": comid, "feature_source": feature_source},
        context="as the origin to navigate from",
        remedy=_ORIGIN_REMEDY_NEITHER,
    )


@dataclass(frozen=True)
class NldiConfiguration(_Redirectable, _Retrying, BaseConfiguration):
    """Settings for NLDI calls alone.

    No fan-out settings: an NLDI query is served by a single request.

    This adapter is imported on demand for the geopandas extra, so this
    class registers itself later than the rest, which is why
    the adapter roster is :data:`~dataretrieval.configuration.ADAPTERS`
    rather than being derived from what has been imported.

    Declared here, in the module that reads it (ADR 0011).

    Parameters
    ----------
    retries : int, optional
        Retries attempted after a transient failure; ``0`` disables retrying.
    stall_timeout : float, optional
        Seconds a call may go without receiving any data before retrying
        stops.
    base_url : str, optional
        Linked-data base to send NLDI requests to, replacing
        ``NLDI_API_BASE_URL``. Every navigation, basin
        and catalog request is built on it. Code only: the file and the
        environment reject it.
    """

    adapter: ClassVar[str] = "nldi"


_register(NldiConfiguration)
