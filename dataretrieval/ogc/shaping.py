"""Response shaping: GeoJSON features to DataFrame, and result finalization.

Turns paginated OGC feature responses into pandas/geopandas frames and applies
the getters' result-shaping contract — snake_case column names, dtype coercion
per the API dialect, the wire ``id`` rename + column ordering, row sort,
``max_rows`` truncation, and wrapping as ``BaseMetadata``. These are output
conventions, with their own reason to change independent of the request and
pagination code in :mod:`dataretrieval.ogc.engine`.
"""

from __future__ import annotations

import logging
import math
import re
import warnings
from typing import Any

import httpx
import pandas as pd
from pandas.api.types import infer_dtype

from dataretrieval._response_metadata import BaseMetadata
from dataretrieval.ogc.policy import DEFAULT_DIALECT, OgcDialect

try:
    import geopandas as gpd

    GEOPANDAS = True
except ImportError:
    GEOPANDAS = False

logger = logging.getLogger(__name__)

# Water Data OGC coordinates are published in WGS84, so attach that CRS where the
# GeoDataFrame is built (otherwise the result is CRS-naive and ``to_crs`` /
# spatial joins fail). Matches the constant in ``nldi`` (EPSG:4326).
_CRS = "EPSG:4326"

# What ``infer_dtype`` reports for an object column that cannot hide a dict.
# Named this way round so an unfamiliar label falls through to the scan.
_FLAT_DTYPES = frozenset({"string", "empty"})

# Whether geopandas is present is a static, environment-level fact, so warn
# once here at import time rather than per query/chunk.
if not GEOPANDAS:
    logger.warning(
        "Geopandas not installed. Geometries will be flattened into pandas DataFrames."
    )


def _empty_feature_frame(
    geopd: bool,
    columns: list[str] | None = None,
    *,
    include_geometry: bool = True,
) -> pd.DataFrame:
    """Construct an empty feature frame for one request's geometry mode.

    ``geopd`` and ``include_geometry`` are selected once before pagination and
    reused for every page and the final all-empty result. This keeps empty and
    non-empty pages in the same frame type, so ordinary ``pd.concat`` is
    sufficient. ``columns`` is supplied only when finalization has fetched the
    collection schema; page-level empty frames intentionally have no schema columns.
    """
    result_columns = list(columns or [])
    if not include_geometry:
        result_columns = [name for name in result_columns if name != "geometry"]
    elif "geometry" not in result_columns:
        result_columns.append("geometry")

    data = {name: pd.Series(dtype=object) for name in result_columns}
    if geopd:
        data["geometry"] = gpd.GeoSeries([], crs=_CRS)
        return gpd.GeoDataFrame(
            data, columns=result_columns, geometry="geometry", crs=_CRS
        )
    return pd.DataFrame(data, columns=result_columns)


def _attach_coordinates(df: pd.DataFrame, features: list[dict[str, Any]]) -> None:
    """Attach a ``geometry`` column of raw coordinate lists (in place) when any feature
    includes geometry. Shared by the non-geopandas GeoJSON feature-frame builders.
    """
    geoms = [(f.get("geometry") or {}).get("coordinates") for f in features]
    if any(g is not None for g in geoms):
        df["geometry"] = geoms


def _geo_feature_frame(features: list[dict[str, Any]]) -> pd.DataFrame:
    """Build a ``GeoDataFrame`` from GeoJSON features, accepting a missing
    ``geometry`` key.

    ``GeoDataFrame.from_features`` indexes ``feature["geometry"]`` directly, so
    collections that omit it (NGWMN observation collections, Water Data
    statistics features) would raise ``KeyError``. Default the key to ``None``
    for only those features, so features that already include geometry (the
    common sites case) are passed through without a per-feature dict copy.
    The one place this upstream-schema workaround is applied.
    """
    return gpd.GeoDataFrame.from_features(
        [f if "geometry" in f else {**f, "geometry": None} for f in features],
        crs=_CRS,
    )


def _properties_of(features: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Each feature's ``properties`` object, ``{}`` where it is null or absent."""
    return [feature.get("properties") or {} for feature in features]


def _properties_frame(features: list[dict[str, Any]]) -> pd.DataFrame:
    """Build plain-frame properties, flattening nested dicts with underscores."""
    properties = _properties_of(features)
    frame = pd.DataFrame(properties)
    if any(_holds_nested_value(column) for _, column in frame.items()):
        return pd.json_normalize(properties, sep="_")
    return frame


def _holds_nested_value(column: pd.Series) -> bool:
    """Whether a built column carries a raw dict that needs flattening."""
    if column.dtype != object:
        return False
    values = column.to_numpy()
    if infer_dtype(values, skipna=True) in _FLAT_DTYPES:
        return False
    return any(isinstance(value, dict) for value in values)


def _plain_feature_frame(
    features: list[dict[str, Any]], *, include_geometry: bool
) -> pd.DataFrame:
    """Build a plain DataFrame from GeoJSON features."""
    df = _properties_frame(features)
    df["id"] = [feature.get("id") for feature in features]
    if include_geometry:
        _attach_coordinates(df, features)
    return df


def _point_geometries(features: list[dict[str, Any]]) -> Any:
    """Build the geometry array for an all-2D-point page in one vectorized
    :func:`geopandas.points_from_xy` call.

    Returns ``None`` when any feature carries a non-point or malformed
    geometry, so the caller falls back to :func:`_geo_feature_frame`. A
    feature with no geometry stays ``None``, matching that fallback. Two
    flat x/y lists rather than coordinate pairs: the paired form is slower.
    """
    xs: list[Any] = []
    ys: list[Any] = []
    missing: list[int] = []
    for index, feature in enumerate(features):
        geometry = feature.get("geometry") or {}
        if not geometry:
            missing.append(index)
            xs.append(math.nan)
            ys.append(math.nan)
            continue
        xy: Any = geometry.get("coordinates")
        if geometry.get("type") != "Point" or not _is_pair(xy):
            return None
        xs.append(xy[0])
        ys.append(xy[1])
    if len(missing) == len(features):
        return gpd.array.from_shapely([None] * len(features))
    try:
        points = gpd.points_from_xy(xs, ys)
    except (TypeError, ValueError):
        return None
    points[missing] = None
    return points


def _is_pair(value: Any) -> bool:
    """Whether ``value`` is a two-element coordinate sequence without nulls."""
    return (
        isinstance(value, (list, tuple))
        and len(value) == 2
        and value[0] is not None
        and value[1] is not None
    )


def _point_feature_frame(features: list[dict[str, Any]]) -> pd.DataFrame | None:
    """Fast-path GeoDataFrame for an all-2D-point page, or ``None`` to fall
    back to :func:`_geo_feature_frame`.

    Keeps nested properties as raw dicts, matching ``from_features``.
    Declines pages with a ``geometry`` property to preserve the fallback's
    collision handling.
    """
    points = _point_geometries(features)
    if points is None:
        return None
    frame = pd.DataFrame(_properties_of(features))
    if "geometry" in frame.columns:
        return None
    return gpd.GeoDataFrame(frame, geometry=points, crs=_CRS, copy=False)


def _spatial_feature_frame(features: list[dict[str, Any]]) -> pd.DataFrame:
    """Build a GeoDataFrame from GeoJSON features with ``id`` first."""
    df = _point_feature_frame(features)
    if df is None:
        df = _geo_feature_frame(features)
    df["id"] = [f.get("id") for f in features]
    # Pin both names: the fast path appends ``geometry`` last and
    # ``from_features`` emits it first, so only naming them keeps the two
    # paths' column order identical across a chunked concat.
    ordered = ["id", "geometry"]
    return df[ordered + [col for col in df.columns if col not in ordered]]


def _get_resp_data(
    resp: httpx.Response,
    geopd: bool,
    *,
    include_geometry: bool = True,
    body: dict[str, Any] | None = None,
) -> pd.DataFrame:
    """
    Extracts and normalizes data from an HTTP response containing GeoJSON features.

    Parameters
    ----------
    resp : httpx.Response
        The HTTP response object expected to contain a JSON body
        with a "features" key.
    geopd : bool
        Whether this request's result contract uses an active GeoDataFrame.
        Selected once before pagination rather than inferred from page content.
    include_geometry : bool, optional
        Whether plain-DataFrame results retain raw coordinate lists. False for
        nonspatial collections and ``skip_geometry=True`` requests.
    body : dict, optional
        Pre-parsed JSON body for ``resp``. When provided, skips the
        ``resp.json()`` call — useful when the caller has already
        decoded the body for its own use (avoids a second parse pass).

    Returns
    -------
    gpd.GeoDataFrame or pd.DataFrame
        A ``GeoDataFrame`` when ``geopd`` is True; otherwise a plain ``DataFrame``
        holding the feature properties plus an ``id`` column (always present, possibly
        all-None) and a ``geometry`` column (coordinates list) when at least one feature
        includes geometry. Returns an empty ``DataFrame`` when no features are returned.

    Notes
    -----
    The non-geopandas branch normalizes each feature's ``properties`` object,
    flattening nested dictionaries with an underscore separator, then adds the
    top-level ``id`` and a ``geometry`` column containing the coordinates. The
    ``id`` column is always added so the downstream collection-specific rename
    works even when all IDs are missing; ``geometry`` is added only when
    coordinates are present. Feature-level envelope fields are deliberately
    excluded.
    """
    if body is None:
        body = resp.json()
    # Key the empty-result short-circuit off ``features`` rather than
    # ``numberReturned``: the main Water Data API reports ``numberReturned``,
    # but the NGWMN OGC API omits it, so relying on it would discard pages that
    # contain features. An absent/empty ``features`` is also the
    # shape a schema change produces (a 200 with no features) — treat it as empty rather
    # than raise a ``KeyError`` downstream, which ``_paginate`` would
    # classify as a transient transport error. The request-level mode gives
    # this page the same frame type as every non-empty page in the walk.
    features = body.get("features") or []
    if not features:
        return _empty_feature_frame(geopd, include_geometry=include_geometry)

    if not geopd:
        return _plain_feature_frame(features, include_geometry=include_geometry)

    return _spatial_feature_frame(features)


def _deal_with_empty(
    return_list: pd.DataFrame,
    properties: list[str] | None,
    collection: str,
    *,
    base_url: str,
    geopd: bool,
    include_geometry: bool,
) -> pd.DataFrame:
    """Apply the collection schema when an entire result is empty.

    Page-level empty frames already have the request's frame type. The complete
    column list is available only from explicit ``properties`` or the
    collection schema, so construct the fully shaped empty frame once here rather
    than fetching schema during pagination.
    """
    if not return_list.empty:
        return return_list

    if not properties or all(pd.isna(properties)):
        from dataretrieval.ogc.schema import _check_ogc_requests

        schema, _ = _check_ogc_requests(
            endpoint=collection, req_type="schema", base_url=base_url
        )
        properties = list(schema.get("properties", {}).keys())

    return _empty_feature_frame(
        geopd,
        properties,
        include_geometry=include_geometry,
    )


def _arrange_cols(
    df: pd.DataFrame,
    properties: list[str] | None,
    output_id: str,
    extra_id_cols: frozenset[str] | set[str] = frozenset(),
) -> pd.DataFrame:
    """
    Rearranges and renames DataFrame columns per ``properties`` and the output id.

    Parameters
    ----------
    df : pd.DataFrame
        The input DataFrame whose columns are to be rearranged or renamed.
    properties : Optional[List[str]]
        A list of column names to possibly rename. If None or contains
        only NaN, the function renames 'id' to output_id.
    output_id : str
        The name to which the 'id' column should be renamed if applicable.
    extra_id_cols : set or frozenset, optional
        Synthetic id columns that have no meaning to the user to move to the end of the
        result frame when the wire ``id`` is returned (i.e. ``properties`` was
        not specified). Defaults to an empty set (no reordering).

    Returns
    -------
    pd.DataFrame or gpd.GeoDataFrame
        The DataFrame with columns rearranged and/or renamed according
        to the specified properties and output_id.
    """

    # Rename id column to output_id
    df = df.rename(columns={"id": output_id})

    # --- No explicit properties: move extra-id cols with no user meaning to the end ---
    if not properties or all(pd.isna(properties)):
        extra_id_col = set(df.columns).intersection(extra_id_cols)
        if extra_id_col:
            id_col_order = [
                col for col in df.columns if col not in extra_id_col
            ] + list(extra_id_col)
            df = df.loc[:, id_col_order]
        return df

    # --- Explicit properties: select and reorder columns per the list ---
    # Do not alias the caller's list; it is mutated below.
    local_properties = list(properties)
    if "geometry" in df.columns and "geometry" not in local_properties:
        local_properties.append("geometry")
    # 'id' is a valid collection column, but expose it under the
    # collection-specific output_id name instead.
    if "id" in local_properties:
        local_properties[local_properties.index("id")] = output_id
    return df.loc[:, [col for col in local_properties if col in df.columns]]


def _type_cols(df: pd.DataFrame, dialect: OgcDialect) -> pd.DataFrame:
    """
    Casts columns into appropriate types per the API ``dialect``.

    Parameters
    ----------
    df : pd.DataFrame
        The input DataFrame.
    dialect : OgcDialect
        Supplies ``time_cols`` / ``numerical_cols`` — which columns to
        coerce to datetime/numeric. The engine itself holds no API-specific column list.

    Returns
    -------
    pd.DataFrame
        The DataFrame with columns cast to appropriate types.

    Notes
    -----
    Numeric columns are always ``float64``. ``pd.to_numeric`` alone infers
    ``int64`` when every value happens to be whole, so the same column would
    change dtype between calls (issue #428). The columns are measurements, and
    ``float64`` also holds the ``NaN`` that marks a missing value.

    A value that cannot be parsed is still set to ``NaN``/``NaT``, so one bad
    value does not fail a whole download, but a warning names the column and
    the count, so a parse failure is distinguishable from a missing value.
    """
    cols = set(df.columns)
    for col in sorted(cols.intersection(dialect.time_cols)):
        parsed = pd.to_datetime(df[col], errors="coerce")
        _warn_unparsed(df[col], parsed, col, "datetimes")
        df[col] = parsed

    for col in sorted(cols.intersection(dialect.numerical_cols)):
        parsed = pd.to_numeric(df[col], errors="coerce").astype("float64")
        _warn_unparsed(df[col], parsed, col, "numbers")
        df[col] = parsed

    return df


def _warn_unparsed(raw: pd.Series, parsed: pd.Series, col: str, kind: str) -> None:
    """Warn when coercion turned values that were present into ``NaN``/``NaT``.

    A value counts as present when it is neither null nor an empty string, so
    missing values reported either way do not trigger the warning.
    """
    if not parsed.isna().any():
        return
    lost = int((parsed.isna() & raw.notna() & (raw != "")).sum())
    if lost:
        values = "1 value" if lost == 1 else f"{lost} values"
        warnings.warn(
            f"{values} in column {col!r} could not be parsed as {kind} and "
            "were set to missing. To inspect the raw values, repeat the call "
            "with convert_type=False.",
            UserWarning,
            stacklevel=2,
        )


def _sort_rows(df: pd.DataFrame, dialect: OgcDialect) -> pd.DataFrame:
    """
    Sorts rows by the API ``dialect``'s ``sort_cols`` (in priority order).

    Sorting is applied only when the primary (first) sort column is
    present; any later sort columns also present become secondary keys.
    This matches the historical Water Data behavior (sort by ``time``,
    then ``monitoring_location_id``) while letting other APIs sort by
    their own columns (e.g. NGWMN's ``sample_time``).

    Parameters
    ----------
    df : pd.DataFrame
        The input DataFrame.
    dialect : OgcDialect
        Supplies ``sort_cols``.

    Returns
    -------
    pd.DataFrame
        The DataFrame with rows ordered per the dialect.
    """
    if not dialect.sort_cols or dialect.sort_cols[0] not in df.columns:
        return df
    present = [c for c in dialect.sort_cols if c in df.columns]
    return df.sort_values(by=present, ignore_index=True)


# Matches a lowercase letter or digit immediately followed by an uppercase
# letter — the camelCase/PascalCase word boundary where a ``_`` is inserted.
# A letter/digit boundary is intentionally not split (so ``navd88`` is unchanged).
_CAMEL_BOUNDARY_RE = re.compile(r"([a-z0-9])([A-Z])")


def _to_snake_case(name: str) -> str:
    """Convert a camelCase/PascalCase column name to snake_case.

    Inserts an underscore only at a lowercase-or-digit followed by an
    uppercase boundary, then lowercases the whole string. Names that are
    already snake_case or all-lowercase are returned unchanged; runs of
    capitals (e.g. ``someXMLField``) are handled best-effort.

    Examples
    --------
    >>> _to_snake_case("waterLevelObs")
    'water_level_obs'
    >>> _to_snake_case("monitoring_location_id")
    'monitoring_location_id'
    >>> _to_snake_case("navd88")
    'navd88'
    """
    return _CAMEL_BOUNDARY_RE.sub(r"\1_\2", name).lower()


def _finalize_ogc(
    frame: pd.DataFrame,
    response: httpx.Response,
    *,
    properties: list[str] | None,
    output_id: str,
    convert_type: bool,
    collection: str,
    geopd: bool,
    include_geometry: bool,
    max_rows: int | None = None,
    extra_id_cols: frozenset[str] | set[str] = frozenset(),
    dialect: OgcDialect | None = None,
    base_url: str,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Shape a combined OGC result into the user-facing ``(df, md)``.

    The one place the OGC getters' results are shaped: empty results
    normalized, column names normalized to snake_case, types coerced (when
    ``convert_type``), the wire ``id`` renamed and columns ordered, rows
    sorted, optionally truncated to ``max_rows``, and the response wrapped
    as :class:`~dataretrieval.utils.BaseMetadata`.

    Injected into the chunker as its ``finalize`` hook (see
    :data:`~dataretrieval.ogc.chunking._Finalize`); ADR 0008 makes that hook
    part of the fan-out contract.

    ``max_rows`` is applied here (after dedup/sort, on the *combined* frame)
    rather than only per-chunk, so a chunked call's total is bounded
    to exactly ``max_rows`` and a resumed call applies the cap too. The
    per-page ``row_cap`` bound in the engine is only an early-stop download
    bound. ``base_url`` is required and captured with the finalizer so resumed
    calls query the same API's schema when their combined result is empty.
    """
    if dialect is None:
        dialect = DEFAULT_DIALECT
    frame = _deal_with_empty(
        frame,
        properties,
        collection,
        base_url=base_url,
        geopd=geopd,
        include_geometry=include_geometry,
    )
    # Normalize to PEP-8 snake_case column names first, so the dialect's
    # ``time_cols``/``numerical_cols``/``sort_cols`` (all snake_case) match
    # regardless of whether the API returns snake_case (Water Data, where
    # this is a no-op) or camelCase (a sibling OGC API). Doing it before
    # type coercion is what makes ``convert_type`` apply to a camelCase field.
    renames = {
        col: snake
        for col in frame.columns
        if isinstance(col, str) and (snake := _to_snake_case(col)) != col
    }
    if renames:
        frame = frame.rename(columns=renames)
    if convert_type:
        frame = _type_cols(frame, dialect)
    frame = _arrange_cols(frame, properties, output_id, extra_id_cols)
    frame = _sort_rows(frame, dialect)
    if max_rows is not None:
        frame = frame.head(max_rows)
    return frame, BaseMetadata(response)
