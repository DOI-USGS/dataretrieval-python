"""Water Data API layer over the generic OGC facade.

This module is the Water-Data-specific adapter: it supplies the
collection-to-id map, the CQL2/date-only dialect, and a
thin ``get_ogc_data`` wrapper that injects the Water Data defaults. The
statistics path is in its own :mod:`dataretrieval.waterdata.stats`
module.

OGC protocol code (request construction, pagination, response shaping, the
chunked ``get_ogc_data`` entry point) is in :mod:`dataretrieval.ogc`
and its implementation submodules. This adapter consumes the public facade
for dialects, argument normalization, and retrieval; it is not a re-export
layer for OGC helpers (ADR 0003).
"""

from __future__ import annotations

import functools
import json
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, TypeVar

import pandas as pd

from dataretrieval._deprecation import warn_deprecated
from dataretrieval.codes.states import apply_state
from dataretrieval.credentials import refuse_credential_keywords
from dataretrieval.ogc import OgcDialect, prepare_request_args
from dataretrieval.ogc import get_ogc_data as _facade_get_ogc_data

# Default endpoint constants remain at their documented compatibility paths.
# Production retrieval resolves scoped destinations through ``ogc_api_url``.
from dataretrieval.waterdata.endpoints import (
    _DEFAULT_BASE_URL,
    _DEFAULT_OGC_API_URL,
    _DEFAULT_SAMPLES_URL,
    ogc_api_url,
)

BASE_URL = _DEFAULT_BASE_URL
OGC_API_URL = _DEFAULT_OGC_API_URL
SAMPLES_URL = _DEFAULT_SAMPLES_URL

if TYPE_CHECKING:
    from dataretrieval._response_metadata import BaseMetadata

# Maps each OGC waterdata collection to its user-facing ``id`` column (the name the
# typed getters rename the API's ``id`` to, e.g. ``daily`` -> ``daily_id``).
# ``get_cql`` validates its ``collection`` argument against these keys and
# uses the value as the ``output_id`` for result shaping. Keep in sync with the
# ``types.WATERDATA_SERVICES`` Literal (same keys).
_OUTPUT_ID_BY_COLLECTION: dict[str, str] = {
    "channel-measurements": "channel_measurements_id",
    "combined-metadata": "combined_meta_id",
    "continuous": "continuous_id",
    "daily": "daily_id",
    "field-measurements": "field_measurement_id",
    "field-measurements-metadata": "field_series_id",
    "latest-continuous": "latest_continuous_id",
    "latest-daily": "latest_daily_id",
    "monitoring-locations": "monitoring_location_id",
    "peaks": "peak_id",
    "time-series-metadata": "time_series_id",
}

# The ID column of each reference table. Most are the collection name, singularized.
# For a method or citation table that another table refers to, it is the name of the
# referring column, so the tables join on it.
_OUTPUT_ID_BY_REFERENCE_COLLECTION: dict[str, str] = {
    "agency-codes": "agency_code",
    "altitude-datums": "altitude_datum",
    "aquifer-codes": "aquifer_code",
    "aquifer-types": "aquifer_type",
    "citations": "citation_name",
    "combined-method-citations": "combined_method_citation_id",
    "coordinate-accuracy-codes": "coordinate_accuracy_code",
    "coordinate-datum-codes": "coordinate_datum_code",
    "coordinate-method-codes": "coordinate_method_code",
    "counties": "county",
    "countries": "country",
    "hydrologic-unit-codes": "hydrologic_unit_code",
    "medium-codes": "medium_code",
    "method-categories": "method_category",
    "method-citations": "citation_method_id",
    "methods": "method_id",
    "national-aquifer-codes": "national_aquifer_code",
    "parameter-codes": "parameter_code",
    "reliability-codes": "reliability_code",
    "site-types": "site_type",
    "states": "state",
    "statistic-codes": "statistic_code",
    "topographic-codes": "topographic_code",
    "time-zone-codes": "time_zone_code",
}


def _output_id_for(collection: str) -> str:
    """Return the ID column name of any Water Data collection.

    The one lookup for both maps above. ``get_cql`` and ``_EXTRA_ID_COLS`` use
    ``_OUTPUT_ID_BY_COLLECTION`` alone, so a reference table is not accepted by
    ``get_cql`` and its ID column is not moved to the end of a data frame.
    """
    if collection in _OUTPUT_ID_BY_REFERENCE_COLLECTION:
        return _OUTPUT_ID_BY_REFERENCE_COLLECTION[collection]
    return _OUTPUT_ID_BY_COLLECTION[collection]


# Every collection's output id except the two that are user-facing
# (``monitoring_location_id`` and ``time_series_id``). The rest are synthetic
# per-record ids that ``_arrange_cols`` moves to the end of a result frame.
# Derived from ``_OUTPUT_ID_BY_COLLECTION`` so adding a collection cannot
# leave an extra id column at the front again.
_EXTRA_ID_COLS = frozenset(
    set(_OUTPUT_ID_BY_COLLECTION.values())
    - {"monitoring_location_id", "time_series_id"}
)

# The Water Data API dialect: multi-value filters are CQL2 predicates, because
# the API reads a comma-joined GET value as one value for all but a few
# identifiers and codes; ``daily`` renders its time arguments date-only
# (``YYYY-MM-DD``), and the ``time_cols``/``numerical_cols``/``sort_cols`` are
# the Water-Data column vocabulary used to coerce datetime/numeric columns and
# to sort results.
# ``construction_date`` is deliberately not a time column: the service sends it
# as a string at day, month, or year precision (``19950812``, ``199508``,
# ``2005``), and no one datetime parse keeps all three, so it stays as sent.
WATERDATA_DIALECT = OgcDialect(
    lists_as_cql2=True,
    date_only_services=frozenset({"daily"}),
    time_cols=frozenset(
        {
            "begin",
            "begin_utc",
            "end",
            "end_utc",
            "last_modified",
            "time",
        }
    ),
    numerical_cols=frozenset(
        {
            "altitude",
            "altitude_accuracy",
            "contributing_drainage_area",
            "drainage_area",
            "hole_constructed_depth",
            "value",
            "well_constructed_depth",
        }
    ),
    sort_cols=("time", "monitoring_location_id"),
)

# The Water-Data-specific extras in addition to the engine's own no-normalize set
# (which already covers the date-range params and ``bbox``). Scalar non-string
# parameters are caught by runtime type, so only iterables with special handling
# need to be named here:
#   - ``boundingBox`` is ``list[float]``, sometimes ``numpy.ndarray``
#   - ``get_peaks``'s int-valued filters (``water_year`` etc.) are ``list[int]``
#   - ``get_combined_metadata``'s ``thresholds`` is ``list[float]``
_NO_NORMALIZE_PARAMS = frozenset(
    {
        "boundingBox",
        "water_year",
        "year",
        "month",
        "day",
        "peak_since",
        "thresholds",
    }
)


#: Parameters the service parses as a JSON array and matches against the whole
#: list, in order: ``qualifier=ICE`` responds with 400, and ``qualifier=["ICE"]``
#: does not match ``["ESTIMATED", "ICE"]`` (v0 and v1, probed 2026-09-29).
_JSON_ARRAY_PARAMS = frozenset({"qualifier"})


def _as_json_array(value: Any) -> str:
    """*value* as a compact JSON array. A string that starts with ``[`` is sent as
    is, so a caller who worked around the 400 keeps the same request."""
    if isinstance(value, str) and value.lstrip().startswith("["):
        return value
    items = list(value) if isinstance(value, (list, tuple)) else [value]
    return json.dumps(items, separators=(",", ":"))


def _flatten_queryables(local_vars: dict[str, Any]) -> dict[str, Any]:
    """Merge a getter's ``**queryables`` passthrough kwargs into ``local_vars``.

    ``locals()`` collects them under the ``queryables`` key; this moves them to
    top-level entries, so an extra server-side filter such as
    ``state_name="Wisconsin"`` is normalized, mutual-exclusion-checked, and sent
    exactly like a named param. See
    :func:`dataretrieval.waterdata.get_queryables` for each collection's
    filterable properties (the collection rejects an unknown one with a 400).

    ``**queryables`` is always passed as a dict (empty when unused) and the key is
    popped, so this is a no-op on getters without the passthrough and idempotent
    if called twice.
    """
    queryables = local_vars.pop("queryables", {})
    # A credential-shaped name would be sent in the query string, which is the
    # one thing this passthrough must not forward. The predicate is defined in the
    # credentials leaf rather than here, because what motivates it (``api_key=``
    # being a plausible guess now that ``configure()`` takes it) is package-wide
    # and WQP's ``**kwargs`` search filters read the same list.
    refuse_credential_keywords(queryables)
    local_vars.update(queryables)
    return local_vars


def _get_args(
    local_vars: dict[str, Any], exclude: set[str] | None = None
) -> dict[str, Any]:
    """Water-Data wrapper over :func:`~dataretrieval.ogc.prepare_request_args`.

    Adds the Water Data API's extra no-normalize params (numeric params such
    as ``water_year``, ``thresholds``, ``boundingBox``) so they keep their
    element types. Also flattens any ``**queryables`` passthrough (see
    :func:`_flatten_queryables`) and encodes :data:`_JSON_ARRAY_PARAMS`.
    """
    _flatten_queryables(local_vars)
    args = prepare_request_args(
        local_vars, exclude, extra_no_normalize=_NO_NORMALIZE_PARAMS
    )
    for name in _JSON_ARRAY_PARAMS & args.keys():
        # An empty list is dropped from the request downstream, as for any filter.
        if args[name] != []:
            args[name] = _as_json_array(args[name])
    return args


def _with_state(local_vars: dict[str, Any], *, to: str, into: str) -> dict[str, Any]:
    """Resolve the unified ``state`` argument into an API state parameter.

    Returns the (mutated) args mapping. ``state`` is the canonical,
    format-flexible parameter (full name / postal / FIPS); it is normalized via
    :func:`~dataretrieval.codes.states.to_state` to the ``to`` representation
    and stored under ``into`` (the API parameter this endpoint filters on).
    It adds to, rather than replaces, the native ``state_code`` /
    ``state_name`` parameters, which still accept the API's raw values (e.g.
    non-US FIPS); passing ``state`` together with either raises ``ValueError``.
    """
    # Flatten ``**queryables`` first so a native state param passed that way
    # (e.g. ``get_time_series_metadata``'s ``state_code``, which isn't an
    # explicit parameter) is visible to apply_state's mutual-exclusion check.
    # Otherwise ``state`` plus a passthrough ``state_code`` would pass the
    # check and send both.
    _flatten_queryables(local_vars)
    return apply_state(
        local_vars, to=to, into=into, reject=("state_code", "state_name")
    )


def get_ogc_data(
    args: dict[str, Any],
    collection: str,
    output_id: str | None = None,
    max_rows: int | None = None,
    cql_body: str | None = None,
    *,
    spatial: bool = True,
    api_version: str | None = None,
) -> tuple[pd.DataFrame, BaseMetadata]:
    """Water-Data wrapper over :func:`~dataretrieval.ogc.get_ogc_data`.

    Defaults ``output_id`` from the collection's entry in the Water Data ID
    maps (data or reference table) when not given,
    and supplies the Water Data extra-id columns and dialect, so the typed
    getters in ``api.py`` call this unchanged. (Sibling OGC APIs such as
    NGWMN call ``dataretrieval.ogc.get_ogc_data`` directly with their own
    base URL and dialect.)

    Parameters
    ----------
    args : Dict[str, Any]
        Dictionary of request arguments for the OGC collection.
    collection : str
        The OGC API collection name (e.g., ``"daily"``).
    output_id : str, optional
        The user-facing id column the API's ``id`` is renamed to. Defaults
        to the collection's entry in ``_OUTPUT_ID_BY_COLLECTION`` or
        ``_OUTPUT_ID_BY_REFERENCE_COLLECTION``.
    max_rows : int, optional
        Stop paginating once this many rows have been collected and
        truncate the result to exactly ``max_rows``. ``None`` (default)
        fetches the full result.
    cql_body : str, optional
        A verbatim CQL2 JSON body to POST (see the facade's ``cql_body``).
        Used by :func:`get_cql`.
    spatial : bool, optional
        Whether the collection includes feature geometry. Water Data's typed
        feature collections do; reference tables pass ``False``.
    api_version : str, optional
        API version for this one request. ``None`` (the default) resolves it
        through the configuration chain. See
        :func:`~dataretrieval.waterdata.endpoints.ogc_api_url`.

    Returns
    -------
    pd.DataFrame or gpd.GeoDataFrame
        A DataFrame containing the retrieved and processed OGC data.
    BaseMetadata
        A metadata object with request information, including the URL and
        query time.
    """
    if output_id is None:
        output_id = _output_id_for(collection)
    return _facade_get_ogc_data(
        args,
        collection,
        output_id,
        max_rows=max_rows,
        # The endpoint is resolved from the active ContextVar at request time;
        # the documented ``OGC_API_URL`` constant remains only as the
        # default-value compatibility path.
        base_url=ogc_api_url(api_version=api_version),
        spatial=spatial,
        extra_id_cols=_EXTRA_ID_COLS,
        dialect=WATERDATA_DIALECT,
        cql_body=cql_body,
        # Which settings table these calls read. Declared here, in the one
        # wrapper every Water Data getter goes through, rather than derived
        # from ``base_url``: NGWMN is served from the same host, so a URL
        # does not distinguish the two adapters (ADR 0010).
        adapter="waterdata",
    )


_R = TypeVar("_R")


def _accept_legacy_kwargs(
    mapping: Mapping[str, str],
    *,
    detail: str = "",
    removal: str | None = None,
) -> Callable[[Callable[..., _R]], Callable[..., _R]]:
    """Accept deprecated keyword-argument names on the decorated function.

    Translates them to their modern equivalents and emits a
    :class:`DeprecationWarning`.

    ``mapping`` maps each deprecated keyword name to the new keyword name the
    wrapped function expects (e.g. ``{"stateFips": "state_code"}``). When a
    caller passes a deprecated name, it is renamed to the new name before the
    wrapped function is invoked and a ``DeprecationWarning`` naming the
    replacement is emitted. Callers that already use the new names are
    unaffected (no warning, no overhead beyond the wrapper call).

    The wrapped function's return type is preserved; its parameter list is
    intentionally relaxed (the wrapper accepts the extra deprecated names),
    so static checkers won't flag legacy call sites.

    ``removal`` is the published horizon (from
    :data:`~dataretrieval._deprecation.REMOVALS`); ``None`` is rendered as "a future
    release". ``detail`` appends a sentence to the warning. The default message states
    only that the name changed; a rename with a reason to state (a spec that names the
    value differently, a removal date) passes it here.

    Raises
    ------
    TypeError
        If both a deprecated name and its modern equivalent are supplied for the same
        argument (ambiguous), matching Python's "got multiple values for argument"
        error.
    """

    def decorator(func: Callable[..., _R]) -> Callable[..., _R]:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> _R:
            for old_name, new_name in mapping.items():
                if old_name not in kwargs:
                    continue
                if new_name in kwargs:
                    raise TypeError(
                        f"{func.__name__}() received both {old_name!r} "
                        f"(deprecated) and {new_name!r}; pass only {new_name!r}."
                    )
                warn_deprecated(
                    f"The {old_name!r} argument",
                    replacement=repr(new_name),
                    removal=removal,
                    detail=detail,
                    stacklevel=2,
                )
                kwargs[new_name] = kwargs.pop(old_name)
            return func(*args, **kwargs)

        return wrapper

    return decorator


__all__ = [
    "BASE_URL",
    "OGC_API_URL",
    "SAMPLES_URL",
    "WATERDATA_DIALECT",
    "_EXTRA_ID_COLS",
    "_NO_NORMALIZE_PARAMS",
    "_OUTPUT_ID_BY_COLLECTION",
    "_OUTPUT_ID_BY_REFERENCE_COLLECTION",
    "_output_id_for",
    "_accept_legacy_kwargs",
    "_get_args",
    "_with_state",
    "get_ogc_data",
]
