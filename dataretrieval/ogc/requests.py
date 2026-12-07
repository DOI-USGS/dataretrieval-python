"""OGC argument normalization and HTTP request construction.

The API to target and its dialect are explicit parameters (``base_url``,
``dialect``), so construction takes everything it needs as parameters.
Queryables and schema execution are in :mod:`dataretrieval.ogc.schema` and are
not re-exported here,
so this module does not depend on the part of OGC that executes HTTP (ADR 0007).
"""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterable, Mapping
from types import FrameType
from typing import Any

import httpx

from dataretrieval._deprecation import REMOVALS, warn_deprecated
from dataretrieval.ogc.dates import _DATE_RANGE_PARAMS, _format_api_dates
from dataretrieval.ogc.filters import _cql_in_clause
from dataretrieval.ogc.policy import DEFAULT_DIALECT, OgcDialect
from dataretrieval.transport.http import default_headers as _default_headers

# ---------------------------------------------------------------------------
# Monitoring location ID validation
# ---------------------------------------------------------------------------

# ``AGENCY-ID``: a hyphen-separated agency prefix and local id. The local id
# may itself contain hyphens (``\S+`` after the first separator), because NGWMN
# aggregates many non-USGS agencies whose local ids are not only digits. Only the
# agency prefix is constrained to be hyphen/space-free.
_MONITORING_LOCATION_ID_RE = re.compile(r"[^-\s]+-\S+")


# ---------------------------------------------------------------------------
# Request building helpers
# ---------------------------------------------------------------------------


def _derived_id(collection: str) -> str:
    """The deprecated name of a collection's id: the collection name with
    underscores, plus ``_id`` (``peaks`` becomes ``peaks_id``)."""
    return collection.replace("-", "_") + "_id"


def _warn_derived_id(derived: str, id_name: str, *, kind: str) -> None:
    """Announce that a caller used the derived id name where ``id_name`` is the
    collection's id. Nothing is announced when the two are the same name."""
    if derived == id_name:
        return
    warn_deprecated(
        f"The {derived!r} {kind}",
        replacement=repr(id_name),
        removal=REMOVALS["ogc.derived_id_alias"],
        stacklevel=_first_frame_outside_package(),
    )


def _first_frame_outside_package() -> int:
    """The ``stacklevel`` of the nearest caller outside ``dataretrieval``.

    The number of package frames above :func:`_warn_derived_id` differs between
    the typed getters, ``get_cql`` and ``get_reference_table``, so it is counted
    rather than fixed. ``warn_deprecated`` adds one frame of its own.
    """
    frame: FrameType | None = sys._getframe(1)
    level = 1
    while frame is not None and frame.f_globals.get("__name__", "").startswith(
        "dataretrieval"
    ):
        frame = frame.f_back
        level += 1
    return level


def _switch_arg_id(ls: dict[str, Any], id_name: str, collection: str) -> dict[str, Any]:
    """Switch argument id from its package-specific identifier to the
    standardized "id" key that the API accepts.

    The derived name (:func:`_derived_id`) is still accepted, with a
    ``DeprecationWarning`` unless it is the same name as ``id_name``."""
    collection_id = _derived_id(collection)
    if collection_id in ls:
        _warn_derived_id(collection_id, id_name, kind="argument")
        ls.setdefault("id", ls[collection_id])
    elif id_name in ls:
        ls.setdefault("id", ls[id_name])
    ls.pop(collection_id, None)
    ls.pop(id_name, None)
    return ls


def _switch_properties_id(
    properties: list[str] | None, id_name: str, collection: str
) -> list[str]:
    """Build the ``properties`` list sent to the API, dropping every id alias and
    ``geometry``. The derived name is dropped with a ``DeprecationWarning``
    unless it is the same name as ``id_name``."""
    if not properties:
        return []
    collection_id = _derived_id(collection)
    drop = {"id", "geometry", id_name, collection_id}
    normalized = [p.replace("-", "_") for p in properties]
    if collection_id in normalized:
        _warn_derived_id(collection_id, id_name, kind="property")
    return [p for p in normalized if p not in drop]


def _cql2_param(args: dict[str, Any], json_filter: dict[str, Any] | None = None) -> str:
    """Convert query parameters, and a caller's CQL2 JSON filter, to the CQL2
    JSON body of a POST request."""
    if not args and json_filter is not None:
        return json.dumps(json_filter, separators=(",", ":"))
    predicates: list[dict[str, Any]] = [
        {"op": "in", "args": [{"property": key}, values]}
        for key, values in args.items()
    ]
    if json_filter is not None:
        predicates.append(json_filter)
    return json.dumps({"op": "and", "args": predicates}, separators=(",", ":"))


def _pop_json_filter(params: dict[str, Any]) -> dict[str, Any] | None:
    """Remove a ``filter_lang="cql-json"`` filter from ``params`` and return it
    parsed, for the POST body, because the APIs return HTTP 400 for one in the URL."""
    if params.get("filter_lang") != "cql-json" or "filter" not in params:
        return None
    del params["filter_lang"]
    raw = params.pop("filter")
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        parsed = None
    if not isinstance(parsed, dict):
        raise ValueError(
            f"filter is not a CQL2 JSON object: {raw!r}. Pass one as a string, "
            'such as \'{"op": "=", "args": [{"property": "approval_status"}, '
            '"Approved"]}\', or pass filter_lang="cql-text" with a text filter.'
        )
    return parsed


def _ogc_query_params(
    params: dict[str, Any],
    *,
    properties: list[str] | None,
    bbox: list[float] | None,
    limit: int | None,
    skip_geometry: bool | None,
) -> dict[str, Any]:
    """Add the shared OGC query parameters to ``params`` (mutated in place)."""
    if skip_geometry is not None:
        params["skipGeometry"] = skip_geometry
    params["limit"] = 50000 if limit is None or limit > 50000 else limit
    if bbox is not None and len(bbox) > 0:
        params["bbox"] = ",".join(map(str, bbox))
    if properties:
        params["properties"] = ",".join(properties)
    return params


def _is_list(value: Any) -> bool:
    return isinstance(value, (list, tuple))


def _join_get_value(value: Any) -> Any:
    """Comma-join list/tuple values for GET params; pass scalars through."""
    if _is_list(value):
        return ",".join(str(item) for item in value)
    return value


def _partition_request_params(
    params: dict[str, Any], *, use_cql2: bool
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Split URL parameters from multi-value CQL2 predicates.

    Empty lists are dropped. With ``use_cql2``, a list of more than one value is
    a predicate; otherwise every list is comma-joined into the URL.
    """
    params = {k: v for k, v in params.items() if not (_is_list(v) and len(v) == 0)}
    predicates = (
        {k: v for k, v in params.items() if _is_list(v) and len(v) > 1}
        if use_cql2
        else {}
    )
    url_params = {
        k: _join_get_value(v) for k, v in params.items() if k not in predicates
    }
    return url_params, predicates


_FOLD_REMEDY = (
    "Remove filter= so the list is sent in the request body, or write the "
    'filter as CQL2 JSON with filter_lang="cql-json".'
)


def _and_in_clauses(predicates: dict[str, Any], filter_text: str) -> str:
    """``prop IN ('a', 'b') AND ... AND (filter_text)``."""
    clauses = [
        _cql_in_clause(key, values, remedy=_FOLD_REMEDY)
        for key, values in predicates.items()
    ]
    return " AND ".join([*clauses, f"({filter_text})"])


def _items_url(collection: str, base_url: str) -> str:
    """The OGC items endpoint for ``collection`` under ``base_url``."""
    return f"{base_url}/collections/{collection}/items"


def _cql2_post_request(
    service_url: str, *, content: str, params: dict[str, Any]
) -> httpx.Request:
    """A POST/CQL2 request: the media type the API requires, in one place."""
    headers = _default_headers(service_url)
    headers["Content-Type"] = "application/query-cql-json"
    return httpx.Request(
        method="POST",
        url=service_url,
        headers=headers,
        content=content,
        params=params,
    )


def _construct_api_requests(
    collection: str,
    properties: list[str] | None = None,
    bbox: list[float] | None = None,
    limit: int | None = None,
    skip_geometry: bool | None = None,
    *,
    base_url: str,
    dialect: OgcDialect | None = None,
    **kwargs: Any,
) -> httpx.Request:
    """Construct an HTTP request object for the specified OGC API collection.

    ``base_url`` is required: this package is API-neutral and names no API of
    its own, so the adapter naming the collection also names the API it targets.
    ``dialect`` defaults to a plain OGC API with no per-collection differences.
    """
    service_url = _items_url(collection, base_url)
    if dialect is None:
        dialect = DEFAULT_DIALECT
    for key in _DATE_RANGE_PARAMS:
        if key in kwargs:
            kwargs[key] = _format_api_dates(
                kwargs[key],
                name=key,
                date=(
                    collection in dialect.date_only_services and key != "last_modified"
                ),
                open_start=dialect.open_start,
            )
    json_filter = _pop_json_filter(kwargs)
    params, post_params = _partition_request_params(
        kwargs, use_cql2=dialect.lists_as_cql2
    )
    if post_params and params.get("filter"):
        # The server ignores a POST body when the URL has a text filter.
        params["filter"] = _and_in_clauses(post_params, params["filter"])
        post_params = {}

    _ogc_query_params(
        params,
        properties=properties,
        bbox=bbox,
        limit=limit,
        skip_geometry=skip_geometry,
    )

    if "filter_lang" in params:
        params["filter-lang"] = params.pop("filter_lang")

    if post_params or json_filter is not None:
        return _cql2_post_request(
            service_url, content=_cql2_param(post_params, json_filter), params=params
        )
    return httpx.Request(
        method="GET",
        url=service_url,
        headers=_default_headers(service_url),
        params=params,
    )


def _construct_cql_request(
    collection: str,
    cql_body: str,
    *,
    base_url: str,
    properties: list[str] | None = None,
    bbox: list[float] | None = None,
    limit: int | None = None,
    skip_geometry: bool | None = None,
) -> httpx.Request:
    """Build a POST/CQL2 request from a verbatim CQL2 body.

    ``base_url`` is required for the same reason as in
    :func:`_construct_api_requests`.
    """
    service_url = _items_url(collection, base_url)
    params = _ogc_query_params(
        {},
        properties=properties,
        bbox=bbox,
        limit=limit,
        skip_geometry=skip_geometry,
    )
    return _cql2_post_request(service_url, content=cql_body, params=params)


# ---------------------------------------------------------------------------
# Argument normalization helpers
# ---------------------------------------------------------------------------

# Iterable params that ``_get_args`` must not pass through
# ``_normalize_str_iterable`` (date-range params may contain ``pd.NaT``/None or
# interval strings; ``bbox`` is ``list[float]``). These apply to every OGC caller;
# an adapter with extra numeric params names only its extras via
# ``prepare_request_args(..., extra_no_normalize=...)``.
_NO_NORMALIZE_PARAMS = _DATE_RANGE_PARAMS | {"bbox"}


def _normalize_str_iterable(
    value: str | Iterable[str] | None,
    param_name: str = "value",
) -> str | list[str] | None:
    """Validate that ``value`` is None, a string, or an iterable of strings."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping) or not isinstance(value, Iterable):
        raise TypeError(
            f"{param_name} must be a string or iterable of strings, "
            f"not {type(value).__name__} (got {value!r})."
        )
    values: list[str] = []
    for v in value:
        if not isinstance(v, str):
            raise TypeError(
                f"{param_name} elements must be strings, "
                f"not {type(v).__name__} (got {v!r})."
            )
        values.append(v)
    return values


def _as_str_list(
    value: str | Iterable[str] | None,
    param_name: str = "value",
) -> list[str] | None:
    """Normalize ``value`` to ``list[str]`` (``None`` passes through)."""
    normalized = _normalize_str_iterable(value, param_name)
    if isinstance(normalized, str):
        return [normalized]
    return normalized


def _check_monitoring_location_id(
    monitoring_location_id: str | Iterable[str] | None,
) -> str | list[str] | None:
    """Validate and normalize a ``monitoring_location_id`` value."""
    try:
        value = _normalize_str_iterable(
            monitoring_location_id, "monitoring_location_id"
        )
    except TypeError as exc:
        raise TypeError(
            f"{exc} Expected 'AGENCY-ID' format, e.g., 'USGS-01646500'."
        ) from None
    if value is None:
        return None
    for item in (value,) if isinstance(value, str) else value:
        if not _MONITORING_LOCATION_ID_RE.fullmatch(item):
            raise ValueError(
                f"Invalid monitoring_location_id: {item!r}. "
                f"Expected 'AGENCY-ID' format, e.g., 'USGS-01646500'."
            )
    return value


def _normalize_arg(
    key: str,
    value: Any,
    no_normalize: frozenset[str],
) -> Any:
    """Normalize a single request argument value based on its key."""
    if key == "monitoring_location_id":
        return _check_monitoring_location_id(value)
    if key == "properties":
        return _as_str_list(value, key)
    if (
        key in no_normalize
        and isinstance(value, Iterable)
        and not isinstance(value, str)
    ):
        return value.tolist() if hasattr(value, "tolist") else list(value)
    if isinstance(value, str) or not isinstance(value, Iterable):
        return value
    return _normalize_str_iterable(value, key)


def prepare_request_args(
    local_vars: dict[str, Any],
    exclude: set[str] | None = None,
    *,
    extra_no_normalize: frozenset[str] | set[str] = frozenset(),
) -> dict[str, Any]:
    """Build OGC request kwargs from a getter's ``locals()``.

    Internal control keys, caller-supplied exclusions, and ``None`` values
    are omitted. Identifiers and properties are validated; other iterables are
    normalized unless exempted.

    ``extra_no_normalize`` *adds* to the engine's own
    :data:`_NO_NORMALIZE_PARAMS`, so an adapter names
    only the params it defines and cannot drop the date-range exemptions
    by omitting them.
    """
    no_normalize = _NO_NORMALIZE_PARAMS | frozenset(extra_no_normalize)
    to_exclude = {"collection", "service", "output_id"}
    if exclude:
        to_exclude.update(exclude)

    args: dict[str, Any] = {}
    for k, v in local_vars.items():
        if k in to_exclude or v is None:
            continue
        args[k] = _normalize_arg(k, v, no_normalize)
    return args
