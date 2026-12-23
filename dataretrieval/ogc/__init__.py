"""Generic OGC API engine shared by the Water Data and NGWMN getters.

The public facade exposes only the minimal collection-adapter seam:

- :class:`OgcDialect`: per-API request and response differences.
- :func:`prepare_request_args`: normalize caller kwargs for the engine.
- :func:`get_ogc_data`: full orchestrated OGC fetch (chunking + pagination),
  including verbatim-CQL2 queries via its ``cql_body`` parameter.
- :func:`ogc_call`: the same fetch before it is run, for an adapter that divides
  its own query or runs it beside other calls.

An adapter that sends its own requests to a related service (the Water Data
STAC catalog and files) uses the engine's parts that do not depend on the
request path:

- CQL2 text: :func:`cql_in_clause`, :func:`cql_text_literal`.
- Dates: :func:`format_api_dates`, :func:`format_one`, :func:`is_blank`,
  :func:`coerce_to_list`, :data:`DURATION_RE`.
- Responses: :func:`raise_for_non_200`, :func:`sort_rows`, :data:`GEOPANDAS`.
- Arguments: :func:`check_monitoring_location_id`.

Collection adapters (NGWMN, Water Data's generic wrapper, the Water Data catalog,
bulk and ratings modules) import only from this facade; every name here is usable
through it. Generic execution policy is in :mod:`dataretrieval.transport`, which
the engine calls directly.
"""

from dataretrieval.ogc.dates import (
    DURATION_RE,
    coerce_to_list,
    format_api_dates,
    format_one,
    is_blank,
)
from dataretrieval.ogc.engine import get_ogc_data, ogc_call
from dataretrieval.ogc.errors import raise_for_non_200
from dataretrieval.ogc.filters import cql_in_clause, cql_text_literal
from dataretrieval.ogc.policy import OgcDialect
from dataretrieval.ogc.requests import (
    check_monitoring_location_id,
    prepare_request_args,
)
from dataretrieval.ogc.shaping import GEOPANDAS, sort_rows

__all__ = [
    "DURATION_RE",
    "GEOPANDAS",
    "OgcDialect",
    "check_monitoring_location_id",
    "coerce_to_list",
    "cql_in_clause",
    "cql_text_literal",
    "format_api_dates",
    "format_one",
    "get_ogc_data",
    "is_blank",
    "ogc_call",
    "prepare_request_args",
    "raise_for_non_200",
    "sort_rows",
]
