"""Water Data API module for accessing USGS water data services.

This module provides functions for downloading data from the Water Data APIs,
including the USGS Aquarius Samples database.

See https://api.waterdata.usgs.gov/ for the API reference.
"""

from __future__ import annotations

from dataretrieval.ogc.filters import FILTER_LANG

# Public API exports
from .api import (
    get_channel,
    get_codes,
    get_combined_metadata,
    get_continuous,
    get_cql,
    get_daily,
    get_field_measurements,
    get_field_measurements_metadata,
    get_latest_continuous,
    get_latest_daily,
    get_latest_field_measurements,
    get_monitoring_locations,
    get_peaks,
    get_queryables,
    get_reference_table,
    get_samples,
    get_samples_summary,
    get_stats_date_range,
    get_stats_por,
    get_time_series_metadata,
    get_time_series_methods,
    get_time_series_revisions,
)
from .configuration import WaterdataConfiguration, parallel_chunks, target_chunks
from .nearest import get_nearest_continuous
from .ratings import get_ratings
from .types import (
    CODE_SERVICES,
    PROFILE_LOOKUP,
    PROFILES,
    SERVICES,
    WATERDATA_SERVICES,
)

__all__ = [
    "CODE_SERVICES",
    "FILTER_LANG",
    "WaterdataConfiguration",
    "PROFILES",
    "PROFILE_LOOKUP",
    "SERVICES",
    "WATERDATA_SERVICES",
    "target_chunks",
    # Deprecated alias of target_chunks (ADR 0015).
    "parallel_chunks",
    "get_channel",
    "get_codes",
    "get_combined_metadata",
    "get_continuous",
    "get_cql",
    "get_daily",
    "get_field_measurements",
    "get_field_measurements_metadata",
    "get_latest_continuous",
    "get_latest_daily",
    "get_latest_field_measurements",
    "get_monitoring_locations",
    "get_nearest_continuous",
    "get_peaks",
    "get_queryables",
    "get_ratings",
    "get_reference_table",
    "get_samples",
    "get_samples_summary",
    "get_stats_date_range",
    "get_stats_por",
    "get_time_series_metadata",
    "get_time_series_methods",
    "get_time_series_revisions",
]
