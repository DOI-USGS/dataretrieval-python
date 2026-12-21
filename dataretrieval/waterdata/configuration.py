"""The settings the Water Data adapter reads: its configuration profile.

A file of its own because :mod:`dataretrieval.waterdata` is a package; every other
adapter, a single module, declares its class in the module a caller imports.
Either way, a setting's definition is in the module that reads it,
so adding one does not edit a service-neutral file (ADR 0011).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from dataretrieval.configuration import (
    BaseConfiguration,
    _Bulk,
    _Chunked,
    _Concurrent,
    _Redirectable,
    _register,
    _Retrying,
    _Versioned,
)

__all__ = ["WaterdataConfiguration"]


@dataclass(frozen=True)
class WaterdataConfiguration(
    _Bulk,
    _Chunked,
    _Concurrent,
    _Redirectable,
    _Retrying,
    _Versioned,
    BaseConfiguration,
):
    """Settings for Water Data calls alone.

    Pass one to :func:`dataretrieval.configure` to narrow a setting to this
    adapter, leaving every other adapter on whatever the sources below it
    resolve::

        with dataretrieval.configure(WaterdataConfiguration(concurrency=8)):
            df, md = waterdata.get_daily(monitoring_location_id=sites)

    Parameters
    ----------
    retries : int, optional
        Retries attempted after a transient failure; ``0`` disables retrying.
    stall_timeout : float, optional
        Seconds a call may go without receiving any data before retrying stops.
    base_url : str, optional
        Root to send Water Data requests to. The package
        appends its own paths, so one value redirects all four families together:
        ``/ogcapi/<api_version>``, ``/samples-data``, ``/statistics/v0`` and
        ``/stac/v0``. Code only: setting it in the configuration file or through an
        environment variable raises ``ConfigurationError``. The API key is scoped to
        the host that accepts it, so a redirected call sends no key.
    api_version : str, optional
        Version of the Water Data API to request, as the segment of its path:
        ``"v1"``, which this release is written against, or ``"v0"`` while the
        service keeps it online (until June 2027). It replaces that one segment,
        so the Samples, Statistics and STAC families (versioned separately, with
        no v1) are unaffected. Set it here or in the ``[waterdata]`` table of
        the configuration file. Under another version, getters return that
        version's columns as the service sends them.
    concurrency : int or str, optional
        Maximum number of chunks fetched concurrently, or ``"unbounded"``.
    parallel_chunks : int, optional
        The maximum number of chunks to split a multi-value query into. Each
        chunk counts against the rate limit, so raise it only for large queries.
    bulk : {"off", "auto"}, optional
        Whether :func:`~dataretrieval.waterdata.get_daily` and
        :func:`~dataretrieval.waterdata.get_continuous` read a query's history
        from the nightly Parquet files USGS publishes, and from the API only
        the records changed since. ``"off"`` (the default) always pages the
        API. ``"auto"`` reads the files for a query large enough to finish
        sooner that way, and pages the API for the rest, including any query
        the files cannot answer. With ``"auto"``, the result has no
        ``daily_id`` / ``continuous_id`` column unless ``properties`` names it,
        and a result read from the files can include a record since deleted
        from the API. Reading the
        files needs ``pyarrow`` (``pip install "dataretrieval[pyarrow]"``);
        without it, the getters page the API and warn. Set it in code or in
        the ``[waterdata]`` table of the configuration file. To read the files
        for every query, call :func:`dataretrieval.waterdata.bulk.get_daily`
        or :func:`~dataretrieval.waterdata.bulk.get_continuous` instead.
    """

    # The settings this service reads, named by the groups they come from:
    # every adapter's retry settings, a redirectable base, a versioned API,
    # published files a query can read in bulk, and, because Water Data queries
    # divide along a URL byte budget and run concurrently, both fan-out
    # settings. Each group declares the
    # setting itself once, in :mod:`dataretrieval.configuration`, which also
    # defines its grammar and its coercion.
    adapter: ClassVar[str] = "waterdata"


_register(WaterdataConfiguration)
