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
    _Chunked,
    _Concurrent,
    _MemoryLimited,
    _Redirectable,
    _register,
    _Retrying,
    _Versioned,
)

__all__ = ["WaterdataConfiguration"]


@dataclass(frozen=True)
class WaterdataConfiguration(
    _Chunked,
    _Concurrent,
    _MemoryLimited,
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
    memory_limit : int or str, optional
        The most memory the rows a :mod:`dataretrieval.waterdata.bulk` getter
        reads from the files may take: a number of bytes, a size such as
        ``"4 GB"`` or ``"512 MiB"``, or ``"unbounded"``. The default is 2 GB,
        about 12 million rows. The getter raises
        :class:`~dataretrieval.exceptions.ResultTooLarge` once it has read more,
        and starts no further downloads. A call uses several
        times the memory of its rows while it reads and combines the files, so set
        this well below what the computer has.
    """

    # The settings this service reads, named by the groups they come from:
    # every adapter's retry settings, a redirectable base, a versioned API,
    # a memory limit for the getters that read whole files, and,
    # because Water Data queries divide along a URL byte budget and run
    # concurrently, both fan-out settings. Each group declares the
    # setting itself once, in :mod:`dataretrieval.configuration`, which also
    # defines its grammar and its coercion.
    adapter: ClassVar[str] = "waterdata"


_register(WaterdataConfiguration)
