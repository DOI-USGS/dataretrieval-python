"""The settings the Water Data adapter reads: its configuration profile.

A file of its own because :mod:`dataretrieval.waterdata` is a package; every other
adapter, a single module, declares its class in the module a caller imports.
Either way, a setting's definition is in the module that reads it,
so adding one does not edit a service-neutral file (ADR 0011).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from typing import ClassVar

from dataretrieval._deprecation import REMOVALS, warn_deprecated
from dataretrieval.configuration import (
    BaseConfiguration,
    _Chunked,
    _Concurrent,
    _package_target_chunks,
    _Redirectable,
    _register,
    _Retrying,
    _Routed,
    _target_chunks_block,
    _Versioned,
)

__all__ = ["WaterdataConfiguration", "parallel_chunks", "target_chunks"]


@dataclass(frozen=True)
class WaterdataConfiguration(
    _Chunked,
    _Concurrent,
    _Redirectable,
    _Retrying,
    _Routed,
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
    target_chunks : int, optional
        The number of chunks to aim for when splitting a multi-value query. Each
        chunk counts against the rate limit, so raise it only for large queries.
    auto_routing : bool, optional
        Whether :func:`~dataretrieval.waterdata.get_daily` and
        :func:`~dataretrieval.waterdata.get_continuous` read a query's history
        from the nightly Parquet files USGS publishes, and from the API only
        the records changed since. ``False`` (the default) always pages the
        API. ``True`` reads the files for a query large enough to finish
        sooner that way, and pages the API for the rest, including any query
        the files cannot answer. With ``True``, the result has no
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


def target_chunks(n: int) -> AbstractContextManager[None]:
    """Split the Water Data getters' multi-value queries into about ``n`` chunks.

    Applies to the Water Data calls inside the ``with`` block. By default a getter
    splits a query only as far as the service's ~8 KB limit on request size (URL
    and body together) requires, so the plan has the fewest chunks that fit.
    Large queries benefit from more
    chunks. Because every chunk paginates, a finer split costs little or no extra
    quota *as long as each chunk still spans many pages*: a request for ten states
    takes nearly as many pages as ten requests for one state each. When a split
    leaves each chunk only a page or two, its partial final page is extra, so finer
    chunks do add some requests. This context manager requests the finer split for
    a query the caller knows is large. The result is roughly the same pages in
    more, smaller chunks. With smaller chunks, the progress line advances in
    smaller steps, the work is distributed more evenly across the concurrent
    requests, and a retry or resume repeats less.

    A per-call setting that applies inside a ``with`` block, with no environment
    variable (ADR 0009). Outside any block the getters use the conservative default. It
    applies only to Water Data calls; :func:`dataretrieval.ngwmn.target_chunks`
    sets it for NGWMN calls, and a call to any other adapter ignores it.

    Parameters
    ----------
    n : int
        The number of chunks to aim for across the whole call: a positive integer
        such as ``2``, ``8``, or ``32``. It counts the plan's *total* chunks (the
        cartesian product across every multi-value argument), so several
        multi-value arguments cannot multiply past it. The planner makes fewer
        chunks when no further split fits: it stops at one chunk per value, and
        with several multi-value arguments whole splits may not reach ``n``
        exactly. It makes more when the byte limit alone requires more.
        ``n=1`` requests no extra splitting.

        Each chunk fetches at least one page, so each counts as at least one
        request against your hourly rate limit, and a larger ``n`` uses more
        quota. How many chunks run concurrently is capped separately by
        the ``concurrency`` setting (default 32), so an ``n`` beyond that
        adds quota without adding concurrency; the useful range is roughly
        ``2`` up to the effective ``concurrency``.

    Returns
    -------
    contextlib.AbstractContextManager
        A context manager to use in a ``with`` statement.

    Raises
    ------
    ValueError
        If ``n`` is not a positive integer. Raised on ``with`` entry, before
        any request is issued.

    Notes
    -----
    Splitting further has the same consequences as the byte-limit chunking the
    getters already do for oversized requests; opting in applies them to a
    request that would otherwise be a single call:

    - ``max_rows``: each chunk paginates up to ``max_rows`` rows
      independently, then the combined result is sorted and truncated to
      ``max_rows``. So a call with ``max_rows`` set returns a *different*
      (though still valid and deterministically sorted) row set inside a
      ``target_chunks`` block than without one. The cap applies to the
      union of the chunks. Do not combine a small
      ``max_rows`` preview with ``target_chunks`` if you need exactly the
      rows the unsplit call would return.
    - Resumability: a single request either fully succeeds or fully fails,
      but a split call can fail partway (e.g. a mid-call rate-limit) and
      raise a resumable :class:`~dataretrieval.interruptions.ChunkInterrupted`
      (or ``QuotaExhausted``) with the completed chunks. Finish the
      call with ``exc.call.resume()``.
    - Cross-chunk deduplication keys on the feature ``id``; features
      with no ``id`` cannot be deduplicated, so overlapping filter clauses
      split across chunks may yield duplicate rows.

    Examples
    --------
    >>> from dataretrieval import waterdata
    >>> with waterdata.target_chunks(32):
    ...     df, md = waterdata.get_daily(
    ...         monitoring_location_id=many_sites, parameter_code="00060"
    ...     )  # doctest: +SKIP
    """
    return _target_chunks_block(
        n, scope=WaterdataConfiguration, label="waterdata.target_chunks(n)"
    )


@contextmanager
def parallel_chunks(n: int) -> Iterator[None]:
    """Deprecated name for :func:`target_chunks`.

    It keeps the old name's effect until its removal (ADR 0015): it sets the value
    package-wide, so it also applies to NGWMN calls in the block, where
    :func:`target_chunks` applies to Water Data calls alone. Use
    ``waterdata.target_chunks(n)``, and ``ngwmn.target_chunks(n)`` for NGWMN
    calls.
    """
    warn_deprecated(
        "`waterdata.parallel_chunks`",
        replacement=(
            "`waterdata.target_chunks`, and `ngwmn.target_chunks` for NGWMN calls"
        ),
        removal=REMOVALS["parallel_chunks"],
        stacklevel=3,
    )
    with _package_target_chunks(n):
        yield
