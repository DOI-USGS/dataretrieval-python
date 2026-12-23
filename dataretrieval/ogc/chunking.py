"""URL-byte chunk planning and dispatch for the OGC getters.

An OGC query has several chunkable axes: every multi-value list parameter (sites,
parameter codes, …) plus the cql-text ``filter``, which splits along its top-level OR
clauses. Any of them can make the URL exceed the server's ~8 KB byte limit.
``ChunkPlan`` picks a fan-out for each axis that minimizes total chunks while keeping
every chunk URL under the budget. Requests that already fit get a single-chunk plan,
so the executor has one code path either way.

This module implements the OGC-specific half: the byte budget, the
``target_chunks`` setting, and the ``multi_value_chunked`` decorator that
ties a plan to a fetcher. It passes the plan to
:class:`dataretrieval.transport.fanout.FanOut`, which runs the chunks to
completion; :class:`~dataretrieval.ogc.planning.ChunkPlan` satisfies
:class:`~dataretrieval.transport.fanout.FanOutPlan` structurally. That split
is ADR 0008.

Target chunks: the planner is conservative by default and splits only as
far as the byte limit forces. A caller who knows their result is large can ask
for about ``n`` chunks with an adapter's ``target_chunks(n)`` context manager,
which sets the ``target_chunks`` setting for that adapter's calls. ``n`` is the
input to :meth:`ChunkPlan._refine`.

Concurrency, retries, and interruption semantics are documented on
:mod:`dataretrieval.transport.fanout`; the ``concurrency`` and ``retries``
settings are resolved there, through the chain in
:mod:`dataretrieval.configuration`.

Dedup: list-axis chunks don't overlap; filter-axis chunks can, so
``_combine_chunk_frames`` dedupes by feature ``id``. ``properties``,
``bbox``, date intervals, ``limit``, ``skip_geometry``, and
``filter``/``filter_lang`` themselves are never sliced as list axes
(the filter is partitioned along its top-level OR axis instead).
"""

from __future__ import annotations

import functools
from collections.abc import Callable, Sequence
from typing import Any

import httpx2
import pandas as pd

from dataretrieval import configuration as _configuration
from dataretrieval.transport.fanout import (
    FanOut,
    _active_client,
    _Fetch,
    _Finalize,
    _passthrough_result,
    active_client,
)
from dataretrieval.transport.retry import RetryPolicy

from .planning import ChunkPlan

# Compatibility aliases for the chunking/progress test modules. The client names bind
# the same objects transport sets, not copies, because a copy made here
# would keep the value from import time, not the running client.
ChunkedCall = FanOut
get_active_client = active_client
_chunked_client = _active_client

# Empirically the API returns HTTP 414 above ~8200 bytes of full URL, which
# matches nginx's default ``large_client_header_buffers`` of 8 KB. 8000
# leaves ~200 bytes for request-line framing and proxy variance. The decorator
# resolves this module-level default at call time when ``url_limit`` is None,
# so a test can ``monkeypatch.setattr`` it on this module.
_OGC_URL_BYTE_LIMIT = 8000


def chunked_call(
    args: dict[str, Any],
    fetch: _Fetch[dict[str, Any]],
    *,
    build_request: Callable[..., httpx2.Request],
    url_limit: int | None = None,
    adapter: str | None = None,
    finalize: _Finalize = _passthrough_result,
    requests: Sequence[dict[str, Any]] | None = None,
) -> FanOut[dict[str, Any]]:
    """The planned call for ``args``, whose ``resume()`` runs it.

    ``requests`` divides the query beforehand: each entry is the arguments one
    request adds to ``args``. It is split further only to fit ``url_limit``, so
    the ``target_chunks`` setting does not apply. The other parameters are
    :func:`multi_value_chunked`'s.
    """
    limit = _OGC_URL_BYTE_LIMIT if url_limit is None else url_limit
    # The ``target_chunks`` setting is resolved through the configuration chain
    # (1 unless a ``target_chunks``/``configure`` block or the config file set
    # it higher). It affects only planning, done here before execution, so a later
    # resume, which re-issues the already-planned chunks, reuses this plan.
    if requests is None:
        cap = _configuration.target_chunks(adapter=adapter)
        plans = [ChunkPlan(args, build_request, limit, max_chunks=cap)]
    else:
        plans = [ChunkPlan({**args, **each}, build_request, limit) for each in requests]
    # The concurrency cap is resolved inside ``resume()`` through the
    # configuration chain; ``1`` is a sequential gather,
    # ``total <= 1`` a one-element gather, with no special branch.
    return ChunkedCall(
        [chunk for plan in plans for chunk in plan],
        fetch,
        RetryPolicy.from_configuration(adapter=adapter),
        finalize,
        canonical_url=plans[0].canonical_url,
        # The collection name, for the progress line the executor
        # opens. ``get_ogc_data`` puts it in ``args``.
        service=args.get("collection"),
        adapter=adapter,
    )


def multi_value_chunked(
    *,
    build_request: Callable[..., httpx2.Request],
    url_limit: int | None = None,
    adapter: str | None = None,
) -> Callable[[_Fetch[dict[str, Any]]], Callable[..., tuple[pd.DataFrame, Any]]]:
    """
    Decorate an async fetcher to chunk over-budget requests automatically.

    Returns a callable that builds a :class:`ChunkPlan` from ``args``,
    constructs a :class:`ChunkedCall` over the decorated
    ``async def fetch(args) -> (df, response)``, and runs it to
    completion via :meth:`ChunkedCall.resume`. The plan splits multi-value
    list params and the cql-text filter so each chunk URL fits the
    byte limit. An already-fitting request is a one-chunk plan, unless the
    ``target_chunks`` setting asks for more chunks. See the module docstring
    for the concurrency model.

    Parameters
    ----------
    build_request : Callable[..., httpx2.Request]
        Factory that turns a kwargs dict into a sized httpx2 request,
        e.g. ``_construct_api_requests``. Called during planning to
        measure each candidate plan.
    url_limit : int, optional
        Byte budget for the request (URL + body). When ``None``
        (default), the module-level ``_OGC_URL_BYTE_LIMIT`` is
        resolved at call time so test patches via
        ``monkeypatch.setattr`` take effect.

    Returns
    -------
    Callable
        A *synchronous* wrapper ``wrapper(args, *, finalize=...)
        -> (df, response)`` that executes the underlying plan
        over the decorated async fetcher (see :func:`chunked_call`).

    Raises
    ------
    Unchunkable
        If no plan can fit ``url_limit``.
    ChunkInterrupted
        On a mid-execution transient (429, 5xx, or a bare transport
        error): :class:`QuotaExhausted` for 429, :class:`ServiceInterrupted`
        for the rest. See :class:`ChunkedCall` for the resume semantics.

    See Also
    --------
    ChunkPlan : Planning shape (axes, partitioning, passthrough).
    ChunkedCall : Per-chunk execution and resume semantics.
    """

    def decorator(
        fetch: _Fetch[dict[str, Any]],
    ) -> Callable[..., tuple[pd.DataFrame, Any]]:
        @functools.wraps(fetch)
        def wrapper(
            args: dict[str, Any],
            *,
            finalize: _Finalize = _passthrough_result,
        ) -> tuple[pd.DataFrame, Any]:
            return chunked_call(
                args,
                fetch,
                build_request=build_request,
                url_limit=url_limit,
                adapter=adapter,
                finalize=finalize,
            ).resume()

        return wrapper

    return decorator
