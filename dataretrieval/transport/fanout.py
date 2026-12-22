"""Bounded, resumable fan-out execution over a plan of chunks.

A fan-out executes the chunks one logical query was split into: a Water Data /
NGWMN query whose URL exceeds the server's byte limit, split along its
multi-value axes by :class:`dataretrieval.ogc.planning.ChunkPlan`; or a Water
Use query naming several locations, which the NWDC accepts only one at a time.

This module is responsible only for distribution: concurrency bounded by a semaphore,
per-attempt retry, deterministic precedence among failures, sparse completion tracking,
and resume. It names no protocol concept. An adapter supplies a :class:`FanOutPlan`
(whatever structure it divided into, if any) and an ``async def fetch(item) -> (df,
response)``. Dividing a query is protocol-specific and is defined in OGC; distributing
the pieces is protocol-neutral and is defined here. That split is ADR 0008.

Concurrency: :meth:`FanOut._run` dispatches every pending chunk under one
``asyncio.gather`` sharing a single ``httpx2.AsyncClient``. An
``asyncio.Semaphore`` caps the chunks in flight at ``N``; the client's
connection pool is only sized to match (ADR 0008). The ``concurrency`` setting
resolves ``N`` (a ``configure()`` block, then ``API_USGS_CONCURRENT``, then the
config file, and per adapter as well as package-wide): an integer N > 1 allows N
chunks in flight; ``1`` forces sequential dispatch; the literal ``unbounded``
removes the cap. ``N`` bounds only how many of a query's chunks are in flight at
once, a client-side trade-off between open connections and fan-out latency. It
does not affect the API rate limit: a fanned-out call issues the same number of
chunks regardless of ``N``, so ``N`` changes their timing. The USGS API
rate-limits by volume over time (HTTP 429); set ``API_USGS_PAT`` to raise that
quota. The default of 32 is a conservative cap that keeps connection use low.
The fan-out runs in a short-lived worker thread (an ``anyio`` blocking portal),
so it works whether or not the caller is already inside an event loop (Jupyter /
IPython / async apps).

Retries: each chunk is retried on a transient failure (429, 5xx, connect/read timeout)
with exponential backoff + full jitter, applying a server ``Retry-After`` when present.
The ``retries`` setting caps them (default 4; ``0`` disables), resolved through the same
chain and scopable per adapter. A ``Retry-After`` longer than the per-call ceiling is
raised as a resumable interruption.

Interruption: any transient failure partway is raised as a
:class:`~dataretrieval.interruptions.FanOutInterrupted` subclass with ``.call``, a
:class:`FanOut` handle that keeps the already-completed chunk state. Call
``.call.resume()`` once the underlying condition has ended; only the still-pending
chunks are re-issued.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import (
    Awaitable,
    Callable,
    Collection,
    Iterable,
    Iterator,
    Sequence,
)
from datetime import timedelta
from typing import Any, Generic, Protocol, TypeVar, cast

import httpx2
import pandas as pd
from anyio.from_thread import start_blocking_portal

from dataretrieval import configuration as _configuration
from dataretrieval import progress as _progress
from dataretrieval._ambient import Ambient
from dataretrieval.combining import (
    _combine_chunk_frames,
    _combine_chunk_responses,
)
from dataretrieval.interruptions import (
    FanOutInterrupted,
    _bind,
    _classify_chunk_error,
    _walk_causes,
)
from dataretrieval.transport.http import network_error, open_async_client
from dataretrieval.transport.retry import _NO_RETRY, RetryPolicy
from dataretrieval.transport.retry import retry_async as _retry

#: One chunk's description, in the form the adapter's ``fetch`` accepts. The
#: executor never inspects it (see :class:`FanOutPlan`).
_Chunk = TypeVar("_Chunk")
#: The same thing in :class:`FanOutPlan`, where it is only ever produced by the plan.
#: Covariant so a ``list[httpx2.Request]`` satisfies a plan of any supertype, the way
#: ``Iterable`` is covariant for the same reason.
_ChunkCo = TypeVar("_ChunkCo", covariant=True)

# The fan-out concurrency cap resolves through
# :func:`dataretrieval.configuration.concurrency`, which defines the setting's name, its
# grammar (``1`` sequential, >1 bounded, ``unbounded`` uncapped) and its built-in
# default. Naming any of those here too would let this module and the chain define a
# value differently.


# ---------------------------------------------------------------------------
# The plan contract
# ---------------------------------------------------------------------------


class FanOutPlan(Protocol[_ChunkCo]):
    """
    The contract a plan satisfies for a fan-out to execute it.

    A **plan** is defined in ``CONTEXT.md``. This protocol defines only that
    enumeration. ``len`` must equal the number of items iteration yields, and
    iteration must repeat the same items in the same order, since
    :meth:`FanOut.resume` keys completed work by position. The item type is
    whatever an adapter's own ``fetch`` accepts. This executor passes each item
    through unchanged and never inspects it, so the OGC getters yield kwargs
    dicts while Water Use yields ready :class:`httpx2.Request` objects. The
    query's ``canonical_url`` is not part of the plan; it is an argument to
    :class:`FanOut`.

    :class:`~dataretrieval.ogc.planning.ChunkPlan` is *a* plan, and so is a
    plain ``list`` of requests. The contract uses the standard ``len`` and
    iteration protocols (ADR 0008).
    """

    def __len__(self) -> int: ...

    def __iter__(self) -> Iterator[_ChunkCo]: ...


# ---------------------------------------------------------------------------
# Shared per-call client
# ---------------------------------------------------------------------------

# The per-call ``httpx2.AsyncClient``, set for the duration of
# ``FanOut._run`` so paginated-loop helpers reuse the same connection pool
# across every chunk. ``None`` outside a fan-out; paginated helpers then
# open their own short-lived client. A plain ContextVar-backed ambient rather
# than a parameter, because the fetch closure an adapter injects is often several
# frames below the code that opens the client.
_active_client: Ambient[httpx2.AsyncClient | None] = Ambient("_fanout_client", None)


def active_client() -> httpx2.AsyncClient | None:
    """
    Return the fan-out's currently set client, or ``None``.

    Used by paginated-loop helpers to reuse the per-call connection pool.

    Returns
    -------
    httpx2.AsyncClient or None
        The client set for the duration of a :meth:`FanOut._run`;
        ``None`` outside one.
    """
    return _active_client.get()


def empty_response(
    status: int,
    url: str,
    headers: httpx2.Headers | None = None,
    elapsed: timedelta | None = None,
) -> httpx2.Response:
    """A response with empty content, for a fetch to return to the executor.

    The executor keeps every completed item's response until the run ends,
    but its aggregation reads only status, headers, elapsed time, and URL --
    never the body. A fetch that downloads a file returns this response so a
    large run does not hold every file in memory. Without ``elapsed``, the
    aggregate's ``_safe_elapsed`` counts the item as taking no time.
    """
    response = httpx2.Response(
        status, headers=headers, request=httpx2.Request("GET", url)
    )
    if elapsed is not None:
        response.elapsed = elapsed
    return response


# ---------------------------------------------------------------------------
# Type aliases for the FanOut contract
# ---------------------------------------------------------------------------

# The per-chunk fetcher an adapter injects and ``FanOut`` calls: an
# ``async def fetch(item) -> (df, response)``, where ``item`` is whatever the
# adapter's plan yields.
_Fetch = Callable[[_Chunk], Awaitable[tuple[pd.DataFrame, httpx2.Response]]]

# Caller-supplied transform applied to the combined result, so a resumed call
# returns the same shape as an un-interrupted one. This keeps the executor
# generic: the OGC getters inject their post-processing (type coercion, column
# arrangement, ``BaseMetadata``) through ``_finalize_ogc``. The default is
# identity.
_Finalize = Callable[[pd.DataFrame, httpx2.Response], tuple[pd.DataFrame, Any]]


def _passthrough_result(
    frame: pd.DataFrame, response: httpx2.Response
) -> tuple[pd.DataFrame, Any]:
    """Default :data:`_Finalize`: return the raw combined pair unchanged."""
    return frame, response


class FanOut(Generic[_Chunk]):
    """
    Stateful handle for a fanned-out call.

    Keeps the in-flight state (per-chunk frames and responses) and the
    async fetcher. A single :meth:`resume` entry point runs the call
    from its current state to completion, used both for the first
    invocation and for subsequent retries after a
    :class:`~dataretrieval.interruptions.FanOutInterrupted`.

    :meth:`_run` gathers every pending chunk over one shared
    :class:`httpx2.AsyncClient`, applies the failure-precedence rules, and
    combines; :meth:`resume` runs it through an ``anyio`` blocking
    portal so it works whether or not the caller is already inside an
    event loop. Concurrency is bounded by a per-run ``asyncio.Semaphore``
    (see :meth:`_run`), so sequential dispatch
    (``API_USGS_CONCURRENT=1``) is a gather with a semaphore of one.

    A ``FanOut`` is created internally when an adapter executes a plan;
    callers obtain it from ``FanOutInterrupted.call`` on the exception raised
    by a failure partway through.

    :meth:`resume` is idempotent: :meth:`_run` iterates the plan
    (deterministic order) and skips
    any index whose result is already in ``self._chunks``. The
    completion set is a sparse ``dict[int, (df, response)]`` so the
    gather can record non-contiguous completions (e.g. indices [0, 2, 5]
    after siblings [1, 3, 4] failed) and a subsequent ``resume`` only
    re-issues the missing indices.

    Parameters
    ----------
    plan : FanOutPlan
        The chunks to execute: anything sized and iterable, from a
        :class:`~dataretrieval.ogc.planning.ChunkPlan` to a plain ``list`` of
        pre-built requests.
    fetch : Callable
        ``async def`` that issues a single chunk, given one item from
        ``plan``, and returns ``(frame, response)``.
    client_options : dict, optional
        Extra ``httpx2.AsyncClient`` options for the shared client this run
        opens (e.g. ``{"verify": False}``).
    default_concurrent : int, optional
        This adapter's preferred in-flight cap for when nothing is
        configured. Any resolved ``concurrency`` outranks it. Defaults to 32.
    canonical_url : str or None, optional
        URL identifying the query as a whole, restored onto the combined
        response so the caller sees the request they made rather than
        whichever chunk completed last. Also the destination
        :meth:`resume` labels its progress line with.
    service : str or None, optional
        Display name of what is being retrieved (e.g. ``"daily"``,
        ``"nwdc"``), used to label the progress line :meth:`resume`
        opens. ``None`` leaves the progress line unlabeled.

    Attributes
    ----------
    plan : FanOutPlan
        The plan being run. It only grows, through :meth:`add`.
    fetch : Callable
        The async per-chunk fetch function.
    finalize : Callable
        Transform applied to the combined result (see :data:`_Finalize`) at the terminal
        :meth:`_run` return, so a completed call yields the caller's finished shape. The
        ``partial_*`` accessors skip it and return the raw frame and response. A
        ``finalize`` may send requests of its own. If those are interrupted, the
        interruption is bound to this call, so ``exc.call.resume()`` runs
        ``finalize`` again and returns the finished shape. Its
        ``completed_chunks`` and ``total_chunks`` still count the requests
        ``finalize`` sent, and its partial frame is this call's.
    partial_frame : pandas.DataFrame
        Raw combined frame of completed chunks (live; recomputed per access).
        Not finalized; call :meth:`resume` for the finished shape.
    partial_response : httpx2.Response or None
        Raw aggregate response (canonical URL restored), or ``None`` when
        nothing has completed yet (live; recomputed per access).
    """

    def __init__(
        self,
        plan: FanOutPlan[_Chunk],
        fetch: _Fetch[_Chunk],
        retry_policy: RetryPolicy = _NO_RETRY,
        finalize: _Finalize = _passthrough_result,
        client_options: dict[str, Any] | None = None,
        default_concurrent: int = _configuration.DEFAULT_CONCURRENCY,
        *,
        canonical_url: str | None = None,
        service: str | None = None,
        adapter: str | None = None,
    ) -> None:
        self.plan = plan
        self.fetch = fetch
        self.retry_policy = retry_policy
        self.finalize = finalize
        self.canonical_url = canonical_url
        # Label for the progress line :meth:`resume` opens. It is here, next to
        # ``canonical_url``, because this class emits the progress events (see
        # :meth:`resume`).
        self.service = service
        # Which adapter's settings this run resolves, so a ``[ngwmn]`` table
        # or an ``NgwmnConfiguration`` applies only to NGWMN calls. Distinct from
        # ``service`` above, which is a *display label* for the progress line
        # and is variously a collection name or prose. ``None`` resolves
        # package-wide. See ADR 0010.
        self.adapter = adapter
        # This service's preferred cap for when nothing is configured. Resolved at
        # resume time, so a setting made after this call was built still applies.
        # Anything the chain resolves outranks it; see
        # :func:`dataretrieval.configuration.concurrency` for why a service preference
        # must not override an explicit setting.
        self.default_concurrent = default_concurrent
        # Extra ``httpx2.AsyncClient`` options merged into the shared client this
        # run opens (``verify`` for the Water Use ``ssl_check`` flag, say). The
        # executor opens and closes the client, so an adapter with a per-call
        # client requirement has to pass it in, because opening its own would
        # bypass the shared connection pool. Empty for OGC, which exposes no such flag.
        self.client_options = client_options or {}
        # No ambient state is snapshotted here. Everything a chunk rebuild needs
        # (base URL, dialect, row cap for the OGC getters) is closed over by the
        # adapter's ``fetch``/plan, so a *later* ``exc.call.resume()``, invoked
        # after the originating call returned, rebuilds chunks against the
        # values the call was created with without this executor storing adapter
        # state. Completed (frame, response) pairs keyed by sub-args index;
        # sparse (gathered chunks complete out of order; see class docstring).
        # ``_run``'s ``track`` closure is the only writer, so ``dict`` insertion
        # order is completion order (relied on by :meth:`_combine_raw`).
        self._chunks: dict[int, tuple[pd.DataFrame, httpx2.Response]] = {}

    def add(self, items: Iterable[_Chunk]) -> None:
        """Append chunks to the plan, for the next :meth:`resume` to run.

        Completed work is keyed by position, so what is already done is kept.
        """
        self.plan = [*self.plan, *items]

    def discard(self, items: Collection[_Chunk]) -> None:
        """Empty the kept frames of ``items``, whose rows the result must omit."""
        for index, item in enumerate(self.plan):
            if index in self._chunks and item in items:
                self._chunks[index] = (pd.DataFrame(), self._chunks[index][1])

    def wrap_failure(self, exc: BaseException) -> FanOutInterrupted | None:
        """
        Build the matching :class:`FanOutInterrupted`, with this call on ``.call``,
        when ``exc`` is a recognized transient transport failure; return ``None`` for
        unrecognized failures so the caller can re-raise. Encapsulates the
        classify-then-instantiate-with-call-state sequence so
        :class:`FanOut`'s private fields stay private.

        Parameters
        ----------
        exc : BaseException
            The exception raised by a chunk.

        Returns
        -------
        FanOutInterrupted or None
            The matching :class:`FanOutInterrupted` subclass, with this call on
            ``.call``, for a recognized transient failure; ``None`` otherwise.
        """
        classification = _classify_chunk_error(exc)
        if classification is None:
            return None
        interrupted_class, retry_after = classification
        return interrupted_class(
            completed_chunks=self.completed_chunks,
            total_chunks=len(self.plan),
            call=self,
            retry_after=retry_after,
            cause=exc,
        )

    def _normalize_failure(self, exc: BaseException) -> BaseException:
        """Map an explicitly caused transport failure into the public taxonomy."""
        for current in _walk_causes(exc):
            if isinstance(current, httpx2.TransportError):
                wrapped = network_error(
                    self.canonical_url or "unknown service", current
                )
                wrapped.__cause__ = current
                return wrapped
        return exc

    @property
    def completed_chunks(self) -> int:
        """Number of chunks completed so far."""
        return len(self._chunks)

    def _combine_raw(self) -> tuple[pd.DataFrame, httpx2.Response]:
        """Assemble the raw ``(frame, response)`` from completed chunks,
        before :attr:`finalize` runs.

        Frames concatenate in sub-args *index* order (``sorted`` keys:
        deterministic, independent of concurrent completion order). The
        aggregated response takes its headers from the response with the
        lowest reported ``x-ratelimit-remaining`` value. If no response
        reports that header, it falls back to the last completed response;
        ``self._chunks`` preserves completion order because the ``track``
        closure in :meth:`_run` is its only writer.

        Returns
        -------
        tuple of (pandas.DataFrame, httpx2.Response)
            The concatenated frame and the aggregated response, before
            :attr:`finalize` is applied.
        """
        return self._combine_frames(), self._combine_responses()

    def _combine_frames(self) -> pd.DataFrame:
        """Combine completed frames in deterministic chunk order."""
        return _combine_chunk_frames([self._chunks[i][0] for i in sorted(self._chunks)])

    def _combine_responses(self) -> httpx2.Response:
        """Aggregate completed responses under the canonical request URL."""
        responses = [response for _, response in self._chunks.values()]
        return _combine_chunk_responses(responses, self.canonical_url)

    @property
    def partial_frame(self) -> pd.DataFrame:
        """
        Raw combined frame of chunks that have completed so far.

        Live: recomputed on each access so it returns the current state across
        resume attempts. It is the *raw* combined frame (``_combine_frames``),
        not the finalized result, because it is a side-effect-free snapshot for
        inspecting partial progress, with no network I/O. Reading it (or
        building a :class:`FanOutInterrupted` around it) never triggers
        ``finalize`` work, which for OGC getters includes a schema network
        fetch on an empty frame. Use ``call.resume()`` for the finalized
        result.

        Returns
        -------
        pandas.DataFrame
            Combined frame of completed chunks, or an empty
            ``DataFrame`` when nothing has completed.
        """
        return self._combine_frames() if self._chunks else pd.DataFrame()

    @property
    def partial_response(self) -> httpx2.Response | None:
        """
        Raw aggregate response with the canonical URL restored to the
        user's full original query.

        Live: recomputed on each access. Like :attr:`partial_frame`, this is
        the *raw* aggregate (an :class:`httpx2.Response`), not the finalized
        result, so inspecting it is side-effect-free.

        Returns
        -------
        httpx2.Response or None
            Aggregated response when at least one chunk has
            completed, ``None`` otherwise.
        """
        return self._combine_responses() if self._chunks else None

    def _pending(self) -> Iterator[tuple[int, _Chunk]]:
        """
        Yield ``(index, item)`` for chunks not yet completed.

        Iterates the plan in its deterministic order and skips any index
        already in ``self._chunks``. :meth:`_run` uses this to run only the
        chunks not yet completed, which makes resume idempotent.
        """
        for index, item in enumerate(self.plan):
            if index not in self._chunks:
                yield index, item

    def resume(self) -> tuple[pd.DataFrame, Any]:
        """
        Run the call to completion and return the combined result.

        Opens the progress line for the run and runs :meth:`_run` through
        an ``anyio`` blocking portal (a short-lived worker thread), so it
        works whether or not the caller is already inside an event loop
        (Jupyter / IPython / async apps). The portal copies the calling
        context, so the active progress reporter is still visible to
        the chunks.

        This executor emits progress events, so it also opens and closes the
        reporter. An adapter that runs a ``FanOut`` gets the progress line without a
        separate ``with progress_context(...)`` block. A reporter already
        active (a nested getter, or a caller's own context) is reused
        unchanged.

        Idempotent: only chunks whose index isn't already in
        ``self._chunks`` are re-issued. Item order is the plan's own and
        is deterministic, so a partial completion (sparse indices)
        resumes with the same items.

        Returns
        -------
        df : pandas.DataFrame
            Combined data from every successful chunk.
        response
            The finalized aggregate: a raw :class:`httpx2.Response`
            (canonical URL, headers from the response with the lowest reported
            remaining quota, and summed response elapsed durations) by default,
            or whatever :attr:`finalize` produces (e.g. ``BaseMetadata`` for
            the OGC getters).

        Raises
        ------
        FanOutInterrupted
            On a transient failure partway through (429, 5xx, or a bare transport
            error): :class:`~dataretrieval.interruptions.QuotaExhausted` for 429,
            :class:`~dataretrieval.interruptions.ServiceInterrupted` for the rest. The
            resumable handle is on ``exc.call``; wait for the underlying condition to
            end and call ``exc.call.resume()`` again.
        """
        # Open the progress line here, in the *calling* context, so an outer reporter (a
        # nested getter, or the caller's own ``progress_context``) is found and
        # reused; a run that finds none gets a new progress line, which makes a resume
        # long after the interruption report progress.
        # ``start_blocking_portal`` copies this calling context into its worker
        # thread, so the active reporter is visible to the chunks. Chunk-rebuild
        # state (base URL, dialect, row cap) is stored in the adapter's ``fetch``
        # closure, so no construction-time snapshot is needed for a resume
        # invoked after the originating call returned (see ``__init__``).
        with _progress.progress_context(
            service=self.service, target_url=self.canonical_url
        ):
            # Resolve concurrency here, per run. It is the only setting a caller
            # changes *while* retrying (the documented recovery from
            # QuotaExhausted is to wait and re-issue at lower concurrency), so a
            # ``configure()`` block entered between the interruption and the
            # resume must take precedence.
            concurrency = _configuration.concurrency(
                self.default_concurrent, adapter=self.adapter
            )
            with start_blocking_portal() as portal:
                # ``portal.call`` returns ``Any`` because ``functools.partial``
                # erases ``_run``'s return type; restore the declared tuple.
                return cast(
                    "tuple[pd.DataFrame, Any]",
                    portal.call(functools.partial(self._run, concurrency)),
                )

    def _handle_gather_failures(
        self, results: list[tuple[pd.DataFrame, httpx2.Response] | BaseException]
    ) -> None:
        """Apply failure-precedence rules to gather results.

        Failure precedence, in order:

        1. Cancellation / interrupt signals (``CancelledError``,
           ``KeyboardInterrupt``, ``SystemExit``; all non-``Exception``)
           propagate unmodified; wrapping them as a transient would suppress
           the user's stop signal.
        2. A non-transient failure (a programming error, one
           ``wrap_failure`` does not recognize) is raised unwrapped, so it is not masked
           by a resumable handle for a transient sibling that completed later.
        3. Only when every failure is a recognized transient is the first raised as a
        resumable ``FanOutInterrupted``.

        ``wrap_failure`` is called only for the failure that is raised.
        Calling it per failure would snapshot the combined frame N times (a
        full concat over every completed chunk) and discard all but one,
        which happens whenever a batch of chunks fails together.

        Raises
        ------
        FanOutInterrupted
            When all failures are recognized transients.
        BaseException
            Non-``Exception`` signals or non-transient failures.
        """
        failures = [r for r in results if isinstance(r, BaseException)]
        for exc in failures:
            if not isinstance(exc, Exception):
                raise exc
        for exc in failures:
            if _classify_chunk_error(exc) is None:
                raise self._normalize_failure(exc)
        if not failures:
            return
        first_transient = failures[0]
        interrupted = self.wrap_failure(first_transient)
        if interrupted is None:
            # Unreachable: classified as transient above.
            raise self._normalize_failure(first_transient)
        raise interrupted from first_transient

    async def _run(self, max_concurrent: int | None) -> tuple[pd.DataFrame, Any]:
        """
        Gather every pending chunk over one shared
        :class:`httpx2.AsyncClient` and return the combined, finalized result.

        Pending chunks (:meth:`_pending`) fan out under
        ``asyncio.gather`` with ``return_exceptions=True`` so completed
        chunks are kept after a sibling's transient failure. On a
        recognized transient (:class:`~dataretrieval.exceptions.RateLimited`,
        :class:`~dataretrieval.exceptions.ServiceUnavailable`, or a bare
        ``httpx2.HTTPError`` / ``httpx2.InvalidURL``) a :class:`FanOutInterrupted`
        subclass is raised with ``self`` on ``.call``; ``exc.call.resume()`` then
        re-issues only the unfinished indices through this same runner.

        The gather dispatches every pending chunk at once, but an
        ``asyncio.Semaphore`` caps the number of concurrent fetches at
        ``N = max_concurrent``: ``None`` removes the cap, ``N=1`` runs them
        one at a time. The connection pool is sized to the same ``N``
        (``httpx2.Limits(max_connections=N, max_keepalive_connections=N)``)
        so the in-flight fetches reuse keepalive connections.

        The semaphore, not the pool, is the throttle (ADR 0008). Chunks that
        wait at the semaphore stay out of the pool, so the pool timeout expires
        only for a connection that is stuck.

        The shared client is set on :data:`_active_client` so
        the paginated-loop helpers reuse its connection pool.

        Parameters
        ----------
        max_concurrent : int or None
            Maximum chunks in flight (the semaphore value, and the
            connection-pool size). ``None`` removes the cap.

        Returns
        -------
        df : pandas.DataFrame
            Combined data from every chunk.
        response
            The finalized aggregate: a raw :class:`httpx2.Response`
            (canonical URL, headers from the response with the lowest reported
            remaining quota, and summed response elapsed durations) by default,
            or whatever :attr:`finalize` produces.

        Raises
        ------
        FanOutInterrupted
            On a transient chunk failure. ``.call`` is ``self``,
            with the sparse completed chunks; ``.call.resume()``
            re-issues the unfinished ones.
        """
        # At httpx2's default client limits (``max_connections=100``, keepalive 20),
        # the pool would limit a wider cap, or would open and close connections
        # repeatedly by keeping too few alive. ``unbounded``
        # (``max_concurrent=None``) is a cap equal to the plan total (a semaphore
        # that can never block), so the semaphore path is the only code path.
        limits = httpx2.Limits(
            max_connections=max_concurrent, max_keepalive_connections=max_concurrent
        )
        semaphore = asyncio.Semaphore(
            len(self.plan) if max_concurrent is None else max_concurrent
        )

        async with open_async_client(limits=limits, **self.client_options) as client:
            with _active_client(client):
                reporter = _progress.current()
                if reporter is not None:
                    reporter.set_chunks(len(self.plan))

                async def track(
                    index: int, item: _Chunk
                ) -> tuple[pd.DataFrame, httpx2.Response]:
                    """One chunk (with retry) + result-store + progress update."""
                    result = await _retry(
                        lambda: self.fetch(item), self.retry_policy, gate=semaphore
                    )
                    self._chunks[index] = result
                    if reporter is not None:
                        # Chunks finish out of order under gather, so report the
                        # completed count rather than a positional index.
                        reporter.start_chunk(self.completed_chunks)
                    return result

                # Dispatch every pending chunk concurrently; the
                # semaphore (held by ``_retry`` per attempt) is the only throttle.
                # ``return_exceptions`` keeps completed pairs after a sibling
                # fails, so partial state stays recoverable via :meth:`resume`.
                results = await asyncio.gather(
                    *(track(index, item) for index, item in self._pending()),
                    return_exceptions=True,
                )
                self._handle_gather_failures(results)

        try:
            return self.finalize(*self._combine_raw())
        except FanOutInterrupted as e:
            _bind(e, self)
            raise


class JointFanOut(FanOut[tuple[FanOut[Any], int, Any]]):
    """The pending chunks of several calls, under one concurrency cap.

    For calls that do not depend on each other. Each chunk is fetched by the call
    it belongs to, which keeps the result, so afterwards every call is complete
    and its own :meth:`~FanOut.resume` returns its finished shape without a
    request. ``finalize`` runs once all of them are.

    Parameters
    ----------
    calls : sequence of FanOut
        The calls, in the order their chunks start.
    rows : FanOut
        The call whose rows are this one's frame. It need not be in ``calls``.
        Its settings and labels are used too.
    finalize : Callable
        As for :class:`FanOut`; the frame it receives is ``rows``'s.
    """

    def __init__(
        self, calls: Sequence[FanOut[Any]], *, rows: FanOut[Any], finalize: _Finalize
    ) -> None:
        self.rows = rows
        super().__init__(
            [(call, index, item) for call in calls for index, item in call._pending()],
            self._fetch_for_call,
            rows.retry_policy,
            finalize,
            rows.client_options,
            rows.default_concurrent,
            canonical_url=rows.canonical_url,
            service=rows.service,
            adapter=rows.adapter,
        )

    async def _fetch_for_call(
        self, chunk: tuple[FanOut[Any], int, Any]
    ) -> tuple[pd.DataFrame, httpx2.Response]:
        call, index, item = chunk
        call._chunks[index] = result = await call.fetch(item)
        return result

    def _combine_frames(self) -> pd.DataFrame:
        return self.rows._combine_frames()


__all__ = [
    "FanOut",
    "FanOutPlan",
    "JointFanOut",
    "active_client",
    "empty_response",
]
