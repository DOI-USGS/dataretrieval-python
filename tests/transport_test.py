"""Component tests for the internal service-neutral transport layer."""

from __future__ import annotations

import asyncio
import datetime
import itertools
import socket
from typing import Any
from unittest import mock

import httpx2
import pandas as pd
import pytest

import dataretrieval.exceptions as exceptions
import dataretrieval.transport.liveness as liveness
import dataretrieval.transport.retry as retry
from dataretrieval._querying import _raise_for_status
from dataretrieval.exceptions import (
    ConfigurationError,
    DataRetrievalError,
    HTTPError,
    NetworkError,
    RateLimited,
    ServiceUnavailable,
    UnsafeURL,
)
from dataretrieval.transport.fanout import FanOut
from dataretrieval.transport.http import get, open_async_client
from dataretrieval.transport.links import resolve_next_url
from dataretrieval.transport.pagination import paginate


def _response(
    status: int = 200, *, url: str = "https://example.test/page"
) -> httpx2.Response:
    return httpx2.Response(status, request=httpx2.Request("GET", url))


def test_paginate_follows_cursor_and_aggregates_response() -> None:
    first = _response(url="https://example.test/page/1")
    second = _response(url="https://example.test/page/2")
    first.headers["x-ratelimit-remaining"] = "9"
    second.headers["x-ratelimit-remaining"] = "8"
    client = mock.AsyncMock(spec=httpx2.AsyncClient)
    client.send.return_value = first
    client.get.return_value = second

    cursors = {str(first.url): "next", str(second.url): None}

    def parse(response: httpx2.Response) -> tuple[pd.DataFrame, str | None]:
        return pd.DataFrame({"value": [str(response.url)]}), cursors[str(response.url)]

    async def follow(cursor: str, session: httpx2.AsyncClient) -> httpx2.Response:
        assert cursor == "next"
        return await session.get("https://example.test/page/2")

    frame, response = asyncio.run(
        paginate(
            httpx2.Request("GET", first.url),
            parse_response=parse,
            follow_up=follow,
            raise_for_status=_raise_for_status,
            client=client,
        )
    )

    assert frame["value"].tolist() == [str(first.url), str(second.url)]
    assert response.url == first.url
    assert response.headers["x-ratelimit-remaining"] == "8"


def test_paginate_stops_on_repeated_cursor_and_respects_row_cap() -> None:
    first = _response(url="https://example.test/page/1")
    second = _response(url="https://example.test/page/2")
    client = mock.AsyncMock(spec=httpx2.AsyncClient)
    client.send.return_value = first
    client.get.return_value = second

    def parse(response: httpx2.Response) -> tuple[pd.DataFrame, str]:
        return pd.DataFrame({"value": [1, 2]}), "same-cursor"

    async def follow(cursor: str, session: httpx2.AsyncClient) -> httpx2.Response:
        return await session.get(str(second.url))

    frame, _ = asyncio.run(
        paginate(
            httpx2.Request("GET", first.url),
            parse_response=parse,
            follow_up=follow,
            raise_for_status=_raise_for_status,
            client=client,
            row_cap=3,
        )
    )

    assert frame["value"].tolist() == [1, 2, 1]
    assert client.get.await_count == 1


def test_retry_sync_retries_transient_then_succeeds(monkeypatch) -> None:
    attempts = 0
    slept: list[float] = []
    monkeypatch.setattr(retry.time, "sleep", slept.append)

    def operation() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ServiceUnavailable("temporary")
        return "ok"

    result = retry.retry_sync(
        operation,
        retry.RetryPolicy(max_retries=1, base_backoff=0, max_backoff=0),
    )

    assert result == "ok"
    assert attempts == 2
    assert slept == [0]


def test_retry_sync_honors_cap_and_does_not_catch_cancellation(monkeypatch) -> None:
    sleep = mock.Mock()
    monkeypatch.setattr(retry.time, "sleep", sleep)
    policy = retry.RetryPolicy(max_retries=2, retry_after_cap=60)

    with pytest.raises(RateLimited):
        retry.retry_sync(
            lambda: (_ for _ in ()).throw(RateLimited("later", retry_after=61)),
            policy,
        )
    sleep.assert_not_called()

    with pytest.raises(KeyboardInterrupt):
        retry.retry_sync(
            lambda: (_ for _ in ()).throw(KeyboardInterrupt()),
            policy,
        )


def test_shared_status_mapping_preserves_retry_after() -> None:
    response = httpx2.Response(
        429,
        headers={"Retry-After": "2.5"},
        request=httpx2.Request("GET", "https://example.test"),
    )
    with pytest.raises(RateLimited) as exc_info:
        _raise_for_status(response)
    assert exc_info.value.retry_after == 2.5


def test_sync_bridge_runs_async_operation() -> None:
    """A one-item fan-out is the package's only path from sync to async code.

    Every retrieval path now enters through ``FanOut``, so a single request
    with nothing to chunk still reaches the network from synchronous caller
    code through the executor's blocking portal.
    """
    frame = pd.DataFrame({"value": ["ok"]})
    response = _response()

    async def operation(item: str) -> tuple[pd.DataFrame, httpx2.Response]:
        assert item == "only"
        return frame, response

    returned, aggregated = FanOut(["only"], operation).resume()

    assert returned["value"].tolist() == ["ok"]
    assert aggregated is response


def test_retry_tunables_have_a_single_home() -> None:
    """Patching retry tunables must apply to the policy that reads them."""
    from dataretrieval import interruptions

    assert not [name for name in vars(interruptions) if name.startswith("_RETRY")]


def test_parse_retry_after_accepts_http_date() -> None:
    """A date in the future is applied; one already past is not a value.

    Read literally an elapsed date says "retry now", but the likelier cause is
    our clock running ahead of the server's, and acting on it would re-send
    almost immediately against a service that just named a delay.
    """
    soon = datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=30)
    parsed = exceptions.parse_retry_after(soon.strftime("%a, %d %b %Y %H:%M:%S GMT"))
    assert parsed is not None and 0 < parsed <= 30

    assert exceptions.parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT") is None
    assert exceptions.parse_retry_after("not-a-date") is None
    # Delta-seconds is clock-independent, so a literal 0 stays an instruction.
    assert exceptions.parse_retry_after("0") == 0.0


@pytest.mark.parametrize(
    ("header", "seconds"),
    [
        # Absent or blank is no quota signal, so the caller uses its own retry
        # policy; a misleading 0 would re-send at once.
        (None, None),
        ("", None),
        ("   ", None),
        ("120", 120.0),
        ("42.5", 42.5),
        ("  30  ", 30.0),
        # A negative delta means retry now. Passed on, it would reach
        # ``time.sleep`` and raise ``ValueError``, so it is clamped at the source.
        ("-10", 0.0),
        ("-0.5", 0.0),
    ],
)
def test_parse_retry_after_reads_delta_seconds(
    header: str | None, seconds: float | None
) -> None:
    assert exceptions.parse_retry_after(header) == seconds


def test_both_retry_after_forms_are_honored_alike() -> None:
    """The two header forms mean the same thing and must behave the same.

    Discarding an over-long date value (returning ``None``) made the client retry
    sooner against a service that named a long delay, and dropped the number
    the caller needs from ``.retry_after``.
    """
    far_future = datetime.datetime.now(datetime.UTC) + datetime.timedelta(minutes=30)
    header = far_future.strftime("%a, %d %b %Y %H:%M:%S GMT")

    parsed = exceptions.parse_retry_after(header)
    assert parsed is not None and 1750 < parsed <= 1800
    assert exceptions.parse_retry_after("1800") == 1800.0
    # Either form, over the cap, stops the retry.
    policy = retry.RetryPolicy(max_retries=4)
    assert not policy.should_retry(attempt=1, retry_after=parsed)
    assert not policy.should_retry(attempt=1, retry_after=1800.0)


def test_elapsed_retry_after_still_backs_off() -> None:
    """A ``Retry-After`` of zero must not become a zero-delay re-send."""
    policy = retry.RetryPolicy(base_backoff=0.5, max_backoff=30.0)

    assert policy.backoff(attempt=1, retry_after=0.0) > 0.0
    # The jitter is bounded by max_backoff. Keying it to this attempt's exponential
    # ceiling made it zero whenever base_backoff was zero, when a value of 0 would
    # become a zero-delay re-send.
    assert retry.RetryPolicy(base_backoff=0.0).backoff(attempt=1, retry_after=0.0) > 0.0
    # A server-named delay is applied, plus a small decorrelating offset so
    # concurrent chunks given the same value do not all retry together,
    # and never enough to push the wait past the policy's own bounds.
    assert 5.0 < policy.backoff(attempt=1, retry_after=5.0) <= 6.0
    # A value already at the cap is never extended past it, because the jitter would
    # otherwise make the wait longer than any bound the policy declares.
    at_cap = policy.backoff(attempt=8, retry_after=policy.retry_after_cap)
    assert at_cap == policy.retry_after_cap


def _dns_failure(errno: int) -> NetworkError:
    """A DNS failure shaped the way one reaches the retry loop.

    httpx2 and httpcore2 link their wrappers with ``__context__`` (implicit
    chaining), so a traversal following only explicit causes never reaches the
    ``gaierror``.
    """
    resolution_failed = socket.gaierror(errno, "name resolution failed")
    transport_failed = httpx2.ConnectError("name resolution failed")
    transport_failed.__context__ = resolution_failed
    wrapped = NetworkError("could not reach host")
    wrapped.__context__ = transport_failed
    return wrapped


def test_permanent_failures_are_not_retried() -> None:
    """Only failures a later attempt could succeed on are re-sent.

    The ``EAI_*`` values are platform-specific (``EAI_NONAME`` is 8 on
    macOS and -2 on Linux), so these must come from :mod:`socket`, or the
    test passes only on the platform it was written on.
    """
    assert retry._retryable(_dns_failure(socket.EAI_NONAME)) == (False, None)
    assert retry._retryable(httpx2.UnsupportedProtocol("no scheme")) == (False, None)
    assert retry._retryable(httpx2.ConnectTimeout("timed out")) == (True, None)


def test_temporary_name_resolution_is_still_retried() -> None:
    """``gaierror`` is not one condition: ``EAI_AGAIN`` means "try again".

    A resolver still starting, a VPN reconnect, or a laptop resuming from
    sleep all produce this code, and they are the failures retry exists for.
    """
    assert retry._retryable(_dns_failure(socket.EAI_AGAIN)) == (True, None)
    # An unrecognized code is retried too: one extra attempt is preferable to
    # abandoning a recoverable call.
    assert retry._retryable(_dns_failure(0)) == (True, None)


def test_resolver_failure_found_past_an_unrelated_explicit_cause() -> None:
    """The traversal follows both chain links.

    ``raise X from Y`` inside an ``except`` block leaves an explicit
    ``__cause__`` *and* an unrelated ``__context__`` on the same frame. Following
    only the cause takes the explicit branch and never reaches the
    ``gaierror``, so an unresolvable hostname spends the whole retry budget.
    """
    failure = _dns_failure(socket.EAI_NONAME)
    failure.__cause__ = ValueError("an unrelated explicit cause")

    assert retry._retryable(failure) == (False, None)

    # The traversal still distinguishes the temporary code on the same shape.
    temporary = _dns_failure(socket.EAI_AGAIN)
    temporary.__cause__ = ValueError("an unrelated explicit cause")
    assert retry._retryable(temporary) == (True, None)


def test_chain_walk_terminates_on_a_self_referential_cause() -> None:
    """A chain pointing back at itself must not hang the classifier."""
    looped = NetworkError("could not reach host")
    looped.__context__ = looped

    assert retry._retryable(looped) == (True, None)


def test_retryable_statuses_are_per_adapter() -> None:
    """A 500 means different things to different services, so the set differs.

    WQP responds to an over-large query with a 500 and StreamStats responds to
    out-of-network coordinates with one, so re-sending can never help there. The Water
    Data OGC API is a query interface where a 500 is a transient upstream failure, so
    the chunker keeps retrying those. Applying WQP's rationale to it would drop retries
    the chunked getters have always had.
    """
    rejected_query = ServiceUnavailable("bad query", status_code=500)
    gateway = ServiceUnavailable("bad gateway", status_code=502)

    # Default (Water Data chunker): every 5xx is retried.
    assert retry._retryable(rejected_query)[0]
    assert retry._retryable(gateway)[0]

    # One-shot adapters: only the gateway statuses.
    strict = retry._GATEWAY_STATUSES
    assert not retry._retryable(rejected_query, strict)[0]
    assert retry._retryable(gateway, strict)[0]
    assert retry._retryable(RateLimited("slow down", retry_after=1.0), strict) == (
        True,
        1.0,
    )
    # Never a plain client error, under either set.
    assert retry._retryable(HTTPError("not found", status_code=404)) == (False, None)


def test_stall_timeout_stops_a_silent_call(monkeypatch) -> None:
    """Retrying stops once a call has received nothing for the whole budget.

    Without this, a request that times out is retried until the attempts run
    out, turning one 60 s timeout into minutes of apparent hang. The first
    retry is exempt (see below), so a call that receives nothing stops after two
    attempts.
    """
    attempts = 0

    def operation() -> str:
        nonlocal attempts
        attempts += 1
        raise ServiceUnavailable("busy", status_code=503)

    # Every attempt appears to consume 100 s against a 60 s budget.
    clock = itertools.count(0.0, 100.0)
    monkeypatch.setattr(liveness.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(retry.time, "sleep", mock.Mock())

    with pytest.raises(ServiceUnavailable):
        retry.retry_sync(
            operation, retry.RetryPolicy(max_retries=4, stall_timeout=60.0)
        )

    assert attempts == 2, "first retry is exempt; the budget stops the rest"


def test_server_named_delay_does_not_consume_the_stall_budget(monkeypatch) -> None:
    """Applying ``Retry-After`` must not reduce a call's retries.

    The budget bounds time without data; a delay the service specified is not
    that. Counting it against the budget meant the longer the ``Retry-After``
    delay, the fewer retries the call got: with the shipped defaults a
    ``Retry-After: 30`` against a 60 s budget allowed exactly one retry no
    matter what ``API_USGS_RETRIES`` was set to, and gave no warning that retries
    were capped.
    """
    attempts = 0

    def operation() -> str:
        nonlocal attempts
        attempts += 1
        raise RateLimited("slow down", status_code=429, retry_after=30.0)

    # A clock that advances by exactly what we sleep, so the only thing that can
    # exhaust the budget is the server-named wait itself.
    now = 0.0

    def sleep(seconds: float) -> None:
        nonlocal now
        now += seconds

    monkeypatch.setattr(liveness.time, "monotonic", lambda: now)
    monkeypatch.setattr(retry.time, "sleep", sleep)

    with pytest.raises(RateLimited):
        retry.retry_sync(
            operation,
            retry.RetryPolicy(max_retries=4, stall_timeout=60.0, retry_after_cap=60.0),
        )

    assert attempts == 5, "a server-named wait costs the no-progress budget nothing"


def test_credited_wait_never_credits_past_the_present(monkeypatch) -> None:
    """A wait longer than the budget must not disable the budget.

    ``credit_wait`` moves the progress stamp forward; without a ceiling at
    "now", one long queue wait pushed it into the future, made
    ``elapsed_since_progress`` negative, and, since nothing ever reduces it,
    left that call exempt from the stall bound until it returned.
    """
    now = 0.0
    monkeypatch.setattr(liveness.time, "monotonic", lambda: now)
    policy = retry.RetryPolicy(stall_timeout=60.0)

    liveness.note_progress()
    liveness.credit_wait(300.0)  # a task queued past the whole budget
    assert liveness.elapsed_since_progress() == 0.0, "clamped to now, not negative"

    # Real time without data counts against the budget again.
    now = 200.0
    assert not policy.allows_wait(5, 30.0, liveness.elapsed_since_progress())


def test_arriving_pages_restart_the_stall_budget(monkeypatch) -> None:
    """A slow but productive download keeps restarting the budget."""
    now = 0.0
    monkeypatch.setattr(liveness.time, "monotonic", lambda: now)
    policy = retry.RetryPolicy(stall_timeout=60.0)

    liveness.note_progress()
    now = 100.0
    assert not policy.allows_wait(2, 0.5, liveness.elapsed_since_progress())

    liveness.note_progress()  # a page arrived
    assert policy.allows_wait(2, 0.5, liveness.elapsed_since_progress())


def test_bad_retry_environment_raises_a_catchable_error(monkeypatch) -> None:
    """A typo in the environment must not propagate as a bare ValueError.

    Every retrieval path builds its policy from the environment, so an
    unparseable value would otherwise bypass ``except DataRetrievalError`` in
    caller code and abort the run with an unrelated-looking error.
    """
    monkeypatch.setenv("API_USGS_RETRIES", "off")
    with pytest.raises(DataRetrievalError):
        retry.RetryPolicy.from_configuration()

    monkeypatch.setenv("API_USGS_RETRIES", "2")
    monkeypatch.setenv("API_USGS_STALL_TIMEOUT", "none")
    with pytest.raises(ConfigurationError):
        retry.RetryPolicy.from_configuration()

    monkeypatch.setenv("API_USGS_STALL_TIMEOUT", "10")
    assert retry.RetryPolicy.from_configuration().stall_timeout == 10.0
    # Still a ValueError, so existing handling of an unparseable setting keeps
    # working.
    assert issubclass(ConfigurationError, ValueError)


def test_queued_work_keeps_its_retries() -> None:
    """Time spent waiting for a concurrency slot is not time without data.

    The no-progress budget starts when a retry loop is entered, but a fan-out
    task may wait on a full semaphore long after that. Without crediting the
    wait, the last chunks of a wide fan-out enter their first attempt with the budget
    already spent, while the tasks dispatched ahead of it get the full
    allowance.
    """

    async def drive() -> dict[int, int]:
        gate = asyncio.Semaphore(1)
        attempts: dict[int, int] = {}
        policy = retry.RetryPolicy(
            max_retries=2, stall_timeout=1.0, base_backoff=0.001, max_backoff=0.001
        )

        async def one(index: int) -> None:
            attempts[index] = 0

            async def attempt() -> str:
                attempts[index] += 1
                if index == 0:
                    await asyncio.sleep(1.2)  # hold the semaphore past the budget
                    return "ok"
                raise ServiceUnavailable("busy", status_code=503)

            try:
                await retry.retry_async(attempt, policy, gate=gate)
            except ServiceUnavailable:
                pass

        await asyncio.gather(*(one(i) for i in range(3)))
        return attempts

    attempts = asyncio.run(drive())
    assert attempts[0] == 1
    # Queued behind a 1.2 s hold with a 1.0 s budget, these still get retried.
    assert attempts[1] == 3, attempts
    assert attempts[2] == 3, attempts


def test_gate_does_not_reset_silence_from_earlier_attempts() -> None:
    """Crediting the queue wait must not also discard accumulated time without data.

    The body run under the semaphore is what the retry loop re-invokes, so stamping
    "now" on every slot acquisition would restart the budget each attempt and turn a
    bound on *total* time without data into a per-attempt latency bound. Five slow
    failures would each look brief while the call received nothing for their sum.
    """

    async def drive() -> int:
        gate = asyncio.Semaphore(4)  # never contended: no waiting to credit
        attempts = 0
        policy = retry.RetryPolicy(
            max_retries=4, stall_timeout=1.0, base_backoff=0.001, max_backoff=0.001
        )

        async def attempt() -> str:
            nonlocal attempts
            attempts += 1
            await asyncio.sleep(0.4)  # each attempt receives nothing for 0.4 s
            raise ServiceUnavailable("gateway", status_code=504)

        try:
            await retry.retry_async(attempt, policy, gate=gate)
        except ServiceUnavailable:
            pass
        return attempts

    # 0.4 s per attempt against a 1.0 s budget: attempt 1 is exempt, attempt 2
    # accumulates past the budget. Five attempts would mean the budget stopped
    # counting across attempts.
    assert asyncio.run(drive()) == 3


def _wrapped_dns_failure(errno: int) -> NetworkError:
    """A DNS failure shaped the way one reaches the chunker.

    Our own wrapper uses ``raise ... from``, so the outer error links to the
    httpx2 one explicitly; only the layers beneath it chain implicitly. The
    chunker follows explicit links only, so this shape determines whether an
    unresolvable host is offered as resumable.
    """
    resolution_failed = socket.gaierror(errno, "name resolution failed")
    transport_failed = httpx2.ConnectError("name resolution failed")
    transport_failed.__context__ = resolution_failed
    wrapped = NetworkError("Could not reach the service at https://nope.invalid")
    wrapped.__cause__ = transport_failed
    return wrapped


def test_permanent_failures_are_not_offered_as_resumable() -> None:
    """ "Retryable" and "resumable" are one judgment and must agree.

    ``_retryable`` already does not re-send a hostname the resolver rejects
    outright. If the interruption classifier still mapped it to
    ``ServiceInterrupted``, the caller would be given a ``.call.resume()``
    whose every attempt fails identically. That handle offers a resume for
    something that cannot be resumed, and it conceals the ``NetworkError`` that
    explains the failure.
    """
    from dataretrieval.interruptions import _classify_chunk_error

    permanent = _wrapped_dns_failure(socket.EAI_NONAME)
    assert retry._retryable(permanent) == (False, None)
    assert _classify_chunk_error(permanent) is None

    unsupported = httpx2.UnsupportedProtocol("no scheme")
    assert retry._retryable(unsupported) == (False, None)
    assert _classify_chunk_error(unsupported) is None

    # The converse still holds: a failure a later attempt could succeed on stays
    # both retryable and resumable. A temporary resolver failure is the distinguishing
    # case: same exception type, same chain shape, opposite classification, decided
    # only by the errno.
    temporary = _wrapped_dns_failure(socket.EAI_AGAIN)
    assert retry._retryable(temporary) == (True, None)
    assert _classify_chunk_error(temporary) is not None


def test_a_refused_url_is_neither_retried_nor_resumable() -> None:
    """The service returns the same URL again, so no later attempt can succeed."""
    from dataretrieval.interruptions import _classify_chunk_error

    refused = UnsafeURL("Not following a cross-host next-page link")
    assert retry._retryable(refused) == (False, None)
    assert _classify_chunk_error(refused) is None


def test_exception_chain_walk_terminates_on_a_self_referencing_chain() -> None:
    """Every classification of a failure chain shares one guarded traversal.

    ``raise ... from`` accepts an exception already in the chain, so a retry
    loop that re-raises an earlier failure can close the cycle. Each of these
    traversals returns a result by following links, so an unguarded one would be
    an infinite loop inside a request path. This test fails by hanging, and pytest's
    timeout detects the failure.
    """
    from dataretrieval.interruptions import (
        ServiceInterrupted,
        _classify_chunk_error,
        _permanent_failure,
        _walk_causes,
    )

    first = RuntimeError("first")
    second = RuntimeError("second")
    first.__cause__ = second
    second.__cause__ = first

    assert {id(exc) for exc in _walk_causes(first)} == {id(first), id(second)}
    assert _classify_chunk_error(first) is None
    assert _permanent_failure(first) is False
    # The status lookup in the interruption constructor traverses the same chain.
    assert (
        ServiceInterrupted(completed_chunks=0, total_chunks=1, cause=first).status_code
        is None
    )


def test_an_unusable_next_page_link_is_reported_not_swallowed():
    """A malformed ``next`` href ends pagination, so it must raise rather
    than truncate the result without an error, because a short frame with no error is
    indistinguishable from a complete one."""
    from dataretrieval.transport.links import resolve_next_url

    response = httpx2.Response(
        200, request=httpx2.Request("GET", "https://api.waterdata.usgs.gov/x")
    )
    with pytest.raises(exceptions.DataRetrievalError) as excinfo:
        resolve_next_url(None, response, service="Water Data")
    message = str(excinfo.value)
    assert "unusable next-page link" in message
    assert "Pagination cannot continue" in message


class TestErrorForStatus:
    def test_a_success_status_is_a_usage_error(self):
        """``error_for_status`` builds an exception for a failure. Passing it a 200
        means the caller took the error branch on a success status, and
        returning some default exception would conceal that."""
        with pytest.raises(ValueError, match="expects an HTTP error status"):
            exceptions.error_for_status(200, "not an error")

    def test_a_leaf_without_a_default_status_demands_one(self):
        """Only RateLimited and ServiceUnavailable imply their own status. Any other
        HTTPError constructed without one would have a meaningless status_code, so
        construction raises instead."""
        with pytest.raises(TypeError, match="requires status_code"):
            exceptions.TransientError("boom")


def _sync_get(url: str, **options: Any) -> httpx2.Response:
    return get(url, **{"follow_redirects": True, **options})


def _async_get(url: str, **options: Any) -> httpx2.Response:
    async def run() -> httpx2.Response:
        async with open_async_client(**options) as client:
            return await client.get(url)

    return asyncio.run(run())


_FETCHES = [pytest.param(_sync_get, id="sync"), pytest.param(_async_get, id="async")]


class TestHttpsDowngrade:
    """Nothing fetched over https is followed onto plain http."""

    @staticmethod
    def _redirecting(location: str, seen: list[httpx2.Request]):
        def handler(request: httpx2.Request) -> httpx2.Response:
            seen.append(request)
            if len(seen) == 1:
                return httpx2.Response(
                    302, headers={"Location": location}, request=request
                )
            return httpx2.Response(200, json={"from": str(request.url)})

        return httpx2.MockTransport(handler)

    @pytest.mark.parametrize("fetch", _FETCHES)
    @pytest.mark.parametrize(
        "location",
        [
            pytest.param("http://api.waterdata.usgs.gov/ogcapi/v1/x", id="same-host"),
            pytest.param(
                "http://a:b@outside.example.org/x?sig=secret", id="cross-host"
            ),
        ],
    )
    def test_redirect_to_http_raises_before_the_follow_up(self, fetch, location):
        seen: list[httpx2.Request] = []
        with pytest.raises(UnsafeURL, match="HTTPS to plain HTTP") as excinfo:
            fetch(
                "https://api.waterdata.usgs.gov/ogcapi/v1/x?api_key=secret",
                transport=self._redirecting(location, seen),
            )
        assert len(seen) == 1
        assert excinfo.value.retryable is False
        message = str(excinfo.value)
        assert "report this to the service operator" in message
        # A query or userinfo can carry a credential, so neither is echoed.
        assert "secret" not in message
        assert "a:b@" not in message

    @pytest.mark.parametrize("fetch", _FETCHES)
    def test_a_client_that_does_not_follow_returns_the_redirect(self, fetch):
        """Nothing is followed, so the 3xx is returned rather than refused."""
        location = "http://h.example/b"
        response = fetch(
            "https://h.example/a",
            follow_redirects=False,
            transport=self._redirecting(location, []),
        )
        assert response.status_code == 302
        assert response.headers["Location"] == location

    def test_an_unparsable_location_is_left_to_httpx2(self):
        """The hook does not mask httpx2's own error for a malformed redirect."""
        seen: list[httpx2.Request] = []
        with pytest.raises(NetworkError):
            _sync_get(
                "https://h.example/a",
                transport=self._redirecting("http://[::1/", seen),
            )
        assert len(seen) == 1

    @pytest.mark.parametrize("fetch", _FETCHES)
    @pytest.mark.parametrize(
        ("start", "location"),
        [
            pytest.param("https://h.example/a", "https://h.example/b", id="https"),
            pytest.param("http://h.example/a", "http://h.example/b", id="http-base"),
            pytest.param("http://h.example/a", "https://h.example/b", id="upgrade"),
        ],
    )
    def test_redirects_that_keep_or_gain_https_are_followed(
        self, fetch, start, location
    ):
        """A base URL configured as http:// still works; only a downgrade is refused."""
        seen: list[httpx2.Request] = []
        response = fetch(start, transport=self._redirecting(location, seen))
        assert response.status_code == 200
        assert [str(r.url) for r in seen] == [start, location]

    def test_next_page_link_onto_http_is_refused(self):
        page = _response(url="https://api.waterdata.usgs.gov/ogcapi/v1/items")
        with pytest.raises(UnsafeURL, match="drops HTTPS") as excinfo:
            resolve_next_url(
                "http://api.waterdata.usgs.gov/ogcapi/v1/items?offset=10&sig=secret",
                page,
                service="OGC",
            )
        assert "secret" not in str(excinfo.value)

    @pytest.mark.parametrize(
        ("page_url", "href", "options", "expected"),
        [
            pytest.param(
                "http://mirror.example/items",
                "http://mirror.example/items?offset=10",
                {},
                "http://mirror.example/items?offset=10",
                id="http-base",
            ),
            # The rewrite already upgrades the scheme, so it is not refused.
            pytest.param(
                "https://api.water.usgs.gov/items",
                "http://alias.example/items?page=2",
                {
                    "allowed_hosts": frozenset({"alias.example"}),
                    "rewrite_host": "api.water.usgs.gov",
                },
                "https://api.water.usgs.gov/items?page=2",
                id="rewritten-to-https",
            ),
        ],
    )
    def test_next_page_links_that_do_not_drop_https_are_followed(
        self, page_url, href, options, expected
    ):
        page = _response(url=page_url)
        assert resolve_next_url(href, page, service="X", **options) == expected


class TestUnsafeURLInPagination:
    """``paginate`` lets a refusal through unwrapped.

    It wraps other failures with advice to retry or shrink the request, which
    cannot help with a URL the service returns again.
    """

    @pytest.mark.parametrize("refused_on_page", [1, 2])
    def test_a_refused_link_is_not_wrapped(self, refused_on_page):
        client = mock.AsyncMock(spec=httpx2.AsyncClient)
        client.send.return_value = _response(url="https://h.example/1")
        client.get.return_value = _response(url="https://h.example/2")
        pages: list[httpx2.Response] = []

        def parse(response: httpx2.Response) -> tuple[pd.DataFrame, int]:
            pages.append(response)
            if len(pages) == refused_on_page:
                raise UnsafeURL("refused")
            return pd.DataFrame({"page": [len(pages)]}), len(pages)

        async def follow(cursor: int, session: httpx2.AsyncClient) -> httpx2.Response:
            return await session.get("https://h.example/2")

        with pytest.raises(UnsafeURL, match="^refused$"):
            asyncio.run(
                paginate(
                    httpx2.Request("GET", "https://h.example/1"),
                    parse_response=parse,
                    follow_up=follow,
                    raise_for_status=lambda response: None,
                    client=client,
                )
            )

    def test_a_refused_redirect_on_a_later_page_is_not_wrapped(self):
        def handler(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/2":
                return httpx2.Response(
                    302, headers={"Location": "http://h.example/3"}, request=request
                )
            return httpx2.Response(200, request=request)

        async def run() -> None:
            async with open_async_client(
                transport=httpx2.MockTransport(handler)
            ) as client:
                await paginate(
                    httpx2.Request("GET", "https://h.example/1"),
                    parse_response=lambda response: (pd.DataFrame(), "next"),
                    follow_up=lambda cursor, session: session.get(
                        "https://h.example/2"
                    ),
                    raise_for_status=lambda response: None,
                    client=client,
                )

        with pytest.raises(UnsafeURL, match="^Not following a redirect"):
            asyncio.run(run())


class TestUnverifiedTlsWarning:
    """``ssl_check=False`` warns and names the setup that makes it unnecessary."""

    @staticmethod
    def _ok() -> httpx2.MockTransport:
        return httpx2.MockTransport(lambda request: httpx2.Response(200))

    @pytest.mark.parametrize("fetch", _FETCHES)
    def test_a_client_without_verification_warns(self, fetch):
        with pytest.warns(UserWarning, match="ssl_check=False.*SSL_CERT_FILE"):
            fetch("https://h.example/", verify=False, transport=self._ok())

    @pytest.mark.parametrize("fetch", _FETCHES)
    def test_a_verified_client_does_not_warn(self, fetch, recwarn):
        fetch("https://h.example/", transport=self._ok())
        assert not [w for w in recwarn if "ssl_check" in str(w.message)]
