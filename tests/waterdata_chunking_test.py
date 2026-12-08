"""Tests for ``dataretrieval.ogc.chunking``.

These tests exercise the joint planner with a fake ``build_request``
whose URL byte length is a deterministic function of its inputs:

- non-chunkable args contribute ``base_bytes``,
- every multi-value list contributes ``len(",".join(map(str, v)))``,
- the ``filter`` kwarg contributes ``len(filter)``.

That isolates planner behavior from the real HTTP request builder.
The one exception is
``test_joint_planner_url_construction_long_filter_and_long_sites``,
which uses the real ``_construct_api_requests`` so URL-encoding
differences (``%``, ``+``, ``/``, ``&``, …) can't pass against a fake
and then fail in production.
"""

import asyncio
import concurrent.futures
import datetime
import functools
import http.server
import itertools
import socket
import threading
import time
import warnings
from unittest import mock
from urllib.parse import quote_plus

import httpx
import numpy as np
import pandas as pd
import pytest

import dataretrieval
from dataretrieval import configuration as _configuration
from dataretrieval.combining import (
    _QUOTA_HEADER,
    _combine_chunk_frames,
    _combine_chunk_responses,
    _concat_frames,
)
from dataretrieval.configuration import Configuration
from dataretrieval.exceptions import (
    DataRetrievalError,
    NetworkError,
    RateLimited,
    ServiceUnavailable,
    TransientError,
    Unchunkable,
)
from dataretrieval.interruptions import (
    ChunkInterrupted,
    QuotaExhausted,
    ServiceInterrupted,
)
from dataretrieval.ogc import chunking as _chunking
from dataretrieval.ogc import engine as _engine
from dataretrieval.ogc.chunking import (
    ChunkedCall,
    _chunked_client,
    get_active_client,
    multi_value_chunked,
    parallel_chunks,
)
from dataretrieval.ogc.dates import (
    _DATE_RANGE_PARAMS,
    _format_api_dates,
    _interval_axis,
)
from dataretrieval.ogc.planning import (
    _LIST_SEP,
    _NEVER_CHUNK,
    _OR_SEP,
    ChunkPlan,
    _extract_axes,
    _request_bytes,
    _safe_request_bytes,
)
from dataretrieval.ogc.requests import (
    _construct_api_requests as _construct_api_requests_explicit,
)
from dataretrieval.transport import retry as _retry_mod
from dataretrieval.transport.retry import (
    RetryPolicy,
    _retryable,
)
from dataretrieval.transport.retry import (
    retry_async as _retry,
)
from dataretrieval.utils import HTTPX_DEFAULTS
from dataretrieval.waterdata.utils import OGC_API_URL, WATERDATA_DIALECT

# The joint-planner stress test uses the real request builder; bind the
# target API the way ``get_ogc_data`` does, explicitly via ``partial``.
_construct_api_requests = functools.partial(
    _construct_api_requests_explicit, base_url=OGC_API_URL
)


def _aiozero(_d):
    """An async no-op sleep, monkeypatched over ``asyncio.sleep`` (via
    the chunking module's binding) so retry backoff doesn't wait in tests."""

    async def _noop():
        return None

    return _noop()


def _recording_sleep(slept):
    """An ``_aiozero`` variant that appends each requested delay to ``slept``
    before resolving, for tests that need to assert what would have been waited."""

    def _record(delay):
        slept.append(delay)
        return _aiozero(delay)

    return _record


class _FakeReq:
    """Stand-in for ``httpx.Request`` whose ``_request_bytes`` shape
    is ``len(str(url)) + len(content)``."""

    __slots__ = ("url", "content")

    def __init__(self, url, content=b""):
        self.url = url
        self.content = (
            content
            if isinstance(content, (bytes, bytearray))
            else (content.encode("utf-8") if isinstance(content, str) else b"")
        )


def _fake_build(*, base=200, **kwargs):
    """Fake build_request: URL length deterministic in its inputs.

    Matches the GET-routed shape: payload goes in the URL, body is empty.
    List/string values are URL-encoded via ``quote_plus`` so the fake's
    byte count matches what the real ``_construct_api_requests`` would
    produce; otherwise an alphanumeric test could pass against the fake
    but fail in production once values containing ``%``, ``+``, ``/``,
    ``&`` etc. (which expand under encoding) reach the same code path.
    """
    bytes_ = base
    for v in kwargs.values():
        if isinstance(v, (list, tuple)):
            bytes_ += len(quote_plus(",".join(map(str, v))))
        elif isinstance(v, str):
            bytes_ += len(quote_plus(v))
    return _FakeReq("x" * bytes_)


def test_never_chunk_covers_all_date_range_params():
    """``_NEVER_CHUNK`` and ``_DATE_RANGE_PARAMS`` are maintained in
    separate modules (chunker vs request builder) for layering reasons,
    but every date-range param MUST be excluded from chunking because a
    range value isn't an enumerable set to split. Guard against drift:
    adding a new param to ``_DATE_RANGE_PARAMS`` without also adding
    it to ``_NEVER_CHUNK`` would let the chunker try to
    comma-join an interval string."""
    missing = _DATE_RANGE_PARAMS - _NEVER_CHUNK
    assert not missing, (
        f"_DATE_RANGE_PARAMS contains entries not in _NEVER_CHUNK: "
        f"{sorted(missing)}. Add them to planning._NEVER_CHUNK."
    )


def test_extract_axes_picks_up_list_dims_and_filter():
    """Every multi-value list parameter becomes one axis with ``","`` as its
    separator; the cql-text filter becomes one axis with ``" OR "`` as its
    separator, and its atoms are the top-level OR-clauses."""
    args = {
        "monitoring_location_id": ["USGS-A", "USGS-B"],
        "parameter_code": ["00060", "00065"],
        "filter": "a='1' OR b='2' OR c='3'",
    }
    axes = _extract_axes(args)
    by_key = {ax.arg_key: ax for ax in axes}
    assert set(by_key) == {"monitoring_location_id", "parameter_code", "filter"}
    assert by_key["monitoring_location_id"].sep == _LIST_SEP
    assert by_key["monitoring_location_id"].atoms == ("USGS-A", "USGS-B")
    assert by_key["parameter_code"].sep == _LIST_SEP
    assert by_key["filter"].sep == _OR_SEP
    assert by_key["filter"].atoms == ("a='1'", "b='2'", "c='3'")


def test_extract_axes_skips_singletons_and_never_chunk_params():
    """Length-1 lists and ``_NEVER_CHUNK`` params (``bbox``, ``limit``,
    date intervals, ...) produce no axes because there is nothing to split."""
    args = {
        "monitoring_location_id": ["USGS-A"],  # length 1
        "bbox": [-95, 40, -90, 45],
        "limit": 100,
        "filter": "a='1'",  # one clause, no OR to split
    }
    assert _extract_axes(args) == []


def test_chunk_plan_returns_passthrough_when_no_chunkable_axes():
    """Scalar args with nothing to chunk and a request within the limit →
    passthrough (no axes)."""
    args = {"monitoring_location_id": "scalar-only"}
    plan = ChunkPlan(args, _fake_build, url_limit=1000)
    assert plan.axes == []
    assert plan.total == 1


def test_chunk_plan_raises_when_unchunkable_request_exceeds_limit():
    """A request with nothing to chunk that still exceeds the byte limit (e.g.
    a single large CQL ``IN`` clause with no top-level ``OR``) raises
    Unchunkable before it is sent; the server would reject it with an
    uninformative HTTP 414."""
    args = {"monitoring_location_id": "scalar-only"}
    with pytest.raises(Unchunkable):
        ChunkPlan(args, _fake_build, url_limit=10)


def test_chunk_plan_passes_through_unchunkable_cql_json_over_limit():
    """A cql-json filter is outside the chunker's domain (it splits only
    cql-text), so the chunker passes an over-budget cql-json request through
    unchanged and does not raise, leaving the server to accept or reject it.
    Guards against the chunker overriding the deliberate cql-json passthrough.
    """
    args = {"filter": "a OR b OR c", "filter_lang": "cql-json"}
    plan = ChunkPlan(args, _fake_build, url_limit=10)
    assert plan.axes == []
    assert plan.total == 1


def test_chunk_plan_greedy_halving_targets_largest_axis_chunk():
    """The biggest chunk across all axes halves first. When one list
    axis dominates URL bytes, only it gets split until it stops being
    the largest."""
    args = {
        "monitoring_location_id": ["X" * 30, "Y" * 30, "Z" * 30, "W" * 30],
        "parameter_code": ["00060", "00065"],
    }
    # full URL ≈ 200 + 123 + 12 = 335; force splitting the largest axis only.
    plan = ChunkPlan(args, _fake_build, url_limit=310)
    assert len(plan.chunks["monitoring_location_id"]) > 1
    assert len(plan.chunks["parameter_code"]) == 1


def test_chunk_plan_raises_request_too_large_at_singleton_floor():
    """Limit below the singleton-per-axis floor → ``Unchunkable``;
    there's nothing left to shrink."""
    args = {"monitoring_location_id": ["A", "B"]}
    # base=200 alone exceeds limit=100; chunking can't help.
    with pytest.raises(Unchunkable, match="smallest reducible"):
        ChunkPlan(args, _fake_build, url_limit=100)


def test_chunk_plan_fans_out_filter_when_list_alone_cannot_fit():
    """When the request can only fit by chunking BOTH a list axis AND
    the filter axis, the plan ends up with chunk counts >1 on at
    least one of the two axis kinds."""
    clauses = [f"f='{i}'" for i in range(10)]
    args = {
        "monitoring_location_id": ["A" * 10, "B" * 10, "C" * 10, "D" * 10],
        "filter": " OR ".join(clauses),
    }
    plan = ChunkPlan(args, _fake_build, url_limit=240)
    # At least one axis must end up split.
    assert any(len(plan.chunks[ax.arg_key]) > 1 for ax in plan.axes)


def test_chunk_plan_minimizes_total_chunks():
    """When both axes need shrinking, picking smaller filter chunks
    frees URL budget for larger list chunks, and vice versa. The
    planner should pick the allocation with the *fewest* total
    chunks, not just the first allocation that fits."""
    # 16 short clauses (no inflation under URL encoding so the math is
    # tractable). Each clause = 5 bytes (e.g. "f='0'"); full filter ≈
    # 16*5 + 15*4 = 140 bytes raw.
    clauses = [f"f='{i}'" for i in range(16)]
    args = {
        "sites": ["S" * 30 for _ in range(8)],  # 8 sites @ 30 chars
        "filter": " OR ".join(clauses),
    }
    # A small limit forces both axes to participate.
    plan = ChunkPlan(args, _fake_build, url_limit=380)
    # Plan must stay under the all-singleton worst case (8 singletons × 16
    # filter chunks = 128 chunks).
    assert plan.total < 128


def test_chunk_plan_raises_when_smallest_plan_doesnt_fit():
    """If even the smallest joint plan (singleton lists +
    singleton filter clauses) still exceeds the limit, raise
    Unchunkable, because there is nothing left to shrink."""
    args = {
        "monitoring_location_id": ["A" * 10, "B" * 10],
        "filter": "x='12345' OR x='67890'",  # min clause is 9 chars
    }
    # Base 200 + singleton site (10) + singleton clause (9) = 219; limit
    # below 219 → no joint plan can fit.
    with pytest.raises(Unchunkable):
        ChunkPlan(args, _fake_build, url_limit=210)


def test_chunk_plan_passthrough_when_request_fits():
    """URL under limit → single-chunk passthrough plan (no axes, total=1),
    and ``iter_chunk_args`` yields exactly one sub-args dict equal to
    the original args."""
    args = {"monitoring_location_id": ["A", "B", "C"], "limit": 100}
    plan = ChunkPlan(args, _fake_build, url_limit=8000)
    assert plan.axes == []
    assert plan.total == 1
    subs = list(plan.iter_chunk_args())
    assert len(subs) == 1
    assert subs[0] == args


def test_multi_value_chunked_passes_through_when_url_fits():
    """No planning needed → decorator calls underlying function exactly once
    with the original args."""
    calls = []

    @multi_value_chunked(build_request=_fake_build, url_limit=8000)
    async def fetch(args):
        calls.append(args)
        return pd.DataFrame(), mock.Mock(
            elapsed=datetime.timedelta(seconds=0.1), headers={}
        )

    fetch({"monitoring_location_id": ["A", "B"]})
    assert len(calls) == 1
    assert calls[0]["monitoring_location_id"] == ["A", "B"]


def test_multi_value_chunked_emits_3d_cartesian_product():
    """Three chunkable axes, each forced to split → exhaustive cartesian
    product across all three. Verifies the halving loop in
    ``ChunkPlan._plan`` handles N>2 axes uniformly and the ``ChunkedCall``
    ``itertools.product`` enumerates every combination exactly once."""
    calls = []

    @multi_value_chunked(build_request=_fake_build, url_limit=240)
    async def fetch(args):
        calls.append(tuple(tuple(args[k]) for k in ("sites", "pcodes", "stats")))
        return pd.DataFrame(), mock.Mock(
            elapsed=datetime.timedelta(seconds=0.1), headers={}
        )

    fetch(
        {
            "sites": ["S" * 12 + str(i) for i in range(4)],
            "pcodes": ["P" * 12 + str(i) for i in range(4)],
            "stats": ["T" * 12 + str(i) for i in range(4)],
        }
    )

    # Three independent axes, so every (site_chunk, pcode_chunk, stat_chunk)
    # triple must appear exactly once. Confirm:
    sites_seen = {c[0] for c in calls}
    pcodes_seen = {c[1] for c in calls}
    stats_seen = {c[2] for c in calls}

    assert len(sites_seen) > 1, "sites axis was not split"
    assert len(pcodes_seen) > 1, "pcodes axis was not split"
    assert len(stats_seen) > 1, "stats axis was not split"

    # Cartesian shape: # chunks == product of unique chunks across axes
    expected = len(sites_seen) * len(pcodes_seen) * len(stats_seen)
    assert len(calls) == expected, (
        f"expected {expected} cartesian-product chunks, got {len(calls)}"
    )
    # And no triple repeats (exhaustive enumeration, no duplicates).
    assert len(set(calls)) == len(calls)
    # The chunked values, when unioned across calls, recover the original list.
    assert {x for tup in sites_seen for x in tup} == {
        "S" * 12 + str(i) for i in range(4)
    }
    assert {x for tup in pcodes_seen for x in tup} == {
        "P" * 12 + str(i) for i in range(4)
    }
    assert {x for tup in stats_seen for x in tup} == {
        "T" * 12 + str(i) for i in range(4)
    }


def test_multi_value_chunked_lazy_url_limit(monkeypatch):
    """``url_limit=None`` → resolve chunking._OGC_URL_BYTE_LIMIT at call
    time, so tests that patch the constant affect this decorator too."""
    calls = []

    @multi_value_chunked(build_request=_fake_build)  # url_limit defaults to None
    async def fetch(args):
        calls.append(args)
        return pd.DataFrame(), mock.Mock(
            elapsed=datetime.timedelta(seconds=0.1), headers={}
        )

    monkeypatch.setattr(_chunking, "_OGC_URL_BYTE_LIMIT", 240)
    # 4 sites of 10 chars → exceeds 240 → planner splits.
    fetch({"sites": ["S" * 10 + str(i) for i in range(4)]})
    assert len(calls) > 1, "patched constant should control chunking"


def test_chunked_session_shared_across_chunks():
    """Every chunk of one chunked call uses the same ``httpx.AsyncClient`` on the
    ``_chunked_client`` ContextVar, so downstream paginated helpers (``_walk_pages``)
    can reuse the connection pool."""
    sessions_seen = []

    @multi_value_chunked(build_request=_fake_build, url_limit=240)
    async def fetch(args):
        sessions_seen.append(_chunked_client.get())
        return pd.DataFrame(), mock.Mock(
            elapsed=datetime.timedelta(seconds=0.1), headers={}
        )

    # Outside a chunked call: no client set (in this thread/context).
    assert _chunked_client.get() is None

    fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})

    # Plan must fan out; otherwise the test isn't exercising
    # the shared-client path.
    assert len(sessions_seen) > 1
    # Every chunk received a client.
    assert all(s is not None for s in sessions_seen)
    # And it was the same object every time.
    assert len({id(s) for s in sessions_seen}) == 1
    # The portal's worker context is torn down on exit, so the calling
    # thread's ContextVar still reads its default.
    assert _chunked_client.get() is None


def test_chunked_session_isolated_per_resume():
    """A follow-up ``resume`` after an interruption opens a new client because the
    previous one was closed when its ``resume`` returned. The ContextVar is reset
    between runs so the retry cannot reuse a closed client."""
    state = {"i": 0, "blow_up": True}
    sessions_seen = []

    @multi_value_chunked(build_request=_fake_build, url_limit=240)
    async def fetch(args):
        sessions_seen.append(_chunked_client.get())
        i = state["i"]
        state["i"] += 1
        if i == 1 and state["blow_up"]:
            raise RateLimited("429: Too many requests.")
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            mock.Mock(
                elapsed=datetime.timedelta(seconds=0.1),
                headers={_QUOTA_HEADER: "500"},
            ),
        )

    with pytest.raises(QuotaExhausted) as excinfo:
        fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})

    # First run set a shared client for its chunks; the calling
    # thread's ContextVar is unaffected (reads its default).
    assert _chunked_client.get() is None
    first_run_sessions = list(sessions_seen)
    assert first_run_sessions and all(s is not None for s in first_run_sessions)

    state["blow_up"] = False
    excinfo.value.call.resume()
    # Second run's ContextVar is also reset in the calling thread.
    assert _chunked_client.get() is None
    # The resume opened a NEW client, distinct from the first run's, so no
    # closed client leaks across runs.
    resume_sessions = sessions_seen[len(first_run_sessions) :]
    assert resume_sessions and all(s is not None for s in resume_sessions)
    assert {id(s) for s in resume_sessions}.isdisjoint(
        {id(s) for s in first_run_sessions}
    )


def _quota_response(remaining: int | str | None) -> mock.Mock:
    """A mock httpx.Response-like object whose ``x-ratelimit-remaining``
    header carries the given value (None → header absent)."""
    resp = mock.Mock(elapsed=datetime.timedelta(seconds=0.1))
    resp.headers = {} if remaining is None else {_QUOTA_HEADER: str(remaining)}
    return resp


def test_quota_exhausted_on_mid_call_429():
    """Mid-call 429 (a concurrent caller exhausted the quota window) is raised
    as ``QuotaExhausted`` with the partial frame plus the chunk
    offset so callers can resume after the window resets."""
    state = {"i": 0}

    async def fetch(args):
        i = state["i"]
        state["i"] += 1
        if i == 2:
            # Match _walk_pages's wrapping: a generic mid-pagination
            # DataRetrievalError with the typed RateLimited as __cause__.
            try:
                raise RateLimited("429: Too many requests made.")
            except RateLimited as cause:
                raise DataRetrievalError(
                    "Paginated request failed after collecting 0 page(s): "
                    "429: Too many requests made."
                ) from cause
        return (
            pd.DataFrame({"i": [i], "sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(QuotaExhausted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10]})

    err = excinfo.value
    # Async fan-out: every non-failing chunk completes (the gather
    # runs all of them; only i==2 raises), so 4 of 5 complete.
    assert err.completed_chunks == 4  # only the i==2 chunk failed
    assert err.total_chunks == 5
    assert err.partial_frame is not None
    assert set(err.partial_frame["i"]) == {0, 1, 3, 4}


def test_quota_exhausted_on_first_chunk_429_has_no_partial_response():
    """A 429 on the first chunk means no responses have
    completed; ``partial_response`` is ``None`` (and ``partial_frame``
    is empty) so callers can branch on that to distinguish "abort
    before any data arrived" from "abort after partial collection"."""

    async def fetch(args):
        raise RateLimited("429: Too many requests made.")

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(QuotaExhausted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10]})
    err = excinfo.value
    assert err.completed_chunks == 0
    assert err.partial_response is None
    assert err.partial_frame.empty


def test_quota_exhausted_resume_picks_up_where_429_stopped():
    """After a mid-call 429 ``ChunkedCall`` raises ``QuotaExhausted``;
    once the window resets, ``e.call.resume()`` re-issues only the
    chunks that hadn't completed and returns the full combined
    result. Chunks completed before the 429 are not re-fetched."""
    # One chunk (the chunk containing the failing site) 429s on the
    # first gather, then succeeds once the window resets. Under the async
    # fan-out every OTHER chunk completes on the first gather, so
    # resume re-issues only the single still-pending chunk. We track which
    # sub-args have been issued to assert the completed chunks aren't
    # re-fetched.
    fetched_sites: list[tuple[str, ...]] = []
    failing_site = "S3" * 10
    rate_limited_once = {"fired": False}

    async def fetch(args):
        if failing_site in args["sites"] and not rate_limited_once["fired"]:
            rate_limited_once["fired"] = True
            raise RateLimited("429: Too many requests made.")
        site_tuple = tuple(args["sites"])
        fetched_sites.append(site_tuple)
        return (
            pd.DataFrame({"sites": list(site_tuple)}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    sites = ["S1" * 10, "S2" * 10, failing_site, "S4" * 10, "S5" * 10]

    # First attempt: 429 on the chunk containing the failing site; the other
    # four chunks complete.
    with pytest.raises(QuotaExhausted) as excinfo:
        decorated({"sites": sites})
    err = excinfo.value
    assert err.completed_chunks == 4
    pre_resume_count = len(fetched_sites)
    assert pre_resume_count == 4  # every chunk but the failing one completed

    # Resume: re-issues only the still-pending chunk.
    df, _ = err.call.resume()

    # Exactly one more fetch happened on resume (the chunk that 429'd);
    # the four already-completed chunks were not re-fetched.
    assert len(fetched_sites) - pre_resume_count == 1, (
        f"expected 1 new fetch on resume (the failing chunk); got "
        f"{len(fetched_sites) - pre_resume_count}"
    )
    # Every original site appears in the combined frame exactly once.
    assert sorted(df["sites"].tolist()) == sorted(sites)


def test_quota_exhausted_resume_can_reraise_on_persistent_429():
    """If the quota window has not reset when the caller resumes,
    ``call.resume()`` raises ``QuotaExhausted`` again. The ``ChunkedCall``
    keeps its in-flight state, so a subsequent resume after a longer wait
    still resumes from the pending chunk."""
    # Key the failure on the chunk's CONTENT (one persistently-429ing
    # site) rather than a global call counter: under the async fan-out
    # every other chunk completes, and the same still-pending
    # chunk re-fails on resume, so the completed count is stable.
    failing_site = "S3" * 10

    async def fetch(args):
        if failing_site in args["sites"]:
            raise RateLimited("429: Too many requests made.")
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    sites = ["S1" * 10, "S2" * 10, failing_site, "S4" * 10, "S5" * 10]

    with pytest.raises(QuotaExhausted) as first:
        decorated({"sites": sites})
    with pytest.raises(QuotaExhausted) as second:
        first.value.call.resume()

    # Both exceptions report the same completed_chunks count because every
    # chunk but the persistently-429ing one completed on the first
    # gather, and the resume re-issued only that one, which 429'd again.
    assert first.value.completed_chunks == 4
    assert second.value.completed_chunks == 4


def test_resume_produces_dataset_identical_to_uninterrupted_run():
    """End-to-end resume equivalence: the same chunked query run twice
    (once straight through, once with a 429 partway through +
    ``call.resume()``) must yield byte-identical combined frames.
    Guards against off-by-one errors in the resume cursor (re-fetching
    the chunk that 429'd, or skipping past it) and any ordering drift
    ``_combine_chunk_frames`` might introduce when its input list is
    built incrementally."""

    def make_fetch(rate_limit_at_call: int | None):
        """Build a new fetch_once whose Nth call raises ``RateLimited``
        (once) and whose every other call returns a deterministic frame
        keyed by the sub-args's sites."""
        state = {"calls": 0, "tripped": False}

        async def fetch(args):
            state["calls"] += 1
            if state["calls"] == rate_limit_at_call and not state["tripped"]:
                state["tripped"] = True
                raise RateLimited("429: Too many requests made.")
            sites = list(args["sites"])
            return (
                pd.DataFrame(
                    {
                        "id": sites,
                        "first_site": [sites[0]] * len(sites),
                        "chunk_size": [len(sites)] * len(sites),
                    }
                ),
                _quota_response(500),
            )

        return fetch

    # 16 sites at url_limit=240 forces several chunks; the chunking
    # plan is deterministic, so both runs traverse the same sub-args
    # sequence.
    sites = ["S" * 10 + str(i) for i in range(16)]

    # Run A: uninterrupted.
    fetch_a = make_fetch(rate_limit_at_call=None)
    decorated_a = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch_a)
    df_a, _ = decorated_a({"sites": sites})

    # Run B: trigger 429 on the third chunk, then resume.
    fetch_b = make_fetch(rate_limit_at_call=3)
    decorated_b = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch_b)
    with pytest.raises(QuotaExhausted) as excinfo:
        decorated_b({"sites": sites})
    # The 429 must occur partway through; otherwise the test does not exercise the
    # resume path.
    assert 0 < excinfo.value.completed_chunks < excinfo.value.total_chunks
    df_b, _ = excinfo.value.call.resume()

    # Check: both runs must have chunked (otherwise the
    # 429-partway branch wasn't exercised).
    assert excinfo.value.total_chunks > 1

    # The combined DataFrames must be byte-identical: same rows in the
    # same order, same dtypes. ``check_like=False`` keeps row-order
    # comparison strict so a permutation introduced by the resume path
    # would still fail.
    pd.testing.assert_frame_equal(df_a, df_b)

    # And every original site must be present exactly once.
    assert sorted(df_a["id"].tolist()) == sorted(sites)


def test_resume_rebuilds_chunks_from_creation_time_bindings():
    """Regression: everything a chunk rebuild needs (base URL, dialect,
    row cap in production) is bound into the ``fetch``/``build_request``
    closures when the call is created. ``get_ogc_data`` binds them with
    ``functools.partial``. A ``call.resume()`` invoked AFTER the originating
    call returned (the documented recovery for a 429 partway through) re-issues
    the pending chunks through those same bound callables, so every rebuilt
    chunk observes the creation-time values. A reintroduced ambient read in
    the fetch path would break this without any executor-side snapshot to
    mask it."""
    observed: list[str] = []
    state = {"calls": 0, "tripped": False}

    async def fetch(args, *, base):
        state["calls"] += 1
        # The value visible at (re)build time, which build_request receives
        # from its ``functools.partial`` binding in production.
        observed.append(base)
        if state["calls"] == 3 and not state["tripped"]:
            state["tripped"] = True
            raise RateLimited("429: Too many requests made.")
        sites = list(args["sites"])
        return (pd.DataFrame({"id": sites}), _quota_response(500))

    sites = ["S" * 10 + str(i) for i in range(16)]
    # Bind the probe the way ``get_ogc_data`` binds ``base_url``: partial
    # application at creation time, inside the originating call.
    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(
        functools.partial(fetch, base="https://in.example.org")
    )

    with pytest.raises(QuotaExhausted) as excinfo:
        decorated({"sites": sites})

    assert 0 < excinfo.value.completed_chunks < excinfo.value.total_chunks

    # Resume outside the originating call. Every rebuilt chunk must be
    # fetched through the closure created at call time, which still has the bound base.
    observed.clear()
    df, _ = excinfo.value.call.resume()
    assert observed, "resume issued no chunks"
    assert set(observed) == {"https://in.example.org"}, observed
    assert sorted(df["id"].tolist()) == sorted(sites)


def test_resume_reads_concurrency_from_the_caller_not_the_snapshot(monkeypatch):
    """A ``configure()`` block around a ``resume()`` must take effect.

    The concurrency cap is the one setting a caller adjusts *when*
    retrying (the documented recovery from ``QuotaExhausted`` is to wait and
    re-issue at lower concurrency), so ``resume()`` resolves it per run rather than
    fixing the value when the call was constructed. A ``configure()``
    block entered between the interruption and the resume therefore takes precedence.
    """
    state = {"calls": 0}

    async def fetch(args):
        state["calls"] += 1
        if state["calls"] == 3:
            raise RateLimited("429: Too many requests made.")
        sites = list(args["sites"])
        return (pd.DataFrame({"id": sites}), _quota_response(500))

    sites = ["S" * 10 + str(i) for i in range(16)]
    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(QuotaExhausted) as excinfo:
        decorated({"sites": sites})

    # Spy on the real, decorator-built ChunkedCall.
    seen: list[int | None] = []
    original_run = _chunking.ChunkedCall._run

    async def spy_run(self, max_concurrent):
        seen.append(max_concurrent)
        return await original_run(self, max_concurrent)

    monkeypatch.setattr(_chunking.ChunkedCall, "_run", spy_run)

    with dataretrieval.configure(Configuration(concurrency=2)):
        excinfo.value.call.resume()

    assert seen == [2], seen


def test_chunker_passes_through_non_429_runtime_error():
    """A non-429 ``RuntimeError`` (e.g. a 500) is not a quota signal;
    it must propagate unchanged so callers get the real cause."""
    state = {"i": 0}

    async def fetch(args):
        i = state["i"]
        state["i"] += 1
        if i == 2:
            raise RuntimeError("500: Internal server error.")
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(RuntimeError, match=r"^500:"):
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10]})


def test_chunker_wraps_service_unavailable_as_resumable():
    """A typed ``ServiceUnavailable`` (HTTP 5xx) is a transient
    transport failure: ``ChunkedCall`` must wrap it as
    ``ServiceInterrupted`` with the partial state, parallel to how
    a 429 becomes ``QuotaExhausted``. Once the upstream recovers,
    ``.call.resume()`` resumes only the still-pending chunks."""
    state = {"i": 0, "blow_up": True}

    async def fetch(args):
        i = state["i"]
        state["i"] += 1
        if i == 2 and state["blow_up"]:
            try:
                raise ServiceUnavailable("503: Service unavailable.")
            except ServiceUnavailable as cause:
                raise DataRetrievalError(str(cause)) from cause
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(ServiceInterrupted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10]})
    err = excinfo.value
    # Resumable: handle on .call with already-completed work preserved.
    assert err.call is not None
    # Async fan-out: only the i==2 chunk fails; the gather completes
    # the other four, so 4 of 5 are recorded before the failure is raised.
    assert err.completed_chunks == 4
    assert err.total_chunks == 5
    assert not err.call.partial_frame.empty
    # Upstream recovers; resuming completes the call.
    state["blow_up"] = False
    df, _ = err.call.resume()
    assert set(df["sites"]) == {"S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10}


def test_chunk_interrupted_base_class_catches_both():
    """``ChunkInterrupted`` is the common base for 429/5xx
    interruptions, so callers who want one retry policy across all
    transient failures can catch the base class. ``QuotaExhausted``
    and ``ServiceInterrupted`` must both subclass it."""
    assert issubclass(QuotaExhausted, ChunkInterrupted)
    assert issubclass(ServiceInterrupted, ChunkInterrupted)
    # ``ChunkInterrupted`` derives from ``DataRetrievalError`` like the rest of the
    # taxonomy (no ``RuntimeError`` mixin), so one ``except DataRetrievalError``
    # spans chunked and single-shot failures alike.
    assert issubclass(ChunkInterrupted, DataRetrievalError)
    assert not issubclass(ChunkInterrupted, RuntimeError)


def test_chunk_interrupted_pickles_as_degraded_across_process_boundary():
    """A real ChunkInterrupted has a live ChunkedCall whose ``fetch`` is not
    stdlib-picklable, so a worker raising it inside a multiprocessing /
    ProcessPoolExecutor pool could not return it. ``__getstate__`` drops
    ``.call`` and pickles the documented degraded ``call=None`` state: counts
    and retry-after value preserved, ``.resume()`` gone (un-resumable cross-process)."""
    import pickle

    plan = ChunkPlan(
        {"monitoring_location_id": ["A", "B", "C"]}, _fake_build, url_limit=8000
    )
    # A local function isn't picklable by reference, as in production, where
    # ChunkedCall.fetch is the undecorated _fetch_once shadowed by its wrapper.
    call = ChunkedCall(plan, lambda args: (pd.DataFrame(), None))
    exc = call.wrap_failure(RateLimited("429: too many requests", retry_after=12.0))
    assert isinstance(exc, QuotaExhausted) and exc.call is call
    # the live fetch handle alone can't pickle (what the override exists for)
    with pytest.raises((pickle.PicklingError, AttributeError)):
        pickle.dumps(exc.call.fetch)

    revived = pickle.loads(pickle.dumps(exc))
    assert isinstance(revived, QuotaExhausted)
    assert revived.call is None  # degraded: no cross-process resume handle
    assert revived.completed_chunks == exc.completed_chunks
    assert revived.total_chunks == exc.total_chunks
    assert revived.retry_after == 12.0
    assert str(revived) == str(exc)


def test_chunk_interrupted_with_partial_data_pickles_intact():
    """The degrade drops only the live ``.call``; the captured *partial work*
    must still cross the boundary so a worker can report what it completed.
    Exercises the path the no-completed-chunks case above doesn't: a real
    ``partial_frame`` (rows) and ``partial_response`` (a live ``httpx.Response``,
    which must itself remain picklable)."""
    import pickle

    plan = ChunkPlan(
        {"monitoring_location_id": ["A", "B", "C"]}, _fake_build, url_limit=8000
    )
    call = ChunkedCall(plan, lambda args: (pd.DataFrame(), None))
    # One chunk completed before the failure: a real frame + response.
    call._chunks[0] = (
        pd.DataFrame({"id": ["A"]}),
        httpx.Response(
            200,
            request=httpx.Request("GET", "https://example.invalid/a"),
            json={"features": []},
        ),
    )
    exc = call.wrap_failure(ServiceUnavailable("503: down"))
    assert exc.completed_chunks == 1
    assert not exc.partial_frame.empty and exc.partial_response is not None

    revived = pickle.loads(pickle.dumps(exc))
    assert revived.call is None
    assert revived.partial_frame["id"].tolist() == ["A"]
    assert isinstance(revived.partial_response, httpx.Response)
    assert revived.partial_response.status_code == 200


def test_connection_error_wrapped_as_service_interrupted():
    """A bare ``httpx.ConnectError`` (or any other transport-level
    ``httpx.HTTPError``) doesn't inherit from ``RuntimeError``;
    without the widened catch in ``_issue`` it would propagate uncaught
    and the user would lose the resumable handle to ``.call.resume()``.
    Verify ``ChunkedCall`` wraps it as ``ServiceInterrupted`` so
    partial progress is preserved."""
    state = {"i": 0, "blow_up": True}

    async def fetch(args):
        i = state["i"]
        state["i"] += 1
        if i == 2 and state["blow_up"]:
            raise httpx.ConnectError("connection reset")
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(ServiceInterrupted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10]})

    err = excinfo.value
    # Async fan-out: only the i==2 chunk fails; the other four complete.
    assert err.completed_chunks == 4
    assert err.call is not None
    # The transport exception is on __cause__ so callers can inspect it if needed.
    assert isinstance(err.__cause__, httpx.ConnectError)
    # Resume after the upstream recovers.
    state["blow_up"] = False
    df, _ = err.call.resume()
    assert set(df["sites"]) == {"S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10}


def test_invalid_url_wrapped_as_service_interrupted():
    """``httpx.InvalidURL`` does not inherit from
    ``httpx.HTTPError``. Without the widened catch in ``_issue`` /
    ``_classify_chunk_error`` an oversize follow-up URL propagates as
    raw ``InvalidURL`` and the user loses ``.call.resume()`` access
    to the partial state. Match the ConnectError test."""
    state = {"i": 0, "blow_up": True}

    async def fetch(args):
        i = state["i"]
        state["i"] += 1
        if i == 2 and state["blow_up"]:
            raise httpx.InvalidURL("URL is too long: 65536 bytes > 65000")
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(ServiceInterrupted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10]})

    err = excinfo.value
    # Async fan-out: only the i==2 chunk fails; the other four complete.
    assert err.completed_chunks == 4
    assert err.call is not None
    assert isinstance(err.__cause__, httpx.InvalidURL)
    # The top-level message must include the underlying cause text so
    # the user doesn't have to traverse ``__cause__`` to know what
    # failed (previously the message was generic "Service
    # error after K/N chunks; ... resume() once the upstream
    # recovers", with the real "URL too long" only visible via
    # ``.__cause__``).
    assert "InvalidURL" in str(err)
    assert "URL is too long" in str(err)


def test_service_interrupted_exposes_partial_frame_and_response():
    """Both ``QuotaExhausted`` AND ``ServiceInterrupted`` have ``partial_frame`` /
    ``partial_response`` directly on the exception. Previously only ``QuotaExhausted``
    had them, so a generic ``except ChunkInterrupted as exc: log(exc.partial_frame)``
    raised AttributeError on 5xx."""
    state = {"i": 0}

    async def fetch(args):
        i = state["i"]
        state["i"] += 1
        if i == 2:
            try:
                raise ServiceUnavailable("503: Service unavailable.")
            except ServiceUnavailable as cause:
                raise DataRetrievalError(str(cause)) from cause
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(ServiceInterrupted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10]})
    err = excinfo.value
    # Direct attribute access works for both subclasses now.
    assert hasattr(err, "partial_frame")
    assert hasattr(err, "partial_response")
    assert not err.partial_frame.empty
    assert err.partial_response is not None


def test_partial_frame_snapshot_stable_across_resume():
    """``exc.partial_frame`` / ``exc.partial_response`` snapshot the state at raise
    time. Calling ``exc.call.resume()`` advances the underlying ``ChunkedCall`` but must
    NOT mutate the snapshot on the exception; otherwise a diagnostic that reads
    ``exc.partial_frame`` after a resume reads post-resume state under a name that
    denotes pre-resume state."""
    state = {"i": 0, "blow_up": True}

    async def fetch(args):
        i = state["i"]
        state["i"] += 1
        if i == 2 and state["blow_up"]:
            raise RateLimited("429: Too many requests.")
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(QuotaExhausted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10]})
    err = excinfo.value
    snapshot_rows = len(err.partial_frame)
    assert snapshot_rows > 0  # two chunks worth of data captured

    # Resume; the live view on .call grows.
    state["blow_up"] = False
    err.call.resume()
    assert len(err.call.partial_frame) > snapshot_rows

    # The exception's snapshot must NOT advance.
    assert len(err.partial_frame) == snapshot_rows


def test_partial_frame_snapshot_is_a_copy_when_single_chunk():
    """``_combine_chunk_frames`` returns ``non_empty[0]`` verbatim on
    its single-frame fast path. ``ChunkInterrupted.__init__`` must therefore
    ``.copy()`` so an in-place mutation of the underlying chunk frame (e.g. user
    diagnostic code adding a column on the live view) doesn't leak through the
    snapshot. Companion to ``test_partial_frame_snapshot_stable_across_resume``,
    which uses ≥2 completed chunks and so goes through ``pd.concat`` (which
    already produces a new frame).
    """
    state = {"i": 0, "blow_up": True}

    async def fetch(args):
        i = state["i"]
        state["i"] += 1
        if i == 1 and state["blow_up"]:
            raise RateLimited("429: Too many requests.")
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    # 2 sites at url_limit=240 → 2 singleton chunks. The 429 occurs
    # on the SECOND chunk and the gather completes the other, so the
    # exception captures exactly ONE completed chunk, the path where
    # _combine_chunk_frames aliases its single non-empty frame.
    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(QuotaExhausted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10]})
    err = excinfo.value
    assert err.completed_chunks == 1

    snapshot_cols = list(err.partial_frame.columns)
    # Mutate the underlying chunk in place; the snapshot must NOT
    # reflect the mutation.
    err.call._chunks[0][0]["extra"] = 0
    assert list(err.partial_frame.columns) == snapshot_cols
    assert "extra" not in err.partial_frame.columns


def test_combine_chunk_responses_returns_independent_headers():
    """The aggregated response's ``.headers`` must be a new ``httpx.Headers``, so
    mutations by downstream callers (logging hooks, metadata extensions) cannot
    back-propagate into the underlying chunk response's headers, which remain in
    ``ChunkedCall._chunks``."""
    r0 = mock.Mock(
        elapsed=datetime.timedelta(seconds=0.1), headers={"X-Foo": "0"}, url="u0"
    )
    r1 = mock.Mock(
        elapsed=datetime.timedelta(seconds=0.2), headers={"X-Foo": "1"}, url="u1"
    )
    head = _combine_chunk_responses([r0, r1], canonical_url=None)

    # Aggregate has a chunk's headers (here the last, as the fallback when
    # neither reports a rate limit)...
    assert head.headers["X-Foo"] == "1"
    # ...but mutating the aggregate must not back-propagate.
    head.headers["X-Trace-Id"] = "abc"
    assert "X-Trace-Id" not in r1.headers
    assert "X-Trace-Id" not in r0.headers


def test_combine_chunk_responses_surfaces_lowest_remaining():
    """``x-ratelimit-remaining`` reports the LOWEST any chunk received (the
    quota left after the fan-out). Under concurrency the last-by-index
    response need not be the one the server processed last."""
    r0 = mock.Mock(
        elapsed=datetime.timedelta(seconds=0.1),
        headers={"x-ratelimit-remaining": "5"},  # lowest, but first by index
        url="u0",
    )
    r1 = mock.Mock(
        elapsed=datetime.timedelta(seconds=0.2),
        headers={"x-ratelimit-remaining": "99"},  # last by index, but higher
        url="u1",
    )
    head = _combine_chunk_responses([r0, r1], canonical_url=None)
    assert head.headers["x-ratelimit-remaining"] == "5"


def test_paginate_terminates_on_empty_string_cursor():
    """``_paginate``'s loop predicate is ``while cursor is not None``.
    Parse-response wrappers in ``_walk_pages`` / ``stats.get_data``
    coerce falsy non-None values to None so an empty-string next-
    cursor (a real-but-unusual end-of-stream sentinel some pagination
    APIs use) does not cause an infinite ``follow_up('')`` loop."""
    # Synthesize an OGC response with numberReturned > 0 and a "next"
    # link whose href is an empty string, simulating a server-side
    # sentinel that ``_next_req_url`` reads as ``""``.
    body_with_empty_next = {
        "numberReturned": 1,
        "features": [{"id": "1", "properties": {"val": "a"}}],
        "links": [{"rel": "next", "href": ""}],
    }
    resp = mock.MagicMock(spec=httpx.Response)
    resp.status_code = 200
    resp.url = "https://example.com/items?limit=1"
    resp.elapsed = datetime.timedelta(seconds=0.1)
    resp.headers = {}
    resp.json.return_value = body_with_empty_next

    client = mock.AsyncMock(spec=httpx.AsyncClient)
    client.send.return_value = resp

    req = mock.MagicMock(spec=httpx.Request)
    req.method = "GET"
    req.headers = {}
    req.content = b""
    req.url = "https://example.com/items?limit=1"

    df, _ = asyncio.run(_engine._walk_pages(geopd=False, req=req, client=client))

    # Single send + zero follow-ups: the loop terminated on the empty cursor.
    assert client.send.called
    assert not client.request.called
    assert len(df) == 1


def test_combine_chunk_frames_does_not_collapse_none_ids():
    """``drop_duplicates(subset='id')`` treats NaN==NaN as duplicate,
    so a blanket dedup would collapse every id-less row into one and lose
    those rows without an error. The function must dedupe only the id-bearing
    rows and preserve id-less rows verbatim."""
    # Frame A has real ids; frame B has feature-IDs of None for two
    # different rows that must both be kept.
    df_a = pd.DataFrame({"id": ["x", "y"], "val": [1, 2]})
    df_b = pd.DataFrame({"id": [np.nan, np.nan], "val": [3, 4]})
    combined = _combine_chunk_frames([df_a, df_b])

    # 4 rows preserved: 2 id-bearing + 2 id-less (NaN rows NOT merged).
    assert len(combined) == 4
    assert sorted(combined["val"].tolist()) == [1, 2, 3, 4]


@pytest.mark.parametrize("null", [None, np.nan])
@pytest.mark.parametrize(
    "typed",
    [
        pd.Series(["a", "b"]),
        pd.Series([1.5, 2.5]),
        pd.Series(pd.to_datetime(["2020-01-01", "2020-01-02"], utc=True)),
    ],
    ids=["text", "float", "datetime"],
)
def test_combine_chunk_frames_types_a_column_the_same_however_it_was_split(typed, null):
    """A chunk with only nulls in a column has it as ``object`` (or, for NaN,
    ``float64``), and a plain concat widens the other chunks' column to
    ``object``: on pandas 3, a text column became ``object`` instead of
    ``str``."""
    nulls = pd.DataFrame({"value": [null], "id": ["z"]})
    rows = pd.DataFrame({"id": ["x", "y"], "value": typed})

    combined = _combine_chunk_frames([nulls, rows])

    assert list(combined.columns) == ["value", "id"]
    assert combined["value"].dtype == typed.dtype
    assert combined["value"].isna().tolist() == [True, False, False]


@pytest.mark.parametrize("null", [None, np.nan], ids=["None", "NaN"])
@pytest.mark.parametrize(
    ("values", "expected"),
    [
        (["a", "b"], pd.Series(["a"]).dtype),
        ([1.5, 2.5], np.dtype("float64")),
        ([1, 2], np.dtype("float64")),
        (
            pd.to_datetime(["2020-01-01", "2020-01-02"], utc=True),
            pd.to_datetime(["2020-01-01"], utc=True).dtype,
        ),
        ([["a"], ["b"]], np.dtype("object")),
    ],
    ids=["text", "float", "int", "datetime-utc", "list"],
)
def test_concat_frames_types_a_column_from_its_values(values, expected, null):
    """A frame with only nulls in a column does not change its type. A list
    column stays ``object``."""
    typed = pd.DataFrame({"value": pd.Series(values)})
    nulls = pd.DataFrame({"value": [null]})

    for frames in ([nulls, typed], [typed, nulls]):
        combined = _concat_frames(frames)
        assert combined["value"].dtype == expected
        assert len(combined) == 3


def test_concat_frames_keeps_a_bool_column_object_beside_none():
    """``bool`` plus an all-``None`` frame stays ``object``. Beside an all-NaN
    frame the type depends on frame order, so it is not pinned."""
    typed = pd.DataFrame({"value": [True, False]})
    nulls = pd.DataFrame({"value": [None]})

    for frames in ([nulls, typed], [typed, nulls]):
        assert _concat_frames(frames)["value"].dtype == np.dtype("object")


def test_combine_chunk_frames_still_dedupes_overlapping_ids():
    """Duplicate feature IDs collapse regardless of why chunks overlap."""
    df_a = pd.DataFrame({"id": ["x", "y"], "val": [1, 2]})
    df_b = pd.DataFrame({"id": ["y", "z"], "val": [2, 3]})
    combined = _combine_chunk_frames([df_a, df_b])
    assert sorted(combined["id"].tolist()) == ["x", "y", "z"]


def test_list_axis_chunks_dedupe_repeated_feature_ids():
    """Repeated list values can select the same feature in separate chunks."""

    @multi_value_chunked(build_request=_fake_build, url_limit=8000)
    async def fetch(args):
        return (
            pd.DataFrame({"id": ["feature-1"], "site": [args["sites"][0]]}),
            _quota_response(500),
        )

    with parallel_chunks(2):
        frame, _ = fetch({"sites": ["A", "A"]})

    assert frame.to_dict(orient="records") == [{"id": "feature-1", "site": "A"}]


def test_retry_after_surfaces_on_quota_exhausted():
    """If the 429 response includes a ``Retry-After`` header,
    ``QuotaExhausted`` must copy that delay from the typed transport
    exception (``RateLimited.retry_after``) so callers can apply the
    server's value."""
    state = {"i": 0}

    async def fetch(args):
        state["i"] += 1
        if state["i"] >= 3:
            try:
                raise RateLimited("429: Too many requests.", retry_after=42.0)
            except RateLimited as cause:
                raise DataRetrievalError(str(cause)) from cause
        return (
            pd.DataFrame({"sites": list(args["sites"])}),
            _quota_response(500),
        )

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(QuotaExhausted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10, "S5" * 10]})
    assert excinfo.value.retry_after == 42.0


def test_quota_exhausted_message_points_at_resume():
    """The error message must include the chunk offset and the resume
    call, because ``partial_frame`` is easy to misuse without it."""
    e = QuotaExhausted(
        completed_chunks=7,
        total_chunks=20,
    )
    msg = str(e)
    assert "7/20" in msg
    assert "429" in msg
    assert ".call.resume()" in msg


def test_request_bytes_sums_url_and_content():
    """``_request_bytes`` returns ``len(str(url)) + len(content)``.

    ``httpx.Request`` always has ``.content`` as ``bytes`` (the
    constructor normalizes ``data``/``json``/``content`` inputs), so
    the chunker needs only to size that single attribute alongside
    the URL.
    """
    # GET request with no body
    req = httpx.Request("GET", "https://x.example/ab")
    assert _request_bytes(req) == len("https://x.example/ab")

    # POST request with content
    req = httpx.Request("POST", "https://x.example/ab", content=b"cd")
    assert _request_bytes(req) == len("https://x.example/ab") + 2


def test_safe_request_bytes_treats_invalid_url_as_overflow():
    """``httpx.URL`` enforces a 64 KB cap per URL component and raises
    ``httpx.InvalidURL`` for anything bigger, e.g. comma-joining all
    California stream sites in one query. The planner's halving loop
    must keep shrinking past that cap; the
    contract is that ``_safe_request_bytes`` returns ``url_limit + 1``
    (a value strictly greater than the limit) when ``build_request``
    raises ``InvalidURL``."""

    def build_request(**kwargs):
        raise httpx.InvalidURL("URL too long")

    url_limit = 8000
    assert _safe_request_bytes(build_request, {}, url_limit) == url_limit + 1


def test_chunk_plan_handles_initial_url_overflow():
    """A user query whose unchunked URL exceeds the 64 KB
    ``httpx.URL`` cap (e.g. 5000+ site IDs comma-joined) must not
    make ``ChunkPlan.__init__`` raise; the planner falls back to a
    worst-case chunk URL for ``canonical_url`` and proceeds to
    halve the over-limit axes normally."""
    real_build = _fake_build

    def overflowing_build(**kwargs):
        # Mimic httpx: any single sub-arg whose ``sites`` list has
        # more than 2 entries fails URL construction (proxy for a
        # 64 KB overflow at the worst case).
        if len(kwargs.get("sites", [])) > 2:
            raise httpx.InvalidURL("URL > 64 KB")
        return real_build(**kwargs)

    sites = ["S" * 10 + str(i) for i in range(8)]
    plan = ChunkPlan({"sites": sites}, overflowing_build, url_limit=8000)
    # Planner kept halving until every worst-case sub-arg had ≤2 sites.
    assert all(len(c) <= 2 for c in plan.chunks["sites"])
    assert plan.total > 1
    # canonical_url fell back to a constructable worst-case URL.
    assert plan.canonical_url is not None


def test_multi_value_chunked_restores_canonical_url():
    """When chunking fans out, the aggregated response's ``.url`` must
    describe the *user's original* query (rebuilt from the unchunked
    args), not the first chunk's URL. Callers logging ``md.url`` for
    reproducibility need the full query."""
    sites = ["S" * 10 + str(i) for i in range(4)]
    sub_urls: list[str] = []

    @multi_value_chunked(build_request=_fake_build, url_limit=240)
    async def fetch(args):
        # Each sub-response has the chunked chunk_args's URL, so
        # without canonical restoration the first chunk's URL would
        # leak through to md.url.
        sub_url = _fake_build(**args).url
        sub_urls.append(sub_url)
        resp = mock.Mock(elapsed=datetime.timedelta(seconds=0.1))
        resp.headers = {}
        resp.url = sub_url
        return pd.DataFrame(), resp

    _df, md = fetch({"sites": sites})

    assert len(sub_urls) > 1, "test setup error: chunker didn't fan out"
    # md.url must equal the URL the unchunked query would have produced.
    assert md.url == _fake_build(sites=sites).url
    # And differ from every chunk's URL (each has a smaller list).
    assert all(md.url != u for u in sub_urls)
    # The canonical URL is strictly bigger byte-wise than any chunk.
    assert all(len(md.url) > len(u) for u in sub_urls)


def test_extract_axes_skips_filter_passed_as_list():
    """Guard: ``filter`` is documented as a string. If a caller
    mistakenly passes it as a list, ``_extract_axes`` must NOT create a
    comma-joined list axis for it, because comma-joining CQL clauses inside
    the URL would produce a malformed filter expression. The filter
    axis is built only via top-level-OR splitting of the string form."""
    args = {
        "monitoring_location_id": ["USGS-A", "USGS-B"],
        "filter": ["a='1'", "a='2'"],  # malformed input
        "filter_lang": ["cql-text", "cql-json"],  # ditto
    }
    keys = {ax.arg_key for ax in _extract_axes(args)}
    assert keys == {"monitoring_location_id"}


def test_extract_axes_skips_scalar_contract_params():
    """``limit`` and ``skip_geometry`` are scalars by contract
    (``int | None`` and ``bool | None`` respectively). If a caller passes
    a list despite the annotation (e.g. ``limit=["100","200"]`` after an
    incorrect cast), ``_extract_axes`` must NOT treat it as a multi-value
    axis. Chunking ``limit`` would fan into separate
    paginated queries with different per-request caps; chunking
    ``skip_geometry`` would emit chunks with conflicting
    geometry-output settings."""
    args = {
        "monitoring_location_id": ["USGS-A", "USGS-B"],
        "limit": ["100", "200"],
        "skip_geometry": ["true", "false"],
    }
    keys = {ax.arg_key for ax in _extract_axes(args)}
    assert keys == {"monitoring_location_id"}


def test_joint_planner_url_construction_long_filter_and_long_sites():
    """Stress test: 20 datetime OR-clauses combined with 100 USGS
    site IDs. Every chunk URL built from the plan must fit the
    8000-byte limit, the joint planner must emit fewer chunks than splitting
    the filter to singletons and chunking the lists separately, and the
    partitioned filters must union to the user's original filter expression.

    Uses the real ``_construct_api_requests`` builder so the test
    catches URL-encoding differences that a fake builder would miss.
    """
    # The AGENCY-ID site format: USGS-{8 digits}. 500 sites is
    # enough to force the URL well past the 8000-byte server limit
    # without any filter contribution.
    sites = [f"USGS-{i:08d}" for i in range(500)]
    # 20 datetime equality clauses; each ~30 bytes raw, more after URL
    # encoding (the apostrophes and `:` characters expand).
    clauses = [
        f"time='2024-{m:02d}-{d:02d}T00:00:00Z'"
        for m in range(1, 6)
        for d in (1, 8, 15, 22)
    ]
    assert len(clauses) == 20
    filter_expr = " OR ".join(clauses)

    args = {
        "collection": "daily",
        "monitoring_location_id": sites,
        "filter": filter_expr,
    }
    url_limit = 8000

    plan = ChunkPlan(args, _construct_api_requests, url_limit)
    assert plan.total > 1, "expected a multi-chunk plan for over-limit request"

    # Iterate over every chunk the plan would issue and assert URL fits.
    over_limit = []
    for chunk_args in plan.iter_chunk_args():
        req = _construct_api_requests(**chunk_args)
        url_len = len(str(req.url)) + len(req.content)
        if url_len > url_limit:
            over_limit.append((url_len, chunk_args))
    assert not over_limit, (
        f"{len(over_limit)} chunk(s) exceeded the URL limit; first: {over_limit[0]}"
    )

    # Each axis's chunks must union back to its original atoms exactly
    # once, with no clause or site dropped and no duplicate introduced.
    for axis in plan.axes:
        seen = [a for chunk in plan.chunks[axis.arg_key] for a in chunk]
        assert sorted(seen) == sorted(axis.atoms), (
            f"axis {axis.arg_key} partition lost or duplicated atoms"
        )

    # Plan must stay under the all-singleton worst case (singleton sites
    # × all filter clauses singleton = 500 * 20 = 10,000); uniform
    # greedy halving of these inputs cuts that by at least 20×.
    assert plan.total < 500, f"joint plan emitted {plan.total} chunks (expected <500)"


def test_combine_chunk_frames_all_empty_preserves_geo_type():
    """An all-empty chunk list preserves the ``GeoDataFrame`` type.
    Dropping empties before concat exists to prevent type
    downgrade; the all-empty branch must keep the same contract."""
    pytest.importorskip("geopandas")
    import geopandas as gpd

    empty_gdfs = [gpd.GeoDataFrame() for _ in range(3)]
    combined = _combine_chunk_frames(empty_gdfs)
    assert isinstance(combined, gpd.GeoDataFrame), (
        f"all-empty combine returned {type(combined).__name__}; expected GeoDataFrame"
    )


def test_combine_chunk_frames_single_frame_is_safe_to_mutate():
    """``_combine_chunk_frames`` returns a frame independent of its
    input on the single-chunk fast path. A caller mutating
    ``call.partial_frame`` (a live view) must not back-propagate into
    the underlying ``_chunks[0][0]`` frame."""
    chunk = pd.DataFrame({"id": ["A", "B"], "value": [1, 2]})
    returned = _combine_chunk_frames([chunk])
    returned["new_col"] = "x"
    assert "new_col" not in chunk.columns


def test_iter_chunk_args_passthrough_yields_a_copy():
    """``ChunkPlan.iter_chunk_args`` yields a new dict on every path
    (passthrough and chunked), so a ``fetch_once`` that mutates the
    dict it receives cannot corrupt ``ChunkPlan.args``."""
    args = {"monitoring_location_id": ["USGS-A"], "limit": 100}
    plan = ChunkPlan(args, _fake_build, url_limit=8000)
    sub = next(plan.iter_chunk_args())
    sub["monitoring_location_id"] = "mutated"
    sub["new_key"] = "leaked"
    assert plan.args["monitoring_location_id"] == ["USGS-A"]
    assert "new_key" not in plan.args


# --- async fan-out path ----------------------------------------------------
#
# Every chunk is gathered over one ``httpx.AsyncClient`` and
# concurrency is bounded by an ``asyncio.Semaphore`` sized from the effective
# configuration (the client's connection pool is sized to
# match, but the semaphore is the throttle; see ``ChunkedCall._run``).
# The conftest's ``_pin_chunker_env`` autouse pins
# ``API_USGS_CONCURRENT=1`` (sequential dispatch) for the whole suite;
# each test below raises it so the gather can dispatch chunks
# under a wider cap. The decorated async fetcher is the SAME one used on
# both first-run and resume. No real ``httpx.AsyncClient`` round-trip
# occurs (the fakes return mock data), even though
# :meth:`ChunkedCall._run` opens one for pool management.


def _async_chunked_fetch(monkeypatch, fetch_async, *, max_concurrent=16):
    """Decorate a deterministic chunkable async fetch with a wide-pool
    gather forced on via ``API_USGS_CONCURRENT``."""
    monkeypatch.setenv("API_USGS_CONCURRENT", str(max_concurrent))
    return multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch_async)


def _atom_id(args):
    """Build a deterministic id for a sub-args dict, used as the dedup key."""
    return ",".join(args["sites"]) if isinstance(args["sites"], list) else args["sites"]


def _ok_response(remaining=None):
    headers = {} if remaining is None else {_QUOTA_HEADER: str(remaining)}
    return mock.Mock(elapsed=datetime.timedelta(seconds=0.1), headers=headers)


def test_async_fan_out_emits_one_call_per_chunk(monkeypatch):
    """The fan-out calls every sub-args exactly once, dispatched
    concurrently."""
    seen_args = []

    async def fetch_async(args):
        seen_args.append(tuple(args["sites"]))
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response()

    fetch = _async_chunked_fetch(monkeypatch, fetch_async)

    df, _ = fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})

    # Planner halves the 4-site list, so 2 sub-args → 2 async calls.
    assert len(seen_args) > 1
    # Every sub-args atom is union-recovered.
    assert sorted({s for tup in seen_args for s in tup}) == sorted(
        ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]
    )
    # Frames concat to one row per chunk id, in deterministic order.
    assert len(df) == len(seen_args)


def test_async_fan_out_aggregates_headers_from_latest_completion(monkeypatch):
    """Aggregated headers come from the most recently completed chunk.

    Completion order can differ from index order under concurrent dispatch, so
    rate-limit headers should come from whichever chunk finished
    last, not from the highest sub-args index.
    """

    async def fetch_async(args):
        if "S1" * 10 in args["sites"]:
            await asyncio.sleep(0.02)
            return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response(remaining=11)
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response(remaining=77)

    fetch = _async_chunked_fetch(monkeypatch, fetch_async)
    _, response = fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})
    assert response.headers[_QUOTA_HEADER] == "11"


def test_async_fan_out_failure_yields_resumable_call(monkeypatch):
    """A transient 5xx mid-fan-out raises ``ServiceInterrupted`` whose
    ``.call`` is a ``ChunkedCall`` that keeps the completed chunks
    in a sparse index map. ``exc.call.resume()`` re-issues only the
    unfinished chunks, through the same async fetcher and the same
    async runner, on a new gather."""
    # One async fetcher serves both first-run and resume. On the first
    # gather it lets exactly one chunk succeed and fails the rest
    # transiently; once ``blow_up`` is cleared the resume gather completes
    # every still-pending chunk. ``calls`` counts every invocation
    # across both gathers so we can assert resume only re-issued the incomplete chunks.
    state = {"first_success": False, "blow_up": True}
    calls = {"n": 0}

    async def fetch_async(args):
        calls["n"] += 1
        if state["blow_up"]:
            # Let the first dispatched chunk through, fail the rest.
            if not state["first_success"]:
                state["first_success"] = True
                return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response(
                    remaining=99
                )
            raise ServiceUnavailable("503: simulated")
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response(remaining=99)

    fetch = _async_chunked_fetch(monkeypatch, fetch_async)

    with pytest.raises(ServiceInterrupted) as exc_info:
        fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})

    interrupted = exc_info.value
    assert interrupted.call is not None, "interruption must be resumable"
    # Exactly one chunk completed; the rest are still incomplete.
    assert interrupted.completed_chunks == 1
    assert interrupted.total_chunks > 1

    # Resume re-issues only the missing chunks, via the same async
    # runner the first run used.
    state["blow_up"] = False
    calls_before = calls["n"]
    df, _ = interrupted.call.resume()
    calls_on_resume = calls["n"] - calls_before
    assert calls_on_resume == interrupted.total_chunks - 1
    # Final frame unions every sub-args.
    assert len(df) == interrupted.total_chunks


def test_async_fan_out_resume_applies_finalize(monkeypatch):
    """The ``finalize`` injected for a wide-pool call is kept across the interruption
    (stored on the ``ChunkedCall`` through the anyio portal), so ``exc.call.resume()``
    still returns the finalized shape. This guards the run -> resume -> finalize path.
    Partials stay raw (no finalize in the exception ctor)."""

    def finalize(frame, response):
        return frame.assign(finalized=True), ("MD", response)

    state = {"first_success": False, "blow_up": True}

    async def fetch_async(args):
        if state["blow_up"]:
            if not state["first_success"]:
                state["first_success"] = True
                return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response(
                    remaining=99
                )
            raise ServiceUnavailable("503: simulated")
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response(remaining=99)

    fetch = _async_chunked_fetch(monkeypatch, fetch_async)

    sites = ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]
    with pytest.raises(ServiceInterrupted) as exc_info:
        fetch({"sites": sites}, finalize=finalize)

    # Partial snapshot stays raw because building the exception must not finalize.
    assert "finalized" not in exc_info.value.partial_frame.columns
    # Resume applies the finalize stored on the ChunkedCall.
    state["blow_up"] = False
    df, md = exc_info.value.call.resume()
    assert "finalized" in df.columns
    assert md[0] == "MD"


def test_wide_concurrency_uses_async_fetcher_with_no_warning(monkeypatch):
    """The single async fetcher applies a wide ``API_USGS_CONCURRENT``
    directly: every chunk fans out across it and NO ``UserWarning`` is
    emitted."""
    calls = []
    monkeypatch.setenv("API_USGS_CONCURRENT", "16")

    @multi_value_chunked(build_request=_fake_build, url_limit=240)
    async def fetch(args):
        calls.append(tuple(args["sites"]))
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response()

    with warnings.catch_warnings():
        warnings.simplefilter("error")  # any UserWarning would fail the test
        df, _ = fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})

    assert len(calls) > 1  # the gather fanned out across every chunk
    assert len(df) == len(calls)


# Eight 20-char sites against ``url_limit=240`` (base 200): any two atoms
# joined overflow the 40-byte budget, so the planner produces eight
# singleton chunks, enough fan-out to observe the concurrency semaphore.
_EIGHT_SINGLETON_SITES = [f"S{i}" * 10 for i in range(8)]


def _concurrency_probe(in_flight):
    """An async fetch that records the high-water mark of concurrent
    invocations in ``in_flight`` (keys ``now``/``max``). The ``sleep(0)``
    yields to the loop while "in flight", so overlap is observable."""

    async def fetch_async(args):
        in_flight["now"] += 1
        in_flight["max"] = max(in_flight["max"], in_flight["now"])
        await asyncio.sleep(0)
        in_flight["now"] -= 1
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response()

    return fetch_async


@pytest.mark.parametrize(
    ("cap", "expected_high_water"),
    [
        pytest.param(2, 2, id="capped"),
        pytest.param("unbounded", len(_EIGHT_SINGLETON_SITES), id="unbounded"),
    ],
)
def test_fan_out_in_flight_high_water_mark_is_the_cap(
    monkeypatch, cap, expected_high_water
):
    """The fetch-level high-water mark of concurrent chunks IS the
    ``API_USGS_CONCURRENT`` cap (concurrency up to it, never past
    it), and ``unbounded`` means every chunk concurrently.

    Regression: the cap used to be enforced only by the shared client's
    connection-pool size, so chunks beyond it queued on connection
    *acquisition*, subject to the client's pool-acquire timeout (see
    ``ChunkedCall._run``). The semaphore makes excess chunks wait before
    they reach the pool.
    """
    in_flight = {"now": 0, "max": 0}
    fetch = _async_chunked_fetch(
        monkeypatch, _concurrency_probe(in_flight), max_concurrent=cap
    )

    df, _ = fetch({"sites": list(_EIGHT_SINGLETON_SITES)})

    assert len(df) == len(_EIGHT_SINGLETON_SITES)  # all chunks completed
    assert in_flight["max"] == expected_high_water


def test_configure_concurrency_controls_dispatch(monkeypatch):
    """The highest-precedence block setting reaches the execution semaphore."""
    monkeypatch.setenv("API_USGS_CONCURRENT", "1")
    in_flight = {"now": 0, "max": 0}
    fetch = multi_value_chunked(build_request=_fake_build, url_limit=240)(
        _concurrency_probe(in_flight)
    )

    with dataretrieval.configure(Configuration(concurrency=2)):
        df, _ = fetch({"sites": list(_EIGHT_SINGLETON_SITES)})

    assert len(df) == len(_EIGHT_SINGLETON_SITES)
    assert in_flight["max"] == 2


def test_fan_out_outlives_pool_timeout_on_real_transport(monkeypatch):
    """End-to-end regression for the pool-timeout starvation bug: the fan-out must
    complete even when every pooled connection stays busy past the client's pool-acquire
    timeout (the stall mechanism is documented on ``ChunkedCall._run``; at production
    scale, a batch of large, slowly-streaming pages).

    Chunks here send real HTTP to a slow localhost server through the chunker's shared
    client; fakes can't catch this, since ``MockTransport`` bypasses the connection
    pool. With the pool as the only throttle, 2 connections busy for 0.35 s each and the
    0.2 s pool timeout pinned below, the 2 queued chunks waited the full timeout with no
    completion to reset their timers → ``httpx.PoolTimeout`` → (retries exhausted,
    ``API_USGS_RETRIES=0``) a spurious resumable ``ServiceInterrupted``. Because they
    wait on the semaphore, queued chunks never reach the pool and the call completes.
    """

    class _SlowHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # keepalive, so pooled connections reuse

        def do_GET(self):
            time.sleep(0.35)  # hold the connection busy past the pool timeout
            body = b'{"ok": true}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):  # suppress the server's request log
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _SlowHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    # Everything past the thread start is in the try, so any setup failure
    # (monkeypatch, decorator construction) still tears the server down.
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/"

        # Scale the production pool timeout (see ``HTTPX_DEFAULTS``) down to
        # 0.2 s so the pre-semaphore failure mode reproduces in test time.
        monkeypatch.setitem(
            HTTPX_DEFAULTS, "timeout", httpx.Timeout(5.0, connect=1.0, pool=0.2)
        )

        async def fetch_async(args):
            client = get_active_client()
            assert client is not None, "chunk must use the shared client"
            resp = await client.get(url)
            assert resp.status_code == 200
            return pd.DataFrame({"id": [_atom_id(args)]}), resp

        sites = _EIGHT_SINGLETON_SITES[:4]  # 2 in flight + 2 queued, 2 waves
        fetch = _async_chunked_fetch(monkeypatch, fetch_async, max_concurrent=2)
        df, _ = fetch({"sites": sites})
        assert len(df) == len(sites)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_async_fan_out_runs_inside_running_event_loop(monkeypatch):
    """The parallel fan-out works even when the caller is already inside a
    running event loop (Jupyter / async apps): the anyio blocking portal
    runs it in a worker thread, so it does not raise a nested
    ``asyncio.run`` error."""
    monkeypatch.setenv("API_USGS_CONCURRENT", "16")
    async_calls = []

    @multi_value_chunked(build_request=_fake_build, url_limit=240)
    async def fetch(args):  # the single async fetcher
        async_calls.append(tuple(args["sites"]))
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response()

    async def driver():  # call the sync getter from within a running loop
        # The sync wrapper runs the async core through the anyio portal in
        # a worker thread, so it works even inside a running event loop
        # without raising a nested-``asyncio.run`` error.
        return fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})

    df, _ = asyncio.run(driver())
    assert len(async_calls) > 1  # every chunk ran on the async path
    assert len(df) == len(async_calls)


def test_async_fan_out_cancellation_wins_over_transient_sibling(monkeypatch):
    """``asyncio.CancelledError`` raised by any chunk must
    propagate unmodified, even when a sibling raises a recognized
    transient (which would otherwise wrap as a resumable
    :class:`ChunkInterrupted`). Cancellation is asyncio's abort
    signal; letting a transient-classification path consume it
    would suppress the user's stop request.

    ``fetch_async`` has no ``await`` in its body, so the gather schedules
    the tasks in submission order and each runs synchronously to its
    raise, making ``call_count`` deterministic: 1 = first chunk
    (success), 2 = second chunk (transient), 3 = third chunk (cancel).

    Through the sync→async blocking portal an in-flight cancellation reaches the caller
    as ``concurrent.futures.CancelledError`` (the thread-boundary cancellation type)
    rather than ``asyncio.CancelledError``. Either type propagates unmodified; it is
    not suppressed and wrapped as a resumable ``ChunkInterrupted``.
    """
    call_count = {"async": 0}

    async def fetch_async(args):
        call_count["async"] += 1
        if call_count["async"] == 1:
            return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response(remaining=99)
        if call_count["async"] == 2:
            raise ServiceUnavailable("503: transient sibling")
        if call_count["async"] == 3:
            raise asyncio.CancelledError("user cancel")
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response(remaining=99)

    fetch = _async_chunked_fetch(monkeypatch, fetch_async)

    # 8 × 20-byte sites force the planner to >=3 sub-args under
    # url_limit=240, so the fan-out gather includes at least the
    # transient (call 2) AND the cancellation (call 3).
    sites = [f"S{i}" * 10 for i in range(1, 9)]

    with pytest.raises((asyncio.CancelledError, concurrent.futures.CancelledError)):
        fetch({"sites": sites})


def test_combine_chunk_responses_does_not_mutate_input_urls():
    """Regression for the _set_response_url aliasing bug.

    ``_combine_chunk_responses`` shallow-copies the first response; if the canonical-URL
    override is applied by mutating the bound ``request.url``, the shallow alias
    back-propagates the URL change into the underlying chunk-0 response, breaking the
    documented 'input responses are not mutated' invariant. The fix swaps in a new
    ``httpx.Request``.
    """
    req1 = httpx.Request("GET", "https://example.com/chunk0")
    req2 = httpx.Request("GET", "https://example.com/chunk1")
    r1 = httpx.Response(200, request=req1)
    r2 = httpx.Response(200, request=req2)

    out = _combine_chunk_responses(
        [r1, r2], canonical_url="https://canonical.example/full"
    )
    assert str(out.url) == "https://canonical.example/full"
    # The inputs and their bound requests must be unchanged.
    assert str(r1.url) == "https://example.com/chunk0"
    assert str(r2.url) == "https://example.com/chunk1"
    assert str(req1.url) == "https://example.com/chunk0"
    assert str(req2.url) == "https://example.com/chunk1"


# ---------------------------------------------------------------------------
# Retry-with-backoff: RetryPolicy + _retryable + driver + decorator composition.
# Conftest pins API_USGS_RETRIES=0, so these tests opt in explicitly and
# patch the chunking module's ``asyncio.sleep`` to a no-op (no real backoff).
# ---------------------------------------------------------------------------


def _wrap_cause(transport_exc):
    """Wrap ``transport_exc`` the way ``_walk_pages`` does (a base
    ``DataRetrievalError`` with the typed transport error on ``__cause__``) so
    chain traversal is exercised realistically."""
    try:
        raise DataRetrievalError("Paginated request failed") from transport_exc
    except DataRetrievalError as wrapped:
        return wrapped


# -- RetryPolicy (pure value object) ----------------------------------------


def test_retry_policy_backoff_full_jitter_within_ceiling():
    policy = RetryPolicy(base_backoff=2.0, max_backoff=30.0)
    for attempt, ceiling in [(1, 2.0), (2, 4.0), (3, 8.0), (5, 30.0)]:
        samples = [policy.backoff(attempt, None) for _ in range(200)]
        assert all(0.0 <= s <= ceiling for s in samples)
        # Full jitter varies and falls below the ceiling.
        assert min(samples) < ceiling


def test_retry_policy_should_retry_exhaustion():
    policy = RetryPolicy(max_retries=2)
    assert policy.should_retry(attempt=1, retry_after=None)
    assert policy.should_retry(attempt=2, retry_after=None)
    assert not policy.should_retry(attempt=3, retry_after=None)


def test_retry_policy_long_retry_after_escalates():
    policy = RetryPolicy(max_retries=5, retry_after_cap=60.0)
    assert policy.should_retry(attempt=1, retry_after=30.0)  # waited out inline
    assert not policy.should_retry(attempt=1, retry_after=120.0)  # escalates


def test_retry_policy_from_config(monkeypatch):
    monkeypatch.setenv("API_USGS_RETRIES", "2")
    assert RetryPolicy.from_configuration().max_retries == 2
    monkeypatch.setenv("API_USGS_RETRIES", "0")
    assert RetryPolicy.from_configuration().max_retries == 0
    monkeypatch.delenv("API_USGS_RETRIES", raising=False)
    assert (
        RetryPolicy.from_configuration().max_retries == _configuration.DEFAULT_RETRIES
    )
    monkeypatch.setenv("API_USGS_RETRIES", "-1")
    with pytest.raises(ValueError):
        RetryPolicy.from_configuration()
    monkeypatch.setenv("API_USGS_RETRIES", "lots")
    with pytest.raises(ValueError):
        RetryPolicy.from_configuration()


def test_retry_policy_rejects_invalid_settings():
    with pytest.raises(ValueError):
        RetryPolicy(max_retries=-1)
    with pytest.raises(ValueError):
        RetryPolicy(base_backoff=-0.5)
    with pytest.raises(ValueError):
        RetryPolicy(max_backoff=-1.0)


def test_retry_policy_from_config_honors_monkeypatched_constants(monkeypatch):
    # The timing values are read from the module constants at call time, so
    # monkeypatching them (as the module comment states) takes effect.
    monkeypatch.setattr(_retry_mod, "_RETRY_MAX_BACKOFF", 0.0)
    monkeypatch.setattr(_retry_mod, "_RETRY_BASE_BACKOFF", 0.0)
    policy = RetryPolicy.from_configuration()
    assert policy.max_backoff == 0.0 and policy.base_backoff == 0.0


# -- _retryable taxonomy ----------------------------------------------------


def test_retryable_taxonomy():
    from dataretrieval.exceptions import HTTPError

    assert _retryable(RateLimited("429", retry_after=5.0)) == (True, 5.0)
    assert _retryable(ServiceUnavailable("503")) == (True, None)
    assert _retryable(httpx.ReadTimeout("slow")) == (True, None)
    assert _retryable(httpx.ConnectError("down")) == (True, None)
    # InvalidURL is resumable but NOT retryable (a too-long cursor won't fix).
    assert _retryable(httpx.InvalidURL("too long")) == (False, None)
    # A fatal HTTP error (a plain HTTPError) is never retried; nor is a bare
    # RuntimeError.
    assert _retryable(HTTPError("400", status_code=400)) == (False, None)
    assert _retryable(HTTPError("403", status_code=403)) == (False, None)
    assert _retryable(RuntimeError("400")) == (False, None)


def test_retryable_skips_wrapped_midpagination_transient():
    # A transient raised mid-pagination is re-wrapped as DataRetrievalError by
    # _paginate; it must NOT be auto-retried (re-paginating from page 1
    # would re-spend quota); it escalates to the resumable handle instead.
    # Only the raw, top-level (initial-request) transient is retryable.
    assert _retryable(_wrap_cause(RateLimited("429", retry_after=3.0))) == (False, None)
    assert _retryable(RateLimited("429", retry_after=3.0)) == (True, 3.0)


# -- async driver (the single retry driver; the sync facade calls it) --------
#
# The retry loop is ``_retry``. These tests pin its behavioral
# contracts (transient-then-success, exhausted-reraises,
# non-retryable-not-retried, long-retry-after-escalates), run via
# ``asyncio.run``; the sleep is patched to a no-op so backoff doesn't
# wait.


def test_retry_transient_then_recovers(monkeypatch):
    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _aiozero)
    calls = {"n": 0}

    async def afn():
        calls["n"] += 1
        if calls["n"] <= 2:
            raise RateLimited("429")
        return "ok"

    out = asyncio.run(_retry(afn, RetryPolicy(max_retries=3, base_backoff=0.0)))
    assert out == "ok"
    assert calls["n"] == 3  # two failures + one success


def test_retry_exhausted_reraises(monkeypatch):
    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _aiozero)
    calls = {"n": 0}

    async def afn():
        calls["n"] += 1
        raise ServiceUnavailable("503")

    with pytest.raises(ServiceUnavailable):
        asyncio.run(_retry(afn, RetryPolicy(max_retries=2, base_backoff=0.0)))
    assert calls["n"] == 3  # first attempt + 2 retries


def test_retry_non_retryable_not_retried(monkeypatch):
    slept: list[float] = []

    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _recording_sleep(slept))
    calls = {"n": 0}

    async def afn():
        calls["n"] += 1
        raise RuntimeError("400: bad request")

    with pytest.raises(RuntimeError):
        asyncio.run(_retry(afn, RetryPolicy(max_retries=3)))
    assert calls["n"] == 1 and slept == []


def test_retry_long_retry_after_escalates(monkeypatch):
    slept: list[float] = []

    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _recording_sleep(slept))
    calls = {"n": 0}

    async def afn():
        calls["n"] += 1
        raise RateLimited("429", retry_after=999.0)

    with pytest.raises(RateLimited):
        asyncio.run(_retry(afn, RetryPolicy(max_retries=5, retry_after_cap=60.0)))
    assert calls["n"] == 1 and slept == []  # no inline wait for a long window


# -- async driver (sleep-patched original) ----------------------------------


def test_retry_transient_then_success(monkeypatch):
    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _aiozero)
    calls = {"n": 0}

    async def afn():
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ReadTimeout("slow")
        return "ok"

    out = asyncio.run(_retry(afn, RetryPolicy(max_retries=3, base_backoff=0.0)))
    assert out == "ok" and calls["n"] == 2


# -- end-to-end through the decorator --------------------------------------


def test_chunker_retries_transient_then_completes(monkeypatch):
    """A transient on one chunk is retried automatically; the
    decorated call completes with no ChunkInterrupted."""
    monkeypatch.setenv("API_USGS_RETRIES", "3")
    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _aiozero)
    state = {"failed": False}

    async def fetch(args):
        # Fail the first chunk once, then succeed everywhere.
        if not state["failed"]:
            state["failed"] = True
            raise RateLimited("429: Too many requests made.")
        return pd.DataFrame({"sites": list(args["sites"])}), _quota_response(500)

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    sites = ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]
    df, _ = decorated({"sites": sites})
    assert sorted(df["sites"]) == sorted(sites)  # all recovered despite the 429


def test_future_transient_subclass_remains_resumable(monkeypatch):
    """The shared taxonomy handles new typed transients by default."""

    class MaintenanceWindow(TransientError):
        _DEFAULT_STATUS = 503

    monkeypatch.setenv("API_USGS_RETRIES", "0")

    async def fetch(args):
        raise MaintenanceWindow("planned maintenance", retry_after=30.0)

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(ServiceInterrupted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10]})

    assert excinfo.value.retry_after == 30.0
    assert isinstance(excinfo.value.__cause__, MaintenanceWindow)


def test_chunker_exhausted_retries_still_resumable(monkeypatch):
    """When retries are exhausted the failure is still raised as a
    resumable ChunkInterrupted. Retries do not remove the resume handle."""
    monkeypatch.setenv("API_USGS_RETRIES", "2")
    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _aiozero)
    attempts = {"n": 0}

    async def fetch(args):
        sites = list(args["sites"])
        if "S1" * 10 in sites:
            attempts["n"] += 1
            raise ServiceUnavailable("503: collection unavailable")
        return pd.DataFrame({"sites": sites}), _quota_response(500)

    decorated = multi_value_chunked(build_request=_fake_build, url_limit=240)(fetch)
    with pytest.raises(ServiceInterrupted) as excinfo:
        decorated({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})
    assert excinfo.value.call is not None
    assert attempts["n"] == 3  # first attempt + 2 retries before stopping


def test_async_fan_out_retries_transient_then_completes(monkeypatch):
    """The parallel path retries a transient chunk and completes."""
    monkeypatch.setenv("API_USGS_RETRIES", "3")

    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _aiozero)
    state = {"failed": False}

    async def fetch_async(args):
        if not state["failed"]:
            state["failed"] = True
            raise ServiceUnavailable("503: transient")
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response()

    fetch = _async_chunked_fetch(monkeypatch, fetch_async)
    df, _ = fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})
    assert len(df) > 1  # every sub-args atom recovered after the retry


def test_async_fan_out_surfaces_fatal_over_transient(monkeypatch):
    """A non-transient bug in one chunk is raised unwrapped; a transient
    sibling's resumable interruption does not mask it."""
    monkeypatch.setenv("API_USGS_RETRIES", "2")

    monkeypatch.setattr(_retry_mod.asyncio, "sleep", _aiozero)

    async def fetch_async(args):
        # One chunk raises a deterministic programmer error; the rest are transient. The
        # programmer error must take precedence over the resumable transient.
        if "S1" * 10 in args["sites"]:
            raise ValueError("deterministic bug")
        raise ServiceUnavailable("503: transient")

    fetch = _async_chunked_fetch(monkeypatch, fetch_async)
    with pytest.raises(ValueError, match="deterministic bug"):
        fetch({"sites": ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]})


def test_permanent_transport_failure_is_normalized():
    """A permanent resolver failure must not leak a raw httpx exception."""

    @multi_value_chunked(build_request=_fake_build, url_limit=8000)
    async def fetch(_args):
        resolution = socket.gaierror(socket.EAI_NONAME, "name not known")
        failure = httpx.ConnectError("name not known")
        failure.__context__ = resolution
        raise failure

    with pytest.raises(NetworkError) as excinfo:
        fetch({"sites": ["S1"]})

    assert isinstance(excinfo.value.__cause__, httpx.ConnectError)


def test_transport_context_does_not_mask_fatal_error():
    """An unrelated implicit transport context cannot replace the fatal error."""

    @multi_value_chunked(build_request=_fake_build, url_limit=8000)
    async def fetch(_args):
        try:
            raise httpx.ConnectError("name not known")
        except httpx.ConnectError:
            raise ValueError("deterministic bug")  # noqa: B904 # regression shape

    with pytest.raises(ValueError, match="deterministic bug"):
        fetch({"sites": ["S1"]})


# --- finalize hook (resume finalizes; partials stay raw) -------------------
#
# Regression for the bug where ``exc.call.resume()`` returned the chunker's
# raw ``(frame, httpx.Response)`` instead of the post-processed shape a normal
# getter call yields. The fix injects a ``finalize`` transform applied at the
# terminal resume()/resume_async() returns. The partial_* accessors stay RAW
# so building/inspecting a ChunkInterrupted never triggers finalize's side
# effects (for OGC, _deal_with_empty issues a schema network GET on an empty
# frame; that must NOT run inside the exception constructor).


def test_resume_finalizes_but_partials_stay_raw(monkeypatch):
    """resume() applies the injected ``finalize``; ``partial_frame`` /
    ``partial_response`` are the raw snapshot, and constructing the
    ``ChunkInterrupted`` must not invoke ``finalize`` at all (no side effects
    such as a schema fetch in the exception ctor)."""
    calls = {"finalize": 0}

    def finalize(frame, response):
        # Stand in for the OGC pipeline: mark the frame and wrap the response.
        calls["finalize"] += 1
        return frame.assign(finalized=True), ("METADATA", response)

    # Fail the 2nd issued chunk once (the 1st completes, so partial
    # state is non-empty), then succeed on resume. Conftest pins a single
    # connection and no retries, so the failure is raised immediately.
    state = {"n": 0}

    @multi_value_chunked(build_request=_fake_build, url_limit=240)
    async def fetch(args):
        state["n"] += 1
        if state["n"] == 2:
            raise ServiceUnavailable("503: simulated")
        return pd.DataFrame({"id": [_atom_id(args)]}), _ok_response()

    sites = ["S1" * 10, "S2" * 10, "S3" * 10, "S4" * 10]
    with pytest.raises(ServiceInterrupted) as exc_info:
        fetch({"sites": sites}, finalize=finalize)

    interrupted = exc_info.value
    assert interrupted.completed_chunks >= 1
    # Building the exception did NOT run finalize, so no network or side effects.
    assert calls["finalize"] == 0
    # Partial snapshot is the RAW combined frame/response (not finalized).
    assert "finalized" not in interrupted.partial_frame.columns
    assert not isinstance(interrupted.partial_response, tuple)

    # Resume DOES finalize and yields the same shape a normal call would.
    df, md = interrupted.call.resume()
    assert "finalized" in df.columns
    assert md[0] == "METADATA"
    assert calls["finalize"] >= 1


# ---------------------------------------------------------------------------
# Parallel chunks: the opt-in setting ``parallel_chunks(n)`` to fan a query out
# MORE finely than the byte limit alone requires (``ChunkPlan._refine`` + the
# ``parallel_chunks`` context manager). ``_fake_build``'s base is 200 bytes, so
# a few short atoms are far under ``url_limit=8000``, so the byte pass
# passes it through unchanged, and any splitting below is the ``n`` cap alone.
# ``ChunkPlan`` takes the integer cap (``max_chunks``) directly;
# ``parallel_chunks(n)`` sets ``n`` on it. The cap bounds the plan's
# *total* chunk count (the cartesian product across axes); see
# ``test_cap_caps_the_total_across_axes``.
# ---------------------------------------------------------------------------


def test_default_preserves_passthrough():
    """The default ``max_chunks`` (1 = off) must not change the existing
    plan: a multi-value request that fits the byte limit is still the single-chunk
    passthrough (no axes, ``total == 1``), byte-for-byte the pre-feature
    behavior."""
    args = {"monitoring_location_id": ["A", "B", "C", "D"]}
    plan = ChunkPlan(args, _fake_build, url_limit=8000)  # default max_chunks=1
    assert plan.axes == []
    assert plan.total == 1
    assert list(plan.iter_chunk_args()) == [args]


def test_unit_cap_preserves_passthrough():
    """``max_chunks=1`` means "no extra fan-out", so a fitting multi-value
    request stays the single-chunk passthrough (no axes, ``total == 1``,
    ``iter_chunk_args`` yields the original args verbatim), identical to the
    default (off)."""
    args = {"monitoring_location_id": ["A", "B", "C", "D"]}
    plan = ChunkPlan(args, _fake_build, url_limit=8000, max_chunks=1)
    assert plan.axes == []
    assert plan.total == 1
    assert list(plan.iter_chunk_args()) == [args]


@pytest.mark.parametrize("bad", [0, -1])
def test_invalid_cap_raises(bad):
    """``max_chunks`` is a chunk count, so a value below 1 (``0`` or
    negative) is a caller bug, not an ignored no-op: it raises ``ValueError`` at
    construction. (The public ``parallel_chunks(n)`` already rejects ``n < 1``;
    this pins the same guard on direct construction.)"""
    args = {"monitoring_location_id": ["A", "B", "C", "D"]}
    with pytest.raises(ValueError, match="max_chunks must be >= 1"):
        ChunkPlan(args, _fake_build, url_limit=8000, max_chunks=bad)


@pytest.mark.parametrize(
    ("max_chunks", "expected_pieces"),
    [(1, 1), (2, 2), (8, 8), (16, 10), (32, 10)],
)
def test_cap_ramps_then_saturates(max_chunks, expected_pieces):
    """A single 10-atom axis that fits the byte limit splits into
    ``min(10, cap)`` pieces: 1 (off), 2, 8, then saturating at 10 (one atom per
    chunk) once the cap exceeds the atom count. Monotonic and bounded, and
    whenever it splits the partition is a cover: every atom exactly once. (The
    cap-1 passthrough has no axis to cover; see the passthrough test.)"""
    atoms = [f"S{i:02d}" for i in range(10)]
    plan = ChunkPlan(
        {"monitoring_location_id": atoms},
        _fake_build,
        url_limit=8000,
        max_chunks=max_chunks,
    )
    assert plan.total == expected_pieces
    if expected_pieces > 1:
        flattened = [
            a for chunk in plan.chunks["monitoring_location_id"] for a in chunk
        ]
        assert sorted(flattened) == sorted(atoms)


def test_cap_bounds_fan_out_for_a_long_axis():
    """The cap limits fan-out to ``n``: at ``n=32`` a 100-atom axis fans into
    ``n`` pieces, so ``parallel_chunks(32)`` on a huge
    list cannot expand into hundreds of chunks. Every atom is still
    covered exactly once."""
    high = 32
    atoms = [f"X{i:03d}" for i in range(100)]
    plan = ChunkPlan(
        {"monitoring_location_id": atoms},
        _fake_build,
        url_limit=8000,
        max_chunks=high,
    )
    assert plan.total == high
    flattened = [a for chunk in plan.chunks["monitoring_location_id"] for a in chunk]
    assert sorted(flattened) == sorted(atoms)


def test_cap_below_byte_split_does_not_reduce_fan_out():
    """The cap only splits the byte-driven plan further; it never coarsens it.
    A request the byte budget already fans into K>2 chunks is untouched by a
    cap of 2 (below K), so the byte-driven plan is preserved."""
    # An axis of four 30-char atoms; a limit tight enough that the byte pass
    # must put every atom into its own chunk (4 pieces > the cap of 2).
    args = {"monitoring_location_id": ["X" * 30, "Y" * 30, "Z" * 30, "W" * 30]}
    baseline = ChunkPlan(args, _fake_build, url_limit=250, max_chunks=1)
    assert baseline.total > 2  # byte pass alone already fanned out past 2
    refined = ChunkPlan(args, _fake_build, url_limit=250, max_chunks=2)
    # cap 2 < baseline pieces → refine is a no-op here.
    assert refined.total == baseline.total


def test_cap_never_exceeds_the_byte_budget():
    """Refining on top of an over-budget request keeps the invariant:
    every chunk still fits ``url_limit`` (splitting only ever shrinks
    a chunk), and the fan-out is at least what the byte pass required."""
    args = {"monitoring_location_id": ["X" * 30, "Y" * 30, "Z" * 30, "W" * 30]}
    limit = 310
    byte_only = ChunkPlan(args, _fake_build, url_limit=limit, max_chunks=1)
    plan = ChunkPlan(args, _fake_build, url_limit=limit, max_chunks=32)
    assert plan.total >= byte_only.total
    for sub in plan.iter_chunk_args():
        assert _safe_request_bytes(_fake_build, sub, limit) <= limit


def test_cap_refines_the_filter_axis():
    """The cap treats the cql-text ``filter`` axis like any other: an
    under-budget filter of N top-level OR-clauses is split along that axis
    into ``min(N, cap)`` pieces."""
    clauses = [f"p='{i}'" for i in range(8)]
    args = {"filter": " OR ".join(clauses)}
    plan = ChunkPlan(args, _fake_build, url_limit=8000, max_chunks=4)
    assert len(plan.chunks["filter"]) == 4  # min(8, 4)
    assert plan.total == 4


def test_cap_caps_the_total_across_axes():
    """With more than one multi-value axis the cap bounds the *total*
    chunk count (the cartesian product), not each axis independently.
    Two 6-atom axes at a cap of 4 reach at most 4 chunks total (a per-axis
    cap would allow 4x4=16); growth is distributed round-robin across axes."""
    args = {
        "monitoring_location_id": [f"L{i}" for i in range(6)],
        "parameter_code": [f"{i:05d}" for i in range(6)],
    }
    plan = ChunkPlan(args, _fake_build, url_limit=8000, max_chunks=4)
    assert plan.total == 4
    # Every atom on every axis is still covered exactly once.
    for key, atoms in (
        ("monitoring_location_id", args["monitoring_location_id"]),
        ("parameter_code", args["parameter_code"]),
    ):
        flattened = [a for chunk in plan.chunks[key] for a in chunk]
        assert sorted(flattened) == sorted(atoms)


def test_cap_bounds_fan_out_across_many_axes():
    """The bound holds regardless of axis count: three multi-value axes at
    a cap of 30 fan out to *at most* 30 chunks total (a per-axis cap would
    allow ``30 ** 3``). 30 is deliberately not evenly reachable by these
    axes: a single split multiplies the plan by more than one, so the
    ``while total < cap`` loop the first refine used exceeded 30 (reaching 32).
    The cap is a hard ceiling, the property neither the single-axis-only cap
    nor that loop guaranteed."""
    cap = 30
    # Three chunkable axes (two list axes + the filter OR-axis), each with 10
    # atoms; under the old per-axis cap this would have been cap**3.
    args = {
        "monitoring_location_id": [f"L{i}" for i in range(10)],
        "parameter_code": [f"{i:05d}" for i in range(10)],
        "filter": " OR ".join(f"p='{i}'" for i in range(10)),
    }
    plan = ChunkPlan(args, _fake_build, url_limit=8000, max_chunks=cap)
    assert 1 < plan.total <= cap  # fanned out, but never past the ceiling


@pytest.mark.parametrize(
    "atoms_per_axis, cap",
    [
        (4, 5),  # pre-fix loop exceeded 5 -> 6
        (8, 10),  # pre-fix loop overshot 10 -> 12
        (10, 7),  # pre-fix loop overshot 7 -> 8
    ],
)
def test_cap_is_a_hard_ceiling_never_overshoots(atoms_per_axis, cap):
    """The cap is a hard ceiling. With two multi-value axes a single split
    multiplies the plan by ``(k+1)/k`` for the split axis (adding the product
    of the *other* axes, which can exceed one), so a ``while total < cap`` loop
    exceeds the cap. These are the (atoms, cap) combos on which that loop
    exceeded the cap (5->6, 10->12, 7->8). The plan must fan out and cover every
    atom once, but never exceed the cap, ending below it when no whole split
    reaches it exactly (at a cap of 5, two even axes reach 4).
    """
    args = {
        "monitoring_location_id": [f"L{i:03d}" for i in range(atoms_per_axis)],
        "parameter_code": [f"{i:05d}" for i in range(atoms_per_axis)],
    }
    plan = ChunkPlan(args, _fake_build, url_limit=8000, max_chunks=cap)
    assert 1 < plan.total <= cap  # fanned out, but never past the ceiling
    # Every atom on every axis is still covered exactly once.
    for key, atoms in args.items():
        flattened = [a for chunk in plan.chunks[key] for a in chunk]
        assert sorted(flattened) == sorted(atoms)


def test_cap_does_not_mask_unchunkable():
    """A request with nothing to split that still exceeds the byte limit must
    raise ``Unchunkable`` regardless of the cap, because the soft pass has no axis
    to act on and must not suppress the raise."""
    args = {"monitoring_location_id": "one-huge-scalar"}
    with pytest.raises(Unchunkable):
        ChunkPlan(args, _fake_build, url_limit=10, max_chunks=32)


# ---------------------------------------------------------------------------
# Time axis: under ``parallel_chunks(n)`` a closed interval in the dialect's
# ``time_param`` is divided into subranges of whole UTC days, no shorter than the
# collection's minimum chunk length, after the multi-value axes have taken their
# splits (``ChunkPlan._divide_range`` over ``ogc.dates._interval_axis``).
# ---------------------------------------------------------------------------


def _interval_axis_builder(chunk_days, param="time"):
    """The range-axis builder the engine binds from a collection's dialect."""
    return functools.partial(_interval_axis, param=param, chunk_days=chunk_days)


# A plan whose minimum chunk length is one day, to test how subranges are placed.
_day_plan = functools.partial(ChunkPlan, build_range_axis=_interval_axis_builder(1))


def _intervals(plan, key="time"):
    """Each chunk's interval as a ``(start, end)`` pair."""
    return [tuple(chunk[key].split("/")) for chunk in plan]


def _subrange_days(plan):
    """Each chunk's interval length in days."""
    return [(pd.Timestamp(b) - pd.Timestamp(a)).days for a, b in _intervals(plan)]


def test_time_axis_splits_a_closed_interval_into_consecutive_subranges():
    """The first and last chunks keep the caller's bounds, each chunk ends at the
    midnight the next one starts at, and the subranges differ in length by at most
    one day. A shared boundary covers the interval whichever ends the service
    includes; combining drops a feature both chunks return."""
    args = {"time": "2023-01-01/2023-12-31"}
    plan = _day_plan(args, _fake_build, url_limit=8000, max_chunks=12)

    intervals = _intervals(plan)
    assert len(intervals) == 12
    assert intervals[0][0] == "2023-01-01T00:00:00Z"
    assert intervals[-1][1] == "2023-12-31T00:00:00Z"
    for (_, end), (start, _) in itertools.pairwise(intervals):
        assert start == end
        assert start.endswith("T00:00:00Z")
    days = _subrange_days(plan)
    assert max(days) - min(days) <= 1


def test_time_axis_needs_parallel_chunks():
    """Without ``parallel_chunks`` the interval is sent as the caller wrote it."""
    args = {"time": "2023-01-01/2023-12-31"}
    plan = _day_plan(args, _fake_build, url_limit=8000)
    assert plan.axes == []
    assert list(plan) == [args]


@pytest.mark.parametrize(
    ("value", "chunk_days"),
    [
        (None, 1),  # no interval
        ("P7D", 1),  # a duration
        ("2023-01-01/..", 1),  # open end
        ("../2023-01-01", 1),  # open start
        ("2023-01-01", 1),  # an instant
        ("2023-01-01T01:00:00Z/2023-01-01T23:00:00Z", 1),  # within one day
        ("2023-01-01/2023-01-02", 1),  # one day, ending at the next midnight
        ("2023-01-01T23:00:00Z/2023-01-02T01:00:00Z", 1),  # two hours over midnight
        ("2023-01-01/2023-02-15", 30),  # 45 days, under two 30-day chunks
    ],
)
def test_time_axis_leaves_an_interval_shorter_than_two_chunks(value, chunk_days):
    args = {"time": value}
    plan = ChunkPlan(
        args,
        _fake_build,
        url_limit=8000,
        max_chunks=12,
        build_range_axis=_interval_axis_builder(chunk_days),
    )
    assert list(plan) == [args]
    assert plan.canonical_url is None  # a passthrough, as without the time axis


def test_time_axis_chunks_are_no_shorter_than_the_minimum_length():
    """The minimum chunk length caps the subrange count below ``n``: a year contains
    12 30-day chunks."""
    plan = ChunkPlan(
        {"time": "2023-01-01/2023-12-31"},
        _fake_build,
        url_limit=8000,
        max_chunks=52,
        build_range_axis=_interval_axis_builder(30),
    )
    days = _subrange_days(plan)
    assert len(days) == 12
    assert min(days) >= 30


@pytest.mark.parametrize(
    "value",
    [
        "2023-01-01T12:00:00Z/2023-03-02T12:00:00Z",  # 60 days, 59 of them whole
        "2023-01-01T12:00:00Z/2023-03-03T12:00:00Z",  # 61 days, 60 of them whole
        "2023-01-01T00:00:00-05:00/2023-12-31T00:00:00-05:00",
    ],
)
def test_time_axis_chunk_off_midnight_is_no_shorter_than_the_minimum(value):
    """A start or end off a UTC midnight does not shorten the first or last subrange
    below the minimum chunk length: the partial days are added to those subranges."""
    plan = ChunkPlan(
        {"time": value},
        _fake_build,
        url_limit=8000,
        max_chunks=12,
        build_range_axis=_interval_axis_builder(30),
    )
    lengths = [pd.Timestamp(b) - pd.Timestamp(a) for a, b in _intervals(plan)]
    assert all(length >= pd.Timedelta(days=30) for length in lengths)


def test_time_axis_chunk_is_no_longer_than_the_callers_interval():
    """Every chunk boundary is a midnight, the shortest datetime the request
    builder writes, so a split request never outgrows the byte budget."""
    args = {"time": "2023-01-01T06:30:00.250000Z/2023-12-31T18:00:00.500000Z"}
    plan = _day_plan(args, _fake_build, url_limit=8000, max_chunks=12)
    caller = len(_format_api_dates(args["time"], name="time"))
    assert all(len(chunk["time"]) <= caller for chunk in plan)


@pytest.mark.parametrize(
    ("sites", "max_chunks", "url_limit", "expected"),
    [
        (["A", "B"], 12, 8000, (2, 12)),  # 12 // 2 sites
        (["A", "B", "C"], 4, 8000, (3, 3)),  # 4 // 3 is 1: no time split
        ([f"SITE-{i:04d}" for i in range(40)], 2, 300, (8, 8)),  # bytes beat cap
    ],
)
def test_time_axis_takes_the_factor_the_list_axes_leave(
    sites, max_chunks, url_limit, expected
):
    """The multi-value axes split as they would without the time axis, even past
    the cap when the byte budget forces it; the interval multiplies their chunk
    count by the largest whole factor within the cap."""
    args = {"sites": sites, "time": "2023-01-01/2023-12-31"}
    plan = _day_plan(args, _fake_build, url_limit=url_limit, max_chunks=max_chunks)
    assert (len(plan.chunks["sites"]), plan.total) == expected


def test_time_axis_does_not_mask_unchunkable():
    """Dividing an interval does not shorten a request, so an over-budget request
    whose only axis is the time axis still raises ``Unchunkable``."""
    args = {"monitoring_location_id": "x" * 500, "time": "2023-01-01/2023-12-31"}
    with pytest.raises(Unchunkable):
        _day_plan(args, _fake_build, url_limit=300, max_chunks=4)


def test_time_axis_divides_an_over_budget_cql_json_request():
    """An over-budget cql-json request is the server's to judge, as without the
    time axis, and its interval still divides."""
    args = {
        "filter": '{"op": "=", "args": [{"property": "a"}, "' + "x" * 500 + '"]}',
        "filter_lang": "cql-json",
        "time": "2023-01-01/2023-12-31",
    }
    plan = _day_plan(args, _fake_build, url_limit=300, max_chunks=4)
    assert len(_intervals(plan)) == 4


def test_time_axis_leaves_the_canonical_fallback_the_callers_interval():
    """When the whole request cannot be built, ``canonical_url`` falls back to
    the largest chunk's URL; it keeps the caller's interval, not one subrange."""

    def build(**kwargs):
        if len(kwargs["sites"]) > 1:
            raise httpx.InvalidURL("URL component too long")
        params = {"time": kwargs["time"]}
        return httpx.Request("GET", "https://example.test/items", params=params)

    args = {"sites": ["A", "B"], "time": "2023-01-01/2023-12-31"}
    plan = _day_plan(args, build, url_limit=8000, max_chunks=8)
    assert plan.total == 8  # 2 sites x 4 subranges
    assert httpx.URL(plan.canonical_url).params["time"] == args["time"]


class _DepthRange:
    """A range axis that is not a time interval: depths 0 to 100."""

    arg_key = "depth"

    def divide(self, max_subranges):
        cuts = [100 * i // max_subranges for i in range(max_subranges + 1)]
        return [f"{a}/{b}" for a, b in itertools.pairwise(cuts)]


def test_plan_divides_a_range_that_is_not_a_time_interval():
    """The planner reads only a range axis's subranges, so a new dimension needs
    no edit to ``ChunkPlan``. A plan whose only axis is the range reports the
    whole request as its ``canonical_url``."""

    def build(**kwargs):
        return httpx.Request("GET", "https://example.test/items", params=kwargs)

    plan = ChunkPlan(
        {"depth": "0/100"},
        build,
        url_limit=8000,
        max_chunks=4,
        build_range_axis=lambda args: _DepthRange(),
    )
    assert [chunk["depth"] for chunk in plan] == ["0/25", "25/50", "50/75", "75/100"]
    assert httpx.URL(plan.canonical_url).params["depth"] == "0/100"


def test_time_axis_reads_the_dialects_time_param():
    """The axis divides only the argument the dialect names."""
    args = {"datetime": "2020-01-01/2023-12-31", "time": "2020-01-01/2023-12-31"}
    plan = ChunkPlan(
        args,
        _fake_build,
        url_limit=8000,
        max_chunks=4,
        build_range_axis=_interval_axis_builder(1, param="datetime"),
    )
    assert [axis.arg_key for axis in plan.axes] == ["datetime"]
    assert len(_intervals(plan, key="datetime")) == 4


def test_time_axis_converts_an_offset_start_to_utc():
    args = {"time": "2023-01-01T06:30:00-05:00/2023-03-01"}
    plan = _day_plan(args, _fake_build, url_limit=8000, max_chunks=2)
    assert _intervals(plan)[0][0] == "2023-01-01T11:30:00Z"


def test_time_axis_chunks_of_a_date_only_collection_are_whole_dates():
    """Through the real request builder, a date-only collection's chunks are
    whole dates, each ending on the date the next one starts on."""
    build = functools.partial(_construct_api_requests, dialect=WATERDATA_DIALECT)
    args = {"collection": "daily", "time": "2023-01-01/2023-03-01"}
    plan = _day_plan(args, build, url_limit=8000, max_chunks=3)
    sent = [build(**chunk).url.params["time"] for chunk in plan]
    assert sent == [
        "2023-01-01/2023-01-20",
        "2023-01-20/2023-02-09",
        "2023-02-09/2023-03-01",
    ]


def test_parallel_chunks_publishes_n_as_the_effective_setting():
    """The context manager sets ``n`` for the block and restores the previous
    value on exit, including across nested blocks.

    ``parallel_chunks(n)`` is shorthand for ``configure(parallel_chunks=n)``, so
    both forms share one scoping mechanism and the innermost block takes precedence.
    Outside any block the configured baseline applies, which is ``1`` (off)
    unless a config file set it higher."""
    assert _configuration.parallel_chunks() == 1  # default (off, = no extra fan-out)
    with parallel_chunks(32):
        assert _configuration.parallel_chunks() == 32
        with parallel_chunks(2):
            assert _configuration.parallel_chunks() == 2
        assert _configuration.parallel_chunks() == 32  # outer restored
        with dataretrieval.configure(
            Configuration(parallel_chunks=4)
        ):  # the other notation
            assert _configuration.parallel_chunks() == 4
        assert _configuration.parallel_chunks() == 32
    assert _configuration.parallel_chunks() == 1  # default (off) outside any block


@pytest.mark.parametrize(
    "bad",
    [
        0,  # not positive
        -1,  # negative
        1.5,  # a float
        "8",  # a string, even a numeric one
        "high",  # the old level names are gone
        None,  # None not accepted
        True,  # bool is an int subclass but not a chunk count
        ["8"],  # a list
    ],
)
def test_parallel_chunks_rejects_non_positive_int(bad):
    """``n`` must be a positive integer; every other shape raises ``ValueError``
    at ``with`` entry, before any request, and leaves the ambient untouched.
    The rejected shapes are zero, negative, a float, a string (including a
    numeric one and the old level names), ``None``, a ``bool``, and a list.

    The message comes from the ``parallel_chunks`` grammar in the configuration
    chain, which defines this setting's bound; a ``ConfigurationError`` is a
    ``ValueError``, which is the contract callers were given here."""
    with pytest.raises(ValueError, match="must be an integer"):
        with parallel_chunks(bad):
            pass
    assert _configuration.parallel_chunks() == 1  # unchanged by a rejected call


def test_parallel_chunks_drives_end_to_end_fan_out():
    """End-to-end: the same fitting request passes through as a single call by
    default, but fans into ``n`` chunks inside a ``parallel_chunks(n)``
    block, and the combined result still recovers every atom exactly once."""
    sites = [f"S{i:02d}" for i in range(8)]

    calls: list[tuple[str, ...]] = []

    @multi_value_chunked(build_request=_fake_build, url_limit=8000)
    async def fetch(args):
        chunk = tuple(args["monitoring_location_id"])
        calls.append(chunk)
        return pd.DataFrame({"site": list(chunk)}), _ok_response()

    # Default: well under the byte limit → one passthrough call.
    df_plain, _ = fetch({"monitoring_location_id": sites})
    assert len(calls) == 1
    assert sorted(df_plain["site"]) == sorted(sites)

    calls.clear()
    with parallel_chunks(8):
        df_fine, _ = fetch({"monitoring_location_id": sites})
    # 8 atoms at n=8 → 8 singleton chunks.
    assert len(calls) == 8
    assert all(len(chunk) == 1 for chunk in calls)
    # Union across chunks recovers the original set, once each.
    assert sorted(a for chunk in calls for a in chunk) == sorted(sites)
    assert sorted(df_fine["site"]) == sorted(sites)


@pytest.mark.parametrize("n", [1, 2, 3, 8])
def test_parallel_chunks_supports_arbitrary_n(n):
    """An arbitrary ``n`` (not only 2/8/32) fans an under-limit request into
    exactly ``n`` chunks, together covering every site once, including
    ``n=1``, the explicit no-op that stays a single passthrough call."""
    sites = [f"S{i:02d}" for i in range(8)]
    calls: list[int] = []

    @multi_value_chunked(build_request=_fake_build, url_limit=8000)
    async def fetch(args):
        calls.append(len(args["monitoring_location_id"]))
        return pd.DataFrame(), _ok_response()

    with parallel_chunks(n):
        fetch({"monitoring_location_id": sites})
    assert len(calls) == n
    assert sum(calls) == 8


class TestSetResponseUrl:
    """The combined response reports the canonical URL, not the last
    chunk's. ``httpx.Response`` resolves ``.url`` through its bound request,
    so the rebind has to go through the request rather than the attribute."""

    def test_a_response_with_no_bound_request_gets_one_synthesized(self):
        """``httpx.Response(200)`` built by hand has no request, and reading
        ``.request`` raises rather than returning None."""
        from dataretrieval.combining import _set_response_url

        response = httpx.Response(200)
        _set_response_url(response, "https://example.test/combined")

        assert str(response.url) == "https://example.test/combined"

    def test_an_existing_request_keeps_its_method_and_headers(self):
        """A combined POST must not become a GET, and the headers include the credential
        scoping.
        """
        from dataretrieval.combining import _set_response_url

        original = httpx.Request(
            "POST", "https://example.test/chunk1", headers={"X-Api-Key": "k"}
        )
        response = httpx.Response(200, request=original)

        _set_response_url(response, "https://example.test/combined")

        assert response.request.method == "POST"
        assert response.request.headers["X-Api-Key"] == "k"
        assert str(response.url) == "https://example.test/combined"
        # A shallow copy sharing the old request must not see the new URL.
        assert str(original.url) == "https://example.test/chunk1"
