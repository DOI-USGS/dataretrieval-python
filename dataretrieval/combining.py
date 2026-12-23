"""Result recombination: merge per-chunk frames and responses (no I/O).

These utilities assemble the output of a chunked/fan-out call from its
individual per-chunk results. They have no event-loop, retry, or
network state; they're pure data transforms shared by protocol-specific
chunk execution, service fan-out, and cursor-driven pagination.

Separated from :mod:`dataretrieval.ogc.planning` so that module
decides only *what* to split, while this module decides *how* to reassemble.

A top-level leaf, outside :mod:`dataretrieval.transport` (ADR 0006).
"""

from __future__ import annotations

import copy
from datetime import timedelta

import httpx2
import pandas as pd

# Response header USGS uses to report remaining hourly quota.  Defined in this
# module so every layer (the combine helpers below, the engine's per-page
# progress reporter) reads it from one place.
_QUOTA_HEADER = "x-ratelimit-remaining"


def _safe_elapsed(response: httpx2.Response) -> timedelta:
    """
    Read ``response.elapsed``, falling back to ``timedelta(0)`` when
    the attribute hasn't been populated.

    httpx2 only writes ``.elapsed`` when a response is closed through
    its normal transport path. ``MockTransport`` (used by
    ``pytest-httpx``) and hand-constructed ``httpx2.Response`` objects
    leave the attribute unset, so accessing it raises ``RuntimeError``.
    Combining responses across chunks needs a defined duration, so we
    treat the missing attribute as zero elapsed.
    """
    try:
        elapsed: object = response.elapsed
    except RuntimeError:
        return timedelta(0)
    return elapsed if isinstance(elapsed, timedelta) else timedelta(0)


def _set_response_url(response: httpx2.Response, url: str | httpx2.URL) -> None:
    """
    Overwrite the URL a response reports without back-propagating
    the change into any aliased original.

    Minimal test doubles expose ``.url`` as a writable attribute. Real
    :class:`httpx2.Response` objects resolve it through a bound request, so attach a new
    request with the new URL; mutating the existing request would leak through any
    shallow copy that shares it.
    """
    if not isinstance(response, httpx2.Response):
        # Minimal test doubles expose ``url`` as a writable attribute.
        response.url = url
        return

    target = httpx2.URL(str(url))
    try:
        old = response.request
    except RuntimeError:
        # No request bound (some hand-built httpx2.Response fixtures);
        # synthesize a minimal one with the URL.
        response.request = httpx2.Request("GET", target)
        return
    response.request = httpx2.Request(
        method=old.method, url=target, headers=old.headers
    )


def _lowest_remaining(responses: list[httpx2.Response]) -> httpx2.Response:
    """The response reporting the lowest ``x-ratelimit-remaining``.

    Within a rate-limit window, the counter decreases monotonically, so the
    smallest value observed is the most conservative value to report. Under
    concurrent fan-out, the last response *by index* need not be the one the
    server processed last. Fall back to the last response when none reports
    the header.
    """
    best: httpx2.Response | None = None
    best_remaining: int | None = None
    for response in responses:
        try:
            remaining = int(response.headers[_QUOTA_HEADER])
        except (KeyError, ValueError):
            continue
        if best_remaining is None or remaining < best_remaining:
            best, best_remaining = response, remaining
    return best if best is not None else responses[-1]


def _merge_response(
    base: httpx2.Response,
    *,
    headers_from: httpx2.Response,
    elapsed: timedelta,
    url: str | httpx2.URL | None = None,
) -> httpx2.Response:
    """Merge several responses into one shallow copy of ``base``.

    The copy's ``.headers`` are rebuilt as a new ``httpx2.Headers`` from
    ``headers_from``, ``.elapsed`` is set to ``elapsed``, and ``.url`` is
    overridden when ``url`` is given.  ``base`` and ``headers_from`` are never
    mutated, and the new ``httpx2.Headers`` means downstream mutations don't
    back-propagate into any underlying response, so callers may re-merge
    idempotently.  This is the one low-level merge used by both pagination
    (:func:`~dataretrieval.transport.pagination.paginate`) and the chunked /
    fan-out aggregation (:func:`_combine_chunk_responses`)."""
    merged = copy.copy(base)
    merged.headers = httpx2.Headers(headers_from.headers)
    merged.elapsed = elapsed
    if url is not None:
        _set_response_url(merged, url)
    return merged


def _infer_object_cols(frame: pd.DataFrame) -> pd.DataFrame:
    """Give each ``object`` column the type pandas infers from its values.

    Column by column, because ``DataFrame.infer_objects`` leaves ``object``
    columns that share one block as they are (pandas 3.1.1), and a reindex or
    a column assignment can put them in one.
    """
    for column, dtype in frame.dtypes.items():
        if pd.api.types.is_object_dtype(dtype):
            frame[column] = frame[column].infer_objects()
    return frame


def _concat_frames(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """Concatenate *frames* so a column's type depends on its values, not the split.

    pandas 3 no longer ignores an all-null frame when typing a concatenated column
    (pandas 2.1 deprecated that, GH 40893), so a page or chunk with only nulls in a
    column widens it to ``object``. :func:`_infer_object_cols` re-types each
    ``object`` column from its values, so the type does not depend on how the rows
    were split.

    It re-types every ``object`` column, not only widened ones. A ``bool``
    column concatenated with an all-``None`` frame stays ``object``. With an
    all-NaN ``float64`` frame it is ``float64`` or ``object`` depending on frame
    order (measured on pandas 3.1.2).
    """
    return _infer_object_cols(pd.concat(frames, ignore_index=True))


def _combine_chunk_frames(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """Concatenate per-chunk frames and deduplicate IDs across chunks.

    Empty frames are ignored before concatenation so an empty plain
    :class:`pandas.DataFrame` cannot reduce a ``GeoDataFrame`` to a plain frame and
    strip its geometry or CRS. When every frame is empty, the first frame is
    returned to preserve its concrete type.

    When multiple non-empty frames are combined, non-null feature IDs are
    deduplicated regardless of the plan axis. Filter clauses can match the same
    feature, and list inputs can contain repeated values or otherwise select
    overlapping records. Rows without an ``id`` are preserved verbatim: pandas
    treats null values as duplicates, so deduplicating them would drop rows with no
    indication.
    """
    non_empty = [frame for frame in frames if not frame.empty]
    if not non_empty:
        return frames[0] if frames else pd.DataFrame()
    if len(non_empty) == 1:
        return non_empty[0].copy()

    combined = _concat_frames(non_empty)
    if "id" not in combined.columns:
        return combined

    has_id = combined["id"].notna()
    if has_id.all():
        return combined.drop_duplicates(subset="id", ignore_index=True)
    if has_id.any():
        id_rows = combined[has_id].drop_duplicates(subset="id")
        no_id_rows = combined[~has_id]
        return pd.concat([id_rows, no_id_rows], ignore_index=True)
    return combined


def _combine_chunk_responses(
    responses: list[httpx2.Response], canonical_url: str | None
) -> httpx2.Response:
    """
    Merge per-chunk responses into a single aggregated response.

    For a multi-response input, returns a shallow copy of
    ``responses[0]`` with ``.headers`` set to those of the response reporting
    the lowest ``x-ratelimit-remaining`` value (the most conservative quota
    observation; see :func:`_lowest_remaining`), ``.elapsed`` set to the sum of
    the per-response elapsed durations, and ``.url`` set to the
    canonical original-query URL (when supplied) so ``BaseMetadata``
    reports the user's full request.

    For a single-response input with no canonical-URL override,
    ``responses[0]`` is returned unchanged to skip the copy on the
    passthrough hot path.

    Parameters
    ----------
    responses : list[httpx2.Response]
        One response per completed chunk, in caller-provided order.
    canonical_url : str or None
        URL of the unchunked original request. ``None`` skips the URL
        override. The passthrough path passes ``None`` (the fetcher's
        response already has the original-query URL), and so does the
        worst-case overflow path (no buildable canonical URL exists).

    Returns
    -------
    httpx2.Response
        A shallow copy of the first response with aggregated
        ``headers``, ``elapsed``, and ``url``.  The function is
        idempotent (the input responses' ``headers`` / ``elapsed`` /
        ``url`` are never mutated), so it's safe to call repeatedly
        via :attr:`ChunkedCall.partial_response` during error
        inspection or resume retries.  ``headers`` on the returned
        object is a new ``httpx2.Headers``, so mutations there don't
        back-propagate into any chunk's underlying response.
    """
    if len(responses) == 1 and canonical_url is None:
        return responses[0]

    # Headers come from the response with the lowest reported remaining quota
    # (``_lowest_remaining`` returns the lone response as-is for a single-element list).
    # ``_merge_response`` re-sums elapsed onto a new copy, so repeated calls (e.g. via
    # ``ChunkedCall.partial_response`` during resume) stay idempotent.
    elapsed = sum((_safe_elapsed(r) for r in responses), start=timedelta())
    return _merge_response(
        responses[0],
        headers_from=_lowest_remaining(responses),
        elapsed=elapsed,
        url=canonical_url,
    )
