"""The HTTP query path behind the single-shot service adapters.

"Compose a USGS query URL, send it, map the status, retry a transient": the
half of the old ``utils`` module that issues requests, as used by ``wqp``,
``nldi``, ``streamstats`` and ``nwdc``. Its other half (pandas
column reshaping) shared nothing with this but a filename: no caller used both,
and the two have disjoint dependencies: this one needs ``exceptions`` and
``transport``, that one needs ``codes`` and pandas.

The module is private because the *names* are not: ``query`` and ``to_str`` keep
their documented ``dataretrieval.utils`` path, the way ``Ambient`` and
``BaseMetadata`` do from their own implementation leaves. This path serves the
single-shot adapters, and NWDC reuses its status mapping; the services that
chunk or fan out send their requests through ``transport`` instead.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

import httpx2

from dataretrieval.exceptions import (
    URLTooLong,
    error_for_status,
    parse_retry_after,
)
from dataretrieval.transport.http import HTTPX_DEFAULTS, USER_AGENT
from dataretrieval.transport.http import get as _get
from dataretrieval.transport.http import post as _post
from dataretrieval.transport.retry import (
    _GATEWAY_STATUSES,
    RetryPolicy,
    retry_sync,
)

__all__ = ["query", "to_str"]


def to_str(listlike: object, delimiter: str = ",") -> str | None:
    """Translate a list-like object into a delimited string.

    Parameters
    ----------
    listlike: list-like object
        A list, or a list-like object
        (e.g. ``pandas.core.series.Series``).
    delimiter: string, optional
        String placed between entries of ``listlike`` when it is turned into a
        string. Default value is a comma.

    Returns
    -------
    listlike: string
        The listlike object as a string separated by the delimiter.

    Examples
    --------
    .. doctest::

        >>> dataretrieval.utils.to_str([1, "a", 2])
        '1,a,2'

        >>> dataretrieval.utils.to_str([0, 10, 42], delimiter="+")
        '0+10+42'

    """
    if isinstance(listlike, str):
        return listlike

    if isinstance(listlike, Iterable):
        return delimiter.join(map(str, listlike))

    return None


def _url_too_long_error(detail: str) -> URLTooLong:
    return URLTooLong(
        f"Request URL too long ({detail}). Modify your query to pass fewer "
        "values in its list arguments, or split a long list across several "
        "calls and concatenate the results."
    )


def _raise_for_status(
    response: httpx2.Response,
    *,
    detail_from: Callable[[httpx2.Response], str | None] | None = None,
) -> None:
    """Raise the typed :class:`DataRetrievalError` for an HTTP error response.

    A success status returns ``None``. Shared by the :func:`query` path
    (and ``streamstats`` / ``nwdc``). Delegates the status-to-type mapping to
    :func:`dataretrieval.exceptions.error_for_status`, except a too-long-URL
    status (413 / 414): that gets the same actionable "split your query"
    remediation as the client-side over-long-URL case below
    (both still raise :class:`~dataretrieval.exceptions.URLTooLong`).

    ``detail_from``, when given, is called only for an error response. It returns
    the API's reason for the error, read from the response body or a header, or
    ``None``. A non-empty reason is added to the raised message after the status.
    This lets callers include their API's error text without re-implementing the
    status-to-type mapping and message format.
    """
    status = response.status_code
    if status < 400:
        return
    if status in (413, 414):
        raise _url_too_long_error(f"API response reason: {response.reason_phrase}")
    message = f"HTTP {status} {response.reason_phrase}".rstrip()
    detail = detail_from(response) if detail_from is not None else None
    if detail:
        message += f": {detail}"
    message += f" (URL: {response.url})"
    raise error_for_status(
        status,
        message,
        retry_after=parse_retry_after(response.headers.get("Retry-After")),
    )


def _single_request_policy(adapter: str | None = None) -> RetryPolicy:
    """Retry policy for the one-shot adapters (WQP, NLDI, StreamStats).

    These services respond to a rejected query with a 500, so only the gateway statuses
    are re-sent; the Water Data chunker keeps the broader default, where a 5xx is a
    transient upstream failure that may not recur on a later attempt.

    ``adapter`` names which settings table supplies ``retries`` and
    ``stall_timeout``, because these three services share a retry *shape* and
    each has its own settings scope.
    """
    return RetryPolicy.from_configuration(
        retryable_statuses=_GATEWAY_STATUSES, adapter=adapter
    )


def _get_with_retry(
    url: str | httpx2.URL,
    *,
    detail_from: Callable[[httpx2.Response], str | None] | None = None,
    retry_policy: RetryPolicy | None = None,
    adapter: str | None = None,
    **kwargs: Any,
) -> httpx2.Response:
    """GET with status mapping and bounded retry on typed transients."""
    return _send_with_retry(
        _get,
        url,
        detail_from=detail_from,
        retry_policy=retry_policy,
        adapter=adapter,
        **kwargs,
    )


def _post_with_retry(
    url: str | httpx2.URL,
    *,
    detail_from: Callable[[httpx2.Response], str | None] | None = None,
    retry_policy: RetryPolicy | None = None,
    adapter: str | None = None,
    **kwargs: Any,
) -> httpx2.Response:
    """POST with status mapping and bounded retry on typed transients.

    Only for a request the server does not change state for, since a
    transient failure re-sends it.
    """
    return _send_with_retry(
        _post,
        url,
        detail_from=detail_from,
        retry_policy=retry_policy,
        adapter=adapter,
        **kwargs,
    )


def _send_with_retry(
    send: Callable[..., httpx2.Response],
    url: str | httpx2.URL,
    *,
    detail_from: Callable[[httpx2.Response], str | None] | None,
    retry_policy: RetryPolicy | None,
    adapter: str | None,
    **kwargs: Any,
) -> httpx2.Response:
    def attempt() -> httpx2.Response:
        response = send(url, **kwargs)
        _raise_for_status(response, detail_from=detail_from)
        return response

    try:
        return retry_sync(
            attempt,
            _single_request_policy(adapter) if retry_policy is None else retry_policy,
        )
    except httpx2.InvalidURL as exc:
        raise _url_too_long_error(
            f"httpx2 rejected the URL client-side: {exc}"
        ) from exc


def _materialize_query_iterables(payload: dict[str, Any]) -> dict[str, Any]:
    """Copy a query payload, materializing non-string iterables as lists."""
    return {
        key: list(value)
        if isinstance(value, Iterable) and not isinstance(value, (str, list))
        else value
        for key, value in payload.items()
    }


def _query_with_retry(
    url: str,
    payload: dict[str, Any],
    delimiter: str | None = ",",
    ssl_check: bool = True,
    *,
    detail_from: Callable[[httpx2.Response], str | None] | None = None,
    retry_policy: RetryPolicy | None = None,
    adapter: str | None = None,
) -> httpx2.Response:
    """Send a query with bounded transient retry by default.

    When ``delimiter`` is ``None``, iterable values are materialized for
    ``httpx2`` to encode as repeated query parameters. Otherwise they are joined
    with ``delimiter``. Strings and other scalars pass through for ``httpx2`` to
    encode, and a ``None`` value is dropped. A ``None`` inside an iterable is
    sent.
    """

    if delimiter is None:
        payload = _materialize_query_iterables(payload)
    else:
        payload = {
            key: to_str(value, delimiter) if isinstance(value, Iterable) else value
            for key, value in payload.items()
        }
    # httpx2 serializes None params as ``foo=``; USGS rejects with 400. Drop them.
    payload = {key: value for key, value in payload.items() if value is not None}

    user_agent = {"user-agent": USER_AGENT}

    response = _get_with_retry(
        url,
        params=payload,
        headers=user_agent,
        verify=ssl_check,
        detail_from=detail_from,
        retry_policy=retry_policy,
        adapter=adapter,
        **HTTPX_DEFAULTS,
    )

    return response


def query(
    url: str,
    payload: dict[str, Any],
    delimiter: str = ",",
    ssl_check: bool = True,
) -> httpx2.Response:
    """Send a query.

    Wrapper for ``httpx2.get`` that handles errors, joins list-like query
    parameters with ``delimiter``, and returns the response. Numbers and
    booleans are sent as ``httpx2`` encodes them (``44.2``, ``true``), and a
    ``None`` value is left out of the request. It sends one attempt and does
    not retry, regardless of ``API_USGS_RETRIES``.

    Parameters
    ----------
    url: string
        URL to query.
    payload: dict
        Query parameters passed to ``httpx2.get``.
    delimiter: string
        Delimiter to use with lists.
    ssl_check: bool
        Whether to check TLS certificates. Default is True.

    Returns
    -------
    response: ``httpx2.Response``
        The response from the API query ``httpx2.get`` function call.

    Raises
    ------
    DataRetrievalError
        On an HTTP error response, the typed subclass for the status (see
        :func:`dataretrieval.exceptions.error_for_status` for the mapping); or
        :class:`~dataretrieval.exceptions.NetworkError`
        on a connection-level failure (timeout, DNS), with the underlying
        ``httpx2`` exception on ``__cause__``.
    """
    return _query_with_retry(
        url,
        payload,
        delimiter,
        ssl_check,
        retry_policy=RetryPolicy(max_retries=0),
    )


# Preserve the documented function paths from the v1.2.0 utility API.
to_str.__module__ = "dataretrieval.utils"
query.__module__ = "dataretrieval.utils"
