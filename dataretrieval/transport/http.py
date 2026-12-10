"""HTTP client lifecycle, timeout defaults, and host-scoped authentication."""

from __future__ import annotations

import warnings
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from typing import Any

import httpx2

from dataretrieval.credentials import (
    accepts_api_key,
    api_key,
    strip_api_key_from_untrusted_host,
    strip_api_key_from_untrusted_host_async,
    without_embedded_credentials,
)
from dataretrieval.exceptions import DataRetrievalError, NetworkError

# Re-exported for the adapters that import credential policy through the
# transport module they already import. ``dataretrieval.credentials`` is the
# single definition; these names refer to the same objects.
__all__ = [
    "HTTPX_ASYNC_DEFAULTS",
    "HTTPX_DEFAULTS",
    "USER_AGENT",
    "accepts_api_key",
    "default_headers",
    "get",
    "network_error",
    "open_async_client",
    "strip_api_key_from_untrusted_host",
    "strip_api_key_from_untrusted_host_async",
]

try:
    _PACKAGE_VERSION = _pkg_version("dataretrieval")
except PackageNotFoundError:
    _PACKAGE_VERSION = "version-unknown"

USER_AGENT = f"python-dataretrieval/{_PACKAGE_VERSION}"

HTTPX_DEFAULTS: dict[str, Any] = {
    "follow_redirects": True,
    "timeout": httpx2.Timeout(60.0, connect=10.0),
}


def default_headers(target_url: str | httpx2.URL | None = None) -> dict[str, str]:
    """Build standard headers, scoping the API key to its authorized host.

    The host is checked *before* the key is resolved, and the key is resolved only for
    the authorized host. Order matters because settings come from a layered chain:
    resolution reads the config file and can raise
    :class:`~dataretrieval.exceptions.ConfigurationError` for a malformed file or
    a profile it no longer defines. Resolving first would let a Water Data
    configuration problem fail a call to a host that would never have received
    the key.
    """
    headers = {
        "Accept-Encoding": "compress, gzip",
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
        "lang": "en-US",
    }
    if accepts_api_key(target_url):
        token = api_key()
        if token:
            headers["X-Api-Key"] = token
    return headers


def refuse_downgrade_redirect(response: httpx2.Response) -> None:
    """Raise instead of following a redirect from ``https`` to plain ``http``.

    The API key is already withheld from an ``http`` hop, but the response would still
    arrive unencrypted. Installed as a *response* hook because ``httpx2`` runs those on
    every hop before it builds the redirect request.
    """
    if not response.has_redirect_location:
        return
    source = response.request.url
    if source.scheme != "https":
        return
    try:
        target = source.join(response.headers["Location"])
    except httpx2.InvalidURL:
        # httpx2 rejects the location itself when it builds the next request.
        return
    if target.scheme == "http":
        raise DataRetrievalError(
            f"Not following a redirect from HTTPS to plain HTTP: {source.host} "
            f"redirected {without_embedded_credentials(source).copy_with(query=None)} "
            f"to {without_embedded_credentials(target).copy_with(query=None)}. "
            f"The response would "
            f"arrive unencrypted and could be altered in transit. Retrying will not "
            f"help; report this to the service operator."
        )


async def refuse_downgrade_redirect_async(response: httpx2.Response) -> None:
    """Async-client form of :func:`refuse_downgrade_redirect`."""
    refuse_downgrade_redirect(response)


HTTPX_ASYNC_DEFAULTS: dict[str, Any] = {
    **HTTPX_DEFAULTS,
    "event_hooks": {
        "request": [strip_api_key_from_untrusted_host_async],
        "response": [refuse_downgrade_redirect_async],
    },
}


def _warn_if_unverified(options: dict[str, Any]) -> None:
    """Warn when a client is about to skip certificate verification."""
    if options.get("verify") is False:
        warnings.warn(
            "ssl_check=False turns off TLS certificate verification, so anyone on the "
            "network path can impersonate the service and alter the data returned. If "
            "your network inspects TLS with its own root certificate, add that "
            "certificate to the operating system's trust store, or point the "
            "SSL_CERT_FILE environment variable at a bundle that contains it, and "
            "leave ssl_check=True.",
            UserWarning,
            # Callers reach this through a retry closure or ``contextlib``, so no fixed
            # level names the user's frame; attribute it to this module instead.
            stacklevel=2,
        )


def network_error(url: str | httpx2.URL, exc: httpx2.TransportError) -> NetworkError:
    """Build a typed error for a failed round trip with no HTTP response."""
    detail = str(exc) or type(exc).__name__
    return NetworkError(f"Could not reach the service at {url}: {detail}")


def get(url: str | httpx2.URL, **kwargs: Any) -> httpx2.Response:
    """Issue one guarded synchronous GET and map transport failures."""
    client_options: dict[str, Any] = {
        key: kwargs.pop(key)
        for key in ("follow_redirects", "timeout", "transport", "verify")
        if key in kwargs
    }
    # httpx2 runs response hooks on a redirect it will not follow, so the refusal is
    # installed only on a client that follows them.
    client_options["event_hooks"] = {
        "request": [strip_api_key_from_untrusted_host],
        "response": (
            [refuse_downgrade_redirect]
            if client_options.get("follow_redirects")
            else []
        ),
    }
    _warn_if_unverified(client_options)
    try:
        with httpx2.Client(**client_options) as client:
            return client.get(url, **kwargs)
    except httpx2.TransportError as exc:
        raise network_error(url, exc) from exc


@asynccontextmanager
async def open_async_client(**overrides: Any) -> AsyncIterator[httpx2.AsyncClient]:
    """Open a short-lived async client with redirect-safe shared defaults."""
    options = {**HTTPX_ASYNC_DEFAULTS, **overrides}
    if not options.get("follow_redirects"):
        # As in :func:`get`: a client that returns a redirect does not refuse it.
        hooks = options.get("event_hooks", {})
        options["event_hooks"] = {
            **hooks,
            "response": [
                hook
                for hook in hooks.get("response", [])
                if hook is not refuse_downgrade_redirect_async
            ],
        }
    _warn_if_unverified(options)
    async with httpx2.AsyncClient(**options) as client:
        yield client
