"""Which host accepts the USGS API key, and how it is attached and withheld.

One leaf defines every rule about the ``API_USGS_PAT`` credential: the host that accepts
it, whether a given destination qualifies, how it is stripped back off a request bound
somewhere else, and which keyword names are a request to send it. ADR 0006 assigns them
to this leaf alone, and ADR 0010 keeps the key out of every adapter's settings.

This is below HTTP mechanics and below progress reporting in the layers
contract. Its only first-party dependency is :mod:`dataretrieval.configuration`
(itself a standard-library-only leaf), which supplies the key's *value*.
"""

from __future__ import annotations

from collections.abc import Iterable

import httpx2

from dataretrieval import configuration as _configuration

#: Environment variable that supplies the USGS Water Data personal access token.
#: Taken from the chain that reads it, so the name is defined once;
#: ``test_credential_policy_has_one_definition`` enforces the same rule for the
#: authorized host, because two copies can stop agreeing without any error.
API_KEY_ENV = _configuration.ENV_VARS["api_key"]
STAC_API_KEY_ENV = _configuration.ENV_VARS["stac_api_key"]

#: Where to register for a key. Printed once, by the progress reporter, when a query
#: against the authorized host runs without one, because unauthenticated callers are
#: subject to much lower rate limits (see the ``API_USGS_PAT`` note in the README).
SIGNUP_URL = "https://api.waterdata.usgs.gov/signup/"

#: The only host that accepts the key. Every other service this package calls
#: ignores it, so sending it there would leak a credential for no benefit.
_AUTHORIZED_API_KEY_HOST = "api.waterdata.usgs.gov"

#: Origin of the Water Data API, built from the authorized host. The host that
#: serves these endpoints and the host that accepts the key are the same host,
#: and two copies of it can diverge without an error. If the endpoint moves and
#: the predicate is not updated, either the key stops attaching or it is sent
#: somewhere nobody authorized. The adapters import this (enforced by
#: ``test_credential_policy_has_one_definition``).
WATERDATA_BASE_URL = f"https://{_AUTHORIZED_API_KEY_HOST}"

#: Path prefixes of the published files and their catalog on the authorized
#: host. A request under one is sent ``stac_api_key`` when one is configured
#: (see :func:`api_key`), so only requests outside them, such as OGC queries,
#: count against the ``api_key`` quota.
_STAC_PATHS = ("/stac-files/", "/stac/")


def accepts_api_key(target_url: str | httpx2.URL | None) -> bool:
    """Whether ``target_url`` names the host that accepts :data:`API_KEY_ENV`.

    The only predicate for whether a destination gets the key, used when
    attaching the credential, when stripping it back off at redirect time, and
    when deciding whether "get an API key" is advice this caller can act on, so
    the three can't drift apart.

    The scheme has to be ``https`` and the host has to match (ADR 0009), because
    a redirect or a server-supplied next-page link can name ``http://`` on the
    host that is otherwise authorized.
    """
    if target_url is None:
        return False
    try:
        url = (
            target_url if isinstance(target_url, httpx2.URL) else httpx2.URL(target_url)
        )
    except (httpx2.InvalidURL, TypeError):
        return False
    return bool(url.scheme == "https" and url.host == _AUTHORIZED_API_KEY_HOST)


def without_embedded_credentials(url: httpx2.URL) -> httpx2.URL:
    """Drop any ``user:pass@`` from a URL received from the server.

    A next-page link is server-supplied data, and ``httpx2`` derives an
    ``Authorization: Basic`` header from userinfo in a URL (ADR 0009). No USGS
    service authenticates that way, so stripping it removes nothing a caller
    needs.
    """
    return url.copy_with(userinfo=b"") if url.userinfo else url


# Credential-shaped keyword names must never reach a getter's generic query
# passthrough: URLs are retained by clients, proxies, logs, and response
# metadata. The predicate is defined in this leaf so that ten getters cannot
# drift into ten variants of it (ADR 0006).
#
# Matched as *substrings* of the separator-stripped name, because an exact-match
# list misses the form the library's own docs make most likely, ``x_api_key``,
# after the ``X-Api-Key`` header.
_CREDENTIAL_MARKERS = (
    "apikey",
    "authorization",
    "credential",
    "password",
    "passwd",
    "secret",
    "token",
)

# Whole names that are credentials on their own but too short to match as
# substrings without catching valid query parameters.
#
# ``session`` is absent from both lists. It names no secret, so
# rejecting it with a credentials message reports an incorrect reason, and as a
# substring it claims part of a namespace the *server* defines, so any future
# query parameter containing it would be unreachable behind that message.
_CREDENTIAL_NAMES = frozenset({"auth", "key", "pat", "pw"})


def refuse_credential_keywords(names: Iterable[str]) -> None:
    """Raise ``TypeError`` if any of *names* is a credential-shaped name.

    For the ``**kwargs`` passthroughs (Water Data's ``**queryables`` and WQP's search
    filters) where a name the caller invents is forwarded to the server as a query
    parameter. Both call this, so a name added because of one adapter's mistake is
    rejected by the other as well.

    A usability check, not a security control (ADR 0009). It gives the caller who
    guesses that a credential goes here a ``TypeError`` naming
    ``with configure(Configuration(api_key=...)):``, which keeps the token out of a URL.
    The bare call is a no-op, since ``configure`` is a context manager.
    """
    forbidden = set()
    for name in names:
        flat = name.replace("_", "").replace("-", "").casefold()
        if flat in _CREDENTIAL_NAMES or any(m in flat for m in _CREDENTIAL_MARKERS):
            forbidden.add(name)
    if forbidden:
        spellings = ", ".join(f"{name}=" for name in sorted(forbidden))
        raise TypeError(
            f"Credentials cannot be passed as query parameters ({spellings}); "
            "wrap the call in `with dataretrieval.configure("
            "dataretrieval.Configuration(api_key=...)):`, or set the "
            f"{API_KEY_ENV} environment variable."
        )


def api_key(target_url: str | httpx2.URL | None) -> str | None:
    """The configured API key to send to ``target_url``, or ``None``.

    ``None`` when no key is configured, and for every destination
    :func:`accepts_api_key` refuses, so a caller needs no host check of its own
    before it sends the result.

    Defined here, next to the host check and
    :func:`strip_api_key_from_untrusted_host`, so reading the key and the rules
    governing where it may be sent stay in one module. The value itself resolves
    through :func:`dataretrieval.configuration.api_key`, so host scoping applies
    identically no matter which source supplied the key.

    The service counts requests per key, not per endpoint, so a large file
    download can use up the quota the OGC API needs. A request for a published
    file, or a search of the files' catalog, therefore gets ``stac_api_key``
    when one is configured, and ``api_key`` otherwise.
    """
    # Before the key is resolved: resolution reads the configuration file, and a
    # ``ConfigurationError`` there must not fail a request to a host that is
    # never sent the key.
    if not accepts_api_key(target_url):
        return None
    if _for_stac(target_url):
        return _configuration.stac_api_key() or _configuration.api_key()
    return _configuration.api_key()


def key_variables(target_url: str | httpx2.URL | None) -> str:
    """The environment variables whose key :func:`api_key` sends to ``target_url``.

    For a message that names the key the caller should set or check.
    """
    if _for_stac(target_url):
        return f"{STAC_API_KEY_ENV}, or {API_KEY_ENV} when it is not set"
    return API_KEY_ENV


def stac_key_would_help(target_url: str | httpx2.URL | None) -> bool:
    """Whether to suggest a STAC key to a caller sending a request to ``target_url``.

    True for a catalog search or file download that is sent ``api_key`` because
    no STAC key is set: it counts against the ``api_key`` quota, which a second
    key would keep separate. False with no ``api_key`` (the no-key hint
    covers that case), with a STAC key, and for any other destination, including
    a ``/stac/`` path on a host that is never sent a key.
    """
    return (
        _for_stac(target_url)
        and _configuration.stac_api_key() is None
        and _configuration.api_key() is not None
    )


def _for_stac(target_url: str | httpx2.URL | None) -> bool:
    """Whether ``target_url`` is under :data:`_STAC_PATHS` on the authorized host."""
    return (
        target_url is not None
        and accepts_api_key(target_url)
        and httpx2.URL(target_url).path.startswith(_STAC_PATHS)
    )


def strip_api_key_from_untrusted_host(request: httpx2.Request) -> None:
    """Remove Water Data credentials before sending to any other host."""
    if not accepts_api_key(request.url):
        request.headers.pop("X-Api-Key", None)


async def strip_api_key_from_untrusted_host_async(request: httpx2.Request) -> None:
    """Async-client form of :func:`strip_api_key_from_untrusted_host`."""
    strip_api_key_from_untrusted_host(request)
