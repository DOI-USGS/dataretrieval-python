"""One policy for the server-supplied next-page links that pagination follows.

A ``next`` href is response *data*, not configuration. It arrives in the response from
the service (or from whatever responded in its place) and then becomes the URL of the
next request, with that request's headers and API key. Three pagination loops (the OGC
engine's ``links`` array, the ratings STAC pagination, and Water Use's ``Link:`` header)
each need the same things of it before it is used: parse it, resolve a relative
reference against the page it came from, reject a host the caller did not request,
keep a link from an ``https`` page on ``https``, and drop any embedded ``user:pass@``
(which ``httpx2`` would otherwise turn into an ``Authorization: Basic`` header).

They had three implementations of that policy, and the three differed: only two
resolved relative references, only two rejected an unparseable link, and each
worded its rejection differently. Three copies of a security check diverge when
one is fixed and the others are not, so it is defined here once and the callers
pass in what differs: which hosts are acceptable, and whether an accepted host
is rewritten.
"""

from __future__ import annotations

import httpx2

from dataretrieval.credentials import without_embedded_credentials
from dataretrieval.exceptions import DataRetrievalError

__all__ = ["resolve_next_url"]


def _page_url(response: httpx2.Response) -> httpx2.URL:
    """The URL *response* came from, as an ``httpx2.URL``.

    Read lazily by :func:`resolve_next_url` (see that function). The coercion is for
    callers that pass a response-shaped stand-in whose ``url`` is a plain string.
    """
    url = response.url
    return url if isinstance(url, httpx2.URL) else httpx2.URL(str(url))


def resolve_next_url(
    href: str,
    response: httpx2.Response,
    *,
    service: str,
    allowed_hosts: frozenset[str] | None = None,
    rewrite_host: str | None = None,
    error: type[Exception] = DataRetrievalError,
) -> str:
    """Return *href* as a URL safe to request, or raise if it is not.

    ``response.url`` is read only when it is needed: to resolve a relative reference,
    as the default acceptable host, or to check whether a plain ``http`` link came
    from an ``https`` page. A caller that names its own acceptable hosts and
    receives an absolute ``https`` link never reads it, which keeps this usable on a
    response whose request was never attached.

    Parameters
    ----------
    href : str
        The next-page link exactly as the service supplied it.
    response : httpx2.Response
        The page that contained the link.
    service : str
        Name of the service, used in the error messages (e.g. ``"ratings"``).
    allowed_hosts : frozenset of str, optional
        Hosts the link may name. Defaults to the responding host alone; pass a
        wider set only where the service is known to name its own host several
        ways.
    rewrite_host : str, optional
        Rewrite an accepted link to this host over ``https``, dropping any
        explicit port. For a service whose links name a hostname
        that does not serve the API.
    error : type of Exception, optional
        Exception type to raise. Defaults to
        :class:`~dataretrieval.exceptions.DataRetrievalError`; the OGC engine
        passes ``RuntimeError`` to keep the type it has always raised, since changing
        that type would be a released behavior change.

    Returns
    -------
    str
        An absolute URL on an acceptable host, with no embedded credentials. A plain
        ``http`` link from an ``https`` page is changed to ``https``, or refused if
        it names a port.
    """
    try:
        target = httpx2.URL(href)
    except (httpx2.InvalidURL, TypeError) as exc:
        raise error(
            f"The {service} service returned an unusable next-page link: "
            f"{href!r}. Pagination cannot continue; report this if it "
            f"persists."
        ) from exc
    if not target.is_absolute_url:
        target = _page_url(response).join(target)
    expected = (
        allowed_hosts
        if allowed_hosts is not None
        else frozenset({_page_url(response).host})
    )
    if target.host not in expected:
        raise error(
            f"Not following a cross-host next-page link: the {service} "
            f"response points at {target.host} rather than "
            f"{rewrite_host or ' or '.join(sorted(expected))}. Following it "
            f"would send this request, and any credentials on it, to a host "
            f"that was not requested. Retrying will not help; report this if it "
            f"persists."
        )
    if rewrite_host is not None:
        # The port is replaced along with the scheme and host: a port belonging
        # to the link's original scheme (``http://...:8080``) would otherwise be kept
        # in an https request and be connected to under TLS. ``userinfo`` is dropped for
        # the reason below; ``copy_with`` makes both changes at once here.
        final = target.copy_with(
            scheme="https", host=rewrite_host, port=None, userinfo=b""
        )
    else:
        # A same-host link may still contain ``user:pass@``, which httpx2 turns into
        # an ``Authorization: Basic`` header on the follow-up request. The host check
        # passes in that case, so strip it.
        final = without_embedded_credentials(target)
    if final.scheme == "http" and _page_url(response).scheme == "https":
        # A server behind a TLS proxy often writes its links as http. A port in the
        # link belongs to http, so there is no https URL to use instead.
        if final.port is None:
            return str(final.copy_with(scheme="https"))
        raise error(
            f"Not following a next-page link that drops HTTPS: the {service} "
            f"response served over https points at {final.copy_with(query=None)}. "
            f"That page would arrive unencrypted and could be altered in transit. "
            f"Retrying will not help; report this if it persists."
        )
    return str(final)
