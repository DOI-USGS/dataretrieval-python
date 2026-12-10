"""One policy for the server-supplied next-page links that pagination follows.

A ``next`` href is response *data*, not configuration. It arrives in the response from
the service (or from whatever responded in its place) and then becomes the URL of the
next request, with that request's headers and API key. Three pagination loops (the OGC
engine's ``links`` array, the ratings STAC pagination, and Water Use's ``Link:`` header)
each need the same things of it before it is used: parse it, resolve a relative
reference against the page it came from, reject a host the caller did not request,
reject a link that leaves ``https`` for plain ``http``, and
drop any embedded ``user:pass@`` (which ``httpx2`` would otherwise turn into an
``Authorization: Basic`` header).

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

    ``response.url`` is read only when it is needed: to resolve a relative reference, or
    as the default acceptable host. A caller that names its own acceptable hosts and
    receives an absolute link never reads it, which keeps this usable on a response
    whose request was never attached.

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
        An absolute URL on an acceptable host, with no embedded credentials.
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
            f"was not requested. Retrying will not help; report this if it "
            f"persists."
        )
    if (
        rewrite_host is None
        and target.scheme != "https"
        and _page_url(response).scheme == "https"
    ):
        # The host check passes for ``http://`` on the requested host, and the key is
        # stripped there, but the page itself would still arrive unencrypted where
        # anything on the path can alter it. A rewritten link is forced to https below.
        raise error(
            f"Not following a next-page link that drops HTTPS: the {service} "
            f"response served over https points at {target.scheme}://{target.host}"
            f"{target.raw_path.decode('ascii').partition('?')[0]}. That page would "
            f"arrive unencrypted and could be altered in transit. Retrying will not "
            f"help; report this if it persists."
        )
    if rewrite_host is not None:
        # The port is replaced along with the scheme and host: a port belonging
        # to the link's original scheme (``http://...:8080``) would otherwise be kept
        # in an https request and be connected to under TLS. ``userinfo`` is dropped for
        # the reason below; ``copy_with`` makes both changes at once here.
        return str(
            target.copy_with(scheme="https", host=rewrite_host, port=None, userinfo=b"")
        )
    # A same-host link may still contain ``user:pass@``, which httpx2 turns into an
    # ``Authorization: Basic`` header on the follow-up request. The host check
    # passes in that case, so strip it.
    return str(without_embedded_credentials(target))
