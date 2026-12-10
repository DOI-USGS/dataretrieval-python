"""Tests for API-key host scoping in _default_headers."""

from __future__ import annotations

import asyncio
from unittest import mock

import httpx2
import pytest

from dataretrieval.transport.http import HTTPX_ASYNC_DEFAULTS
from dataretrieval.utils import (
    _default_headers,
    _get,
)


class TestDefaultHeadersHostScoping:
    """_default_headers only sends X-Api-Key to the authorized Water Data host."""

    FAKE_TOKEN = "test-fake-token-abc123"

    @pytest.fixture(autouse=True)
    def _api_token(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Set one fake token for every host-scoping behavior test."""
        monkeypatch.setenv("API_USGS_PAT", self.FAKE_TOKEN)

    def test_key_included_for_waterdata_host(self):
        """The key is added when target URL matches api.waterdata.usgs.gov."""
        url = "https://api.waterdata.usgs.gov/ogcapi/v1/collections/daily/items"
        headers = _default_headers(url)
        assert headers.get("X-Api-Key") == self.FAKE_TOKEN

    @pytest.mark.parametrize(
        "url",
        [
            pytest.param("https://example.invalid/data/", id="external"),
            pytest.param(
                "https://api.water.usgs.gov/nwaa-data/data", id="nwdc-water-use"
            ),
            pytest.param(
                "https://labs.waterdata.usgs.gov/sta/v1.1/Datastreams(123)/rating.rdb",
                id="rating-asset",
            ),
            pytest.param(
                "https://api.waterdata.usgs.gov.evil.com/ogcapi/v1/daily/items",
                id="lookalike",
            ),
        ],
    )
    def test_key_excluded_for_other_hosts(self, url):
        """The key is not added for any other host: an external host, the NWDC
        water-use host, the rating asset host, or a lookalike domain that begins
        with the Water Data host name."""
        assert "X-Api-Key" not in _default_headers(url)

    def test_key_excluded_when_no_url_provided(self):
        """The key is not added when target_url is None (legacy callers)."""
        headers = _default_headers(None)
        assert "X-Api-Key" not in headers

    def test_key_excluded_when_no_token_set(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No key header at all when API_USGS_PAT is not set."""
        monkeypatch.delenv("API_USGS_PAT")
        headers = _default_headers("https://api.waterdata.usgs.gov/ogcapi/v1/daily")
        assert "X-Api-Key" not in headers

    def test_non_auth_headers_always_present(self):
        """User-Agent, Accept, Accept-Encoding, lang are always present."""
        url = "https://example.com/any"
        headers = _default_headers(url)
        assert "User-Agent" in headers
        assert "Accept" in headers
        assert "Accept-Encoding" in headers
        assert "lang" in headers
        # The key must not be sent to example.com
        assert "X-Api-Key" not in headers

    def test_key_excluded_over_cleartext_on_the_authorized_host(self):
        """The authorized host over plain http is still an unauthorized destination.

        Matching on the host alone would send a bearer token in the clear
        because of a hostname an attacker chose to keep, reachable via a
        redirect or a server-supplied ``http://`` next-page link.
        """
        headers = _default_headers("http://api.waterdata.usgs.gov/ogcapi/v1/daily")
        assert "X-Api-Key" not in headers

    def test_sync_transport_withholds_key_on_downgrade_to_cleartext(self):
        """The guard runs both where headers are built and at send time.

        The transport refuses an https-to-http redirect outright, so no follow-up
        is sent; the send-time guard is exercised on an http request directly, as
        the layer underneath that refusal.
        """
        from dataretrieval.exceptions import DataRetrievalError
        from dataretrieval.transport.http import strip_api_key_from_untrusted_host

        seen: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            seen.append(request)
            return httpx2.Response(
                302,
                headers={"Location": "http://api.waterdata.usgs.gov/next"},
                request=request,
            )

        url = "https://api.waterdata.usgs.gov/start"
        with pytest.raises(DataRetrievalError, match="HTTPS to plain HTTP"):
            _get(
                url,
                headers=_default_headers(url),
                follow_redirects=True,
                transport=httpx2.MockTransport(handler),
            )

        assert seen[0].headers.get("X-Api-Key") == self.FAKE_TOKEN
        assert len(seen) == 1, "nothing is sent over the downgraded scheme"

        cleartext = httpx2.Request(
            "GET",
            "http://api.waterdata.usgs.gov/next",
            headers={"X-Api-Key": self.FAKE_TOKEN},
        )
        strip_api_key_from_untrusted_host(cleartext)
        assert "X-Api-Key" not in cleartext.headers

    def test_generic_ogc_request_excludes_key_for_custom_host(self):
        """A caller-supplied OGC base URL never receives Water Data auth."""
        from dataretrieval.ogc.requests import _construct_api_requests

        request = _construct_api_requests(
            "things", base_url="https://features.example.org/ogcapi"
        )
        assert "X-Api-Key" not in request.headers

    def test_rating_download_scopes_headers_to_asset_url(self):
        """The ratings adapter evaluates auth against each asset href."""
        import asyncio

        import pandas as pd

        import dataretrieval.waterdata.ratings as ratings

        asset_url = "https://objects.example.org/ratings/site.rdb"
        feature = {"id": "site.rdb", "assets": {"data": {"href": asset_url}}}
        client = mock.AsyncMock(spec=httpx2.AsyncClient)
        client.get.return_value = mock.Mock(text="rating body")
        with (
            mock.patch.object(ratings, "active_client", return_value=client),
            mock.patch.object(ratings, "_raise_for_non_200"),
            mock.patch.object(ratings, "read_rdb", return_value=pd.DataFrame()),
            mock.patch.object(ratings, "extract_rdb_comment", return_value=""),
        ):
            asyncio.run(ratings._fetch_rating(feature, file_path=None))

        assert client.get.call_args.args[0] == asset_url
        assert "X-Api-Key" not in client.get.call_args.kwargs["headers"]

    def test_sync_redirect_strips_key_before_cross_host_request(self):
        """The synchronous transport guard runs again for redirects."""
        seen: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            seen.append(request)
            if len(seen) == 1:
                return httpx2.Response(
                    302,
                    headers={"Location": "https://outside.example.org/next"},
                    request=request,
                )
            return httpx2.Response(200, request=request)

        url = "https://api.waterdata.usgs.gov/start"
        _get(
            url,
            headers=_default_headers(url),
            follow_redirects=True,
            transport=httpx2.MockTransport(handler),
        )

        assert seen[0].headers.get("X-Api-Key") == self.FAKE_TOKEN
        assert "X-Api-Key" not in seen[1].headers

    def test_async_redirect_strips_key_before_cross_host_request(self):
        """The shared asynchronous client policy guards redirects too."""
        seen: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            seen.append(request)
            if len(seen) == 1:
                return httpx2.Response(
                    302,
                    headers={"Location": "https://outside.example.org/next"},
                    request=request,
                )
            return httpx2.Response(200, request=request)

        async def run() -> None:
            url = "https://api.waterdata.usgs.gov/start"
            async with httpx2.AsyncClient(
                transport=httpx2.MockTransport(handler),
                **HTTPX_ASYNC_DEFAULTS,
            ) as client:
                await client.get(url, headers=_default_headers(url))

        asyncio.run(run())

        assert seen[0].headers.get("X-Api-Key") == self.FAKE_TOKEN
        assert "X-Api-Key" not in seen[1].headers
