"""The venue clock read the core measures the local clock against.

ProtoOA has no server-time request, so ``fetch_venue_time`` reads the HTTP
``Date`` header of one ``HEAD /`` on the OAuth host, truncated to the second by
the protocol. A transient fault must surface as
:class:`~pynecore.core.broker.exceptions.ExchangeConnectionError` (the core
retries it), a missing or unparseable header as another exception, and the read
must neither send credentials nor touch the socket or the OAuth session.
"""

import asyncio
import calendar
import os
import subprocess
import sys

import httpx
import pytest

from pynecore.core.broker.exceptions import ExchangeConnectionError
from pynecore.core.broker.models import VenueTime

from pynecore_ctrader import CTrader, CTraderConfig, session, state
from pynecore_ctrader.auth import TokenSet
from pynecore_ctrader.exceptions import CTraderBrokerError

DATE = 'Sun, 30 Nov 2026 12:34:56 GMT'
SERVER_MS = calendar.timegm((2026, 11, 30, 12, 34, 56)) * 1000


def _plugin() -> CTrader:
    return CTrader(symbol="broker:EURUSD", timeframe="1",
                   config=CTraderConfig(demo=True, client_id="c", client_secret="s",
                                        account_id="999"))


def _answer(status: int = 200, headers: dict[str, str] | None = None) -> httpx.Response:
    return httpx.Response(status, headers=headers,
                          request=httpx.Request('HEAD', 'https://openapi.ctrader.com/'))


class _Client:
    """Stands in for the plugin's venue-time HTTP client; records every request."""

    def __init__(self, answer: httpx.Response | Exception):
        self.answer = answer
        self.calls: list[tuple[str, str, dict]] = []

    def _record(self, method: str, url, kwargs: dict) -> httpx.Response:
        self.calls.append((method, str(url), kwargs))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    def head(self, url, **kwargs):
        return self._record('HEAD', url, kwargs)

    def get(self, url, **kwargs):
        return self._record('GET', url, kwargs)

    def request(self, method, url, **kwargs):
        return self._record(method.upper(), url, kwargs)


def _install(monkeypatch, answer: httpx.Response | Exception) -> _Client:
    client = _Client(answer)
    monkeypatch.setattr(state, '_VENUE_TIME_CLIENT', client)
    return client


@pytest.mark.parametrize('status', [200, 301, 404])
def __test_good_answer_is_the_date_header_at_second_resolution__(monkeypatch, status):
    client = _install(monkeypatch, _answer(status, {'Date': DATE}))
    answer = asyncio.run(_plugin().fetch_venue_time())
    assert answer == VenueTime(server_ms=SERVER_MS, resolution_ms=1000)
    assert [(method, url) for method, url, _ in client.calls] == [
        ('HEAD', 'https://openapi.ctrader.com/')]


def __test_every_call_is_one_fresh_request__(monkeypatch):
    client = _install(monkeypatch, _answer(200, {'Date': DATE}))
    plugin = _plugin()
    asyncio.run(plugin.fetch_venue_time())
    client.answer = _answer(200, {'Date': 'Sun, 30 Nov 2026 12:34:57 GMT'})
    second = asyncio.run(plugin.fetch_venue_time())
    assert len(client.calls) == 2
    assert second.server_ms == SERVER_MS + 1000


def __test_no_credentials_and_no_session_state__(monkeypatch, _isolated_session_cache):
    plugin = _plugin()
    plugin._tokens = TokenSet(access_token='access-A', refresh_token='refresh-B')
    session_pair = plugin._session_pair

    def forbidden(*_args, **_kwargs):
        raise AssertionError("the venue time read must not touch the socket or the session")

    monkeypatch.setattr(plugin, '_make_wire', forbidden)
    monkeypatch.setattr(session, 'save_session', forbidden)
    client = _install(monkeypatch, _answer(200, {'Date': DATE}))

    asyncio.run(plugin.fetch_venue_time())

    (_method, url, kwargs), = client.calls
    assert '?' not in url
    sent = {name.lower() for name in (kwargs.get('headers') or {})}
    assert 'authorization' not in sent and 'cookie' not in sent
    assert 'params' not in kwargs
    assert plugin._wire is None
    assert plugin._tokens == TokenSet(access_token='access-A', refresh_token='refresh-B')
    assert plugin._session_pair == session_pair
    assert not _isolated_session_cache.exists()


@pytest.mark.parametrize('fault', [
    httpx.ConnectError("refused"),
    httpx.ReadTimeout("read timeout"),
    httpx.RemoteProtocolError("peer closed"),
], ids=['connect', 'timeout', 'protocol'])
def __test_transport_fault_is_a_connection_error__(monkeypatch, fault):
    _install(monkeypatch, fault)
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(_plugin().fetch_venue_time())


@pytest.mark.parametrize('status', [500, 502, 503, 504])
def __test_gateway_error_is_a_connection_error__(monkeypatch, status):
    _install(monkeypatch, _answer(status, {'Date': DATE}))
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(_plugin().fetch_venue_time())


@pytest.mark.parametrize('headers', [
    {},
    {'Date': ''},
    {'Date': 'yesterday'},
    {'Date': 'Sun, 30 Nov 2026 12:34:56'},
    {'Date': 'Sun, 30 Nov 2026 12:34:56 -0000'},
], ids=['missing', 'empty', 'garbage', 'no-zone', 'unknown-zone'])
def __test_missing_or_unparseable_date_is_not_a_connection_error__(monkeypatch, headers):
    _install(monkeypatch, _answer(200, headers))
    with pytest.raises(Exception) as caught:
        asyncio.run(_plugin().fetch_venue_time())
    assert not isinstance(caught.value, ExchangeConnectionError)
    assert not isinstance(caught.value, AssertionError)


def __test_plugin_imports_with_an_unusable_http_environment__():
    """The HTTP client is not built at import: a SOCKS proxy without ``socksio``
    or a missing CA bundle must not keep the plugin from loading."""
    env = dict(os.environ, ALL_PROXY='socks5://127.0.0.1:1', SSL_CERT_FILE='/nonexistent/ca.pem')
    done = subprocess.run([sys.executable, '-c', 'import pynecore_ctrader.state'],
                          env=env, capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr


def __test_unusable_http_environment_is_a_failed_read__(monkeypatch):
    monkeypatch.setattr(state, '_VENUE_TIME_CLIENT', None)
    monkeypatch.setenv('SSL_CERT_FILE', '/nonexistent/ca.pem')
    with pytest.raises(CTraderBrokerError):
        asyncio.run(_plugin().fetch_venue_time())
    assert state._VENUE_TIME_CLIENT is None
