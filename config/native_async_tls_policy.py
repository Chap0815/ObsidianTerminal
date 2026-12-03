"""Owned CCXT/aiohttp transports using the same sealed certifi-only profile."""
from __future__ import annotations

from functools import partial
import copy
import os
import sys
from types import MethodType
from urllib.parse import urlsplit, urlunsplit

from config import native_tls_policy as policy

NativeTLSPolicyError = policy.NativeTLSPolicyError

# aiohttp creates unused default contexts at import time. Do not let that
# import open an environment-selected key log; never patch globals or env.
if 'aiohttp.connector' not in sys.modules and os.environ.get('SSLKEYLOGFILE'):
    raise NativeTLSPolicyError('async TLS import with key logging requires a clean process')

import aiohttp
import certifi
import requests
from requests.utils import get_environ_proxies, select_proxy
from ccxt.async_support.base.exchange import Exchange

if aiohttp.connector._SSL_CONTEXT_VERIFIED.keylog_filename is not None:
    raise NativeTLSPolicyError('pre-existing async default context has key logging enabled')


def public_async_tls_config(source, config):
    """Augment an already public-only config, refusing custom trust inputs."""
    for name in ('verify', 'validateServerSsl'):
        if getattr(source, name, True) is not True:
            raise NativeTLSPolicyError('public async verification requires migration')
    cafile = getattr(source, 'cafile', None)
    if cafile is not None and cafile != certifi.where():
        raise NativeTLSPolicyError('custom async CA paths require migration')
    context = getattr(source, 'ssl_context', None)
    if context is not None:
        policy.validate_context(context)
    options = getattr(source, 'options', None)
    if isinstance(options, dict) and options.get('include_OS_certificates') not in (None, False):
        raise NativeTLSPolicyError('async OS trust extension requires migration')
    for name in ('socksProxy', 'socksProxyCallback', 'wsSocksProxy', 'wsSocksProxyCallback'):
        if getattr(source, name, None) is not None:
            raise NativeTLSPolicyError('async SOCKS transport requires separate qualification')
    config.update(verify=True, validateServerSsl=True, cafile=certifi.where(),
                  ssl_context=policy.create_context())
    config.setdefault('options', {})['include_OS_certificates'] = False
    route = getattr(source, 'aiohttp_trust_env', False)
    if type(route) is not bool:
        raise NativeTLSPolicyError('async environment routing must be explicit boolean')
    session = getattr(source, 'session', None)
    proxies = {}
    if session is not None:
        if type(session) not in (requests.Session, policy._PinnedSession):
            raise NativeTLSPolicyError('unsupported synchronous source session')
        policy._validate_existing_session(session)
        if type(session.trust_env) is not bool or type(session.proxies) is not dict:
            raise NativeTLSPolicyError('unsupported public source routing')
        route = session.trust_env or route
        proxies = session.proxies.copy()
    if (len(proxies) > 64 or any(type(key) is not str or not 0 < len(key) <= 256
            or type(value) is not str or not 0 < len(value) <= 8192
            for key, value in proxies.items())):
        raise NativeTLSPolicyError('public source proxy routing exceeds its bounds')
    config['_native_async_routing'] = {'trust_env': route, 'proxies': proxies}
    # Resolve proxy environment only, preserving NO_PROXY and explicit-route
    # precedence. Do not let aiohttp import a user's netrc origin credentials.
    config['aiohttp_trust_env'] = False
    proxy = getattr(source, 'aiohttp_proxy', None)
    if proxy is not None:
        if type(proxy) is not str or not proxy.startswith(('http://', 'https://')):
            raise NativeTLSPolicyError('unsupported async proxy route')
        config['aiohttp_proxy'] = proxy
    return config


class _PinnedRequest(aiohttp.ClientRequest):
    def __init__(self, *args, owner, **kwargs):
        owner.check()
        url = args[1] if len(args) > 1 else kwargs['url']
        if url.scheme not in ('https', 'wss') or kwargs.get('ssl') is not owner.context:
            raise NativeTLSPolicyError('async request or redirect cannot weaken TLS')
        if kwargs.get('server_hostname') is not None:
            raise NativeTLSPolicyError('async hostname overrides require migration')
        self._native_owner = owner
        super().__init__(*args, **kwargs)

    async def send(self, connection):
        self._native_owner.check_socket(connection.transport, self.url.raw_host)
        return await super().send(connection)


class _PinnedWebSocket(aiohttp.ClientWebSocketResponse):
    def __init__(self, *args, owner, **kwargs):
        self._native_owner = owner
        super().__init__(*args, **kwargs)

    def _check_channel(self):
        if not self.closed:
            transport = None if self._conn is None else self._conn.transport
            self._native_owner.check_socket(transport, self._response.url.raw_host)

    async def send_str(self, *args, **kwargs):
        self._check_channel()
        return await super().send_str(*args, **kwargs)

    async def send_bytes(self, *args, **kwargs):
        self._check_channel()
        return await super().send_bytes(*args, **kwargs)

    async def send_frame(self, *args, **kwargs):
        self._check_channel()
        return await super().send_frame(*args, **kwargs)

    async def ping(self, *args, **kwargs):
        self._check_channel()
        return await super().ping(*args, **kwargs)

    async def pong(self, *args, **kwargs):
        self._check_channel()
        return await super().pong(*args, **kwargs)

    async def receive(self, *args, **kwargs):
        self._check_channel()
        value = await super().receive(*args, **kwargs)
        self._check_channel()
        return value


class _PinnedSession:
    """Thin owner adapter; every I/O is performed by the real aiohttp session."""
    def __init__(self, owner):
        self._owner = owner

    @property
    def closed(self):
        return self._owner.raw.closed

    @property
    def connector(self):
        return self._owner.raw.connector

    @property
    def cookie_jar(self):
        return self._owner.raw.cookie_jar

    @property
    def headers(self):
        return self._owner.raw.headers

    def _call(self, method, *args, **kwargs):
        self._owner.check()
        supplied = kwargs.get('ssl', True)
        if supplied is not True and supplied is not None and supplied is not self._owner.context:
            raise NativeTLSPolicyError('per-request TLS override requires migration')
        if any(name in kwargs for name in ('verify_ssl', 'ssl_context', 'fingerprint', 'server_hostname')):
            raise NativeTLSPolicyError('custom async TLS arguments require migration')
        kwargs['ssl'] = self._owner.context
        if kwargs.get('proxy') is None:
            url = args[1] if method == 'request' and len(args) > 1 else args[0] if args else kwargs['url']
            kwargs['proxy'] = self._owner.proxy_for(str(url))
        return getattr(self._owner.raw, method)(*args, **kwargs)

    def request(self, *args, **kwargs): return self._call('request', *args, **kwargs)
    def get(self, *args, **kwargs): return self._call('get', *args, **kwargs)
    def post(self, *args, **kwargs): return self._call('post', *args, **kwargs)
    def put(self, *args, **kwargs): return self._call('put', *args, **kwargs)
    def patch(self, *args, **kwargs): return self._call('patch', *args, **kwargs)
    def delete(self, *args, **kwargs): return self._call('delete', *args, **kwargs)
    def head(self, *args, **kwargs): return self._call('head', *args, **kwargs)
    def options(self, *args, **kwargs): return self._call('options', *args, **kwargs)
    def ws_connect(self, *args, **kwargs): return self._call('ws_connect', *args, **kwargs)

    async def close(self):
        # Cleanup remains possible after a policy failure.
        return await self._owner.raw.close()


class _AsyncOwner:
    def __init__(self, exchange, original_open):
        self.exchange, self.original_open = exchange, original_open
        self.original_close = exchange.close
        self.context = policy.validate_context(exchange.ssl_context)
        self.session = self.raw = self.connector = None
        self.trust_env = exchange.aiohttp_trust_env
        self.routing = copy.deepcopy(exchange._native_async_routing)
        self.request_factory = partial(_PinnedRequest, owner=self)
        self.ws_factory = partial(_PinnedWebSocket, owner=self)

    def check(self):
        ex = self.exchange
        policy.validate_context(self.context)
        if self.routing['trust_env'] and any(os.environ.get(name)
                for name in ('REQUESTS_CA_BUNDLE', 'CURL_CA_BUNDLE')):
            raise NativeTLSPolicyError('custom CA environment requires explicit trust migration')
        if (ex.ssl_context is not self.context or ex.verify is not True
                or ex.validateServerSsl is not True or ex.own_session is not True
                or ex.cafile != certifi.where()
                or ex.options.get('include_OS_certificates') is not False
                or type(ex.aiohttp_trust_env) is not bool
                or ex.aiohttp_trust_env is not self.trust_env
                or ex._native_async_routing != self.routing
                or getattr(ex.open, '__func__', None) is not _guarded_open):
            raise NativeTLSPolicyError('owned async TLS settings changed')
        if self.raw is not None:
            if (ex.session is not self.session or ex.tcp_connector is not self.connector
                    or type(self.raw) is not aiohttp.ClientSession
                    or type(self.connector) is not aiohttp.TCPConnector
                    or self.raw.connector is not self.connector
                    or self.connector._ssl is not self.context
                    or self.raw._request_class is not self.request_factory
                    or self.raw._ws_response_class is not self.ws_factory
                    or self.raw.trust_env is not self.trust_env
                    or getattr(self.raw._request, '__func__', None) is not aiohttp.ClientSession._request):
                raise NativeTLSPolicyError('owned async session or connector was replaced')

    def proxy_for(self, url):
        self.check()
        route = self.routing
        proxies = route['proxies'].copy()
        target = urlsplit(url)
        # A WSS handshake is HTTPS for a synchronous source session's routing.
        routing_url = urlunsplit(target._replace(scheme='https')) if target.scheme == 'wss' else url
        if route['trust_env']:
            # Requests gives environment proxy settings precedence over session
            # mappings and applies NO_PROXY only to environmental settings.
            environment = get_environ_proxies(routing_url, no_proxy=proxies.get('no_proxy'))
            proxies.update(environment)
        selected = select_proxy(url, proxies) or select_proxy(routing_url, proxies)
        if selected is not None:
            parts = urlsplit(selected)
            if parts.scheme not in ('http', 'https') or not parts.hostname:
                raise NativeTLSPolicyError('public async proxy needs separate transport qualification')
        return selected

    def check_socket(self, transport, hostname):
        self.check()
        tls = None if transport is None else transport.get_extra_info('ssl_object')
        if (tls is None or tls.context is not self.context
                or tls.server_hostname != hostname or tls.version() not in ('TLSv1.2', 'TLSv1.3')):
            raise NativeTLSPolicyError('actual async TLS channel differs from pinned context')

    def open(self):
        ex = self.exchange
        if self.raw is not None and ex.session is None:
            if not self.raw.closed or not self.connector.closed:
                raise NativeTLSPolicyError('async TLS owner lost an unclosed session')
            self.raw = self.session = self.connector = None
        self.check()
        if self.raw is None:
            if ex.session is not None or ex.tcp_connector is not None:
                raise NativeTLSPolicyError('custom async sessions require migration')
            try:
                self.original_open()
            finally:
                # Native open can create its connector before session setup
                # fails. Adopt that real partial result before propagating.
                self.raw, self.connector = ex.session, ex.tcp_connector
            # These are this owner's newly created native objects; no SDK or
            # aiohttp class/global factory is modified.
            self.raw._request_class = self.request_factory
            self.raw._ws_response_class = self.ws_factory
            self.session = _PinnedSession(self)
            ex.session = self.session
        self.check()

    async def close(self, clean_instance_data=False):
        # SDK.close reads mutable exchange attributes. Its resources must stay
        # bound to the original owner even after a guard rejected replacements.
        ex, primary = self.exchange, None
        previous = (ex.session, ex.tcp_connector, ex.own_session)
        ex.session, ex.tcp_connector = self.session, self.connector
        ex.own_session = True
        try:
            if clean_instance_data:
                await self.original_close(clean_instance_data=True)
            else:
                await self.original_close()
        except BaseException as error:
            primary = error
        finally:
            # Also drain the original handles when SDK cleanup failed before
            # reaching them. No replacement session/connector is ours to close.
            for handle in (self.raw, self.connector):
                if handle is not None and not handle.closed:
                    try:
                        await handle.close()
                    except BaseException as error:
                        if primary is None:
                            primary = error
                        else:
                            primary.add_note('async TLS owner cleanup: ' + type(error).__name__)
            if previous[0] is not None and previous[0] is not self.session:
                ex.session = previous[0]
            elif self.raw is not None:
                ex.session = None if self.raw.closed else self.session
            if previous[1] is not None and previous[1] is not self.connector:
                ex.tcp_connector = previous[1]
            elif self.connector is not None:
                ex.tcp_connector = None if self.connector.closed else self.connector
            ex.own_session = previous[2]
        if primary is not None:
            raise primary
        if ((self.raw is not None and not self.raw.closed)
                or (self.connector is not None and not self.connector.closed)):
            raise NativeTLSPolicyError('original async transport closure is unconfirmed')


def _guarded_open(exchange):
    return exchange._native_async_tls_owner.open()


async def _guarded_close(exchange, clean_instance_data=False):
    return await exchange._native_async_tls_owner.close(clean_instance_data)


def _blocked_open(exchange):
    raise NativeTLSPolicyError('async TLS admission failed')


def install_native_async_tls(exchange):
    """Bind one newly constructed real SDK client before its first open."""
    if not isinstance(exchange, Exchange):
        raise NativeTLSPolicyError('native async TLS requires the actual CCXT client')
    old = getattr(exchange, '_native_async_tls_owner', None)
    if type(old) is _AsyncOwner and old.exchange is exchange:
        old.check()
        return exchange
    original_open = exchange.open
    exchange.open = MethodType(_blocked_open, exchange)
    if (getattr(original_open, '__func__', None) is not Exchange.open
            or exchange.own_session is not True or exchange.session is not None
            or exchange.tcp_connector is not None or exchange.clients):
        raise NativeTLSPolicyError('custom or already active async transport requires migration')
    owner = _AsyncOwner(exchange, original_open)
    exchange._native_async_tls_owner = owner
    exchange.open = MethodType(_guarded_open, exchange)
    exchange.close = MethodType(_guarded_close, exchange)
    owner.check()
    exchange._native_async_tls_profile = policy.context_profile(owner.context)
    return exchange
