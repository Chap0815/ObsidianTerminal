"""Explicit per-client HTTP lifecycles using the pinned native TLS transport.

Remote services require HTTPS. Configured Ollama HTTP remains explicit plain
HTTP; dashboard health has a separate literal-loopback, no-proxy profile.
No global library, environment or operating-system settings are changed.
"""
from __future__ import annotations

import os
import importlib
import sys
import threading
from dataclasses import dataclass
from time import monotonic
from urllib.parse import urlsplit

import requests
from requests.adapters import HTTPAdapter
from urllib3.connectionpool import HTTPConnectionPool
from urllib3.util import Timeout

from config import native_tls_policy as tls


class OllamaGenerationDeadlineExpired(TimeoutError):
    """The caller's scan expired before native generation dispatch."""


@dataclass(frozen=True)
class _OllamaGenerationDeadline:
    client: object
    deadline: float


@dataclass(frozen=True)
class _OllamaTransportTimeout:
    deadline: float
    connect: float | None
    read: float | None


_OLLAMA_GENERATION = threading.local()
_OLLAMA_DEADLINE_EXTENSION = 'tradingbot.ollama_generation_deadline'


def _remaining_generation_time(deadline: float) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0.0:
        raise OllamaGenerationDeadlineExpired('Ollama scan deadline reached')
    return remaining


def generate_ollama_before_deadline(client, deadline: float, **kwargs):
    """Bind this absolute deadline to one synchronous SDK generation."""
    previous = getattr(_OLLAMA_GENERATION, 'deadline', None)
    _OLLAMA_GENERATION.deadline = _OllamaGenerationDeadline(client, deadline)
    try:
        return client.generate(**kwargs)
    finally:
        _OLLAMA_GENERATION.deadline = previous


def _check_url(url, profile):
    try:
        parts = urlsplit(url)
        if not parts.hostname or parts.username is not None or parts.password is not None:
            raise ValueError('host')
        if profile == 'loopback':
            if (parts.scheme != 'http' or parts.hostname not in ('127.0.0.1', '::1')
                    or not parts.port or parts.path != '/_stcore/health'
                    or parts.query or parts.fragment):
                raise ValueError('loopback')
        elif parts.scheme != 'https' and not (profile == 'ollama' and parts.scheme == 'http'):
            raise ValueError('scheme')
    except Exception:
        raise tls.NativeTLSPolicyError('HTTP endpoint does not match its explicit transport profile') from None


class _PlainHTTPAdapter(tls._PinnedAdapter):
    """Explicit HTTP, retaining pinned TLS when an HTTPS forward proxy is used."""
    def get_connection_with_tls_context(self, *args, **kwargs):
        pool = HTTPAdapter.get_connection_with_tls_context(self, *args, **kwargs)
        if pool.scheme == 'https':
            self._check_actual_pool(pool)
        elif type(pool) is not HTTPConnectionPool:
            raise tls.NativeTLSPolicyError('HTTP pool was replaced')
        return pool

    def cert_verify(self, conn, url, verify, cert):
        if conn.scheme == 'https':
            super().cert_verify(conn, url, verify, cert)
        else:
            tls._verify_arguments(verify, cert)

    def send(self, request, *args, **kwargs):
        tls._verify_arguments(kwargs.get('verify', True), kwargs.get('cert'))
        tls.validate_context(self._native_context)
        return HTTPAdapter.send(self, request, *args, **kwargs)


def _safe_status(response):
    try:
        status = int(response.status_code)
    except (ValueError, TypeError):
        status = 0
    if 400 <= status < 600:
        # Requests' original text contains query tokens and Telegram path tokens.
        safe_response = requests.Response()
        safe_response.status_code = status
        raise requests.HTTPError(f'HTTP request failed (status {status})', response=safe_response) from None


class _Session(tls._PinnedSession):
    def __setattr__(self, name, value):
        if name in ('_profile', '_context') and name in self.__dict__:
            raise tls.NativeTLSPolicyError('HTTP transport profile is immutable')
        super().__setattr__(name, value)

    def __init__(self, profile, context):
        super().__init__()
        self._profile = profile
        self._context = context
        self._closed = False
        try:
            self.mount('https://', tls._PinnedAdapter(context))
            self.mount('http://', _PlainHTTPAdapter(context))
        except Exception:
            self.close()
            raise
        if profile == 'loopback':
            self.trust_env = False

    def request(self, method, url, **kwargs):
        _check_url(url, self._profile)
        if self._profile == 'loopback':
            if kwargs.get('proxies') or kwargs.get('auth'):
                raise tls.NativeTLSPolicyError('loopback health cannot use proxy or authentication')
            kwargs['allow_redirects'] = False
        try:
            return super().request(method, url, **kwargs)
        except requests.RequestException as exc:
            raise type(exc)(f'HTTP transport failed ({type(exc).__name__})') from None

    def send(self, request, **kwargs):
        if self._closed:
            raise tls.NativeTLSPolicyError('HTTP client lifecycle is closed')
        _check_url(request.url, self._profile)
        tls._verify_arguments(self.verify, self.cert)
        tls._verify_environment(self)
        tls._verify_arguments(kwargs.get('verify', True), kwargs.get('cert'))
        tls.validate_context(self._context)
        expected = tls._PinnedAdapter if urlsplit(request.url).scheme == 'https' else _PlainHTTPAdapter
        adapter = self.get_adapter(request.url)
        if type(adapter) is not expected or adapter._native_context is not self._context:
            raise tls.NativeTLSPolicyError('HTTP transport adapter was replaced')
        if self._profile == 'loopback':
            if self.trust_env is not False or self.proxies or kwargs.get('proxies') or self.auth:
                raise tls.NativeTLSPolicyError('loopback routing policy was replaced')
            if request.method != 'GET' or any(name.lower() in (
                    'authorization', 'proxy-authorization', 'cookie') for name in request.headers):
                raise tls.NativeTLSPolicyError('loopback health cannot carry credentials or writes')
            kwargs['allow_redirects'] = False
        timeout = kwargs.get('timeout')
        if type(timeout) is _OllamaTransportTimeout:
            kwargs['timeout'] = Timeout(total=_remaining_generation_time(timeout.deadline),
                                        connect=timeout.connect, read=timeout.read)
        response = requests.Session.send(self, request, **kwargs)
        response.raise_for_status = lambda: _safe_status(response)
        return response

    def close(self):
        self._closed = True
        super().close()


def create_session(*, profile='remote', headers=None, proxies=None, trust_env=True):
    if profile not in ('remote', 'ollama', 'loopback') or type(trust_env) is not bool:
        raise tls.NativeTLSPolicyError('unknown HTTP transport profile')
    session = None
    try:
        context = tls.create_context()
        session = _Session(profile, context)
        session.trust_env = False if profile == 'loopback' else trust_env
        if profile == 'loopback' and proxies:
            raise tls.NativeTLSPolicyError('loopback health cannot use a proxy')
        if headers:
            session.headers.update(headers)
        if proxies:
            session.proxies.update(proxies)
        tls._verify_environment(session)
        return session
    except Exception:
        if session is not None:
            session.close()
        raise tls.NativeTLSPolicyError('HTTP profile unavailable; migration or repair required') from None


def request(method, url, *, profile='remote', **kwargs):
    # Same response/session ownership as requests' top-level request API.
    if profile == 'ollama' and urlsplit(url).scheme == 'https':
        # Plain HTTP is an explicit initial configuration, never a downgrade.
        profile = 'remote'
    with create_session(profile=profile) as session:
        return session.request(method, url, **kwargs)


def get(url, **kwargs):
    return request('GET', url, **kwargs)


def post(url, **kwargs):
    return request('POST', url, **kwargs)


class HTTPClient:
    """Lazily constructed pooled session with explicit owner shutdown."""
    def __init__(self, *, profile='remote', headers=None, proxies=None):
        self._options = dict(profile=profile, headers=headers, proxies=proxies)
        self._session = None
        self._lock = threading.Lock()
        self._closed = False

    def request(self, method, url, **kwargs):
        with self._lock:
            if self._closed:
                raise tls.NativeTLSPolicyError('HTTP client lifecycle is closed')
            if self._session is None:
                self._session = create_session(**self._options)
            session = self._session
        return session.request(method, url, **kwargs)

    def get(self, url, **kwargs):
        return self.request('GET', url, **kwargs)

    def post(self, url, **kwargs):
        return self.request('POST', url, **kwargs)

    def close(self):
        with self._lock:
            self._closed = True
            session = self._session
            if session is not None:
                if session.close() is False:
                    raise tls.NativeTLSPolicyError('HTTP client closure remains unconfirmed')
                # Retain the original owner until its actual close completes.
                self._session = None


def create_ollama_client(host, *, timeout):
    """Original Ollama/httpx protocol, sharing the audited Requests TLS engine.

    HTTPX's own URL-pattern proxy selection is retained. It does not normally
    use netrc, so the delegated Requests layer explicitly does not add it.
    """
    import httpx
    from httpx._utils import URLPattern, get_environment_proxies

    _check_url(host, 'ollama')
    # The original Ollama package constructs its unused default HTTPX client at
    # import. That would open SSLKEYLOGFILE before our transport could be bound.
    if 'ollama' not in sys.modules and os.environ.get('SSLKEYLOGFILE'):
        raise tls.NativeTLSPolicyError('cold Ollama import with key logging requires migration')
    if any(os.environ.get(key) for key in (
            'REQUESTS_CA_BUNDLE', 'CURL_CA_BUNDLE', 'SSL_CERT_FILE', 'SSL_CERT_DIR')):
        raise tls.NativeTLSPolicyError('custom HTTP CA environment requires migration')
    ollama = importlib.import_module('ollama')
    default_pool = getattr(getattr(getattr(getattr(ollama, '_client', None), '_client', None),
                                  '_transport', None), '_pool', None)
    if getattr(getattr(default_pool, '_ssl_context', None), 'keylog_filename', None):
        raise tls.NativeTLSPolicyError('previously imported Ollama key logging requires migration')
    endpoint_profile = 'remote' if urlsplit(host).scheme == 'https' else 'ollama'
    context_probe = create_session(profile=endpoint_profile)
    context_probe.close()

    class NoNetrc(requests.auth.AuthBase):
        def __call__(self, prepared):
            return prepared

    class Stream(httpx.SyncByteStream):
        def __init__(self, response):
            self.response = response
        def __iter__(self):
            try:
                yield from self.response.raw.stream(65536, decode_content=False)
            except Exception:
                raise httpx.ReadError('HTTP response stream failed') from None
        def close(self):
            self.response.close()

    class Transport(httpx.BaseTransport):
        def __init__(self):
            self.session = create_session(profile=endpoint_profile, trust_env=False)
            self._owned_session = self.session
            try:
                self.routes = tuple(sorted((URLPattern(key), value) for key, value in get_environment_proxies().items()))
            except Exception:
                self.session.close()
                raise tls.NativeTLSPolicyError('Ollama proxy routing requires migration') from None
            self.closed = False
            self._close_confirmed = False

        def handle_request(self, req):
            if self.closed:
                raise tls.NativeTLSPolicyError('Ollama transport is closed')
            if (self.session is not self._owned_session or type(self.session) is not _Session
                    or self.session.trust_env is not False):
                raise tls.NativeTLSPolicyError('Ollama native session was replaced')
            # Fail explicitly if CA environment changes after client creation.
            if any(os.environ.get(key) for key in (
                    'REQUESTS_CA_BUNDLE', 'CURL_CA_BUNDLE', 'SSL_CERT_FILE', 'SSL_CERT_DIR')):
                raise tls.NativeTLSPolicyError('custom HTTP CA environment requires migration')
            proxy = next((value for pattern, value in self.routes if pattern.matches(req.url)), None)
            timeouts = req.extensions.get('timeout', {})
            connect = timeouts.get('connect')
            read = timeouts.get('read')
            length = req.headers.get('content-length')
            transfer = req.headers.get('transfer-encoding')
            if length is not None:
                if transfer is not None:
                    raise tls.NativeTLSPolicyError('ambiguous HTTP body framing is unsupported')
                # An iterator makes Requests add chunked encoding even when
                # HTTPX has already supplied Content-Length. Known-length SDK
                # JSON bodies must remain bytes with exactly one framing rule.
                body = req.read()
                if not length.isascii() or not length.isdecimal() or int(length) != len(body):
                    raise tls.NativeTLSPolicyError('HTTP body length does not match its framing')
            elif transfer is None and isinstance(req.stream, httpx.ByteStream):
                body = req.read()
            else:
                if transfer is not None and transfer.strip().lower() != 'chunked':
                    raise tls.NativeTLSPolicyError('unsupported HTTP transfer encoding')
                body = iter(req.stream)
            timeout = (connect, read)
            deadline = req.extensions.get(_OLLAMA_DEADLINE_EXTENSION)
            if type(deadline) is _OllamaGenerationDeadline and deadline.client is client:
                _remaining_generation_time(deadline.deadline)
                timeout = _OllamaTransportTimeout(deadline.deadline, connect, read)
            try:
                response = self.session.request(req.method, str(req.url),
                    headers=dict(req.headers), data=body,
                    proxies={req.url.scheme: proxy} if proxy else {}, auth=NoNetrc(),
                    timeout=timeout, stream=True, allow_redirects=False)
                return httpx.Response(response.status_code, headers=list(response.raw.headers.items()),
                    stream=Stream(response), extensions={'http_version': b'HTTP/1.1'})
            except requests.ConnectTimeout:
                raise httpx.ConnectTimeout('Ollama connection timed out') from None
            except requests.Timeout:
                raise httpx.ReadTimeout('Ollama transport timed out') from None
            except requests.RequestException:
                raise httpx.ConnectError('Ollama transport connection failed') from None

        def close(self):
            if self._close_confirmed:
                return
            self.closed = True
            if self._owned_session.close() is False:
                raise tls.NativeTLSPolicyError('Ollama transport closure remains unconfirmed')
            self._close_confirmed = True

    transport = Transport()
    class Client(ollama.Client):
        def _check_transport(self):
            if (self._client is not self._owned_client
                    or self._client._transport is not transport or self._client._mounts):
                raise tls.NativeTLSPolicyError('Ollama HTTPX transport was replaced')
        def _request(self, *args, **kwargs):
            self._check_transport()
            deadline = getattr(_OLLAMA_GENERATION, 'deadline', None)
            if (deadline is not None and deadline.client is self
                    and args[1:] == ('POST', '/api/generate') and kwargs.get('stream') is False):
                _OLLAMA_GENERATION.deadline = None
                extensions = dict(kwargs.get('extensions') or {})
                extensions[_OLLAMA_DEADLINE_EXTENSION] = deadline
                kwargs['extensions'] = extensions
            result = super()._request(*args, **kwargs)
            if not kwargs.get('stream'):
                return result
            def stream():
                try:
                    while True:
                        self._check_transport()
                        try:
                            yield next(result)
                        except StopIteration:
                            return
                finally:
                    result.close()
            return stream()
        def close(self):
            # Close the resources this factory actually created, even after a
            # rejected mutation. Replacement transports belong to their caller.
            self._owned_client._transport = transport
            self._owned_client._mounts = {}
            if self._owned_client.is_closed:
                # HTTPX sets CLOSED before transport.close; a failed transport
                # close must still be retried by its real owner on next call.
                transport.close()
            else:
                self._owned_client.close()
    try:
        client = Client(host=host, timeout=timeout, transport=transport, trust_env=False)
        client._owned_client = client._client
        return client
    except Exception:
        transport.close()
        raise tls.NativeTLSPolicyError('Ollama HTTP client setup failed') from None
