"""Pinned synchronous Requests/CCXT trust, independent of native engine updates.

This policy changes neither system roots nor global SSL/environment settings.
It does not claim that CPython/OpenSSL has acquired later native security fixes.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import hashlib
import importlib.metadata
import os
from pathlib import Path
import ssl
import sys
import time
from types import MethodType
from urllib.parse import urlsplit

import certifi
import requests
from requests.adapters import HTTPAdapter
from requests.sessions import merge_setting
from requests.utils import get_environ_proxies
from urllib3.connection import HTTPSConnection
from urllib3.connectionpool import HTTPSConnectionPool
from urllib3.util.ssltransport import SSLTransport

CERTIFI_VERSION = '2026.10.19'
CERTIFI_BUNDLE_SHA256 = '50f79f98dac192b20dbf73f35c56f0b0c557ab267ff5199d1117cc1180b70785'
_PROFILE_CACHE = None
_RESEARCH_PROFILE = None
_RESEARCH_BINDING = None
_ENTRY_ORDER_DISPATCH = ContextVar('native_entry_order_dispatch', default=None)
_ENTRY_ORDER_TIMING = ContextVar('native_entry_order_timing', default=None)
_PUBLIC_READ_DEADLINE = ContextVar('native_public_read_deadline', default=None)


class NativeTLSPolicyError(RuntimeError):
    """The pinned trust contract is unavailable; no default-trust fallback."""


@dataclass(slots=True)
class _PublicReadDeadline:
    session: _PinnedSession
    adapter: _PinnedAdapter
    deadline: float
    method: str = 'GET'
    active: bool = False
    request: requests.PreparedRequest | None = None
    sockets: dict = field(default_factory=dict)

    def bind_socket(self, sock):
        if type(sock) is ssl.SSLSocket:
            self._bind_receive(sock, 'recv_into')
        elif type(sock) is SSLTransport and type(sock.socket) is ssl.SSLSocket:
            self._bind_receive(sock, 'recv_into')
            self._bind_receive(sock.socket, 'recv')

    def _bind_receive(self, sock, name):
        namespace = vars(sock)
        key = (sock, name)
        existing = self.sockets.get(key)
        if existing is not None:
            if namespace.get(name) is not existing[0]:
                raise NativeTLSPolicyError('bound public TLS receiver changed')
            self.sockets[key] = (existing[0], self.request)
            return
        if name in namespace:
            raise NativeTLSPolicyError('public TLS receiver was replaced')
        receive = getattr(sock, name)

        def bounded_receive(*args, **kwargs):
            current = self.sockets.get(key)
            if (_PUBLIC_READ_DEADLINE.get() is not self or current is None
                    or self.request is None or self.request is not current[1]):
                return receive(*args, **kwargs)
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('public TLS read deadline expired')
            timeout = sock.gettimeout()
            if timeout is not None and timeout <= remaining:
                return receive(*args, **kwargs)
            sock.settimeout(remaining)
            try:
                return receive(*args, **kwargs)
            finally:
                if sock.fileno() >= 0:
                    sock.settimeout(timeout)

        self.sockets[key] = (bounded_receive, self.request)
        namespace[name] = bounded_receive


@contextmanager
def bound_public_read_transport(client, deadline, *, method='GET'):
    """Bound individual native reads for the caller's owned request."""
    session = getattr(client, 'session', None)
    adapter = session.adapters.get('https://') if type(session) is _PinnedSession else None
    if type(adapter) is not _PinnedAdapter:
        yield
        return
    read = _PublicReadDeadline(session, adapter, deadline, method)
    token = _PUBLIC_READ_DEADLINE.set(read)
    try:
        yield
    finally:
        try:
            for (sock, name), (receive, _request) in read.sockets.items():
                namespace = vars(sock)
                if namespace.get(name) is receive:
                    del namespace[name]
            read.sockets.clear()
        finally:
            _PUBLIC_READ_DEADLINE.reset(token)


@dataclass(slots=True)
class _EntryOrderDispatch:
    session: _PinnedSession
    adapter: _PinnedAdapter
    deadline: float
    not_submitted: Exception
    unresolved: Exception
    attempted: bool = False
    request: requests.PreparedRequest | None = None
    adapter_active: bool = False
    connection: _PinnedHTTPSConnection | None = None
    write_phase: str = 'idle'
    timing: list[tuple[str, float]] | None = None

    def require_time(self):
        checked_at = time.monotonic()
        if checked_at >= self.deadline:
            if not self.attempted and self.timing is not None:
                self.timing.append(('deadline_veto', checked_at))
            raise self.unresolved if self.attempted else self.not_submitted
        return checked_at


@contextmanager
def observe_entry_order_timing():
    """Collect local times from deadline checks on bound HTTPS orders."""
    observations = []
    token = _ENTRY_ORDER_TIMING.set(observations)
    try:
        yield observations
    finally:
        _ENTRY_ORDER_TIMING.reset(token)


@contextmanager
def bound_entry_order_transport(create, deadline, not_submitted, unresolved):
    """Bind one native SDK create to its actual pinned HTTPS adapter."""
    client = create.__self__ if type(create) is MethodType else None
    session = getattr(client, 'session', None)
    if type(session) is not _PinnedSession:
        yield
        return
    adapter = session.adapters.get('https://')
    if type(adapter) is not _PinnedAdapter:
        yield
        return
    dispatch = _EntryOrderDispatch(session, adapter, deadline, not_submitted, unresolved,
                                   timing=_ENTRY_ORDER_TIMING.get())
    token = _ENTRY_ORDER_DISPATCH.set(dispatch)
    try:
        yield
    finally:
        _ENTRY_ORDER_DISPATCH.reset(token)


@dataclass(frozen=True)
class _TrustProfile:
    version: str
    pem: bytes
    sha256: str
    certificates: tuple[str, ...]


def _fingerprints(context):
    return tuple(sorted(hashlib.sha256(cert).hexdigest()
                        for cert in context.get_ca_certs(binary_form=True)))


def _profile_from_pem(pem, *, version):
    """Pure parser also used for explicitly synthetic local-TLS test inputs."""
    if type(pem) is not bytes or not 0 < len(pem) <= 2 * 1024 * 1024:
        raise NativeTLSPolicyError('native TLS bundle exceeds its supported bounds')
    try:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.load_verify_locations(cadata=pem.decode('ascii'))
        certificates = _fingerprints(context)
        if not 1 <= len(certificates) <= 512:
            raise ValueError('certificate count')
        return _TrustProfile(version, pem, hashlib.sha256(pem).hexdigest(), certificates)
    except Exception:
        raise NativeTLSPolicyError('native TLS bundle is not a valid bounded CA profile') from None


def load_pinned_profile():
    global _PROFILE_CACHE
    try:
        if importlib.metadata.version('certifi') != CERTIFI_VERSION:
            raise ValueError('version')
        path = Path(certifi.where())
        if not path.is_file() or not 0 < path.stat().st_size <= 2 * 1024 * 1024:
            raise ValueError('bundle')
        with path.open('rb') as stream:
            pem = stream.read(2 * 1024 * 1024 + 1)
        if hashlib.sha256(pem).hexdigest() != CERTIFI_BUNDLE_SHA256:
            raise ValueError('digest')
        cached = _PROFILE_CACHE
        if type(cached) is _TrustProfile and cached.pem == pem and cached.version == CERTIFI_VERSION:
            return cached
        _PROFILE_CACHE = _profile_from_pem(pem, version=CERTIFI_VERSION)
        return _PROFILE_CACHE
    except Exception:
        raise NativeTLSPolicyError('pinned certifi trust profile unavailable; migration required') from None


class _PinnedContext(ssl.SSLContext):
    def __new__(cls, profile):
        return ssl.SSLContext.__new__(cls, ssl.PROTOCOL_TLS_CLIENT)

    def __init__(self, profile):
        self._native_sealed = False
        self._native_profile = profile
        # Bare PROTOCOL_TLS_CLIENT does not inspect SSLKEYLOGFILE or OS roots.
        self.load_verify_locations(cadata=profile.pem.decode('ascii'))
        self.minimum_version = ssl.TLSVersion.TLSv1_2
        self.hostname_checks_common_name = False
        if hasattr(ssl, 'OP_IGNORE_UNEXPECTED_EOF'):
            self.options |= ssl.OP_IGNORE_UNEXPECTED_EOF
        self.set_alpn_protocols(['http/1.1'])
        self._native_fields = {name:getattr(self,name) for name in (
            'verify_mode','check_hostname','minimum_version','maximum_version','options',
            'verify_flags','hostname_checks_common_name','keylog_filename','post_handshake_auth')}
        self._native_ciphers = tuple((item['name'],item['protocol'],item['strength_bits'])
                                     for item in self.get_ciphers())
        self._native_sealed = True

    def __setattr__(self, name, value):
        if getattr(self,'_native_sealed',False):
            if name.startswith('_native_'):
                raise NativeTLSPolicyError('sealed native TLS policy cannot be replaced')
            fields = self._native_fields
            if name in fields and value != fields[name]:
                raise NativeTLSPolicyError('sealed native TLS settings cannot be weakened or changed')
        super().__setattr__(name,value)

    def _mutable(self):
        if getattr(self,'_native_sealed',False):
            raise NativeTLSPolicyError('sealed native TLS trust cannot be extended')

    def load_verify_locations(self,*args,**kwargs):
        self._mutable();return super().load_verify_locations(*args,**kwargs)

    def load_default_certs(self,*args,**kwargs):
        self._mutable();return super().load_default_certs(*args,**kwargs)

    def set_default_verify_paths(self,*args,**kwargs):
        self._mutable();return super().set_default_verify_paths(*args,**kwargs)

    def load_cert_chain(self,*args,**kwargs):
        self._mutable();return super().load_cert_chain(*args,**kwargs)

    def set_ciphers(self,*args,**kwargs):
        self._mutable();return super().set_ciphers(*args,**kwargs)

    def set_alpn_protocols(self, protocols):
        if getattr(self,'_native_sealed',False) and protocols != ['http/1.1']:
            raise NativeTLSPolicyError('native TLS ALPN profile cannot be replaced')
        return super().set_alpn_protocols(protocols)

    def wrap_socket(self,*args,**kwargs):
        validate_context(self);return super().wrap_socket(*args,**kwargs)

    def wrap_bio(self,*args,**kwargs):
        validate_context(self);return super().wrap_bio(*args,**kwargs)


def install_research_lab_profile(binding):
    """One explicit own-PID bootstrap, never selected by an ENV flag."""
    global _RESEARCH_PROFILE, _RESEARCH_BINDING
    from research_serving import current_binding
    if (_RESEARCH_PROFILE is not None or current_binding() is not binding
            or binding.role not in ('gui', 'bot')):
        raise NativeTLSPolicyError('one original Research LAB binding required')
    _RESEARCH_PROFILE = _profile_from_pem(binding.pem, version='research-loopback-lab-v1')
    _RESEARCH_BINDING = binding


def _current_research_profile():
    from research_serving import current_binding
    if _RESEARCH_BINDING is None or current_binding() is not _RESEARCH_BINDING:
        raise NativeTLSPolicyError('original Research LAB process binding changed')
    return _RESEARCH_PROFILE


def create_context(profile=None):
    expected = (load_pinned_profile() if _RESEARCH_PROFILE is None else _current_research_profile())
    if profile is None:
        profile = expected
    if type(profile) is not _TrustProfile or profile != expected:
        raise NativeTLSPolicyError('native TLS context requires the exact pinned profile')
    try:
        context = _PinnedContext(profile)
        validate_context(context)
        return context
    except NativeTLSPolicyError:
        raise
    except Exception:
        raise NativeTLSPolicyError('native TLS context construction failed') from None


def validate_context(context):
    if (type(context) is not _PinnedContext or context._native_profile != (load_pinned_profile() if _RESEARCH_PROFILE is None else _current_research_profile())
            or context.verify_mode != ssl.CERT_REQUIRED or context.check_hostname is not True
            or context.minimum_version < ssl.TLSVersion.TLSv1_2 or context.keylog_filename is not None
            or any(getattr(context,name) != value for name,value in context._native_fields.items())
            or _fingerprints(context) != context._native_profile.certificates
            or tuple((item['name'],item['protocol'],item['strength_bits'])
                     for item in context.get_ciphers()) != context._native_ciphers):
        raise NativeTLSPolicyError('native TLS context no longer matches its pinned profile')
    return context


def context_profile(context):
    validate_context(context)
    profile = context._native_profile
    kind = ('research_loopback_lab_tls_v1' if profile.version == 'research-loopback-lab-v1'
            else 'certifi_only_native_tls_v1')
    return dict(kind=kind,certifi_version=profile.version,
        ca_bundle_sha256=profile.sha256,ca_count=len(profile.certificates),
        os_roots_loaded=False,native_engine_patched=False)


def _verify_arguments(verify,cert):
    if verify is not True or cert is not None:
        raise NativeTLSPolicyError('custom TLS verification or client certificates require migration')


def _verify_environment(session):
    if session.trust_env and any(os.environ.get(name) for name in ('REQUESTS_CA_BUNDLE','CURL_CA_BUNDLE')):
        raise NativeTLSPolicyError('custom CA environment requires explicit trust migration')


def _check_connection(connection,expected=None):
    context=validate_context(connection.ssl_context)
    if (expected is not None and context is not expected
            or connection.cert_reqs not in (ssl.CERT_REQUIRED,'CERT_REQUIRED')
            or any(getattr(connection,key,None) is not None for key in (
                'ca_certs','ca_cert_dir','ca_cert_data','assert_hostname',
                'assert_fingerprint','cert_file','key_file','server_hostname'))):
        raise NativeTLSPolicyError('effective native TLS connection trust was replaced')
    proxy=getattr(connection,'proxy_config',None)
    if proxy is not None and (proxy.ssl_context is not context
            or proxy.assert_hostname is not None or proxy.assert_fingerprint is not None):
        raise NativeTLSPolicyError('effective HTTPS proxy verification was replaced')
    sock=getattr(connection,'sock',None)
    if sock is not None:
        effective=getattr(sock,'context',None)
        if effective is None:
            effective=getattr(getattr(sock,'sslobj',None),'context',None)
        if effective is not context:
            raise NativeTLSPolicyError('existing TLS socket belongs to another trust context')


class _PinnedHTTPSConnection(HTTPSConnection):
    def connect(self):
        _check_connection(self)
        super().connect()
        _check_connection(self)

    def request(self,*args,**kwargs):
        _check_connection(self)
        dispatch = _ENTRY_ORDER_DISPATCH.get()
        bounded = dispatch is not None and dispatch.adapter_active and dispatch.request is not None
        if bounded:
            if dispatch.connection is not None:
                raise NativeTLSPolicyError('nested bound entry order connection request')
            method = args[0] if args else kwargs.get('method')
            url = args[1] if len(args) > 1 else kwargs.get('url')
            if method != dispatch.request.method or url != dispatch.request.path_url:
                raise NativeTLSPolicyError('bound entry order HTTP request changed')
            dispatch.require_time()
            dispatch.connection = self
            dispatch.write_phase = 'headers'
        try:
            return super().request(*args,**kwargs)
        finally:
            if bounded:
                dispatch.connection = None
                dispatch.write_phase = 'idle'

    def getresponse(self):
        read = _PUBLIC_READ_DEADLINE.get()
        if read is not None and read.active and read.request is not None:
            read.bind_socket(self.sock)
        return super().getresponse()

    def send(self, data):
        dispatch = _ENTRY_ORDER_DISPATCH.get()
        if dispatch is None or dispatch.connection is not self or dispatch.write_phase == 'body':
            return super().send(data)
        if dispatch.write_phase == 'connecting' and type(data) is bytes and data.startswith(b'CONNECT '):
            return super().send(data)
        if dispatch.write_phase != 'headers':
            raise NativeTLSPolicyError('nested bound entry order header write')
        dispatch.require_time()
        if self.sock is None and self.auto_open:
            dispatch.write_phase = 'connecting'
            self.connect()
        sock = self.sock
        if type(data) is not bytes or sock is None or self.debuglevel > 0:
            raise NativeTLSPolicyError('bound entry order requires native TLS header bytes')
        dispatch.write_phase = 'sending'
        # Keep CPython's original audit event before the first header write.
        # The audit callback can take time, so the final clock check follows it.
        sys.audit('http.client.send', self, data)
        if self.sock is not sock:
            raise NativeTLSPolicyError('bound entry order TLS socket changed')
        _check_connection(self)
        checked_at = dispatch.require_time()
        dispatch.attempted = True
        try:
            sock.sendall(data)
        finally:
            if dispatch.timing is not None:
                dispatch.timing.append(('submit_check', checked_at))
        dispatch.write_phase = 'body'


class _PinnedHTTPSConnectionPool(HTTPSConnectionPool):
    ConnectionCls=_PinnedHTTPSConnection

    def _get_conn(self,timeout=None):
        connection=super()._get_conn(timeout)
        try:
            _check_connection(connection,self.conn_kw.get('ssl_context'))
            return connection
        except Exception:
            connection.close()
            self._put_conn(None)
            raise


class _PinnedAdapter(HTTPAdapter):
    def __init__(self, context):
        self._native_context = validate_context(context)
        super().__init__(max_retries=0)

    def init_poolmanager(self,*args,**kwargs):
        kwargs.update(ssl_context=self._native_context,cert_reqs=ssl.CERT_REQUIRED)
        super().init_poolmanager(*args,**kwargs)
        self._configure_manager(self.poolmanager)

    def _configure_manager(self,manager):
        # urllib3's default mapping is shared. Only this manager's copy changes.
        manager.pool_classes_by_scheme=dict(manager.pool_classes_by_scheme)
        manager.pool_classes_by_scheme['https']=_PinnedHTTPSConnectionPool

    def _check_pool(self,manager):
        validate_context(self._native_context)
        values = manager.connection_pool_kw
        if (values.get('ssl_context') is not self._native_context
                or manager.pool_classes_by_scheme.get('https') is not _PinnedHTTPSConnectionPool
                or any(values.get(key) is not None for key in
                       ('ca_certs','ca_cert_dir','ca_cert_data','assert_hostname','assert_fingerprint'))
                or values.get('cert_reqs') not in (ssl.CERT_REQUIRED,'CERT_REQUIRED')):
            raise NativeTLSPolicyError('native TLS pool trust was replaced')

    def proxy_manager_for(self, proxy, **kwargs):
        if kwargs or urlsplit(proxy).scheme not in ('http','https'):
            raise NativeTLSPolicyError('custom proxy TLS policy requires migration')
        created=proxy not in self.proxy_manager
        manager = super().proxy_manager_for(proxy,ssl_context=self._native_context,
            proxy_ssl_context=self._native_context,cert_reqs=ssl.CERT_REQUIRED)
        if created:self._configure_manager(manager)
        self._check_pool(manager)
        if (getattr(manager,'proxy_config',None) is not None
                and manager.proxy_config.ssl_context is not self._native_context):
            raise NativeTLSPolicyError('native HTTPS proxy trust was replaced')
        return manager

    def build_connection_pool_key_attributes(self,request,verify,cert=None):
        _verify_arguments(verify,cert)
        self._check_pool(self.poolmanager)
        host,options = super().build_connection_pool_key_attributes(request,True,None)
        options['ssl_context'] = self._native_context
        return host,options

    def get_connection_with_tls_context(self,*args,**kwargs):
        pool=super().get_connection_with_tls_context(*args,**kwargs)
        self._check_actual_pool(pool)
        return pool

    def _check_actual_pool(self,pool):
        if (type(pool) is not _PinnedHTTPSConnectionPool
                or pool.ConnectionCls is not _PinnedHTTPSConnection
                or pool.conn_kw.get('ssl_context') is not self._native_context
                or pool.cert_reqs not in (ssl.CERT_REQUIRED,'CERT_REQUIRED')
                or any(getattr(pool,key,None) is not None for key in ('ca_certs',
                    'ca_cert_dir','ca_cert_data','assert_hostname','assert_fingerprint',
                    'cert_file','key_file'))):
            raise NativeTLSPolicyError('selected native TLS pool trust was replaced')

    def cert_verify(self,conn,url,verify,cert):
        _verify_arguments(verify,cert)
        self._check_actual_pool(conn)
        # Do not call Requests' additive DEFAULT_CA_BUNDLE_PATH loader.
        conn.cert_reqs = 'CERT_REQUIRED'
        conn.ca_certs = conn.ca_cert_dir = conn.ca_cert_data = None
        conn.ssl_context = self._native_context

    def send(self,request,*args,**kwargs):
        if urlsplit(request.url).scheme != 'https':
            raise NativeTLSPolicyError('native exchange transport requires HTTPS')
        _verify_arguments(kwargs.get('verify',True),kwargs.get('cert'))
        validate_context(self._native_context)
        dispatch = _ENTRY_ORDER_DISPATCH.get()
        if dispatch is not None and dispatch.request is request:
            if dispatch.adapter is not self:
                raise NativeTLSPolicyError('bound entry order TLS adapter changed')
            if dispatch.adapter_active:
                raise NativeTLSPolicyError('nested bound entry order adapter dispatch')
            dispatch.require_time()
            dispatch.adapter_active = True
            read = _PUBLIC_READ_DEADLINE.get()
            if read is not None:
                prior_read_active = read.active
                read.active = read.adapter is self and read.request is request
            try:
                response = super().send(request,*args,**kwargs)
            except BaseException as error:
                # Only our first-write veto proves this lower path never wrote.
                if error is not dispatch.not_submitted:
                    dispatch.attempted = True
                raise
            else:
                dispatch.attempted = True
                return response
            finally:
                dispatch.adapter_active = False
                if read is not None:
                    read.active = prior_read_active
        if dispatch is not None and dispatch.adapter_active:
            dispatch.adapter_active = False
            try:
                return super().send(request,*args,**kwargs)
            finally:
                dispatch.adapter_active = True
        read = _PUBLIC_READ_DEADLINE.get()
        if read is None:
            return super().send(request,*args,**kwargs)
        previous = read.active
        read.active = read.adapter is self and read.request is request
        try:
            return super().send(request,*args,**kwargs)
        finally:
            read.active = previous


class _PinnedSession(requests.Session):
    _mexc_contract = False

    @contextmanager
    def _mexc_send_capacity(self, request, kwargs):
        if not self._mexc_contract:
            yield
            return
        path = urlsplit(request.url).path
        if request.method == 'POST' and path == '/api/v1/private/order/create':
            route = 'order'
        elif request.method == 'GET' and path == '/api/v1/private/position/position_mode':
            route = 'position_mode'
        else:
            yield
            return

        from core.database import complete_mexc_contract_send_slot, reserve_mexc_contract_send_slot

        deadline = time.monotonic() + .25
        dispatch = _ENTRY_ORDER_DISPATCH.get()
        read = _PUBLIC_READ_DEADLINE.get()
        request_deadline = None
        if dispatch is not None and dispatch.request is request:
            request_deadline = dispatch.deadline
        elif read is not None and read.request is request:
            request_deadline = read.deadline
        if request_deadline is not None:
            deadline = min(deadline, request_deadline)
        try:
            slot = reserve_mexc_contract_send_slot(route, deadline)
        except Exception as error:
            raise NativeTLSPolicyError('MEXC contract send capacity unavailable') from error
        if slot is None:
            raise NativeTLSPolicyError('MEXC contract send capacity exhausted')
        try:
            # A slot stays pending while this request can still write. Never
            # follow a redirect with the same signed request and reservation.
            kwargs['allow_redirects'] = False
            if dispatch is not None and dispatch.request is request:
                dispatch.require_time()
            elif read is not None and read.request is request and time.monotonic() >= read.deadline:
                raise TimeoutError('MEXC position mode deadline expired')
            if request_deadline is not None:
                remaining = request_deadline - time.monotonic()
                if remaining <= 0:
                    if dispatch is not None and dispatch.request is request:
                        dispatch.require_time()
                    raise TimeoutError('MEXC contract request deadline expired')
                timeout = kwargs.get('timeout')
                if type(timeout) in (int, float):
                    kwargs['timeout'] = min(timeout, remaining)
            yield
        finally:
            complete_mexc_contract_send_slot(slot, time.monotonic() + .25)

    def merge_environment_settings(self,url,proxies,stream,verify,cert):
        _verify_arguments(self.verify,self.cert)
        _verify_environment(self)
        if verify is not None and verify is not True or cert is not None:
            raise NativeTLSPolicyError('custom TLS verification requires migration')
        # Preserve Requests' HTTP(S)_PROXY/ALL_PROXY/NO_PROXY precedence.
        # Certificate environment variables never enter the trust contract.
        if self.trust_env:
            no_proxy = proxies.get('no_proxy') if proxies is not None else None
            for key,value in get_environ_proxies(url,no_proxy=no_proxy).items():
                proxies.setdefault(key,value)
        return dict(proxies=merge_setting(proxies,self.proxies),
            stream=merge_setting(stream,self.stream),verify=True,cert=None)

    def send(self,request,**kwargs):
        if _RESEARCH_PROFILE is not None:
            from research_serving import require_lab_request
            require_lab_request(request.url, request.method)
        _verify_arguments(self.verify,self.cert)
        _verify_environment(self)
        _verify_arguments(kwargs.get('verify',True),kwargs.get('cert'))
        adapter = self.get_adapter(request.url)
        if type(adapter) is not _PinnedAdapter:
            raise NativeTLSPolicyError('native TLS adapter was replaced')
        dispatch = _ENTRY_ORDER_DISPATCH.get()
        if (dispatch is None or dispatch.session is not self
                or request.method not in ('POST', 'PUT', 'PATCH', 'DELETE')):
            dispatch = None
        else:
            if adapter is not dispatch.adapter:
                raise NativeTLSPolicyError('bound entry order TLS adapter changed')
            if dispatch.adapter_active:
                raise NativeTLSPolicyError('nested bound entry order session dispatch')
            previous = dispatch.request
            dispatch.request = request
        read = _PUBLIC_READ_DEADLINE.get()
        if read is not None:
            prior_read = read.request
            read.request = request if read.session is self and request.method == read.method else None
        try:
            with self._mexc_send_capacity(request, kwargs):
                return super().send(request,**kwargs)
        finally:
            if dispatch is not None:
                dispatch.request = previous
            if read is not None:
                read.request = prior_read


class _BlockedSession:
    def __init__(self):
        self.cookies = requests.cookies.RequestsCookieJar()
    def request(self,*args,**kwargs):
        raise NativeTLSPolicyError('native TLS setup failed; transport is unavailable')
    def close(self):
        pass


def block_native_tls(exchange):
    old = getattr(exchange,'session',None)
    exchange.session = _BlockedSession()
    exchange._ssl_patch_applied = False
    exchange._native_tls_profile = None
    if old is not None:
        try:old.close()
        except Exception:pass


def _validate_existing_session(session):
    _verify_arguments(session.verify,session.cert)
    _verify_environment(session)
    if set(session.adapters) != {'http://','https://'}:
        raise NativeTLSPolicyError('custom adapter routing requires migration')
    for adapter in session.adapters.values():
        if type(adapter) is _PinnedAdapter:
            adapter._check_pool(adapter.poolmanager)
            for manager in adapter.proxy_manager.values():
                adapter._check_pool(manager)
        elif type(adapter) is HTTPAdapter:
            managers = [adapter.poolmanager,*adapter.proxy_manager.values()]
            for manager in managers:
                fields = manager.connection_pool_kw
                if any(fields.get(key) is not None for key in ('ssl_context','ca_certs',
                        'ca_cert_dir','ca_cert_data','assert_hostname','assert_fingerprint',
                        'cert_file','key_file')):
                    raise NativeTLSPolicyError('existing custom trust requires migration')
                proxy = getattr(manager,'proxy_config',None)
                if proxy is not None and proxy.ssl_context is not None:
                    raise NativeTLSPolicyError('existing custom proxy trust requires migration')
        else:
            raise NativeTLSPolicyError('custom HTTP adapters require migration')


def install_native_tls(exchange,context):
    old = getattr(exchange,'session',None)
    new = None
    try:
        validate_context(context)
        if getattr(exchange,'verify',True) is not True or getattr(exchange,'validateServerSsl',True) is not True:
            raise NativeTLSPolicyError('exchange TLS verification requires migration')
        if old is not None and type(old) not in (requests.Session,_PinnedSession):
            raise NativeTLSPolicyError('only native synchronous Requests sessions are supported')
        if old is not None:
            _validate_existing_session(old)
        new = _PinnedSession()
        new._mexc_contract = getattr(exchange, 'id', None) == 'mexc'
        if old is not None:
            for name in ('headers','proxies','params'):
                setattr(new,name,getattr(old,name).copy())
            new.auth,new.stream,new.trust_env = old.auth,old.stream,old.trust_env
            new.hooks = {key:list(value) for key,value in old.hooks.items()}
            requests.cookies.merge_cookies(new.cookies,old.cookies)
        _verify_environment(new)
        adapter = _PinnedAdapter(context)
        new.mount('https://',adapter);new.mount('http://',adapter)
        if old is not None:old.close()
        exchange.session = new
        exchange._ssl_patch_applied = True
        exchange._native_tls_profile = context_profile(context)
        return exchange
    except Exception:
        if new is not None:
            try:new.close()
            except Exception:pass
        block_native_tls(exchange)
        raise NativeTLSPolicyError('native TLS setup failed; migration or repair required') from None
