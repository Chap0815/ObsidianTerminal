"""Pinned synchronous Requests/CCXT trust, independent of native engine updates.

This policy changes neither system roots nor global SSL/environment settings.
It does not claim that CPython/OpenSSL has acquired later native security fixes.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import importlib.metadata
import os
from pathlib import Path
import ssl
from urllib.parse import urlsplit

import certifi
import requests
from requests.adapters import HTTPAdapter
from requests.sessions import merge_setting
from requests.utils import get_environ_proxies
from urllib3.connection import HTTPSConnection
from urllib3.connectionpool import HTTPSConnectionPool

CERTIFI_VERSION = '2026.10.19'
CERTIFI_BUNDLE_SHA256 = '50f79f98dac192b20dbf73f35c56f0b0c557ab267ff5199d1117cc1180b70785'
_PROFILE_CACHE = None
_RESEARCH_PROFILE = None
_RESEARCH_BINDING = None


class NativeTLSPolicyError(RuntimeError):
    """The pinned trust contract is unavailable; no default-trust fallback."""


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
        return super().request(*args,**kwargs)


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
        return super().send(request,*args,**kwargs)


class _PinnedSession(requests.Session):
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
        return super().send(request,**kwargs)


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
