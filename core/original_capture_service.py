"""Bot-owned native persistence capture, independent of trading readiness.

This starts a bounded observer. It does not implement the complete private I/O
tape, authenticate an account, or qualify a strategy for live promotion.
"""
from __future__ import annotations

from pathlib import Path
import re
import threading

from core.original_receipt_store import ReceiptWriter
from trading.original_persistence_receipts import ReceiptQueue, runtime_clock_sample
from trading.original_runtime_capture import RuntimeCapture

_VENUE = re.compile(r'[a-z][a-z0-9_]{0,31}\Z')
_COUNTERS = ('started', 'finished', 'native_errors', 'capture_failures',
             'prepared', 'enqueued', 'delivery_failures')
_PORT_COUNTERS = ('port_started', 'port_finished', 'port_native_errors',
                  'port_capture_failures', 'port_enqueued', 'port_delivery_failures')
_WRITER_COUNTERS = ('accepted', 'stored', 'queued', 'queued_bytes', 'dropped', 'failures')
# Hold a complete default thirty-symbol fetch burst, including retries, while
# the writer drains. ReceiptQueue's separate 32 MiB byte bound is unchanged.
_CAPTURE_QUEUE_ITEMS = 1024


def _status(phase, *, reason='', enabled=True):
    return {'component': 'original_capture', 'enabled': enabled, 'state': phase,
            'reason': reason, 'coverage': 'native_persistence_entry_fetch_close_and_recovery_helper_ports_only',
            'startup_recovery_covered': False, 'full_private_io_coverage_verified': False,
            'original_first_ack_verified': False, 'source_authority_verified': False,
            'account_truth_verified': False, 'promotion_eligible': False}


def _count(value):
    return value if type(value) is int and 0 <= value <= 2**63 - 1 else None


class OriginalCaptureService:
    """Own every handle before launch; construction acquires no runtime files."""
    def __init__(self, owner, root, *, backend_factory=None, clock=runtime_clock_sample):
        (_native_type, _native_len, _native_any, _native_zip, _native_error,
         _native_getattr, _native_str, _native_bool, _native_entries,
         _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
        for _native_name, _native_value in _native_entries:
            if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                    or _native_builtin_namespace.get(_native_name) is not _native_value):
                raise _native_error('actual credential caller scalar dispatch changed')
        _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
        if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
                or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
                or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
                or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
                or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
            raise _native_error('owned credential lifecycle gateway changed')
        _credential_functions = _gateway()
        bot = _native_getattr(owner, 'BOT_NAME', None)
        if _native_type(bot) is not _native_str or bot != 'FUTREND':
            raise _native_error('native capture currently supports FUTREND only')
        venue = _native_getattr(_native_getattr(owner, 'ex', None), 'id', None)
        simulation = _native_getattr(owner, 'simulation', None)
        if _native_type(venue) is not _native_str or not _VENUE.fullmatch(venue) or _native_type(simulation) is not _native_bool:
            raise _native_error('native capture needs an explicit actual owner scope')
        self.owner = owner
        self.scope = {'bot': 'FUTREND', 'mode': 'SIM' if simulation else 'LIVE',
                      'venue': venue, 'market_type': 'swap', 'account_scope': None}
        self._credential_exchange = None
        if simulation is False:
            (_native_type, _native_len, _native_any, _native_zip, _native_error,
             _native_getattr, _native_str, _native_bool, _native_entries,
             _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
            for _native_name, _native_value in _native_entries:
                if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                        or _native_builtin_namespace.get(_native_name) is not _native_value):
                    raise _native_error('actual credential caller scalar dispatch changed')
            _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
            if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
                    or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
                    or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
                    or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
                    or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
                raise _native_error('owned credential lifecycle gateway changed')
            _credential_functions = _gateway()
            credential_capture_scope = _credential_functions['credential_capture_scope']
            self._credential_exchange = owner.ex
            self.scope = credential_capture_scope(owner)
            if (self.scope['bot'], self.scope['mode'], self.scope['venue']) != ('FUTREND', 'LIVE', venue):
                raise _native_error('native capture scope changed during construction')
        self.queue = ReceiptQueue(max_items=_CAPTURE_QUEUE_ITEMS)
        self.capture = RuntimeCapture(owner, scope=self.scope, symbols=None,
            roster_mode='actual_operands', private_ports=True, entry_ports=True, retry_ports=True,
            fetch_ports=True, close_ports=True, recovery_ports=True,
            receipt_queue=self.queue, clock=clock)
        batch_segments = backend_factory is None and simulation and venue == 'mexc'
        if backend_factory is None:
            from core.original_receipt_segments import SegmentedReceiptBackend
            backend_factory = SegmentedReceiptBackend
        directory = Path(root) / 'FUTREND' / self.scope['mode'] / venue
        if 'scope_version' in self.scope:
            directory = directory / 'credential-v2' / self.scope['account_scope']
        self.backend = backend_factory(directory, scope=self.scope, clock=clock)
        self.writer = ReceiptWriter(self.queue, backend=self.backend, clock=clock, autostart=False,
            _batch_segments=batch_segments)
        self._lock = threading.Lock()
        self._start_requested = self._stop_requested = False
        self._loss = False
        self._record_loss = False

    def enable_entry_owner_capture(self, *, connection, journal_capability,
            owner_journal_capability, fixture_root, receipt_connection_factory, deadline):
        """Explicit isolated native owner recording; no account or setting grant."""
        if self._start_requested or self._stop_requested or self.scope['mode'] != 'LIVE':
            raise ValueError('idle unstarted original LIVE service required')
        if vars(self.capture).get('_entry_owner_recorder') is not None:
            raise ValueError('entry owner recorder already configured')
        from trading.original_futrend_owner_capture import FutrendOwnerRecorder
        from trading.native_training_qualification import _origin
        constructor,binding=_origin('trading.original_futrend_owner_capture','FutrendOwnerRecorder.__init__')
        constructor_code=constructor.__code__;constructor_globals=constructor.__globals__
        if (type(FutrendOwnerRecorder) is not type or vars(FutrendOwnerRecorder).get('__init__') is not constructor
                or constructor.__globals__ is not constructor_globals or constructor.__code__ is not constructor_code
                or constructor.__defaults__ is not None or constructor.__kwdefaults__ is not None
                or constructor.__closure__ is not None):
            raise ValueError('original owner constructor required')
        recorder=FutrendOwnerRecorder(self,connection=connection,journal_capability=journal_capability,
            owner_journal_capability=owner_journal_capability,fixture_root=fixture_root,
            receipt_connection_factory=receipt_connection_factory,deadline=deadline)
        # Explicit owner opt-in also loads the closed FUTREND admin hook.
        from trading import original_futrend_admin_capture as _futrend_admin_capture
        from trading import original_futrend_entry_fetch_capture as _futrend_entry_fetch_capture
        self.capture._entry_owner_recorder=recorder
        return recorder
    def start(self):
        if 'scope_version' in self.scope:
            (_native_type, _native_len, _native_any, _native_zip, _native_error,
             _native_getattr, _native_str, _native_bool, _native_entries,
             _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
            for _native_name, _native_value in _native_entries:
                if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                        or _native_builtin_namespace.get(_native_name) is not _native_value):
                    raise _native_error('actual credential caller scalar dispatch changed')
            _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
            if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
                    or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
                    or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
                    or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
                    or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
                raise _native_error('owned credential lifecycle gateway changed')
            _credential_functions = _gateway()
            require_credential_capture_binding = _credential_functions['require_credential_capture_binding']
            require_credential_capture_binding(self.owner, self.scope, self._credential_exchange)
        with self._lock:
            if self._stop_requested:
                return False
            if not self._start_requested:
                existing = getattr(self.owner, '_original_runtime_capture', None)
                if existing is not None and existing is not self.capture:
                    self._loss = True
                    return False
                self._start_requested = True
                self.owner._original_runtime_capture = self.capture
        # No lock spans the launch: the owner and writer remain reachable even
        # if a launcher publishes a thread and then raises KeyboardInterrupt.
        result = self.writer.start()
        if 'scope_version' in self.scope:
            require_credential_capture_binding(self.owner, self.scope, self._credential_exchange)
        return result

    def shutdown_resources(self, *, timeout=0.):
        with self._lock:
            self._stop_requested = True
        # Keep capture attached: an unexpected late producer must be visible
        # as loss, rather than silently borrowing another context or vanishing.
        own=vars(self.capture).get('_entry_owner_recorder')
        if own is not None:
            import time,sys
            started=time.monotonic()
            owner_recorder=own
            bridge,bridge_code,bridge_globals=vars(owner_recorder)['_entry_owner_bridge']
            if (bridge.__code__ is not bridge_code or bridge.__globals__ is not bridge_globals
                    or sys.modules.get('trading.original_futrend_owner_capture') is None
                        or vars(sys.modules['trading.original_futrend_owner_capture']) is not bridge_globals
                        or bridge_globals.get('_bridge_call') is not bridge
                    or bridge_globals.get('FutrendOwnerRecorder') is not type(owner_recorder)
                    or bridge.__defaults__ is not None or bridge.__kwdefaults__ is not None
                    or bridge.__closure__ is not None):raise ValueError('held owner bridge changed')
            if not bridge(own,'shutdown',timeout):return False
            return self.writer.shutdown_resources(timeout=max(0.,timeout-(time.monotonic()-started)))
        return self.writer.shutdown_resources(timeout=timeout)

    def health(self):
        writer = self.writer.health()
        capture = self.capture.health()
        backend = self.backend.health()
        backend_counts = {name: _count(backend.get(name)) for name in
                          ('segments', 'bytes', 'rotations', 'pruned')} if type(backend) is dict else {}
        counters = {name: _count(writer.get(name)) for name in _WRITER_COUNTERS}
        calls = {name: _count(capture.get(name)) for name in _COUNTERS}
        ports = {name: _count(capture.get(name)) for name in _PORT_COUNTERS}
        valid = (all(value is not None for value in (*counters.values(), *calls.values()))
                 and all(value is not None for value in ports.values())
                 and all(type(writer.get(key)) is bool for key in
                         ('worker_alive', 'ready', 'resources_closed', 'start_attempted'))
                 and counters['stored'] <= counters['accepted']
                 and len(backend_counts) == 4
                 and all(value is not None for value in backend_counts.values())
                 and type(backend.get('pendingRecovery')) is bool
                 and backend.get('quota_state') in {'not_initialized', 'ok', 'exhausted', 'close_unconfirmed'})
        if not valid:
            with self._lock:
                self._loss = True
            return _status('unknown', reason='capture_health_invalid')
        with self._lock:
            self._loss = bool(self._loss or counters['failures'])
            self._record_loss = bool(self._record_loss or calls['capture_failures']
                or calls['delivery_failures'] or ports['port_capture_failures']
                or ports['port_delivery_failures'] or counters['dropped'])
            fatal_loss, record_loss = self._loss, self._record_loss
            loss = fatal_loss or record_loss
            stopping, started = self._stop_requested, self._start_requested
        alive, ready, closed = (writer[key] for key in ('worker_alive', 'ready', 'resources_closed'))
        phase = ('stopped' if closed else 'stopping' if stopping else
                 'failed' if fatal_loss or (started and not alive) else
                 'degraded' if record_loss or backend['pendingRecovery'] or backend['quota_state'] in {
                     'exhausted', 'close_unconfirmed'} else
                 'running' if ready else 'starting')
        return {**_status(phase, reason='capture_loss' if loss else ''),
                'loss_observed': loss, 'worker_alive': alive, 'store_ready': ready,
                'record_loss_observed': record_loss,
                'stored_records_require_per_invocation_validation': True,
                'resources_closed': closed, **counters, 'calls': calls,
                'private_ports': {'enabled': capture.get('private_port_observation_enabled') is True,
                                  'entry_enabled': capture.get('entry_port_observation_enabled') is True,
                                  'retry_enabled': capture.get('retry_port_observation_enabled') is True,
                                  'fetch_enabled': capture.get('fetch_port_observation_enabled') is True,
                                  'close_enabled': capture.get('close_port_observation_enabled') is True,
                                  **ports},
                'pending_unconfirmed': counters['accepted'] - counters['stored'],
                'storage': {**backend_counts, 'pending_recovery': backend['pendingRecovery'],
                            'quota_state': backend['quota_state'],
                            'age_retention_paused': backend.get('age_retention') == 'paused_unknown_clock'},
                'observed_stored_records_are_not_qualified_labels': True}


def start_original_capture(owner, *, root=None, backend_factory=None):
    """Start only the supported bot; ordinary observer failure cannot veto trading."""
    if getattr(owner, 'BOT_NAME', None) != 'FUTREND':
        return None
    existing = getattr(owner, '_original_capture_service', None)
    if type(existing) is OriginalCaptureService:
        if existing.owner is owner:
            return existing
        owner._original_capture_start_health = _status('failed', reason='capture_owner_mismatch')
        return None
    try:
        mode = owner.C('ORIGINAL_CAPTURE_MODE', 'enabled')
        if type(mode) is str and mode == 'disabled':
            owner._original_capture_start_health = _status('disabled', enabled=False)
            return None
        if type(mode) is not str or mode != 'enabled':
            raise ValueError('invalid native capture mode')
        if existing is not None:
            raise ValueError('native capture already has a different owner')
        if root is None:
            from core.paths import DATA_DIR
            root = DATA_DIR / 'original_receipts'
        service = OriginalCaptureService(owner, root, backend_factory=backend_factory)
        owner._original_capture_service = service
        service.start()
        return service
    except Exception:
        owner._original_capture_start_health = _status('failed', reason='capture_start_failed')
        service = getattr(owner, '_original_capture_service', None)
        return service if type(service) is OriginalCaptureService else None


def original_capture_health(owner):
    """Bounded cached observer metadata; never a trading/readiness predicate."""
    if getattr(owner, 'BOT_NAME', None) != 'FUTREND':
        return {}
    service = getattr(owner, '_original_capture_service', None)
    if type(service) is OriginalCaptureService:
        if service.owner is not owner:
            return _status('failed', reason='capture_owner_mismatch')
        try:
            return service.health()
        except Exception:
            return _status('unknown', reason='capture_health_unavailable')
    health = getattr(owner, '_original_capture_start_health', None)
    if type(health) is dict and health.get('component') == 'original_capture':
        phase = health.get('state')
        if type(phase) is str and phase in {'disabled', 'failed'}:
            return _status(phase, reason='capture_start_failed' if phase == 'failed' else '',
                           enabled=phase != 'disabled')
    return _status('unknown', reason='capture_not_started')


def capture_shutdown_status_writer(owner, status_writer):
    """Preserve final capture loss/closure evidence in the existing heartbeat."""
    if getattr(owner, 'BOT_NAME', None) != 'FUTREND':
        return status_writer
    def publish(*args, **kwargs):
        kwargs['extra'] = {**dict(kwargs.get('extra') or {}),
                           'original_capture_health': original_capture_health(owner)}
        return status_writer(*args, **kwargs)
    return publish




# Original source-born credential lifecycle. No lazy/reentrant fallback and no
# per-event source reads. Private birth references have the existing Cap/Recorder
# trust boundary; this is not an all-private-state hostile-Python sandbox.
import sys as _credential_sys
from types import FunctionType as _CredentialFunctionType, CodeType as _CredentialCodeType, ModuleType as _CredentialModuleType
from trading.native_training_qualification import _origin as _credential_origin
import builtins as _credential_builtins
_credential_native_entries = (
    ('type',_credential_builtins.type),('len',_credential_builtins.len),
    ('any',_credential_builtins.any),('zip',_credential_builtins.zip),
    ('ValueError',_credential_builtins.ValueError),('getattr',_credential_builtins.getattr),
    ('str',_credential_builtins.str),('bool',_credential_builtins.bool),
    ('vars',_credential_builtins.vars),('tuple',_credential_builtins.tuple),
    ('globals',_credential_builtins.globals),('dict',_credential_builtins.dict),
    ('set',_credential_builtins.set),('object',_credential_builtins.object),
    ('callable',_credential_builtins.callable))
_CREDENTIAL_CALLER_NATIVE = (_credential_builtins.type,_credential_builtins.len,
    _credential_builtins.any,_credential_builtins.zip,_credential_builtins.ValueError,
    _credential_builtins.getattr,_credential_builtins.str,_credential_builtins.bool,
    _credential_native_entries,_credential_builtins.globals(),_credential_builtins.__dict__,
    _CredentialFunctionType)
(_native_type,_native_len,_native_any,_native_zip,_native_error,
 _native_getattr,_native_str,_native_bool,_native_entries,
 _native_caller_namespace,_native_builtin_namespace,_native_function_type) = _CREDENTIAL_CALLER_NATIVE
for _native_name,_native_value in _native_entries:
    if (_native_caller_namespace.get(_native_name,_native_value) is not _native_value
            or _native_builtin_namespace.get(_native_name) is not _native_value):
        raise _native_error('actual credential caller scalar dispatch changed at lifecycle birth')
_credential_source_module = _credential_sys.modules['trading.original_persistence_receipts']
if _native_type(_credential_source_module) is not _CredentialModuleType:
    raise _native_error('original credential lifecycle module type required')
_credential_factory_candidate = _credential_builtins.vars(_credential_source_module).get('_create_credential_scope_lifecycle')
if (_native_type(_credential_source_module.__name__) is not str
        or _credential_source_module.__name__ != 'trading.original_persistence_receipts'
        or _native_type(_credential_source_module.__file__) is not str
        or _native_type(_credential_factory_candidate) is not _CredentialFunctionType
        or _native_type(_credential_factory_candidate.__module__) is not str
        or _native_type(_credential_factory_candidate.__qualname__) is not str
        or _credential_factory_candidate.__module__ != 'trading.original_persistence_receipts'
        or _credential_factory_candidate.__qualname__ != '_create_credential_scope_lifecycle'
        or _credential_factory_candidate.__defaults__ is not None
        or _credential_factory_candidate.__kwdefaults__ is not None
        or _credential_factory_candidate.__closure__ is not None):
    raise _native_error('original credential lifecycle factory metadata required')
_credential_factory, _credential_factory_source = _credential_origin(
    'trading.original_persistence_receipts', '_create_credential_scope_lifecycle')
if _credential_factory is not _credential_factory_candidate:
    raise _native_error('original credential lifecycle factory alias changed')
_credential_factory_code = _credential_factory.__code__
_credential_factory_globals = _credential_factory.__globals__
_credential_generated_codes = _credential_builtins.tuple(code for code in _credential_factory_code.co_consts
    if _native_type(code) is _CredentialCodeType and code.co_name == 'gateway')
if _native_len(_credential_generated_codes) != 1:
    raise _native_error('original credential lifecycle gateway code required')
_credential_gateway = _credential_factory()
_credential_factory_post, _credential_factory_post_source = _credential_origin(
    'trading.original_persistence_receipts', '_create_credential_scope_lifecycle')
if (_credential_factory_post is not _credential_factory
        or _credential_factory.__code__ is not _credential_factory_code
        or _credential_factory.__globals__ is not _credential_factory_globals
        or _credential_factory.__defaults__ is not None or _credential_factory.__kwdefaults__ is not None
        or _credential_factory.__closure__ is not None
        or _credential_factory_post_source.sha256 != _credential_factory_source.sha256
        or _native_type(_credential_gateway) is not _CredentialFunctionType
        or _credential_gateway.__code__ is not _credential_generated_codes[0]
        or _credential_gateway.__globals__ is not _credential_factory_globals
        or _credential_gateway.__defaults__ is not None or _credential_gateway.__kwdefaults__ is not None
        or _credential_gateway.__closure__ is None):
    raise _native_error('original credential lifecycle factory/gateway changed')
_CREDENTIAL_SOURCE_LIFECYCLE = (_credential_gateway, _credential_gateway.__code__,
    _credential_gateway.__globals__, _credential_builtins.tuple(cell.cell_contents for cell in _credential_gateway.__closure__))
