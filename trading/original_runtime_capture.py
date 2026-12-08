"""Opt-in binding of actual FUTREND invocations to native persistence requests.

This captures the original filesystem-write / inserted-trade commit boundary.
It is not the complete private-I/O replay collector, a globals snapshot, or an
authenticated source/account assertion. No host, exchange or state is proxied.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re
import threading
from uuid import uuid4

from trading.original_persistence_receipts import (
    MAX_FACT_BYTES, OperationContext, ReceiptQueue, _RUNTIME, _PROCESS_ID, canonical, digest,
    runtime_clock_sample,
)

_MONITOR_KINDS = {'private_monitor_killswitch', 'private_monitor_funding'}
_KINDS = _MONITOR_KINDS | {'private_monitor_row', 'private_startup_reconciliation', 'private_scan', 'private_entry', 'private_safety', 'private_close',
          'private_partial_tp', 'private_partial_recovery', 'private_fetch_closes', 'private_exit_recovery', 'private_physical_offline', 'private_cash_maintenance', 'private_closed_cash_maintenance', 'private_open_funding_maintenance'}
_SYMBOL = re.compile(r'[A-Z0-9]{1,24}/USDT:USDT\Z')
_COVERAGE = 'invocation_caller_and_persistence_hook_only'
# A native-base mapping entry requires at least six canonical bytes. The
# existing 2 MiB fact/record limit also bounds actual serialized roster bytes.
_MAX_OPERAND_SYMBOLS = MAX_FACT_BYTES // 6
_NATIVE_TRADE_SYMBOL = re.compile(r'([A-Z0-9]{1,24})(?:/USDT(?::USDT)?)?\Z')
_ADAPTIVE_INVOCATION = 'native_persistence_invocation_v2'



_HEX_NATIVE = (type, str, int, len, all)


def _hex(value, length):
    native_type, native_str, native_int, native_len, native_all = _HEX_NATIVE
    if (type is native_type and str is native_str and native_type(value) is native_str
            and native_type(length) is native_int and len is native_len):
        if len(value) != length:
            return False
        if all is native_all:
            return not value.strip('0123456789abcdef')
        return all(char in '0123456789abcdef' for char in value)
    return (type(value) is str and len(value) == length
            and all(char in '0123456789abcdef' for char in value))


def _symbols(value):
    if (type(value) is not list or not 0 < len(value) <= 32
            or any(type(item) is not str or not _SYMBOL.fullmatch(item) for item in value)
            or len(set(value)) != len(value)):
        raise ValueError('invalid native invocation symbol scope')
    return value


def _operand_symbols(value):
    if (type(value) is not list or len(value) > _MAX_OPERAND_SYMBOLS
            or any(type(item) is not str or not _SYMBOL.fullmatch(item) for item in value)
            or value != sorted(set(value))):
        raise ValueError('invalid native operand symbol roster')
    canonical(value)
    return value


def _caller_symbols(kind, facts):
    if kind in _MONITOR_KINDS:
        return sorted(base + '/USDT:USDT' for base in facts['trades'])
    return [] if kind in ('private_scan', 'private_startup_reconciliation') else _symbols([facts.get('symbol')])


def _leaf_roster(service, args):
    if type(args) is not list or len(args) != (3 if service == 'database.read_existing_trade' else 2):
        raise ValueError('invalid native persistence operands')
    if service == 'state._persist_snapshot':
        snapshot = args[1]
        if type(snapshot) is not dict or len(snapshot) > _MAX_OPERAND_SYMBOLS:
            raise ValueError('invalid native snapshot roster')
        symbols = []
        for base in snapshot:
            if type(base) is not str or not _SYMBOL.fullmatch(base + '/USDT:USDT'):
                raise ValueError('invalid native state symbol')
            symbols.append(base + '/USDT:USDT')
    elif service in ('database.commit_inserted_trade', 'database.read_existing_trade',
            'database.commit_inserted_cash_event', 'database.read_existing_cash_event'):
        trade = args[1]
        symbol = trade.get('symbol') if type(trade) is dict else None
        match = _NATIVE_TRADE_SYMBOL.fullmatch(symbol) if type(symbol) is str else None
        if match is None:
            raise ValueError('invalid native accounting symbol')
        symbols = [match.group(1) + '/USDT:USDT']
    else:
        raise ValueError('unsupported native roster operation')
    symbols = _operand_symbols(sorted(symbols))
    return {'basis': 'actual_native_persistence_arguments_v1',
            'symbols': symbols, 'symbols_sha256': digest(symbols)}


def _adaptive(invocation):
    return json.loads(invocation.payload).get('binding_kind') == _ADAPTIVE_INVOCATION


def _facts(kind, value, symbols, *, close_graph=False, recovery_graph=False, physical_graph=False):
    if kind in _MONITOR_KINDS:
        from trading.original_service_port_contract import validate_monitor_facts
        validate_monitor_facts(kind, value)
        if symbols != sorted(base + '/USDT:USDT' for base in value['trades']):
            raise ValueError('monitor portfolio roster differs')
        return
    partial = {'curr', 'move_pct', 'pnl_pct_margin', 'entry', 'liq_price', 'margin', 'lev', 'pos_type'}
    expected = {'private_startup_reconciliation': {'telemetry_phase'}, 'private_scan': set(), 'private_fetch_closes': {'symbol', 'need'},
        'private_entry': {'symbol', 'size_mult', 'entry_meta'},
        'private_monitor_row': {'symbol', 'row'}, 'private_safety': {'symbol', 'row'}, 'private_exit_recovery': {'symbol', 'row'}, 'private_close': {'symbol', 'row', 'reason'},
        'private_physical_offline': {'symbol', 'row'},
        'private_cash_maintenance': {'symbol', 'row'},
        'private_open_funding_maintenance': {'symbol', 'row'},
        'private_closed_cash_maintenance': {'symbol', 'anchor'},
        'private_partial_recovery': {'symbol', 'row', 'curr'},
        'private_partial_tp': {'symbol', 'row', *partial}}
    if type(kind) is not str or kind not in expected or type(value) is not dict or set(value) != expected[kind]:
        raise ValueError('invalid native caller facts')
    if kind == 'private_startup_reconciliation':
        if symbols != [] or value['telemetry_phase'] not in ('startup', 'reconcile'):
            raise ValueError('original startup phase or empty caller roster differs')
        return
    if kind == 'private_scan':
        return
    if value['symbol'] not in symbols:
        raise ValueError('native caller leaves its symbol scope')
    if kind=='private_closed_cash_maintenance':
        anchor=value['anchor']
        if (type(anchor) is not dict or type(anchor.get('anchor_id')) is not int or anchor['anchor_id']<=0
                or anchor.get('symbol')+'/USDT:USDT'!=value['symbol'] or anchor.get('position_type')!='LONG'
                or type(anchor.get('entry_id')) is not str or not anchor['entry_id']):
            raise ValueError('actual original ClosedAnchor caller facts required')
        return
    if kind == 'private_fetch_closes':
        if type(value['need']) is not int or not 1 <= value['need'] <= 10000:
            raise ValueError('invalid native fetch history size')
        return
    if kind == 'private_entry':
        if (type(value['size_mult']) not in (int, float) or value['size_mult'] < 0
                or (value['entry_meta'] is not None and type(value['entry_meta']) is not dict)):
            raise ValueError('invalid native entry arguments')
    else:
        sides = ('LONG', 'SHORT') if (kind in ('private_monitor_row','private_open_funding_maintenance') or kind == 'private_close' and close_graph is True or kind == 'private_exit_recovery' and recovery_graph is True or physical_graph is True and kind in ('private_partial_tp','private_partial_recovery','private_physical_offline')) else ('LONG',)
        if type(value['row']) is not dict or value['row'].get('position_type') not in sides:
            raise ValueError('native FUTREND exit requires its explicit LONG row')
        if kind == 'private_close' and (type(value['reason']) is not str or not 0 < len(value['reason']) <= 1024):
            raise ValueError('invalid native close reason')
        names = partial - {'pos_type'} if kind == 'private_partial_tp' else {'curr'} if kind == 'private_partial_recovery' else set()
        if any(type(value[name]) not in (int, float) for name in names):
            raise ValueError('invalid native partial operands')
        if kind == 'private_partial_tp' and value['pos_type'] not in sides:
            raise ValueError('invalid native partial side')


def _loaded_manifest(value):
    fields = {'schema_version', 'kind', 'binding_kind', 'callable_role', 'python', 'code_sha256',
        'defaults_sha256', 'kwdefaults_sha256', 'closure', 'global_dependencies_verified',
        'owner_state_verified', 'source_authority_verified', 'code_location_bound'}
    if (type(value) is not dict or set(value) != fields or type(value['schema_version']) is not int
            or value['schema_version'] != 1 or value['kind'] != 'loaded_python_function_v1'
            or value['binding_kind'] not in {'function', 'bound_method'} or value['closure'] != 'absent'
            or any(value[key] is not False for key in ('global_dependencies_verified',
                'owner_state_verified', 'source_authority_verified', 'code_location_bound'))
            or any(not _hex(value[key], 64) for key in ('code_sha256', 'defaults_sha256', 'kwdefaults_sha256'))):
        raise ValueError('invalid declared loaded callable manifest')
    role, python = value['callable_role'], value['python']
    if (type(role) is not dict or set(role) != {'module', 'qualname'}
            or any(type(item) is not str or not 0 < len(item) <= 512
                   or any(ord(char) < 32 or ord(char) == 127 for char in item) for item in role.values())
            or type(python) is not dict or set(python) != {
                'implementation', 'cache_tag', 'version', 'implementation_version'}
            or any(type(python[key]) is not str or not 0 < len(python[key]) <= 128
                   for key in ('implementation', 'cache_tag'))):
        raise ValueError('invalid declared loaded callable role or Python identity')
    for key in ('version', 'implementation_version'):
        version = python[key]
        if (type(version) is not list or len(version) != 5
                or any(type(version[index]) is not int or version[index] < 0 for index in (0, 1, 2, 4))
                or version[3] not in ('alpha', 'beta', 'candidate', 'final')):
            raise ValueError('invalid declared loaded Python version')
    return hashlib.sha256(json.dumps(value, ensure_ascii=True, sort_keys=True,
        separators=(',', ':'), allow_nan=False).encode('ascii')).hexdigest()


def _generation(row):
    if type(row) is not dict:
        return None
    value = row.get('entry_id')
    return value if type(value) is str and 0 < len(value) <= 256 else None


def _note(recorder, name):
    try:
        recorder._count(name)
    except Exception:
        # Observability failure must not skip or replace the native call.
        pass


class RuntimeCapture:
    """Explicit owner/scope and bounded sink; no automatic runtime path writes.

    Install only on its original owner as ``_original_runtime_capture``. The
    connection/ReceiptWriter lifecycle remains the supported caller's concern.
    Health counters describe this covered persistence path, never full capture.
    """
    def __init__(self, owner, *, scope, symbols=None, receipt_queue, clock=runtime_clock_sample,
                 roster_mode='fixed', private_ports=False, entry_ports=False, retry_ports=False,
                 fetch_ports=False, close_ports=False, recovery_ports=False):
        # Reuse strict, immutable scope validation; no account is inferred.
        validated = OperationContext(operation_id='validation', invocation_id='validation',
            request_sha256='0' * 64, source_policy_sha256='0' * 64, scope=scope,
            generation=None, sink=receipt_queue, clock=clock)
        if type(roster_mode) is not str or roster_mode not in {'fixed', 'actual_operands'}:
            raise ValueError('unsupported native capture roster mode')
        if type(private_ports) is not bool or (private_ports and roster_mode != 'actual_operands'):
            raise ValueError('native private ports need explicit adaptive capture')
        if type(entry_ports) is not bool or (entry_ports and not private_ports):
            raise ValueError('native entry ports need explicit private port capture')
        if type(retry_ports) is not bool or (retry_ports and not private_ports):
            raise ValueError('native retry ports need explicit private port capture')
        if type(fetch_ports) is not bool or (fetch_ports and not (private_ports and retry_ports)):
            raise ValueError('native fetch ports need explicit private and retry capture')
        if type(close_ports) is not bool or (close_ports and not (private_ports and retry_ports)):
            raise ValueError('native close ports need explicit private and retry capture')
        if type(recovery_ports) is not bool or (recovery_ports and not (private_ports and retry_ports and close_ports)):
            raise ValueError('native recovery ports need explicit private, retry and close capture')
        if roster_mode == 'actual_operands':
            if symbols is not None:
                raise ValueError('actual operands cannot borrow a fixed allowlist')
            values = []
        else:
            if type(symbols) not in (list, tuple, set, frozenset) or not 0 < len(symbols) <= 32:
                raise ValueError('runtime symbol scope needs a bounded native collection')
            values = _symbols(list(symbols))
        self.roster_mode = roster_mode
        self.private_ports = private_ports
        self.entry_ports = entry_ports
        self.retry_ports = retry_ports
        self.fetch_ports = fetch_ports
        self.close_ports = close_ports
        self.recovery_ports = recovery_ports
        self.owner, self.scope, self.symbols = owner, validated.scope, frozenset(values)
        self._credential_exchange = owner.ex if 'scope_version' in self.scope else None
        self.queue, self.clock, self.producer_id = receipt_queue, clock, uuid4().hex
        self._lock = threading.Lock()
        self._counts = dict(started=0, finished=0, monitor_started=0, monitor_finished=0, native_errors=0, capture_failures=0,
                            prepared=0, enqueued=0, delivery_failures=0,
                            port_started=0, port_finished=0, port_native_errors=0,
                            port_capture_failures=0, port_enqueued=0, port_delivery_failures=0)
        if not self._owner_matches():
            raise ValueError('runtime capture scope contradicts its actual owner')
        self._monitor_row_roles = None
        self._monitor_roles = None
        if private_ports and roster_mode == 'actual_operands' and self.scope['mode'] == 'LIVE':
            try:
                self._monitor_roles = _prepare_monitor_roles()
                self._monitor_row_roles = _prepare_monitor_row_roles(self._monitor_roles, self.owner)
            except Exception:
                # A missing observation profile cannot prevent startup or protection.
                # An actual attempted monitor observation records the loss.
                pass

    def _owner_matches(self):
        host = self.owner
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
            try:
                require_credential_capture_binding(host, self.scope, self._credential_exchange)
            except (ValueError, TypeError, AttributeError):
                return False
            exchange = _native_getattr(host, 'ex', None)
            venue = _native_getattr(exchange, 'id', None)
            bot = _native_getattr(host, 'BOT_NAME', None)
            mode = _native_getattr(host, 'simulation', None)
            state = _native_getattr(host, 'state', None)
            state_bot = _native_getattr(state, '_bot_name', None)
            state_futures = _native_getattr(state, '_is_futures', None)
            return (_native_type(venue) is _native_str and venue == self.scope['venue']
                and _native_type(bot) is _native_str and bot == 'FUTREND'
                and _native_type(mode) is _native_bool and mode is False
                and (state_bot is None or _native_type(state_bot) is _native_str and state_bot == 'FUTREND')
                and _native_type(state_futures) is _native_bool and state_futures is True)
        return (self.scope['bot'] == 'FUTREND' and self.scope['market_type'] == 'swap'
            and getattr(host, 'BOT_NAME', None) == 'FUTREND'
            and type(getattr(host, 'simulation', None)) is bool
            and host.simulation == (self.scope['mode'] == 'SIM')
            and getattr(getattr(host, 'ex', None), 'id', None) == self.scope['venue']
            and getattr(getattr(host, 'state', None), '_is_futures', None) is True
            and getattr(host.state, '_bot_name', None) in (
                (None, 'FUTREND', 'FUTREND (SIM)') if host.simulation else (None, 'FUTREND')))

    def _count(self, name):
        with self._lock:
            self._counts[name] += 1

    def health(self):
        with self._lock:
            return {**self._counts, 'receipt_queue': self.queue.health(),
                'coverage': _COVERAGE, 'full_private_io_coverage_verified': False,
                'private_port_observation_enabled': self.private_ports,
                'entry_port_observation_enabled': self.entry_ports,
                'retry_port_observation_enabled': self.retry_ports,
                'fetch_port_observation_enabled': self.fetch_ports,
                'close_port_observation_enabled': self.close_ports,
                'recovery_port_observation_enabled': self.recovery_ports,
                'source_authority_verified': False, 'account_truth_verified': False}

    def _begin(self, kind, facts, function):
        from trading.loaded_code_identity import freeze_function
        if kind not in _KINDS or not self._owner_matches():
            raise ValueError('runtime invocation leaves its configured owner scope')
        value = facts() if callable(facts) else facts
        raw = canonical(value)
        value = json.loads(raw)
        symbols = _caller_symbols(kind, value) if self.roster_mode == 'actual_operands' else self.symbols
        _facts(kind, value, symbols, close_graph=self.close_ports, recovery_graph=self.recovery_ports,
               physical_graph=self.close_ports and self.scope['mode'] == 'LIVE')
        caller = freeze_function(function)
        parent = _RUNTIME.get()
        if type(parent) is not _Invocation or parent.recorder is not self or not parent.current():
            parent = None
        identity = uuid4().hex
        payload = {'invocation_id': identity, 'parent_invocation_id': parent.identity if parent else None,
            'parent_invocation_sha256': parent.fingerprint if parent else None,
            'caller_kind': kind, 'caller_facts': value, 'caller_loaded_sha256': caller.sha256,
            'scope': dict(self.scope), 'symbols': sorted(self.symbols), 'capture_process_id': _PROCESS_ID,
            'binding_kind': 'native_persistence_invocation_v1'}
        if self.roster_mode == 'actual_operands':
            payload.update(binding_kind=_ADAPTIVE_INVOCATION, roster_mode='actual_operands',
                           symbols=list(symbols))
        invocation = _Invocation(self, identity, canonical(payload), caller, threading.get_ident())
        if kind=='private_startup_reconciliation':
            invocation.startup_payload=invocation.payload
        self._count('started')
        if kind in _MONITOR_KINDS:
            self._count('monitor_started')
        return invocation


@dataclass
class _Invocation:
    recorder: RuntimeCapture
    identity: str
    payload: bytes
    caller: object
    thread_id: int
    ordinal: int = 0
    port_ordinal: int = 0

    @property
    def fingerprint(self):
        return hashlib.sha256(self.payload).hexdigest()

    def current(self):
        original = (_RUNTIME.get() is self and threading.get_ident() == self.thread_id
                    and self.recorder._owner_matches())
        if not original:
            return False
        if hasattr(self, 'monitor_row_frame'):
            return self.monitor_row_frame.matches()
        if hasattr(self, 'monitor_caller_frame'):
            return self.monitor_caller_frame.matches()
        namespace=self.__dict__
        if 'startup_payload' in namespace or 'startup_caller_frame' in namespace:
            from trading.original_startup_capture import startup_invocation_current
            return self.payload is namespace.get('startup_payload') and startup_invocation_current(self)
        if json.loads(self.payload)['caller_kind']=='private_open_funding_maintenance':
            return _open_funding_invocation_frame_current(self)
        if json.loads(self.payload)['caller_kind']=='private_closed_cash_maintenance':
            return _closed_cash_invocation_frame_current(self)
        if json.loads(self.payload)['caller_kind'] == 'private_cash_maintenance':
            return _cash_invocation_frame_current(self)
        return True


def invoke_original(host, kind, facts, function, args, kwargs=None):
    """Invoke the same original target exactly once; facts are lazy/optional."""
    options = {} if kwargs is None else kwargs
    if kind == 'private_close':
        # Offline execution must opt in explicitly; merely importing the bot
        # neither starts a replay nor imports another observer or any SDK.
        import sys
        from types import ModuleType
        module = sys.modules.get('trading.original_close_capture')
        if type(module) is ModuleType:
            replay = module.__dict__.get('_replay_original_close')
            if replay is not None:
                handled, result = replay(host, function, args, options)
                if handled:
                    return result
    if kind in ('private_partial_tp', 'private_partial_recovery'):
        import sys
        from types import ModuleType
        module = sys.modules.get('tools.original_close_graph_replay')
        if type(module) is ModuleType:
            replay = module.__dict__.get('_invoke_physical_partial_replay')
            if replay is not None:
                handled, result = replay(host, function, args, options, sys._getframe(1), kind)
                if handled:
                    return result
    if kind == 'private_exit_recovery':
        import sys
        from types import ModuleType
        module = sys.modules.get('trading.original_recovery_capture')
        if type(module) is ModuleType:
            handled, result = module.__dict__['_replay_original_recovery'](host, function, args, options)
            if handled:
                return result
    try:
        recorder = getattr(host, '_original_runtime_capture', None)
    except Exception:
        recorder = None
    if type(recorder) is not RuntimeCapture or recorder.owner is not host:
        if _RUNTIME.get() is None:
            return function(*args, **options)
        # A different/unconfigured owner must not borrow an outer owner's
        # accounting invocation. There is no native database-owner identity.
        token = _RUNTIME.set(None)
        try:
            return function(*args, **options)
        finally:
            _RUNTIME.reset(token)
    if kind == 'private_fetch_closes' and not recorder.fetch_ports:
        return function(*args, **options)
    if kind == 'private_exit_recovery' and not recorder.recovery_ports:
        return function(*args, **options)
    invocation = None
    try:
        if kind == 'private_close' and 'protective_mark_deadline' in options:
            parent = _RUNTIME.get()
            row = getattr(parent, 'monitor_row_frame', None)
            if (type(parent) is not _Invocation or parent.recorder is not recorder
                    or type(row) is not _MonitorRowFrame or row.host is not host
                    or type(args) is not tuple or len(args) != 5 or args[0] is not host
                    or args[2] != row.args[1] or args[3] is not row.args[2]
                    or not parent.current()):
                raise ValueError('deadline-bound close requires its actual monitor row invocation')
            from trading.original_service_port_capture import current_port
            port = current_port(parent)
            if port is None or port.request_event()['request']['service'] != 'host.monitor_close':
                raise ValueError('deadline-bound close requires the observed monitor close call')
            call_args, call_kwargs = port.close_view
            if (call_args[0] != args[2] or call_args[1] is not args[3] or call_args[2] != args[4]
                    or call_kwargs.get('protective_mark_deadline') is not options['protective_mark_deadline']):
                raise ValueError('deadline-bound child lost the actual parent call operands')
        row_guard = None
        if kind == 'private_monitor_row':
            import sys
            roles = recorder._monitor_row_roles
            if type(roles) is not dict or roles.get('_frame_type') is not _MonitorRowFrame:
                raise ValueError('source-born monitor row profile unavailable')
            held=roles['row_class_check'];check=held.function
            nt,nf,ns=_CREDENTIAL_CALLER_NATIVE[0],_CREDENTIAL_CALLER_NATIVE[11],_CREDENTIAL_CALLER_NATIVE[6]
            if (nt(check) is not nf or nt(check.__name__) is not ns or nt(check.__module__) is not ns
                    or nt(check.__qualname__) is not ns or not held.matches(check)):
                raise ValueError('monitor row checker native metadata required')
            check(roles)
            row_guard = roles['_frame_type'](host, function, args, options, sys._getframe(1))
        monitor_guard = None
        if kind in _MONITOR_KINDS:
            import sys
            roles = recorder._monitor_roles
            guard_type = roles['_guard_type'] if type(roles) is dict else None
            if (guard_type is None or guard_type.__init__ is not roles['guard_init'].function
                    or guard_type.matches is not roles['guard_matches'].function
                    or not roles['guard_init'].matches(guard_type.__init__)
                    or not roles['guard_matches'].matches(guard_type.matches)):
                raise ValueError('source-born monitor guard changed')
            monitor_guard = guard_type(host, kind, function, args, options, sys._getframe(1))
        physical_guard=None
        if (kind in ('private_partial_tp','private_partial_recovery','private_physical_offline')
                and recorder.close_ports and recorder.scope['mode']=='LIVE'):
            import sys
            physical_guard=_PhysicalCallerFrame(host,kind,args,options,sys._getframe(1))
        cash_guard=None
        if kind=='private_cash_maintenance':
            import sys
            from trading.original_cash_worker_capture import _CashWorkerFrame
            cash_guard=_CashWorkerFrame(host,args,options,sys._getframe(1))
        closed_cash_guard=None
        if kind=='private_closed_cash_maintenance':
            import sys
            from trading.original_closed_cash_worker_capture import _ClosedCashWorkerFrame
            closed_cash_guard=_ClosedCashWorkerFrame(host,args,options,sys._getframe(1))
        open_funding_guard=None
        if kind=='private_open_funding_maintenance':
            import sys
            from trading.original_open_funding_capture import _OpenFundingWorkerFrame
            open_funding_guard=_OpenFundingWorkerFrame(host,args,options,sys._getframe(1))
        invocation = recorder._begin(kind, facts, function)
        if row_guard is not None:
            invocation.monitor_row_frame = row_guard
        if monitor_guard is not None:
            invocation.monitor_caller_frame = monitor_guard
        if open_funding_guard is not None:
            invocation.open_funding_worker_frame=open_funding_guard
        if closed_cash_guard is not None:
            invocation.closed_cash_worker_frame=closed_cash_guard
        if cash_guard is not None:
            invocation.cash_worker_frame=cash_guard
        if physical_guard is not None:
            invocation.physical_caller_frame=physical_guard
    except Exception:
        _note(recorder, 'capture_failures')
    if invocation is None:
        # An unqualified nested call cannot borrow a parent's invocation.
        token = _RUNTIME.set(None)
    else:
        token = _RUNTIME.set(invocation)
    try:
        if kind == 'private_monitor_row' and invocation is not None:
            from trading.original_close_capture import invoke_original_close
            return invoke_original_close(host, function, args, options, family='monitor_row')
        if kind in _MONITOR_KINDS and invocation is not None:
            from trading.original_service_port_capture import invoke_original_port
            service = 'host.monitor_killswitch' if kind == 'private_monitor_killswitch' else 'host.monitor_funding'
            return invoke_original_port(host, service, function, args, options)
        if kind == 'private_fetch_closes' and invocation is not None:
            from trading.original_fetch_capture import invoke_original_fetch
            return invoke_original_fetch(host, 'host.fetch_closes', function, args, options)
        if kind=='private_open_funding_maintenance' and invocation is not None and recorder.close_ports:
            from trading.original_close_capture import invoke_original_close
            return invoke_original_close(host,function,args,options,family='open_funding_worker')
        if kind=='private_closed_cash_maintenance' and invocation is not None and recorder.close_ports:
            from trading.original_close_capture import invoke_original_close
            return invoke_original_close(host,function,args,options,family='closed_cash_worker')
        if kind=='private_cash_maintenance' and invocation is not None and recorder.close_ports:
            from trading.original_close_capture import invoke_original_close
            return invoke_original_close(host,function,args,options,family='cash_worker')
        if (kind in ('private_partial_tp', 'private_partial_recovery', 'private_physical_offline')
                and invocation is not None and recorder.close_ports
                and recorder.scope['mode'] == 'LIVE'):
            from trading.original_close_capture import invoke_original_close
            family = {'private_partial_tp': 'physical_partial',
                      'private_partial_recovery': 'physical_partial_recovery',
                      'private_physical_offline': 'physical_offline'}[kind]
            return invoke_original_close(host, function, args, options, family=family)
        if kind == 'private_close' and invocation is not None and recorder.close_ports:
            from trading.original_close_capture import invoke_original_close
            return invoke_original_close(host, function, args, options)
        if kind == 'private_exit_recovery' and invocation is not None and recorder.recovery_ports:
            from trading.original_recovery_capture import invoke_original_recovery
            return invoke_original_recovery(host, function, args, options)
        return function(*args, **options)
    except BaseException:
        _note(recorder, 'native_errors')
        raise
    finally:
        owner_recorder = (vars(recorder).get('_entry_owner_recorder')
                          if invocation is not None and kind not in _MONITOR_KINDS else None)
        if owner_recorder is None:
            cash_current = (invocation is None or json.loads(invocation.payload)['caller_kind']!='private_cash_maintenance'
                            or _cash_invocation_frame_current(invocation))
            closed_cash_current=(invocation is None or json.loads(invocation.payload)['caller_kind']!='private_closed_cash_maintenance'
                                 or _closed_cash_invocation_frame_current(invocation))
            open_funding_current=(invocation is None
                or json.loads(invocation.payload)['caller_kind']!='private_open_funding_maintenance'
                or _open_funding_invocation_frame_current(invocation))
            _RUNTIME.reset(token)
            if invocation is not None:
                try:
                    if (getattr(invocation, 'monitor_row_frame', None) is not None
                            and not invocation.monitor_row_frame.matches()
                            or getattr(invocation, 'monitor_caller_frame', None) is not None
                            and not invocation.monitor_caller_frame.matches()
                            or not invocation.caller.matches(function)
                            or 'scope_version' in recorder.scope and not recorder._owner_matches()
                            or getattr(invocation,'physical_caller_frame',None) is not None
                            and not invocation.physical_caller_frame.matches()
                            or json.loads(invocation.payload)['caller_kind']=='private_cash_maintenance'
                            and not cash_current
                            or json.loads(invocation.payload)['caller_kind']=='private_closed_cash_maintenance'
                            and not closed_cash_current
                            or json.loads(invocation.payload)['caller_kind']=='private_open_funding_maintenance'
                            and not open_funding_current):
                        _note(recorder, 'capture_failures')
                    _note(recorder, 'finished')
                    if kind in _MONITOR_KINDS:
                        _note(recorder, 'monitor_finished')
                except Exception:
                    _note(recorder, 'capture_failures')
        else:
            import sys
            primary=sys.exception(); interruption=None; owner_failed=False
            try:
                bridge,bridge_code,bridge_globals=vars(owner_recorder)['_entry_owner_bridge']
                if (bridge.__code__ is not bridge_code or bridge.__globals__ is not bridge_globals
                        or sys.modules.get('trading.original_futrend_owner_capture') is None
                        or vars(sys.modules['trading.original_futrend_owner_capture']) is not bridge_globals
                        or bridge_globals.get('_bridge_call') is not bridge
                        or bridge_globals.get('FutrendOwnerRecorder') is not type(owner_recorder)
                        or bridge.__defaults__ is not None or bridge.__kwdefaults__ is not None
                        or bridge.__closure__ is not None):raise ValueError('held owner bridge changed')
                bridge(owner_recorder,'finish',invocation)
            except Exception:
                owner_failed=True
            except BaseException as cleanup:
                if primary is None:interruption=cleanup
                else:
                    try:BaseException.add_note(primary,'FUTREND owner cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
            try:
                _RUNTIME.reset(token)
            except BaseException as cleanup:
                if primary is not None:
                    try:BaseException.add_note(primary,'FUTREND runtime reset: '+type(cleanup).__name__)
                    except BaseException:pass
                elif interruption is None:interruption=cleanup
                else:
                    try:BaseException.add_note(interruption,'FUTREND runtime reset: '+type(cleanup).__name__)
                    except BaseException:pass
            if owner_failed:
                try:_note(recorder,'capture_failures')
                except BaseException as cleanup:
                    if primary is not None:
                        try:BaseException.add_note(primary,'FUTREND failure counter: '+type(cleanup).__name__)
                        except BaseException:pass
                    elif interruption is None:interruption=cleanup
                    else:
                        try:BaseException.add_note(interruption,'FUTREND failure counter: '+type(cleanup).__name__)
                        except BaseException:pass
            if invocation is not None:
                try:
                    if not invocation.caller.matches(function):_note(recorder,'capture_failures')
                    _note(recorder,'finished')
                except Exception:_note(recorder,'capture_failures')
                except BaseException as cleanup:
                    if primary is not None:
                        try:BaseException.add_note(primary,'FUTREND caller check: '+type(cleanup).__name__)
                        except BaseException:pass
                    elif interruption is None:interruption=cleanup
                    else:
                        try:BaseException.add_note(interruption,'FUTREND caller check: '+type(cleanup).__name__)
                        except BaseException:pass
            if primary is None and interruption is not None:raise interruption



def _prepare_monitor_roles():
    """Qualify original source once at service birth, before monitor startup.

    Subsequent turns check held loaded identities only. They do not open/hash
    source files or acquire a SQL snapshot ahead of time-critical protection.
    This is the existing private lifecycle trust boundary, not fresh source or
    account authority and not a hostile all-private-state sandbox.
    """
    from trading.native_training_qualification import _origin
    from trading.loaded_code_identity import freeze_function
    paths = {
        'boundary': ('trading.original_runtime_capture', 'invoke_original_monitor'),
        'port_boundary': ('trading.original_runtime_capture', 'invoke_original_monitor_port'),
        'port_validator': ('trading.original_service_port_capture', '_native_monitor_target'),
        'guard_init': ('trading.original_runtime_capture', '_MonitorCallerFrame.__init__'),
        'guard_matches': ('trading.original_runtime_capture', '_MonitorCallerFrame.matches'),
        'monitor': ('core.trend_futures_bot', 'TrendFuturesBot._monitor_loop'),
        'killswitch': ('core.futures_bot_exits', 'FuturesExitsMixin._check_killswitch'),
        'funding': ('core.futures_bot_exits', 'FuturesExitsMixin._maybe_persist_funding_for_all'),
        'service.persist_monitor_funding_schedule': ('core.futures_bot_exits', '_persist_futures_funding_schedule'),
        'service.wake_monitor_cash_maintenance': ('trading.futrend_close_policy', 'wake_futrend_cash_maintenance'),
        'source.monitor_risk_day': ('trading.futrend_risk_day_v4', 'read_actual_futrend_risk_day'),
        'host.monitor_killswitch_price': ('core.futures_bot_exits', 'FuturesExitsMixin._killswitch_price'),
        'service.monitor_opened_today': ('core.database', 'opened_today_local'),
        'service.monitor_pause_today': ('core.database', 'pause_bot_today'),
        'source.monitor_btc_change': ('trading.market_filters', 'get_btc_change'),
        'config.monitor_get': ('core.futures_bot', 'FuturesBot.C'),
        'safe_mode.monitor_is_active': ('bot_utils.circuit_breaker', 'SafeMode.is_active'),
        'safe_mode.monitor_trigger': ('bot_utils.circuit_breaker', 'SafeMode.trigger'),
        'state.monitor_get_all': ('bot_utils.trade_state', 'TradeState.get_all'),
        'host.monitor_emergency_close': ('core.futures_bot', 'FuturesBot._emergency_close_all'),
    }
    result = {}
    for role, (module, name) in paths.items():
        function, proof = _origin(module, name)
        held = freeze_function(function)
        if not proof.matches(function):
            raise ValueError('original monitor birth source changed')
        result[role] = held
    if (_MonitorCallerFrame.__init__ is not result['guard_init'].function
            or _MonitorCallerFrame.matches is not result['guard_matches'].function):
        raise ValueError('original monitor guard source differs')
    result['_guard_type'] = _MonitorCallerFrame
    return result


class _MonitorCallerFrame:
    def __init__(self, host, kind, function, args, kwargs, helper):
        from types import MethodType
        self.host, self.kind, self.function = host, kind, function
        self.recorder = host._original_runtime_capture
        self.roles = self.recorder._monitor_roles
        if (type(helper) is not type(__import__('sys')._getframe())
                or type(self.roles) is not dict
                or helper.f_code is not self.roles['boundary'].function.__code__
                or helper.f_globals is not self.roles['boundary'].function.__globals__
                or helper.f_locals.get('host') is not host
                or type(args) is not tuple or kwargs or type(function) is not MethodType
                or function.__self__ is not host or type(self.roles) is not dict):
            raise ValueError('original monitor operation boundary required')
        self.frame, self.args = helper.f_back, args
        self.role = 'killswitch' if kind == 'private_monitor_killswitch' else 'funding'
        if (function.__func__ is not self.roles[self.role].function
                or type(args[0]) is not dict or len(args[0]) > 32
                or len(args) != (1 if self.role == 'killswitch' else 2)):
            raise ValueError('original monitor business target or bounded portfolio differs')
        if not self.matches():
            raise ValueError('original owned monitor caller required')

    def matches(self):
        from types import MethodType
        import sys
        host, frame, roles = self.host, self.frame, self.roles
        for name in ('boundary', 'port_boundary', 'port_validator'):
            held = roles[name]
            function = held.function
            # Native metadata first: even a str subclass must never reach
            # a dict lookup or loaded-code comparison as a foreign operand.
            alias = function.__name__
            if (type(alias) is not str or type(function.__module__) is not str
                    or type(function.__qualname__) is not str
                    or not held.matches(function)):
                return False
            if function.__globals__.get(alias) is not function:
                return False
        monitor = roles['monitor']
        method = getattr(host, '_monitor_loop', None)
        if (type(method) is not MethodType or method.__self__ is not host
                or method.__func__ is not monitor.function or not monitor.matches(monitor.function)
                or not roles[self.role].matches(self.function.__func__)
                or frame.f_code is not monitor.function.__code__
                or frame.f_globals is not monitor.function.__globals__
                or frame.f_locals.get('self') is not host
                or frame.f_locals.get('trades') is not self.args[0]
                or getattr(host, '_monitor_thread', None) is not threading.current_thread()
                or host.BOT_NAME != 'FUTREND' or host.simulation is not False):
            return False
        cursor = sys._getframe()
        try:
            for _ in range(48):
                if cursor is frame:
                    return True
                if cursor is None:
                    break
                cursor = cursor.f_back
            return False
        finally:
            del cursor


def invoke_original_monitor(host, stage, function, args):
    """One actual monitor operation, with bounded optional observation only."""
    recorder = getattr(host, '_original_runtime_capture', None)
    if (getattr(host, 'simulation', None) is not False or type(recorder) is not RuntimeCapture
            or not recorder.private_ports or recorder.roster_mode != 'actual_operands'):
        return function(*args)
    import sys
    frame = sys._getframe(1)
    def facts():
        from trading.original_service_port_contract import _freeze
        if type(args) is not tuple or not args or type(args[0]) is not dict or len(args[0]) > 32:
            raise ValueError('monitor portfolio capture budget exceeded')
        return _freeze(dict(trades=args[0], now_wall=frame.f_locals.get('now_wall'),
            now_monotonic=frame.f_locals.get('now_monotonic'),
            previous_killswitch_monotonic=frame.f_locals.get('last_ks_monotonic')))
    try:
        kind = {'killswitch': 'private_monitor_killswitch', 'funding': 'private_monitor_funding'}[stage]
        return invoke_original(host, kind, facts, function, args)
    finally:
        del frame


def invoke_original_monitor_port(host, service, function, args, kwargs=None):
    """Observe only an executing owned monitor; otherwise preserve the raw call."""
    from trading.original_service_port_capture import invoke_original_port
    options = {} if kwargs is None else kwargs
    invocation = _RUNTIME.get()
    if (type(invocation) is _Invocation and invocation.recorder.owner is host
            and json.loads(invocation.payload)['caller_kind'] in _MONITOR_KINDS):
        return invoke_original_port(host, service, function, args, options)
    return function(*args, **options)


@dataclass(frozen=True)
class RuntimeBinding:
    invocation: _Invocation
    context: OperationContext
    persistence: object
    caller_frame: object
    port: object = None

    @property
    def activation_id(self):
        return self.invocation.identity

    def current(self, caller_frame=None):
        if json.loads(self.invocation.payload)['caller_kind']=='private_open_funding_maintenance':
            return False  # Source graph only; no inherited money/state ACK permission.
        if (json.loads(self.invocation.payload)['caller_kind']=='private_closed_cash_maintenance'
                and self.persistence.manifest.get('callable_role') == {
                    'module': 'core.database', 'qualname': 'read_futrend_committed_closed_cash_events_db'}
                and not _closed_cash_history_frame_current(self.invocation)):
            return False
        if (json.loads(self.invocation.payload)['caller_kind']=='private_closed_cash_maintenance'
                and not _closed_cash_entry_frame_current(self.invocation)):
            return False
        if (json.loads(self.invocation.payload)['caller_kind']=='private_cash_maintenance'
                and not _cash_entry_frame_current(self.invocation)):
            return False
        return (self.invocation.current() and self.invocation.caller.matches(
            self.invocation.caller.function) and self.persistence.matches(self.persistence.function)
            and (self.port is None or self.port.current())
            and (caller_frame is None or caller_frame is self.caller_frame))

    def delivered(self, success, record_id=None, record_sha256=None):
        if success is False and hasattr(self.invocation, 'monitor_caller_frame'):
            self.invocation.monitor_losses = min(128, getattr(self.invocation, 'monitor_losses', 0) + 1)
        _note(self.invocation.recorder, 'enqueued' if success else 'delivery_failures')
        if self.port is not None:
            self.port.delivered(record_id, record_sha256, success)


def _bind(invocation, service, args, generation, function, caller_frame):
    from trading.futrend_io_contract import build_request, encode_argument
    from trading.loaded_code_identity import freeze_function
    if type(invocation) is not _Invocation or not invocation.current():
        return None
    if json.loads(invocation.payload)['caller_kind']=='private_open_funding_maintenance':
        return None
    recorder = invocation.recorder
    if json.loads(invocation.payload)['caller_kind'] == 'private_monitor_row' and service != 'state._persist_snapshot':
        return None
    if json.loads(invocation.payload)['caller_kind'] in _MONITOR_KINDS and service != 'state._persist_snapshot':
        return None
    if (getattr(function, '__code__', None) is not caller_frame.f_code
            or not invocation.caller.matches(invocation.caller.function)):
        raise ValueError('persistence hook does not match the currently executing Python code')
    persistence = freeze_function(function)
    invocation.ordinal += 1
    if invocation.ordinal > (64 if json.loads(invocation.payload)['caller_kind'] in _MONITOR_KINDS else 5000):
        raise ValueError('runtime persistence invocation request budget exceeded')
    request = build_request(service=service, args=encode_argument(args), kwargs={},
        decision_event_id=invocation.identity, ordinal=invocation.ordinal,
        decision_sha256=invocation.fingerprint, context_sha256=invocation.fingerprint,
        continuation_sha256=invocation.fingerprint, process_id=_PROCESS_ID,
        state_generation=generation)
    policy = {'caller_loaded_sha256': invocation.caller.sha256,
              'persistence_loaded_sha256': persistence.sha256, 'coverage': _COVERAGE}
    leaf_roster = None
    if _adaptive(invocation):
        # build_request deep-froze these original pre-write/commit operands.
        leaf_roster = _leaf_roster(service, request['args'])
        policy['roster_mode'] = 'actual_operands'
    evidence = {'schema_version': 1, 'kind': 'original_native_persistence_binding_v1',
        'invocation': json.loads(invocation.payload), 'request': request,
        'caller_loaded': invocation.caller.manifest, 'persistence_loaded': persistence.manifest,
        'loaded_policy': policy, 'source_observation': 'precall_function_identity_only',
        'full_private_io_coverage_verified': False, 'source_authority_verified': False,
        'account_truth_verified': False}
    if leaf_roster is not None:
        evidence.update(schema_version=2, kind='original_native_persistence_binding_v2',
                        leaf_roster=leaf_roster)
    port = None
    if recorder.private_ports:
        from trading.original_service_port_capture import current_port
        port = current_port(invocation)
        if port is not None:
            evidence.update(schema_version=3, kind='original_native_persistence_binding_v3',
                            parent_port_request=port.request_event())
    context = OperationContext(operation_id=request['request_id'], invocation_id=invocation.identity,
        request_sha256=request['sha256'], source_policy_sha256=digest(policy), scope=recorder.scope,
        generation=generation, sink=recorder.queue, clock=recorder.clock,
        producer_id=recorder.producer_id, binding_evidence=canonical(evidence))
    recorder._count('prepared')
    return RuntimeBinding(invocation, context, persistence, caller_frame, port)


def capture_failed(invocation):
    if type(invocation) is _Invocation:
        if hasattr(invocation, 'monitor_caller_frame') or hasattr(invocation, 'monitor_row_frame'):
            invocation.monitor_losses = min(128, getattr(invocation, 'monitor_losses', 0) + 1)
        _note(invocation.recorder, 'capture_failures')
        if invocation.recorder.private_ports:
            try:
                from trading.original_service_port_capture import leaf_capture_failed
                leaf_capture_failed(invocation)
            except Exception:
                pass


def bind_state_write(invocation, writer, revision, snapshot, caller_frame):
    if type(invocation) is not _Invocation or not invocation.current():
        return None
    host = invocation.recorder.owner
    if writer is not host.state or type(snapshot) is not dict:
        return None
    if not _adaptive(invocation) and any(type(base) is not str or base + '/USDT:USDT' not in invocation.recorder.symbols
           for base in snapshot):
        raise ValueError('native snapshot leaves the configured symbol scope')
    from bot_utils.trade_state import TradeState
    from trading.original_service_port_capture import current_port
    port = current_port(invocation)
    if port is not None and port.request_event()['request']['service'].startswith('state.physical_'):
        if (type(writer) is not TradeState or caller_frame.f_locals.get('self') is not writer
                or caller_frame.f_globals is not TradeState._persist_snapshot.__globals__
                or caller_frame.f_code is not TradeState._persist_snapshot.__code__):
            raise ValueError('physical State write lacks its actual original writer frame')
    payload = json.loads(invocation.payload)
    if payload['caller_kind'] == 'private_monitor_row':
        if (port is None or type(writer) is not TradeState
                or caller_frame.f_code is not TradeState._persist_snapshot.__code__
                or caller_frame.f_globals is not TradeState._persist_snapshot.__globals__
                or caller_frame.f_locals.get('self') is not writer):
            return None
        from trading.original_recovery_graph_contract import validate_monitor_heal_cas_request
        parent = port.request_event()
        validate_monitor_heal_cas_request(parent)
        return _bind(invocation, 'state._persist_snapshot', (revision,snapshot),
            parent['request']['state_generation'], TradeState._persist_snapshot, caller_frame)
    if payload['caller_kind'] in _MONITOR_KINDS:
        # A monitor result is never an accounting grant. Its only direct State
        # leaf is the actual schedule CAS inside its exact per-row port.
        if (payload['caller_kind'] != 'private_monitor_funding' or port is None
                or port.request_event()['request']['service'] != 'service.persist_monitor_funding_schedule'):
            return None
        request = port.request_event()['request']
        return _bind(invocation, 'state._persist_snapshot', (revision, snapshot),
            request['state_generation'], TradeState._persist_snapshot, caller_frame)
    row = payload['caller_facts'].get('row')
    generation = _generation(row)
    if generation is None and len(snapshot) == 1:
        generation = _generation(next(iter(snapshot.values())))
    return _bind(invocation, 'state._persist_snapshot', (revision, snapshot), generation,
                 TradeState._persist_snapshot, caller_frame)


def bind_accounting_commit(invocation, connection, trade_id, trade, caller_frame):
    if type(invocation) is not _Invocation or not invocation.current():
        return None
    if json.loads(invocation.payload)['caller_kind'] in _MONITOR_KINDS | {'private_closed_cash_maintenance'}:
        return None
    if json.loads(invocation.payload)['caller_kind'] == 'private_cash_maintenance':
        from trading.original_cash_persistence_capture import bind_cash_trade_commit
        return bind_cash_trade_commit(invocation, connection, trade_id, trade, caller_frame)
    if not _adaptive(invocation) and trade.get('symbol', '').partition('/')[0] + '/USDT:USDT' not in invocation.recorder.symbols:
        raise ValueError('native accounting row leaves configured symbol scope')
    import sqlite3
    from core.database import save_trade_db
    if not isinstance(connection, sqlite3.Connection):
        raise ValueError('native accounting receipt needs an actual SQLite connection')
    return _bind(invocation, 'database.commit_inserted_trade', (trade_id, trade), _generation(trade),
                 save_trade_db, caller_frame)


def bind_cash_event_commit(invocation, connection, record_id, event, caller_frame):
    if type(invocation) is not _Invocation or not invocation.current():
        return None
    if json.loads(invocation.payload)['caller_kind'] in _MONITOR_KINDS:
        return None
    from trading.original_cash_persistence_capture import bind_cash_event_commit as bind
    return bind(invocation, connection, record_id, event, caller_frame)


def bind_cash_trade_read(invocation, connection, trade_id, trade, dedup_read, caller_frame):
    if type(invocation) is not _Invocation or not invocation.current():
        return None
    if json.loads(invocation.payload)['caller_kind'] in _MONITOR_KINDS:
        return None
    from trading.original_cash_persistence_capture import bind_cash_trade_read as bind
    return bind(invocation, connection, trade_id, trade, dedup_read, caller_frame)


def bind_cash_event_read(invocation, connection, record_id, event, caller_frame):
    if type(invocation) is not _Invocation or not invocation.current():
        return None
    if json.loads(invocation.payload)['caller_kind'] in _MONITOR_KINDS:
        return None
    from trading.original_cash_persistence_capture import bind_cash_event_read as bind
    return bind(invocation, connection, record_id, event, caller_frame)


def bind_closed_cash_event_observation(invocation, connection, record_id, event, caller_frame, *, recovery_read):
    if type(invocation) is not _Invocation or not invocation.current():
        return None
    from trading.original_closed_cash_persistence_capture import bind_closed_cash_event_observation as bind
    return bind(invocation, connection, record_id, event, caller_frame, recovery_read=recovery_read)


def bind_accounting_recovery_read(invocation, connection, trade_id, trade, dedup_read, caller_frame):
    """Bind a later actual dedup read; it cannot attest the old insert ACK."""
    if type(invocation) is not _Invocation or not invocation.current():
        return None
    payload = json.loads(invocation.payload)
    if payload['caller_kind'] != 'private_exit_recovery' or not invocation.recorder.recovery_ports:
        return None
    from trading.original_service_port_capture import current_port
    port = current_port(invocation)
    parent = None if port is None else port.request_event()
    if (parent is None or parent['kind'] != 'original_recovery_graph_event_v1'
            or parent['request']['service'] != 'service.save_trade_db'):
        raise ValueError('native accounting recovery read has no direct schema6 save boundary')
    import sqlite3
    from core.database import save_trade_db
    if type(connection) is not sqlite3.Connection:
        raise ValueError('native recovery read needs an actual SQLite connection')
    return _bind(invocation, 'database.read_existing_trade', (trade_id, trade, dedup_read),
                 _generation(trade), save_trade_db, caller_frame)


def validate_binding_evidence(value, record):
    """Validate declared native-request bindings; never grant authenticity."""
    from trading.futrend_io_contract import build_request
    port_bound = (type(value) is dict and type(value.get('schema_version')) is int
                  and value['schema_version'] == 3
                  and value.get('kind') == 'original_native_persistence_binding_v3')
    adaptive = port_bound or (type(value) is dict and type(value.get('schema_version')) is int
                and value['schema_version'] == 2
                and value.get('kind') == 'original_native_persistence_binding_v2')
    fields = {'schema_version', 'kind', 'invocation', 'request', 'caller_loaded',
        'persistence_loaded', 'loaded_policy', 'source_observation',
        'full_private_io_coverage_verified', 'source_authority_verified', 'account_truth_verified'}
    if adaptive:
        fields |= {'leaf_roster'}
    if port_bound:
        fields |= {'parent_port_request'}
    if (type(value) is not dict or set(value) != fields or type(value['schema_version']) is not int
            or (not adaptive and (value['schema_version'] != 1
                or value['kind'] != 'original_native_persistence_binding_v1'))
            or value['source_observation'] != 'precall_function_identity_only'
            or any(value[key] is not False for key in ('full_private_io_coverage_verified',
                'source_authority_verified', 'account_truth_verified'))):
        raise ValueError('invalid native persistence binding evidence')
    inv, request, policy = value['invocation'], value['request'], value['loaded_policy']
    row_monitor = inv.get('caller_kind') == 'private_monitor_row'
    if row_monitor and (record['kind'] != 'state_file_write_ack' or not port_bound):
        raise ValueError('monitor row cannot issue accounting acknowledgements')
    monitor = inv.get('caller_kind') in _MONITOR_KINDS
    if monitor and (inv['caller_kind'] != 'private_monitor_funding'
            or record['kind'] != 'state_file_write_ack' or not port_bound):
        raise ValueError('monitor acknowledgements require funding State schema3 schedule parent')
    if inv.get('caller_kind')=='private_open_funding_maintenance':
        raise ValueError('regular OPEN funding source graphs are not persistence acknowledgements')
    cash_reader = (inv.get('caller_kind') == 'private_cash_maintenance' and record['kind'] in (
        'accounting_existing_trade_read_ack', 'accounting_existing_cash_event_read_ack'))
    closed_caller = inv.get('caller_kind') == 'private_closed_cash_maintenance'
    closed_reader = closed_caller and record['kind'] == 'accounting_existing_cash_event_read_ack'
    if closed_caller and record['kind'] not in ('accounting_existing_cash_event_read_ack', 'accounting_cash_event_insert_commit_ack'):
        raise ValueError('closed cash scope cannot manufacture a trade/state receipt')
    if closed_caller:
        expected_role = 'read_futrend_committed_closed_cash_events_db' if closed_reader else 'commit_futrend_closed_cash_events_db'
        if value['persistence_loaded'].get('callable_role') != {'module': 'core.database', 'qualname': expected_role}:
            raise ValueError('closed cash receipt lacks its actual original SQL operation role')
    if record['kind'] in ('accounting_existing_cash_event_read_ack', 'accounting_cash_event_insert_commit_ack'):
        if (record['facts']['durable_ref']['schema'] == 2) != closed_caller:
            raise ValueError('closed and OPEN cash durable references cannot be relabelled')
    if cash_reader and value['persistence_loaded'].get('callable_role') != {
            'module': 'core.database', 'qualname': 'read_futrend_committed_cash_record_db'}:
        raise ValueError('cash recovery receipt lacks its actual original SQL reader role')
    if record['kind'] == 'accounting_existing_cash_event_read_ack' and not cash_reader and not closed_reader:
        raise ValueError('cash event recovery cannot borrow another original caller kind')
    if (record['kind'] == 'accounting_existing_trade_read_ack'
            and (record['facts']['dedup_read']['lookup_kind'] == 'futrend_cash_wal_exact_payload') != cash_reader):
        raise ValueError('actual cash WAL lookup cannot impersonate legacy recovery')
    if (inv.get('caller_kind') == 'private_cash_maintenance'
            and record['kind'] == 'accounting_insert_commit_ack'
            and value['persistence_loaded'].get('callable_role') != {
                'module': 'core.database', 'qualname': 'commit_futrend_cash_record_db'}):
        raise ValueError('cash trade receipt lacks the original cash writer role')
    if record['kind'] == 'accounting_cash_event_insert_commit_ack' and not closed_caller and (
            inv.get('caller_kind') != 'private_cash_maintenance'
            or value['persistence_loaded'].get('callable_role') != {
                'module': 'core.database', 'qualname': 'commit_futrend_cash_record_db'}):
        raise ValueError('cash event receipt lacks the original cash writer role')
    if port_bound:
        from trading.original_service_port_contract import validate_port_event
        parent = validate_port_event(value['parent_port_request'])
        if (parent['phase'] != 'request' or parent['scope'] != record['scope']
                or parent['process_id'] != record['process_id']
                or parent['producer_id'] != record['producer_id']
                or parent['invocation_id'] != record['invocation_id']
                or parent['invocation_sha256'] != digest(inv)):
            raise ValueError('native leaf contradicts its original port request')
    if row_monitor:
        _validate_monitor_heal_state_leaf(value, record, parent)
    if record['kind'] == 'accounting_existing_trade_read_ack' and not cash_reader and (
            not port_bound or parent['kind'] != 'original_recovery_graph_event_v1'
            or parent['request']['service'] != 'service.save_trade_db'
            or inv['caller_kind'] != 'private_exit_recovery'):
        raise ValueError('native accounting recovery read lost its direct recovery parent')
    invocation_fields = {'invocation_id', 'parent_invocation_id', 'parent_invocation_sha256',
        'caller_kind', 'caller_facts', 'caller_loaded_sha256', 'scope', 'symbols',
        'capture_process_id', 'binding_kind'}
    policy_fields = {'caller_loaded_sha256', 'persistence_loaded_sha256', 'coverage'}
    if adaptive:
        invocation_fields |= {'roster_mode'}
        policy_fields |= {'roster_mode'}
    if (type(inv) is not dict or set(inv) != invocation_fields
            or inv['binding_kind'] != (_ADAPTIVE_INVOCATION if adaptive else 'native_persistence_invocation_v1')
            or inv['caller_kind'] not in _KINDS or type(inv['caller_facts']) is not dict
            or inv['invocation_id'] != record['invocation_id'] or inv['scope'] != record['scope']
            or type(request) is not dict or type(policy) is not dict
            or set(policy) != policy_fields
            or (adaptive and (inv['roster_mode'] != 'actual_operands'
                              or policy['roster_mode'] != 'actual_operands'))
            or policy['coverage'] != _COVERAGE or digest(policy) != record['source_policy_sha256']):
        raise ValueError('native invocation or loaded policy conflicts with its receipt')
    symbols = _operand_symbols(inv['symbols']) if adaptive else _symbols(inv['symbols'])
    if adaptive and symbols != _caller_symbols(inv['caller_kind'], inv['caller_facts']):
        raise ValueError('adaptive caller roster differs from its original operands')
    _facts(inv['caller_kind'], inv['caller_facts'], symbols,
           close_graph=port_bound and parent['kind'] == 'original_close_graph_event_v1',
           recovery_graph=port_bound and parent['kind'] == 'original_recovery_graph_event_v1',
           physical_graph=port_bound and parent['kind'] in (
               'original_futrend_physical_partial_graph_event_v1',
               'original_futrend_physical_partial_recovery_graph_event_v1',
               'original_futrend_physical_offline_graph_event_v1'))
    if (not _hex(inv['invocation_id'], 32) or not _hex(inv['capture_process_id'], 32)
            or inv['capture_process_id'] != record['process_id']
            or ((inv['parent_invocation_id'] is None) != (inv['parent_invocation_sha256'] is None))
            or (inv['parent_invocation_id'] is not None and (not _hex(inv['parent_invocation_id'], 32)
                or not _hex(inv['parent_invocation_sha256'], 64)
                or inv['parent_invocation_id'] == inv['invocation_id']))):
        raise ValueError('invalid native invocation process or parent binding')
    for name, manifest in (('caller', value['caller_loaded']), ('persistence', value['persistence_loaded'])):
        fingerprint = _loaded_manifest(manifest)
        if policy[name + '_loaded_sha256'] != fingerprint:
            raise ValueError('invalid declared loaded callable identity')
    if inv['caller_loaded_sha256'] != policy['caller_loaded_sha256']:
        raise ValueError('native caller loaded identity mismatch')
    if monitor:
        if (parent['kind'] != 'original_futrend_monitor_port_event_v1'
                or parent['request']['service'] != 'service.persist_monitor_funding_schedule'
                or canonical(parent['monitor_invocation']) != canonical(inv)
                or value['caller_loaded']['binding_kind'] != 'bound_method'
                or value['caller_loaded']['callable_role'] != {
                    'module':'core.futures_bot_exits',
                    'qualname':'FuturesExitsMixin._maybe_persist_funding_for_all'}
                or value['persistence_loaded']['binding_kind'] != 'function'
                or value['persistence_loaded']['callable_role'] != {
                    'module':'bot_utils.trade_state','qualname':'TradeState._persist_snapshot'}
                or parent['target_loaded']['binding_kind'] != 'function'
                or canonical(record['generation']) != canonical(parent['request']['state_generation'])):
            raise ValueError('monitor State leaf lost exact schedule invocation role or generation')
    inv_sha = digest(inv)
    facts = record['facts']
    if not adaptive and record['kind'] == 'state_file_write_ack':
        if any(type(base) is not str or base + '/USDT:USDT' not in symbols for base in facts['snapshot']):
            raise ValueError('native snapshot contradicts its invocation symbol scope')
    elif not adaptive and (facts['event'] if record['kind'] in ('accounting_cash_event_insert_commit_ack', 'accounting_existing_cash_event_read_ack')
            else facts['trade'])['symbol'].partition('/')[0] + '/USDT:USDT' not in symbols:
        raise ValueError('native accounting contradicts its invocation symbol scope')
    service, args = (('state._persist_snapshot', [facts['revision'], facts['snapshot']])
        if record['kind'] == 'state_file_write_ack' else
        ('database.commit_inserted_cash_event', [facts['committed_record_id'], facts['event']])
        if record['kind'] == 'accounting_cash_event_insert_commit_ack' else
        ('database.read_existing_cash_event', [facts['committed_record_id'], facts['event']])
        if record['kind'] == 'accounting_existing_cash_event_read_ack' else
        ('database.read_existing_trade', [facts['trade_id'], facts['trade'], facts['dedup_read']])
        if record['kind'] == 'accounting_existing_trade_read_ack' else
        ('database.commit_inserted_trade', [facts['trade_id'], facts['trade']]))
    if adaptive and canonical(value['leaf_roster']) != canonical(_leaf_roster(service, args)):
        raise ValueError('native leaf roster differs from its exact persisted operands')
    expected = build_request(service=service, args=args, kwargs={},
        decision_event_id=inv['invocation_id'], ordinal=request.get('ordinal'),
        decision_sha256=inv_sha, context_sha256=inv_sha, continuation_sha256=inv_sha,
        process_id=inv['capture_process_id'], state_generation=record['generation'])
    if (type(request.get('ordinal')) is not int or not 0 < request['ordinal'] <= 5000
            or canonical(request) != canonical(expected) or request['sha256'] != record['request_sha256']
            or request['request_id'] != record['operation_id']):
        raise ValueError('native request does not bind its exact original persistence facts')




class _PhysicalCallerFrame:
    """Exact existing original wrapper frame, never a caller-provided Context grant."""
    def __init__(self,host,kind,args,options,frame):
        from trading.native_training_qualification import _origin
        import os
        targets={
            'private_partial_tp':('core.futures_bot_exits','FuturesExitsMixin._execute_partial_tp'),
            'private_partial_recovery':('core.trend_futures_bot','TrendFuturesBot._recover_pending_partial_exit'),
            'private_physical_offline':('core.futures_bot_reconcile','FuturesReconcileMixin._record_offline_close'),
        }
        if kind not in targets:
            raise ValueError('unsupported original physical caller kind')
        self.function,self.binding=_origin(*targets[kind])
        self.host,self.kind,self.frame=host,kind,frame
        self.args,self.options=tuple(args),dict(options)
        self.thread,self.process=threading.get_ident(),os.getpid()
        if not self.matches():
            raise ValueError('physical invocation lacks its actual original wrapper frame')

    def matches(self):
        import os
        if (threading.get_ident()!=self.thread or os.getpid()!=self.process
                or self.frame.f_code is not self.function.__code__
                or self.frame.f_globals is not self.function.__globals__
                or not self.binding.matches(self.function)
                or getattr(self.host,'BOT_NAME',None)!='FUTREND'
                or getattr(self.host,'simulation',None) is not False):
            return False
        local=self.frame.f_locals; args=self.args
        if local.get('self') is not self.host or not args or args[0] is not self.host:
            return False
        if self.kind=='private_partial_tp':
            if (len(args)!=11 or set(self.options)!={'services'}
                    or args[1]!=local.get('sym') or args[2] is not local.get('d')
                    or self.options['services'] is not local.get('services')):
                return False
            return all(canonical(args[index])==canonical(local.get(name)) for index,name in enumerate(
                ('curr','move_pct','pnl_pct_margin','entry','liq_price','margin','lev','pos_type'),3))
        if self.kind=='private_partial_recovery':
            return (len(args)==5 and not self.options and args[1] is local.get('services')
                and args[2]==local.get('base') and args[3] is local.get('snapshot')
                and canonical(args[4])==canonical(local.get('curr')))
        return (len(args)==3 and not self.options and args[1]==local.get('sym')
                and args[2] is local.get('state_row'))


def _cash_invocation_frame_current(invocation):
    from trading.original_cash_worker_capture import cash_invocation_frame_current
    return cash_invocation_frame_current(invocation)


def _cash_entry_frame_current(invocation):
    from trading.original_cash_worker_capture import cash_entry_frame_current
    return cash_entry_frame_current(invocation)


def _closed_cash_invocation_frame_current(invocation):
    from trading.original_closed_cash_worker_capture import closed_cash_invocation_frame_current
    return closed_cash_invocation_frame_current(invocation)


def _closed_cash_entry_frame_current(invocation):
    from trading.original_closed_cash_worker_capture import closed_cash_entry_frame_current
    return closed_cash_entry_frame_current(invocation)


def _closed_cash_history_frame_current(invocation):
    from trading.original_closed_cash_history_capture import closed_cash_history_frame_current
    return closed_cash_history_frame_current(invocation)


def _open_funding_invocation_frame_current(invocation):
    from trading.original_open_funding_capture import open_funding_invocation_frame_current
    return open_funding_invocation_frame_current(invocation)


def _open_funding_entry_frame_current(invocation):
    from trading.original_open_funding_capture import open_funding_entry_frame_current
    return open_funding_entry_frame_current(invocation)


# Original source-born credential lifecycle. No lazy/reentrant fallback and no
# per-event source reads. Private birth references have the existing Cap/Recorder
# trust boundary; this is not an all-private-state hostile-Python sandbox.
def _prepare_monitor_row_roles(monitor_roles,owner):
    """Source-qualified held roles, once per recorder birth; no turn-time IO."""
    (native_type,_len,_any,_zip,_error,_getattr,_str,_bool,entries,namespace,builtins,function_type)=_CREDENTIAL_CALLER_NATIVE
    for name,value in entries:
        if namespace.get(name,value) is not value or builtins.get(name) is not value:
            raise _error('monitor row birth native scalar dispatch changed')
    import sys
    from types import ModuleType
    from trading.native_training_qualification import _origin
    from trading.loaded_code_identity import freeze_function
    static_type,property_type=_MONITOR_ROW_DESCRIPTOR_TYPES
    for name,value in (('staticmethod',static_type),('property',property_type)):
        if namespace.get(name,value) is not value or builtins.get(name) is not value:
            raise _error('monitor row native descriptor dispatch changed')
    paths = {
        'row_boundary':('trading.original_runtime_capture','invoke_original_monitor_row'),
        'row_call':('trading.original_runtime_capture','observe_original_monitor_row_call'),
        'row_session':('trading.original_runtime_capture','monitor_row_session'),
        'row_target':('trading.original_runtime_capture','qualify_monitor_row_target'),
        'row_callsite':('trading.original_runtime_capture','_monitor_row_callsite'),
        'safe_positions':('config.exchange_config','safe_fetch_positions'),
        'service.fetch_mexc_liquidation_mark':('config.exchange_config','safe_fetch_mexc_liquidation_mark'),
        'clock.mexc_fair_price_now_ms':('core.clock','now_ms'),
        'position_budget':('config.exchange_config','_safe_fetch_reservation'),
        'native_call':('trading.original_close_capture','observe_native_close_call'),
        'native_leaf':('trading.original_close_capture','invoke_native_close_leaf'),
        'native_attribute':('trading.original_close_capture','resolve_native_close_attribute'),
        'row_class_check':('trading.original_runtime_capture','_monitor_row_class_current'),
        'row_owner':('trading.original_runtime_capture','RuntimeCapture._owner_matches'),
        'row_guard_init':('trading.original_runtime_capture','_MonitorRowFrame.__init__'),
        'row_guard_matches':('trading.original_runtime_capture','_MonitorRowFrame.matches'),
        'host.monitor_row':('core.trend_futures_bot','TrendFuturesBot._monitor_heal_position'),
        'host.heal_provisional_position':('core.trend_futures_bot','TrendFuturesBot._heal_provisional_position'),
        'host.protect_unpriced_position':('core.futures_bot_exits','_protect_unpriced_futures_position'),
        'host.fetch_exchange_position':('core.trend_futures_bot','TrendFuturesBot._fetch_exchange_position'),
        'host.monitor_close':('core.trend_futures_bot','TrendFuturesBot._close_position'),
        'service.heal_entry_price_basis':('core.futures_bot_reconcile','_heal_futures_entry_price_basis'),
        'position_size':('core.trend_futures_bot','TrendFuturesBot._position_contract_size'),
        'position_size_policy':('trading.futrend_close_policy','futrend_position_contract_size'),
        'finite_float_policy':('trading.futrend_close_policy','futrend_finite_float_or_none'),
        'property_source_check':('trading.native_training_qualification','_origin_source_check'),
        'service.finite_float_or_none':('core.trend_futures_bot','TrendFuturesBot._finite_float_or_none'),
        'resolve.service.finite_float_or_none':('trading.original_close_capture','_native_getattr'),
        'service.fetch_open_position':('bot_utils.futures_order','fetch_open_position'),
        'service.update_many_if_current':('bot_utils.trade_state','update_many_if_current'),
        'service.remove_with_restore_fields':('bot_utils.trade_state','remove_with_restore_fields'),
        'service.strict_order_snapshot_equal':('bot_utils.order_utils','strict_order_snapshot_equal'),
        'service.extract_or_estimate_futures_fee':('bot_utils.futures_order','extract_or_estimate_futures_fee'),
        'service.normalize_pending_accounting_items':('bot_utils.trade_state','normalize_pending_accounting_items'),
        'service._order_request_conflicts':('bot_utils.futures_order','_order_request_conflicts'),
        'service._order_client_id_matches':('bot_utils.futures_order','_order_client_id_matches'),
        'service._order_from_recovery_trades':('bot_utils.futures_order','_order_from_recovery_trades'),
        'service._find_order_by_client_id':('bot_utils.futures_order','_find_order_by_client_id'),
        'service.try_consume_api_call':('bot_utils.api_budget','try_consume_api_call'),
        'service.record_api_error':('bot_utils.api_budget','record_api_error'),
        'host.C':('core.futures_bot','FuturesBot.C'),
        'state.get':('bot_utils.trade_state','TradeState.get'),
        'resolve.host.ex':('trading.original_close_capture','_native_getattr'),
        'resolve.host.state':('trading.original_close_capture','_native_getattr'),
        'close_policy':('trading.futrend_close_policy','run_futrend_close_position'),
        'graph_init':('trading.original_close_capture','NativeCloseSession.__init__'),
        'graph_begin':('trading.original_close_capture','NativeCloseSession.begin'),
        'graph_invoke':('trading.original_close_capture','NativeCloseSession.invoke'),
        'graph_finish':('trading.original_close_capture','NativeCloseSession.finish'),
        'graph_context':('trading.original_close_capture','NativeCloseSession.context'),
        'graph_current':('trading.original_close_capture','NativeCloseSession.current'),
        'graph_loss':('trading.original_close_capture','NativeCloseSession.loss'),
        'graph_prepare':('trading.original_close_capture','NativeCloseSession._prepare'),
        'graph_prepare_one':('trading.original_close_capture','NativeCloseSession._prepare_one'),
        'graph_reference':('trading.original_close_capture','NativeCloseSession.reference'),
        'graph_reference_owner':('trading.original_close_capture','NativeCloseSession.reference_owner'),
        'graph_view':('trading.original_close_capture','NativeCloseSession._view'),
        'graph_result':('trading.original_close_capture','NativeCloseSession._result_view'),
        'graph_entry':('trading.original_close_capture','invoke_original_close'),
        'recovery_call':('trading.original_recovery_capture','observe_native_recovery_call'),
        'recovery_leaf':('trading.original_recovery_capture','invoke_native_recovery_leaf'),
        'recovery_attribute':('trading.original_recovery_capture','resolve_native_recovery_attribute'),
        'recovery_context':('trading.original_recovery_capture','observe_native_recovery_context'),
        'lock_generator':('core.symbol_locks','close_lock.__wrapped__'),
        'row_context':('trading.original_runtime_capture','qualify_monitor_row_context'),
        'entry_monitor':('trading.original_close_capture','_MexcExternalOrderBinding._monitor_snapshot'),
        'entry_birth':('trading.original_close_capture','_monitor_entry_birth'),
        'entry_shape':('trading.original_close_capture','_monitor_entry_shape'),
        'sdk_snapshot':('trading.original_runtime_capture','_monitor_sdk_snapshot'),
        'router.get_clone':('bot_utils.thread_exchange','ThreadLocalExchange._get_clone'),
        'router.getattr':('bot_utils.thread_exchange','ThreadLocalExchange.__getattr__'),
        'python_identity':('trading.loaded_code_identity','_python_identity'),
    }
    import abc
    if native_type(abc) is not ModuleType:raise ValueError('original ABC module required')
    abc_namespace=vars(abc); abc_meta=abc_namespace.get('ABCMeta'); abc_base=abc_namespace.get('ABC')
    base_module=sys.modules.get('core.futures_bot'); trend_module=sys.modules.get('core.trend_futures_bot')
    if native_type(base_module) is not ModuleType or native_type(trend_module) is not ModuleType:
        raise ValueError('original monitor host modules required')
    for module,module_name in ((base_module,'core.futures_bot'),(trend_module,'core.trend_futures_bot')):
        if (native_type(module.__name__) is not str or native_type(module.__file__) is not str
                or module.__name__!=module_name):
            raise ValueError('native original monitor host module metadata required')
    base_namespace=vars(base_module); trend_namespace=vars(trend_module)
    base_class=base_namespace.get('FuturesBot'); trend_class=trend_namespace.get('TrendFuturesBot')
    # Only these actual source-bound host classes have the original ABCMeta ABI.
    # Reject other metaclasses before looking through any class metadata.
    if (native_type(abc_meta) is not type
            or native_type(abc_meta.__bases__) is not tuple or len(abc_meta.__bases__)!=1
            or abc_meta.__bases__[0] is not type or native_type(abc_base) is not abc_meta
            or native_type(base_class) is not abc_meta or native_type(trend_class) is not abc_meta
            or vars(abc_meta).get('__getattribute__',type.__getattribute__) is not type.__getattribute__
            or vars(abc_meta).get('__setattr__',type.__setattr__) is not type.__setattr__
            or vars(abc_meta).get('__delattr__',type.__delattr__) is not type.__delattr__):
        raise ValueError('original monitor host metaclass required')
    if (base_namespace.get('ABC') is not abc_base or trend_namespace.get('FuturesBot') is not base_class
            or monitor_roles['monitor'].function.__globals__ is not trend_namespace
            or monitor_roles['config.monitor_get'].function.__globals__ is not base_namespace
            or base_class.__dict__.get('C') is not monitor_roles['config.monitor_get'].function
            or trend_class.__dict__.get('_monitor_loop') is not monitor_roles['monitor'].function):
        raise ValueError('source-bound monitor host class aliases required')
    host_classes=[]
    slot_names=('__new__','__getattribute__','__setattr__')
    slot_values=(object.__new__,object.__getattribute__,object.__setattr__)
    for namespace,name,klass,module_name in (
            (base_namespace,'FuturesBot',base_class,'core.futures_bot'),
            (trend_namespace,'TrendFuturesBot',trend_class,'core.trend_futures_bot')):
        class_namespace=vars(klass)
        if (native_type(class_namespace.get('__module__')) is not str
                or native_type(klass.__qualname__) is not str
                or native_type(klass.__name__) is not str
                or class_namespace['__module__']!=module_name
                or klass.__name__!=name or klass.__qualname__!=name):
            raise ValueError('native original monitor host class metadata required')
        bases=klass.__bases__; mro=klass.__mro__
        if native_type(bases) is not tuple or native_type(mro) is not tuple or not 1<=len(mro)<=16:
            raise ValueError('original monitor host class shape required')
        slot_views=[]
        for parent in mro:
            parent_meta=native_type(parent)
            if (parent_meta is not type and not (parent_meta is abc_meta
                    and (parent is base_class or parent is trend_class or parent is abc_base))):
                raise ValueError('original monitor host ancestor required')
            parent_namespace=vars(parent)
            slot_views.append((parent,parent_meta,parent_namespace,
                tuple(parent_namespace.get(slot)for slot in slot_names)))
        # Raw namespace values never invoke an injected slot descriptor.
        for slot,expected in zip(slot_names,slot_values,strict=True):
            actual=None
            for _,_,parent_namespace,_ in slot_views:
                if slot in parent_namespace:
                    actual=parent_namespace[slot];break
            if actual is not expected:raise ValueError('original monitor host dispatch slot required')
        host_classes.append((namespace,name,klass,module_name,class_namespace,bases,mro,tuple(slot_views)))
    if (len(trend_class.__bases__)!=1 or trend_class.__bases__[0] is not base_class
            or len(base_class.__bases__)!=4
            or any(parent is not base_namespace.get(name) for parent,name in zip(base_class.__bases__,
                ('FuturesExitsMixin','FuturesScanMixin','FuturesReconcileMixin','ABC'),strict=True))):
        raise ValueError('original monitor host class bases changed')
    result={'monitor':monitor_roles['monitor']}; checks=[]
    result['_host_class_abi']=(abc,abc_namespace,abc_meta,abc_base,base_module,trend_module,tuple(host_classes))
    for role,(module_name,path) in paths.items():
        module=sys.modules.get(module_name)
        if module is None:
            import importlib
            module=importlib.import_module(module_name)
        if (native_type(module) is not ModuleType or native_type(module.__name__) is not str
                or native_type(module.__file__) is not str or module.__name__!=module_name):
            raise ValueError('native original monitor row module required')
        namespace=vars(module); links=[(sys.modules,module_name,module)]
        parts=path.split('.')
        for name in parts[:-1]:
            container=namespace.get(name)
            original_host=(module_name=='core.futures_bot' and name=='FuturesBot' and container is base_class
                or module_name=='core.trend_futures_bot' and name=='TrendFuturesBot' and container is trend_class)
            if (native_type(container) not in (type,function_type)
                    and not (original_host and native_type(container) is abc_meta)):
                raise ValueError('native original monitor row class required')
            links.append((namespace,name,container));namespace=container.__dict__
        candidate=namespace.get(parts[-1]);descriptor=None
        if role=='service.finite_float_or_none':
            if native_type(candidate) is not static_type:
                raise ValueError('original monitor finite-float static descriptor required')
            descriptor=candidate;candidate=descriptor.__func__
        if (native_type(candidate) is not function_type
                or native_type(candidate.__name__) is not str
                or native_type(candidate.__module__) is not str
                or native_type(candidate.__qualname__) is not str
                or native_type(candidate.__code__.co_filename) is not str
                or candidate.__defaults__ is not None and native_type(candidate.__defaults__) is not tuple
                or candidate.__kwdefaults__ is not None and (native_type(candidate.__kwdefaults__) is not dict
                    or any(native_type(key) is not str for key in candidate.__kwdefaults__))):
            raise ValueError('native original monitor row function metadata required')
        try:
            original,proof=_origin(module_name,path)
        except ValueError:
            if role=='service.try_consume_api_call':
                result[role]=None
                continue
            raise
        if original is not candidate or not proof.matches(original):
            raise ValueError('monitor row birth original source changed')
        held=freeze_function(original);result[role]=held
        links.append((namespace,parts[-1],original if descriptor is None else descriptor));checks.append((held,tuple(links)))
    policy_namespace=result['position_size_policy'].function.__globals__
    aliases=(('_close_call',result['native_call'].function),('_close_attr',result['native_attribute'].function))
    if any(policy_namespace.get(name) is not value for name,value in aliases):
        raise ValueError('original monitor contract-size observer aliases required')
    result['_position_size_aliases']=(policy_namespace,aliases)
    # Qualify this actual fget against fresh bounded owner-source bytes through
    # the existing original checker; no synthetic '.fget' origin path.
    services_class=trend_namespace.get('_RuntimeFutrendCloseServices')
    if native_type(services_class) is not type:
        raise ValueError('original monitor close-services class required')
    services_namespace=vars(services_class);services_bases=services_class.__bases__;services_mro=services_class.__mro__
    slots=('__new__','__init__','__getattribute__','__setattr__','__delattr__','__getattr__')
    if (native_type(services_namespace.get('__module__')) is not str
            or native_type(services_class.__name__) is not str or native_type(services_class.__qualname__) is not str
            or services_namespace['__module__']!='core.trend_futures_bot'
            or services_class.__name__!='_RuntimeFutrendCloseServices'
            or services_class.__qualname__!='_RuntimeFutrendCloseServices'
            or native_type(services_bases) is not tuple or len(services_bases)!=1 or services_bases[0] is not object
            or native_type(services_mro) is not tuple or len(services_mro)!=2
            or services_mro[0] is not services_class or services_mro[1] is not object
            or any(services_namespace.get(name) is not None for name in slots)):
        raise ValueError('native original monitor close-services dispatch required')
    descriptor=services_namespace.get('finite_float_or_none')
    if native_type(descriptor) is not property_type:
        raise ValueError('native original monitor finite-float property required')
    getter=descriptor.fget
    if (native_type(getter) is not function_type or native_type(getter.__name__) is not str
            or native_type(getter.__module__) is not str or native_type(getter.__qualname__) is not str
            or native_type(getter.__code__.co_filename) is not str or getter.__globals__ is not trend_namespace
            or getter.__name__!='finite_float_or_none' or getter.__module__!='core.trend_futures_bot'
            or getter.__qualname__!='_RuntimeFutrendCloseServices.finite_float_or_none'
            or getter.__defaults__ is not None or getter.__kwdefaults__ is not None or getter.__closure__ is not None
            or descriptor.fset is not None or descriptor.fdel is not None):
        raise ValueError('native original monitor finite-float getter required')
    checker=result['property_source_check'];check=checker.function
    if (native_type(check) is not function_type or native_type(check.__name__) is not str
            or native_type(check.__module__) is not str or native_type(check.__qualname__) is not str
            or native_type(check.__code__.co_filename) is not str or check.__defaults__ is not None
            or check.__kwdefaults__ is not None or check.__closure__ is not None):
        raise ValueError('native original monitor property source checker required')
    origin_namespace=check.__globals__
    if origin_namespace.get('_origin_source_check') is not check or not checker.matches(check):
        raise ValueError('original monitor property source checker changed')
    # Reuse its original stdlib factory/IO identities; do not call a property,
    # an aliased Path.open, or any foreign stream to obtain source authority.
    factory=origin_namespace['_ORIGIN_PATH_FACTORY'];path_type=origin_namespace['_ORIGIN_CANONICAL_PATH_TYPE']
    io_module=origin_namespace['_ORIGIN_SOURCE_IO_MODULE'];opener=origin_namespace['_ORIGIN_SOURCE_IO_OPEN']
    filename=trend_module.__file__
    if (native_type(filename) is not str or native_type(factory) is not type
            or native_type(io_module) is not ModuleType or native_type(opener) is not native_type(_len)
            or vars(io_module).get('open') is not opener):
        raise ValueError('original native monitor property source reader required')
    source_path=factory(filename).resolve(strict=True)
    if (native_type(source_path) is not path_type
            or factory(getter.__code__.co_filename).resolve(strict=True)!=source_path
            or factory(result['host.heal_provisional_position'].function.__code__.co_filename).resolve(strict=True)!=source_path):
        raise ValueError('monitor property source is outside its original host module')
    with opener(str(source_path),'rb') as stream:
        if (native_type(stream) is not origin_namespace['_ORIGIN_SOURCE_BUFFERED']
                or native_type(stream.raw) is not origin_namespace['_ORIGIN_SOURCE_RAW']):
            raise ValueError('native bounded monitor property source stream required')
        raw=stream.read(2*1024*1024+1)
    if len(raw)>2*1024*1024:
        raise ValueError('monitor property source exceeds original bounded profile')
    verified,property_proof=check('core.trend_futures_bot',getter.__qualname__,trend_module,
        getter,source_path,raw,{},freeze_function)
    if (verified is not getter or not property_proof.matches(getter)
            or sys.modules.get('core.trend_futures_bot') is not trend_module
            or trend_module.__file__ is not filename
            or trend_namespace.get('_RuntimeFutrendCloseServices') is not services_class
            or services_namespace.get('finite_float_or_none') is not descriptor or descriptor.fget is not getter
            or origin_namespace.get('_origin_source_check') is not check or not checker.matches(check)):
        raise ValueError('monitor property source/owner changed during qualification')
    result['_descriptor_types']=_MONITOR_ROW_DESCRIPTOR_TYPES
    result['_services_property']=(services_class,services_namespace,services_bases,services_mro,slots,descriptor,property_proof)
    from types import MethodType
    result['_method_type']=MethodType
    result['_heads']=tuple(checks)
    result['_frame_type']=_MonitorRowFrame
    result['_frame_namespace']=tuple(_MonitorRowFrame.__dict__.items())
    graph_class=sys.modules['trading.original_close_capture'].__dict__['NativeCloseSession']
    result['_session_type']=graph_class
    result['_session_namespace']=tuple(graph_class.__dict__.items())
    import inspect
    exchange=inspect.getattr_static(owner,'ex',None)
    wrapper=sys.modules.get('bot_utils.thread_exchange')
    klass=wrapper.__dict__.get('ThreadLocalExchange') if native_type(wrapper) is ModuleType else None
    base=inspect.getattr_static(exchange,'_base',None) if klass is not None and native_type(exchange) is klass else exchange
    base_type=native_type(base)
    if native_type(base_type) is not type or native_type(base_type.__module__) is not str or native_type(base_type.__name__) is not str:
        raise ValueError('native monitor SDK class metadata required')
    parents=base_type.__mro__
    if type(parents)is not tuple or any(native_type(parent)is not type for parent in parents):
        raise ValueError('native monitor SDK MRO required')
    sdk={}
    for name in ('fetch_positions','fetch_order','fetch_my_trades','fetch_orders',
                 'fetch_open_orders','fetch_closed_orders','fetch_canceled_orders','request','fetch2'):
        for parent in parents:
            candidate=parent.__dict__.get(name)
            if candidate is not None:
                if (native_type(candidate) is function_type and native_type(candidate.__name__) is str
                        and native_type(candidate.__module__) is str and native_type(candidate.__qualname__) is str):
                    sdk[name]=(freeze_function(candidate),parent.__dict__)
                break
    from types import CodeType
    nested=[];pending=[result['service._find_order_by_client_id'].function.__code__]
    while pending:
        code=pending.pop();nested.append(code)
        pending.extend(c for c in code.co_consts if native_type(c) is CodeType)
    result['_find_codes']=tuple(nested)
    healer=result['host.heal_provisional_position'].function
    fallback_codes=[code for code in healer.__code__.co_consts
        if native_type(code) is CodeType and native_type(code.co_name) is str and code.co_name=='<lambda>']
    if (len(fallback_codes)!=1 or fallback_codes[0].co_argcount!=2
            or fallback_codes[0].co_posonlyargcount!=0 or fallback_codes[0].co_kwonlyargcount!=0
            or native_type(fallback_codes[0].co_varnames) is not tuple
            or any(native_type(name) is not str for name in fallback_codes[0].co_varnames)
            or fallback_codes[0].co_varnames!=('_ex','_symbol')
            or fallback_codes[0].co_freevars or fallback_codes[0].co_cellvars
            or len(fallback_codes[0].co_consts)!=2 or fallback_codes[0].co_consts[0] is not None
            or native_type(fallback_codes[0].co_consts[1]) is not float or fallback_codes[0].co_consts[1]!=0.0):
        raise ValueError('unique original provisional zero contract-size lambda required')
    result['_contract_size_fallback_code']=fallback_codes[0]
    result['_sdk_type']=native_type(base)
    result['_router_type']=klass
    from config.native_tls_policy import _PinnedSession
    result['_tls_session_type']=_PinnedSession
    result['_sdk_heads']=sdk
    from trading.original_context_capture import describe_context_factory
    factory=sys.modules['core.symbol_locks'].__dict__['close_lock']
    if (native_type(factory) is not function_type or native_type(factory.__name__) is not str
            or native_type(factory.__module__) is not str or native_type(factory.__qualname__) is not str
            or type(factory.__closure__) is not tuple or len(factory.__closure__)!=1
            or factory.__closure__[0].cell_contents is not result['lock_generator'].function):
        raise ValueError('native original monitor lock factory metadata required')
    result['_lock_binding']=describe_context_factory(factory,role='core.symbol_locks.close_lock')
    result['_entry_birth']=None
    if base_type.__module__=='ccxt.mexc' and base_type.__name__=='mexc':
        result['_entry_birth']=result['entry_birth'].function(base)
    return result


def _monitor_row_class_current(roles):
    (native_type,_len,_any,_zip,_error,_getattr,_str,_bool,entries,namespace,builtins,function_type)=_CREDENTIAL_CALLER_NATIVE
    for name,value in entries:
        if namespace.get(name,value) is not value or builtins.get(name) is not value:
            raise _error('monitor row native scalar dispatch changed')
    import sys
    abc_module,abc_namespace,abc_meta,abc_base,base_module,trend_module,host_classes=roles['_host_class_abi']
    if (sys.modules.get('abc') is not abc_module or abc_namespace.get('ABCMeta') is not abc_meta
            or abc_namespace.get('ABC') is not abc_base
            or sys.modules.get('core.futures_bot') is not base_module
            or sys.modules.get('core.trend_futures_bot') is not trend_module
            or native_type(abc_meta) is not type
            or native_type(abc_meta.__bases__) is not tuple or len(abc_meta.__bases__)!=1
            or abc_meta.__bases__[0] is not type or native_type(abc_base) is not abc_meta
            or vars(abc_meta).get('__getattribute__',type.__getattribute__) is not type.__getattribute__
            or vars(abc_meta).get('__setattr__',type.__setattr__) is not type.__setattr__
            or vars(abc_meta).get('__delattr__',type.__delattr__) is not type.__delattr__):
        raise ValueError('source-born monitor host metaclass changed')
    for owner,name,klass,module_name,class_namespace,bases,mro,slot_views in host_classes:
        # Held class identity and native metaclass precede class attribute reads.
        if owner.get(name) is not klass or native_type(klass) is not abc_meta:
            raise ValueError('source-born monitor host class alias changed')
        for parent,parent_meta,parent_namespace,slots in slot_views:
            if (native_type(parent) is not parent_meta
                    or any(parent_namespace.get(slot) is not value for slot,value in
                        zip(('__new__','__getattribute__','__setattr__'),slots,strict=True))):
                raise ValueError('source-born monitor host dispatch slot changed')
        if (native_type(class_namespace.get('__module__')) is not str
                or native_type(klass.__qualname__) is not str
                or native_type(klass.__name__) is not str
                or class_namespace['__module__']!=module_name or klass.__name__!=name
                or klass.__qualname__!=name
                or klass.__bases__ is not bases or klass.__mro__ is not mro):
            raise ValueError('source-born monitor host class metadata changed')
    if (vars(base_module).get('ABC') is not abc_base
            or vars(trend_module).get('FuturesBot') is not host_classes[0][2]):
        raise ValueError('source-born monitor host parent alias changed')
    static_type,property_type=roles['_descriptor_types']
    if roles['_descriptor_types'] is not _MONITOR_ROW_DESCRIPTOR_TYPES:
        raise ValueError('held monitor descriptor types changed')
    for name,value in (('staticmethod',static_type),('property',property_type)):
        if namespace.get(name,value) is not value or builtins.get(name) is not value:
            raise ValueError('native monitor descriptor dispatch changed')
    policy_namespace,aliases=roles['_position_size_aliases']
    if any(policy_namespace.get(name) is not value for name,value in aliases):
        raise ValueError('original monitor contract-size observer alias changed')
    services_class,services_namespace,services_bases,services_mro,slots,descriptor,getter=roles['_services_property']
    if (vars(trend_module).get('_RuntimeFutrendCloseServices') is not services_class
            or native_type(services_class) is not type
            or native_type(services_namespace.get('__module__')) is not str
            or native_type(services_class.__name__) is not str or native_type(services_class.__qualname__) is not str
            or services_namespace['__module__']!='core.trend_futures_bot'
            or services_class.__name__!='_RuntimeFutrendCloseServices'
            or services_class.__qualname__!='_RuntimeFutrendCloseServices'
            or services_class.__bases__ is not services_bases
            or services_class.__mro__ is not services_mro
            or any(services_namespace.get(name) is not None for name in slots)
            or services_namespace.get('finite_float_or_none') is not descriptor
            or native_type(descriptor) is not property_type or descriptor.fget is not getter.function
            or descriptor.fset is not None or descriptor.fdel is not None):
        raise ValueError('held native monitor services/property dispatch changed')
    function=getter.function
    if (native_type(function) is not function_type or native_type(function.__name__) is not str
            or native_type(function.__module__) is not str or native_type(function.__qualname__) is not str
            or native_type(function.__code__.co_filename) is not str or function.__globals__ is not vars(trend_module)
            or function.__name__!='finite_float_or_none' or function.__module__!='core.trend_futures_bot'
            or function.__qualname__!='_RuntimeFutrendCloseServices.finite_float_or_none'
            or function.__defaults__ is not None or function.__kwdefaults__ is not None or function.__closure__ is not None
            or not getter.matches(function)):
        raise ValueError('source-born monitor finite-float property changed')
    for held,links in roles['_heads']:
        function=held.function
        if (native_type(function) is not function_type or native_type(function.__name__) is not str
                or native_type(function.__module__) is not str or native_type(function.__qualname__) is not str
                or native_type(function.__code__.co_filename) is not str
                or function.__defaults__ is not None and native_type(function.__defaults__) is not tuple
                or function.__kwdefaults__ is not None and (native_type(function.__kwdefaults__) is not dict
                    or any(native_type(key) is not str for key in function.__kwdefaults__))
                or any(owner.get(name) is not value for owner,name,value in links)
                or not held.matches(function)):
            raise ValueError('source-born monitor row head changed')
    klass=roles['_frame_type']
    if (native_type(klass) is not type or klass is not _MonitorRowFrame
            or klass.__bases__!=(object,) or klass.__new__ is not object.__new__
            or len(klass.__dict__)!=len(roles['_frame_namespace'])
            or any(klass.__dict__.get(k) is not v for k,v in roles['_frame_namespace'])):
        raise ValueError('source-born monitor row frame class changed')
    graph=roles['_session_type']
    if (native_type(graph) is not type or graph.__bases__!=(object,) or graph.__new__ is not object.__new__
            or graph.__getattribute__ is not object.__getattribute__
            or graph.__setattr__ is not object.__setattr__
            or len(graph.__dict__)!=len(roles['_session_namespace'])
            or any(graph.__dict__.get(k) is not v for k,v in roles['_session_namespace'])):
        raise ValueError('source-born monitor graph class changed')


class _MonitorRowFrame:
    def __init__(self,host,function,args,kwargs,helper):
        import os
        self.host=host;self.roles=host._original_runtime_capture._monitor_row_roles
        self.function=function;self.args=args;self.process=os.getpid();self.exchange=host.ex;self.state=host.state;self.recorder=host._original_runtime_capture
        boundary=self.roles['row_boundary'].function
        if (helper.f_code is not boundary.__code__ or helper.f_globals is not boundary.__globals__
                or helper.f_locals.get('host') is not host or type(args) is not tuple
                or len(args)!=3 or args[0] is not host or type(args[1]) is not str
                or type(args[2]) is not dict or kwargs
                or function is not self.roles['host.monitor_row'].function):
            raise ValueError('original monitor row boundary required')
        self.frame=helper.f_back
        if not self.matches():raise ValueError('actual owned monitor row caller required')

    def matches(self):
        (_type,_len,_any,_zip,_error,_getattr,_str,_bool,entries,namespace,builtins,_fn)=_CREDENTIAL_CALLER_NATIVE
        for name,value in entries:
            if namespace.get(name,value) is not value or builtins.get(name) is not value:
                raise _error('monitor row native scalar dispatch changed')
        import os,sys
        roles=self.roles
        held=roles['row_class_check'];check=held.function
        if (_type(check) is not _fn or _type(check.__name__) is not _str
                or _type(check.__module__) is not _str or _type(check.__qualname__) is not _str
                or not held.matches(check)):return False
        check(roles)
        frame=self.frame;host=self.host;args=self.args;monitor=roles['monitor']
        method=_getattr(host,'_monitor_loop',None)
        trades=frame.f_locals.get('trades')
        if (_type(method) is not roles['_method_type'] or method.__self__ is not host
                or method.__func__ is not monitor.function or not monitor.matches(monitor.function)
                or frame.f_code is not monitor.function.__code__
                or frame.f_globals is not monitor.function.__globals__
                or frame.f_locals.get('self') is not host
                or frame.f_locals.get('base') is not args[1] or frame.f_locals.get('d') is not args[2]
                or _type(trades) is not dict or _len(trades)>32 or trades.get(args[1]) is not args[2]
                or _getattr(host,'_monitor_thread',None) is not threading.current_thread()
                or os.getpid()!=self.process or vars(host).get('ex') is not self.exchange
                or vars(host).get('state') is not self.state
                or vars(host).get('_original_runtime_capture') is not self.recorder
                or not self.recorder._owner_matches()):
            return False
        provisional=args[2].get('provisional');unverified=args[2].get('entry_price_unverified')
        if not (provisional is True or unverified is True):return False
        cursor=sys._getframe()
        try:
            for _ in range(64):
                if cursor is frame:return True
                if cursor is None:break
                cursor=cursor.f_back
            return False
        finally:del cursor


def invoke_original_monitor_row(host,function,args):
    (_type,_len,_any,_zip,_error,_getattr,_str,_bool,entries,namespace,builtins,_fn)=_CREDENTIAL_CALLER_NATIVE
    recorder=_getattr(host,'_original_runtime_capture',None)
    enabled=False
    try:
        for name,value in entries:
            if namespace.get(name,value) is not value or builtins.get(name) is not value:
                raise _error('monitor row native scalar dispatch changed')
        enabled=(_getattr(host,'simulation',None) is False and _type(recorder) is RuntimeCapture
            and recorder.private_ports and recorder.roster_mode=='actual_operands')
    except Exception:
        if _type(recorder) is RuntimeCapture:_note(recorder,'capture_failures')
    if not enabled:return function(*args)
    def facts():
        if _type(args) is not tuple or _len(args)!=3 or args[0] is not host:
            raise ValueError('original monitor row operands required')
        from trading.original_service_port_contract import _freeze
        frozen=_freeze({'symbol':args[1]+'/USDT:USDT','row':args[2]})
        if _len(canonical(frozen))>64*1024:raise ValueError('monitor row facts exceed bounded header')
        return frozen
    return invoke_original(host,'private_monitor_row',facts,function,args)


def monitor_row_session():
    """The separate monitor row context never masquerades as Recovery6."""
    native_type=_CREDENTIAL_CALLER_NATIVE[0]
    invocation=_RUNTIME.get()
    if native_type(invocation) is not _Invocation:
        from trading.original_close_capture import _CLOSE, NativeCloseSession
        session = _CLOSE.get()
        if session is None or native_type(session) is NativeCloseSession or session.family != 'monitor_row':
            return None
        if session.replay_mode is not True or not session.current():
            raise ValueError('offline monitor row left its bound execution scope')
        return session
    if json.loads(invocation.payload)['caller_kind']!='private_monitor_row':return None
    try:
        if not invocation.current():
            capture_failed(invocation)
            return None
        import sys
        module=sys.modules.get('trading.original_close_capture')
        # Its original class/method slots were checked by invocation.current().
        session=vars(module)['_CLOSE'].get()
        if (native_type(session) is invocation.monitor_row_frame.roles['_session_type']
                and native_type(session.family) is str and session.family=='monitor_row'
                and session.invocation is invocation and session.host is invocation.recorder.owner):
            return session
    except Exception:
        capture_failed(invocation)
    return None


def observe_original_monitor_row_call(host,service,function,args,kwargs=None):
    options={} if kwargs is None else kwargs
    invocation=_RUNTIME.get()
    session=monitor_row_session()
    if session is not None and session.replay_mode and session.host is not host:
        raise ValueError('offline monitor row received another host')
    if session is None or session.host is not host:
        if (type(invocation) is _Invocation and json.loads(invocation.payload)['caller_kind']=='private_monitor_row'):
            capture_failed(invocation)
            token=_RUNTIME.set(None)
            try:return function(*args,**options)
            finally:_RUNTIME.reset(token)
        return function(*args,**options)
    return session.invoke(service,function,args,options)


def qualify_monitor_row_target(session,service,function,graph_role,context,args,kwargs):
    """Held source roles and native metadata before any loaded matcher callback."""
    (_type,_len,_any,_zip,_error,_getattr,_str,_bool,entries,namespace,builtins,_fn)=_CREDENTIAL_CALLER_NATIVE
    for name,value in entries:
        if namespace.get(name,value) is not value or builtins.get(name) is not value:
            raise _error('monitor row native scalar dispatch changed')
    from trading.original_recovery_graph_contract import monitor_row_family
    if _type(service) is not _str or service not in monitor_row_family()['services']:
        raise ValueError('unsupported original monitor row service')
    guard=session.invocation.monitor_row_frame;roles=guard.roles
    if service in ('clock.monotonic_ns','clock.mexc_fair_price_final_monotonic'):
        _monitor_row_callsite(session,service,args,kwargs)
        return
    raw=function.__func__ if _type(function) is roles['_method_type'] else function
    if (_type(raw) is not _fn or _type(raw.__name__) is not _str
            or _type(raw.__module__) is not _str or _type(raw.__qualname__) is not _str
            or _type(raw.__code__.co_filename) is not _str
            or raw.__defaults__ is not None and _type(raw.__defaults__) is not tuple
            or raw.__kwdefaults__ is not None and (_type(raw.__kwdefaults__) is not dict
                or any(_type(key) is not _str for key in raw.__kwdefaults__))):
        raise ValueError('native monitor row target metadata required')
    if graph_role.startswith('context_'):
        if _type(context) is not dict or context.get('role')!='core.symbol_locks.close_lock':
            raise ValueError('monitor row context leaves its original lock')
        return
    selected=_monitor_row_callsite(session,service,args,kwargs) if graph_role!='root' else None
    if service=='service.futures_contract_size_or_none':
        if (_type(function) is not _fn or function is not selected
                or raw.__code__ is not roles['_contract_size_fallback_code']
                or raw.__globals__ is not roles['host.heal_provisional_position'].function.__globals__
                or raw.__name__!='<lambda>' or raw.__module__!='core.trend_futures_bot'
                or raw.__qualname__!='TrendFuturesBot._heal_provisional_position.<locals>.<lambda>'
                or raw.__defaults__ is not None or raw.__kwdefaults__ is not None or raw.__closure__ is not None):
            raise ValueError('original provisional zero lambda actual operand required')
        return
    if service.startswith('exchange.'):
        # Preserve the existing identity-only SDK/owned-Self and F4 credential
        # checks in NativeCloseSession. This is no new native transport grant.
        if _type(function) is not roles['_method_type']:
            raise ValueError('monitor SDK call requires its actual method receiver')
        return roles['sdk_snapshot'].function(session,service,function)
    held=roles[service]
    if held is None:raise ValueError('original monitor row role unavailable')
    if raw is not held.function or not held.matches(raw):
        raise ValueError('monitor row target differs from its held original source')
    if _type(function) is roles['_method_type']:
        owner=session.host.state if service=='state.get' else session.host
        if function.__self__ is not owner:
            raise ValueError('monitor row method borrows another owner')


def _monitor_sdk_snapshot(session,service,function):
    """Fresh ordinary SDK identity/alias/own-TLS lease; no source reads."""
    (_type,_len,_any,_zip,_error,_getattr,_str,_bool,entries,namespace,builtins,_fn)=_CREDENTIAL_CALLER_NATIVE
    for name,value in entries:
        if namespace.get(name,value)is not value or builtins.get(name)is not value:
            raise _error('monitor SDK native scalar dispatch changed')
    roles=session.invocation.monitor_row_frame.roles;guard=session.invocation.monitor_row_frame
    if _type(service)is not _str or not service.startswith('exchange.')or _type(function)is not roles['_method_type']:
        raise ValueError('exact ordinary monitor SDK method required')
    fair_price = service == 'exchange.fetch_mexc_fair_price'
    name = 'fetch2' if fair_price else service.split('.',1)[1]
    raw = function.__func__
    if name=='contractPrivateGetOrderExternalSymbolExternalOid':return None
    if (_type(raw)is not _fn or _type(raw.__name__)is not _str
            or _type(raw.__module__)is not _str or _type(raw.__qualname__)is not _str
            or _type(raw.__code__.co_filename)is not _str
            or raw.__defaults__ is not None and _type(raw.__defaults__)is not tuple
            or raw.__kwdefaults__ is not None and (_type(raw.__kwdefaults__)is not dict
                or any(_type(key)is not _str for key in raw.__kwdefaults__))
            or name not in roles['_sdk_heads']):raise ValueError('native monitor SDK metadata required')
    held,slots=roles['_sdk_heads'][name]
    receiver=function.__self__
    import inspect
    # The public Fair-Price route deliberately bypasses the signed instance wrapper.
    descriptor_owner = _type(receiver) if fair_price else receiver
    if(raw is not held.function or slots.get(name)is not raw
            or inspect.getattr_static(descriptor_owner,name,None)is not raw or not held.matches(raw)):
        raise ValueError('monitor SDK class/receiver alias differs')
    ex=guard.exchange;local=None;slot_map=None;tls_session=None;generation=0
    if 'scope_version'in session.invocation.recorder.scope:
        if _type(ex)is roles['_router_type']:
            local=inspect.getattr_static(ex,'_tls',None);generation=inspect.getattr_static(ex,'_clone_generation',None)
            if (_type(local)is not threading.local or _type(generation)is not int
                    or inspect.getattr_static(ex,'_closed',None)is not False):
                raise ValueError('monitor native router lease unavailable')
            slot_map=threading.local.__getattribute__(local,'__dict__')
            current=slot_map.get('clone_generation')
            if _type(current)is not int or current!=generation or slot_map.get('clone')is not receiver:
                raise ValueError('monitor SDK method lost its actual current clone')
        elif receiver is not ex:raise ValueError('monitor SDK method has another direct owner')
        tls_session=inspect.getattr_static(receiver,'session',None)
        if (_type(receiver)is not roles['_sdk_type']or _type(tls_session)is not roles['_tls_session_type']
                or tls_session.trust_env is not False):raise ValueError('monitor SDK TLS session differs')
    elif receiver is not ex:raise ValueError('legacy monitor software receiver differs')
    if fair_price and (local is None or session.invocation.recorder.scope['venue'] != 'mexc'):
        raise ValueError('Fair-Price requires the original native MEXC clone')
    return ex,local,slot_map,receiver,tls_session,raw,generation


def _validate_monitor_heal_state_leaf(evidence,record,parent):
    from trading.original_recovery_graph_contract import validate_monitor_heal_cas_request
    from trading.original_close_graph_contract import document_parts,document_plain_value
    inv=evidence['invocation'];before=validate_monitor_heal_cas_request(parent)
    if (canonical(parent['close_invocation'])!=canonical(inv)
            or evidence['caller_loaded']['binding_kind']!='function'
            or evidence['caller_loaded']['callable_role']!={'module':'core.trend_futures_bot','qualname':'TrendFuturesBot._monitor_heal_position'}
            or evidence['persistence_loaded']['binding_kind']!='function'
            or evidence['persistence_loaded']['callable_role']!={'module':'bot_utils.trade_state','qualname':'TradeState._persist_snapshot'}
            or canonical(record['generation'])!=canonical(parent['request']['state_generation'])):
        raise ValueError('monitor heal State acknowledgement loses its original root/CAS/writer')
    nodes,args,kwargs,_=document_parts(parent['document_before'])
    operands=nodes[args['document']]['items']
    base=inv['caller_facts']['symbol'].split('/')[0];snapshot=record['facts']['snapshot']
    if parent['request']['service']=='service.remove_with_restore_fields':
        if base in snapshot:
            row=snapshot[base];fragments=row.get('entry_basis_pending_closes') if type(row) is dict else None
            protected=(type(row) is dict and (bool(row.get('accounting_pending_partials'))
                or bool(fragments) and (type(fragments) is not list or bool(row.get('entry_price_unverified'))
                    or row.get('accounting_already_booked') is not True
                    or any(type(fragment) is not dict or fragment.get('staged') is not True
                        or index<len(fragments)-1 and fragment.get('accounted') is not True
                        for index,fragment in enumerate(fragments)))))
            if not protected or row.get('entry_id')!=before.get('entry_id'):
                raise ValueError('heal removal acknowledgement is neither removal nor original protected-debt noop')
    else:
        # The CAS validator above already binds the original State descriptor,
        # subject and expected row. Only its fields operand is plain DATA.
        fields=document_plain_value(parent['document_before'],operands[2])
        exact_basis=document_plain_value(parent['document_before'],kwargs).get('require_unchanged_row') is True
        row=snapshot.get(base)
        if (type(row) is not dict or row.get('entry_id')!=before.get('entry_id')
                or exact_basis and (row.get('buy_time')!=before.get('buy_time')
                                    or not fields.keys() <= row.keys())
                or any(canonical(row.get(key))!=canonical(value) for key,value in fields.items())):
            raise ValueError('heal acknowledgement differs from its exact State postimage')


def qualify_monitor_row_context(session,factory,args,kwargs,role,owner):
    nt,nf,ns=_CREDENTIAL_CALLER_NATIVE[0],_CREDENTIAL_CALLER_NATIVE[11],_CREDENTIAL_CALLER_NATIVE[6]
    if (nt(role) is not ns or role!='core.symbol_locks.close_lock' or owner is not None
            or nt(factory) is not nf or nt(factory.__name__) is not ns
            or nt(factory.__module__) is not ns or nt(factory.__qualname__) is not ns
            or type(factory.__closure__) is not tuple or len(factory.__closure__)!=1):
        raise ValueError('native original monitor lock metadata required')
    roles=session.invocation.monitor_row_frame.roles
    import sys
    parent=sys._getframe(2);native=roles['service.heal_entry_price_basis'].function
    try:
        if (parent.f_code is not native.__code__ or parent.f_globals is not native.__globals__
                or parent.f_locals.get('bot') is not session.host):
            raise ValueError('monitor lock lacks its actual original entry-basis caller')
    finally:del parent
    generator=factory.__closure__[0].cell_contents
    if (nt(generator) is not nf or nt(generator.__module__) is not ns
            or nt(generator.__qualname__) is not ns
            or generator is not roles['lock_generator'].function
            or not roles['lock_generator'].matches(generator)
            or not roles['_lock_binding'].matches(factory)):
        raise ValueError('original monitor lock factory changed')


def _monitor_row_callsite(session,service,args,kwargs):
    import sys
    roles=session.invocation.monitor_row_frame.roles
    skipped=('row_target','graph_begin','graph_invoke','row_call','recovery_call',
        'recovery_leaf','recovery_attribute','native_call','native_leaf','native_attribute')
    frame=sys._getframe(1)
    try:
        for _ in range(16):
            if frame is None:raise ValueError('monitor child callsite unavailable')
            if any(frame.f_code is roles[key].function.__code__ and frame.f_globals is roles[key].function.__globals__ for key in skipped):
                frame=frame.f_back
                continue
            break
        host=session.host;source=None
        for key in ('host.monitor_row','host.heal_provisional_position',
                'host.protect_unpriced_position','service.heal_entry_price_basis',
                'safe_positions','position_budget','position_size_policy','service.fetch_mexc_liquidation_mark'):
            function=roles[key].function
            if frame is not None and frame.f_code is function.__code__ and frame.f_globals is function.__globals__:
                source=key;break
        find=roles['service._find_order_by_client_id'].function
        if source is None and frame is not None and frame.f_globals is find.__globals__:
            if any(frame.f_code is code for code in roles['_find_codes']):
                while frame.f_code is not find.__code__:
                    frame=frame.f_back
                    if (frame is None or frame.f_globals is not find.__globals__
                            or not any(frame.f_code is code for code in roles['_find_codes'])):
                        raise ValueError('monitor lookup left its original nested helper')
                source='find'
        allowed={
            'host.monitor_row':('host.heal_provisional_position','host.protect_unpriced_position'),
            'host.heal_provisional_position':('service.heal_entry_price_basis','host.fetch_exchange_position',
                'service.update_many_if_current','service.remove_with_restore_fields','state.get'),
            'host.protect_unpriced_position':('service.fetch_open_position','host.C','host.monitor_close',
                'service.fetch_mexc_liquidation_mark'),
            'service.fetch_mexc_liquidation_mark':('clock.monotonic_ns','clock.mexc_fair_price_now_ms',
                'clock.mexc_fair_price_final_monotonic','service.try_consume_api_call','exchange.fetch_mexc_fair_price','service.record_api_error'),
            'safe_positions':('exchange.fetch_positions','service.record_api_error'),
            'position_budget':('service.try_consume_api_call',),
            'position_size_policy':('resolve.service.finite_float_or_none','service.finite_float_or_none',
                'resolve.host.ex','service.futures_contract_size_or_none'),
            'find':('service.try_consume_api_call','service.record_api_error','exchange.fetch_orders',
                'exchange.fetch_open_orders','exchange.fetch_closed_orders','exchange.fetch_canceled_orders',
                'exchange.fetch_my_trades','exchange.contractPrivateGetOrderExternalSymbolExternalOid'),
            'service.heal_entry_price_basis':('service.try_consume_api_call','exchange.fetch_order',
                'exchange.fetch_my_trades','service._find_order_by_client_id','service._order_client_id_matches',
                'service._order_from_recovery_trades','service._order_request_conflicts','service.fetch_open_position',
                'service.extract_or_estimate_futures_fee','service.normalize_pending_accounting_items',
                'state.get','service.strict_order_snapshot_equal','service.update_many_if_current',
                'resolve.host.ex','resolve.host.state')}
        if source is None or service not in allowed[source]:
            raise ValueError('monitor child did not originate at its actual closed source callsite')
        local=frame.f_locals
        if source=='position_size_policy':
            guard=session.invocation.monitor_row_frame;parent=frame.f_back
            wrapper=roles['position_size'].function;healer=roles['host.heal_provisional_position'].function
            if (type(kwargs) is not dict or local.get('host') is not host or local.get('row') is not guard.args[2]
                    or type(local.get('full')) is not str or local['full']!=guard.args[1]+'/USDT:USDT'
                    or type(local.get('services')) is not roles['_services_property'][0]
                    or parent is None or parent.f_code is not wrapper.__code__ or parent.f_globals is not wrapper.__globals__
                    or parent.f_locals.get('self') is not host or parent.f_locals.get('row') is not local['row']
                    or parent.f_locals.get('services') is not local['services']
                    or parent.f_locals.get('_fallback_reader') is not local.get('_fallback_reader')
                    or parent.f_back is None or parent.f_back.f_code is not healer.__code__
                    or parent.f_back.f_globals is not healer.__globals__
                    or parent.f_back.f_locals.get('self') is not host or parent.f_back.f_locals.get('d') is not local['row']):
                raise ValueError('monitor contract-size helper left its actual host/row/services caller')
            if service=='resolve.service.finite_float_or_none':
                if (type(args) is not tuple or len(args)!=2 or args[0] is not local['services']
                        or type(args[1]) is not str or args[1]!='finite_float_or_none' or kwargs):
                    raise ValueError('monitor finite-float getter is not its actual services property')
            elif service=='resolve.host.ex':
                if (type(args) is not tuple or len(args)!=3 or args[0] is not host
                        or type(args[1]) is not str or args[1]!='ex' or args[2] is not None or kwargs):
                    raise ValueError('monitor contract-size venue read lost its actual host/default')
            elif service=='service.futures_contract_size_or_none':
                if (type(args) is not tuple or len(args)!=2 or args[0] is not guard.exchange
                        or args[1] is not local['full'] or kwargs):
                    raise ValueError('monitor zero fallback lost its actual exchange/symbol')
                return local['_fallback_reader']
            else:
                expected=local['raw_value'] if 'raw_value' in local else local.get('candidate')
                if type(args) is not tuple or len(args)!=1 or kwargs or args[0] is not expected:
                    raise ValueError('monitor finite-float operand differs from its actual helper branch')
        elif source=='position_budget':
            parent=frame.f_back
            positions=roles['safe_positions'].function
            if (parent is None or parent.f_code is not positions.__code__
                    or parent.f_globals is not positions.__globals__
                    or parent.f_locals.get('ex') is not session.invocation.monitor_row_frame.exchange
                    or local.get('_monitor_position_session') is not session
                    or type(args) is not tuple or len(args)!=1
                    or args[0] is not parent.f_locals.get('endpoint')
                    or type(kwargs) is not dict
                    or kwargs != {'critical':parent.f_locals.get('critical'),'return_reservation':True}):
                raise ValueError('monitor budget lost its actual position request')
        elif source=='service.fetch_mexc_liquidation_mark':
            from trading.original_service_port_capture import current_port
            invocation=session.invocation
            guard=invocation.monitor_row_frame
            parent=current_port(invocation)
            if (parent is None or parent.request_event()['request']['service'] != source
                    or local.get('monitor_session') is not session or local.get('ex') is not guard.exchange
                    or local.get('symbol') != guard.args[1]+'/USDT:USDT'):
                raise ValueError('Fair-Price leaf left its original monitor request')
            if service=='service.try_consume_api_call':
                if (args != (local.get('endpoint'),) or kwargs is not local.get('budget_options')
                        or kwargs.get('deadline_monotonic') is not local.get('deadline')):
                    raise ValueError('Fair-Price reservation lost its actual deadline')
            elif service=='service.record_api_error':
                if (len(args)!=2 or args[0] is not local.get('endpoint')
                        or args[1] is not local.get('reservation') or kwargs):
                    raise ValueError('Fair-Price error lost its actual reservation')
            elif service=='exchange.fetch_mexc_fair_price':
                if (args is not local.get('reader_args') or kwargs is not local.get('reader_options')):
                    raise ValueError('Fair-Price SDK call lost its actual request operands')
            elif args or kwargs:
                raise ValueError('Fair-Price clock takes no operands')
        elif source in ('safe_positions','find'):
            if local.get('ex') is not session.invocation.monitor_row_frame.exchange:
                raise ValueError('monitor position/order lookup borrowed another exchange')
        elif local.get('self',local.get('bot')) is not host:
            raise ValueError('monitor child source belongs to another host')
        if service == 'host.monitor_close' and kwargs:
            from trading.original_service_port_capture import current_port
            guard = session.invocation.monitor_row_frame
            parent = current_port(session.invocation)
            quote = local.get('quote')
            deadline = local.get('protective_mark_deadline')
            if (type(args) is not tuple or len(args) != 3 or args[0] != guard.args[1]
                    or args[1] is not guard.args[2] or args[1] is not local.get('row')
                    or args[2] != local.get('reason') or kwargs is not local.get('options')
                    or set(kwargs) != {'protective_mark_deadline'}
                    or type(quote) is not tuple or len(quote) != 2 or quote[1] is not deadline
                    or kwargs['protective_mark_deadline'] is not deadline
                    or parent is None or parent.request_event()['request']['service'] != source):
                raise ValueError('monitor close lost its actual Fair-Price operand')
        if service=='service.update_many_if_current':
            basis=source=='service.heal_entry_price_basis'
            expected=local.get('current') if basis else local.get('d')
            exact_basis=set(kwargs)=={'require_unchanged_row'} and kwargs['require_unchanged_row'] is True
            if (type(args) is not tuple or len(args)!=4 or args[0] is not host.state
                    or args[2] is not local.get('fields') or args[3] is not expected
                    or (not exact_basis if basis else bool(kwargs))):
                raise ValueError('monitor State CAS is not its actual computed fields/expected snapshot')
        if service=='service.remove_with_restore_fields' and kwargs.get('expected_row') is not local.get('d'):
            raise ValueError('monitor removal borrowed another expected row')
    finally:del frame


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
_MONITOR_ROW_DESCRIPTOR_TYPES=(_credential_builtins.staticmethod,_credential_builtins.property)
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
