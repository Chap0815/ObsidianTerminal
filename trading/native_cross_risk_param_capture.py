"""Explicit DEV observations of original CROSS bot_params COMMIT returns.

No setter, transaction, apply authority or durable journal is created here.
The prior read is NOT the native UPSERT before-image. A new current-call ACK
never asserts the first historical commit of this apply/phase, including retry.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import ast
import hashlib
import importlib
import inspect
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time
from types import BuiltinMethodType, MethodType
from uuid import uuid4
from weakref import WeakKeyDictionary, ref

from trading.original_persistence_receipts import canonical, digest

_ACTIVE = ContextVar('native_cross_risk_param_capture', default=None)
_SEAL = object()
_SESSIONS, _TICKETS, _OBSERVATIONS = WeakKeyDictionary(), WeakKeyDictionary(), WeakKeyDictionary()
_MAX_EVENTS, _MAX_OBSERVATIONS, _MAX_BYTES = 256, 128, 4 * 1024 * 1024
_KEY = ('CROSS', 'REBALANCE_STATE_V2')
_COLUMNS = ('id', 'bot_name', 'param_name', 'param_value', 'updated_at', 'reason')
_FLAGS = dict(native_current_call_commit_return_verified=True,
    native_first_historical_commit_ack_verified=False, apply_authority_created=False,
    source_authority_verified=False, account_truth_verified=False,
    cash_label_qualified=False, serving_authorized=False)
_ROLES = (
    ('core.database', 'set_param'),
    ('core.cross_bot', 'CrossBot._begin_cross_risk_apply'),
    ('core.cross_bot', 'CrossBot._finish_cross_risk_apply'),
    ('core.cross_bot', 'CrossBot._cross_risk_entry_allowed'),
    ('core.cross_bot', 'CrossBot._cross_risk_scope'),
    ('core.cross_bot', '_decode_rebalance_state'),
    ('trading.native_finance_journal', 'inspect_native_finance_journal'),
    ('trading.native_finance_journal', '_cap'),
    ('trading.native_finance_journal', '_identity'),
    ('trading.original_feature_observation', '_sample'),
)
_ROLES = _ROLES + (('trading.native_cross_rebalance_cas_capture', 'prepare'), ('trading.native_cross_rebalance_cas_capture', 'attach'), ('trading.native_cross_rebalance_cas_capture', 'begin'), ('trading.native_cross_rebalance_cas_capture', 'acknowledge'), ('trading.native_cross_rebalance_cas_capture', 'release'), ('trading.native_cross_rebalance_cas_capture', 'validate'), ('trading.native_cross_rebalance_cas_capture', '_frame'), ('trading.native_cross_rebalance_cas_capture', '_post'), ('trading.native_cross_rebalance_cas_capture', '_origins'), ('trading.native_cross_risk_param_capture', 'prepare_native_cross_risk_cas_commit'), ('trading.native_cross_risk_param_capture', 'attach_native_cross_risk_cas_effect'), ('trading.native_cross_risk_param_capture', 'begin_native_cross_risk_cas_commit'), ('trading.native_cross_risk_param_capture', 'acknowledge_native_cross_risk_cas_commit'), ('trading.native_cross_risk_param_capture', 'release_native_cross_risk_cas_commit'))

_HOOKS = {stage: stage + '_native_cross_risk_param_commit'
    for stage in ('prepare', 'begin', 'acknowledge', 'abort', 'release')}
_HOOKS['attach'] = 'attach_native_cross_risk_param_effect'
_SQL = '''INSERT INTO bot_params (bot_name, param_name, param_value, updated_at, reason)
    VALUES (?, ?, ?, ?, ?) ON CONFLICT(bot_name, param_name) DO UPDATE SET
    param_value = excluded.param_value, updated_at = excluded.updated_at, reason = excluded.reason'''


class _Token:
    __slots__ = ('__weakref__',)
    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('native CROSS parameter capture token required')
        return super().__new__(cls)
    def __copy__(self):
        raise TypeError('native CROSS parameter tokens cannot be copied')
    def __deepcopy__(self, memo):
        raise TypeError('native CROSS parameter tokens cannot be copied')
    def __reduce_ex__(self, protocol):
        raise TypeError('native CROSS parameter tokens cannot be serialized')


class NativeCrossRiskParamSession(_Token): pass
class NativeCrossRiskParamTicket(_Token): pass
class NativeCrossRiskParamCommitObservation(_Token): pass


@dataclass(frozen=True, slots=True)
class NativeCrossRiskParamFacts:
    canonical_bytes: bytes
    def to_native(self):
        return json.loads(self.canonical_bytes)


def _event(state, stage, error=None):
    if len(state['events']) >= _MAX_EVENTS:
        state['overflow'] = True
        return
    state['events'].append(dict(stage=stage,
        error_type=None if error is None else type(error).__name__))


def _note(primary, text, error):
    try:
        primary.add_note(text + type(error).__name__)
    except BaseException:
        pass


def _origins():
    from trading.native_training_qualification import _origin
    compiled = {}; result = {}
    for role in _ROLES:
        result[role] = _origin(*role, compiled=compiled)
    return result


def _sources(state):
    for (module_name, path), (function, binding) in state['roles'].items():
        current = importlib.import_module(module_name)
        for part in path.split('.'):
            current = getattr(current, part)
        if current is not function or not binding.matches(current):
            raise ValueError('native CROSS parameter source role changed')


def _sample(state):
    _sources(state)
    return state['roles'][('trading.original_feature_observation', '_sample')][0]()[0]


def _state(session):
    if type(session) is not NativeCrossRiskParamSession or session not in _SESSIONS:
        raise ValueError('own native CROSS parameter session required')
    state = _SESSIONS[session]
    if (state['pid'], state['thread']) != (os.getpid(), threading.get_ident()):
        raise ValueError('native CROSS parameter actor changed')
    return state


def _current(state):
    if state['closed'] or _ACTIVE.get() is not state['session']():
        raise ValueError('native CROSS parameter session is not active')
    if not time.monotonic() < state['deadline']:
        raise TimeoutError('native CROSS parameter observation deadline')
    host, scope = state['host'], state['scope']
    if (host.BOT_NAME != 'CROSS' or type(host.simulation) is not bool
            or host.simulation != (scope['mode'] == 'SIM')
            or host.ex is not state['exchange'] or host.ex.id != scope['venue']):
        raise ValueError('native CROSS parameter host differs')
    _sources(state)


def _targets(connection, execute=None, commit=None):
    for name, expected, supplied in (('execute', sqlite3.Connection.execute, execute),
                                      ('commit', sqlite3.Connection.commit, commit),
                                      ('cursor', sqlite3.Connection.cursor, None)):
        actual = getattr(connection, name)
        if (inspect.getattr_static(type(connection), name) is not expected
                or type(actual) is not BuiltinMethodType or actual.__self__ is not connection
                or actual.__name__ != name
                or supplied is not None and (type(supplied) is not BuiltinMethodType
                    or supplied.__self__ is not connection or supplied.__name__ != name
                    or supplied != actual)):
            raise ValueError('native original SQLite parameter target required')
    if connection.row_factory is not None and connection.row_factory is not sqlite3.Row:
        raise ValueError('native parameter row factory required')


def _sites(state):
    function = state['roles'][('core.database', 'set_param')][0]
    raw = Path(function.__code__.co_filename).read_bytes()
    if len(raw) > 2 * 1024 * 1024:
        raise ValueError('bounded original parameter source required')
    module = ast.parse(raw, filename=function.__code__.co_filename)
    functions = [node for node in module.body if type(node) is ast.FunctionDef and node.name == 'set_param']
    if len(functions) != 1:
        raise ValueError('unique original parameter setter required')
    found = {}; effects = []; commits = []; confirmed = []
    for node in ast.walk(functions[0]):
        if (type(node) is ast.Assign and type(node.value) is ast.Constant and node.value.value is True
                and any(type(target) is ast.Name and target.id == '_native_param_committed' for target in node.targets)):
            confirmed.append(node.lineno)
        if type(node) is not ast.Call:
            continue
        if type(node.func) is ast.Attribute and node.func.attr in _HOOKS.values():
            stage = next(key for key, value in _HOOKS.items() if value == node.func.attr)
            if stage in found:
                raise ValueError('ambiguous original parameter hook')
            found[stage] = (node.lineno, node.end_lineno)
        if type(node.func) is ast.Name and node.func.id == '_native_param_execute':
            if (len(node.args) != 2 or type(node.args[0]) is not ast.Constant
                    or type(node.args[0].value) is not str
                    or ' '.join(node.args[0].value.split()) != ' '.join(_SQL.split())
                    or type(node.args[1]) is not ast.Name or node.args[1].id != '_native_param_values'):
                raise ValueError('original parameter SQL or operands changed')
            effects.append(node.lineno)
        if type(node.func) is ast.Name and node.func.id == '_native_param_commit':
            if node.args or node.keywords:
                raise ValueError('original native COMMIT call shape differs')
            commits.append(node.lineno)
    if set(found) != set(_HOOKS) or len(effects) != 1 or len(commits) != 1 or len(confirmed) != 1:
        raise ValueError('complete original parameter hook seam required')
    if not found['prepare'][0] < effects[0] < found['attach'][0] < found['begin'][0] < commits[0] < confirmed[0] < found['acknowledge'][0]:
        raise ValueError('original parameter effect hook order differs')
    cache_blocks = [node for node in ast.walk(functions[0]) if type(node) is ast.With
        and any(type(item.context_expr) is ast.Name and item.context_expr.id == '_PARAM_CACHE_LOCK' for item in node.items)]
    if len(cache_blocks) != 1:
        raise ValueError('original parameter cache/COMMIT block differs')
    body = cache_blocks[0].body
    commit_index = next((index for index, node in enumerate(body) if node.lineno == commits[0]), None)
    if (commit_index is None or commit_index + 2 >= len(body)
            or body[commit_index + 1].lineno != confirmed[0]
            or type(body[commit_index + 2]) is not ast.If
            or not any(type(node) is ast.Call and type(node.func) is ast.Attribute
                       and node.func.attr == _HOOKS['acknowledge'] for node in ast.walk(body[commit_index + 2]))):
        raise ValueError('COMMIT/return marker/ACK must be adjacent original statements')
    return found


def _frame(state, stage):
    function = state['roles'][('core.database', 'set_param')][0]
    frame = sys._getframe(2)
    if (frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
            or frame.f_locals.get('conn') is not state['connection']
            or not state['sites'][stage][0] <= frame.f_lineno <= state['sites'][stage][1]):
        raise ValueError('actual original parameter hook frame required')
    return frame


def _params(values):
    if type(values) is not tuple or len(values) != 5 or values[:2] != _KEY:
        raise ValueError('exact original CROSS five SQL operands required')
    if any(type(v) is not str for v in values):
        raise ValueError('original parameter operands must be text')
    if (not values[2] or len(values[2].encode('utf8')) > 65536
            or not 0 < len(values[3]) <= 64 or len(values[4]) > 500):
        raise ValueError('bounded original CROSS parameter operands required')
    return values


def _phase(state, frame, values):
    caller = frame.f_back; host = state['host']
    for phase, name in (('begin', 'CrossBot._begin_cross_risk_apply'),
                         ('finish', 'CrossBot._finish_cross_risk_apply')):
        function, binding = state['roles'][('core.cross_bot', name)]
        if caller.f_code is function.__code__ and caller.f_globals is function.__globals__:
            break
    else:
        raise ValueError('direct original CROSS begin/finish caller required')
    local = caller.f_locals
    if local.get('self') is not host:
        raise ValueError('original CROSS parameter host frame differs')
    decode = state['roles'][('core.cross_bot', '_decode_rebalance_state')][0]
    decode(values[2])
    payload = json.loads(values[2])
    scope_fn = state['roles'][('core.cross_bot', 'CrossBot._cross_risk_scope')][0]
    if payload['risk']['scope'] != scope_fn(host):
        raise ValueError('original CROSS risk scope differs')
    if phase == 'begin':
        operation_id = local['operation_id']; pending = payload['risk']['pending']
        target = local['target_payload']
        if (values[2] != local['raw'] or values[4] != 'cross risk apply intent'
                or pending is None or pending['id'] != operation_id
                or pending['target_sha256'] != hashlib.sha256(target.encode('utf8')).hexdigest()
                or canonical(local['pending_risk']) != canonical(host._cross_risk_evidence)):
            raise ValueError('actual original CROSS apply intent differs')
        operation_kind = pending['kind']
    else:
        from core.cross_bot import _CrossApplyAuthority
        authority = local['authority']; unchanged = local['unchanged']
        allowed = state['roles'][('core.cross_bot', 'CrossBot._cross_risk_entry_allowed')][0]
        if type(authority) is not _CrossApplyAuthority or type(unchanged) is not bool or not allowed(host, authority):
            raise ValueError('actual original CROSS finish authority absent')
        operation_id = authority.operation_id; target = authority.target_payload
        operation_kind = host._cross_risk_evidence['pending']['kind']
        if (values[2] != local['payload'] or payload['risk']['pending'] is not None
                or values[4] != ('cross risk intent cleared without mutation' if unchanged else 'cross risk apply committed')):
            raise ValueError('actual original CROSS finish payload differs')
        if unchanged:
            phase = 'unchanged_finish'
        elif values[2] != target:
            raise ValueError('actual original CROSS target bytes differ')
    from trading.native_finance_receipt_contract import _hex
    _hex(operation_id, 32)
    return dict(phase=phase, apply_operation_id=operation_id, operation_kind=operation_kind,
        target_payload_sha256=hashlib.sha256(target.encode('utf8')).hexdigest(),
        caller_loaded=dict(module='core.cross_bot', qualname=name, manifest_sha256=binding.sha256))


def _read(state, body):
    """Own only our cursors/config restoration; NEVER BEGIN/COMMIT/ROLLBACK."""
    from trading import expectancy_artifact_store as owners
    connection = state['connection']
    if id(connection) in owners._OWNERS:
        raise ValueError('existing native cursor owner cannot be adopted')
    owner = owners._new_owner(connection)
    owner['finance_backend_owner'] = True  # existing generic shutdown/drain seam
    owner['cross_param_capture_state'] = id(state)
    tracked = owners._TrackedConnection(connection, owner)
    previous_timeout = None; primary = None
    def rows(sql, parameters=(), bound=8):
        cursor = owners._sql(connection, state['deadline'], sql, parameters)
        return cursor._fetch(lambda: cursor.cursor.fetchmany(bound))
    try:
        previous_timeout = tracked.execute('PRAGMA busy_timeout').fetchone()[0]
        return body(rows)
    except BaseException as error:
        primary = error
        raise
    finally:
        errors = []
        try:
            owners._close_cursors(owner)
        except BaseException as error:
            errors.append(error)
        if previous_timeout is not None:
            try:
                tracked.execute(f'PRAGMA busy_timeout={previous_timeout}').close()
            except BaseException as error:
                errors.append(error)
        try:
            owners._cleanup_owned(connection, owner)
        except BaseException as error:
            errors.append(error)
        if errors:
            owner['retained'] = True
            state['retained_owner'] = owner
            state['retained_timeout'] = previous_timeout
            if primary is not None:
                for error in errors:
                    _note(primary, 'CROSS parameter observer cursor retained: ', error)
            else:
                for error in errors[1:]:
                    errors[0].add_note('Additional CROSS parameter cleanup: '+type(error).__name__)
                raise errors[0]
        else:
            owners._OWNERS.pop(id(connection), None)


def _projection(rows):
    databases = [tuple(row) for row in rows('PRAGMA database_list', bound=4)]
    names = [row[1] for row in databases]
    if names.count('main') != 1 or len(names) != len(set(names)) or any(n not in ('main', 'temp') for n in names):
        raise ValueError('CROSS parameter attached namespace unverified')
    if 'temp' in names and rows("SELECT 1 FROM temp.sqlite_master WHERE (type IN ('table','view') AND name COLLATE NOCASE='bot_params') OR (type='trigger' AND tbl_name COLLATE NOCASE='bot_params') LIMIT 1"):
        raise ValueError('CROSS parameter TEMP shadow or trigger')
    table = [tuple(row) for row in rows("SELECT type,rootpage,CASE WHEN length(sql)<=8192 THEN sql END FROM main.sqlite_master WHERE name='bot_params' LIMIT 2")]
    if (len(table) != 1 or table[0][0] != 'table' or type(table[0][1]) is not int
            or table[0][1] <= 0 or type(table[0][2]) is not str):
        raise ValueError('native main.bot_params table required')
    if rows("SELECT 1 FROM main.sqlite_master WHERE type='trigger' AND tbl_name='bot_params' LIMIT 1"):
        raise ValueError('foreign CROSS parameter trigger')
    columns = [tuple(row) for row in rows('PRAGMA main.table_info(bot_params)')]
    expected = [(0,'id','INTEGER',0,None,1), (1,'bot_name','TEXT',1,None,0),
        (2,'param_name','TEXT',1,None,0), (3,'param_value','TEXT',1,None,0),
        (4,'updated_at','TEXT',1,None,0), (5,'reason','TEXT',0,None,0)]
    if columns != expected:
        raise ValueError('original parameter table shape differs')
    indexes = [tuple(row) for row in rows('SELECT seq,CASE WHEN length(name)<=128 THEN name END,"unique",origin,partial FROM pragma_index_list(\'bot_params\',\'main\') LIMIT 9', bound=9)]
    unique = [row for row in indexes if row[2] == 1]
    if (len(indexes) >= 9 or any(type(row[1]) is not str for row in indexes)
            or len(unique) != 1 or unique[0][3:] != ('u', 0)):
        raise ValueError('original parameter unique identity differs')
    name = unique[0][1]
    if (type(name) is not str or not name.startswith('sqlite_autoindex_bot_params_')
            or not name.removeprefix('sqlite_autoindex_bot_params_').isascii()
            or not name.removeprefix('sqlite_autoindex_bot_params_').isdigit()):
        raise ValueError('native parameter autoindex required')
    info = [tuple(row) for row in rows(f'PRAGMA main.index_info("{name}")')]
    if info != [(0,1,'bot_name'),(1,2,'param_name')]:
        raise ValueError('native parameter key identity differs')
    byte_sum = '+'.join(f'COALESCE(length(CAST({column} AS BLOB)),0)' for column in _COLUMNS)
    selected = ','.join(f'CASE WHEN ({byte_sum})<=131072 THEN {column} END' for column in _COLUMNS)
    values = [tuple(row) for row in rows('SELECT '+selected+' FROM main.bot_params WHERE bot_name=? AND param_name=? LIMIT 2', _KEY, bound=2)]
    if len(values) > 1:
        raise ValueError('ambiguous original parameter key')
    current = None
    if values:
        value = values[0]
        if type(value[0]) is not int or value[0] <= 0 or any(type(v) is not str for v in value[1:5]) or value[5] is not None and type(value[5]) is not str:
            raise ValueError('oversized or invalid original parameter row')
        current = dict(zip(_COLUMNS, value))
    return dict(table_fingerprint=digest(dict(table=table, columns=columns, indexes=indexes, unique=info)), row=current)


def _registration(state):
    function = state['roles'][('trading.native_finance_journal', 'inspect_native_finance_journal')][0]
    facts = function(state['capability'], connection=state['connection']).to_native()
    for key in ('generation_id', 'registration_ref', 'registry_namespace_sha256', 'database_identity', 'registry_identity'):
        if key in state['registration'] and canonical(facts[key]) != canonical(state['registration'][key]):
            raise ValueError('native CROSS parameter physical generation changed')
    return facts


@contextmanager
def native_cross_risk_param_capture_session(host, *, connection, journal_capability, expected_scope, deadline):
    from trading.native_finance_receipt_contract import _scope
    if _ACTIVE.get() is not None or not isinstance(connection, sqlite3.Connection) or connection.in_transaction:
        raise ValueError('one idle native CROSS parameter session required')
    if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= time.monotonic():
        raise ValueError('finite future CROSS parameter deadline required')
    scope = json.loads(canonical(expected_scope)); _scope(scope)
    if scope['bot'] != 'CROSS' or scope['market_type'] != 'swap':
        raise ValueError('explicit CROSS swap scope required')
    session = NativeCrossRiskParamSession(_SEAL)
    state = dict(session=ref(session), pid=os.getpid(), thread=threading.get_ident(),
        host=host, exchange=host.ex, scope=scope, connection=connection, capability=journal_capability,
        deadline=deadline, roles=_origins(), registration={}, closed=False, overflow=False,
        tickets=[], observations=[], events=[], bytes=0, retained_owner=None, retained_timeout=None)
    _SESSIONS[session] = state
    active = _ACTIVE.set(session)
    try:
        _current(state); _targets(connection)
        state['sites'] = _sites(state); state['registration'] = _registration(state)
        cap_state = state['roles'][('trading.native_finance_journal', '_cap')][0](journal_capability, connection)
        state['main_path'] = cap_state['main_path']
        yield session
    finally:
        primary = sys.exception(); interruption = None
        for ticket in tuple(state['tickets']):
            try:
                release_native_cross_risk_param_commit(ticket, _session_cleanup=True)
            except BaseException as error:
                _event(state, 'release_unavailable', error)
                if primary is not None:
                    _note(primary, 'CROSS parameter capture release: ', error)
                elif not isinstance(error, Exception) and interruption is None:
                    interruption = error
        try:
            drain_native_cross_risk_param_capture(session)
        except BaseException as error:
            _event(state, 'cleanup_unconfirmed', error)
            if primary is not None:
                _note(primary, 'CROSS parameter observer cleanup: ', error)
            elif not isinstance(error, Exception) and interruption is None:
                interruption = error
        state['closed'] = True; _ACTIVE.reset(active)
        if primary is None and interruption is not None:
            raise interruption


def _ticket(ticket):
    if type(ticket) is not NativeCrossRiskParamTicket or ticket not in _TICKETS:
        raise ValueError('own current CROSS parameter ticket required')
    value = _TICKETS[ticket]; state = _state(value['session']())
    return value, state


def _hook_ticket(ticket):
    try:
        return _ticket(ticket)
    except Exception:
        # An optional stale/foreign observer must not replace original SQL.
        return None


def prepare_native_cross_risk_param_commit(connection, actual_params):
    session = _ACTIVE.get()
    if session is None:
        return None
    try:
        state = _state(session)
    except Exception:
        return None
    if state['overflow'] or len(state['tickets']) >= 8:
        return None
    try:
        _current(state)
        if state['connection'] is not connection or connection.in_transaction:
            raise ValueError('original parameter call must start with its idle connection')
        frame = _frame(state, 'prepare'); values = _params(actual_params)
        if frame.f_locals.get('_native_param_values') is not actual_params:
            raise ValueError('actual original five-tuple required')
        _targets(connection, frame.f_locals.get('_native_param_execute'))
        phase = _phase(state, frame, values); registration = _registration(state)
        start = time.monotonic_ns(); clock = _sample(state)
        prior = _read(state, _projection)
        prior_after = _sample(state); prior_end = time.monotonic_ns()
        prior_span = dict(monotonic_before_ns=start, monotonic_after_ns=prior_end,
            capture_before=clock, capture_after=prior_after, first_commit_ack=False)
        ticket = NativeCrossRiskParamTicket(_SEAL)
        value = dict(session=ref(session), frame=frame, values=values, phase=phase, registration=registration,
            prior=prior, prior_span=prior_span, changes_before=connection.total_changes,
            attached=False, begun=False, acknowledged=False, unavailable=False)
        _TICKETS[ticket] = value; state['tickets'].append(ticket)
        _event(state, 'prepared')
        return ticket
    except Exception as error:
        _event(state, 'prepare_unavailable', error)
        return None


def attach_native_cross_risk_param_effect(ticket, cursor):
    if ticket is None:
        return
    resolved = _hook_ticket(ticket)
    if resolved is None:
        return
    value, state = resolved
    try:
        _current(state); frame = _frame(state, 'attach'); connection = state['connection']
        if (frame is not value['frame'] or frame.f_locals.get('_native_param_capture') is not ticket
                or frame.f_locals.get('_native_param_cursor') is not cursor
                or type(cursor) is not sqlite3.Cursor or cursor.connection is not connection
                or cursor.rowcount != 1 or not connection.in_transaction
                or connection.total_changes - value['changes_before'] != 1):
            raise ValueError('exact original parameter SQLite effect required')
        _targets(connection, frame.f_locals.get('_native_param_execute'))
        current = _read(state, _projection)
        if current['table_fingerprint'] != value['prior']['table_fingerprint'] or current['row'] is None:
            raise ValueError('native parameter target changed')
        row = current['row']; values = value['values']
        if canonical([row[k] for k in _COLUMNS[1:]]) != canonical(values):
            raise ValueError('native parameter SQL effect differs')
        value['effect'] = current; value['attached'] = True
        _event(state, 'effect_attached')
    except Exception as error:
        value['unavailable'] = True; _event(state, 'attach_unavailable', error)


def begin_native_cross_risk_param_commit(ticket):
    if ticket is None:
        return
    resolved = _hook_ticket(ticket)
    if resolved is None:
        return
    value, state = resolved
    try:
        _current(state); frame = _frame(state, 'begin')
        if frame is not value['frame'] or not value['attached'] or value['unavailable']:
            raise ValueError('original parameter effect unavailable')
        _targets(state['connection'], frame.f_locals['_native_param_execute'], frame.f_locals['_native_param_commit'])
        if not state['connection'].in_transaction:
            raise ValueError('original parameter transaction already ended')
        value['commit_before_ns'] = time.monotonic_ns(); value['commit_before'] = _sample(state)
        value['begun'] = True
    except Exception as error:
        value['unavailable'] = True; _event(state, 'begin_unavailable', error)


def acknowledge_native_cross_risk_param_commit(ticket):
    if ticket is None:
        return
    returned_ns = time.monotonic_ns()
    resolved = _hook_ticket(ticket)
    if resolved is None:
        return
    value, state = resolved
    try:
        after_clock = _sample(state); sampled_ns = time.monotonic_ns()
        _current(state); frame = _frame(state, 'acknowledge'); connection = state['connection']
        if (frame is not value['frame'] or not value['begun'] or value['unavailable'] or value['acknowledged']
                or frame.f_locals.get('_native_param_committed') is not True or connection.in_transaction):
            raise ValueError('actual original parameter COMMIT return required')
        _targets(connection, frame.f_locals['_native_param_execute'], frame.f_locals['_native_param_commit'])
        if canonical(_phase(state, frame, value['values'])) != canonical(value['phase']):
            raise ValueError('original CROSS apply phase changed')
        registration = _registration(state)
        read_start = time.monotonic_ns(); read_before = _sample(state)
        readback = None; read_error = None
        try:
            readback = _read(state, _projection)
        except Exception as error:
            read_error = type(error).__name__
            _event(state, 'readback_unavailable', error)
        read_after = _sample(state); read_end = time.monotonic_ns()
        facts = dict(kind='native_cross_risk_param_commit_observation_v1', schema_version=1,
            observation_id=uuid4().hex, scope=state['scope'], generation_registration=registration,
            **value['phase'], actual_params=list(value['values']), actual_params_sha256=digest(value['values']),
            setter_manifest_sha256=state['roles'][('core.database','set_param')][1].sha256,
            target_table_fingerprint=value['effect']['table_fingerprint'],
            prior_observed_row=value['prior']['row'],
            prior_basis='observer_read_before_original_sql_not_native_upsert_before_image',
            prior_read_observation=value['prior_span'], committed_effect_row=value['effect']['row'],
            effect=dict(rowcount=1, native_total_changes_delta=1,
                execute_target='sqlite3.Connection.execute', commit_target='sqlite3.Connection.commit'),
            commit_observation=dict(monotonic_before_ns=value['commit_before_ns'],
                monotonic_return_observed_ns=returned_ns, monotonic_after_ns=sampled_ns,
                capture_before=value['commit_before'], capture_after=after_clock,
                acknowledgment_basis='actual_original_current_call_commit_return',
                first_historical_commit_ack=False),
            readback_status='observed' if readback is not None else 'unavailable',
            readback_row=None if readback is None else readback['row'], readback_error_type=read_error,
            readback_matches_committed_row=readback is not None and canonical(readback) == canonical(value['effect']),
            readback_observation=dict(monotonic_before_ns=read_start, monotonic_after_ns=read_end,
                capture_before=read_before, capture_after=read_after, first_commit_ack=False),
            verification_flags=dict(_FLAGS))
        validate_native_cross_risk_param_observation(facts)
        raw = canonical(facts)
        if len(state['observations']) >= _MAX_OBSERVATIONS or len(_OBSERVATIONS) >= 256 or state['bytes'] + len(raw) > _MAX_BYTES:
            state['overflow'] = True
            raise ValueError('native CROSS parameter observation capacity')
        observation = NativeCrossRiskParamCommitObservation(_SEAL)
        _OBSERVATIONS[observation] = dict(pid=state['pid'], thread=state['thread'], raw=raw,
            main_path=state['main_path'], database_identity=registration['database_identity'])
        state['observations'].append(observation); state['bytes'] += len(raw)
        value['acknowledged'] = True; _event(state, 'commit_return_acknowledged')
    except Exception as error:
        value['unavailable'] = True; _event(state, 'acknowledge_unavailable', error)


def abort_native_cross_risk_param_commit(ticket, primary):
    if ticket is None:
        return
    try:
        value, state = _ticket(ticket)
        value['unavailable'] = True
        _event(state, 'original_call_aborted', primary)
        # No SQL/readback here: original rollback and original primary belong
        # exclusively to set_param, including a COMMIT with a lost return ACK.
    except BaseException as cleanup:
        _note(primary, 'CROSS parameter capture abort: ', cleanup)


def release_native_cross_risk_param_commit(ticket, *, primary=None, _session_cleanup=False):
    if ticket is None:
        return
    try:
        value, state = _ticket(ticket)
        if not _session_cleanup:
            frame = _frame(state, 'release')
            if frame is not value['frame']:
                raise ValueError('foreign parameter ticket release')
        state['tickets'].remove(ticket); del _TICKETS[ticket]
        value.clear()  # release the original live frame; never its connection.
    except BaseException as error:
        if primary is not None:
            _note(primary, 'CROSS parameter capture release: ', error)
        elif not isinstance(error, Exception):
            raise


def native_cross_risk_param_observations(session):
    return tuple(_state(session)['observations'])


def active_native_cross_risk_param_observations(host, *, connection, journal_capability):
    session = _ACTIVE.get()
    if session is None:
        return ()
    state = _state(session)
    if (state['host'] is not host or state['connection'] is not connection
            or state['capability'] is not journal_capability):
        raise ValueError('original CROSS parameter session belongs to a different owner')
    _current(state)
    return native_cross_risk_param_observations(session)


def drain_native_cross_risk_param_capture(session):
    """Retry only this observer's cursors; never close/rollback its connection."""
    state = _state(session)
    from trading import expectancy_artifact_store as owners
    owner = state['retained_owner']
    if owner is None:
        return True
    connection = state['connection']
    current = owners._OWNERS.get(id(connection))
    if current is None:
        state['retained_owner'] = None; state['retained_timeout'] = None
        return True  # the existing generic drain already confirmed cleanup
    if current is not owner or owner.get('cross_param_capture_state') != id(state):
        return False
    owners._close_cursors(owner)
    if state['retained_timeout'] is not None:
        tracked = owners._TrackedConnection(connection, owner)
        tracked.execute(f"PRAGMA busy_timeout={state['retained_timeout']}").close()
    owners._cleanup_owned(connection, owner)  # transaction_owned was never set
    owners._OWNERS.pop(id(connection), None)
    state['retained_owner'] = None; state['retained_timeout'] = None
    return True


def inspect_native_cross_risk_param_capture(session):
    state = _state(session)
    return NativeCrossRiskParamFacts(canonical(dict(kind='native_cross_risk_param_capture_v1',
        closed=state['closed'], overflow=state['overflow'], retained_cleanup=state['retained_owner'] is not None,
        events=state['events'], observations=len(state['observations']), verification_flags={key: False for key in _FLAGS})))


def inspect_native_cross_risk_param_observation(observation):
    if type(observation) is not NativeCrossRiskParamCommitObservation or observation not in _OBSERVATIONS:
        raise ValueError('registered original CROSS parameter observation required')
    value = _OBSERVATIONS[observation]
    if (value['pid'], value['thread']) != (os.getpid(), threading.get_ident()):
        raise ValueError('foreign CROSS parameter observation actor')
    from trading.native_training_qualification import _origin
    identity_function, _ = _origin('trading.native_finance_journal', '_identity')
    identity = value['database_identity']
    if canonical(identity_function(value['main_path'], directory=False)) != canonical(identity):
        raise ValueError('original parameter physical database changed')
    # The future typed reader must independently validate its genuine finance
    # capability/snapshot; this token does not create a new authority or reader.
    facts = json.loads(value['raw']); validate_native_cross_risk_param_observation(facts)
    if facts['generation_registration']['database_identity'] != identity:
        raise ValueError('original parameter database identity differs')
    return NativeCrossRiskParamFacts(value['raw'])


def validate_native_cross_risk_param_observation(value):
    """Closed data validation only, never issuance from JSON/self-hashes."""
    if type(value) is dict and value.get('kind')=='native_cross_risk_cas_commit_observation_v1':
        from trading.native_cross_rebalance_cas_capture import validate
        return validate(value)
    from trading.native_finance_receipt_contract import _shape, _scope, _hex, _clock, _registration
    _shape(value, ('kind','schema_version','observation_id','scope','generation_registration',
        'phase','apply_operation_id','operation_kind','target_payload_sha256','caller_loaded',
        'actual_params','actual_params_sha256','setter_manifest_sha256','target_table_fingerprint',
        'prior_observed_row','prior_basis','prior_read_observation','committed_effect_row','effect',
        'commit_observation','readback_status','readback_row','readback_error_type',
        'readback_matches_committed_row','readback_observation','verification_flags'))
    if value['kind'] != 'native_cross_risk_param_commit_observation_v1' or type(value['schema_version']) is not int or value['schema_version'] != 1:
        raise ValueError('native CROSS parameter observation schema required')
    _scope(value['scope']); _registration(value['generation_registration'])
    if value['scope']['bot'] != 'CROSS' or value['scope']['market_type'] != 'swap':
        raise ValueError('CROSS parameter observation domain differs')
    for key in ('observation_id','apply_operation_id'):
        _hex(value[key], 32)
    for key in ('target_payload_sha256','actual_params_sha256','setter_manifest_sha256','target_table_fingerprint'):
        _hex(value[key])
    if value['phase'] not in ('begin','finish','unchanged_finish') or value['operation_kind'] not in ('rebalance','topup'):
        raise ValueError('closed CROSS parameter phase required')
    caller = value['caller_loaded']; _shape(caller, ('module','qualname','manifest_sha256'))
    expected = 'CrossBot._begin_cross_risk_apply' if value['phase'] == 'begin' else 'CrossBot._finish_cross_risk_apply'
    if caller['module'] != 'core.cross_bot' or caller['qualname'] != expected:
        raise ValueError('original CROSS parameter caller required')
    _hex(caller['manifest_sha256'])
    if type(value['actual_params']) is not list:
        raise ValueError('original parameter five-tuple data required')
    params = _params(tuple(value['actual_params']))
    if value['actual_params_sha256'] != digest(params):
        raise ValueError('original parameter operands differ')
    def unique(pairs):
        result = {}
        for key, item in pairs:
            if key in result:
                raise ValueError('duplicate CROSS parameter payload key')
            result[key] = item
        return result
    def nonfinite(_value):
        raise ValueError('nonfinite CROSS parameter payload')
    payload = json.loads(params[2], object_pairs_hook=unique, parse_constant=nonfinite)
    if type(payload) is not dict or type(payload.get('risk')) is not dict:
        raise ValueError('original CROSS risk payload data required')
    pending = payload['risk'].get('pending')
    if value['phase'] == 'begin':
        if (type(pending) is not dict or pending.get('id') != value['apply_operation_id']
                or pending.get('kind') != value['operation_kind']
                or pending.get('target_sha256') != value['target_payload_sha256']
                or params[4] != 'cross risk apply intent'):
            raise ValueError('CROSS parameter intent/apply linkage differs')
    elif pending is not None or params[4] != (
            'cross risk apply committed' if value['phase'] == 'finish'
            else 'cross risk intent cleared without mutation'):
        raise ValueError('CROSS parameter finish/apply linkage differs')
    if value['phase'] == 'finish' and hashlib.sha256(params[2].encode('utf8')).hexdigest() != value['target_payload_sha256']:
        raise ValueError('original CROSS committed target differs')
    for key in ('prior_observed_row','committed_effect_row','readback_row'):
        row = value[key]
        if row is None and key != 'committed_effect_row':
            continue
        _shape(row, _COLUMNS)
        if type(row['id']) is not int or not 0 < row['id'] < 2**63 or (row['bot_name'],row['param_name']) != _KEY:
            raise ValueError('native parameter row key differs')
        if any(type(row[name]) is not str for name in _COLUMNS[1:-1]) or row['reason'] is not None and type(row['reason']) is not str:
            raise ValueError('native parameter row operands differ')
    if canonical([value['committed_effect_row'][key] for key in _COLUMNS[1:]]) != canonical(params):
        raise ValueError('committed original SQL effect differs')
    if value['prior_basis'] != 'observer_read_before_original_sql_not_native_upsert_before_image':
        raise ValueError('prior parameter read cannot claim native before-image')
    if canonical(value['effect']) != canonical(dict(rowcount=1,native_total_changes_delta=1,
            execute_target='sqlite3.Connection.execute',commit_target='sqlite3.Connection.commit')):
        raise ValueError('native parameter effect/targets required')
    commit = value['commit_observation']
    _shape(commit, ('monotonic_before_ns','monotonic_return_observed_ns','monotonic_after_ns',
        'capture_before','capture_after','acknowledgment_basis','first_historical_commit_ack'))
    if (commit['acknowledgment_basis'] != 'actual_original_current_call_commit_return'
            or commit['first_historical_commit_ack'] is not False):
        raise ValueError('no historical first ACK or readback-as-ACK')
    for key in ('monotonic_before_ns','monotonic_return_observed_ns','monotonic_after_ns'):
        if type(commit[key]) is not int or not 0 <= commit[key] < 2**63:
            raise ValueError('bounded native parameter clock required')
    if not commit['monotonic_before_ns'] <= commit['monotonic_return_observed_ns'] <= commit['monotonic_after_ns']:
        raise ValueError('native parameter commit interval reversed')
    for span_name in ('prior_read_observation','readback_observation'):
        span = value[span_name]
        _shape(span, ('monotonic_before_ns','monotonic_after_ns','capture_before','capture_after','first_commit_ack'))
        if (span['first_commit_ack'] is not False or type(span['monotonic_before_ns']) is not int
                or type(span['monotonic_after_ns']) is not int
                or not 0 <= span['monotonic_before_ns'] <= span['monotonic_after_ns'] < 2**63):
            raise ValueError('separate ordered native parameter read required')
        _clock(span['capture_before']); _clock(span['capture_after'])
        for clock in (span['capture_before'], span['capture_after']):
            if clock['status'] == 'known' and not span['monotonic_before_ns'] <= clock['monotonic_before_ns'] <= clock['monotonic_after_ns'] <= span['monotonic_after_ns']:
                raise ValueError('native parameter read clock outside its span')
    _clock(commit['capture_before']); _clock(commit['capture_after'])
    for clock in (commit['capture_before'], commit['capture_after']):
        if clock['status'] == 'known' and not commit['monotonic_before_ns'] <= clock['monotonic_before_ns'] <= clock['monotonic_after_ns'] <= commit['monotonic_after_ns']:
            raise ValueError('native parameter commit clock outside its span')
    if (value['prior_read_observation']['monotonic_after_ns'] > commit['monotonic_before_ns']
            or commit['monotonic_after_ns'] > value['readback_observation']['monotonic_before_ns']):
        raise ValueError('parameter prior/COMMIT/readback order differs')
    if (value['readback_status'] not in ('observed','unavailable')
            or type(value['readback_matches_committed_row']) is not bool
            or value['readback_status'] == 'unavailable' and (value['readback_row'] is not None or value['readback_matches_committed_row'])
            or value['readback_matches_committed_row'] and canonical(value['readback_row']) != canonical(value['committed_effect_row'])):
        raise ValueError('native parameter readback status differs')
    if value['readback_error_type'] is not None and (type(value['readback_error_type']) is not str or len(value['readback_error_type']) > 128):
        raise ValueError('bounded parameter readback error required')
    if canonical(value['verification_flags']) != canonical(_FLAGS) or len(canonical(value)) > 262144:
        raise ValueError('closed bounded parameter facts required')
    return value


def prepare_native_cross_risk_cas_commit(connection,transaction,actual_params):
    from trading.native_cross_rebalance_cas_capture import prepare
    return prepare(connection,transaction,actual_params)


def attach_native_cross_risk_cas_effect(ticket,cursor):
    from trading.native_cross_rebalance_cas_capture import attach
    return attach(ticket,cursor)


def begin_native_cross_risk_cas_commit(ticket):
    from trading.native_cross_rebalance_cas_capture import begin
    return begin(ticket)


def acknowledge_native_cross_risk_cas_commit(ticket):
    from trading.native_cross_rebalance_cas_capture import acknowledge
    return acknowledge(ticket)


def release_native_cross_risk_cas_commit(ticket,*,primary=None):
    from trading.native_cross_rebalance_cas_capture import release
    return release(ticket,primary=primary)
