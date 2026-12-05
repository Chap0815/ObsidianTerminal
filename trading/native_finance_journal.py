"""Explicit isolated DEV finance-generation registration and original-SQL hooks.

The external registry and main database are TWO independently committed files.
Pending registration is recoverable, not cross-database atomicity. Tokens are
cooperating process policy, not a sandbox against arbitrary hostile Python.
No runtime path, migration, account identity or claim is inferred here.
"""
from __future__ import annotations

import ast
from dataclasses import dataclass
from hashlib import sha256
import inspect
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time
from uuid import uuid4
from weakref import WeakKeyDictionary

from trading import expectancy_artifact_store as _owners
from sqlite_safety import (harden_sqlite_connection, require_sqlite_rw_policy,
    verify_sqlite_rw_policy, remaining_sqlite_timeout, commit_sqlite_before_deadline)

TRADE_COLUMNS = ('bot_name', 'symbol', 'buy_price', 'sell_price', 'buy_time', 'sell_time',
    'profit_pct', 'profit_usdt', 'invested_usdt', 'reason', 'rsi_15m', 'rsi_1h', 'rsi_4h',
    'change_pct', 'hour_of_day', 'day_of_week', 'is_win', 'is_partial', 'btc_trend', 'fear_greed',
    'is_futures', 'position_type', 'leverage', 'liquidation_price', 'funding_paid', 'fees_usdt',
    'exchange_order_id', 'mfe_pct', 'mae_pct', 'giveback_pct', 'is_sim', 'mode_source',
    'entry_quality_score', 'entry_quality_label', 'entry_quality_reasons', 'entry_id',
    'funding_evidence_json')
_TEXT_COLUMNS = frozenset(('bot_name', 'symbol', 'buy_time', 'sell_time', 'reason',
    'position_type', 'exchange_order_id', 'mode_source', 'entry_quality_label',
    'entry_quality_reasons', 'entry_id', 'funding_evidence_json'))
_INT_COLUMNS = frozenset(('hour_of_day', 'day_of_week', 'is_win', 'is_partial', 'fear_greed',
                          'is_futures', 'is_sim'))
_SEAL = object()
_CAPS, _GUARDS, _TICKETS = WeakKeyDictionary(), WeakKeyDictionary(), WeakKeyDictionary()
_COMMIT_OBSERVATIONS = WeakKeyDictionary()
_FLAGS = dict(account_truth_verified=False, source_authority_verified=False,
    owner_write_verified=False, original_caller_qualified=False, serving_authorized=False)
_MAIN = {
    'finance_generation_v1': 'CREATE TABLE finance_generation_v1 (singleton INTEGER PRIMARY KEY CHECK(singleton=1), schema_version INTEGER NOT NULL CHECK(schema_version=1), generation_id TEXT NOT NULL UNIQUE, registration_ref TEXT NOT NULL UNIQUE, registry_namespace_sha256 TEXT NOT NULL)',
    'finance_requests_v1': 'CREATE TABLE finance_requests_v1 (request_sha256 TEXT PRIMARY KEY, generation_id TEXT NOT NULL, params_sha256 TEXT NOT NULL, actual_params BLOB NOT NULL, scope_json BLOB NOT NULL, owner_checkpoint_sha256 TEXT, frame_manifest_sha256 TEXT)',
    'finance_trade_links_v1': 'CREATE TABLE finance_trade_links_v1 (generation_id TEXT NOT NULL, trade_id INTEGER NOT NULL CHECK(trade_id>0), request_sha256 TEXT NOT NULL UNIQUE, PRIMARY KEY(generation_id,trade_id))',
}
_HIGHLEVEL_MAX_BYTES = 16384
_HIGHLEVEL_COLUMN = "highlevel_envelope BLOB"
_HIGHLEVEL_SHA_COLUMN = ("highlevel_envelope_sha256 TEXT CHECK ((highlevel_envelope IS NULL AND highlevel_envelope_sha256 IS NULL) OR "
    "(typeof(highlevel_envelope)='blob' AND length(highlevel_envelope) BETWEEN 1 AND 16384 AND "
    "typeof(highlevel_envelope_sha256)='text' AND length(highlevel_envelope_sha256)=64))")
_HIGHLEVEL_REQUEST_SQL = (_MAIN['finance_requests_v1'][:-1] + ', ' + _HIGHLEVEL_COLUMN
    + ', ' + _HIGHLEVEL_SHA_COLUMN + ')')
_REGISTRY = {
    'finance_registry_namespace_v1': 'CREATE TABLE finance_registry_namespace_v1 (singleton INTEGER PRIMARY KEY CHECK(singleton=1), schema_version INTEGER NOT NULL CHECK(schema_version=1), namespace_id TEXT NOT NULL, native_identity BLOB NOT NULL, namespace_sha256 TEXT NOT NULL UNIQUE)',
    'finance_registrations_v1': 'CREATE TABLE finance_registrations_v1 (registration_ref TEXT PRIMARY KEY, generation_id TEXT NOT NULL UNIQUE, registry_namespace_sha256 TEXT NOT NULL, main_path TEXT NOT NULL UNIQUE, main_identity BLOB NOT NULL UNIQUE, registration_request_id TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN (\'pending\',\'complete\')))',
}


def _raw(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


def _hash(value):
    return sha256(_raw(value)).hexdigest()


def _text(value, maximum=256):
    if (type(value) is not str or not 1 <= len(value) <= maximum or value != value.strip()
            or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError('bounded finance identity required')
    return value


class _Token:
    __slots__ = ('__weakref__',)
    def __new__(cls, seal=None):
        if seal is not _SEAL: raise TypeError('native finance token is not data')
        return super().__new__(cls)
    def __reduce__(self): raise TypeError('native finance token cannot be serialized')
    def __copy__(self): raise TypeError('native finance token cannot be copied')
    def __deepcopy__(self, memo): raise TypeError('native finance token cannot be copied')


class NativeFinanceJournal(_Token): pass
class NativeFinanceRequestFrame(_Token): pass
class NativeFinanceTradeTicket(_Token): pass
class NativeFinanceCommitObservation(_Token): pass


@dataclass(frozen=True, slots=True)
class FinanceJournalFacts:
    canonical_bytes: bytes
    def to_native(self): return json.loads(self.canonical_bytes)


@dataclass(frozen=True, slots=True)
class FinanceJournalResult:
    state: str
    capability: NativeFinanceJournal | None
    canonical_bytes: bytes
    def to_native(self): return json.loads(self.canonical_bytes)


class _Unready(ValueError): pass


def _sample():
    from trading.original_feature_observation import _sample as sample
    import core.clock  # Native module, no wall-time/epoch substitute.
    return sample()[0]


def _observe(start_ns, before, kind, subject, *, first_ack=False):
    return dict(kind=kind, subject_sha256=subject, monotonic_before_ns=start_ns,
        monotonic_after_ns=time.monotonic_ns(), capture_before=before, capture_after=_sample(),
        first_commit_ack=first_ack)


def _identity(path, *, directory):
    path, (device, inode), directories = _owners._plain_path_chain(path, directory=directory)
    chain = [[str(pair[0]), str(pair[1])] for _, pair in directories]
    return dict(volume_id=str(device), file_id=str(inode),
        path_sha256=sha256(os.path.normcase(str(path)).encode('utf-8')).hexdigest(),
        namespace_sha256=_hash(chain))


_FENCED_TARGETS=('trades','daily_pnl','finance_generation_v1','finance_requests_v1','finance_trade_links_v1',
    'bot_open_positions','portfolio_reservations','owner_claim_requests_v1',
    'owner_reservation_requests_v1','owner_write_effects_v1')


def _namespace_fence(connection, deadline=None):
    """Inspect only main/optional existing temp, without owning a caller txn."""
    if not isinstance(connection,sqlite3.Connection):raise ValueError('native SQLite namespace required')
    bounded_read = deadline is not None and not connection.in_transaction
    deadline=time.monotonic()+2 if deadline is None else deadline
    remaining_sqlite_timeout(deadline)
    existing=_owners._OWNERS.get(id(connection))
    if existing is not None and (existing['connection'] is not connection
            or existing['thread']!=threading.get_ident() or existing['retained'] or existing['unknown_cursor']):
        raise ValueError('native namespace cursor owner unavailable')
    owner=_owners._new_owner(connection) if existing is None else existing
    if existing is None:owner['finance_backend_owner']=True
    read_deadline = deadline if bounded_read else None
    previous=set(owner['cursors']);unknown_before=owner['unknown_cursor']
    tracked=_owners._TrackedConnection(connection,owner)
    timeout=None;primary=None
    try:
        timeout=tracked.execute('PRAGMA busy_timeout').fetchone()[0]
        cursor=tracked.execute('PRAGMA database_list', deadline=read_deadline) if bounded_read else _sql(connection,deadline,'PRAGMA database_list')
        rows=cursor._fetch(lambda:cursor.cursor.fetchmany(3))
        names=[row[1] for row in rows]
        if names.count('main')!=1 or len(names)!=len(set(names)) or any(name not in ('main','temp') for name in names):
            raise ValueError('native finance namespace permits only main and optional temp')
        if 'temp' in names:
            marks=','.join('?' for _ in _FENCED_TARGETS)
            statement = f"SELECT name,type FROM temp.sqlite_master WHERE type IN ('table','view') AND name COLLATE NOCASE IN ({marks}) LIMIT 1"
            cursor = (tracked.execute(statement, _FENCED_TARGETS, deadline=read_deadline)
                      if bounded_read else _sql(connection, deadline, statement, _FENCED_TARGETS))
            shadow = cursor.fetchone()
            if shadow is not None:raise ValueError('TEMP table/view shadows a native finance target')
        return rows
    except BaseException as error:
        primary=error
        raise
    finally:
        errors=[]
        if timeout is not None:
            try:tracked.execute(f'PRAGMA busy_timeout={timeout}')
            except BaseException as error:errors.append(error)
        # Existing owners may have unrelated live cursors: close ours only.
        for identity,cursor in list(owner['cursors'].items()):
            if identity in previous:continue
            try:
                if cursor.close() is not None:raise ValueError('native fence cursor close unconfirmed')
                owner['cursors'].pop(identity,None)
            except BaseException as error:errors.append(error)
        if owner['unknown_cursor'] and not unknown_before:
            errors.append(ValueError('native fence cursor factory ownership unknown'))
        if errors:
            owner['retained']=True
            if primary is not None:
                for error in errors:primary.add_note('Native namespace cursor cleanup retained: '+type(error).__name__)
            else:
                for error in errors[1:]:errors[0].add_note('Additional namespace cleanup: '+type(error).__name__)
                raise errors[0]
        elif existing is None:
            _owners._OWNERS.pop(id(connection),None)


def _main_database(connection):
    rows=_namespace_fence(connection)
    row=next(row for row in rows if row[1]=='main')
    if not row[2]:raise ValueError('persistent native main database required')
    return _owners._plain_path(row[2],directory=False)


def _context(connection, registry_connection, workspace, fixture_root, registry_root):
    workspace, _ = _owners._plain_path(workspace, directory=True)
    fixture, _ = _owners._plain_path(fixture_root, directory=True)
    registry, _ = _owners._plain_path(registry_root, directory=True)
    if (workspace != Path(__file__).resolve().parents[1] or fixture.is_relative_to(workspace)
            or workspace.is_relative_to(fixture) or not registry.is_relative_to(fixture)):
        raise ValueError('explicit isolated DEV namespaces required')
    if connection is registry_connection:
        raise ValueError('main and registry must be separate native connections/files')
    for conn in (connection, registry_connection):
        if not isinstance(conn, sqlite3.Connection) or conn.in_transaction:
            raise ValueError('idle native connection required for generation registration')
        if (conn.autocommit != sqlite3.LEGACY_TRANSACTION_CONTROL
                or conn.isolation_level not in ('', 'DEFERRED')):
            raise ValueError('original LEGACY transaction contract required')
    main_path, _ = _main_database(connection)
    reg_path, _ = _main_database(registry_connection)
    if (not main_path.is_relative_to(fixture) or main_path.is_relative_to(registry)
            or not reg_path.is_relative_to(registry) or main_path == reg_path):
        raise ValueError('main/registry outside separate approved DEV namespaces')
    return dict(connection=connection, registry_connection=registry_connection,
        workspace=str(workspace), fixture_root=str(fixture), registry_root=str(registry),
        main_path=str(main_path), registry_path=str(reg_path),
        workspace_identity=_identity(workspace, directory=True),
        fixture_identity=_identity(fixture, directory=True),
        registry_root_identity=_identity(registry, directory=True),
        main_identity=_identity(main_path, directory=False),
        registry_identity=_identity(reg_path, directory=False),
        pid=os.getpid(), thread=threading.get_ident())


def _check_context(ctx, deadline=None):
    if ctx['pid'] != os.getpid() or ctx['thread'] != threading.get_ident():
        raise ValueError('foreign native finance process/thread')
    for path_key, identity_key, directory in (
        ('workspace','workspace_identity',True), ('fixture_root','fixture_identity',True),
        ('registry_root','registry_root_identity',True), ('main_path','main_identity',False),
        ('registry_path','registry_identity',False)):
        if deadline is not None:
            remaining_sqlite_timeout(deadline)
        if _identity(ctx[path_key], directory=directory) != ctx[identity_key]:
            raise ValueError('native finance namespace changed')


def _sql(conn, deadline, statement, parameters=()):
    owner = _owners._OWNERS[id(conn)]
    if owner.get('bounded_finance_read'):
        return _owners._TrackedConnection(conn, owner).execute(statement, parameters, deadline=deadline)
    return _owners._sql(conn, deadline, statement, parameters)


def _operation(conn, deadline, body, *, write=False, initialize=False, borrow=False,
               bounded_read=False):
    """Use approved owner/cursor primitives; never own a borrowed transaction."""
    remaining_sqlite_timeout(deadline)
    if id(conn) in _owners._OWNERS:
        return dict(state='unknown', owner_retained=True, commit_status='unknown')
    if (conn.autocommit != sqlite3.LEGACY_TRANSACTION_CONTROL
            or conn.isolation_level not in ('', 'DEFERRED')
            or (borrow and not conn.in_transaction) or (not borrow and conn.in_transaction)):
        raise ValueError('native finance transaction ownership conflict')
    owner = _owners._new_owner(conn)
    owner['finance_backend_owner'] = True
    bounded_read = bounded_read and not (write or initialize or borrow)
    if bounded_read:
        owner['bounded_finance_read'] = True
    tracked = _owners._TrackedConnection(conn, owner)
    original_timeout = None
    try:
        before_ns, before = time.monotonic_ns(), _sample()
        original_timeout = tracked.execute('PRAGMA busy_timeout').fetchone()[0]
        if not borrow:
            harden_sqlite_connection(tracked, close_on_failure=False)
        if initialize:
            require_sqlite_rw_policy(tracked, deadline=deadline, close_on_failure=False)
        else:
            verify_sqlite_rw_policy(tracked, deadline=deadline, retry_busy=bounded_read)
        if not borrow:
            owner['transaction_owned'] = True
            _sql(conn, deadline, 'BEGIN IMMEDIATE' if write else 'BEGIN')
        data = body()
        _owners._close_cursors(owner)
        if write and not borrow:
            owner['commit_attempted'] = True
            commit_sqlite_before_deadline(tracked, deadline)
            if conn.in_transaction: raise _Unready('native commit still active')
            status = 'acknowledged'
        elif not borrow:
            _owners._cleanup_owned(conn, owner)
            status = 'not_attempted'
        else:
            status = 'owned_by_original_caller'
        if original_timeout is not None:
            tracked.execute(f'PRAGMA busy_timeout={original_timeout}')
        _owners._close_cursors(owner)
        observation = _observe(before_ns, before, 'finance_native_commit_ack' if status == 'acknowledged'
            else 'finance_native_read', _hash(data), first_ack=False)
        _owners._OWNERS.pop(id(conn), None)
        return dict(state='ok', data=data, observation=observation, owner_retained=False, commit_status=status)
    except BaseException as error:
        uncertain = owner['commit_attempted'] and _owners._transaction_state(conn) is not True
        cleaned = False
        try:
            _owners._cleanup_owned(conn, owner)  # transaction_owned is FALSE on financial borrow.
            if original_timeout is not None:
                tracked.execute(f'PRAGMA busy_timeout={original_timeout}')
            _owners._close_cursors(owner)
            _owners._OWNERS.pop(id(conn), None)
            cleaned = True
        except BaseException as cleanup:
            owner['retained'] = True
            error.add_note('Native finance owner retained: ' + type(cleanup).__name__)
        status = ('owned_by_original_caller' if borrow else
                  'unknown' if uncertain or not cleaned else 'rolled_back')
        if not isinstance(error, Exception):
            error.add_note('Native finance transaction outcome: ' + status)
            raise
        if uncertain or not cleaned:
            state = 'unknown'
        elif isinstance(error, sqlite3.OperationalError) and getattr(error, 'sqlite_errorcode', 0) & 255 in (
                sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) or isinstance(error, TimeoutError):
            state = 'busy'
        else:
            state = 'unready'
        return dict(state=state, owner_retained=not cleaned, commit_status=status)


def drain_native_finance_journal(connection, *, close=False):
    """Only this shared owner registry's retained resources; no foreign adoption."""
    owner=_owners._OWNERS.get(id(connection))
    if owner is not None and owner.get('finance_backend_owner') is not True:
        return False
    return _owners.drain_dev_artifact_store(connection, close=close)


def _definitions(registry):
    tables = _REGISTRY if registry else _MAIN
    result = dict(tables)
    for table in tables:
        actions = ('DELETE',) if table == 'finance_registrations_v1' else ('UPDATE','DELETE')
        for action in actions:
            name = table + '_no_' + action.lower()
            result[name] = f"CREATE TRIGGER {name} BEFORE {action} ON {table} BEGIN SELECT RAISE(ABORT,'immutable finance journal'); END"
    if registry:
        name = 'finance_registrations_v1_complete_only'
        checks = ' OR '.join(f'NEW.{key} IS NOT OLD.{key}' for key in (
            'registration_ref','generation_id','registry_namespace_sha256','main_path',
            'main_identity','registration_request_id'))
        result[name] = "CREATE TRIGGER " + name + " BEFORE UPDATE ON finance_registrations_v1 WHEN OLD.state!='pending' OR NEW.state!='complete' OR " + checks + " BEGIN SELECT RAISE(ABORT,'immutable finance registration'); END"
    return result


def _schema(conn, deadline, *, registry=False, initialize=False):
    expected = _definitions(registry)
    names = tuple(expected)
    marks = ','.join('?' for _ in names)
    actual = dict(_sql(conn, deadline, f'SELECT name,sql FROM main.sqlite_master WHERE name IN ({marks})', names).fetchall())
    if not actual and not initialize: return False
    if not actual:
        for statement in expected.values(): _sql(conn, deadline, statement)
        actual = expected
    if not registry and actual.get('finance_requests_v1') == _HIGHLEVEL_REQUEST_SQL:
        expected['finance_requests_v1'] = _HIGHLEVEL_REQUEST_SQL
    if actual != expected: raise _Unready('finance schema inconsistent')
    tables = tuple(_REGISTRY if registry else _MAIN)
    marks = ','.join('?' for _ in tables)
    triggers = _sql(conn, deadline, f'SELECT name FROM main.sqlite_master WHERE type=\'trigger\' AND tbl_name IN ({marks})', tables).fetchall()
    if {row[0] for row in triggers} != set(expected) - set(tables):
        raise _Unready('finance trigger set inconsistent')
    return True


def _highlevel_profile(conn, deadline):
    """Read-only exact optional schema profile; never create or migrate here."""
    if not _schema(conn, deadline):
        raise _Unready('registered finance schema required')
    row = _sql(conn, deadline,
        "SELECT sql FROM main.sqlite_master WHERE type='table' AND name='finance_requests_v1'").fetchone()
    return row is not None and row[0] == _HIGHLEVEL_REQUEST_SQL


def enable_dev_finance_request_envelopes(connection, *, journal_capability, deadline):
    """Explicit isolated opt-in; migrate only an idle genuinely registered file."""
    ctx = _cap(journal_capability, connection)
    if connection.in_transaction:
        raise ValueError('idle original finance connection required for explicit metadata migration')
    inspect_native_finance_journal(journal_capability, connection=connection)
    progress = dict(stage='validate_context', exception_type=None, sqlite_errorname=None)
    def body():
        try:
            _check_context(ctx)
            progress['stage'] = 'check_schema_profile'
            enabled = _highlevel_profile(connection, deadline)
            if not enabled:
                progress['stage'] = 'add_envelope_column'
                _sql(connection, deadline, 'ALTER TABLE main.finance_requests_v1 ADD COLUMN ' + _HIGHLEVEL_COLUMN)
                progress['stage'] = 'add_digest_column'
                _sql(connection, deadline, 'ALTER TABLE main.finance_requests_v1 ADD COLUMN ' + _HIGHLEVEL_SHA_COLUMN)
                progress['stage'] = 'verify_extended_schema'
                if not _highlevel_profile(connection, deadline):
                    raise _Unready('explicit highlevel schema migration did not complete')
            progress['stage'] = 'body_verified_before_owned_commit'
            return dict(highlevel_envelope_profile='nullable_metadata_v1', already_enabled=enabled,
                legacy_rows_backfilled=False)
        except Exception as failure:
            progress['exception_type'] = type(failure).__name__
            progress['sqlite_errorname'] = getattr(failure, 'sqlite_errorname', None)
            raise
    result = _operation(connection, deadline, body, write=True)
    if result['state'] != 'ok':
        # Controlled stage/type/code only: no SQL operands, opaque values or exception text.
        result['migration_diagnostic'] = progress
    return FinanceJournalFacts(_raw(result))


def _validate_highlevel_envelope(raw):
    """Validate a closed DATA view; this function grants no write capability."""
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if type(raw) is not bytes or not 0 < len(raw) <= _HIGHLEVEL_MAX_BYTES:
        raise ValueError('bounded canonical highlevel envelope bytes required')
    value = json.loads(raw)
    fields = {'kind', 'schema_version', 'generation_id', 'registration_ref', 'registry_namespace_sha256',
        'sql_request_sha256', 'actual_params_sha256', 'request_frame_id', 'frame_loaded_manifest_sha256',
        'origin_process_id', 'origin_thread_id', 'context', 'continuation_sha256', 'continuation_verified'}
    if type(value) is not dict or set(value) != fields or _raw(value) != raw:
        raise ValueError('closed canonical highlevel request envelope required')
    if (value['kind'] != 'native_finance_highlevel_request_envelope_v1'
            or type(value['schema_version']) is not int or value['schema_version'] != 1
            or value['continuation_sha256'] is not None or value['continuation_verified'] is not False):
        raise ValueError('known metadata profile with unqualified continuation required')
    def hexadecimal(item, size):
        if type(item) is not str or len(item) != size or any(c not in '0123456789abcdef' for c in item):
            raise ValueError('canonical highlevel metadata digest required')
    for name in ('generation_id', 'request_frame_id'):
        hexadecimal(value[name], 32)
    for name in ('registration_ref', 'registry_namespace_sha256', 'sql_request_sha256',
                 'actual_params_sha256', 'frame_loaded_manifest_sha256'):
        hexadecimal(value[name], 64)
    for name in ('origin_process_id', 'origin_thread_id'):
        if type(value[name]) is not int or not 0 < value[name] < 2**63:
            raise ValueError('original process/thread metadata required')
    context = value['context']
    if type(context) is not dict or set(context) != {'operation_id', 'invocation_id', 'request_sha256',
            'source_policy_sha256', 'scope', 'generation', 'producer_id'}:
        raise ValueError('closed original operation context metadata required')
    for name in ('operation_id', 'invocation_id', 'producer_id'):
        _text(context[name])
    if context['generation'] is not None:
        _text(context['generation'])
    for name in ('request_sha256', 'source_policy_sha256'):
        hexadecimal(context[name], 64)
    scope = context['scope']
    if type(scope) is dict and 'scope_version' in scope:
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
        validate_credential_capture_scope = _credential_functions['validate_credential_capture_scope']
        validate_credential_capture_scope(scope)
    else:
        if (type(scope) is not dict or set(scope) != {'bot', 'mode', 'venue', 'market_type', 'account_scope'}
                or scope['bot'] not in ('SPOT', 'TREND', 'FUTREND', 'FUTURES', 'CROSS')
                or scope['mode'] not in ('SIM', 'LIVE') or scope['market_type'] not in ('spot', 'swap')):
            raise ValueError('closed original operation scope metadata required')
        _text(scope['venue'])
        if scope['venue'] != scope['venue'].lower():
            raise ValueError('canonical original venue required')
        if scope['account_scope'] is not None:
            _text(scope['account_scope'])
    return value


def _original_highlevel_envelope(binding, guard, actual_params, ctx, native_scope):
    """Only the registered original prepared binding can supply write metadata."""
    if binding is None:
        return None
    from trading.native_training_qualification import _origin
    inspect_prepared, source = _origin('trading.native_finance_receipt_producer',
        'inspect_prepared_native_finance_request_envelope')
    raw = inspect_prepared(binding, guard, actual_params,
        finance_connection=ctx['connection'], journal_capability=_GUARDS[guard]['cap']).canonical_bytes
    value = _validate_highlevel_envelope(raw)
    expected_request = _hash(dict(generation_id=ctx['generation']['generation_id'], actual_params=actual_params))
    operation = value['context']
    mode = 'SIM' if actual_params[30] == 1 else 'LIVE'
    market_type = 'swap' if actual_params[20] == 1 else 'spot'
    if (operation['scope']['bot'] != actual_params[0].removesuffix(' (SIM)')
            or operation['scope']['mode'] != mode or operation['scope']['market_type'] != market_type
            or operation['generation'] is not None and operation['generation'] != actual_params[35]
            or any(native_scope[key] is not None and operation['scope'][key] != native_scope[key]
                for key in ('bot', 'mode', 'venue', 'market_type', 'account_scope'))):
        raise ValueError('original highlevel context contradicts actual accounting scope')
    if ('scope_version' in operation['scope'] or 'scope_version' in native_scope) and (
            type(operation['scope'].get('scope_version')) is not int or operation['scope'].get('scope_version') != 2
                or type(native_scope.get('scope_version')) is not int or native_scope.get('scope_version') != 2):
        raise ValueError('original highlevel credential scope version differs')
    if (value['sql_request_sha256'] != expected_request or value['actual_params_sha256'] != _hash(actual_params)
            or value['request_frame_id'] != _GUARDS[guard]['request_frame_id']
            or value['frame_loaded_manifest_sha256'] != _GUARDS[guard]['manifest']
            or any(value[key] != ctx['generation'][key] for key in
                ('generation_id', 'registration_ref', 'registry_namespace_sha256'))):
        raise ValueError('prepared highlevel metadata differs from original finance request')
    current, current_source = _origin('trading.native_finance_receipt_producer',
        'inspect_prepared_native_finance_request_envelope')
    if current is not inspect_prepared or not source.matches(current) or current_source.sha256 != source.sha256:
        raise ValueError('original prepared envelope inspector changed')
    return raw


def _main_generation(ctx, deadline, *, borrow=False, bounded_read=False):
    conn = ctx['connection']
    def body():
        if not _schema(conn, deadline): return {'generation': None}
        rows = _sql(conn, deadline, 'SELECT singleton,schema_version,generation_id,registration_ref,registry_namespace_sha256 FROM main.finance_generation_v1').fetchall()
        if len(rows) != 1 or tuple(rows[0][:2]) != (1,1): raise _Unready('finance generation missing')
        return {'generation': dict(zip(('generation_id','registration_ref','registry_namespace_sha256'), rows[0][2:]))}
    existing = _owners._OWNERS.get(id(conn))
    if existing is not None:
        if (existing['connection'] is not conn or existing['thread']!=threading.get_ident()
                or existing['retained'] or not conn.in_transaction):
            return dict(state='unknown',owner_retained=True,commit_status='unknown')
        # Reinspection in the owner's SAME native snapshot. Every query cursor
        # is registered with that owner before execute and closes on fetch.
        # Its transaction, other cursors and cleanup remain entirely its own.
        start,before=time.monotonic_ns(),_sample()
        tracked=_owners._TrackedConnection(conn,existing)
        timeout=tracked.execute('PRAGMA busy_timeout').fetchone()[0]
        primary=None
        try:
            data=body()
        except BaseException as error:
            primary=error
            raise
        finally:
            try: tracked.execute(f'PRAGMA busy_timeout={timeout}')
            except BaseException as cleanup:
                if primary is None: raise
                primary.add_note('Native finance borrowed timeout cleanup: '+type(cleanup).__name__)
        return dict(state='ok',data=data,owner_retained=False,commit_status='owned_by_original_caller',
            observation=_observe(start,before,'finance_native_read',_hash(data)))
    return _operation(conn, deadline, body, borrow=borrow, bounded_read=bounded_read)


def _registry_row(ctx, deadline, *, initialize=False, request_id=None, read_capability=None,
                  bounded_read=False):
    conn = ctx['registry_connection']
    identity = dict(registry_file=ctx['registry_identity'], registry_root=ctx['registry_root_identity'])
    def body():
        if not _schema(conn, deadline, registry=True, initialize=initialize):
            return {'namespace': None, 'registration': None}
        meta = _sql(conn, deadline, 'SELECT singleton,schema_version,namespace_id,native_identity,namespace_sha256 FROM main.finance_registry_namespace_v1').fetchall()
        if not meta and initialize:
            uid = uuid4().hex
            digest = _hash({'namespace_id': uid, 'native_identity': identity})
            _sql(conn, deadline, 'INSERT INTO main.finance_registry_namespace_v1 VALUES(1,1,?,?,?)', (uid,_raw(identity),digest))
            meta = [(1,1,uid,_raw(identity),digest)]
        if len(meta) != 1 or tuple(meta[0][:2]) != (1,1) or bytes(meta[0][3]) != _raw(identity):
            raise _Unready('external native registry identity differs')
        uid, digest = meta[0][2], meta[0][4]
        if digest != _hash({'namespace_id': uid, 'native_identity': identity}):
            raise _Unready('external registry namespace corrupt')
        row = _sql(conn, deadline, 'SELECT registration_ref,generation_id,registry_namespace_sha256,main_path,main_identity,registration_request_id,state FROM main.finance_registrations_v1 WHERE main_path=?', (ctx['main_path'],)).fetchone()
        if row is None and request_id is not None:
            generation = uuid4().hex
            ref = _hash({'generation_id': generation,'request_id': request_id,
                'main_identity':ctx['main_identity'],'registry_namespace_sha256':digest})
            row = (ref,generation,digest,ctx['main_path'],_raw(ctx['main_identity']),request_id,'pending')
            _sql(conn, deadline, 'INSERT INTO main.finance_registrations_v1 VALUES(?,?,?,?,?,?,?)', row)
        if row is not None:
            if (row[2] != digest or row[3] != ctx['main_path'] or bytes(row[4]) != _raw(ctx['main_identity'])
                    or request_id is not None and row[5] != request_id):
                raise _Unready('main native file is not externally registered')
            row = dict(zip(('registration_ref','generation_id','registry_namespace_sha256','main_path',
                'main_identity','registration_request_id','state'), row))
            row['main_identity'] = json.loads(row['main_identity'])
        return {'namespace': digest, 'registration': row}
    if read_capability is not None:
        if initialize or request_id is not None:raise ValueError('read registration cannot initialize or repair')
        from trading.native_finance_private_read import _resolve_read_registration
        if _resolve_read_registration(read_capability,deadline=deadline)is not ctx:
            raise ValueError('private registration context differs')
        # The private factory owns this query-only snapshot; never adopt/finish it here.
        return dict(state='ok',data=body(),owner_retained=False,commit_status='owned_by_private_read_factory')
    return _operation(conn, deadline, body, write=initialize or request_id is not None,
                      initialize=initialize, bounded_read=bounded_read)


def inspect_native_finance_read_registration(read_capability, *, deadline):
    """Validate the SAME existing generation/registry rules in owned private RO snapshots."""
    from trading.native_finance_private_read import _resolve_read_registration
    ctx=_resolve_read_registration(read_capability,deadline=deadline)
    _check_context(ctx)
    main=_main_generation(ctx,deadline,borrow=True)
    registry=_registry_row(ctx,deadline,read_capability=read_capability)
    if main['state']!='ok'or registry['state']!='ok':raise _Unready('private registration reads unavailable')
    row=registry['data']['registration']
    if(main['data']['generation']!=ctx['generation']or row is None or row['state']!='complete'
            or any(row[key]!=value for key,value in ctx['generation'].items())):
        raise _Unready('private snapshots do not show matching complete registration')
    return FinanceJournalFacts(_raw(dict(kind='current_private_finance_read_registration_v1',
        **ctx['generation'],database_identity=ctx['main_identity'],registry_identity=ctx['registry_identity'],
        namespace_issuer_provenance='UNKNOWN',cross_database_atomic=False,verification_flags=dict(_FLAGS))))


def _result(state, *, cap=None, data=None, operations=()):
    return FinanceJournalResult(state, cap, _raw(dict(kind='dev_finance_journal_result_v1', state=state,
        data=data, native_operations=list(operations), verification_flags=dict(_FLAGS))))


def _finish_registration(ctx, main, registry, deadline, operations):
    reg = registry['data']['registration']
    if reg is None:
        return _result('unready',operations=operations)
    if main['data']['generation'] is None:
        return _result('pending', data=registry['data'], operations=operations)
    generation = {key: reg[key] for key in ('generation_id','registration_ref','registry_namespace_sha256')}
    if main['data']['generation'] != generation:
        return _result('unready', operations=operations)
    if reg['state'] == 'pending':
        conn = ctx['registry_connection']
        def complete():
            _check_context(ctx)
            _schema(conn, deadline, registry=True)
            count = _sql(conn, deadline, "UPDATE main.finance_registrations_v1 SET state='complete' WHERE registration_ref=? AND state='pending' AND main_identity=?", (reg['registration_ref'],_raw(ctx['main_identity']))).rowcount
            if count != 1: raise _Unready('pending registration CAS failed')
            return {'registration_ref': reg['registration_ref'], 'state':'complete'}
        final = _operation(conn, deadline, complete, write=True)
        operations.append(final)
        if final['state'] != 'ok': return _result(final['state'], operations=operations)
    # Native final readbacks after all separate commits, never cross-DB atomic.
    _check_context(ctx)
    final_main = _main_generation(ctx, deadline)
    final_registry = _registry_row(ctx, deadline)
    operations.extend((final_main,final_registry))
    if final_main['state'] != 'ok' or final_registry['state'] != 'ok':
        return _result('unknown', operations=operations)
    final_reg = final_registry['data']['registration']
    if (final_main['data']['generation'] != generation or final_reg is None
            or final_reg['state'] != 'complete' or any(final_reg[key] != value for key,value in generation.items())):
        return _result('unready', operations=operations)
    if len(_CAPS) >= 128: raise ValueError('finance capability registry bounded')
    cap = NativeFinanceJournal(_SEAL)
    _CAPS[cap] = dict(ctx, generation=generation)
    return _result('ready', cap=cap, data=generation, operations=operations)


def create_dev_finance_journal_generation(connection, *, registry_connection, workspace,
        fixture_root, registry_root, registration_request_id, deadline):
    """Explicit DEV provisioning; no existing copied generation is adopted."""
    request_id = _text(registration_request_id)
    ctx = _context(connection,registry_connection,workspace,fixture_root,registry_root)
    operations = []
    # A brand-new database needs DELETE/EXTRA before its first read transaction.
    def probe():
        if not _schema(connection,deadline): return {'generation':None}
        rows = _sql(connection,deadline,'SELECT generation_id,registration_ref,registry_namespace_sha256 FROM main.finance_generation_v1').fetchall()
        if len(rows)!=1: raise _Unready('invalid existing generation')
        return {'generation':dict(zip(('generation_id','registration_ref','registry_namespace_sha256'),rows[0]))}
    main = _operation(connection,deadline,probe,initialize=True)
    operations.append(main)
    if main['state']!='ok': return _result(main['state'],operations=operations)
    registry = _registry_row(ctx,deadline,initialize=True)
    operations.append(registry)
    if registry['state']!='ok': return _result(registry['state'],operations=operations)
    reg = registry['data']['registration']
    if main['data']['generation'] is not None and reg is None:
        return _result('unready',operations=operations)
    registry = _registry_row(ctx,deadline,request_id=request_id)
    operations.append(registry)
    if registry['state']!='ok': return _result(registry['state'],operations=operations)
    reg = registry['data']['registration']
    if main['data']['generation'] is None:
        def initialize_main():
            _check_context(ctx)
            _schema(connection,deadline,initialize=True)
            _sql(connection,deadline,'INSERT INTO main.finance_generation_v1 VALUES(1,1,?,?,?)',
                (reg['generation_id'],reg['registration_ref'],reg['registry_namespace_sha256']))
            return {'generation':{key:reg[key] for key in ('generation_id','registration_ref','registry_namespace_sha256')}}
        main = _operation(connection,deadline,initialize_main,write=True)
        operations.append(main)
        if main['state']!='ok': return _result(main['state'],data={'registration_state':'pending'},operations=operations)
    return _finish_registration(ctx,main,registry,deadline,operations)


def reopen_native_finance_journal(connection, *, registry_connection, workspace,
        fixture_root, registry_root, deadline):
    ctx = _context(connection,registry_connection,workspace,fixture_root,registry_root)
    # Explicitly admit each newly opened connection to the existing native
    # DELETE/EXTRA policy. This does not create or adopt any finance schema.
    policies=[]
    for conn in (connection,registry_connection):
        policy=_operation(conn,deadline,lambda:{'native_connection_policy':True},initialize=True)
        policies.append(policy)
        if policy['state']!='ok': return _result(policy['state'],operations=policies)
    main = _main_generation(ctx,deadline)
    registry = _registry_row(ctx,deadline)
    operations = [*policies,main,registry]
    if main['state']!='ok' or registry['state']!='ok':
        return _result('unready',operations=operations)
    return _finish_registration(ctx,main,registry,deadline,operations)


def _cap(capability, connection, deadline=None):
    if type(capability) is not NativeFinanceJournal or capability not in _CAPS:
        raise ValueError('native finance capability identity required')
    ctx = _CAPS[capability]
    if ctx['connection'] is not connection: raise ValueError('native finance connection differs')
    _check_context(ctx, deadline)
    _namespace_fence(connection, deadline)
    _namespace_fence(ctx['registry_connection'], deadline)
    return ctx


def inspect_native_finance_journal(capability, *, connection, deadline_monotonic=None):
    if deadline_monotonic is None:
        ctx = _cap(capability,connection)
        deadline = time.monotonic()+2
    else:
        deadline = min(time.monotonic()+2, deadline_monotonic)
        ctx = _cap(capability,connection,deadline)
        remaining_sqlite_timeout(deadline)
    start, before = time.monotonic_ns(), _sample()
    bounded_read = deadline_monotonic is not None
    main = _main_generation(ctx, deadline, borrow=connection.in_transaction, bounded_read=bounded_read)
    registry = _registry_row(ctx, deadline, bounded_read=bounded_read)
    if bounded_read:
        remaining_sqlite_timeout(deadline)
    if main['state']!='ok' or registry['state']!='ok': raise _Unready('native registration read unavailable')
    reg = registry['data']['registration']
    if (main['data']['generation'] != ctx['generation'] or reg is None or reg['state']!='complete'
            or any(reg[key]!=value for key,value in ctx['generation'].items())):
        raise _Unready('native registration no longer matches')
    facts = dict(kind='native_finance_journal_registration_v1',schema_version=1,
        **ctx['generation'],database_identity=ctx['main_identity'],registry_identity=ctx['registry_identity'],
        native_read_observation=_observe(start,before,'finance_registration_read',_hash(ctx['generation'])),
        verification_flags=dict(_FLAGS))
    result = FinanceJournalFacts(_raw(facts))
    if deadline_monotonic is not None:
        remaining_sqlite_timeout(deadline)
    return result


def get_native_finance_journal_for_connection(connection):
    matches = [cap for cap,ctx in _CAPS.items() if ctx['connection'] is connection
        and ctx['pid']==os.getpid() and ctx['thread']==threading.get_ident()]
    if not matches: return None
    # Repeated genuine reopen handles for the same generation are equivalent;
    # no data-driven lookup or a default runtime path is used.
    for cap in matches: _cap(cap,connection)
    if len({_CAPS[cap]['generation']['generation_id'] for cap in matches}) != 1:
        raise _Unready('multiple native generations for connection')
    return matches[-1]


def _params(actual_params):
    if type(actual_params) is not tuple or len(actual_params)!=37:
        raise ValueError('exact original 37 normalized SQL operands required')
    for name,value in zip(TRADE_COLUMNS,actual_params):
        if value is None: continue
        if name in _TEXT_COLUMNS:
            if type(value) is not str or len(value)>32768: raise ValueError('native SQL text operand')
        elif name in _INT_COLUMNS:
            if type(value) is not int or not -2**63<=value<2**63: raise ValueError('native SQL integer operand')
        elif type(value) not in (int,float) or not math.isfinite(value):
            raise ValueError('native SQL finite numeric operand')
    if len(_raw(actual_params))>65536: raise ValueError('native SQL operand budget')
    return dict(zip(TRADE_COLUMNS,actual_params))


def _active_frame(frame):
    current = inspect.currentframe()
    try:
        while current is not None:
            if current is frame: return True
            current = current.f_back
        return False
    finally:
        del current


def bind_native_finance_request_frame(connection, capability, actual37params):
    """No SQL: bind the exact active original pre-INSERT execution frame."""
    ctx = _cap(capability,connection)
    _params(actual37params)
    from trading.native_training_qualification import _origin
    function, binding = _origin('core.database','save_trade_db')
    frame = inspect.currentframe().f_back
    while frame is not None and frame.f_code is not function.__code__: frame=frame.f_back
    if (frame is None or frame.f_globals is not function.__globals__
            or frame.f_locals.get('conn') is not connection
            or frame.f_locals.get('native_finance_sql_params') is not actual37params
            or not connection.in_transaction):
        raise ValueError('exact active original save_trade_db frame required')
    source = Path(function.__code__.co_filename).read_bytes()
    if len(source)>2*1024*1024: raise ValueError('original source budget')
    tree=ast.parse(source)
    body=next(node for node in tree.body if isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef)) and node.name=='save_trade_db')
    begin_lines, insert_lines, commit_lines=[],[],[]
    for node in ast.walk(body):
        if not isinstance(node,ast.Call) or not isinstance(node.func,ast.Attribute): continue
        if isinstance(node.func.value,ast.Name) and node.func.value.id=='conn':
            if node.func.attr=='commit': commit_lines.append(node.lineno)
            if node.func.attr=='execute' and node.args and isinstance(node.args[0],ast.Constant) and type(node.args[0].value) is str:
                sql=' '.join(node.args[0].value.split()).upper()
                if sql=='BEGIN IMMEDIATE': begin_lines.append(node.lineno)
                if sql.startswith('INSERT OR IGNORE INTO TRADES '): insert_lines.append(node.lineno)
    if (len(begin_lines)!=1 or len(insert_lines)!=1
            or not begin_lines[0]<frame.f_lineno<insert_lines[0]):
        raise ValueError('original pre-INSERT BEGIN IMMEDIATE boundary required')
    commits=[line for line in commit_lines if line>insert_lines[0]]
    if not commits: raise ValueError('original post-INSERT commit boundary missing')
    if len(_GUARDS)>=256: raise ValueError('native frame registry bounded')
    guard=NativeFinanceRequestFrame(_SEAL)
    _GUARDS[guard]=dict(cap=capability,connection=connection,frame=frame,params=actual37params,
        request_frame_id=uuid4().hex,
        generation_id=ctx['generation']['generation_id'],manifest=binding.sha256,
        insert_line=insert_lines[0],commit_line=min(commits),phase='bound',
        pid=os.getpid(),thread=threading.get_ident())
    return guard


def _inspect_request_frame(guard, *, connection, journal_capability, allow_acknowledged=False):
    if type(guard) is not NativeFinanceRequestFrame or guard not in _GUARDS:
        raise ValueError('native original request frame identity required')
    value=_GUARDS[guard]
    ctx=_cap(journal_capability,connection)
    frame=value['frame']
    if (value['cap'] is not journal_capability or value['connection'] is not connection
            or value['pid']!=os.getpid() or value['thread']!=threading.get_ident()
            or value['phase']=='acknowledged' and not allow_acknowledged or not _active_frame(frame)
            or frame.f_locals.get('native_finance_sql_params') is not value['params']
            or frame.f_locals.get('conn') is not connection):
        raise ValueError('native original request frame expired or changed')
    module=sys.modules.get('core.database')
    function=getattr(module,'save_trade_db',None)
    if (getattr(function,'__code__',None) is not frame.f_code
            or getattr(function,'__globals__',None) is not frame.f_globals):
        raise ValueError('loaded original request function changed')
    return FinanceJournalFacts(_raw(dict(kind='native_finance_request_frame_v1',
        **ctx['generation'],request_frame_id=value['request_frame_id'],actual_params_sha256=_hash(value['params']),
        frame_loaded_manifest_sha256=value['manifest'],process_id=value['pid'],thread_id=value['thread'],
        verification_flags=dict(_FLAGS))))


def inspect_native_finance_request_frame(guard, *, connection, journal_capability):
    return _inspect_request_frame(guard,connection=connection,journal_capability=journal_capability)


def inspect_native_finance_preinsert_request_frame(guard, *, connection, journal_capability):
    """Read the SAME genuine guard only before original request/INSERT work."""
    facts=_inspect_request_frame(guard,connection=connection,journal_capability=journal_capability)
    value=_GUARDS[guard]
    if (value['phase']!='bound' or not connection.in_transaction
            or value['frame'].f_lineno>=value['insert_line']):
        raise ValueError('live native pre-INSERT request frame required')
    return facts


def release_native_finance_request_frame(guard):
    """Original caller's finally: drop references only, never touch its SQL txn."""
    if guard is None: return True
    if type(guard) is not NativeFinanceRequestFrame or guard not in _GUARDS:
        return False
    value=_GUARDS[guard]
    if value['pid']!=os.getpid() or value['thread']!=threading.get_ident():
        raise ValueError('foreign native request frame cleanup')
    for ticket,record in list(_TICKETS.items()):
        if record['guard'] is guard: _TICKETS.pop(ticket,None)
    _GUARDS.pop(guard,None)
    return True


def abandon_native_finance_request_frame(guard):
    return release_native_finance_request_frame(guard)


def _find_guard(connection,cap,params):
    found=[]
    for guard,value in list(_GUARDS.items()):
        if value['connection'] is connection and value['cap'] is cap and value['params'] is params:
            inspect_native_finance_request_frame(guard,connection=connection,journal_capability=cap)
            found.append(guard)
    if len(found)!=1: raise ValueError('one exact live original request guard required')
    return found[0]


def _scope(values, checkpoint, connection, cap, generation, guard):
    bot=values['bot_name']
    mode='SIM' if values['is_sim']==1 else 'LIVE' if values['is_sim']==0 else None
    if type(bot) is not str: raise ValueError('actual SQL bot required')
    base_bot=bot.removesuffix(' (SIM)')
    if base_bot not in ('SPOT','TREND','FUTURES','FUTREND','CROSS') or mode is None:
        raise ValueError('actual five-bot mode required')
    scope=dict(bot=base_bot,mode=mode,venue=None,market_type=None,account_scope=None,
        symbol=values['symbol'],entry_id=values['entry_id'],direction=None)
    if checkpoint is None: return scope,None,None
    from trading.native_training_qualification import _origin
    from trading.native_spot_owner_checkpoint import NativeSpotOwnerCheckpoint
    from trading.native_futures_owner_checkpoint import NativeFuturesOwnerCheckpoint
    from trading.native_cross_owner_checkpoint import NativeCrossOwnerCheckpoint
    if type(checkpoint) is NativeCrossOwnerCheckpoint:
        inspector,_=_origin('trading.native_cross_owner_checkpoint','inspect_native_cross_owner_checkpoint')
    elif type(checkpoint) is NativeFuturesOwnerCheckpoint:
        inspector,_=_origin('trading.native_futures_owner_checkpoint','inspect_native_futures_owner_checkpoint')
    elif type(checkpoint) is NativeSpotOwnerCheckpoint:
        inspector,_=_origin('trading.native_spot_owner_checkpoint','inspect_native_spot_owner_checkpoint')
    else:
        inspector,_=_origin('trading.native_finance_owner_checkpoint','inspect_native_finance_owner_checkpoint')
    facts=inspector(checkpoint,connection=connection,generation_id=generation,
        transaction_guard=guard).to_native()
    actual=facts['scope']
    if (actual['bot']!=base_bot or actual['mode']!=mode or facts['entry_id']!=values['entry_id']
            or facts['symbol']!=values['symbol'] or facts['direction'] not in ('LONG','SHORT')):
        raise ValueError('native owner checkpoint differs from actual SQL operands')
    if (actual['market_type'] not in ('spot','swap')
            or values['is_futures'] != (1 if actual['market_type']=='swap' else 0)
            or actual['market_type']=='spot' and facts['direction']!='LONG'
            or values['position_type'] in ('LONG','SHORT') and values['position_type']!=facts['direction']):
        raise ValueError('native owner market/direction contradict actual SQL operands')
    for key in ('venue','market_type','account_scope'): scope[key]=actual[key]
    if 'scope_version' in actual:
        scope['scope_version']=actual['scope_version']
    scope['direction']=facts['direction']
    return scope,facts['owner_checkpoint_sha256'],facts


def prepare_native_trade_request(connection, cap, actual_params, native_owner_checkpoint, *, receipt_binding=None):
    ctx=_cap(cap,connection)
    values=_params(actual_params)
    guard=_find_guard(connection,cap,actual_params)
    frame=_GUARDS[guard]
    if frame['phase']!='bound' or frame['frame'].f_lineno>=frame['insert_line'] or not connection.in_transaction:
        raise ValueError('native request must precede its original INSERT')
    registration=inspect_native_finance_journal(cap,connection=connection).to_native()
    scope,owner_sha,owner_facts=_scope(values,native_owner_checkpoint,connection,cap,
        ctx['generation']['generation_id'],guard)
    request_sha=_hash({'generation_id':ctx['generation']['generation_id'],'actual_params':actual_params})
    envelope=_original_highlevel_envelope(receipt_binding,guard,actual_params,ctx,scope)
    deadline=time.monotonic()+2
    def body():
        _schema(connection,deadline)
        existing=_sql(connection,deadline,'SELECT actual_params,scope_json,owner_checkpoint_sha256,frame_manifest_sha256 FROM main.finance_requests_v1 WHERE request_sha256=?',(request_sha,)).fetchone()
        extended=_highlevel_profile(connection,deadline)
        metadata=envelope if extended else None
        metadata_sha=None if metadata is None else sha256(metadata).hexdigest()
        if existing is None:
            values=(request_sha,ctx['generation']['generation_id'],_hash(actual_params),_raw(actual_params),
                _raw(scope),owner_sha,frame['manifest'])
            if extended:
                _sql(connection,deadline,'INSERT INTO main.finance_requests_v1 VALUES(?,?,?,?,?,?,?,?,?)',
                    (*values,metadata,metadata_sha))
            else:
                _sql(connection,deadline,'INSERT INTO main.finance_requests_v1 VALUES(?,?,?,?,?,?,?)',values)
            return {'preexisting':False,'scope':scope,'owner_checkpoint_sha256':owner_sha}
        if extended:
            prior=_sql(connection,deadline,'SELECT highlevel_envelope,highlevel_envelope_sha256 FROM main.finance_requests_v1 WHERE request_sha256=?',
                (request_sha,)).fetchone()
            if prior is None or tuple(prior)!=(metadata,metadata_sha):
                raise _Unready('native request highlevel context differs; no overwrite or legacy backfill')
        if (bytes(existing[0])!=_raw(actual_params) or bytes(existing[1])!=_raw(scope)
                or existing[2]!=owner_sha or existing[3]!=frame['manifest']):
            raise _Unready('native request scope, owner or loaded frame conflict')
        return {'preexisting':True,'scope':json.loads(existing[1]),'owner_checkpoint_sha256':existing[2]}
    result=_operation(connection,deadline,body,write=True,borrow=True)
    if result['state']!='ok': raise _Unready('native finance request unavailable: '+result['state'])
    if len(_TICKETS)>=256: raise ValueError('native finance ticket registry bounded')
    ticket=NativeFinanceTradeTicket(_SEAL)
    _TICKETS[ticket]=dict(cap=cap,connection=connection,guard=guard,params=actual_params,
        request_sha256=request_sha,trade_id=None,prepared=result,
        frozen_subjects=_raw(dict(generation_registration=registration,actual_params=list(actual_params),
            native_scope=scope,owner_checkpoint=owner_facts,frame_manifest_sha256=frame['manifest'],
            request_frame_id=frame['request_frame_id'])),
        pid=os.getpid(),thread=threading.get_ident())
    frame['phase']='prepared'
    return ticket


def _ticket(ticket):
    if type(ticket) is not NativeFinanceTradeTicket or ticket not in _TICKETS:
        raise ValueError('native trade ticket identity required')
    value=_TICKETS[ticket]
    inspect_native_finance_request_frame(value['guard'],connection=value['connection'],journal_capability=value['cap'])
    return value,_CAPS[value['cap']],_GUARDS[value['guard']]


def attach_native_insert_result(ticket, trade_id):
    value,ctx,guard=_ticket(ticket)
    conn=value['connection']
    if (type(trade_id) is not int or not 0<trade_id<2**63 or guard['phase']!='prepared'
            or not conn.in_transaction or guard['frame'].f_lineno<=guard['insert_line']):
        raise ValueError('native post-INSERT transaction boundary required')
    cursor=guard['frame'].f_locals.get('cur')
    if (guard['frame'].f_locals.get('inserted') is not True
            or not isinstance(cursor,sqlite3.Cursor)
            or sqlite3.Cursor.connection.__get__(cursor,sqlite3.Cursor) is not conn
            or sqlite3.Cursor.rowcount.__get__(cursor,sqlite3.Cursor)!=1
            or sqlite3.Cursor.lastrowid.__get__(cursor,sqlite3.Cursor)!=trade_id):
        raise ValueError('exact original successful INSERT cursor required')
    deadline=time.monotonic()+2
    def body():
        _schema(conn,deadline)
        predicates=' AND '.join(name+' IS ?' for name in TRADE_COLUMNS)
        row=_sql(conn,deadline,f'SELECT id FROM main.trades WHERE id=? AND {predicates}',(trade_id,*value['params'])).fetchone()
        if row is None: raise _Unready('inserted trade differs from all 37 actual operands')
        existing=_sql(conn,deadline,'SELECT request_sha256 FROM main.finance_trade_links_v1 WHERE generation_id=? AND trade_id=?',
            (ctx['generation']['generation_id'],trade_id)).fetchone()
        if existing is None:
            _sql(conn,deadline,'INSERT INTO main.finance_trade_links_v1 VALUES(?,?,?)',
                (ctx['generation']['generation_id'],trade_id,value['request_sha256']))
        elif existing[0]!=value['request_sha256']: raise _Unready('native trade already linked to different operands')
        return {'trade_id':trade_id,'request_sha256':value['request_sha256']}
    result=_operation(conn,deadline,body,write=True,borrow=True)
    if result['state']!='ok': raise _Unready('native trade link unavailable: '+result['state'])
    value['trade_id']=trade_id
    guard['phase']='attached'
    return FinanceJournalFacts(_raw(result))


def begin_native_finance_commit(ticket):
    """Sample the genuine original pre-COMMIT boundary; execute no SQL."""
    value,ctx,guard=_ticket(ticket)
    if (guard['phase']!='attached' or not value['connection'].in_transaction
            or not guard['insert_line']<guard['frame'].f_lineno<guard['commit_line']
            or value.get('commit_begin') is not None):
        raise ValueError('native original pre-COMMIT boundary required')
    start=time.monotonic_ns()
    before=_sample()
    sampled=time.monotonic_ns()
    value['commit_begin']=dict(monotonic_before_ns=start,monotonic_sampled_ns=sampled,
        capture_before=before)
    guard['phase']='commit_started'
    return FinanceJournalFacts(_raw(dict(kind='native_finance_original_commit_begin_v1',
        generation_id=ctx['generation']['generation_id'],trade_id=value['trade_id'],
        request_sha256=value['request_sha256'],**value['commit_begin'],
        verification_flags=dict(_FLAGS))))


def acknowledge_native_commit(ticket):
    # Sample at function entry, BEFORE path/registry validation or any readback.
    # This cannot be manufactured from a stored request time or a later SELECT.
    returned_ns=time.monotonic_ns()
    returned_clock=_sample()
    sampled_ns=time.monotonic_ns()
    value,ctx,guard=_ticket(ticket)
    conn=value['connection']
    if (guard['phase'] not in ('attached','commit_started') or conn.in_transaction
            or guard['frame'].f_lineno<=guard['commit_line']):
        raise ValueError('native original post-COMMIT boundary required')
    begin=value.get('commit_begin')
    commit_ack_observation=None
    if (guard['phase']=='commit_started' and begin is not None
            and begin['monotonic_sampled_ns']<=returned_ns):
        subject=dict(generation_id=ctx['generation']['generation_id'],trade_id=value['trade_id'],
            request_sha256=value['request_sha256'])
        commit_ack_observation=dict(kind='native_finance_original_commit_ack_v1',**subject,
            subject_sha256=_hash(subject),monotonic_before_ns=begin['monotonic_before_ns'],
            monotonic_after_ns=returned_ns,monotonic_sampled_ns=sampled_ns,
            capture_before=begin['capture_before'],capture_after=returned_clock,
            first_ack_verified=True)
    deadline=time.monotonic()+2
    def body():
        _schema(conn,deadline)
        row=_sql(conn,deadline,'SELECT l.trade_id,r.actual_params,r.scope_json,r.owner_checkpoint_sha256 FROM main.finance_trade_links_v1 l JOIN main.finance_requests_v1 r ON r.request_sha256=l.request_sha256 WHERE l.generation_id=? AND l.trade_id=? AND r.request_sha256=?',
            (ctx['generation']['generation_id'],value['trade_id'],value['request_sha256'])).fetchone()
        if row is None or bytes(row[1])!=_raw(value['params']): raise _Unready('committed native link unavailable')
        return dict(generation_id=ctx['generation']['generation_id'],trade_id=row[0],
            request_sha256=value['request_sha256'],actual_params_sha256=_hash(value['params']),
            scope=json.loads(row[2]),owner_checkpoint_sha256=row[3])
    result=_operation(conn,deadline,body)
    if result['state']!='ok': raise _Unready('native commit readback unavailable')
    result['commit_ack_observation']=commit_ack_observation
    # This separate post-COMMIT read is available NOW. No stored data-as_of or
    # missing historical commit ACK is silently assigned an earlier timestamp.
    result['data']['verification_flags']=dict(_FLAGS)
    if commit_ack_observation is not None:
        if len(_COMMIT_OBSERVATIONS)>=512:
            raise _Unready('native finance commit observation registry bounded')
        frozen=json.loads(value['frozen_subjects'])
        final_facts=dict(kind='native_finance_commit_observation_v1',schema_version=1,
            **frozen,commit_result=result)
        # Registry values hold only immutable bytes and issuing PID/thread.
        # They retain no frame, connection, journal capability or checkpoint.
        observation=NativeFinanceCommitObservation(_SEAL)
        _COMMIT_OBSERVATIONS[observation]=(os.getpid(),threading.get_ident(),_raw(final_facts))
        value['commit_observation']=observation
    guard['phase']='acknowledged'
    return FinanceJournalFacts(_raw(result))


def take_native_finance_commit_observation(ticket):
    """Return its ONE issued observation while the original ACK frame is live."""
    if type(ticket) is not NativeFinanceTradeTicket or ticket not in _TICKETS:
        raise ValueError('native original trade ticket required')
    value=_TICKETS[ticket]
    if value['pid']!=os.getpid() or value['thread']!=threading.get_ident():
        raise ValueError('foreign native commit observation take')
    guard=_GUARDS.get(value['guard'])
    if guard is None or guard['phase']!='acknowledged':
        raise ValueError('native commit observation requires completed live ACK')
    _inspect_request_frame(value['guard'],connection=value['connection'],
        journal_capability=value['cap'],allow_acknowledged=True)
    return value.get('commit_observation')


def inspect_native_finance_commit_observation(observation):
    """Inspect an issued immutable observation, also after original frame release."""
    if type(observation) is not NativeFinanceCommitObservation or observation not in _COMMIT_OBSERVATIONS:
        raise ValueError('registered native finance commit observation required')
    row=_COMMIT_OBSERVATIONS[observation]
    pid,thread,raw=row[:3]
    if pid!=os.getpid():raise ValueError('foreign native observation process')
    if thread!=threading.get_ident() or (len(row)==4 and row[-1][2]() is not threading.current_thread()):
        from trading.native_training_qualification import _origin
        recipient,_=_origin('trading.original_trend_worker_capture','inspect_original_trend_received_observation')
        raw=recipient('trading.native_finance_journal',observation,row)
    return FinanceJournalFacts(raw)


def _bind_original_trend_worker_roster(capability,*,connection,host,roster):
    """Seal one actual original-run roster in the EXISTING native cap row.

    This adds no token registry, SQL authority, account grant or schema.
    Only the native original startup adapter may register its actual objects.
    """
    from weakref import ref
    from trading.native_training_qualification import _origin
    function,manifest=_origin('trading.original_trend_worker_capture','start_original_trend_capture_workers')
    frame=inspect.currentframe().f_back
    try:
        settings=frame.f_locals.get('settings') if frame is not None else None
        if (frame is None or frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
                or frame.f_locals.get('host') is not host or frame.f_locals.get('native_roster') is not roster
                or settings is not getattr(host,'_dev_trend_worker_capture',None)
                or settings.connection is not connection or settings.journal_capability is not capability
                or settings.issuer_thread!=threading.get_ident()):
            raise ValueError('actual native original run registration boundary required')
        ctx=_cap(capability,connection)
        if ctx.get('original_trend_worker_roster') is not None:
            raise ValueError('native cap already registered an original run')
        prepared=frame.f_locals.get('prepared')
        if type(prepared) is not dict or prepared['registration']['generation_id']!=ctx['generation']['generation_id']:
            raise ValueError('same original native generation required')
        actual,_=_origin('trading.original_trend_worker_capture','start_original_trend_capture_workers')
        if actual is not function or not manifest.matches(actual):raise ValueError('original startup source changed')
        ctx['original_trend_worker_roster']=(ref(host),ref(roster),manifest.sha256,
            tuple(ref(state['thread']) for state in roster.states))
        if host.simulation is True and getattr(settings,'closed_source_audit',False)is True:
            ctx['original_trend_SIM_source_closed_audits']=()
            ctx['original_trend_SIM_source_closed_audits_lock']=threading.RLock()
    finally:del frame


def _inspect_original_trend_worker_roster(capability,*,host,roster,recipient_thread):
    """Read only the registered weak roster on its closed native recipient.

    Intentionally does NOT inspect/use a foreign connection or adopt its cap.
    The recipient's actual reopened cap/SQL handle is verified separately.
    """
    from trading.native_training_qualification import _origin
    function,manifest=_origin('trading.original_trend_worker_capture','_handoff_roster')
    frame=inspect.currentframe().f_back
    try:
        state=frame.f_locals.get('state') if frame is not None else None
        if (frame is None or frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
                or frame.f_locals.get('roster') is not roster or type(state) is not dict
                or state['settings'].journal_capability is not capability or state['host'] is not host
                or state['thread'] is not recipient_thread or recipient_thread is not threading.current_thread()):
            raise ValueError('actual closed original native recipient required')
        if type(capability) is not NativeFinanceJournal or capability not in _CAPS:
            raise ValueError('existing registered native cap required')
        ctx=_CAPS[capability];registration=ctx.get('original_trend_worker_roster')
        if (ctx['pid']!=os.getpid() or type(registration) is not tuple or len(registration)!=4
                or registration[0]() is not host or registration[1]() is not roster
                or not any(item() is recipient_thread for item in registration[3])
                or ctx['generation']['generation_id']!=state['prepared']['registration']['generation_id']):
            raise ValueError('native original run roster is not registered')
        startup,startup_manifest=_origin('trading.original_trend_worker_capture','start_original_trend_capture_workers')
        if startup_manifest.sha256!=registration[2]:raise ValueError('registered original startup changed')
        actual,_=_origin('trading.original_trend_worker_capture','_handoff_roster')
        if actual is not function or not manifest.matches(actual):raise ValueError('original recipient gate changed')
        return ctx['generation']['generation_id']
    finally:del frame


def _bind_original_trend_emergency_recipient(capability,*,host,roster,thread):
    """Extend the same cap's weak recipient set ONLY for original shutdown."""
    from weakref import ref
    from trading.native_training_qualification import _origin
    function,manifest=_origin('trading.original_trend_worker_capture','start_original_trend_emergency_worker')
    outer,_=_origin('core.spot_bot','SpotBot._shutdown_handler_once')
    frame=inspect.currentframe().f_back
    try:
        parent=frame.f_back if frame is not None else None
        if (frame is None or parent is None or frame.f_code is not function.__code__
                or frame.f_globals is not function.__globals__ or frame.f_locals.get('roster') is not roster
                or frame.f_locals.get('thread') is not thread or frame.f_locals.get('host') is not host
                or parent.f_code is not outer.__code__ or parent.f_globals is not outer.__globals__
                or parent.f_locals.get('self') is not host or parent.f_locals.get('runner') is not thread
                or type(thread) is not threading.Thread or thread.ident is not None):
            raise ValueError('actual original shutdown Thread registration required')
        if type(capability) is not NativeFinanceJournal or capability not in _CAPS:
            raise ValueError('original registered native cap required')
        ctx=_CAPS[capability];registered=ctx.get('original_trend_worker_roster')
        if (ctx['pid']!=os.getpid() or type(registered) is not tuple or len(registered)!=4
                or registered[0]() is not host or registered[1]() is not roster
                or any(item() is thread for item in registered[3]) or len(registered[3])>=6):
            raise ValueError('bounded original same-run recipient required')
        actual,_=_origin('trading.original_trend_worker_capture','start_original_trend_emergency_worker')
        if actual is not function or not manifest.matches(actual):raise ValueError('original shutdown registration changed')
        ctx['original_trend_worker_roster']=(*registered[:3],(*registered[3],ref(thread)))
    finally:del frame


def _inspect_original_trend_sim_closed_roster(capability,*,host,roster,connection,recipient_capability):
    """Original Main receiver, same process and freshly reopened generation.

    Reuses the startup registration already held in _CAPS. Never adopts the
    source worker SQL handle; a new process has no registration and is unready.
    """
    from trading.native_training_qualification import _origin
    receive,binding=_origin('trading.original_trend_worker_capture','read_original_trend_sim_closed_source')
    frame=inspect.currentframe().f_back
    try:
        settings=frame.f_locals.get('settings')if frame is not None else None
        if(frame is None or frame.f_code is not receive.__code__ or frame.f_globals is not receive.__globals__
                or frame.f_locals.get('host')is not host or frame.f_locals.get('roster')is not roster
                or threading.current_thread()is not threading.main_thread()
                or settings is not getattr(host,'_dev_trend_worker_capture',None)
                or settings.journal_capability is not capability or settings.issuer_thread!=threading.get_ident()
                or host.BOT_NAME!='TREND' or host.simulation is not True):
            raise ValueError('actual original Main SIM closed-source receiver frame required')
        if type(capability)is not NativeFinanceJournal or capability not in _CAPS:
            raise ValueError('retained original startup native cap required')
        original=_CAPS[capability];registered=original.get('original_trend_worker_roster')
        if(original['pid']!=os.getpid() or original['thread']!=threading.get_ident()
                or type(registered)is not tuple or len(registered)!=4
                or registered[0]()is not host or registered[1]()is not roster):
            raise ValueError('same-process original registered roster required')
        recipient=_cap(recipient_capability,connection)
        current=inspect_native_finance_journal(recipient_capability,connection=connection).to_native()
        if(recipient['generation']!=original['generation'] or recipient['main_identity']!=original['main_identity']
                or recipient['registry_identity']!=original['registry_identity']
                or current['generation_id']!=original['generation']['generation_id']):
            raise ValueError('fresh same physical native generation required')
        lock=original.get('original_trend_SIM_source_closed_audits_lock')
        if lock is None:raise ValueError('original closed-source issuer anchor absent')
        with lock:
            emitted=original.get('original_trend_SIM_source_closed_audits')
        if type(emitted)is not tuple or len(emitted)!=len(roster.states):
            raise ValueError('complete original closed-source issuer anchors required')
        _,seal_binding=_origin('trading.original_trend_worker_capture','_seal_original_trend_sim_worker')
        for state in roster.states:
            if(not any(reference()is state['thread']for reference in registered[3])
                    or state['thread'].is_alive() or not state.get('worker_closed',False)
                    or state['host']is not host or state['native_roster']is not roster):
                raise ValueError('actual registered source worker join required')
            audit=state.get('SIM_source_closed_audit')
            matches=[item for item in emitted if item[0]()is state['thread']]
            if(len(matches)!=1 or matches[0][1]()is not audit or audit is None
                    or type(audit.canonical_bytes)is not bytes
                    or sha256(audit.canonical_bytes).hexdigest()!=matches[0][2]
                    or seal_binding.sha256!=matches[0][3]):
                raise ValueError('original closed source audit issuer identity differs')
        _,startup_binding=_origin('trading.original_trend_worker_capture','start_original_trend_capture_workers')
        if startup_binding.sha256!=registered[2]:raise ValueError('original startup source changed')
        actual,_=_origin('trading.original_trend_worker_capture','read_original_trend_sim_closed_source')
        if actual is not receive or not binding.matches(actual):raise ValueError('original Main receiver changed')
        return original['generation']['generation_id']
    finally:del frame


def _record_original_trend_sim_closed_audit(capability,*,state,audit,raw):
    """Anchor the actual own-seal result in the already registered cap roster.

    Public audit DATA and retained receipts alone are not an issuer. Weak exact
    identity and original bytes are required; nothing is reconstructed from DB.
    """
    from weakref import ref
    from trading.native_training_qualification import _origin
    seal,seal_binding=_origin('trading.original_trend_worker_capture','_seal_original_trend_sim_worker')
    worker,worker_binding=_origin('trading.original_trend_worker_capture','_worker')
    frame=inspect.currentframe().f_back
    parent=None
    try:
        parent=frame.f_back if frame is not None else None
        if(frame is None or parent is None or frame.f_code is not seal.__code__
                or frame.f_globals is not seal.__globals__ or frame.f_locals.get('state')is not state
                or frame.f_locals.get('audit')is not audit or frame.f_locals.get('raw')is not raw
                or parent.f_code is not worker.__code__ or parent.f_globals is not worker.__globals__
                or parent.f_locals.get('state')is not state or parent.f_locals.get('primary')is not None
                or parent.f_locals.get('cleanup_control')is not None
                or state['thread']is not threading.current_thread() or not state['start_verified']
                or state['target_calls']!=1 or state['worker_closed']is not True
                or state.get('failure_count',0)!=0 or state['cleanup_retained']
                or state['settings'].journal_capability is not capability
                or state['settings'].closed_source_audit is not True
                or state['host'].BOT_NAME!='TREND' or state['host'].simulation is not True
                or state.get('SIM_source_closed_audit')is not None
                or type(raw)is not bytes or len(raw)>262144 or audit.canonical_bytes is not raw):
            raise ValueError('actual original own-worker seal result required')
        if type(capability)is not NativeFinanceJournal or capability not in _CAPS:
            raise ValueError('existing original seal cap required')
        ctx=_CAPS[capability];registered=ctx.get('original_trend_worker_roster')
        roster=state['native_roster']
        if(ctx['pid']!=os.getpid() or type(registered)is not tuple or len(registered)!=4
                or registered[0]()is not state['host'] or registered[1]()is not roster
                or not any(item is state for item in roster.states)
                or not any(item()is state['thread']for item in registered[3])
                or ctx['generation']['generation_id']!=state['prepared']['registration']['generation_id']):
            raise ValueError('actual registered original source issuer required')
        for original,binding in((seal,seal_binding),(worker,worker_binding)):
            current,_=_origin(original.__module__,original.__qualname__)
            if current is not original or not binding.matches(current):
                raise ValueError('original closed-source issuer changed')
        lock=ctx.get('original_trend_SIM_source_closed_audits_lock')
        if lock is None:raise ValueError('original closed-source issuer opt-in absent')
        record=(ref(state['thread']),ref(audit),sha256(raw).hexdigest(),seal_binding.sha256)
        with lock:
            emitted=ctx.get('original_trend_SIM_source_closed_audits')
            if(type(emitted)is not tuple or len(emitted)>=6
                    or any(item[0]()is state['thread']for item in emitted)):
                raise ValueError('bounded single original source audit per worker required')
            ctx['original_trend_SIM_source_closed_audits']=(*emitted,record)
    finally:del frame,parent


# Original source-born credential lifecycle. No lazy/reentrant fallback and no
# per-event source reads. Private birth references have the existing Cap/Recorder
# trust boundary; this is not an all-private-state hostile-Python sandbox.
import sys as _credential_sys
from types import FunctionType as _CredentialFunctionType, CodeType as _CredentialCodeType, ModuleType as _CredentialModuleType
import trading.original_persistence_receipts as _credential_source_module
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
if (_native_type(_credential_source_module) is not _CredentialModuleType
        or _credential_sys.modules.get('trading.original_persistence_receipts') is not _credential_source_module):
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
