"""Explicit isolated DEV artifact journal; never an implicit runtime activator.

Capabilities bind trusted in-process DEV policy, not hostile Python execution.
Wire knownness, a fitted report and a JSON authorization reference confer no
permission. Native observations are separate from immutable pre-commit hashes.
The caller owns a thread-affine native handle; concurrent external use of the
same handle is unsupported. Different connections use SQLite's native locks.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
import time
import uuid

from sqlite_safety import (
    commit_sqlite_before_deadline, execute_sqlite_before_deadline,
    harden_sqlite_connection, remaining_sqlite_timeout,
    require_sqlite_rw_policy, retry_sqlite_busy_before_deadline,
    rollback_sqlite_without_wait, verify_sqlite_rw_policy,
)
from trading.expectancy_contract_codec import decode_bound_expectancy_artifact
from trading.file_paths import io_path, is_linklike, is_linklike_metadata, logical_path

_SEAL = object()
_PROCESS = uuid.uuid4().hex
_OWNERS = {}  # Strong references intentionally retain unconfirmed native owners.
_HEX = re.compile(r'[0-9a-f]{64}\Z')
_MAX_GENERATION = 2**63 - 1
_MAX_HISTORY = 4096
_OPERATIONS = frozenset(('initialize', 'stage', 'activate', 'rollback', 'revoke', 'read'))


class ArtifactStoreError(ValueError):
    pass


class _Corrupt(ArtifactStoreError):
    pass


def _raw(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                      allow_nan=False).encode('utf-8')


def _hash(value):
    return hashlib.sha256(_raw(value)).hexdigest()


def _digest(value, *, nullable=False):
    if nullable and value is None:
        return value
    if type(value) is not str or _HEX.fullmatch(value) is None:
        raise ArtifactStoreError('invalid bounded digest')
    return value


def _text(value, maximum=256):
    if type(value) is not str or not 1 <= len(value) <= maximum or value != value.strip():
        raise ArtifactStoreError('invalid bounded text')
    if any(ord(char) < 32 for char in value):
        raise ArtifactStoreError('control character in text')
    return value


def _plain_path(path, *, directory):
    path = Path(os.path.abspath(os.fspath(path)))
    for part in (path, *path.parents):
        if is_linklike(part):
            raise ArtifactStoreError('linked DEV namespace is unsupported')
    disk_path = io_path(path, keep_short=True)
    metadata = disk_path.stat()
    # Bind the type to the same sample as dev/inode, then recheck the live path.
    if directory:
        ordinary = stat.S_ISDIR(metadata.st_mode) and disk_path.is_dir()
    else:
        ordinary = stat.S_ISREG(metadata.st_mode) and disk_path.is_file() and metadata.st_nlink == 1
    if not ordinary:
        raise ArtifactStoreError('DEV namespace is not ordinary and unaliased')
    resolved = disk_path.resolve()
    if os.name == 'nt' and resolved.drive.startswith('\\\\?\\'):
        resolved = logical_path(resolved, label='DEV path')
    return resolved, (metadata.st_dev, metadata.st_ino)



def _plain_path_chain(path, *, directory):
    """Check the path, then sample the canonical directory chain."""
    path, identity = _plain_path(path, directory=directory)
    chain = []
    directories = (path, *path.parents) if directory else path.parents
    for component in directories:
        try:
            info = io_path(component).lstat()
        except FileNotFoundError:
            # Keep the logical-path retry and its error if the component is absent.
            info = component.stat()
        else:
            if is_linklike_metadata(info):
                raise ArtifactStoreError('linked DEV namespace is unsupported')
        if not stat.S_ISDIR(info.st_mode):
            raise ArtifactStoreError('DEV namespace is not ordinary and unaliased')
        chain.append((component, (info.st_dev, info.st_ino)))
    return path, identity, chain


def _database(connection):
    if not isinstance(connection, sqlite3.Connection):
        raise ArtifactStoreError('native SQLite connection required')
    rows = _database_rows(connection)
    if len(rows) != 1 or rows[0][1] != 'main' or not rows[0][2]:
        raise ArtifactStoreError('one persistent main database required')
    return _plain_path(rows[0][2], directory=False)


@dataclass(frozen=True)
class DevArtifactAuthority:
    _seal: object
    _connection: sqlite3.Connection
    workspace: Path
    workspace_identity: tuple
    fixture_root: Path
    fixture_identity: tuple
    database: Path
    database_identity: tuple
    process_id: int
    thread_id: int
    operations: frozenset
    authorization_reference: str
    scope_sha256: str | None
    artifact_sha256s: frozenset
    validation_report_sha256: str | None


def authorize_dev_artifact_store(connection, *, workspace, fixture_root, operations,
        authorization_reference, scope_sha256=None, artifact_sha256s=(), validation_report_sha256=None):
    """Trusted explicit DEV caller seam; data files cannot construct a grant.

    The separate fixture root is supplied by that caller. No user-specific paths,
    runtime database default, process-wide settings or operator approval are
    inferred here. Calling this factory is an explicit in-process policy action.
    """
    workspace, workspace_id = _plain_path(workspace, directory=True)
    fixture, fixture_id = _plain_path(fixture_root, directory=True)
    if (workspace != Path(__file__).resolve().parents[1] or fixture.is_relative_to(workspace)
            or workspace.is_relative_to(fixture)):
        raise ArtifactStoreError('explicit isolated DEV workspace required')
    path, identity = _database(connection)
    if not path.is_relative_to(fixture):
        raise ArtifactStoreError('database outside approved DEV fixture root')
    if type(operations) not in (tuple, frozenset) or not operations or any(
            type(item) is not str or item not in _OPERATIONS for item in operations):
        raise ArtifactStoreError('closed DEV operations required')
    if type(artifact_sha256s) not in (tuple, frozenset) or len(artifact_sha256s) > 64:
        raise ArtifactStoreError('bounded artifact approval set required')
    return DevArtifactAuthority(_SEAL, connection, workspace, workspace_id, fixture, fixture_id,
        path, identity, os.getpid(), threading.get_ident(), frozenset(operations),
        _text(authorization_reference), _digest(scope_sha256, nullable=True),
        frozenset(_digest(item) for item in artifact_sha256s),
        _digest(validation_report_sha256, nullable=True))


def _authorize(connection, authority, operation):
    if (type(authority) is not DevArtifactAuthority or authority._seal is not _SEAL
            or authority._connection is not connection or authority.process_id != os.getpid()
            or authority.thread_id != threading.get_ident() or operation not in authority.operations):
        raise ArtifactStoreError('explicit connection-bound DEV authority required')
    # Poisoned owners cannot perform another query merely to re-authorize.
    if _OWNERS.get(id(connection), {}).get('retained'):
        return
    if (_plain_path(authority.workspace, directory=True)[1] != authority.workspace_identity
            or _plain_path(authority.fixture_root, directory=True)[1] != authority.fixture_identity
            or _database(connection) != (authority.database, authority.database_identity)):
        raise ArtifactStoreError('DEV authority namespace changed')


@dataclass(frozen=True)
class ArtifactStoreResult:
    state: str
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


def _result(state, *, data=None, observation=None, owner_retained=False, commit_status='not_attempted'):
    return ArtifactStoreResult(state, _raw(dict(kind='dev_artifact_store_result_v1', state=state,
        data=data, native_observation=observation, owner_retained=owner_retained,
        commit_status=commit_status, serving_authorized=False, account_truth_verified=False,
        source_authority_verified=False, runtime_model_changed=False)))


def _sample():
    from core.clock import availability_time_interval_ms
    before = time.monotonic_ns()
    interval = availability_time_interval_ms()
    after = time.monotonic_ns()
    valid = (type(interval) is tuple and len(interval) == 2 and all(type(x) is int for x in interval)
             and 0 < interval[0] <= interval[1])
    return (before, after, interval if valid else None)


def _observation(start, kind, subject, identity, *, first_ack):
    end = _sample()
    known = (start[2] is not None and end[2] is not None and start[0] <= start[1] <= end[0] <= end[1]
             and start[2][0] <= end[2][0] and start[2][1] <= end[2][1])
    value = dict(kind='dev_artifact_store_native_observation_v1', observation_kind=kind,
        subject_sha256=subject, database_identity=list(identity), process_nonce=_PROCESS + '-' + str(os.getpid()),
        monotonic_before_ns=start[0], monotonic_after_ns=end[1],
        availability_status='known' if known else 'unknown',
        lower_ms=start[2][0] if known else None, upper_ms=end[2][1] if known else None,
        origin_first_ack_status='observed' if first_ack else 'unknown',
        account_or_source_authority=False)
    value['observation_sha256'] = _hash(value)
    return value


_TABLES = {
    'model_store_meta_v1': 'CREATE TABLE model_store_meta_v1 (singleton INTEGER PRIMARY KEY CHECK(singleton=1), schema_version INTEGER NOT NULL CHECK(schema_version=1))',
    'model_artifacts_v1': 'CREATE TABLE model_artifacts_v1 (artifact_sha256 TEXT PRIMARY KEY, canonical_bytes BLOB NOT NULL, payload_sha256 TEXT NOT NULL, contract_sha256 TEXT NOT NULL, scope_sha256 TEXT NOT NULL, training_report_sha256 TEXT NOT NULL, registration_request_id TEXT NOT NULL UNIQUE)',
    'model_stage_requests_v1': 'CREATE TABLE model_stage_requests_v1 (request_id TEXT PRIMARY KEY, request_sha256 TEXT NOT NULL, artifact_sha256 TEXT NOT NULL)',
    'model_activation_slots_v1': 'CREATE TABLE model_activation_slots_v1 (scope_sha256 TEXT PRIMARY KEY, generation INTEGER NOT NULL CHECK(generation>0), active_artifact_sha256 TEXT, last_event_sha256 TEXT NOT NULL)',
    'model_activation_events_v1': 'CREATE TABLE model_activation_events_v1 (request_id TEXT PRIMARY KEY, request_sha256 TEXT NOT NULL, scope_sha256 TEXT NOT NULL, prior_generation INTEGER NOT NULL CHECK(prior_generation>=0), new_generation INTEGER NOT NULL CHECK(new_generation=prior_generation+1), prior_artifact_sha256 TEXT, new_artifact_sha256 TEXT, prior_event_sha256 TEXT, action TEXT NOT NULL, event_sha256 TEXT NOT NULL UNIQUE, canonical_request BLOB NOT NULL, canonical_event BLOB NOT NULL, UNIQUE(scope_sha256,new_generation))',
}
_TRIGGERS = {}
for _table in ('model_store_meta_v1', 'model_artifacts_v1', 'model_stage_requests_v1', 'model_activation_events_v1'):
    for _action in ('UPDATE', 'DELETE'):
        _name = _table + '_no_' + _action.lower()
        _TRIGGERS[_name] = f"CREATE TRIGGER {_name} BEFORE {_action} ON {_table} BEGIN SELECT RAISE(ABORT,'immutable model journal'); END"


def _new_owner(connection):
    owner = dict(connection=connection, thread=threading.get_ident(), commit_attempted=False,
        transaction_owned=False, cursors={}, unknown_cursor=False, foreign_cursors=[], retained=False)
    _OWNERS[id(connection)] = owner
    return owner


def _close_cursors(owner):
    errors = []
    for identity, cursor in list(owner['cursors'].items()):
        try:
            if cursor.close() is not None:
                raise ArtifactStoreError('native cursor close acknowledgement unavailable')
            owner['cursors'].pop(identity, None)
        except BaseException as error:
            errors.append(error)
    if owner['unknown_cursor']:
        errors.append(ArtifactStoreError('unknown or foreign native cursor remains retained'))
    if errors:
        primary = errors[0]
        for error in errors[1:]:
            primary.add_note('Additional cursor cleanup failure: ' + type(error).__name__)
        raise primary


class _OwnedCursor:
    def __init__(self, cursor, owner):
        self.cursor, self.owner = cursor, owner
        self._rowcount = -1

    def close(self):
        identity = id(self.cursor)
        if identity in self.owner['cursors']:
            if self.cursor.close() is not None:
                raise ArtifactStoreError('native cursor close acknowledgement unavailable')
            self.owner['cursors'].pop(identity, None)

    def _fetch(self, method):
        try:
            value = method()
        except BaseException as primary:
            try:
                self.close()
            except BaseException as cleanup:
                primary.add_note('Native cursor fetch cleanup: ' + type(cleanup).__name__)
            raise
        self.close()
        return value

    def fetchone(self):
        return self._fetch(self.cursor.fetchone)

    def fetchall(self):
        return self._fetch(self.cursor.fetchall)

    @property
    def rowcount(self):
        self.close()
        return self._rowcount


class _TrackedConnection:
    """Existing safety helpers keep their policy while every SQL cursor is owned."""
    def __init__(self, connection, owner):
        self.connection, self.owner = connection, owner

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def execute(self, statement, parameters=(), *, deadline=None):
        try:
            cursor = self.connection.cursor()
        except BaseException:
            # The factory may have created a cursor before raising. Never infer
            # its closure from transaction state or a connection close alone.
            self.owner['unknown_cursor'] = True
            raise
        if not isinstance(cursor, sqlite3.Cursor) or cursor.connection is not self.connection:
            self.owner['foreign_cursors'].append(cursor)
            self.owner['unknown_cursor'] = True
            raise ArtifactStoreError('native cursor factory returned an unowned cursor')
        self.owner['cursors'][id(cursor)] = cursor  # BEFORE the original native execute.
        wrapped = _OwnedCursor(cursor, self.owner)
        if deadline is None:
            returned = cursor.execute(statement, parameters)
        else:
            returned = retry_sqlite_busy_before_deadline(
                self, deadline, lambda: cursor.execute(statement, parameters),
                in_transaction=self.connection.in_transaction,
            )
        if returned is not cursor:
            self.owner['foreign_cursors'].append(returned)
            self.owner['unknown_cursor'] = True
            raise ArtifactStoreError('native execute returned a foreign cursor')
        wrapped._rowcount = cursor.rowcount
        if cursor.description is None:
            wrapped.close()
        elif statement.startswith('PRAGMA busy_timeout='):
            wrapped.fetchall()  # This helper setter's row is never consumed by its caller.
        return wrapped


def _database_rows(connection):
    owner = _OWNERS.get(id(connection))
    standalone = owner is None
    if standalone:
        owner = _new_owner(connection)
    elif owner['retained']:
        raise ArtifactStoreError('native resource owner is unavailable')
    primary = None
    try:
        return _TrackedConnection(connection, owner).execute('PRAGMA database_list').fetchall()
    except BaseException as error:
        primary = error
        raise
    finally:
        if standalone:
            try:
                _close_cursors(owner)
            except BaseException as cleanup:
                owner['retained'] = True
                if primary is None:
                    raise
                primary.add_note('Native database cursor owner retained: ' + type(cleanup).__name__)
            else:
                _OWNERS.pop(id(connection), None)


def _sql(connection, deadline, statement, parameters=()):
    return execute_sqlite_before_deadline(_TrackedConnection(connection, _OWNERS[id(connection)]),
                                         deadline, statement, parameters)


def _schema(connection, deadline, *, initialize=False):
    names = tuple(_TABLES) + tuple(_TRIGGERS)
    placeholders = ','.join('?' for _ in names)
    rows = _sql(connection, deadline,
        f'SELECT name,sql FROM sqlite_master WHERE name IN ({placeholders})', names).fetchall()
    actual = {row[0]: row[1] for row in rows}
    expected = {**_TABLES, **_TRIGGERS}
    if not actual and initialize:
        for statement in expected.values():
            _sql(connection, deadline, statement)
        _sql(connection, deadline, 'INSERT INTO model_store_meta_v1 VALUES(1,1)')
        actual = expected
    if actual != expected:
        raise _Corrupt('model journal schema unavailable or inconsistent')
    triggers = _sql(connection, deadline,
        'SELECT name FROM sqlite_master WHERE type=? AND tbl_name IN (?,?,?,?,?)',
        ('trigger', *tuple(_TABLES))).fetchall()
    if {row[0] for row in triggers} != set(_TRIGGERS):
        raise _Corrupt('unexpected model journal trigger')
    metadata = _sql(connection, deadline, 'SELECT singleton,schema_version FROM model_store_meta_v1').fetchall()
    if [tuple(row) for row in metadata] != [(1, 1)]:
        raise _Corrupt('model journal version unavailable')


def _cleanup_owned(connection, owner):
    errors = []
    try:
        _close_cursors(owner)
    except BaseException as error:
        errors.append(error)
    if owner['transaction_owned']:
        try:
            if connection.in_transaction:
                rollback_sqlite_without_wait(_TrackedConnection(connection, owner))
            if connection.in_transaction:
                raise ArtifactStoreError('native transaction cleanup unconfirmed')
        except BaseException as error:
            errors.append(error)
    try:
        _close_cursors(owner)
    except BaseException as error:
        errors.append(error)
    if errors:
        for error in errors[1:]:
            errors[0].add_note('Additional native resource cleanup: ' + type(error).__name__)
        raise errors[0]


def _transaction_state(connection):
    try:
        return connection.in_transaction
    except BaseException:
        return None


def drain_dev_artifact_store(connection, *, close=False):
    """Explicit retry of this module's retained owner; never adopt another txn."""
    owner = _OWNERS.get(id(connection))
    if owner is None:
        return True
    if owner['connection'] is not connection or owner['thread'] != threading.get_ident():
        raise ArtifactStoreError('foreign transaction owner')
    try:
        if close:
            _close_cursors(owner)
            connection.close()
        else:
            _cleanup_owned(connection, owner)
    except BaseException:
        return False
    _OWNERS.pop(id(connection), None)
    return True


def _run(connection, authority, operation, deadline, body, *, initialize=False, readonly=False):
    _authorize(connection, authority, operation)
    remaining_sqlite_timeout(deadline)
    if id(connection) in _OWNERS:
        return _result('unavailable', owner_retained=True, commit_status='unknown')
    if (connection.in_transaction or connection.autocommit != sqlite3.LEGACY_TRANSACTION_CONTROL
            or connection.isolation_level not in ('', 'DEFERRED')):
        raise ArtifactStoreError('idle original LEGACY transaction contract required')
    owner = _new_owner(connection)
    tracked = _TrackedConnection(connection, owner)
    try:
        harden_sqlite_connection(tracked, close_on_failure=False)
        if initialize:
            require_sqlite_rw_policy(tracked, deadline=deadline, close_on_failure=False)
        else:
            verify_sqlite_rw_policy(tracked, deadline=deadline)
        start = _sample()
        owner['transaction_owned'] = True
        _sql(connection, deadline, 'BEGIN' if readonly else 'BEGIN IMMEDIATE')
        _schema(connection, deadline, initialize=initialize)
        state, data, changed, subject = body()
        if changed:
            _authorize(connection, authority, operation)
            verify_sqlite_rw_policy(tracked, deadline=deadline)
            _close_cursors(owner)
            owner['commit_attempted'] = True
            commit_sqlite_before_deadline(tracked, deadline)
            if connection.in_transaction:
                raise ArtifactStoreError('native commit returned with active transaction')
            status, suffix = 'acknowledged', 'commit_ack'
        else:
            _cleanup_owned(connection, owner)
            status, suffix = 'not_attempted', 'read'
        _authorize(connection, authority, operation)
        observation = _observation(start, operation + '_' + suffix, subject,
            authority.database_identity, first_ack=changed and not data.get('artifact_preexisting', False))
        _close_cursors(owner)
        _OWNERS.pop(id(connection), None)
        return _result(state, data=data, observation=observation, commit_status=status)
    except BaseException as error:
        # COMMIT may have completed before the caller observed an exception.
        uncertain = owner['commit_attempted'] and _transaction_state(connection) is not True
        cleaned = False
        try:
            _cleanup_owned(connection, owner)
            cleaned = True
            _OWNERS.pop(id(connection), None)
        except BaseException as cleanup:
            owner['retained'] = True
            error.add_note('DEV artifact owner retained after cleanup: ' + type(cleanup).__name__)
        status = 'unknown' if uncertain or not cleaned else 'rolled_back'
        if not isinstance(error, Exception):
            error.add_note('DEV artifact transaction outcome: ' + status)
            raise
        if isinstance(error, _Corrupt):
            return _result('unready', owner_retained=not cleaned, commit_status=status)
        busy = isinstance(error, sqlite3.OperationalError) and getattr(error, 'sqlite_errorcode', 0) & 255 in (
            sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
        if uncertain or not cleaned:
            return _result('unknown', owner_retained=not cleaned, commit_status='unknown')
        if busy or isinstance(error, TimeoutError):
            return _result('busy', commit_status=status)
        raise


def initialize_dev_artifact_store(connection, *, dev_authority, deadline):
    return _run(connection, dev_authority, 'initialize', deadline,
        lambda: ('initialized', dict(schema_version=1), True, None), initialize=True)


def _artifact(connection, deadline, digest):
    row = _sql(connection, deadline,
        'SELECT canonical_bytes,payload_sha256,contract_sha256,scope_sha256,training_report_sha256 FROM model_artifacts_v1 WHERE artifact_sha256=?',
        (digest,)).fetchone()
    if row is None or type(row[0]) is not bytes or len(row[0]) > 1146880:
        raise _Corrupt('artifact bytes unavailable')
    try:
        parsed = decode_bound_expectancy_artifact(row[0])
    except ValueError as error:
        raise _Corrupt('stored artifact invalid') from error
    native = parsed.to_native()
    if (parsed.canonical_bytes != row[0] or native['artifact_sha256'] != digest or
            tuple(row[1:]) != (native['payload_sha256'], native['contract_sha256'], native['scope_sha256'],
                              native['training_contract']['training_report_sha256'])):
        raise _Corrupt('artifact index contradicts bytes')
    return parsed


def stage_bound_expectancy_artifact(connection, *, raw_bytes, registration_request_id, dev_authority, deadline):
    _authorize(connection, dev_authority, 'stage')
    parsed = decode_bound_expectancy_artifact(raw_bytes)
    native = parsed.to_native()
    request_id = _text(registration_request_id, 128)
    digest = native['artifact_sha256']
    request_sha = _hash(dict(request_id=request_id, artifact_sha256=digest))
    if (dev_authority.scope_sha256 is not None and native['scope_sha256'] != dev_authority.scope_sha256):
        raise ArtifactStoreError('stage scope outside DEV permission')
    def body():
        existing = _sql(connection, deadline,
            'SELECT request_sha256,artifact_sha256 FROM model_stage_requests_v1 WHERE request_id=?', (request_id,)).fetchone()
        if existing is not None:
            if tuple(existing) != (request_sha, digest):
                raise ArtifactStoreError('stage request identity conflict')
            if _artifact(connection, deadline, digest).canonical_bytes != parsed.canonical_bytes:
                raise _Corrupt('stage bytes conflict')
            return 'already_staged', dict(artifact_sha256=digest), False, digest
        found = _sql(connection, deadline, 'SELECT 1 FROM model_artifacts_v1 WHERE artifact_sha256=?', (digest,)).fetchone()
        if found is None:
            _sql(connection, deadline, 'INSERT INTO model_artifacts_v1 VALUES(?,?,?,?,?,?,?)',
                (digest, parsed.canonical_bytes, native['payload_sha256'], native['contract_sha256'],
                 native['scope_sha256'], native['training_contract']['training_report_sha256'], request_id))
        elif _artifact(connection, deadline, digest).canonical_bytes != parsed.canonical_bytes:
            raise _Corrupt('content-addressed artifact conflict')
        _sql(connection, deadline, 'INSERT INTO model_stage_requests_v1 VALUES(?,?,?)', (request_id, request_sha, digest))
        return 'staged', dict(artifact_sha256=digest, unresolved_paths=list(parsed.unresolved_paths),
                             artifact_preexisting=found is not None), True, digest
    return _run(connection, dev_authority, 'stage', deadline, body)


_REQUEST_FIELDS = frozenset(('schema_version', 'kind', 'request_id', 'scope_sha256', 'expected_generation',
    'expected_active_artifact_sha256', 'expected_head_event_sha256', 'new_artifact_sha256', 'action', 'reason',
    'authorization_reference', 'validation_report_sha256'))


def _request(request):
    if type(request) is not dict or set(request) != _REQUEST_FIELDS:
        raise ArtifactStoreError('closed activation request required')
    # No nested payload is legal here: reject it before canonical encoding.
    if any(type(item) not in (str, int, type(None)) for item in request.values()):
        raise ArtifactStoreError('primitive closed activation fields required')
    value = dict(request)
    if (type(value['schema_version']) is not int or value['schema_version'] != 1
            or value['kind'] != 'dev_model_activation_request_v1'
            or type(value['expected_generation']) is not int
            or not 0 <= value['expected_generation'] < _MAX_GENERATION
            or value['action'] not in ('activate', 'rollback', 'revoke')):
        raise ArtifactStoreError('activation request domain mismatch')
    for name in ('request_id', 'reason', 'authorization_reference'):
        _text(value[name], 128 if name == 'request_id' else 256)
    for name in ('scope_sha256', 'validation_report_sha256'):
        _digest(value[name])
    for name in ('expected_active_artifact_sha256', 'expected_head_event_sha256', 'new_artifact_sha256'):
        _digest(value[name], nullable=True)
    if ((value['expected_generation'] == 0 and (value['expected_active_artifact_sha256'] is not None
            or value['expected_head_event_sha256'] is not None))
            or (value['action'] == 'revoke') != (value['new_artifact_sha256'] is None)):
        raise ArtifactStoreError('activation bootstrap/action mismatch')
    if len(_raw(value)) > 8192:
        raise ArtifactStoreError('activation request exceeds byte budget')
    return value


def _event(connection, deadline, digest):
    row = _sql(connection, deadline, 'SELECT request_id,request_sha256,scope_sha256,prior_generation,new_generation,prior_artifact_sha256,new_artifact_sha256,prior_event_sha256,action,event_sha256,canonical_request,canonical_event FROM model_activation_events_v1 WHERE event_sha256=?', (digest,)).fetchone()
    if row is None or type(row[10]) is not bytes or type(row[11]) is not bytes or len(row[10]) > 8192 or len(row[11]) > 16384:
        raise _Corrupt('event bytes unavailable')
    try:
        request = _request(json.loads(row[10]))
        event = json.loads(row[11])
        expected = _make_event(request)
        columns = (request['request_id'], _hash(request), request['scope_sha256'], request['expected_generation'],
            request['expected_generation'] + 1, request['expected_active_artifact_sha256'],
            request['new_artifact_sha256'], request['expected_head_event_sha256'], request['action'], digest)
        if (tuple(row[:10]) != columns or row[10] != _raw(request) or row[11] != _raw(event)
                or event != expected or event['event_sha256'] != digest):
            raise _Corrupt('event/request identities inconsistent')
        return event
    except (ValueError, KeyError, TypeError) as error:
        raise _Corrupt('event contract invalid') from error


def _make_event(request):
    value = dict(schema_version=1, kind='dev_model_activation_event_v1', request_id=request['request_id'],
        request_sha256=_hash(request), scope_sha256=request['scope_sha256'],
        prior_generation=request['expected_generation'], new_generation=request['expected_generation'] + 1,
        prior_artifact_sha256=request['expected_active_artifact_sha256'], new_artifact_sha256=request['new_artifact_sha256'],
        prior_event_sha256=request['expected_head_event_sha256'], action=request['action'], reason=request['reason'],
        authorization_reference=request['authorization_reference'], validation_report_sha256=request['validation_report_sha256'])
    value['event_sha256'] = _hash(value)
    return value


def _head(connection, deadline, scope):
    row = _sql(connection, deadline, 'SELECT generation,active_artifact_sha256,last_event_sha256 FROM model_activation_slots_v1 WHERE scope_sha256=?', (scope,)).fetchone()
    count = _sql(connection, deadline, 'SELECT COUNT(*) FROM model_activation_events_v1 WHERE scope_sha256=?', (scope,)).fetchone()[0]
    if row is None:
        if count:
            raise _Corrupt('orphan activation events')
        return 0, None, None
    generation, artifact, head = row
    if type(generation) is not int or not 1 <= generation <= _MAX_HISTORY or count != generation:
        raise _Corrupt('activation history unavailable or exceeds bounded read budget')
    current_artifact, current_head = artifact, head
    for number in range(generation, 0, -1):
        event = _event(connection, deadline, current_head)
        if (event['scope_sha256'] != scope or event['new_generation'] != number
                or event['new_artifact_sha256'] != current_artifact):
            raise _Corrupt('slot/history inconsistent')
        if current_artifact is not None:
            parsed = _artifact(connection, deadline, current_artifact)
            if parsed.to_native()['scope_sha256'] != scope or parsed.unresolved_paths:
                raise _Corrupt('activated artifact incompatible')
        current_artifact, current_head = event['prior_artifact_sha256'], event['prior_event_sha256']
    if current_artifact is not None or current_head is not None:
        raise _Corrupt('bootstrap history inconsistent')
    return generation, artifact, head


def apply_dev_model_activation(connection, *, request, dev_authority, deadline):
    request = _request(request)
    _authorize(connection, dev_authority, request['action'])
    if (dev_authority.scope_sha256 != request['scope_sha256']
            or dev_authority.authorization_reference != request['authorization_reference']
            or dev_authority.validation_report_sha256 != request['validation_report_sha256']
            or request['new_artifact_sha256'] is not None and request['new_artifact_sha256'] not in dev_authority.artifact_sha256s):
        raise ArtifactStoreError('request not separately approved by DEV capability')
    def body():
        prior = _sql(connection, deadline, 'SELECT event_sha256 FROM model_activation_events_v1 WHERE request_id=?', (request['request_id'],)).fetchone()
        if prior is not None:
            event = _event(connection, deadline, prior[0])
            if event['request_sha256'] != _hash(request):
                raise ArtifactStoreError('activation request identity conflict')
            return 'already_applied', dict(event=event, current_pointer_not_asserted=True), False, event['event_sha256']
        generation, active, head = _head(connection, deadline, request['scope_sha256'])
        if (generation, active, head) != (request['expected_generation'], request['expected_active_artifact_sha256'], request['expected_head_event_sha256']):
            return 'cas_conflict', dict(generation=generation, active_artifact_sha256=active, head_event_sha256=head), False, head
        if generation >= _MAX_HISTORY:
            return 'unready', dict(reason='activation_history_write_budget_exhausted'), False, head
        new_artifact = request['new_artifact_sha256']
        if new_artifact is not None:
            parsed = _artifact(connection, deadline, new_artifact)
            if parsed.to_native()['scope_sha256'] != request['scope_sha256'] or parsed.unresolved_paths:
                return 'unready', dict(reason='artifact_contract_unresolved_or_wrong_scope'), False, new_artifact
        if request['action'] == 'rollback' and not _sql(connection, deadline,
                'SELECT 1 FROM model_activation_events_v1 WHERE scope_sha256=? AND new_artifact_sha256=? LIMIT 1',
                (request['scope_sha256'], new_artifact)).fetchone():
            raise ArtifactStoreError('rollback target has no earlier activation')
        event = _make_event(request)
        if generation == 0:
            cursor = _sql(connection, deadline, 'INSERT INTO model_activation_slots_v1 VALUES(?,?,?,?)',
                (request['scope_sha256'], 1, new_artifact, event['event_sha256']))
        else:
            cursor = _sql(connection, deadline, 'UPDATE model_activation_slots_v1 SET generation=?,active_artifact_sha256=?,last_event_sha256=? WHERE scope_sha256=? AND generation=? AND active_artifact_sha256 IS ? AND last_event_sha256 IS ?',
                (generation + 1, new_artifact, event['event_sha256'], request['scope_sha256'], generation, active, head))
        if cursor.rowcount != 1:
            raise _Corrupt('conditional activation changed other than one row')
        _sql(connection, deadline, 'INSERT INTO model_activation_events_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
            (request['request_id'], _hash(request), request['scope_sha256'], generation, generation + 1,
             active, new_artifact, head, request['action'], event['event_sha256'], _raw(request), _raw(event)))
        return 'applied', dict(event=event), True, event['event_sha256']
    return _run(connection, dev_authority, request['action'], deadline, body)


def read_active_model_snapshot(connection, *, scope_sha256, dev_authority, deadline):
    _authorize(connection, dev_authority, 'read')
    scope = _digest(scope_sha256)
    if dev_authority.scope_sha256 not in (None, scope):
        raise ArtifactStoreError('read outside DEV scope')
    def body():
        generation, artifact, head = _head(connection, deadline, scope)
        native = None if artifact is None else _artifact(connection, deadline, artifact).to_native()
        data = dict(scope_sha256=scope, generation=generation, artifact=native,
            active_artifact_sha256=artifact, head_event_sha256=head,
            event=None if head is None else _event(connection, deadline, head))
        return ('snapshot' if artifact is not None else 'empty'), data, False, head
    return _run(connection, dev_authority, 'read', deadline, body, readonly=True)
