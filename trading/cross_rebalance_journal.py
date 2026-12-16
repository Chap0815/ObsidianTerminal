"""Fenced CROSS operation storage. Persisted rows are DATA, never authority.

The original synchronous create-order call must remain inside owner_scope.
An RPC exception may leave a remote UNKNOWN intent; it never proves absence.
No SQLite transaction spans any SDK call. Schema2 is readable for migration
only and cannot enter this protocol. Commit readback never remints an ACK.
"""
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
from contextvars import ContextVar
import hashlib
import json
import math
import os
import sqlite3
import sys
import threading
from uuid import uuid4

_SEAL = object()
_ACTIVE_OWNER = ContextVar("cross_rebalance_owner",default=None)
_ACTIVE = ('CLOSES', 'OPEN_READY', 'APPLYING', 'READY_COMMIT')
_TERMINAL = ('COMMITTED', 'UNCHANGED', 'SUPERSEDED')
_MAX_PLAN = 256 * 1024
_MAX_PROGRESS = 32 * 1024



class RecoveryConflict(ValueError):
    pass


def _plain(value, *, limit):
    # Iterative shape checks avoid user hooks and reject non-finite numbers.
    pending = [(value, 0)]; nodes = 0
    while pending:
        item, depth = pending.pop(); nodes += 1
        if nodes > 20000 or depth > 16:
            raise ValueError('bounded CROSS recovery data required')
        kind = type(item)
        if kind is dict:
            if len(item) > 256 or any(type(key) is not str for key in item):
                raise ValueError('plain CROSS recovery object required')
            pending.extend((child, depth+1) for child in item.values())
        elif kind in (list, tuple):
            if len(item) > 1024:
                raise ValueError('bounded CROSS recovery list required')
            pending.extend((child, depth+1) for child in item)
        elif kind is float:
            if not math.isfinite(item):
                raise ValueError('finite CROSS recovery number required')
        elif kind is int:
            if item.bit_length() > 128:
                raise ValueError('bounded CROSS recovery integer required')
        elif kind is str:
            if len(item) > limit:
                raise ValueError('bounded CROSS recovery string required')
        elif item is not None and kind is not bool:
            raise ValueError('plain CROSS recovery value required')
    raw = json.dumps(value, allow_nan=False, sort_keys=True, separators=(',', ':'))
    if len(raw.encode('utf8')) > limit:
        raise ValueError('CROSS recovery byte bound exceeded')
    return raw


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate CROSS recovery key')
        result[key] = value
    return result


def _risk(raw):
    from core.cross_bot import _decode_rebalance_state
    if type(raw) is not str or len(raw.encode('utf8')) > 2048:
        raise ValueError('bounded exact CROSS risk bytes required')
    value = json.loads(raw, object_pairs_hook=_unique)
    if type(value) is not dict or value.get('schema') != 3:
        raise RecoveryConflict('legacy CROSS risk schema requires explicit migration')
    # Reuse the original history/cursor/domain validator on a validation-only
    # projection. The accepted/stored bytes above must be schema3; this never
    # loads a legacy row or creates execution authority from that projection.
    projected = dict(value); projected['schema'] = 2
    risk = value.get('risk')
    if type(risk) is not dict:
        raise RecoveryConflict('closed CROSS risk evidence required')
    projected['risk'] = dict(risk)
    pending = risk.get('pending')
    if pending is not None:
        expected = {'id','kind','slot','through','target_sha256','plan_sha256','journal_revision'}
        if type(pending) is not dict or set(pending) != expected:
            raise RecoveryConflict('plan/revision-bound CROSS pending required')
        digest = pending['plan_sha256']; revision = pending['journal_revision']
        if (type(digest) is not str or len(digest)!=64
                or any(char not in '0123456789abcdef' for char in digest)
                or type(revision) is not int or not 0 <= revision < 2**63):
            raise RecoveryConflict('bounded CROSS plan digest/revision required')
        projected['risk']['pending'] = {key:child for key,child in pending.items()
            if key not in ('plan_sha256','journal_revision')}
    _decode_rebalance_state(_plain(projected,limit=1024))
    if _plain(value,limit=2048) != raw:
        raise RecoveryConflict('canonical CROSS risk bytes required')
    return value


def _digest(raw):
    return hashlib.sha256(raw.encode('utf8')).hexdigest()


class _Owner:
    __slots__ = ('host', 'exchange', 'scope', 'nonce', 'pid', 'thread', 'lease', 'active', 'authority', 'snapshot_operation_id', 'snapshot_generation', 'snapshot_verified', 'snapshot_reconciled', 'close_mutation_generation', 'snapshot_close_generation', 'sim_rank_observation', 'sim_slot_schedule', 'sim_boundary_observation')
    def __init__(self, seal, host, scope, lease):
        if seal is not _SEAL:
            raise TypeError('live original CROSS kernel owner required')
        self.host, self.exchange, self.scope, self.lease = host, host.ex, scope, lease
        self.nonce = uuid4().hex
        self.authority = None
        self.sim_rank_observation = None
        self.sim_slot_schedule = None
        self.sim_boundary_observation = None
        self.snapshot_operation_id=None;self.snapshot_generation=None;self.snapshot_verified=False;self.snapshot_reconciled=False
        self.close_mutation_generation=0;self.snapshot_close_generation=-1
        self.pid, self.thread, self.active = os.getpid(), threading.get_ident(), True

    def check(self, host=None):
        from core.cross_bot import CrossBot
        if (type(self) is not _Owner or self.active is not True
                or self.pid != os.getpid() or self.thread != threading.get_ident()
                or (host is not None and self.host is not host)
                or self.host.ex is not self.exchange
                or CrossBot._cross_risk_scope(self.host) != self.scope
                or self.lease is None or self.lease.fh is None or self.lease.fh.closed):
            raise RecoveryConflict('current original CROSS kernel owner required')


@contextmanager
def owner_scope(host):
    from core.cross_bot import CrossBot
    from core.symbol_locks import _acquire_close_os_lock
    scope = CrossBot._cross_risk_scope(host)
    previous = getattr(host, '_cross_operation_owner', None)
    if type(previous) is _Owner:
        previous.check(host)
        if previous.scope != scope:
            raise RecoveryConflict('CROSS owner scope changed')
        yield previous
        return
    lease = _acquire_close_os_lock('cross-rebalance:'+scope)
    owner = _Owner(_SEAL, host, scope, lease)
    host._cross_operation_owner = owner
    token = _ACTIVE_OWNER.set(owner)
    try:
        yield owner
    finally:
        # The examined order paths invoke native SDK calls synchronously. This
        # scope must never be shortened to a wrapper/Future timeout boundary.
        owner.active = False
        _ACTIVE_OWNER.reset(token)
        host._cross_operation_owner = previous
        lease.release()
        owner.lease = None


def current_owner(host):
    owner = getattr(host, '_cross_operation_owner', None)
    if type(owner) is not _Owner:
        raise RecoveryConflict('original CROSS owner scope required')
    owner.check(host)
    return owner


def _connection(connection):
    if not isinstance(connection, sqlite3.Connection) or connection.in_transaction:
        raise RecoveryConflict('fresh original CROSS writer connection required')


def _raw_risk(connection):
    row = connection.execute("SELECT param_value FROM main.bot_params WHERE bot_name='CROSS' "
        "AND param_name='REBALANCE_STATE_V2' AND length(CAST(param_value AS BLOB))<=2048").fetchone()
    if row is None or type(row[0]) is not str:
        raise RecoveryConflict('bounded committed CROSS risk state required')
    return row[0]


def _invalidate():
    from core import database
    with database._PARAM_CACHE_LOCK:
        key = ('CROSS', 'REBALANCE_STATE_V2')
        database._PARAM_CACHE_EPOCHS[key] = database._PARAM_CACHE_EPOCHS.get(key, 0)+1
        database._PARAM_CACHE.pop(key, None)


class _Writer:
    """Short native writer transaction, with observable actual COMMIT seam."""
    def __init__(self,connection,owner):
        self.connection,self.owner=connection,owner
        self.previous=None;self.invalidated=False;self.ticket=None;self.module=None

    def __enter__(self):
        from core import database
        self.owner.check();_connection(self.connection)
        self.previous=database._enable_full_sync_for_venue_boundary(self.connection)
        try:
            self.connection.execute('BEGIN IMMEDIATE')
        except BaseException as primary:
            database._restore_sync_after_venue_boundary(self.connection,self.previous,primary)
            raise
        return self

    def __exit__(self,kind,primary,traceback):
        from core import database
        try:
            if primary is not None:
                return False
            self.owner.check()
            if self.module is not None:
                self.module.begin_native_cross_risk_cas_commit(self.ticket)
            with database._PARAM_CACHE_LOCK:
                key=('CROSS','REBALANCE_STATE_V2')
                database._PARAM_CACHE_EPOCHS[key]=database._PARAM_CACHE_EPOCHS.get(key,0)+1
                database._PARAM_CACHE.pop(key,None)
                self.invalidated=True
                _native_cas_commit=self.connection.commit
                _native_cas_commit()
                _native_cas_committed=True
                if self.module is not None:
                    self.module.acknowledge_native_cross_risk_cas_commit(self.ticket)
            return False
        except BaseException as error:
            primary=error
            raise
        finally:
            try:
                if self.connection.in_transaction:
                    try:self.connection.rollback()
                    except BaseException as cleanup:
                        if primary is not None:primary.add_note('CROSS journal rollback: '+type(cleanup).__name__)
                        else:raise
                if not self.invalidated:_invalidate()
                try:
                    database._restore_sync_after_venue_boundary(self.connection,self.previous,primary)
                except BaseException as cleanup:
                    if primary is not None:primary.add_note('CROSS sync restore: '+type(cleanup).__name__)
                    else:raise
            finally:
                if self.module is not None:
                    self.module.release_native_cross_risk_cas_commit(self.ticket,primary=primary or sys.exception())


def _writer(connection,owner):
    return _Writer(connection,owner)


def _write_risk_cas(transaction,expected,target,reason):
    from core.database import _utcnow_str
    connection=transaction.connection
    _native_cas_values=(target,_utcnow_str(),reason,'CROSS','REBALANCE_STATE_V2',expected)
    _native_cas_execute=connection.execute
    transaction.module=sys.modules.get('trading.native_cross_risk_param_capture')
    if transaction.module is not None:
        transaction.ticket=transaction.module.prepare_native_cross_risk_cas_commit(
            connection,transaction,_native_cas_values)
    _native_cas_cursor=_native_cas_execute(
        "UPDATE main.bot_params SET param_value=?,updated_at=?,reason=? "
        "WHERE bot_name=? AND param_name=? AND param_value=?",_native_cas_values)
    if transaction.module is not None:
        transaction.module.attach_native_cross_risk_cas_effect(transaction.ticket,_native_cas_cursor)
    if _native_cas_cursor.rowcount!=1:
        raise RecoveryConflict('CROSS exact expected-payload CAS refused')



def read_operation(connection, operation_id):
    # Caller owns its read transaction; this returns fresh plain DATA only.
    if (type(operation_id) is not str or len(operation_id)!=32
            or any(char not in '0123456789abcdef' for char in operation_id)):
        raise RecoveryConflict('bounded CROSS operation identity required')
    # CASE bounds apply before SQLite transfers any variable-width field.
    bounds=(('operation_id',32),('scope',64),('owner_nonce',32),('phase',32),
        ('plan_json',_MAX_PLAN),('plan_sha256',64),('before_risk',2048),
        ('pending_risk',2048),('target_risk',2048),('open_budget_json',_MAX_PROGRESS),
        ('progress_json',_MAX_PROGRESS))
    fields=('operation_id','scope','revision','owner_nonce','phase','plan_json','plan_sha256',
            'before_risk','pending_risk','target_risk','open_budget_json','progress_json')
    limits=dict(bounds)
    selected=','.join("CASE WHEN typeof(revision)='integer' AND revision>=0 THEN revision END" if name=='revision' else
        "CASE WHEN typeof("+name+")='text' AND length(CAST("+name+" AS BLOB))<="+str(limits[name])+" THEN "+name+" END"
        for name in fields)
    row=connection.execute('SELECT '+selected+',open_budget_json IS NULL FROM main.cross_rebalance_operations '
        'WHERE operation_id=? LIMIT 1',(operation_id,)).fetchone()
    if row is None:
        return None
    keys = ('operation_id','scope','revision','owner_nonce','phase','plan_json','plan_sha256',
            'before_risk','pending_risk','target_risk','open_budget_json','progress_json')
    value = dict(zip(keys,row[:-1],strict=True))
    if value['open_budget_json'] is None and row[-1]!=1:
        raise RecoveryConflict('invalid or oversized CROSS open budget')
    if (type(value['revision']) is not int or value['revision']<0
            or any(type(value[key]) is not str for key in keys if key not in ('revision','open_budget_json'))):
        raise RecoveryConflict('bounded typed CROSS operation row required')
    if _digest(value['plan_json']) != value['plan_sha256']:
        raise RecoveryConflict('CROSS operation plan digest differs')
    pending = _risk(value['pending_risk'])['risk']['pending']
    if (type(pending) is not dict or value['phase'] not in _ACTIVE+_TERMINAL
            or len(value['owner_nonce'])!=32
            or any(char not in '0123456789abcdef' for char in value['owner_nonce'])):
        raise RecoveryConflict('closed original CROSS operation identity/phase required')
    final = value['phase'] in _TERMINAL
    if value['phase'] not in ('CLOSES','UNCHANGED') and value['open_budget_json'] is None:
        raise RecoveryConflict('sealed bounded CROSS open budget required')
    before=_risk(value['before_risk']);target=_risk(value['target_risk'])
    pending_payload=_risk(value['pending_risk'])
    expected_pending={**before,'risk':{**before['risk'],'pending':pending}}
    if (pending_payload!=expected_pending or target['slot']<before['slot']
            or pending['kind']=='topup' and value['target_risk']!=value['before_risk']):
        raise RecoveryConflict('frozen original CROSS pending/slot contract differs')
    if (before['risk']['pending'] is not None or target['risk']['pending'] is not None
            or before['risk']['scope']!=value['scope'] or target['risk']['scope']!=value['scope']
            or pending_payload['slot']!=before['slot']
            or pending_payload['history_b64']!=before['history_b64']
            or pending_payload['risk']['cursor']!=before['risk']['cursor']
            or pending['through']!=target['risk']['cursor'] or pending['slot']!=target['slot']
            or target['risk']['cursor']<before['risk']['cursor']):
        raise RecoveryConflict('CROSS before/pending/target plan coherence differs')
    if (type(pending) is not dict or pending['id'] != value['operation_id']
            or pending['plan_sha256'] != value['plan_sha256']
            or pending['journal_revision'] != value['revision']-int(final)
            or pending['target_sha256'] != _digest(value['target_risk'])
            or _risk(value['pending_risk'])['risk']['scope'] != value['scope']):
        raise RecoveryConflict('CROSS pending plan/journal binding differs')
    value['plan'] = json.loads(value['plan_json'], object_pairs_hook=_unique)
    if value['open_budget_json'] is not None:
        budget=json.loads(value['open_budget_json'],object_pairs_hook=_unique)
        if _plain(_budget(budget),limit=_MAX_PROGRESS)!=value['open_budget_json']:
            raise RecoveryConflict('canonical sealed CROSS budget required')
    if _plain(value['plan'], limit=_MAX_PLAN) != value['plan_json']:
        raise RecoveryConflict('canonical CROSS plan required')
    from trading.cross_rebalance_recovery import frozen_inputs
    frozen_inputs(value)
    if value['plan']['kind']!=pending['kind']:
        raise RecoveryConflict('original CROSS journal operation kind differs')
    if value['phase'] == 'SUPERSEDED':
        legs = _progress(value['progress_json'])['legs']
        if 'superseded_by_resolved_zero_fill' in legs:
            _check_opening_restriction_supersession(value, resolved_zero_fill=True)
        elif 'superseded_by_opening_restriction' in legs:
            _check_opening_restriction_supersession(value)
        else:
            _check_topup_supersession(value)
    return value



def claims_digest(connection):
    from core.database import _is_futures_ptype
    limits={'bot_name':32,'symbol':64,'position_type':16,'state':32,'opened_at':64,'extra_json':16384}
    fields=tuple(limits)
    selected=','.join("CASE WHEN typeof("+key+")='text' AND length(CAST("+key+" AS BLOB))<="+str(bound)+" THEN "+key+" END"
        for key,bound in limits.items())
    rows=connection.execute('SELECT '+selected+',extra_json IS NULL FROM main.bot_open_positions '
        "WHERE NOT (typeof(state)='text' AND length(CAST(state AS BLOB))<=32 "
        "AND UPPER(TRIM(state)) IN ('CLOSED','FLAT')) "
        'ORDER BY bot_name,symbol LIMIT 257').fetchmany(257)
    if len(rows)>256:raise RecoveryConflict('bounded original CROSS claim snapshot required')
    values=[]
    for row in rows:
        if (any(type(row[index]) is not str for index in range(5))
                or row[5] is None and row[6]!=1):
            raise RecoveryConflict('bounded typed original CROSS claim metadata required')
        if not _is_futures_ptype(row[2]):continue
        values.append([*row[:5],None if row[5] is None else _digest(row[5])])
    return _digest(_plain(values,limit=_MAX_PROGRESS))


@contextmanager
def _locked_state(host):
    from _thread import LockType
    from bot_utils.trade_state import TradeState
    state=host.state
    if type(state) is not TradeState or type(state._lock) is not LockType:
        raise RecoveryConflict('original CROSS state/lock required')
    if not state._lock.acquire(timeout=.05):
        raise RecoveryConflict('CROSS state proof lock unavailable')
    try:
        yield state._trades
    finally:
        state._lock.release()


@contextmanager
def _stable_state(host, expected_digest):
    with _locked_state(host) as rows:
        if _digest(_plain(rows,limit=_MAX_PLAN)) != expected_digest:
            raise RecoveryConflict('original CROSS state changed')
        yield


def current_entry_close_basis_complete(host):
    from core.cross_bot import CrossBot

    try:
        with _locked_state(host) as rows:
            return CrossBot._cross_close_basis_complete(host, rows)
    except RecoveryConflict:
        return False


def _progress(raw):
    value=json.loads(raw,object_pairs_hook=_unique)
    if value == {}:
        value=dict(mutation_attempted=False,unknown_seen=False,legs={})
    if (type(value) is not dict or set(value)!={'mutation_attempted','unknown_seen','legs'}
            or type(value['mutation_attempted']) is not bool
            or type(value['unknown_seen']) is not bool or type(value['legs']) is not dict):
        raise RecoveryConflict('closed CROSS mutation progress required')
    return value


def _check_topup_supersession(row):
    progress = _progress(row['progress_json'])
    plan = row['plan']
    attempt = progress['legs'].get('topup_attempt')
    proof = progress['legs'].get('superseded_by_protection')
    if (plan['kind'] != 'topup' or plan['closes'] or progress['unknown_seen']
            or not progress['mutation_attempted']
            or type(attempt) is not dict or set(attempt) != {'counted'} or attempt['counted'] is not True
            or type(proof) is not dict
            or set(proof) != {'closed_entry_ids','unsent_entry_ids','claims_sha256','state_sha256'}):
        raise RecoveryConflict('original CROSS top-up supersession proof required')
    for field, legs in (('closed_entry_ids',plan['retained']), ('unsent_entry_ids',plan['entries'])):
        ids = proof[field]
        frozen = {leg['entry_id'] for leg in legs}
        if (type(ids) is not list or not ids or any(type(identity) is not str for identity in ids)
                or ids != sorted(set(ids)) or not set(ids) <= frozen):
            raise RecoveryConflict('original CROSS supersession generations differ')
    for field in ('claims_sha256','state_sha256'):
        digest = proof[field]
        if (type(digest) is not str or len(digest) != 64
                or any(char not in '0123456789abcdef' for char in digest)):
            raise RecoveryConflict('original CROSS supersession snapshot digest required')


def _check_opening_restriction_supersession(row, *, resolved_zero_fill=False):
    progress = _progress(row['progress_json'])
    if resolved_zero_fill:
        receipt = 'superseded_by_resolved_zero_fill'
        no_fill = 'resolved_entry_ids'
        plan = row['plan']
        if (set(progress['legs']) != {receipt} or plan['kind'] != 'rebalance'
                or plan['closes'] or plan['retained'] or row['open_budget_json'] is None):
            raise RecoveryConflict('original CROSS resolved zero-fill basket required')
    else:
        receipt = 'superseded_by_opening_restriction'
        no_fill = 'rejected_entry_ids'
    proof = progress['legs'][receipt]
    lists = (no_fill, 'unsent_entry_ids', 'closed_entry_ids')
    digests = ('claims_sha256', 'state_sha256')
    if (type(proof) is not dict or set(proof) != set(lists + digests + ('closed_trade_ids',))
            or progress['unknown_seen'] or not progress['mutation_attempted']
            or resolved_zero_fill and proof['closed_entry_ids'] != []):
        raise RecoveryConflict('CROSS opening restriction supersession proof required')
    covered = []
    for key in lists:
        ids = proof[key]
        if type(ids) is not list or any(type(identity) is not str for identity in ids) or ids != sorted(set(ids)):
            raise RecoveryConflict('CROSS restricted basket generations differ')
        covered.extend(ids)
    if not proof[no_fill] or sorted(covered) != sorted(leg['entry_id'] for leg in row['plan']['entries']):
        raise RecoveryConflict('CROSS restricted basket requires all planned generations')
    trade_ids = proof['closed_trade_ids']
    if (type(trade_ids) is not dict or set(trade_ids) != set(proof['closed_entry_ids'])
            or any(type(identity) is not int or not 0 < identity <= (1 << 63) - 1 for identity in trade_ids.values())
            or len(set(trade_ids.values())) != len(trade_ids)):
        raise RecoveryConflict('CROSS restricted basket terminal trades differ')
    for key in digests:
        value = proof[key]
        if type(value) is not str or len(value) != 64 or any(c not in '0123456789abcdef' for c in value):
            raise RecoveryConflict('CROSS restricted basket snapshot digest required')
    return proof


def _advance(connection,owner,row,*,phase,budget,progress,transaction):
    revision=row['revision']+1
    pending=_risk(row['pending_risk'])
    pending['risk']['pending']['journal_revision']=revision
    raw=_plain(pending,limit=2048)
    _write_risk_cas(transaction,row['pending_risk'],raw,'cross risk operation progress')
    changed=connection.execute('UPDATE main.cross_rebalance_operations SET owner_nonce=?,revision=?,phase=?,'
        'pending_risk=?,open_budget_json=?,progress_json=? WHERE operation_id=? AND revision=? AND owner_nonce=?',
        (owner.nonce,revision,phase,raw,budget,progress,row['operation_id'],row['revision'],row['owner_nonce'])).rowcount
    if changed!=1:
        raise RecoveryConflict('CROSS journal revision CAS refused')
    return revision


def _row(connection, owner, operation_id, revision):
    row = read_operation(connection, operation_id)
    if (row is None or row['scope'] != owner.scope or row['owner_nonce'] != owner.nonce
            or type(revision) is not int or row['revision'] != revision
            or row['phase'] not in _ACTIVE or _raw_risk(connection) != row['pending_risk']):
        raise RecoveryConflict('CROSS operation owner/revision/risk differs')
    return row


@dataclass(frozen=True, slots=True)
class _Commit:
    # Issued only after this call's actual commit returned. Native capture must
    # still observe that actual commit; this metadata is not an opaque receipt.
    operation_id: str
    revision: int
    owner_nonce: str


def _require_strategy_arm(owner, plan):
    from core.cross_bot import CrossBot

    research = CrossBot._uses_research_slot_evidence(owner.host)
    strategy = 'retention_buffer3' if getattr(owner.host, '_cross_retention_buffer3', False) is True else 'baseline'
    if ((plan['version'] == 3) != research
            or research and plan['sim_retention']['strategy'] != strategy):
        raise RecoveryConflict('CROSS strategy arm differs from operation plan')


def begin(connection, owner, *, before_risk, pending_risk, target_risk, plan):
    old, pending, target = _risk(before_risk), _risk(pending_risk), _risk(target_risk)
    intent = pending['risk']['pending']
    if (old['risk']['scope'] != owner.scope or pending['risk']['scope'] != owner.scope
            or target['risk']['scope'] != owner.scope or old['risk']['pending'] is not None
            or type(intent) is not dict or target['risk']['pending'] is not None
            or intent['target_sha256'] != _digest(target_risk)):
        raise RecoveryConflict('CROSS operation risk binding differs')
    raw = _plain(plan, limit=_MAX_PLAN)
    if (type(plan) is not dict or plan.get('operation_id') != intent['id']
            or plan.get('target_sha256') != intent['target_sha256']
            or intent['plan_sha256'] != _digest(raw) or intent['journal_revision'] != 0
            or type(plan.get('before_state_sha256')) is not str
            or type(plan.get('before_claims_sha256')) is not str):
        raise RecoveryConflict('CROSS operation exact plan required')
    from trading.cross_rebalance_recovery import frozen_inputs
    frozen_inputs(dict(plan=plan,operation_id=intent['id'],target_risk=target_risk))
    _require_strategy_arm(owner, plan)
    if (pending!={**old,'risk':{**old['risk'],'pending':intent}}
            or target['slot']<old['slot'] or intent['kind']=='topup' and target_risk!=before_risk
            or plan['kind']!=intent['kind'] or pending['slot']!=old['slot']
            or pending['history_b64']!=old['history_b64'] or pending['risk']['cursor']!=old['risk']['cursor']
            or intent['through']!=target['risk']['cursor'] or intent['slot']!=target['slot']
            or target['risk']['cursor']<old['risk']['cursor']):
        raise RecoveryConflict('CROSS operation before/pending/target coherence differs')
    with _writer(connection, owner) as transaction:
        if _raw_risk(connection) != before_risk:
            raise RecoveryConflict('CROSS begin expected risk differs')
        with _stable_state(owner.host,plan['before_state_sha256']):
            if claims_digest(connection)!=plan['before_claims_sha256']:
                raise RecoveryConflict('CROSS begin claim proof differs')
        connection.execute('INSERT INTO main.cross_rebalance_operations '
            '(operation_id,scope,revision,owner_nonce,phase,plan_json,plan_sha256,'
            'before_risk,pending_risk,target_risk) VALUES (?,?,0,?,?,?,?,?,?,?)',
            (intent['id'],owner.scope,owner.nonce,'CLOSES',raw,_digest(raw),before_risk,pending_risk,target_risk))
        _write_risk_cas(transaction,before_risk,pending_risk,'cross risk apply intent')
    return _Commit(intent['id'],0,owner.nonce)


def claim(connection, owner, *, operation_id, expected_revision):
    if type(expected_revision) is not int or expected_revision<0:
        raise RecoveryConflict('exact CROSS recovery revision required')
    with _writer(connection, owner) as transaction:
        row = read_operation(connection, operation_id)
        if (row is None or row['scope'] != owner.scope or row['revision'] != expected_revision
                or row['phase'] not in _ACTIVE or _raw_risk(connection) != row['pending_risk']):
            raise RecoveryConflict('CROSS recovery admission differs')
        _require_strategy_arm(owner, row['plan'])
        # A new owner exists only after the old kernel scope is released, never
        # because a wall-clock lease expired. This is a new current-call ACK.
        _advance(connection,owner,row,phase=row['phase'],budget=row['open_budget_json'],
            progress=row['progress_json'],transaction=transaction)
    return _Commit(operation_id,expected_revision+1,owner.nonce)



def _budget(value):
    if type(value) is not dict or set(value)!={'notional_ceiling','gross_ceiling','legs'}:
        raise RecoveryConflict('closed CROSS open budget required')
    for key in ('notional_ceiling','gross_ceiling'):
        if type(value[key]) not in (int,float) or not math.isfinite(value[key]) or value[key]<0:
            raise RecoveryConflict('finite CROSS open ceiling required')
    if type(value['legs']) is not list or len(value['legs'])>256:
        raise RecoveryConflict('bounded CROSS opening list required')
    seen=set()
    for leg in value['legs']:
        if (type(leg) is not dict or set(leg)!={'base','side'} or type(leg['base']) is not str
                or not 1<=len(leg['base'])<=64 or leg['side'] not in ('LONG','SHORT')
                or leg['base'] in seen):raise RecoveryConflict('unique ordered CROSS opening list required')
        seen.add(leg['base'])
    return value


def seal_open_budget(connection, owner, *, operation_id, revision, budget):
    raw = _plain(_budget(budget), limit=_MAX_PROGRESS)
    with _writer(connection, owner) as transaction:
        row = _row(connection,owner,operation_id,revision)
        if row['phase'] != 'CLOSES' or row['open_budget_json'] is not None:
            raise RecoveryConflict('CROSS open budget already sealed')
        _advance(connection,owner,row,phase='OPEN_READY',budget=raw,progress=row['progress_json'],transaction=transaction)
    return _Commit(operation_id,revision+1,owner.nonce)


def record_progress(connection, owner, *, operation_id, revision, phase, progress):
    if phase not in _ACTIVE:
        raise ValueError('active CROSS recovery phase required')
    raw = _plain(progress, limit=_MAX_PROGRESS)
    with _writer(connection, owner) as transaction:
        row = _row(connection,owner,operation_id,revision)
        allowed = {'CLOSES':('CLOSES',), 'OPEN_READY':('APPLYING','READY_COMMIT'),
                   'APPLYING':('APPLYING','READY_COMMIT'), 'READY_COMMIT':('READY_COMMIT',)}
        if phase not in allowed[row['phase']]:
            raise RecoveryConflict('CROSS recovery phase regression refused')
        old=_progress(row['progress_json']);new=_progress(raw)
        if any(old[key] and not new[key] for key in ('mutation_attempted','unknown_seen')):
            raise RecoveryConflict('CROSS attempted/UNKNOWN progress cannot be erased')
        if not set(old['legs'])<=set(new['legs']):
            raise RecoveryConflict('CROSS generation progress cannot disappear')
        for key,prior in old['legs'].items():
            if type(prior) is dict:
                for identity in ('entry_id','client_order_id'):
                    if identity in prior and new['legs'][key].get(identity)!=prior[identity]:
                        raise RecoveryConflict('CROSS generation/client identity changed')
        _advance(connection,owner,row,phase=phase,budget=row['open_budget_json'],progress=raw,transaction=transaction)
    return _Commit(operation_id,revision+1,owner.nonce)


def has_committed_risk_target(connection, scope, risk_bytes):
    return connection.execute(
        "SELECT 1 FROM main.cross_rebalance_operations "
        "WHERE scope=? AND phase='COMMITTED' AND target_risk=? LIMIT 1",
        (scope, risk_bytes),
    ).fetchone() is not None


def is_waiting_live_epoch(connection, scope, risk_bytes):
    """Identify the audited flat LIVE epoch before its first scheduled slot."""
    from core.cross_bot import _decode_rebalance_state

    risk = _risk(risk_bytes)["risk"]
    _, history, crash_flat = _decode_rebalance_state(risk_bytes)
    if (not scope.startswith("LIVE:") or risk["scope"] != scope or history or crash_flat
            or risk["pending"] is not None or risk["reentry_slot"] is not None):
        return False
    return connection.execute("""
        SELECT 1 FROM main.bot_params AS p
        WHERE p.bot_name='CROSS' AND p.param_name='REBALANCE_STATE_V2'
          AND p.param_value=? AND p.reason='explicit administrative CROSS risk epoch reset'
          AND ? = (SELECT new_value FROM main.learning_log
                   WHERE bot_name='CROSS' AND action='CROSS_RISK_EPOCH_RESET'
                     AND param_name='REBALANCE_STATE_V2' ORDER BY rowid DESC LIMIT 1)
          AND NOT EXISTS (SELECT 1 FROM main.cross_rebalance_operations WHERE scope=?
                  AND (target_risk=? OR phase IN ('CLOSES','OPEN_READY','APPLYING','READY_COMMIT')))
          AND NOT EXISTS (SELECT 1 FROM main.trades WHERE bot_name='CROSS' AND id>?)
          AND NOT EXISTS (SELECT 1 FROM main.bot_open_positions WHERE bot_name='CROSS'
                          AND UPPER(TRIM(COALESCE(state,''))) NOT IN ('CLOSED','FLAT'))
          AND NOT EXISTS (SELECT 1 FROM main.order_intents WHERE bot_name='CROSS'
                          AND COALESCE(status,'')!='FINALIZED')
        LIMIT 1
    """, (risk_bytes, _digest(risk_bytes), scope, risk_bytes, risk["cursor"])).fetchone() is not None


def read_committed_slot_basis(connection, scope, risk_bytes):
    from trading.cross_slot_returns import validate_slot_basis

    row = connection.execute(
        "SELECT CASE WHEN typeof(progress_json)='text' AND length(CAST(progress_json AS BLOB))<=? "
        "THEN progress_json END, CASE WHEN json_valid(plan_json) THEN json_extract(plan_json,'$.version') END "
        "FROM main.cross_rebalance_operations "
        "WHERE scope=? AND phase='COMMITTED' AND target_risk=? ORDER BY rowid DESC LIMIT 1",
        (_MAX_PROGRESS, scope, risk_bytes),
    ).fetchone()
    if row is None or row[1] not in (2, 3):
        return None
    if row[0] is None:
        raise RecoveryConflict("bounded CROSS committed slot progress required")
    progress = _progress(row[0])["legs"]
    if "slot_return_basis_v2" in progress:
        basis = progress["slot_return_basis_v2"]
        return validate_slot_basis(basis) if basis is not None else None
    # Empty historical books need no generation evidence. A nonempty v1
    # cannot bind its marks to opening times, even if current IDs look alike.
    return {} if progress.get("slot_return_basis_v1") == {} else None


def finish(connection,owner,*,operation_id,revision,unchanged=False,preflight_attempt=None):
    from core.cross_bot import CrossBot, _CrossApplyAttempt
    slot_commit_before = None
    with ExitStack() as stable:
        with _writer(connection,owner) as transaction:
            row=_row(connection,owner,operation_id,revision)
            from core.cross_bot import _CrossApplyAuthority
            authority=owner.authority
            if (type(authority) is not _CrossApplyAuthority or authority.owner is not owner.host
                    or authority.active is not True or authority.owner_nonce!=owner.nonce
                    or authority.operation_id!=operation_id or authority.revision!=revision
                    or authority.target_payload!=row['target_risk']):
                raise RecoveryConflict('current complete original CROSS admission required')
            if unchanged:
                attempt=preflight_attempt;progress=_progress(row['progress_json'])
                if (row['phase']!='CLOSES' or row['open_budget_json'] is not None
                        or progress['mutation_attempted'] or progress['unknown_seen'] or progress['legs']
                        or type(attempt) is not _CrossApplyAttempt or attempt.preflight_veto is not True
                        or attempt.mutation_possible is not False or type(attempt.before_state) is not str
                        or _digest(attempt.before_state)!=row['plan']['before_state_sha256']
                        or attempt.authority is not authority
                        or getattr(attempt.authority,'operation_id',None)!=operation_id
                        or getattr(attempt.authority,'owner',None) is not owner.host
                        or getattr(attempt.authority,'owner_nonce',None)!=owner.nonce):
                    raise RecoveryConflict('original unchanged preflight/state/claim proof required')
                # Hold the real state lock through the actual writer commit.
                stable.enter_context(_stable_state(owner.host,row['plan']['before_state_sha256']))
                if claims_digest(connection)!=row['plan']['before_claims_sha256']:
                    raise RecoveryConflict('original unchanged claim proof differs')
            elif row['phase']!='READY_COMMIT':
                raise RecoveryConflict('complete original CROSS apply required')
            else:
                completion=_progress(row['progress_json'])['legs'].get('completion:'+owner.nonce)
                if (type(completion) is not dict or owner.snapshot_verified is not True
                        or owner.snapshot_operation_id!=operation_id
                        or owner.snapshot_close_generation!=owner.close_mutation_generation):
                    raise RecoveryConflict('fresh current-owner reconciliation/completion required')
                stable.enter_context(_stable_state(owner.host,completion['state_sha256']))
                if claims_digest(connection)!=completion['claims_sha256']:
                    raise RecoveryConflict('current completed CROSS claims changed')
            result=row['before_risk'] if unchanged else row['target_risk']
            progress_raw = row["progress_json"]
            if not unchanged and row["plan"]["version"] in (2, 3):
                from trading.cross_slot_returns import extend_slot_basis

                new_slot = _risk(result)["slot"] > _risk(row["before_risk"])["slot"]
                previous = None if new_slot else read_committed_slot_basis(
                    connection, owner.scope, row["before_risk"],
                )
                active = CrossBot._active_legs(owner.host, owner.host.state._trades)
                basis = extend_slot_basis(active, row["plan"], previous=previous, new_slot=new_slot)
                progress = _progress(progress_raw)
                progress["legs"]["slot_return_basis_v2"] = basis
                progress_raw = _plain(progress, limit=_MAX_PROGRESS)
                if row["plan"]["version"] == 3 and owner.host.simulation is True:
                    from trading.cross_sim_slot_time import publish_slot_commit, sample_slot_clock

                    slot_commit_before = sample_slot_clock()
                    if slot_commit_before is not None:
                        progress["legs"]["retention_slot_commit_floor_ms"] = slot_commit_before[0]
                        try:
                            progress_raw = _plain(progress, limit=_MAX_PROGRESS)
                        except ValueError:
                            slot_commit_before = None  # Optional evidence must not prevent the original commit.
            _write_risk_cas(transaction,row['pending_risk'],result,
                'cross risk intent cleared without mutation' if unchanged else 'cross risk apply committed')
            phase='UNCHANGED' if unchanged else 'COMMITTED'
            changed=connection.execute('UPDATE main.cross_rebalance_operations SET phase=?,progress_json=?,revision=revision+1 '
                'WHERE operation_id=? AND revision=? AND owner_nonce=?',
                (phase,progress_raw,operation_id,revision,owner.nonce)).rowcount
            if changed!=1:
                raise RecoveryConflict('CROSS final operation CAS refused')
            if not unchanged and row["plan"]["version"] == 2 and owner.host.simulation is True:
                try:
                    from trading.cross_sim_slot_time import publish_slot_commit, sample_slot_clock

                    slot_commit_before = sample_slot_clock()
                except Exception:
                    pass
    if slot_commit_before is not None:
        try:
            publish_slot_commit(connection, {**row, "revision": revision+1, "phase": phase,
                                             "progress_json": progress_raw}, before=slot_commit_before)
        except Exception:
            pass
    return _Commit(operation_id,revision+1,owner.nonce)


def supersede_topup(connection, owner, *, operation_id, expected_revision, state_proof):
    """Retire a partially applied top-up after a verified protection close."""
    from trading.cross_rebalance_recovery import topup_supersession_proof

    host = owner.host
    with ExitStack() as stable:
        with _writer(connection, owner) as transaction:
            row = read_operation(connection, operation_id)
            if (row is None or row['scope'] != owner.scope or type(expected_revision) is not int
                    or row['revision'] != expected_revision
                    or _raw_risk(connection) != row['pending_risk']):
                raise RecoveryConflict('CROSS top-up recovery admission differs')
            _require_strategy_arm(owner, row['plan'])
            if (row['phase'] != 'APPLYING' or row['plan']['kind'] != 'topup'
                    or row['target_risk'] != row['before_risk'] or row['plan']['closes']):
                return None
            progress = _progress(row['progress_json'])
            attempt = progress['legs'].get('topup_attempt')
            if (progress['unknown_seen'] or not progress['mutation_attempted']
                    or type(attempt) is not dict or set(attempt) != {'counted'} or attempt['counted'] is not True):
                return None
            if (host._shutdown_event.is_set()
                    or host.safe_mode is not None and host.safe_mode.is_active()
                    or host._cross_risk_snapshot_ok is not True
                    or owner.snapshot_reconciled is not True or owner.snapshot_verified is not True
                    or owner.snapshot_operation_id != operation_id
                    or owner.snapshot_close_generation != owner.close_mutation_generation
                    or owner.snapshot_generation != getattr(host, '_entry_recovery_generation', None)):
                return None
            state_sha = _digest(state_proof)
            stable.enter_context(_stable_state(host, state_sha))
            proof = topup_supersession_proof(connection, host, row, json.loads(state_proof))
            if proof is None:
                return None
            progress['legs']['superseded_by_protection'] = dict(proof, state_sha256=state_sha)
            raw_progress = _plain(progress, limit=_MAX_PROGRESS)
            _write_risk_cas(transaction, row['pending_risk'], row['before_risk'],
                            'cross top-up superseded by completed protection close')
            changed = connection.execute(
                "UPDATE main.cross_rebalance_operations SET phase='SUPERSEDED',owner_nonce=?,"
                'revision=revision+1,progress_json=? WHERE operation_id=? AND revision=? AND owner_nonce=?',
                (owner.nonce,raw_progress,operation_id,expected_revision,row['owner_nonce'])
            ).rowcount
            if changed != 1:
                raise RecoveryConflict('CROSS top-up supersession CAS refused')
    return _Commit(operation_id, expected_revision + 1, owner.nonce)


def supersede_for_opening_restriction(
    connection, owner, *, operation_id, expected_revision, state_proof, resolved_zero_fill=False,
):
    """Release the operation without consuming its slot or advancing cash history."""
    from trading.cross_rebalance_recovery import (
        opening_restriction_supersession_proof, resolved_zero_fill_open_orders_clear,
    )

    host = owner.host

    def snapshot_is_current():
        return (not host._shutdown_event.is_set() and (host.safe_mode is None or not host.safe_mode.is_active())
                and host._cross_risk_snapshot_ok is True and owner.snapshot_reconciled is True
                and owner.snapshot_verified is True and owner.snapshot_operation_id == operation_id
                and owner.snapshot_close_generation == owner.close_mutation_generation
                and owner.snapshot_generation == getattr(host, '_entry_recovery_generation', None))

    if resolved_zero_fill:
        from core.cross_bot import CrossBot

        owner.check(host)
        candidate = read_operation(connection, operation_id)
        if (candidate is None or candidate['scope'] != owner.scope
                or candidate['revision'] != expected_revision or candidate['phase'] != 'APPLYING'):
            return None
        if not resolved_zero_fill_open_orders_clear(owner.exchange, candidate['plan']['entries']):
            return None
        # An order can fill just before the open-orders read. Take the final
        # authenticated position snapshot afterwards, outside the writer.
        if not CrossBot._cross_refresh_owner_snapshot(host, operation_id):
            return None
        position_snapshot = host._entry_recovery_position_snapshot
        state_proof = CrossBot._cross_rebalance_state_proof(host)
        if state_proof is None:
            return None

    with ExitStack() as stable:
        with _writer(connection, owner) as transaction:
            row = read_operation(connection, operation_id)
            if (row is None or row['scope'] != owner.scope or row['revision'] != expected_revision
                    or _raw_risk(connection) != row['pending_risk']):
                raise RecoveryConflict('CROSS restricted operation changed before supersession')
            _require_strategy_arm(owner, row['plan'])
            progress = _progress(row['progress_json'])
            if (row['phase'] != 'APPLYING' or host.simulation is not False or progress['unknown_seen']
                    or not progress['mutation_attempted'] or not snapshot_is_current()):
                return None
            if resolved_zero_fill and (progress['legs'] or row['open_budget_json'] is None
                    or row['plan_sha256'] != candidate['plan_sha256']
                    or host._entry_recovery_position_snapshot is not position_snapshot):
                return None
            state_sha = _digest(state_proof)
            stable.enter_context(_stable_state(host, state_sha))
            snapshot = host._entry_recovery_position_snapshot
            state = json.loads(state_proof)
            if resolved_zero_fill:
                proof = opening_restriction_supersession_proof(connection, host, row, state, resolved_zero_fill=True)
                receipt = 'superseded_by_resolved_zero_fill'
                reason = 'CROSS resolved zero-fill superseded'
            else:
                proof = opening_restriction_supersession_proof(connection, host, row, state)
                receipt = 'superseded_by_opening_restriction'
                reason = 'CROSS opening restriction superseded'
            if (proof is None or host._entry_recovery_position_snapshot is not snapshot
                    or not snapshot_is_current()):
                return None
            progress['legs'][receipt] = {**proof, 'state_sha256': state_sha}
            raw_progress = _plain(progress, limit=_MAX_PROGRESS)
            _check_opening_restriction_supersession({**row, 'progress_json': raw_progress},
                                                     resolved_zero_fill=resolved_zero_fill)
            _write_risk_cas(transaction, row['pending_risk'], row['before_risk'], reason)
            changed = connection.execute(
                "UPDATE main.cross_rebalance_operations SET phase='SUPERSEDED',owner_nonce=?,"
                'revision=revision+1,progress_json=? WHERE operation_id=? AND revision=? AND owner_nonce=?',
                (owner.nonce, raw_progress, operation_id, expected_revision, row['owner_nonce']),
            ).rowcount
            if changed != 1:
                raise RecoveryConflict('CROSS opening restriction supersession CAS refused')
    return _Commit(operation_id, expected_revision + 1, owner.nonce)


def all_moves_from_superseded_openings(connection, scope, moves):
    """Check early-close rows against the exact retired operation receipt."""
    pending = set(moves)
    if not pending or None in {entry for _, entry in pending}:
        return False
    candidates = connection.execute(
        """SELECT operation_id FROM main.cross_rebalance_operations
           WHERE scope=? AND phase='SUPERSEDED' AND length(CAST(progress_json AS BLOB))<=?
             AND CASE WHEN json_valid(progress_json) THEN
                   json_type(progress_json, '$.legs.superseded_by_opening_restriction.closed_trade_ids')='object'
                 ELSE 0 END
           ORDER BY rowid DESC LIMIT 256""",
        (scope, _MAX_PROGRESS),
    ).fetchall()
    for (operation_id,) in candidates:
        row = read_operation(connection, operation_id)
        proof = _check_opening_restriction_supersession(row)
        pending.difference_update((trade, entry) for entry, trade in proof['closed_trade_ids'].items())
        if not pending:
            return True
    return False


def persist_without_operation(connection, owner, *, expected_risk, target_risk):
    old, target = _risk(expected_risk), _risk(target_risk)
    if (old['risk']['scope'] != owner.scope or target['risk']['scope'] != owner.scope
            or old['risk']['pending'] is not None or target['risk']['pending'] is not None):
        raise RecoveryConflict('CROSS standalone writer cannot overwrite an operation')
    with _writer(connection, owner) as transaction:
        if connection.execute('SELECT 1 FROM main.cross_rebalance_operations WHERE scope=? '
                "AND phase IN ('CLOSES','OPEN_READY','APPLYING','READY_COMMIT') LIMIT 1", (owner.scope,)).fetchone():
            raise RecoveryConflict('active CROSS operation blocks standalone writer')
        _write_risk_cas(transaction,expected_risk,target_risk,'cross rebalance state committed')
    return target_risk


def before_mutation(role,args=(),kwargs=None):
    owner=_ACTIVE_OWNER.get()
    if owner is None:return
    owner.check()
    if role not in ('exchange.create_order','exchange.set_leverage','exchange.set_margin_mode',
                    'exchange.contractPrivatePostPositionChangeLeverage'):
        return
    authority=owner.authority
    params=(kwargs or {}).get('params',{})
    reducing=(type(params) is dict and (params.get('reduceOnly') is True
        or type(params.get('reduceOnly')) is str and params['reduceOnly'].strip().lower() in ('true','yes','1')))
    if role=='exchange.create_order' and reducing:
        # Includes accounting-only original closes through before_close().
        # New, already-budgeted entry legs keep their own admission contract.
        owner.close_mutation_generation+=1
        owner.snapshot_verified=False
    if role=='exchange.create_order' and not reducing:
        if (authority is None or owner.snapshot_verified is not True
                or owner.snapshot_close_generation!=owner.close_mutation_generation
                or owner.snapshot_operation_id!=authority.operation_id
                or owner.snapshot_generation!=getattr(owner.host,'_entry_recovery_generation',None)
                or owner.host._cross_risk_snapshot_ok is not True):
            raise RecoveryConflict('current owner/operation snapshot required before opening RPC')
    if authority is None or authority.active is not True:
        params=(kwargs or {}).get('params',{})
        reduce_only=(type(params) is dict and (params.get('reduceOnly') is True
            or type(params.get('reduceOnly')) is str and params['reduceOnly'].strip().lower() in ('true','yes','1')))
        if role=='exchange.create_order' and not reduce_only:
            raise RecoveryConflict('live CROSS operation required before opening RPC')
        if authority is None:return  # Original emergency/account protection, still kernel/scope-fenced.
    from core.database import get_connection
    connection=get_connection();row=_row(connection,owner,authority.operation_id,authority.revision)
    progress=_progress(row['progress_json'])
    if not progress['mutation_attempted']:
        progress['mutation_attempted']=True
        phase='APPLYING' if row['phase']=='OPEN_READY' else row['phase']
        committed=record_progress(connection,owner,operation_id=authority.operation_id,
            revision=authority.revision,phase=phase,progress=progress)
        authority.revision=committed.revision
    if role=='exchange.create_order' and not reducing and not current_entry_close_basis_complete(owner.host):
        from bot_utils.futures_order import FuturesOrderNotSubmitted

        raise FuturesOrderNotSubmitted('CROSS close evidence changed before opening RPC')


def before_close(host):
    owner=_ACTIVE_OWNER.get()
    if owner is not None:
        owner.check(host)
        # A close can perform accounting/state/claim mutations even when no
        # new RPC is needed. Preserve the durable attempted-mutation barrier.
        before_mutation('exchange.create_order',kwargs={'params':{'reduceOnly':True}})


def topup_attempts(connection,scope,slot):
    if type(slot) is not int or slot<0:raise ValueError('bounded topup slot required')
    row=connection.execute("SELECT COUNT(*) FROM main.cross_rebalance_operations WHERE scope=? "
        "AND json_valid(plan_json) AND json_extract(plan_json,'$.kind')='topup' "
        "AND json_valid(target_risk) AND json_extract(target_risk,'$.slot')=? "
        "AND json_valid(progress_json) AND json_extract(progress_json,'$.legs.topup_attempt.counted')=1",
        (scope,slot)).fetchone()
    if row is None or type(row[0]) is not int:raise RecoveryConflict('durable topup attempt count unavailable')
    return row[0]
