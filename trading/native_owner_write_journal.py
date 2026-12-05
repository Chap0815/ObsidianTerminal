"""Opt-in DEV evidence of an original LIVE claim+reservation write transaction.

One existing native finance generation/file is reused. This module never owns
the original claim transaction: its borrowed hooks execute no COMMIT/ROLLBACK.
Claim writes do not establish an entry fill, account truth or serving authority.
"""
from __future__ import annotations

import ast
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

from trading import native_finance_journal as finance

_SEAL=object()
_CAPS,_GUARDS,_TICKETS,_OBSERVATIONS=(WeakKeyDictionary() for _ in range(4))
_SCOPE={'bot','mode','venue','market_type','account_scope','symbol','entry_id','direction'}
_FALSE=dict(account_truth_verified=False,source_authority_verified=False,
    entry_fill_verified=False,serving_authorized=False,original_owner_write_verified=False)
_CLAIM_COLUMNS=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt',
    'position_type','leverage','state','extra_json','opened_at')
_RESERVATION_COLUMNS=('reservation_id','intent_id','bot_name','symbol','notional_usdt',
    'mode','status','created_at','expires_at')
_TABLES={
    'owner_claim_requests_v1':'CREATE TABLE owner_claim_requests_v1 (request_frame_id TEXT PRIMARY KEY, generation_id TEXT NOT NULL, request_sha256 TEXT NOT NULL UNIQUE, actual_params BLOB NOT NULL, native_scope BLOB NOT NULL, frame_manifest_sha256 TEXT NOT NULL, caller_manifest_sha256 TEXT NOT NULL)',
    'owner_reservation_requests_v1':'CREATE TABLE owner_reservation_requests_v1 (request_frame_id TEXT PRIMARY KEY, generation_id TEXT NOT NULL, request_sha256 TEXT NOT NULL UNIQUE, actual_params BLOB NOT NULL)',
    'owner_write_effects_v1':'CREATE TABLE owner_write_effects_v1 (request_frame_id TEXT PRIMARY KEY, generation_id TEXT NOT NULL, claim_request_sha256 TEXT NOT NULL, reservation_request_sha256 TEXT NOT NULL, claim_effect BLOB NOT NULL, reservation_effect BLOB NOT NULL)',
}
_TARGETS=('bot_open_positions','portfolio_reservations',*tuple(_TABLES))


class _Token:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('native owner-write token is not data')
        return super().__new__(cls)
    def __reduce__(self):raise TypeError('native owner-write token cannot be serialized')
    def __copy__(self):raise TypeError('native owner-write token cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('native owner-write token cannot be copied')


class NativeOwnerWriteJournal(_Token):pass
class NativeOwnerClaimFrame(_Token):pass
class NativeOwnerClaimTicket(_Token):pass
class NativeOwnerWriteObservation(_Token):pass


def _facts(value):return finance.FinanceJournalFacts(finance._raw(value))


def _target_fence(conn,deadline):
    """Inspect only existing schemas; querying TEMP blindly would create it."""
    databases=finance._sql(conn,deadline,'PRAGMA database_list').fetchall()
    names=[row[1] for row in databases]
    if (len(names) not in (1,2) or names.count('main')!=1
            or names.count('temp')>1 or any(name not in ('main','temp') for name in names)):
        raise ValueError('native owner journal forbids attached databases')
    if 'temp' in names:
        marks=','.join('?' for _ in _TARGETS)
        shadows=finance._sql(conn,deadline,
            f"SELECT name,type FROM temp.sqlite_master WHERE name COLLATE NOCASE IN ({marks}) AND type IN ('table','view') LIMIT 6",
            _TARGETS).fetchall()
        if shadows:raise ValueError('TEMP table/view shadows native owner target')


def _operation(conn,deadline,body,**options):
    def fenced():
        _target_fence(conn,deadline)
        data=body()
        _target_fence(conn,deadline)
        return data
    return finance._operation(conn,deadline,fenced,**options)


def _require_targets(conn,*,borrow,deadline=None):
    bounded_read = deadline is not None
    if deadline is None:deadline=time.monotonic()+2
    result=_operation(conn,deadline,lambda:{'target_schema':'main'},borrow=borrow,
                      bounded_read=bounded_read)
    if result['state']!='ok':raise ValueError('native owner target identity unavailable')


def _definitions():
    result=dict(_TABLES)
    for table in _TABLES:
        for action in ('UPDATE','DELETE'):
            name=table+'_no_'+action.lower()
            result[name]=f"CREATE TRIGGER {name} BEFORE {action} ON {table} BEGIN SELECT RAISE(ABORT,'immutable native owner write'); END"
    return result


def _schema(conn,deadline,*,initialize=False):
    expected=_definitions();names=tuple(expected)
    marks=','.join('?' for _ in names)
    actual=dict(finance._sql(conn,deadline,f'SELECT name,sql FROM main.sqlite_master WHERE name IN ({marks})',names).fetchall())
    if not actual and initialize:
        for statement in expected.values():
            main_statement=statement.replace('CREATE TABLE ','CREATE TABLE main.',1) if statement.startswith('CREATE TABLE ') else statement.replace('CREATE TRIGGER ','CREATE TRIGGER main.',1)
            finance._sql(conn,deadline,main_statement)
        actual=expected
    if actual!=expected:raise ValueError('native owner-write schema unavailable')
    marks=','.join('?' for _ in _TABLES)
    triggers=finance._sql(conn,deadline,f"SELECT name FROM main.sqlite_master WHERE type='trigger' AND tbl_name IN ({marks})",tuple(_TABLES)).fetchall()
    if {row[0] for row in triggers}!=set(expected)-set(_TABLES):
        raise ValueError('native owner-write triggers differ')


def create_dev_owner_write_journal(connection,*,journal_capability,deadline):
    """Explicit isolated DEV provisioning only, on the SAME finance database."""
    finance.remaining_sqlite_timeout(deadline)
    if connection.in_transaction:raise ValueError('idle native owner journal initialization required')
    finance._cap(journal_capability,connection)
    _require_targets(connection,borrow=False,deadline=deadline)
    registration=finance.inspect_native_finance_journal(journal_capability,connection=connection).to_native()
    result=_operation(connection,deadline,lambda:(_schema(connection,deadline,initialize=True)
        or {'generation_id':registration['generation_id']}),write=True)
    if result['state']!='ok':raise ValueError('native owner-write initialization unavailable')
    if len(_CAPS)>=128:raise ValueError('native owner-write capability budget')
    cap=NativeOwnerWriteJournal(_SEAL)
    _CAPS[cap]=dict(connection=connection,finance_cap=journal_capability,
        generation_id=registration['generation_id'],pid=os.getpid(),thread=threading.get_ident())
    return cap


def _cap(cap,connection,deadline=None):
    if type(cap) is not NativeOwnerWriteJournal or cap not in _CAPS:
        raise ValueError('registered native owner-write capability required')
    state=_CAPS[cap]
    if (state['connection'] is not connection or state['pid']!=os.getpid()
            or state['thread']!=threading.get_ident()):
        raise ValueError('native owner-write capability process/thread/connection differs')
    # Native namespaces and target identity are part of the same admission budget.
    finance._cap(state['finance_cap'], connection, deadline)
    return state


def inspect_native_owner_write_journal(capability,*,connection,deadline_monotonic=None):
    if deadline_monotonic is None:
        state = _cap(capability, connection)
        _require_targets(connection, borrow=connection.in_transaction)
        registration = finance.inspect_native_finance_journal(
            state['finance_cap'], connection=connection).to_native()
        deadline = time.monotonic() + 2
    else:
        finance.remaining_sqlite_timeout(deadline_monotonic)
        deadline = min(time.monotonic() + 2, deadline_monotonic)
        state = _cap(capability, connection, deadline)
        _require_targets(connection, borrow=connection.in_transaction, deadline=deadline)
        registration = finance.inspect_native_finance_journal(
            state['finance_cap'], connection=connection, deadline_monotonic=deadline).to_native()
    if registration['generation_id']!=state['generation_id']:raise ValueError('owner-write generation differs')
    result=_operation(connection,deadline,lambda:(_schema(connection,deadline)
        or {'generation_id':state['generation_id']}),borrow=connection.in_transaction,
        bounded_read=deadline_monotonic is not None)
    if deadline_monotonic is not None:
        finance.remaining_sqlite_timeout(deadline)
    if result['state']!='ok':raise ValueError('native owner-write journal read unavailable')
    return _facts(dict(kind='native_owner_write_journal_registration_v1',schema_version=1,
        generation_registration=registration,read_observation=result['observation'],verification_flags=dict(_FALSE)))


def get_native_owner_write_journal_for_connection(connection):
    found=[cap for cap,value in _CAPS.items() if value['connection'] is connection
        and value['pid']==os.getpid() and value['thread']==threading.get_ident()]
    for cap in found:_cap(cap,connection)
    return found[-1] if found else None


def _params(values,count):
    if type(values) is not tuple or len(values)!=count:raise ValueError('exact native owner SQL tuple required')
    for value in values:
        if type(value) is str:
            if len(value)>8192:raise ValueError('bounded native owner SQL string required')
        elif value is not None and (type(value) not in (int,float) or not math.isfinite(value)):
            raise ValueError('finite native owner SQL scalar required')
    if len(finance._raw(values))>32768:raise ValueError('native owner SQL tuple budget')
    return values


def _sql_literal(node):
    if isinstance(node,ast.Constant) and type(node.value) is str:return node.value
    if isinstance(node,ast.JoinedStr):
        return ''.join(part.value for part in node.values if isinstance(part,ast.Constant) and type(part.value) is str)
    return ''


def _boundaries(function):
    source=Path(function.__code__.co_filename).read_bytes()
    if len(source)>2*1024*1024:raise ValueError('native owner source budget')
    body=next(node for node in ast.parse(source).body if isinstance(node,ast.FunctionDef) and node.name=='_try_claim')
    begins,claims,reservations,commits=[],[],[],[]
    for node in ast.walk(body):
        if not isinstance(node,ast.Call) or not isinstance(node.func,ast.Attribute):continue
        if not isinstance(node.func.value,ast.Name) or node.func.value.id!='conn':continue
        if node.func.attr=='commit':commits.append(node.lineno)
        if node.func.attr=='execute' and node.args:
            sql=' '.join(_sql_literal(node.args[0]).split()).upper()
            if sql=='BEGIN IMMEDIATE':begins.append(node.lineno)
            if sql.startswith('INSERT INTO BOT_OPEN_POSITIONS '):claims.append(node.lineno)
            if sql.startswith('INSERT INTO PORTFOLIO_RESERVATIONS '):reservations.append(node.lineno)
    if len(begins)!=1 or len(claims)!=1 or len(reservations)!=1:
        raise ValueError('original owner transaction boundaries unavailable')
    final=[line for line in commits if line>reservations[0]]
    if not final:raise ValueError('original final owner commit missing')
    return begins[0],claims[0],reservations[0],min(final)


def bind_native_owner_claim_frame(connection,ownercap,actual_claim_params9):
    state=_cap(ownercap,connection);params=_params(actual_claim_params9,9)
    if state.get('reader_only') is True:raise ValueError('readonly owner reader cannot bind write frame')
    from trading.native_training_qualification import _origin
    function,manifest=_origin('core.database','_try_claim')
    caller,caller_manifest=_origin('core.database','claim_symbol_for_entry')
    frame=inspect.currentframe().f_back
    while frame is not None and frame.f_code is not function.__code__:frame=frame.f_back
    parent=None if frame is None else frame.f_back
    if (frame is None or frame.f_globals is not function.__globals__ or parent is None
            or parent.f_code is not caller.__code__ or parent.f_globals is not caller.__globals__
            or frame.f_locals.get('conn') is not connection
            or frame.f_locals.get('native_owner_claim_sql_params') is not params
            or frame.f_locals.get('claim_state')!='CLAIMING'
            or frame.f_locals.get('allow_existing_owner') is not False
            or not frame.f_locals.get('validated_intent_id')
            or frame.f_locals.get('normalized_reservation_mode')!='LIVE'
            or not connection.in_transaction):
        raise ValueError('genuine original LIVE claim caller chain required')
    begin,claim,reservation,commit=_boundaries(function)
    if not begin<frame.f_lineno<claim:raise ValueError('native owner guard requires original pre-claim boundary')
    expected=(frame.f_locals['bot_name'],frame.f_locals['base'],frame.f_locals['normalized_position_type'],
        'CLAIMING',frame.f_locals['claim_extra_json'],frame.f_locals['now_str'])
    if finance._raw(params[:6])!=finance._raw(expected):raise ValueError('original claim SQL operands differ')
    _require_targets(connection,borrow=True)
    if len(_GUARDS)>=256:raise ValueError('native owner frame budget')
    guard=NativeOwnerClaimFrame(_SEAL)
    _GUARDS[guard]=dict(connection=connection,cap=ownercap,frame=frame,parent=parent,
        params=params,frame_id=uuid4().hex,manifest=manifest.sha256,caller_manifest=caller_manifest.sha256,
        claim_line=claim,reservation_line=reservation,commit_line=commit,phase='bound',
        pid=os.getpid(),thread=threading.get_ident(),generation_id=state['generation_id'])
    return guard


def _guard(guard,*,allow_ack=False):
    if type(guard) is not NativeOwnerClaimFrame or guard not in _GUARDS:raise ValueError('native owner frame required')
    state=_GUARDS[guard];frame=state['frame'];parent=state['parent']
    _cap(state['cap'],state['connection'])
    module=sys.modules.get('core.database')
    function=getattr(module,'_try_claim',None);caller=getattr(module,'claim_symbol_for_entry',None)
    if (state['pid']!=os.getpid() or state['thread']!=threading.get_ident()
            or state['phase']=='acknowledged' and not allow_ack or not finance._active_frame(frame)
            or frame.f_back is not parent or parent.f_code is not getattr(caller,'__code__',None)
            or frame.f_code is not getattr(function,'__code__',None)
            or frame.f_globals is not getattr(function,'__globals__',None)
            or parent.f_globals is not getattr(caller,'__globals__',None)
            or frame.f_locals.get('conn') is not state['connection']
            or frame.f_locals.get('native_owner_claim_sql_params') is not state['params']
            or frame.f_locals.get('claim_state')!='CLAIMING'
            or frame.f_locals.get('allow_existing_owner') is not False
            or frame.f_locals.get('normalized_reservation_mode')!='LIVE'):
        raise ValueError('native owner frame expired or changed')
    return state


def inspect_native_owner_preinsert_claim_frame(guard,*,connection,owner_journal_capability):
    """Source-exact pre-INSERT proof; no SQL or new token is manufactured."""
    state=_guard(guard)
    if (state['connection'] is not connection or state['cap'] is not owner_journal_capability
            or state['phase']!='bound' or not connection.in_transaction
            or state['frame'].f_lineno>=state['claim_line']):
        raise ValueError('same genuine pre-INSERT owner frame required')
    return _facts(dict(kind='native_owner_claim_frame_v1',schema_version=1,
        request_frame_id=state['frame_id'],generation_id=state['generation_id'],
        actual_claim_params=list(state['params']),actual_claim_params_sha256=finance._hash(state['params']),
        frame_manifest_sha256=state['manifest'],caller_manifest_sha256=state['caller_manifest'],
        verification_flags=dict(_FALSE)))


def _scope(value,state):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if type(value) is dict and 'scope_version' in value:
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
        validate_credential_capture_scope(value, native=True)
    elif type(value) is not dict or set(value)!=_SCOPE:
        raise ValueError('closed native owner scope required')
    scope=json.loads(finance._raw(value));frame=state['frame'];params=state['params']
    for key in ('bot','mode','symbol','entry_id'):finance._text(scope[key],maximum=256)
    for key in ('venue','market_type','account_scope','direction'):
        if scope[key] is not None:finance._text(scope[key],maximum=256)
    if (scope['bot'] not in ('SPOT','TREND','FUTURES','FUTREND','CROSS') or scope['mode']!='LIVE'
            or scope['bot']!=params[0] or scope['symbol']!=frame.f_locals['symbol']
            or scope['entry_id']!=frame.f_locals['validated_intent_id']
            or scope['direction'] not in (None,'LONG','SHORT')
            or scope['market_type'] not in (None,'spot','swap')
            or scope['market_type'] is not None and (params[2]=='SPOT')!=(scope['market_type']=='spot')
            or scope['direction'] is not None and params[2] in ('LONG','SHORT') and params[2]!=scope['direction']
            or params[2]=='SPOT' and scope['direction'] not in (None,'LONG')):
        raise ValueError('native owner scope contradicts original SQL')
    return scope


def prepare_native_owner_claim(guard,native_scope):
    state=_guard(guard);conn=state['connection']
    if state['phase']!='bound' or not conn.in_transaction or state['frame'].f_lineno>=state['claim_line']:
        raise ValueError('native owner prepare must precede original claim INSERT')
    _require_targets(conn,borrow=True)
    registration=finance.inspect_native_finance_journal(_CAPS[state['cap']]['finance_cap'],connection=conn).to_native()
    scope=_scope(native_scope,state)
    request_sha=finance._hash(dict(request_frame_id=state['frame_id'],actual_params=state['params'],native_scope=scope))
    deadline=time.monotonic()+2
    def body():
        _schema(conn,deadline)
        finance._sql(conn,deadline,'INSERT INTO main.owner_claim_requests_v1 VALUES(?,?,?,?,?,?,?)',
            (state['frame_id'],state['generation_id'],request_sha,finance._raw(state['params']),
             finance._raw(scope),state['manifest'],state['caller_manifest']))
        return {'claim_request_sha256':request_sha}
    result=_operation(conn,deadline,body,write=True,borrow=True)
    if result['state']!='ok':raise ValueError('native owner claim request unavailable')
    if len(_TICKETS)>=256:raise ValueError('native owner ticket budget')
    ticket=NativeOwnerClaimTicket(_SEAL)
    _TICKETS[ticket]=dict(guard=guard,scope=finance._raw(scope),registration=finance._raw(registration),
        claim_request_sha256=request_sha,reservation_params=None,reservation_request_sha256=None,
        effects=None,commit_begin=None)
    state['phase']='claim_prepared'
    return ticket


def _ticket(ticket):
    if type(ticket) is not NativeOwnerClaimTicket or ticket not in _TICKETS:raise ValueError('native owner ticket required')
    value=_TICKETS[ticket]
    return value,_guard(value['guard'])


def prepare_native_owner_reservation(ticket,actual8params):
    value,state=_ticket(ticket);params=_params(actual8params,8);frame=state['frame'];conn=state['connection']
    if (state['phase']!='claim_prepared' or not conn.in_transaction
            or not state['claim_line']<frame.f_lineno<state['reservation_line']
            or frame.f_locals.get('native_owner_reservation_sql_params') is not params):
        raise ValueError('original pre-reservation boundary required')
    expected=(f"res:{frame.f_locals['validated_intent_id']}",frame.f_locals['validated_intent_id'],
        frame.f_locals['bot_name'],frame.f_locals['base'],frame.f_locals['reserved'],
        'LIVE',frame.f_locals['now_str'],frame.f_locals['expires'])
    if finance._raw(params)!=finance._raw(expected):raise ValueError('actual reservation SQL operands differ')
    request_sha=finance._hash(dict(request_frame_id=state['frame_id'],actual_params=params))
    deadline=time.monotonic()+2
    def body():
        _schema(conn,deadline)
        finance._sql(conn,deadline,'INSERT INTO main.owner_reservation_requests_v1 VALUES(?,?,?,?)',
            (state['frame_id'],state['generation_id'],request_sha,finance._raw(params)))
        return {'reservation_request_sha256':request_sha}
    result=_operation(conn,deadline,body,write=True,borrow=True)
    if result['state']!='ok':raise ValueError('native owner reservation request unavailable')
    value['reservation_params']=params;value['reservation_request_sha256']=request_sha
    state['phase']='reservation_prepared'
    return _facts(result)


def _effects(conn,deadline,state,value):
    params=state['params'];reservation=value['reservation_params']
    if reservation is None:raise ValueError('native reservation preparation missing')
    claim=finance._sql(conn,deadline,'SELECT '+','.join(_CLAIM_COLUMNS)+
        ' FROM main.bot_open_positions WHERE bot_name=? AND symbol=?',(params[0],params[1])).fetchall()
    expected=(params[0],params[1],0,'',0,0,params[2],1,'CLAIMING',params[4],params[5])
    if len(claim)!=1 or tuple(claim[0])!=expected:raise ValueError('current native claim effect differs')
    extra=json.loads(claim[0][9])
    if type(extra) is not dict or extra.get('entry_id')!=reservation[1]:raise ValueError('native claim entry differs')
    predicates=' AND '.join(name+' IS ?' for name in _RESERVATION_COLUMNS)
    expected_reservation=(*reservation[:6],'ACTIVE',*reservation[6:])
    rows=finance._sql(conn,deadline,'SELECT rowid,'+','.join(_RESERVATION_COLUMNS)+
        ' FROM main.portfolio_reservations WHERE '+predicates,expected_reservation).fetchall()
    if len(rows)!=1:raise ValueError('actual ACTIVE reservation effect differs')
    return dict(claim=dict(zip(_CLAIM_COLUMNS,claim[0])),
        reservation=dict(zip(_RESERVATION_COLUMNS,rows[0][1:])),reservation_rowid=rows[0][0])


def _native_cursor(cursor,conn):
    if (not isinstance(cursor,sqlite3.Cursor)
            or sqlite3.Cursor.connection.__get__(cursor,sqlite3.Cursor) is not conn
            or sqlite3.Cursor.rowcount.__get__(cursor,sqlite3.Cursor)!=1):
        raise ValueError('original native owner INSERT cursor required')
    return sqlite3.Cursor.lastrowid.__get__(cursor,sqlite3.Cursor)


def attach_native_owner_effects(ticket,claim_cursor,reservation_cursor):
    value,state=_ticket(ticket);frame=state['frame'];conn=state['connection']
    if (state['phase']!='reservation_prepared' or not conn.in_transaction
            or not state['reservation_line']<frame.f_lineno<state['commit_line']
            or frame.f_locals.get('cur') is not claim_cursor
            or frame.f_locals.get('native_owner_reservation_cursor') is not reservation_cursor):
        raise ValueError('original post-claim/reservation boundary required')
    _native_cursor(claim_cursor,conn)
    reservation_rowid=_native_cursor(reservation_cursor,conn)
    deadline=time.monotonic()+2
    def body():
        _schema(conn,deadline)
        effects=_effects(conn,deadline,state,value)
        if reservation_rowid!=effects['reservation_rowid']:raise ValueError('native reservation rowid differs')
        finance._sql(conn,deadline,'INSERT INTO main.owner_write_effects_v1 VALUES(?,?,?,?,?,?)',
            (state['frame_id'],state['generation_id'],value['claim_request_sha256'],
             value['reservation_request_sha256'],finance._raw(effects['claim']),finance._raw(effects['reservation'])))
        return effects
    result=_operation(conn,deadline,body,write=True,borrow=True)
    if result['state']!='ok':raise ValueError('native owner effects unavailable')
    value['effects']=finance._raw(result['data'])
    state['phase']='attached'
    return _facts(result)


def begin_native_owner_commit(ticket):
    value,state=_ticket(ticket);frame=state['frame']
    if (state['phase']!='attached' or not state['connection'].in_transaction
            or not state['reservation_line']<frame.f_lineno<state['commit_line']
            or value['commit_begin'] is not None):raise ValueError('native final owner pre-COMMIT boundary required')
    _require_targets(state['connection'],borrow=True)
    start=time.monotonic_ns();clock=finance._sample();sampled=time.monotonic_ns()
    value['commit_begin']=dict(monotonic_before_ns=start,monotonic_sampled_ns=sampled,capture_before=clock)
    state['phase']='commit_started'
    return _facts(dict(kind='native_owner_commit_begin_v1',request_frame_id=state['frame_id'],
        **value['commit_begin'],verification_flags=dict(_FALSE)))


def acknowledge_native_owner_commit(ticket):
    returned=time.monotonic_ns();clock=finance._sample();sampled=time.monotonic_ns()
    value,state=_ticket(ticket);conn=state['connection']
    if (state['phase']!='commit_started' or conn.in_transaction
            or state['frame'].f_lineno<=state['commit_line'] or value['commit_begin'] is None
            or value['commit_begin']['monotonic_sampled_ns']>returned):
        raise ValueError('native final owner COMMIT return required')
    deadline=time.monotonic()+2
    def body():
        _schema(conn,deadline)
        effects=_effects(conn,deadline,state,value)
        if finance._raw(effects)!=value['effects']:raise ValueError('native owner effects changed after COMMIT')
        row=finance._sql(conn,deadline,'SELECT generation_id,claim_request_sha256,reservation_request_sha256,claim_effect,reservation_effect FROM main.owner_write_effects_v1 WHERE request_frame_id=?',(state['frame_id'],)).fetchone()
        if (row is None or tuple(row[:3])!=(state['generation_id'],value['claim_request_sha256'],value['reservation_request_sha256'])
                or bytes(row[3])!=finance._raw(effects['claim']) or bytes(row[4])!=finance._raw(effects['reservation'])):
            raise ValueError('committed native owner journal effect differs')
        claim=finance._sql(conn,deadline,'SELECT actual_params,native_scope,frame_manifest_sha256,caller_manifest_sha256 FROM main.owner_claim_requests_v1 WHERE request_frame_id=?',(state['frame_id'],)).fetchone()
        reservation=finance._sql(conn,deadline,'SELECT actual_params FROM main.owner_reservation_requests_v1 WHERE request_frame_id=?',(state['frame_id'],)).fetchone()
        if (claim is None or reservation is None or bytes(claim[0])!=finance._raw(state['params'])
                or bytes(claim[1])!=value['scope'] or tuple(claim[2:])!=(state['manifest'],state['caller_manifest'])
                or bytes(reservation[0])!=finance._raw(value['reservation_params'])):
            raise ValueError('committed native owner requests differ')
        # The native read span binds exactly the two published effect records.
        # The native reservation rowid remains an INTERNAL comparison above;
        # it is not omitted from a supposedly reconstructible public subject.
        return {'claim':effects['claim'],'reservation':effects['reservation']}
    result=_operation(conn,deadline,body)
    if result['state']!='ok':raise ValueError('native owner committed readback unavailable')
    registration=finance.inspect_native_finance_journal(_CAPS[state['cap']]['finance_cap'],connection=conn).to_native()
    original_registration=json.loads(value['registration'])
    for key in ('generation_id','registration_ref','registry_namespace_sha256','database_identity','registry_identity'):
        if finance._raw(registration[key])!=finance._raw(original_registration[key]):raise ValueError('owner-write native generation changed')
    subject=dict(request_frame_id=state['frame_id'],generation_id=state['generation_id'],
        claim_request_sha256=value['claim_request_sha256'],reservation_request_sha256=value['reservation_request_sha256'])
    ack=dict(kind='native_original_owner_commit_ack_v1',**subject,
        monotonic_before_ns=value['commit_begin']['monotonic_before_ns'],monotonic_after_ns=returned,
        monotonic_sampled_ns=sampled,capture_before=value['commit_begin']['capture_before'],capture_after=clock,
        first_ack_verified=True)
    facts=dict(kind='native_owner_write_observation_v1',schema_version=1,request_frame_id=state['frame_id'],
        generation_registration=original_registration,native_scope=json.loads(value['scope']),
        actual_claim_params=list(state['params']),actual_reservation_params=list(value['reservation_params']),
        claim_request_sha256=value['claim_request_sha256'],reservation_request_sha256=value['reservation_request_sha256'],
        claim_effect=result['data']['claim'],reservation_effect=result['data']['reservation'],
        frame_manifest_sha256=state['manifest'],caller_manifest_sha256=state['caller_manifest'],
        commit_ack_observation=ack,read_observation=result['observation'],
        verification_flags=dict(_FALSE,original_owner_write_verified=True))
    if len(_OBSERVATIONS)>=512:raise ValueError('native owner observation budget')
    observation=NativeOwnerWriteObservation(_SEAL)
    _OBSERVATIONS[observation]=(os.getpid(),threading.get_ident(),finance._raw(facts))
    state['phase']='acknowledged'
    return observation


def inspect_native_owner_write_observation(observation):
    if type(observation) is not NativeOwnerWriteObservation or observation not in _OBSERVATIONS:
        raise ValueError('registered native owner write observation required')
    row=_OBSERVATIONS[observation]
    pid,thread,raw=row[:3]
    if pid!=os.getpid():raise ValueError('foreign native observation process')
    if thread!=threading.get_ident() or (len(row)==4 and row[-1][2]() is not threading.current_thread()):
        from trading.native_training_qualification import _origin
        recipient,_=_origin('trading.original_trend_worker_capture','inspect_original_trend_received_observation')
        raw=recipient('trading.native_owner_write_journal',observation,row)
    return finance.FinanceJournalFacts(raw)


def release_native_owner_claim_frame(guard):
    """Only release tokens/frame references; original caller owns SQL cleanup."""
    if guard is None:return True
    if type(guard) is not NativeOwnerClaimFrame or guard not in _GUARDS:return False
    value=_GUARDS[guard]
    if value['pid']!=os.getpid() or value['thread']!=threading.get_ident():raise ValueError('foreign owner frame cleanup')
    for ticket,state in list(_TICKETS.items()):
        if state['guard'] is guard:_TICKETS.pop(ticket,None)
    _GUARDS.pop(guard,None)
    return True


def reopen_dev_readonly_owner_write_journal(connection, *, journal_capability, deadline):
    """Read existing generation/schema; same native register, reader-only cap."""
    finance.remaining_sqlite_timeout(deadline)
    if connection.in_transaction:
        raise ValueError('idle recipient readonly connection required')
    finance._cap(journal_capability, connection)
    policy = _operation(connection, deadline,
        lambda: finance._sql(connection, deadline, 'PRAGMA query_only').fetchone())
    if policy['state'] != 'ok' or policy['data'] != (1,):
        raise ValueError('explicit query-only owner reader required')
    _require_targets(connection, borrow=False, deadline=deadline)
    registration = finance.inspect_native_finance_journal(
        journal_capability, connection=connection).to_native()
    result = _operation(connection, deadline,
        lambda: (_schema(connection, deadline) or {'generation_id':registration['generation_id']}))
    if result['state'] != 'ok' or len(_CAPS) >= 128:
        raise ValueError('existing native readonly owner generation unavailable')
    cap = NativeOwnerWriteJournal(_SEAL)
    _CAPS[cap] = dict(connection=connection, finance_cap=journal_capability,
        generation_id=registration['generation_id'], pid=os.getpid(),
        thread=threading.get_ident(), reader_only=True)
    return cap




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
