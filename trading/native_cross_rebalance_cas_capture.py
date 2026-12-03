"""DEV evidence of the new native CROSS CAS writer, never legacy UPSERT ACKs."""
import inspect
import sqlite3
import hashlib
import json
import sys
import time
from uuid import uuid4
from weakref import ref

from trading.original_persistence_receipts import canonical,digest

_ROLES=(
    ('trading.cross_rebalance_journal','_write_risk_cas'),
    ('trading.cross_rebalance_journal','_Writer.__enter__'),
    ('trading.cross_rebalance_journal','_Writer.__exit__'),
    ('trading.cross_rebalance_journal','_Owner.check'),
    ('trading.cross_rebalance_journal','begin'),
    ('trading.cross_rebalance_journal','claim'),
    ('core.cross_bot','CrossBot._cross_claim_operation'),
    ('trading.cross_rebalance_journal','finish'),
    ('trading.cross_rebalance_journal','read_operation'),
    ('core.cross_bot','CrossBot._begin_cross_risk_apply'),
    ('core.cross_bot','CrossBot._finish_cross_risk_apply'),
)
_ROLES = _ROLES + (('trading.native_cross_rebalance_cas_capture', 'prepare'), ('trading.native_cross_rebalance_cas_capture', 'attach'), ('trading.native_cross_rebalance_cas_capture', 'begin'), ('trading.native_cross_rebalance_cas_capture', 'acknowledge'), ('trading.native_cross_rebalance_cas_capture', 'release'), ('trading.native_cross_rebalance_cas_capture', 'validate'), ('trading.native_cross_rebalance_cas_capture', '_frame'), ('trading.native_cross_rebalance_cas_capture', '_post'), ('trading.native_cross_rebalance_cas_capture', '_origins'), ('trading.native_cross_risk_param_capture', 'prepare_native_cross_risk_cas_commit'), ('trading.native_cross_risk_param_capture', 'attach_native_cross_risk_cas_effect'), ('trading.native_cross_risk_param_capture', 'begin_native_cross_risk_cas_commit'), ('trading.native_cross_risk_param_capture', 'acknowledge_native_cross_risk_cas_commit'), ('trading.native_cross_risk_param_capture', 'release_native_cross_risk_cas_commit'))

_SQL='UPDATE main.bot_params SET param_value=?,updated_at=?,reason=? WHERE bot_name=? AND param_name=? AND param_value=?'


def _cap():
    from trading import native_cross_risk_param_capture
    return native_cross_risk_param_capture


def _origins():
    from trading.native_training_qualification import _origin
    compiled={}
    return {role:_origin(*role,compiled=compiled) for role in _ROLES}


def _post(roles):
    fresh=_origins()
    for role,(function,binding) in roles.items():
        actual,current=fresh[role]
        if actual is not function or not binding.matches(actual) or current.sha256!=binding.sha256:
            raise ValueError('original CROSS CAS source changed')


def _frame(roles,role):
    function=roles[role][0];frame=sys._getframe(1)
    for _ in range(5):
        if frame is None:break
        if frame.f_code is function.__code__ and frame.f_globals is function.__globals__:
            return frame
        frame=frame.f_back
    raise ValueError('actual original CROSS CAS frame required')


def prepare(connection,transaction,values):
    cap=_cap();session=cap._ACTIVE.get()
    if session is None:return None
    state=cap._state(session);frame=caller=None
    try:
        cap._current(state)
        if state['connection'] is not connection or not connection.in_transaction:
            raise ValueError('original CAS writer transaction required')
        roles=_origins();frame=_frame(roles,('trading.cross_rebalance_journal','_write_risk_cas'))
        if (frame.f_locals.get('transaction') is not transaction
                or frame.f_locals.get('_native_cas_values') is not values
                or transaction.connection is not connection or transaction.owner.host is not state['host']):
            raise ValueError('actual CROSS CAS operands/owner required')
        transaction.owner.check(state['host']);cap._targets(connection,frame.f_locals['_native_cas_execute'])
        if (type(values) is not tuple or len(values)!=6 or any(type(value) is not str for value in values)
                or values[3:5]!=('CROSS','REBALANCE_STATE_V2')
                or max(len(values[0].encode('utf8')),len(values[5].encode('utf8')))>2048):
            raise ValueError('closed original CROSS CAS operands required')
        phase=None;caller=frame.f_back
        for _ in range(8):
            if caller is None:break
            for name,label in (('CrossBot._begin_cross_risk_apply','begin'),
                               ('CrossBot._finish_cross_risk_apply','finish'),
                               ('CrossBot._cross_claim_operation','claim')):
                function,binding=roles[('core.cross_bot',name)]
                if caller.f_code is function.__code__ and caller.f_globals is function.__globals__:
                    if caller.f_locals.get('self') is not state['host']:
                        raise ValueError('original CROSS CAS caller host differs')
                    phase=label;caller_loaded=dict(module='core.cross_bot',qualname=name,manifest_sha256=binding.sha256)
                    break
            if phase is not None:break
            caller=caller.f_back
        if phase is None:return None  # Other fenced progress is not a begin/finish ACK.
        if phase=='begin':
            operation_id=caller.f_locals['operation_id'];target=caller.f_locals['target_payload']
        elif phase=='claim':
            operation_id=caller.f_locals['row']['operation_id'];target=caller.f_locals['row']['target_risk']
        else:
            authority=caller.f_locals['authority']
            if authority is not transaction.owner.authority or authority.active is not True:
                raise ValueError('current admitted CROSS finish authority required')
            operation_id=authority.operation_id;target=authority.target_payload
            if caller.f_locals['unchanged']:phase='unchanged_finish'
        from trading.cross_rebalance_journal import read_operation
        operation=read_operation(connection,operation_id)
        if (operation is None or operation['scope']!=transaction.owner.scope
                or phase!='claim' and operation['owner_nonce']!=transaction.owner.nonce
                or operation['target_risk']!=target
                or values[5]!=operation['before_risk' if phase=='begin' else 'pending_risk']):
            raise ValueError('actual CROSS CAS operation/revision differs')
        registration=cap._registration(state);prior=cap._read(state,cap._projection)
        if prior['row'] is None or prior['row']['param_value']!=values[5]:
            raise ValueError('original CROSS CAS expected row differs')
        if len(state['tickets'])>=8:return None
        ticket=cap.NativeCrossRiskParamTicket(cap._SEAL)
        cap._TICKETS[ticket]=dict(session=ref(session),frame=None,cas=True,transaction=transaction,
            values=values,roles=roles,phase=phase,operation_id=operation_id,
            operation_kind=operation['plan']['kind'],plan_sha256=operation['plan_sha256'],
            revision=operation['revision'], operation_phase=operation['phase'], target_payload=target,
            exact_target_sha256=hashlib.sha256(target.encode('utf8')).hexdigest(),
            caller_loaded=caller_loaded,registration=registration,prior=prior,
            changes_before=connection.total_changes,attached=False,begun=False,acknowledged=False,
            unavailable=False)
        state['tickets'].append(ticket);cap._event(state,'cas_prepared')
        return ticket
    except Exception as error:
        cap._event(state,'cas_prepare_unavailable',error)
        return None
    finally:
        del frame,caller


def attach(ticket,cursor):
    if ticket is None:return
    cap=_cap();value,state=cap._ticket(ticket)
    try:
        cap._current(state);frame=_frame(value['roles'],('trading.cross_rebalance_journal','_write_risk_cas'))
        if (frame.f_locals.get('transaction') is not value['transaction']
                or frame.f_locals.get('_native_cas_cursor') is not cursor or type(cursor) is not sqlite3.Cursor
                or cursor.connection is not state['connection']
                or cursor.rowcount!=1 or state['connection'].total_changes-value['changes_before']!=1):
            raise ValueError('actual native CROSS CAS effect required')
        effect=cap._read(state,cap._projection)
        params=value['values'];row=effect['row']
        if row is None or [row[key] for key in ('param_value','updated_at','reason','bot_name','param_name')]!=list(params[:5]):
            raise ValueError('native CROSS CAS effect/operands differ')
        value['effect']=effect;value['attached']=True;cap._event(state,'cas_attached')
    except Exception as error:
        value['unavailable']=True;cap._event(state,'cas_attach_unavailable',error)
    finally:
        if 'frame' in locals():del frame


def begin(ticket):
    if ticket is None:return
    cap=_cap();value,state=cap._ticket(ticket)
    try:
        cap._current(state);frame=_frame(value['roles'],('trading.cross_rebalance_journal','_Writer.__exit__'))
        if frame.f_locals.get('self') is not value['transaction'] or not value['attached'] or value['unavailable']:
            raise ValueError('actual native CROSS CAS commit boundary required')
        cap._targets(state['connection']);value['commit_before_ns']=time.monotonic_ns()
        value['commit_before']=cap._sample(state);value['begun']=True
    except Exception as error:
        value['unavailable']=True;cap._event(state,'cas_begin_unavailable',error)
    finally:
        if 'frame' in locals():del frame


def acknowledge(ticket):
    if ticket is None:return
    returned=time.monotonic_ns();cap=_cap();value,state=cap._ticket(ticket)
    try:
        frame=_frame(value['roles'],('trading.cross_rebalance_journal','_Writer.__exit__'))
        transaction=value['transaction'];connection=state['connection']
        if (frame.f_locals.get('self') is not transaction or frame.f_locals.get('_native_cas_committed') is not True
                or not value['begun'] or value['unavailable'] or value['acknowledged'] or connection.in_transaction):
            raise ValueError('actual native CROSS CAS COMMIT return required')
        cap._targets(connection,commit=frame.f_locals['_native_cas_commit']);_post(value['roles'])
        cap._current(state);after=cap._sample(state);sampled=time.monotonic_ns()
        from trading.cross_rebalance_journal import read_operation
        operation=read_operation(connection,value['operation_id'])
        if operation is None or operation['plan_sha256']!=value['plan_sha256']:
            raise ValueError('committed original CROSS operation missing')
        readback=cap._read(state,cap._projection)
        if value['phase'] in ('claim', 'finish') and (
                operation['phase'] != ('COMMITTED' if value['phase']=='finish' else value['operation_phase'])
                or operation['revision']!=value['revision']+1
                or operation['scope']!=transaction.owner.scope
                or operation['owner_nonce']!=transaction.owner.nonce
                or operation['target_risk']!=value['target_payload']
                or operation['target_risk' if value['phase']=='finish' else 'pending_risk']!=value['values'][0]
                or canonical(readback)!=canonical(value['effect'])):
            raise ValueError('committed original CROSS operation or risk readback differs')
        facts=dict(kind='native_cross_risk_cas_commit_observation_v1',schema_version=1,
            observation_id=uuid4().hex,scope=state['scope'],generation_registration=cap._registration(state),
            phase=value['phase'],apply_operation_id=value['operation_id'],operation_kind=value['operation_kind'],
            caller_loaded=value['caller_loaded'],target_payload_sha256=value['exact_target_sha256'],
            plan_sha256=value['plan_sha256'],journal_revision_after=operation['revision'],
            actual_cas_params=list(value['values']),actual_cas_params_sha256=digest(value['values']),
            cas_loaded_manifest_sha256=value['roles'][('trading.cross_rebalance_journal','_write_risk_cas')][1].sha256,
            commit_loaded_manifest_sha256=value['roles'][('trading.cross_rebalance_journal','_Writer.__exit__')][1].sha256,
            source_loaded={module+'.'+role:binding.sha256 for (module,role),(_fn,binding) in value['roles'].items()},
            prior_observed_row=value['prior']['row'],prior_basis='observer_read_inside_writer_not_native_before_image',
            committed_effect_row=value['effect']['row'],readback_row=readback['row'],
            readback_matches_committed_row=canonical(readback)==canonical(value['effect']),
            effect=dict(rowcount=1,native_cas_execute_changes_delta=1,execute_target='sqlite3.Connection.execute',
                commit_target='sqlite3.Connection.commit'),
            commit_observation=dict(monotonic_before_ns=value['commit_before_ns'],monotonic_return_observed_ns=returned,
                monotonic_after_ns=sampled,capture_before=value['commit_before'],capture_after=after,
                acknowledgment_basis='actual_original_current_call_commit_return',first_historical_commit_ack=False),
            verification_flags=dict(cap._FLAGS))
        validate(facts);raw=canonical(facts)
        if len(state['observations'])>=cap._MAX_OBSERVATIONS or len(cap._OBSERVATIONS)>=256 or state['bytes']+len(raw)>cap._MAX_BYTES:
            state['overflow']=True;raise ValueError('native CROSS CAS observation capacity')
        token=cap.NativeCrossRiskParamCommitObservation(cap._SEAL)
        cap._OBSERVATIONS[token]=dict(pid=state['pid'],thread=state['thread'],raw=raw,
            main_path=state['main_path'],database_identity=value['registration']['database_identity'])
        state['observations'].append(token);state['bytes']+=len(raw);value['acknowledged']=True
        cap._event(state,'cas_commit_return_acknowledged')
    except Exception as error:
        value['unavailable']=True;cap._event(state,'cas_acknowledge_unavailable',error)
    finally:
        if 'frame' in locals():del frame


def release(ticket,*,primary=None):
    if ticket is None:return
    cap=_cap()
    try:
        value,state=cap._ticket(ticket)
        state['tickets'].remove(ticket);del cap._TICKETS[ticket];value.clear()
    except BaseException as error:
        if primary is not None:cap._note(primary,'CROSS CAS observer release: ',error)
        elif not isinstance(error,Exception):raise


def validate(value):
    from trading.native_finance_receipt_contract import _shape,_scope,_hex,_registration,_clock
    cap=_cap()
    _shape(value,('kind','schema_version','observation_id','scope','generation_registration','phase',
        'apply_operation_id','operation_kind','caller_loaded','target_payload_sha256','plan_sha256',
        'journal_revision_after','actual_cas_params','actual_cas_params_sha256','cas_loaded_manifest_sha256',
        'commit_loaded_manifest_sha256','source_loaded','prior_observed_row','prior_basis','committed_effect_row',
        'readback_row','readback_matches_committed_row','effect','commit_observation','verification_flags'))
    if value['kind']!='native_cross_risk_cas_commit_observation_v1' or type(value['schema_version']) is not int or value['schema_version']!=1:
        raise ValueError('closed native CROSS CAS observation required')
    _scope(value['scope']);_registration(value['generation_registration'])
    if value['scope']['bot']!='CROSS' or value['scope']['market_type']!='swap':raise ValueError('CROSS CAS domain required')
    _hex(value['observation_id'],32);_hex(value['apply_operation_id'],32)
    if type(value['journal_revision_after']) is not int or not 0<=value['journal_revision_after']<2**63:
        raise ValueError('bounded actual CROSS journal revision required')
    if value['prior_basis']!='observer_read_inside_writer_not_native_before_image':
        raise ValueError('CROSS CAS prior read is not a native before-image')
    if canonical(value['effect'])!=canonical(dict(rowcount=1,native_cas_execute_changes_delta=1,
            execute_target='sqlite3.Connection.execute',commit_target='sqlite3.Connection.commit')):
        raise ValueError('actual native CROSS CAS effect required')
    for key in ('target_payload_sha256','plan_sha256','actual_cas_params_sha256','cas_loaded_manifest_sha256','commit_loaded_manifest_sha256'):_hex(value[key])
    _shape(value['source_loaded'],tuple(module+'.'+role for module,role in _ROLES))
    for loaded in value['source_loaded'].values():_hex(loaded)
    if value['phase'] not in ('begin','claim','finish','unchanged_finish') or value['operation_kind'] not in ('rebalance','topup'):
        raise ValueError('closed CROSS CAS phase required')
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'));_hex(value['caller_loaded']['manifest_sha256'])
    expected=('CrossBot._begin_cross_risk_apply' if value['phase']=='begin' else
        'CrossBot._cross_claim_operation' if value['phase']=='claim' else 'CrossBot._finish_cross_risk_apply')
    if value['caller_loaded']['module']!='core.cross_bot' or value['caller_loaded']['qualname']!=expected:
        raise ValueError('actual original CROSS CAS caller required')
    if (value['caller_loaded']['manifest_sha256']!=value['source_loaded']['core.cross_bot.'+expected]
            or value['cas_loaded_manifest_sha256']!=value['source_loaded']['trading.cross_rebalance_journal._write_risk_cas']
            or value['commit_loaded_manifest_sha256']!=value['source_loaded']['trading.cross_rebalance_journal._Writer.__exit__']):
        raise ValueError('CROSS CAS source-role manifests differ')
    for key in ('prior_observed_row','committed_effect_row','readback_row'):
        row=value[key];_shape(row,cap._COLUMNS)
        if (type(row['id']) is not int or not 0<row['id']<2**63
                or (row['bot_name'],row['param_name'])!=('CROSS','REBALANCE_STATE_V2')
                or any(type(row[name]) is not str for name in cap._COLUMNS[1:-1])
                or row['reason'] is not None and type(row['reason']) is not str):
            raise ValueError('closed bounded native CROSS CAS row required')
        if len(canonical(row))>8192:raise ValueError('bounded native CROSS CAS row required')
    if (type(value['readback_matches_committed_row']) is not bool
            or value['readback_matches_committed_row']!=(canonical(value['readback_row'])==canonical(value['committed_effect_row']))):
        raise ValueError('CROSS CAS readback equality differs')
    params=value['actual_cas_params']
    if (type(params) is not list or len(params)!=6 or any(type(item) is not str for item in params)
            or params[3:5]!=['CROSS','REBALANCE_STATE_V2'] or digest(params)!=value['actual_cas_params_sha256']
            or max(len(params[0].encode('utf8')),len(params[5].encode('utf8')))>2048
            or not 0<len(params[1])<=64 or len(params[2])>500):
        raise ValueError('closed native CROSS CAS operands required')
    from trading.cross_rebalance_journal import _risk
    new=_risk(params[0]);old=_risk(params[5]);pending=new['risk']['pending']
    risk_scope=new['risk']['scope'];mode=value['scope']['mode']
    if (risk_scope!=old['risk']['scope']
            or mode=='SIM' and risk_scope!='SIM:'+value['scope']['venue']
            or mode=='LIVE' and (not risk_scope.startswith('LIVE:') or len(risk_scope)!=37
                or any(char not in '0123456789abcdef' for char in risk_scope[5:]))):
        raise ValueError('CROSS CAS actual risk/domain scope differs')
    # LIVE risk_scope is a credential hash, not an invertible venue label.
    # Issuance additionally binds the actual live host/exchange/owner frame.
    if value['phase'] in ('begin','claim'):
        if (type(pending) is not dict or pending['id']!=value['apply_operation_id']
                or pending['kind']!=value['operation_kind'] or pending['plan_sha256']!=value['plan_sha256']
                or pending['target_sha256']!=value['target_payload_sha256']
                or pending['journal_revision']!=value['journal_revision_after']):
            raise ValueError('CROSS CAS pending/plan/revision linkage differs')
        if value['phase']=='begin':
            if (old['risk']['pending'] is not None or params[2]!='cross risk apply intent'
                    or pending['journal_revision']!=0
                    or new!={**old,'risk':{**old['risk'],'pending':pending}}
                    or pending['slot']<old['slot']
                    or value['operation_kind']=='topup' and value['target_payload_sha256']!=hashlib.sha256(params[5].encode()).hexdigest()):
                raise ValueError('original CROSS CAS begin differs')
        else:
            previous=old['risk']['pending']
            if (type(previous) is not dict or params[2]!='cross risk operation progress'
                    or pending!={**previous,'journal_revision':previous['journal_revision']+1}
                    or new!={**old,'risk':{**old['risk'],'pending':pending}}):
                raise ValueError('original CROSS CAS owner claim differs')
    else:
        if pending is not None or old['risk']['pending'] is None:
            raise ValueError('original CROSS CAS finish pending differs')
        expected_reason='cross risk apply committed' if value['phase']=='finish' else 'cross risk intent cleared without mutation'
        if (params[2]!=expected_reason or value['journal_revision_after']!=old['risk']['pending']['journal_revision']+1
                or old['risk']['pending']['id']!=value['apply_operation_id']
                or old['risk']['pending']['plan_sha256']!=value['plan_sha256']
                or old['risk']['pending']['kind']!=value['operation_kind']
                or old['risk']['pending']['target_sha256']!=value['target_payload_sha256']):
            raise ValueError('original CROSS CAS finish operation differs')
        if value['phase']=='finish' and hashlib.sha256(params[0].encode('utf8')).hexdigest()!=value['target_payload_sha256']:
            raise ValueError('exact original CROSS CAS target differs')
        if (value['phase']=='finish' and value['operation_kind']=='rebalance'
                and new['slot']!=old['risk']['pending']['slot']):
            raise ValueError('committed CROSS slot differs from original pending slot')
        if ((value['phase']=='unchanged_finish' or value['operation_kind']=='topup')
                and new!={**old,'risk':{**old['risk'],'pending':None}}):
            raise ValueError('original CROSS CAS unchanged/topup risk differs')
    row=value['committed_effect_row'];_shape(row,cap._COLUMNS)
    if (row['id']!=value['prior_observed_row']['id']
            or [row[key] for key in ('param_value','updated_at','reason','bot_name','param_name')]!=params[:5]):
        raise ValueError('native CROSS CAS row differs')
    if value['prior_observed_row'] is None or value['prior_observed_row']['param_value']!=params[5]:
        raise ValueError('native CROSS CAS expected prior differs')
    if canonical(value['verification_flags'])!=canonical(cap._FLAGS):raise ValueError('CROSS CAS grants unavailable')
    event=value['commit_observation'];_shape(event,('monotonic_before_ns','monotonic_return_observed_ns','monotonic_after_ns',
        'capture_before','capture_after','acknowledgment_basis','first_historical_commit_ack'))
    if (any(type(event[key]) is not int for key in ('monotonic_before_ns','monotonic_return_observed_ns','monotonic_after_ns'))
            or not 0<=event['monotonic_before_ns']<=event['monotonic_return_observed_ns']<=event['monotonic_after_ns']
            or event['acknowledgment_basis']!='actual_original_current_call_commit_return' or event['first_historical_commit_ack'] is not False):
        raise ValueError('actual current-call CAS acknowledgment required')
    _clock(event['capture_before']);_clock(event['capture_after'])
    return value
