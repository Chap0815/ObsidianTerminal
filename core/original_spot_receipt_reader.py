"""Native DEV SPOT/TREND receipts; persisted JSON cannot restore lost ACKs."""
from dataclasses import dataclass
import hashlib
import math
import time

from core.native_finance_receipt_reader import (
    _snapshot,_receipt_rows,_same,_persistence,_span_upper,_clock_upper,
    read_native_finance_receipt,
)
from core.original_receipt_store import _validate_record,_validate_witness
from trading.original_persistence_receipts import OperationContext,canonical,digest
from trading.original_spot_receipt_contract import OBSERVATION_SPECS


@dataclass(frozen=True,slots=True)
class SpotReceiptReference:
    record_id: str
    context: OperationContext
    observation: object = None
    delivery: object = None


def _reference(value):
    if type(value) is not SpotReceiptReference or type(value.context) is not OperationContext:
        raise ValueError('explicit original spot receipt reference required')
    if (type(value.record_id) is not str or len(value.record_id)!=32
            or any(c not in '0123456789abcdef' for c in value.record_id)):
        raise ValueError('canonical spot receipt record identity required')
    return value


def _source_upper(observation):
    if observation['kind'].startswith(('original_spot_state_write_','original_futures_state_write_')):
        clock=observation['capture_after'];end=observation['monotonic_after_ns']
    else:
        interval=observation['observed_interval']
        clock=interval['clock_after'];end=interval['monotonic_after_ns']
    return _clock_upper(clock,end)


def read_original_spot_receipt(connection,reference,*,cutoff_ms=None,deadline):
    """Read a genuine observation and its independent receipt commit boundary.

    The caller owns its read snapshot. Passing only persisted bytes produces a
    current read, with original ACK and historical availability unqualified.
    """
    from trading.native_training_qualification import _origin
    # This existing dispatcher consumes the exact private body whose newly
    # supported snapshot edge is guarded below. Checking only this public
    # function would leave the mutable private module alias unbound.
    roles=('read_original_spot_receipt','_read_original_observation_receipt')
    compiled={};heads={name:_origin(__name__,name,compiled=compiled)for name in roles}
    if any(globals().get(name)is not heads[name][0]for name in roles):
        raise ValueError('original spot receipt dispatcher alias changed')
    result=heads['_read_original_observation_receipt'][0](connection,_reference(reference),
        cutoff_ms=cutoff_ms,deadline=deadline,specs=OBSERVATION_SPECS)
    post={}
    for name,(function,binding)in heads.items():
        current,current_binding=_origin(__name__,name,compiled=post)
        if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
            raise ValueError('original spot receipt dispatcher source changed')
    return result


def _read_original_observation_receipt(connection,reference,*,cutoff_ms,deadline,specs):
    """Shared persistence checks after a domain-specific reference type check."""
    from trading.native_training_qualification import _origin
    snapshot_roles=('_snapshot','_borrow_native_entry_snapshot');snapshot_compiled={}
    snapshot_heads={name:_origin('core.native_finance_receipt_reader',name,compiled=snapshot_compiled)
        for name in snapshot_roles}
    snapshot_fn=snapshot_heads['_snapshot'][0]
    if _snapshot is not snapshot_fn:raise ValueError('original receipt snapshot alias changed')
    if cutoff_ms is not None and (type(cutoff_ms) is not int or not 0<cutoff_ms<2**63):
        raise ValueError('positive original spot cutoff required')
    rows=snapshot_fn(connection,deadline,lambda sql:_receipt_rows(sql,reference.record_id))
    if not rows:return None
    if len(rows)!=1:raise ValueError('original spot receipt is ambiguous')
    raw,fingerprint,size,declared_size,witness_raw,witness_sha,witness_id=rows[0]
    if (raw is None or size!=declared_size or len(raw)!=size
            or hashlib.sha256(raw).hexdigest()!=fingerprint):
        raise ValueError('original spot receipt bytes changed or exceed the budget')
    record=_validate_record(raw)
    if record['kind'] not in specs or record['record_id']!=reference.record_id:
        raise ValueError('original spot reader requires its closed receipt domain')
    context=reference.context
    if context.binding_evidence is not None:
        raise ValueError('declared legacy evidence cannot substitute for an original observation')
    for key in ('operation_id','invocation_id','request_sha256','source_policy_sha256',
                'scope','generation','producer_id'):
        _same(record[key],dict(context.scope) if key=='scope' else getattr(context,key))
    if witness_id is not None and witness_raw is None:
        raise ValueError('original spot witness exceeds its budget')
    witness=None if witness_raw is None else _validate_witness(witness_raw,witness_sha,reference.record_id,fingerprint)
    original=False
    if reference.observation is not None:
        from trading.native_training_qualification import _origin
        module,inspector,_,_=specs[record['kind']]
        inspect,_=_origin(module,inspector)
        _same(inspect(reference.observation).to_native(),record['observation'])
        original=True
    delivered=False;persistence=None
    if reference.delivery is not None:
        from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery
        proof=inspect_native_finance_receipt_delivery(reference.delivery).to_native()
        _same(proof['source_record'],record);_same(proof['record_id'],reference.record_id)
        _same(proof['record_sha256'],fingerprint);_same(proof['witness'],witness)
        _same(proof['witness_sha256'],witness_sha)
        persistence=_persistence(proof)
        def location(sql):
            paths=[row[2] for row in sql('PRAGMA database_list').fetchmany(8) if row[1]=='main']
            if len(paths)!=1 or not paths[0]:raise ValueError('file-backed original spot receipt snapshot required')
            return paths[0]
        from trading.native_finance_journal import _identity
        _same(_identity(snapshot_fn(connection,deadline,location),directory=False),proof['receipt_file_identity'])
        delivered=True
    first=(original and delivered and witness is not None and witness['witness_kind']=='fact_commit_ack'
        and persistence['first_fact_commit_verified'] and persistence['first_witness_commit_verified'])
    available=None
    if first:
        bounds=[_source_upper(record['observation'])]
        bounds.extend(_span_upper(persistence[key]) for key in
            ('fact_commit_observation','witness_commit_observation','readback_observation'))
        if all(bound is not None for bound in bounds):available=max(bounds)
    post_snapshot_compiled={}
    for name,(function,binding)in snapshot_heads.items():
        current,current_binding=_origin('core.native_finance_receipt_reader',name,compiled=post_snapshot_compiled)
        if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
            raise ValueError('original receipt snapshot/borrow group changed')
    if _snapshot is not snapshot_fn:raise ValueError('original receipt consumed snapshot alias changed')
    if time.monotonic()>=deadline:raise TimeoutError('original spot receipt reader deadline elapsed')
    return dict(record=record,witness=witness,state='PENDING' if witness is None else 'RECORDED',
        original_observation_verified=original,receipt_delivery_verified=delivered,
        original_first_ack_verified=bool(first),available_by_ms=available,
        available_at_cutoff=available is not None and (cutoff_ms is None or available<=cutoff_ms),
        source_authority_verified=False,account_truth_verified=False,entry_fill_verified=False,
        paid_fee_knownness_verified=False,cash_label_qualified=False,serving_authorized=False,
        full_goal_complete=False)


def _unique(references):
    if type(references) is not tuple or len(references)>128:
        raise ValueError('bounded immutable original spot receipt roster required')
    seen={}
    for item in references:
        reference=_reference(item)
        prior=seen.get(reference.record_id)
        if prior is not None:
            if prior is not reference and prior!=reference:
                raise ValueError('conflicting duplicate spot receipt reference')
            continue
        seen[reference.record_id]=reference
    return tuple(seen.values())


def _number(value):
    if type(value) not in (int,float) or not math.isfinite(value):
        raise ValueError('finite native spot conservation operand required')
    return float(value)


def _close(left,right):
    # Bounded arithmetic rounding, never an absolute base-quantity/dust waiver.
    return left==right or abs(left-right)<=max(abs(left),abs(right))*1e-12


def _route_original_spot_receipt_snapshots(connections,references,*,expected_scope,entry_id,symbol,deadline):
    """Route original opaque deliveries to caller-owned snapshots, never rows.

    A missing delivery or absent selected snapshot is incomplete source data.
    Contradictory identities/contexts and duplicate physical snapshots fail.
    No connection is opened, adopted, attached, copied or searched for a fact.
    """
    from trading.native_training_qualification import _origin
    from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery
    from trading.native_finance_journal import _identity
    from trading.native_finance_receipt_contract import validate_native_file_identity
    from trading.original_spot_runtime_capture import OriginalSpotObservation,inspect_original_spot_observation
    from trading.original_spot_entry_capture import OriginalSpotEntryObservation,inspect_original_spot_entry_observation
    from trading.original_spot_state_capture import OriginalSpotStateObservation,inspect_original_spot_state_observation
    from trading.native_finance_journal import NativeFinanceCommitObservation,inspect_native_finance_commit_observation
    from trading.native_owner_write_journal import NativeOwnerWriteObservation,inspect_native_owner_write_observation
    observation_specs=(
        (OriginalSpotObservation,('trading.original_spot_runtime_capture','inspect_original_spot_observation'),
            'OriginalSpotObservation','scope',False),
        (OriginalSpotEntryObservation,('trading.original_spot_entry_capture','inspect_original_spot_entry_observation'),
            'OriginalSpotEntryObservation','scope',False),
        (OriginalSpotStateObservation,('trading.original_spot_state_capture','inspect_original_spot_state_observation'),
            'OriginalSpotStateObservation','scope',True),
        (NativeFinanceCommitObservation,('trading.native_finance_journal','inspect_native_finance_commit_observation'),
            'NativeFinanceCommitObservation','native_scope',True),
        (NativeOwnerWriteObservation,('trading.native_owner_write_journal','inspect_native_owner_write_observation'),
            'NativeOwnerWriteObservation','native_scope',True))
    roles=((__name__,'_route_original_spot_receipt_snapshots'),(__name__,'_reference'),
        ('core.native_finance_receipt_reader','_same'),
        ('core.native_finance_receipt_reader','_snapshot'),
        ('core.native_finance_receipt_reader','_borrow_native_entry_snapshot'),
        ('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery'),
        ('trading.native_finance_journal','_identity'),
        ('trading.native_finance_receipt_contract','validate_native_file_identity'))+tuple(row[1]for row in observation_specs)
    compiled={};heads={role:_origin(*role,compiled=compiled)for role in roles}
    aliases=(_route_original_spot_receipt_snapshots,_reference,_same,_snapshot,
        heads[roles[4]][0],inspect_native_finance_receipt_delivery,_identity,validate_native_file_identity,
        inspect_original_spot_observation,inspect_original_spot_entry_observation,
        inspect_original_spot_state_observation,inspect_native_finance_commit_observation,
        inspect_native_owner_write_observation)
    def aliases_current():
        return (all(alias is heads[role][0]for role,alias in zip(roles,aliases,strict=True))
            and all(function.__globals__.get(role[1])is function
                for role,(function,_)in heads.items())
            and globals().get('_snapshot')is heads[roles[3]][0]
            and globals().get('_same')is heads[roles[2]][0]
            and globals().get('_reference')is heads[roles[1]][0]
            and all(heads[role][0].__globals__.get(name)is kind
                for kind,role,name,_,_ in observation_specs))
    if not aliases_current():raise ValueError('original split receipt routing alias changed')
    if (type(connections)is not tuple or not 2<=len(connections)<=128
            or len({id(connection)for connection in connections})!=len(connections)
            or type(references)is not tuple or len(references)>257):
        raise ValueError('bounded distinct original receipt snapshots and references required')
    reference_fn=heads[roles[1]][0];same_fn=heads[roles[2]][0];snapshot_fn=heads[roles[3]][0]
    inspect_fn=heads[roles[5]][0];identity_fn=heads[roles[6]][0];validate_identity=heads[roles[7]][0]
    keys=('volume_id','file_id','path_sha256','namespace_sha256')
    def location(sql):
        rows=sql('PRAGMA database_list').fetchmany(9)
        if len(rows)>8 or any(row[1]not in('main','temp')for row in rows):
            raise ValueError('original split receipt snapshot namespace differs')
        paths=[row[2]for row in rows if row[1]=='main']
        if len(paths)!=1 or not paths[0]or sql('PRAGMA query_only').fetchone()!=(1,):
            raise ValueError('file-backed original read-only receipt snapshot required')
        return paths[0]
    primary=None
    try:
        selected={};physical=set();identities=[]
        for connection in connections:
            identity=identity_fn(snapshot_fn(connection,deadline,location),directory=False)
            validate_identity(identity);key=tuple(identity[name]for name in keys)
            inode=(identity['volume_id'],identity['file_id'])
            if inode in physical or key in selected:
                raise ValueError('original receipt snapshots alias one physical database')
            physical.add(inode);selected[key]=connection;identities.append((connection,identity))
        routes={};missing=set()
        for value in references:
            reference=reference_fn(value)
            same_fn(dict(reference.context.scope),expected_scope)
            if id(reference)in routes:continue
            if reference.context.binding_evidence is not None:
                raise ValueError('legacy evidence cannot route original split receipts')
            if reference.context.generation is not None:
                same_fn(reference.context.generation,entry_id)
            if reference.observation is not None:
                spec=next((row for row in observation_specs if type(reference.observation)is row[0]),None)
                if spec is None:raise ValueError('original split receipt observation domain differs')
                _,role,_,scope_key,base_symbol=spec
                observed=heads[role][0](reference.observation).to_native()
                observed_scope=observed[scope_key]
                if scope_key=='native_scope':
                    # Original SIM without an owner checkpoint deliberately
                    # has no venue/market/account fact. Keep those unknown;
                    # the frozen receipt Context still binds the full scope.
                    for key in('bot','mode'):same_fn(observed_scope[key],expected_scope[key])
                    for key in('venue','market_type','account_scope'):
                        if observed_scope[key]is not None:same_fn(observed_scope[key],expected_scope[key])
                else:same_fn(observed_scope,expected_scope)
                same_fn(observed.get('entry_id',observed_scope.get('entry_id')),entry_id)
                same_fn(observed.get('symbol',observed_scope.get('symbol')),
                    symbol if base_symbol else symbol+'/USDT')
            if reference.delivery is None:
                routes[id(reference)]=None;missing.add('original_receipt_delivery_unavailable');continue
            proof=inspect_fn(reference.delivery).to_native()
            same_fn(proof['record_id'],reference.record_id)
            record=proof['source_record'];same_fn(record['record_id'],reference.record_id)
            for name in('operation_id','invocation_id','request_sha256','source_policy_sha256',
                    'scope','generation','producer_id'):
                expected=dict(reference.context.scope)if name=='scope'else getattr(reference.context,name)
                same_fn(record[name],expected)
            observation=record['observation']
            if record['kind']in('native_finance_commit_receipt_v1','native_owner_write_receipt_v1'):
                same_fn(observation['native_scope']['entry_id'],entry_id)
                same_fn(observation['native_scope']['symbol'],symbol)
            elif record['kind']in OBSERVATION_SPECS:
                same_fn(observation['entry_id'],entry_id)
                expected_symbol=symbol if record['kind']=='original_spot_state_receipt_v1'else symbol+'/USDT'
                same_fn(observation['symbol'],expected_symbol)
            else:raise ValueError('original split receipt lifecycle domain differs')
            identity=validate_identity(proof['receipt_file_identity'])
            connection=selected.get(tuple(identity[name]for name in keys))
            routes[id(reference)]=connection
            if connection is None:missing.add('original_receipt_snapshot_unavailable')
        # Retain the caller's snapshots and exact original namespace through
        # routing. Selected readers recheck their own delivery/identity again.
        for connection,identity in identities:
            same_fn(identity_fn(snapshot_fn(connection,deadline,location),directory=False),identity)
        if time.monotonic()>=deadline:raise TimeoutError('original split receipt routing deadline')
        return routes,tuple(sorted(missing))
    except BaseException as error:primary=error;raise
    finally:
        try:
            post={}
            for role,(function,binding)in heads.items():
                current,current_binding=_origin(*role,compiled=post)
                if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
                    raise ValueError('original split receipt routing source changed')
            if not aliases_current():raise ValueError('original split receipt routing alias changed')
        except BaseException as cleanup:
            if primary is None:raise
            try:BaseException.add_note(primary,'original split receipt routing POST: '+type(cleanup).__name__)
            except BaseException:pass


def read_original_spot_lifecycle(connection,*,observation_receipts,finance_receipts,owner_receipt=None,
        finance_connection,journal_capability,owner_journal_capability,expected_scope,entry_id,symbol,
        cutoff_ms=None,deadline):
    """Join original entry, partial and terminal software evidence for one entry.

    No account or private cash label authority follows from this DEV join.
    Unknown availability never becomes known by reading the same data later.
    """
    from trading.native_finance_receipt_contract import _scope,_text
    _scope(expected_scope);_text(entry_id,64);_text(symbol,64)
    if (expected_scope['bot'] not in ('SPOT','TREND') or expected_scope['market_type']!='spot'
            or '/' in symbol):raise ValueError('explicit one-entry spot lifecycle domain required')
    observations=[];financial=[];owner=None;missing=[]
    routes=None
    if type(connection)in(tuple,list):
        if expected_scope['mode']!='SIM':raise ValueError('split receipt snapshots require explicit SIM lifecycle')
        from trading.native_training_qualification import _origin
        route_fn,route_binding=_origin(__name__,'_route_original_spot_receipt_snapshots')
        if route_fn is not _route_original_spot_receipt_snapshots:
            raise ValueError('original split receipt router alias changed')
        references=(*_unique(observation_receipts),*_unique(finance_receipts),
            *((_reference(owner_receipt),)if owner_receipt is not None else()))
        routes,route_missing=route_fn(tuple(connection),references,expected_scope=expected_scope,
            entry_id=entry_id,symbol=symbol,deadline=deadline)
        missing.extend(route_missing)
    for reference in _unique(observation_receipts):
        selected=connection if routes is None else routes[id(reference)]
        result=None if selected is None else read_original_spot_receipt(selected,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:missing.append('observation_receipt_missing');continue
        record=result['record'];subject=record['observation']
        _same(record['scope'],expected_scope)
        if subject['entry_id']!=entry_id:raise ValueError('spot lifecycle mixes entry generations')
        expected_symbol=symbol if record['kind']=='original_spot_state_receipt_v1' else symbol+'/USDT'
        _same(subject['symbol'],expected_symbol)
        observations.append(result)
    for reference in _unique(finance_receipts):
        selected=connection if routes is None else routes[id(reference)]
        result=None if selected is None else read_native_finance_receipt(selected,reference.record_id,finance_connection=finance_connection,
            journal_capability=journal_capability,expected_context=reference.context,
            commit_observation=reference.observation,delivery=reference.delivery,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:missing.append('finance_receipt_missing');continue
        _same(result['record']['scope'],expected_scope)
        observed=result['record']['observation']
        if observed['native_scope']['entry_id']!=entry_id or observed['native_scope']['symbol']!=symbol:
            raise ValueError('spot lifecycle mixes native accounting subjects')
        financial.append(result)
    if owner_receipt is not None:
        reference=_reference(owner_receipt)
        from core.native_owner_write_receipt_reader import read_native_owner_write_receipt
        selected=connection if routes is None else routes[id(reference)]
        owner=None if selected is None else read_native_owner_write_receipt(selected,reference.record_id,finance_connection=finance_connection,
            journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
            expected_context=reference.context,owner_observation=reference.observation,delivery=reference.delivery,
            cutoff_ms=cutoff_ms,deadline=deadline)
        if owner is not None:
            _same(owner['record']['scope'],expected_scope)
            subject=owner['record']['observation']['native_scope']
            if subject['entry_id']!=entry_id or subject['symbol']!=symbol:
                raise ValueError('spot lifecycle original owner epoch differs')
    if expected_scope['mode']=='LIVE' and owner is None:missing.append('original_owner_write')
    if expected_scope['mode']=='LIVE':
        for result in financial:
            checkpoint=result['record']['observation']['owner_checkpoint']
            if checkpoint is None or checkpoint['kind'] not in ('native_spot_owner_checkpoint_v1','native_spot_owner_checkpoint_v2'):
                missing.append('matching_original_spot_owner_checkpoint')
            elif owner is not None:
                _same(checkpoint['owner_write_observation'],owner['record']['observation'])
    grouped={kind:[row for row in observations if row['record']['kind']==kind] for kind in OBSERVATION_SPECS}
    def single(kind):
        values=grouped[kind]
        if len(values)!=1:
            missing.append(kind)
            return None
        return values[0]['record']['observation']
    feature=single('original_spot_feature_receipt_v1')
    admission=single('original_spot_admission_receipt_v1') if expected_scope['mode']=='LIVE' else None
    fill=single('original_spot_entry_fill_receipt_v1')
    promotion=single('original_spot_entry_promotion_receipt_v1')
    if admission is not None and feature is not None:
        _same(admission['feature_observation_id'],feature['observation_id'])
        _same(admission['feature_observation_sha256'],digest(feature))
        _same(admission['request']['features'],{item['name']:item['derived_scalar'] for item in feature['features']})
    if fill is not None and promotion is not None:
        _same(promotion['fill_observation_id'],fill['observation_id'])
        _same(promotion['fill_observation_sha256'],digest(fill))
        _same(promotion['native_result'],fill['native_result'])
    entry_roles=[grouped[kind][0] for kind in ('original_spot_feature_receipt_v1',
        'original_spot_entry_fill_receipt_v1','original_spot_entry_promotion_receipt_v1') if len(grouped[kind])==1]
    if admission is not None:entry_roles.append(grouped['original_spot_admission_receipt_v1'][0])
    if entry_roles:
        for result in entry_roles[1:]:
            for key in ('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id'):
                _same(result['record'][key],entry_roles[0]['record'][key])
    if feature is not None and fill is not None:
        _same(fill['feature_observation_id'],feature['observation_id'])
        _same(fill['feature_observation_sha256'],digest(feature))
        _same(fill['entry_invocation_id'],feature['invocation_id'])
        before_fill=admission['observed_interval'] if admission is not None else feature['observed_interval']
        if (before_fill['monotonic_after_ns']>fill['observed_interval']['monotonic_before_ns']
                or admission is not None and feature['observed_interval']['monotonic_after_ns']>
                    admission['observed_interval']['monotonic_before_ns']):
            missing.append('original_preentry_to_fill_order')
    if fill is not None and promotion is not None:
        for key in ('feature_observation_id','feature_observation_sha256','entry_invocation_id'):
            _same(promotion[key],fill[key])
        if fill['observed_interval']['monotonic_after_ns']>promotion['observed_interval']['monotonic_before_ns']:
            missing.append('original_fill_to_promotion_order')
    states=[row['record']['observation'] for row in grouped['original_spot_state_receipt_v1']]
    states.sort(key=lambda event:(event['monotonic_before_ns'],event['revision_before']))
    promotions=[event for event in states if event['stage']=='entry_promotion']
    removals=[event for event in states if event['stage'] in ('terminal_remove','recovery_terminal_remove')]
    if len(promotions)!=1:missing.append('actual_entry_state_write')
    if len(removals)!=1:missing.append('actual_terminal_state_removal')
    if promotion is not None and len(promotions)==1:
        reference=promotion['state_event_ref']
        event=promotions[0]
        _same(reference['id'],event['observation_id'])
        _same(reference['sha256'],digest(event))
        _same(reference['writer_id'],event['writer_id']);_same(reference['revision'],event['revision_after'])
        # JSON materializations may be distinct objects; select by the exact ID.
        entry_state=[row for row in grouped['original_spot_state_receipt_v1']
            if row['record']['observation']['observation_id']==event['observation_id']]
        if entry_roles:
            for key in ('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id'):
                _same(entry_state[0]['record'][key],entry_roles[0]['record'][key])
    if len(promotions)==1:
        anchor=promotions[0];previous=anchor
        pin=anchor['after']
        for event in states:
            if event is anchor:continue
            if event['writer_id']!=anchor['writer_id']:
                missing.append('state_writer_continuity_unqualified')
            if event['revision_before']<previous['revision_after']:
                missing.append('state_revision_order')
            if type(previous['after']) is dict and type(event['before']) is dict:
                for key in ('amount','invested_usdt','accounting_pending_partials','accounting_pending',
                        'accounting_pending_exchange_order_id','accounting_already_booked'):
                    if canonical(previous['after'].get(key))!=canonical(event['before'].get(key)):
                        missing.append('unobserved_financial_state_gap')
            for row in (event['before'],event['after']):
                if row is None:continue
                for key in ('entry_id','buy_time','buy','original_amount'):
                    if canonical(row.get(key))!=canonical(pin.get(key)):
                        missing.append('state_entry_basis_continuity')
            previous=event
        for result in financial:
            checkpoint=result['record']['observation']['owner_checkpoint']
            if checkpoint is not None and checkpoint['kind'] in ('native_spot_owner_checkpoint_v1','native_spot_owner_checkpoint_v2'):
                basis=checkpoint['state_entry_pin']
                for key,state_key in (('entry_id','entry_id'),('buy_time','buy_time'),
                        ('buy_price','buy'),('original_amount','original_amount')):
                    _same(basis[key],pin[state_key])
    from trading.native_finance_journal import TRADE_COLUMNS
    subjects={}
    for result in financial:
        observed=result['record']['observation'];data=observed['commit_result']['data']
        key=(data['generation_id'],data['trade_id'])
        old=subjects.get(key)
        if old is not None:
            _same(old['record']['observation']['actual_params'],observed['actual_params'])
            continue
        subjects[key]=result
    finals=[row for row in subjects.values() if dict(zip(TRADE_COLUMNS,row['record']['observation']['actual_params']))['is_partial']==0]
    if len(finals)!=1:missing.append('actual_terminal_sql')
    from trading.original_spot_state_capture import _trade_match,_terminal_trade,_terminal_match
    partial_quantity=0.;matched_subjects=set();joins=[]
    for wal in states:
        if wal['stage'] not in ('partial_wal','full_partial_wal','recovery_wal','terminal_wal','recovery_terminal_wal'):continue
        pending=wal['updates'].get('accounting_pending_partials')
        partial=wal['stage'] in ('partial_wal','full_partial_wal','recovery_wal')
        trade=pending[-1] if partial and type(pending) is list and pending else _terminal_trade(wal)
        if type(trade) is not dict:continue
        matches=[(key,row) for key,row in subjects.items() if (
            _trade_match(row['record']['observation'],trade,wal) if partial
            else _terminal_match(row['record']['observation'],wal))]
        if len(matches)!=1:
            missing.append('matching_sql_for_'+wal['stage']);continue
        key,row=matches[0]
        # Later re-WAL records do not acquire a new ACK and do not count the
        # already established original financial effect a second time.
        if key in matched_subjects:continue
        ack=row['record']['observation']['commit_result']['commit_ack_observation']
        if ack is None or ack['monotonic_after_ns']<wal['monotonic_after_ns']:
            missing.append('original_sql_ack_after_wal');continue
        matched_subjects.add(key)
        params=dict(zip(TRADE_COLUMNS,row['record']['observation']['actual_params']))
        if params['is_partial']==1:
            if type(pending) is not list:missing.append('original_partial_wal_payload');continue
            clear=next((event for event in states if event['stage'] in ('partial_clear','recovery_clear','full_partial_clear')
                and event['writer_id']==wal['writer_id'] and event['monotonic_before_ns']>=ack['monotonic_after_ns']
                and event['revision_before']>=wal['revision_after']
                and canonical(event['updates'].get('accounting_pending_partials'))==canonical(pending[:-1])),None)
            if clear is None:missing.append('actual_partial_pending_clear')
            delta=_number(wal['before']['amount'])-_number(wal['after']['amount'])
            if delta<=0:missing.append('actual_partial_quantity_debit')
            else:partial_quantity+=delta
            joins.append(dict(subject=list(key),wal=wal['observation_id'],clear=None if clear is None else clear['observation_id']))
        elif len(removals)==1:
            removal=removals[0]
            if removal['writer_id']!=wal['writer_id'] or removal['revision_before']<wal['revision_after']:
                missing.append('terminal_writer_revision_continuity')
            if removal['monotonic_before_ns']<ack['monotonic_after_ns']:missing.append('terminal_removal_before_sql_ack')
            joins.append(dict(subject=list(key),wal=wal['observation_id'],removal=removal['observation_id']))
    if set(subjects)!=matched_subjects:missing.append('unmatched_native_accounting_subject')
    quantity_closed=False;invested_closed=False;initial=None;remaining=None
    if fill is not None and len(promotions)==1 and len(removals)==1:
        initial=_number(fill['native_result']['net_amount'])
        _same(promotions[0]['after']['amount'],fill['native_result']['net_amount'])
        remaining=_number(removals[0]['before']['amount'])
        quantity_closed=(initial>0 and remaining>=0 and removals[0]['after'] is None
            and _close(partial_quantity+remaining,initial))
        if not quantity_closed:missing.append('entry_to_terminal_quantity_conservation')
        invested=math.fsum(_number(dict(zip(TRADE_COLUMNS,row['record']['observation']['actual_params']))['invested_usdt']) for row in subjects.values())
        invested_closed=_close(invested,_number(fill['native_result']['invested_usdt']))
        if not invested_closed:missing.append('entry_to_terminal_invested_quote_conservation')
    all_rows=[*observations,*financial]+([owner] if owner is not None else [])
    if not all(row['original_first_ack_verified'] for row in all_rows):missing.append('original_source_and_receipt_ack')
    if any(not event.get('original_caller_verified') or event['state']!='RECORDED' for event in states):
        missing.append('original_state_caller')
    missing=sorted(set(missing))
    technical=bool(all_rows) and not missing
    available=None
    if technical and all(row['available_by_ms'] is not None for row in all_rows):
        available=max(row['available_by_ms'] for row in all_rows)
    return dict(state='RECORDED' if technical else 'UNFINISHED',technical_chain_verified=technical,
        scope=dict(expected_scope),entry_id=entry_id,symbol=symbol,missing=missing,
        observations=observations,finance=list(subjects.values()),owner=owner,joins=joins,
        unique_accounting_subjects=len(subjects),entry_net_quantity=initial,partial_quantity=partial_quantity,
        terminal_quantity=remaining,quantity_conservation_verified=quantity_closed,
        invested_quote_conservation_verified=invested_closed,margin_policy='not_applicable_spot',
        available_by_ms=available,available_at_cutoff=available is not None and (cutoff_ms is None or available<=cutoff_ms),
        source_authority_verified=False,account_truth_verified=False,entry_fill_verified=False,
        paid_fee_knownness_verified=False,cash_label_qualified=False,serving_authorized=False,
        all_five_runtime_chains_qualified=False,full_goal_complete=False)


def read_original_spot_accounting_basis(receipt_connections,*,entry_receipts,
        accounting_receipts,finance_receipts,owner_receipts,finance_connection,journal_capability,
        owner_journal_capability,expected_scope,cutoff_ms=None,deadline):
    """Native numeric acquisition closure, independent of cash/physical flatness.

All snapshots/capabilities belong to the current recipient. Entry observations
must retain original opaque issuer/recipient binding plus original Delivery.
Every SQL slice and State-WAL is checked before dedup; no saved reader result
is accepted. This reader issues no training/market/private-account authority.
"""
    from decimal import Decimal,localcontext
    from trading.native_finance_receipt_contract import _scope
    from trading.native_finance_journal import _identity,TRADE_COLUMNS
    from trading import native_finance_receipt_producer as delivery_module
    from core import native_finance_receipt_reader as finance_reader_module
    from core import native_owner_write_receipt_reader as owner_reader_module
    from trading.native_training_qualification import _origin
    role_specs=(('spot',__name__,'read_original_spot_receipt'),
        ('finance','core.native_finance_receipt_reader','read_native_finance_receipt'),
        ('owner','core.native_owner_write_receipt_reader','read_native_owner_write_receipt'),
        ('delivery','trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery'))
    def current_alias(key):
        if key=='spot':return globals().get('read_original_spot_receipt')
        if key=='finance':return globals().get('read_native_finance_receipt')
        if key=='owner':return owner_reader_module.read_native_owner_write_receipt
        return delivery_module.inspect_native_finance_receipt_delivery
    read_roles={}
    for key,module,name in role_specs:
        function,binding=_origin(module,name)
        if current_alias(key) is not function:raise ValueError('native reader/delivery alias differs')
        read_roles[key]=(function,binding)
    _scope(expected_scope)
    if (expected_scope['bot'] not in ('SPOT','TREND') or expected_scope['market_type']!='spot'
            or type(receipt_connections) is not tuple or not 1<=len(receipt_connections)<=3):
        raise ValueError('closed original spot acquisition snapshots required')
    paths={}
    for connection in receipt_connections:
        def location(sql):
            rows=sql('PRAGMA database_list').fetchmany(3)
            if len(rows)!=1 or rows[0][1]!='main' or not rows[0][2]:
                raise ValueError('one native receipt database per private snapshot required')
            return rows[0][2]
        identity=_identity(_snapshot(connection,deadline,location),directory=False)
        key=canonical(identity)
        if key in paths:raise ValueError('duplicate physical receipt snapshot')
        paths[key]=connection
    def route(reference):
        _reference(reference)
        if reference.delivery is None:return None
        proof=read_roles['delivery'][0](reference.delivery).to_native()
        return paths.get(canonical(proof['receipt_file_identity']))
    missing=[];entries={};promotions={};states=[];financial=[];owners_by_entry={}
    def add_observations(references):
        for reference in _unique(references):
            connection=route(reference)
            if connection is None:missing.append('original_delivery_or_snapshot_unavailable');continue
            proof=read_roles['delivery'][0](reference.delivery).to_native()
            if proof['source_record']['kind'] not in (
                    'original_spot_entry_fill_receipt_v1','original_spot_entry_promotion_receipt_v1',
                    'original_spot_state_receipt_v1','original_spot_acquisition_state_receipt_v1'):continue
            result=read_roles['spot'][0](connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
            if result is None:missing.append('original_receipt_missing');continue
            _same(result['record']['scope'],expected_scope)
            if not(result['original_first_ack_verified'] and result['available_at_cutoff']):
                missing.append('original_entry_or_state_ack_unavailable')
            value=result['record']['observation']
            if not value.get('original_caller_verified',True):missing.append('actual_state_caller_unavailable')
            kind=value['kind']
            if kind=='original_spot_entry_fill_observation_v1':
                entry=value['entry_id'];old=entries.get(entry)
                if old is not None:_same(old,value)
                entries[entry]=value
            elif kind=='original_spot_entry_promotion_observation_v1':
                prior=promotions.setdefault(value['entry_id'],value)
                _same(prior,value)
            elif kind.startswith('original_spot_state_write_observation_'):
                states.append(value)
    add_observations(entry_receipts);add_observations(accounting_receipts)
    for reference in _unique(owner_receipts):
        connection=route(reference)
        if connection is None:missing.append('original_owner_delivery_unavailable');continue
        result=read_roles['owner'][0](connection,reference.record_id,
            finance_connection=finance_connection,journal_capability=journal_capability,
            owner_journal_capability=owner_journal_capability,expected_context=reference.context,
            owner_observation=reference.observation,delivery=reference.delivery,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None or not(result['original_first_ack_verified'] and result['available_at_cutoff']):
            missing.append('original_owner_first_ack_unavailable');continue
        _same(result['record']['scope'],expected_scope)
        observation=result['record']['observation'];entry_id=observation['native_scope']['entry_id']
        old=owners_by_entry.setdefault(entry_id,observation);_same(old,observation)
    for reference in _unique(finance_receipts):
        connection=route(reference)
        if connection is None:missing.append('original_finance_delivery_unavailable');continue
        value=read_roles['finance'][0](connection,reference.record_id,
            finance_connection=finance_connection,journal_capability=journal_capability,
            expected_context=reference.context,commit_observation=reference.observation,
            delivery=reference.delivery,cutoff_ms=cutoff_ms,deadline=deadline)
        if value is None:missing.append('original_finance_receipt_missing');continue
        _same(value['record']['scope'],expected_scope)
        if not(value['original_first_ack_verified'] and value['available_at_cutoff']):
            missing.append('original_finance_ack_unavailable')
        financial.append(value)
    unique={}
    for value in financial:
        observation=value['record']['observation'];data=observation['commit_result']['data']
        key=(data['generation_id'],data['trade_id'])
        old=unique.get(key)
        if old is not None:_same(old['record']['observation'],observation)
        else:unique[key]=value
    states.sort(key=lambda row:(row['monotonic_before_ns'],row['revision_before']))
    rows=[]
    from trading.native_training_qualification import _origin
    _trade_match,partial_binding=_origin('trading.original_spot_state_capture','_trade_match')
    _terminal_match,terminal_binding=_origin('trading.original_spot_state_capture','_terminal_match')
    for key,result in unique.items():
        observation=result['record']['observation'];sql=dict(zip(TRADE_COLUMNS,observation['actual_params']))
        entry=entries.get(sql['entry_id'])
        if entry is None or entry['native_result']['basis_verified'] is not True:
            missing.append('same_original_final_entry_fill_required');continue
        promotion=promotions.get(sql['entry_id'])
        if promotion is None:
            missing.append('same_original_entry_promotion_required');continue
        _same(promotion['fill_observation_id'],entry['observation_id'])
        _same(promotion['fill_observation_sha256'],digest(entry))
        _same(promotion['native_result'],entry['native_result'])
        state_ref=promotion['state_event_ref']
        promoted=[state for state in states if state['observation_id']==state_ref['id']
            and state['stage']=='entry_promotion' and state['entry_id']==sql['entry_id']]
        if len(promoted)!=1:missing.append('original_entry_state_ack_required');continue
        _same(digest(promoted[0]),state_ref['sha256'])
        _same(promoted[0]['writer_id'],state_ref['writer_id'])
        _same(promoted[0]['revision_after'],state_ref['revision'])
        wals=[state for state in states if state['entry_id']==sql['entry_id']
            and state['updates'].get('spot_close_acquisition_v1') is not None]
        matches=[]
        for wal in wals:
            record=wal['updates']['spot_close_acquisition_v1']
            if record.get('exchange_order_id')!=sql['exchange_order_id']:continue
            pending=wal['updates'].get('accounting_pending_partials')
            matched=any(_trade_match(observation,trade,wal) for trade in pending) if type(pending) is list and pending else _terminal_match(observation,wal)
            if matched:matches.append(wal)
        for name,function,binding in (('_trade_match',_trade_match,partial_binding),('_terminal_match',_terminal_match,terminal_binding)):
            actual,_=_origin('trading.original_spot_state_capture',name)
            if actual is not function or not binding.matches(actual):raise ValueError('native WAL/SQL matcher changed')
        if len(matches)!=1:missing.append('one_native_acquisition_WAL_for_SQL_required');continue
        wal=matches[0];projection=wal['updates']['spot_close_acquisition_v1']
        allocation=projection.get('allocation')
        if (type(allocation) is not dict or allocation.get('status')!='versioned'
                or allocation.get('kind')!='spot_close_acquisition_v1' or allocation.get('schema_version')!=1
                or allocation.get('policy')!='original_spot_net_acquisition_allocation_v1'):
            missing.append('legacy_or_inconsistent_acquisition_lineage');continue
        ack=observation['commit_result']['commit_ack_observation']
        if ack is None or ack['monotonic_after_ns']<wal['monotonic_after_ns']:
            missing.append('actual_SQL_commit_after_actual_WAL_required');continue
        checkpoint=observation.get('owner_checkpoint')
        if type(checkpoint) is not dict or checkpoint.get('kind') not in ('native_spot_owner_checkpoint_v1','native_spot_owner_checkpoint_v2'):
            missing.append('same_original_OwnerEpoch_checkpoint_required')
        else:
            _same(checkpoint['state_entry_pin']['state_row_sha256'],digest(wal['after']))
            original_owner=owners_by_entry.get(sql['entry_id'])
            if original_owner is None:missing.append('same_original_owner_receipt_required')
            else:_same(checkpoint['owner_write_observation'],original_owner)
        if wal['writer_id']!=promoted[0]['writer_id'] or wal['revision_before']<promoted[0]['revision_after']:
            raise ValueError('continuous original StateWriter generation required')
        from trading.native_training_qualification import _origin
        allocator,allocated_binding=_origin('trading.spot_acquisition_basis','allocate_close')
        computed=allocator(wal['before'],allocation['actual_sold_base'],sql['sell_price'])
        current,_=_origin('trading.spot_acquisition_basis','allocate_close')
        if current is not allocator or not allocated_binding.matches(current):raise ValueError('original acquisition arithmetic changed')
        if computed is None:missing.append('versioned_prior_acquisition_basis_required');continue
        _same(computed,allocation)
        if 'spot_acquisition_basis_v1' in wal['updates']:
            bind_remainder,remainder_binding=_origin('trading.spot_acquisition_basis','bind_consumed_remainder')
            remainder=bind_remainder(allocation,wal['updates']['amount'],wal['updates']['invested_usdt'])
            current,_=_origin('trading.spot_acquisition_basis','bind_consumed_remainder')
            if current is not bind_remainder or not remainder_binding.matches(current):raise ValueError('original remainder arithmetic changed')
            _same(remainder,wal['updates']['spot_acquisition_basis_v1'])
        execution=projection.get('execution')
        if type(execution) is not dict:
            missing.append('actual_original_fill_projection_missing');continue
        _same(str(execution['unified']['id']),sql['exchange_order_id'])
        with localcontext() as context:
            context.prec=80
            number=lambda value:Decimal(str(value))
            before=number(allocation['acquisition_before'])
            sold_basis=number(allocation['sold_acquisition_quote']);remaining_basis=number(allocation['residual_acquisition_quote'])
            rounding=number(allocation['allocation_decimal_rounding_gap'])
            if before!=sold_basis+remaining_basis+rounding:raise ValueError('acquisition basis not conserved')
            if float(sold_basis)!=sql['invested_usdt']:raise ValueError('actual SQL allocated acquisition differs')
            original=number(entry['native_result']['invested_usdt'])
            if before>original:raise ValueError('slice basis exceeds genuine original acquisition')
            sold=number(allocation['actual_sold_base']);net=number(allocation['net_base_before'])
            residual=number(allocation['residual_base_consumer'])
            exact_slice=before*sold/net
            if number(allocation['exact_unrounded_sold_basis'])!=exact_slice or float(sold_basis)!=float(exact_slice):
                raise ValueError('net-proportional actual acquisition slice differs')
            if float(remaining_basis)!=float(before)-float(sold_basis):raise ValueError('native basis remainder differs')
            if net!=sold+residual or sold<=0 or residual<0:raise ValueError('actual filled quantity partition differs')
            if number(execution['unified']['filled'])!=sold:raise ValueError('original fill and allocated quantity differ')
            removals=[state for state in states if state['entry_id']==sql['entry_id']
                and state['writer_id']==wal['writer_id'] and state['revision_before']>=wal['revision_after']
                and state['monotonic_before_ns']>=ack['monotonic_after_ns']
                and state['stage'] in ('emergency_remove','emergency_dust_remove','terminal_remove')
                and state['effect_outcome']=='removed'
                and type(state['before']) is dict and state['before'].get('spot_close_acquisition_v1')==projection]
            if (allocation['operational_dust'] or residual==0) and not removals:
                missing.append('original_operational_remove_ack_required')
            rows.append(dict(entry_id=sql['entry_id'],generation_id=key[0],trade_id=key[1],
                original_acquisition_quote=str(original),original_net_base_consumer=str(number(entry['native_result']['net_amount'])),
                original_gross_base_consumer=str(number(entry['native_result']['gross_amount'])),
                original_base_fee_consumer=entry['native_result']['base_fee'],
                original_order_projection_sha256=digest(entry['original_order']),
                entry_fill_observation_sha256=digest(entry),
                net_base_before=str(net),acquisition_before=str(before),
                next_state_net_base=str(wal['updates'].get('spot_acquisition_basis_v1',{}).get('remaining_net_base_consumer',residual)),
                state_revision=wal['revision_after'],sold_base=str(sold),residual_base_consumer=str(residual),
                sold_acquisition_quote=str(sold_basis),residual_acquisition_quote=str(remaining_basis),
                rounding_gap_quote=str(rounding),operational_remove_verified=bool(removals),
                residual_disposition='dust' if allocation['operational_dust'] else ('held' if residual>0 else 'zero_consumer_only'),
                accounting_budget_conserved=True,physical_flatness_verified=False,cash_label_qualified=False))
    # Every versioned slice is contiguous from the actual initial fill. Missing
    # old Partial receipts remain UNREADY; never assume current invested is original.
    totals=[]
    for entry_id in sorted({row['entry_id'] for row in rows}):
        slices=sorted((row for row in rows if row['entry_id']==entry_id),key=lambda row:row['state_revision'])
        with localcontext() as context:
            context.prec=80
            number=lambda value:Decimal(str(value))
            expected_basis=number(slices[0]['original_acquisition_quote'])
            expected_net=number(slices[0]['original_net_base_consumer'])
            sold_total=Decimal(0);basis_total=Decimal(0);rounding_total=Decimal(0)
            quantity_projection_gap=Decimal(0)
            for ordinal,row in enumerate(slices):
                if number(row['acquisition_before'])!=expected_basis or number(row['net_base_before'])!=expected_net:
                    missing.append('complete_contiguous_original_partial_history_required');break
                sold_total+=number(row['sold_base']);basis_total+=number(row['sold_acquisition_quote']);rounding_total+=number(row['rounding_gap_quote'])
                expected_basis=number(row['residual_acquisition_quote']);expected_net=number(row['residual_base_consumer'])
                if ordinal+1<len(slices):
                    next_net=number(row['next_state_net_base'])
                    allowed=number(str(float(expected_net)))
                    if next_net not in (Decimal(0),allowed):raise ValueError('native original remainder projection differs')
                    quantity_projection_gap+=expected_net-next_net;expected_net=next_net
            else:
                if sold_total+expected_net+quantity_projection_gap!=number(slices[0]['original_net_base_consumer']):raise ValueError('aggregate net quantity not conserved')
                if basis_total+expected_basis+rounding_total!=number(slices[0]['original_acquisition_quote']):raise ValueError('aggregate acquisition not conserved')
                totals.append(dict(entry_id=entry_id,original_acquisition_quote=slices[0]['original_acquisition_quote'],
                    sold_acquisition_quote=str(basis_total),residual_acquisition_quote=str(expected_basis),
                    explicit_rounding_gap_quote=str(rounding_total),sold_base=str(sold_total),
                    residual_base_consumer=str(expected_net),explicit_native_quantity_projection_gap=str(quantity_projection_gap),physical_flatness_verified=False,cash_label_qualified=False))
    # Preserve raw-wire and original-consumer units separately. A parse/float
    # gap is an explicit operand, never a tolerance or a paid-fee qualification.
    for total in totals:
        entry=entries[total['entry_id']];order=entry['original_order']
        raw_projection=dict(status='unknown',gross_base=None,base_fee=None,net_base=None,
            quote_acquisition=None,residual_base=None,raw_minus_consumer_net=None,raw_minus_consumer_quote=None,
            basis_policy='consumer_net_original_numeric_contract',paid_fee_verified=False)
        try:
            def wire_number(value):
                if type(value) not in (str,int,float) or len(str(value))>256:raise ValueError('missing bounded wire operand')
                number=Decimal(str(value))
                if not number.is_finite() or number<0:raise ValueError('invalid raw wire operand')
                return number
            native=order['native'];gross=wire_number(native['executedQty'])
            quote_values=[wire_number(native[key]) for key in ('cummulativeQuoteQty','cumulativeQuoteQty') if native.get(key) is not None]
            if not quote_values or any(value!=quote_values[0] for value in quote_values):raise ValueError('ambiguous original quote wire')
            trades=order['trades']
            if not trades:raise ValueError('missing actual fee wire')
            base_symbol=order['unified']['symbol'].split('/')[0]
            base_fee=Decimal(0)
            with localcontext() as context:
                context.prec=80
                for trade in trades:
                    raw=trade['native'];fee=wire_number(raw['commission']);currency=raw['commissionAsset']
                    if type(currency) is not str or not currency:raise ValueError('missing actual fee currency')
                    if currency==base_symbol:base_fee+=fee
                net=gross-base_fee;consumer=Decimal(str(entry['native_result']['net_amount']))
                residual=net-Decimal(total['sold_base'])
                if net<=0 or residual<0:raise ValueError('raw native fill partition is contradictory')
                raw_projection.update(status='original_wire_projection_only',gross_base=str(gross),base_fee=str(base_fee),
                    net_base=str(net),quote_acquisition=str(quote_values[0]),residual_base=str(residual),
                    raw_minus_consumer_net=str(net-consumer),
                    raw_minus_consumer_quote=str(quote_values[0]-Decimal(total['original_acquisition_quote'])))
        except (ValueError,TypeError,KeyError,ArithmeticError,OverflowError):pass
        total['original_wire_projection']=raw_projection
    for key,module,name in role_specs:
        function,binding=read_roles[key];actual,_=_origin(module,name)
        if actual is not function or current_alias(key) is not function or not binding.matches(actual):
            raise ValueError('native reader/delivery changed across the original read')
    return dict(kind='original_spot_acquisition_accounting_read_v1',
        state='UNREADY' if missing or not rows else 'RECORDED_WITH_EXPLICIT_RESIDUAL',
        rows=rows,entry_totals=totals,unavailable_reasons=sorted(set(missing)),
        original_source_scope='native_original_caller_and_persistence_only',
        source_authority_verified=False,account_truth_verified=False,physical_flatness_verified=False,
        cash_label_qualified=False,raw_training_qualified=False,serving_authorized=False)
