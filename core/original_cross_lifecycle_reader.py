"""Readonly assembly of original CROSS terminal receipts.

Requires caller-owned, separate receipt/finance read snapshots and the original
opaque observations/deliveries. No connection initialization or transaction
ownership, no token reconstruction, no historical-first-ACK minting.

V2 adds direct cumulative full-exit fragments and per-leg results; V1 checkpoints remain readable.
Inherited offline accounting is reported per leg as a local WAL/SQL/removal
chain. Partial/recovery/topup qualification and financial authority remain
separate from these local observations.
"""
import json
import math
import time

from core.original_cross_receipt_reader import (
    _unique, read_original_cross_receipt, _read_original_cross_basket, _project_original_cross_basket,
)
from core.native_owner_write_receipt_reader import read_native_owner_write_receipt
from core.native_finance_receipt_reader import _same, read_native_finance_receipt
from trading.native_finance_journal import TRADE_COLUMNS
from trading.original_persistence_receipts import canonical, digest


def _numeric(left, right):
    # No bool, string coercion, epsilon, or float conversion of large integers.
    if type(left) not in (int, float) or type(right) not in (int, float):
        raise ValueError('exact finite CROSS financial numbers required')
    try:
        valid = math.isfinite(left) and math.isfinite(right)
    except OverflowError:
        valid = False
    if not valid or left != right:
        raise ValueError('CROSS financial source operands differ')


def _ready(result, missing, role, unavailable_ids):
    if result is None:
        missing.add(role + '_receipt_missing')
        unavailable_ids.add(None)  # No authenticated row to assign to a leg.
        return False
    qualified = True
    for key in ('original_first_ack_verified', 'receipt_delivery_verified', 'available_at_cutoff'):
        if result.get(key) is not True:
            missing.add(role + '_' + key + '_unavailable')
            qualified = False
    if result['state'] != 'RECORDED':
        missing.add(role + '_not_recorded')
        qualified = False
    if not qualified:
        subject = result['record']['observation']
        unavailable_ids.add(subject.get('native_scope', subject).get('entry_id'))
    return qualified


def _subjects(results, key):
    """Every receipt was verified first; only identical subject ACKs deduplicate."""
    found = {}
    for result in results:
        subject = result['record']['observation']
        identity = key(subject)
        if identity in found:
            _same(found[identity]['record']['observation'], subject)
        else:
            found[identity] = result
    return tuple(found.values())


def _header(left, right):
    for key in ('scope', 'operation_id', 'invocation_id', 'request_sha256',
                'source_policy_sha256', 'producer_id'):
        _same(left[key], right[key])


def _span(subject):
    if subject['kind'] == 'native_owner_write_observation_v1':
        return subject['commit_ack_observation']
    if subject['kind'] == 'native_finance_commit_observation_v1':
        return subject['commit_result']['commit_ack_observation']
    return subject


def _ordered(earlier, later, missing):
    """Compare genuine source intervals, never receipt-worker arrival order."""
    earlier, later = _span(earlier), _span(later)
    before_clock = earlier['capture_after']
    after_clock = later['capture_before']
    role = ('process_nonce', 'clock_loaded_manifest_sha256', 'clock_bound_kind')
    if (before_clock['status'] != 'known' or after_clock['status'] != 'known'
            or any(before_clock[key] != after_clock[key] for key in role)):
        missing.add('same_native_clock_causal_join_unavailable')
        return
    if earlier['monotonic_after_ns'] > later['monotonic_before_ns']:
        raise ValueError('reversed original CROSS source effect order')


def _one(rows, missing, role):
    if not rows:
        missing.add(role + '_missing')
        return None
    if len(rows) != 1:
        raise ValueError('ambiguous original CROSS ' + role)
    return rows[0]


def _row_basis(row, basis):
    if type(row) is not dict:
        raise ValueError('original CROSS position row required')
    for key in ('entry_id', 'buy_time', 'position_type'):
        _same(row.get(key), basis.get(key))
    for key in ('buy', 'original_amount', 'contract_size', 'leverage'):
        _numeric(row.get(key), basis.get(key))


def _terminal_sql(observation, wal, scope, basis, missing, *, offline):
    """Exact original SQL37/WAL binding; SQL has margin, not a quantity column."""
    from core.database import _trade_timestamp_db
    params = dict(zip(TRADE_COLUMNS, observation['actual_params'], strict=True))
    for key, value in dict(bot_name='CROSS', symbol=wal['symbol'], entry_id=wal['entry_id'],
            position_type=wal['direction'], is_partial=0, is_futures=1,
            is_sim=int(scope['mode'] == 'SIM')).items():
        _same(params[key], value)
    _numeric(params['buy_price'], basis['buy'])
    _numeric(params['leverage'], basis['leverage'])
    _numeric(params['invested_usdt'], basis['invested_usdt'])
    _same(params['buy_time'], _trade_timestamp_db(basis['buy_time'], 'CROSS entry time')[0])
    pending = wal['after']
    fields = ('reason', 'sell_price', 'sell_time', 'profit_pct', 'profit_usdt',
              'fees_usdt', 'funding_paid', 'exchange_order_id', 'mfe_pct', 'mae_pct',
              'giveback_pct', 'entry_quality_score', 'entry_quality_label', 'entry_quality_reasons')
    numeric = {'sell_price', 'profit_pct', 'profit_usdt', 'fees_usdt', 'funding_paid',
               'mfe_pct', 'mae_pct', 'giveback_pct', 'entry_quality_score'}
    required = {'accounting_pending_' + key for key in fields}
    required.update(('accounting_pending_mode_is_sim', 'accounting_pending_funding_evidence'))
    if not offline:
        required.update(('pending_close_order_id', 'pending_close_filled_amount'))
    if not required.issubset(pending):
        missing.add(('offline' if offline else 'direct') + '_terminal_wal_operands_incomplete')
        return None
    for key in fields:
        value = pending['accounting_pending_' + key]
        if key == 'sell_time':
            value = _trade_timestamp_db(value, 'CROSS terminal time')[0]
        if key in numeric and value is not None:
            _numeric(params[key], value)
        else:
            _same(params[key], value)
    _same(pending['accounting_pending_mode_is_sim'], scope['mode'] == 'SIM')
    funding = params['funding_evidence_json']
    _same(None if funding is None else json.loads(funding), pending['accounting_pending_funding_evidence'])
    if not offline:
        _same(pending['pending_close_order_id'], params['exchange_order_id'])
        _numeric(pending['pending_close_filled_amount'], basis['amount'])
    return params


def _cumulative(row, missing):
    keys = ('pending_close_filled_amount', 'pending_close_notional_sum',
            'pending_close_price', 'pending_close_fee')
    values = [row.get(key) for key in keys]
    if all(value is None for value in values):
        return None  # Absent coverage is NOT a known zero-fill/zero-fee fact.
    if any(value is None for value in values):
        missing.add('cumulative_full_exit_state_incomplete')
        return None
    for value in values:
        _numeric(value, value)
    filled, total, price, fee = values
    if filled < 0 or total < 0 or price < 0:
        raise ValueError('negative cumulative full-exit quantity/notional/price')
    if filled > 0:
        _numeric(price, total / filled)
    elif total != 0:
        raise ValueError('nonzero cumulative notional without quantity')
    return dict(filled_contracts=filled, contract_price_product_sum=total,
        weighted_price=price, fee_scalar=fee, order_id=row.get('pending_close_order_id'))


def _fragment_chain(fragments, anchor, wal, basis, missing):
    previous = anchor
    coverage = None
    for result in sorted(fragments, key=lambda r: r['record']['observation']['revision_before']):
        event = result['record']['observation']
        _same(event['writer_id'], anchor['writer_id'])
        _same(event['entry_id'], anchor['entry_id'])
        _same(event['symbol'], anchor['symbol'])
        _same(event['direction'], anchor['direction'])
        if not previous['revision_after'] <= event['revision_before'] < event['revision_after']:
            raise ValueError('overlapping CROSS full-exit fragment revisions')
        _ordered(previous, event, missing)
        for row in (event['before'], event['after']):
            _row_basis(row, basis)
            for key in ('amount', 'invested_usdt'):
                _numeric(row.get(key), basis[key])
            if row.get('accounting_pending_partials') or row.get('accounting_already_booked'):
                missing.add('partial_or_prior_accounting_not_covered_by_full_exit_v2')
        before, after = (_cumulative(event[key], missing) for key in ('before', 'after'))
        if coverage is not None:
            if before is None:
                missing.add('cumulative_fragment_continuity_unavailable')
            else:
                _same(before, coverage)
        if after is None:
            missing.add('recorded_full_exit_fragment_coverage_unavailable')
        else:
            if after['filled_contracts'] > basis['amount']:
                raise ValueError('cumulative full-exit coverage exceeds original filled contracts')
            if before is not None and (after['filled_contracts'] < before['filled_contracts']
                    or after['contract_price_product_sum'] < before['contract_price_product_sum']):
                raise ValueError('reversed cumulative full-exit coverage')
        coverage, previous = after, event
    if fragments:
        if previous['revision_after'] > wal['revision_before']:
            raise ValueError('terminal WAL precedes its cumulative full-exit fragment')
        _ordered(previous, wal, missing)
        if coverage is None:
            missing.add('final_cumulative_fragment_coverage_unavailable')
        else:
            terminal_before = _cumulative(wal['before'], missing)
            if terminal_before is None:
                missing.add('cumulative_fragment_to_terminal_wal_unavailable')
            else:
                _same(coverage, terminal_before)
    return _cumulative(wal['after'], missing)


def _join_terminal_leg(opened, symbol, identity, owners, terminal, finance, entry, scope, missing, *, offline):
    native_scope = dict(scope, symbol=symbol, entry_id=identity, direction=opened['direction'])
    owner = _one([r for r in owners if r['record']['observation']['native_scope'] ==
        dict(native_scope, symbol=symbol + '/USDT:USDT')], missing, 'original_leg_owner')
    profile = 'offline' if offline else 'direct'
    wal_stage = 'offline_terminal_wal' if offline else 'terminal_wal'
    removal_stage = 'offline_terminal_remove' if offline else 'terminal_remove'
    allowed = {wal_stage, removal_stage}
    if not offline:
        allowed.add('full_exit_fragment')
    if any(r['record']['observation']['stage'] not in allowed for r in terminal):
        missing.add('partial_recovery_or_other_terminal_role_not_qualified_in_v2')
        return None
    wal_result = _one([r for r in terminal if r['record']['observation']['stage'] == wal_stage], missing, profile + '_terminal_wal')
    remove_result = _one([r for r in terminal if r['record']['observation']['stage'] == removal_stage], missing, profile + '_terminal_remove')
    sql_result = _one([r for r in finance if r['record']['observation']['native_scope'] == native_scope], missing, profile + '_terminal_sql')
    anchor = _one([s for s in entry['state_observations'] if opened['state_event_ref'] is not None
        and s['observation_id'] == opened['state_event_ref']['id']], missing, 'original_final_fill_promotion')
    if any(item is None for item in (owner, wal_result, remove_result, sql_result, anchor)):
        return None
    wal, removed, observed = (r['record']['observation'] for r in (wal_result, remove_result, sql_result))
    for event in (wal, removed):
        _same(event['direction'], opened['direction'])
        _same(event['symbol'], symbol)
        _same(event['writer_id'], anchor['writer_id'])
        if offline:
            if event['declared_generation'] is None:
                missing.add('declared_offline_terminal_generation_unavailable')
            else:
                _same(event['declared_generation'], identity)
    _header(wal_result['record'], remove_result['record'])
    _header(wal_result['record'], sql_result['record'])
    if offline:
        for result in (wal_result, sql_result, remove_result):
            generation = result['record']['generation']
            if generation is None:
                missing.add('declared_offline_terminal_generation_unavailable')
            else:
                _same(generation, identity)
    if not anchor['revision_after'] <= wal['revision_before'] < wal['revision_after'] <= removed['revision_before'] < removed['revision_after']:
        raise ValueError('original CROSS writer revision order differs')
    basis = anchor['after']
    for row in (wal['before'], wal['after'], removed['before']):
        _row_basis(row, basis)
    for key in ('amount', 'invested_usdt'):
        for row in (wal['before'], wal['after'], removed['before']):
            _numeric(row.get(key), row.get(key))
        if any(row.get(key) != basis.get(key) for row in (wal['before'], wal['after'], removed['before'])):
            missing.add('intervening_quantity_or_margin_change_not_covered_by_direct_v1')
    _same(wal['after'], removed['before'])
    if (wal['after'].get('accounting_pending_partials') or wal['after'].get('accounting_already_booked')):
        missing.add('prior_partial_or_accounting_history_not_covered_by_direct_v1')
    if wal['after'].get('accounting_pending') is not True:
        raise ValueError('direct CROSS terminal WAL is not pending')
    removal = removed['removal']
    if (removed['after'] is not None or removed['effect_outcome'] != 'removed'
            or not removal['marker_record_ids'] or not removal['absence_record_ids']
            or removal['restoration_record_ids']):
        missing.add('confirmed_original_terminal_removal_unavailable')
    for ack in removed['state_records']:
        if ack['record_id'] in removal['absence_record_ids'] and symbol in ack['facts']['snapshot']:
            raise ValueError('terminal absence ACK retains the CROSS position')
    checkpoint = observed['owner_checkpoint']
    if checkpoint is None or checkpoint['kind'] not in ('native_cross_owner_checkpoint_v1', 'native_cross_owner_checkpoint_v2'):
        missing.add('original_cross_owner_checkpoint_unavailable')
        return None
    if offline and checkpoint['kind'] != 'native_cross_owner_checkpoint_v2':
        missing.add('original_offline_caller_checkpoint_unavailable')
        return None
    if checkpoint['kind'] == 'native_cross_owner_checkpoint_v2':
        # The finance reader already validates the original caller and every
        # dispatch manifest. Bind that validated profile to the state stages.
        caller = checkpoint['accounting_caller']
        expected_role = ('core.futures_bot_reconcile', 'FuturesReconcileMixin._record_offline_close') if offline else (
            'core.cross_bot', 'CrossBot._close_leg_inner')
        if (caller['module'], caller['qualname']) != expected_role:
            if offline:
                raise ValueError('offline CROSS terminal stages and accounting caller differ')
            missing.add('inherited_offline_close_profile_unavailable')
            return None
        _same(caller['loaded_manifest_sha256'], checkpoint['original_role_manifest_sha256s'][
            '.'.join(expected_role)])
        if offline:
            _same(wal['caller_manifest_sha256'], caller['loaded_manifest_sha256'])
            for role, fingerprint in caller['dispatch_loaded_manifest_sha256s'].items():
                _same(wal['loaded_origin_sha256s'].get(role), fingerprint)
        else:
            _same(caller['dispatch'], 'direct_original_call_v1')
            _same(caller['dispatch_loaded_manifest_sha256s'], {})
    _same(checkpoint['owner_write_observation'], owner['record']['observation'])
    pin = checkpoint['state_entry_pin']
    for key, state_key in (('entry_id', 'entry_id'), ('buy_time', 'buy_time')):
        _same(pin[key], basis[state_key])
    for key, state_key in (('buy_price', 'buy'), ('original_amount', 'original_amount'),
            ('contract_size', 'contract_size'), ('leverage', 'leverage')):
        _numeric(pin[key], basis[state_key])
    _same(pin['state_row_sha256'], digest(wal['after']))
    _same(pin['state_revision'], wal['revision_after'])
    _numeric(pin['remaining_contracts'], basis['amount'])
    _numeric(pin['remaining_margin_usdt'], basis['invested_usdt'])
    _numeric(basis['amount'], opened['native_result']['contracts'])
    _numeric(basis['invested_usdt'], opened['native_result']['margin_usdt'])
    _numeric(basis['original_amount'], opened['native_result']['contracts'])
    fragments = [r for r in terminal if r['record']['observation']['stage'] == 'full_exit_fragment']
    cumulative = None if offline else _fragment_chain(fragments, anchor, wal, basis, missing)
    if fragments and checkpoint['kind'] != 'native_cross_owner_checkpoint_v2':
        missing.add('full_exit_fragments_require_direct_v2_close_basis')
    if checkpoint['kind'] == 'native_cross_owner_checkpoint_v2':
        close_basis = checkpoint['close_basis']
        _numeric(close_basis['closed_contracts'], basis['amount'])
        _numeric(close_basis['sql_invested_usdt'], basis['invested_usdt'])
        if close_basis['caller_contract_size_operand'] is not None:
            _numeric(close_basis['caller_contract_size_operand'], basis['contract_size'])
        _same(close_basis['native_initial_fill_basis_verified'], False)
        _same(close_basis['private_funding_knownness_verified'], False)
        recorded = close_basis['cumulative_state']
        if offline:
            if wal['before'].get('accounting_pending') is True:
                missing.add('prior_offline_accounting_history_uncovered')
            fragment_fields = ('pending_close_filled_amount', 'pending_close_notional_sum',
                'pending_close_price', 'pending_close_fee', 'pending_close_order_id')
            if recorded is not None or any(row.get(key) is not None
                    for row in (wal['before'], wal['after']) for key in fragment_fields):
                missing.add('offline_terminal_intervening_fill_history_uncovered')
        elif cumulative is None or recorded is None:
            missing.add('direct_v2_cumulative_close_basis_unavailable')
        else:
            _same(recorded['source'], 'observed_original_pending_close_state_v1')
            _same(recorded['paid_fee_knownness_verified'], False)
            for key, value in cumulative.items():
                _same(recorded[key], value)
            if recorded['exact_full_quantity_match'] is not True:
                missing.add('direct_v2_exact_full_quantity_match_unconfirmed')
            _numeric(cumulative['filled_contracts'], basis['amount'])
    params = _terminal_sql(observed, wal, scope, basis, missing, offline=offline)
    if params is None:
        return None
    _ordered(owner['record']['observation'], anchor, missing)
    _ordered(anchor, wal, missing)
    _ordered(wal, observed, missing)
    _ordered(observed, removed, missing)
    # SQL profit already includes the booked costs. Preserve the signed
    # scalars for reconciliation without inferring private cash settlement.
    booked_terminal_costs = dict(policy='original_cross_terminal_sql_booked_net_v1',
        net_profit_usdt=params['profit_usdt'], fees_scalar_usdt=params['fees_usdt'],
        funding_scalar_usdt=params['funding_paid'], sell_time=params['sell_time'])
    if offline:
        return dict(symbol=symbol, entry_id=identity, direction=opened['direction'],
            accounting_contracts=checkpoint['close_basis']['closed_contracts'],
            sql_margin_usdt=params['invested_usdt'], accounting_sell_time=params['sell_time'],
            booked_terminal_costs=booked_terminal_costs,
            trade_id=observed['commit_result']['data']['trade_id'],
            owner_record_id=owner['record']['record_id'], finance_record_id=sql_result['record']['record_id'],
            terminal_wal_observation_id=wal['observation_id'], terminal_remove_observation_id=removed['observation_id'])
    return dict(symbol=symbol, entry_id=identity, direction=opened['direction'],
        filled_contracts=opened['native_result']['contracts'], contract_size=basis['contract_size'],
        filled_margin_usdt=opened['native_result']['margin_usdt'], sql_margin_usdt=params['invested_usdt'],
        booked_terminal_costs=booked_terminal_costs,
        trade_id=observed['commit_result']['data']['trade_id'],
        owner_record_id=owner['record']['record_id'], finance_record_id=sql_result['record']['record_id'],
        terminal_wal_observation_id=wal['observation_id'], terminal_remove_observation_id=removed['observation_id'],
        full_exit_fragment_observation_ids=[r['record']['observation']['observation_id'] for r in fragments],
        cumulative_close_state=cumulative)


def read_original_cross_lifecycle(connection, *, entry_receipts, owner_receipts,
        terminal_receipts, finance_receipts, finance_connection, journal_capability,
        owner_journal_capability, expected_scope, basket_operation_id,
        cutoff_ms=None, deadline):
    """Read original terminal chains per leg, with the direct basket verdict.

    All four rosters are immutable tuples of actual CrossReceiptReference.
    Plain dictionaries / old reader results are not accepted as proof inputs.
    Existing readers retain their capability, snapshot, physical-file, source,
    witness and bounded-SQL checks. No BEGIN/COMMIT/ROLLBACK/close here.
    UNREADY means absent/unavailable or a V1-uncovered route. Contradictions
    propagate ValueError. Deadline/cursor/native errors propagate unchanged.
    """
    if type(deadline) not in (int, float) or not math.isfinite(deadline) or time.monotonic() >= deadline:
        raise TimeoutError('bounded original CROSS lifecycle deadline required')
    from trading.original_cross_receipt_contract import _domain
    _domain(expected_scope)
    if expected_scope['mode'] != 'LIVE':
        raise ValueError('this direct native CROSS lifecycle profile requires LIVE')
    rosters = tuple(_unique(values) for values in
        (entry_receipts, owner_receipts, terminal_receipts, finance_receipts))
    # A raw record cannot be assigned two semantic roles by the caller.
    roles = {}
    for index, values in enumerate(rosters):
        for reference in values:
            if reference.record_id in roles:
                raise ValueError('CROSS receipt reused across lifecycle roles')
            roles[reference.record_id] = index
    entry = _read_original_cross_basket(connection, observation_receipts=rosters[0],
        expected_scope=expected_scope, basket_operation_id=basket_operation_id,
        cutoff_ms=cutoff_ms, deadline=deadline)
    missing = set(entry['unavailable_reason_codes'])
    if entry['state'] != 'RECORDED':
        missing.add('original_entry_basket_unready')
    owners, states, finance = [], [], []
    unavailable_ids = set()
    for reference in rosters[1]:
        result = read_native_owner_write_receipt(connection, reference.record_id,
            finance_connection=finance_connection, journal_capability=journal_capability,
            owner_journal_capability=owner_journal_capability, expected_context=reference.context,
            owner_observation=reference.observation, delivery=reference.delivery,
            cutoff_ms=cutoff_ms, deadline=deadline)
        if _ready(result, missing, 'owner', unavailable_ids):
            _same(result['record']['scope'], expected_scope)
            owners.append(result)
    for reference in rosters[2]:
        result = read_original_cross_receipt(connection, reference, cutoff_ms=cutoff_ms, deadline=deadline)
        if _ready(result, missing, 'terminal_state', unavailable_ids):
            _same(result['record']['scope'], expected_scope)
            if result['record']['kind'] != 'original_cross_state_receipt_v1':
                raise ValueError('only original CROSS terminal state receipts belong in this role')
            states.append(result)
    for reference in rosters[3]:
        result = read_native_finance_receipt(connection, reference.record_id,
            finance_connection=finance_connection, journal_capability=journal_capability,
            expected_context=reference.context, commit_observation=reference.observation,
            delivery=reference.delivery, cutoff_ms=cutoff_ms, deadline=deadline)
        if _ready(result, missing, 'finance', unavailable_ids):
            _same(result['record']['scope'], expected_scope)
            finance.append(result)
    owners = _subjects(owners, lambda item: (item['generation_registration']['generation_id'], item['request_frame_id']))
    states = _subjects(states, lambda item: item['observation_id'])
    finance = _subjects(finance, lambda item: (item['commit_result']['data']['generation_id'],
                                               item['commit_result']['data']['trade_id']))
    legs = {(item['symbol'], item['entry_id']): item for item in entry['entry_observations']}
    for group in (owners, finance, states):
        for result in group:
            item = result['record']['observation']
            subject = item['native_scope'] if 'native_scope' in item else item
            symbol = subject['symbol'].removesuffix('/USDT:USDT')
            if (symbol, subject['entry_id']) not in legs:
                raise ValueError('unlinked CROSS lifecycle leg generation')
            opened = legs[(symbol, subject['entry_id'])]
            _same(subject['direction'], opened['direction'])
            if 'native_scope' in item:
                expected_symbol = symbol + '/USDT:USDT' if item['kind'] == 'native_owner_write_observation_v1' else symbol
                _same(subject, dict(expected_scope, symbol=expected_symbol,
                    entry_id=subject['entry_id'], direction=opened['direction']))
    joins = []
    leg_results = []
    for (symbol, identity), opened in legs.items():
        leg_missing = set()
        if entry['state'] != 'RECORDED':
            leg_missing.add('original_entry_basket_unready')
        if None in unavailable_ids or identity in unavailable_ids:
            leg_missing.add('original_leg_receipt_ack_or_availability_unavailable')
        terminal = [r for r in states if r['record']['observation']['entry_id'] == identity]
        offline = any(r['record']['observation']['stage'].startswith('offline_') for r in terminal)
        joined = _join_terminal_leg(opened, symbol, identity, owners, terminal, finance,
            entry, expected_scope, leg_missing, offline=offline)
        offline_join = joined if offline and not leg_missing else None
        if offline:
            leg_missing.add('inherited_offline_close_profile_unavailable')
            joined = None
        completed = joined is not None and not leg_missing
        if completed:
            joins.append(joined)
        leg_bounds = [entry['available_by_ms']]
        for result in (*owners, *states, *finance):
            subject = result['record']['observation']
            if subject.get('native_scope', subject).get('entry_id') == identity:
                leg_bounds.append(result['available_by_ms'])
        leg_available = max(leg_bounds) if completed and all(v is not None for v in leg_bounds) else None
        offline_available = max(leg_bounds) if offline_join is not None and all(v is not None for v in leg_bounds) else None
        leg_results.append(dict(symbol=symbol, entry_id=identity, direction=opened['direction'],
            state='RECORDED' if completed else 'UNREADY', join=joined,
            offline_accounting_join=offline_join, offline_accounting_available_by_ms=offline_available,
            available_by_ms=leg_available,
            available_at_cutoff=leg_available is not None and (cutoff_ms is None or leg_available <= cutoff_ms),
            unavailable_reason_codes=sorted(leg_missing),
            quantity_conservation_verified=completed, margin_conservation_verified=completed,
            private_funding_knownness_verified=False, cash_label_qualified=False,
            native_training_qualified=False, serving_authorized=False))
        missing.update(leg_missing)
    if not legs or len(joins) != len(legs):
        missing.add('complete_original_direct_terminal_leg_set_unavailable')
    ready = not missing
    bounds = [entry['available_by_ms']] + [r['available_by_ms'] for r in (*owners, *states, *finance)]
    available = max(bounds) if ready and all(v is not None for v in bounds) else None
    projected_entry = _project_original_cross_basket(entry, cutoff_ms)
    if projected_entry is not entry:
        owners, states, finance, joins, leg_results = [], [], [], [], []
    if time.monotonic() >= deadline:
        raise TimeoutError('original CROSS lifecycle deadline elapsed')
    value = dict(kind='original_cross_direct_terminal_read_v2', schema_version=2,
        state='RECORDED' if ready else 'UNREADY', scope=expected_scope, basket_operation_id=basket_operation_id,
        entry=projected_entry, owners=owners, terminal_states=states, financial=finance, joins=joins, legs=leg_results,
        unavailable_reason_codes=sorted(missing), technical_direct_terminal_chain_verified=ready,
        quantity_conservation_verified=ready, margin_conservation_verified=ready,
        unique_accounting_subjects=len(finance), available_by_ms=available,
        available_at_cutoff=available is not None and (cutoff_ms is None or available <= cutoff_ms),
        source_authority_verified=False, account_truth_verified=False, private_fill_verified=False,
        paid_fee_knownness_verified=False, funding_knownness_verified=False, cash_label_qualified=False,
        native_training_qualified=False, serving_authorized=False, partial_recovery_qualified=False,
        all_five_runtime_chains_qualified=False, full_goal_complete=False)
    return json.loads(canonical(value))
