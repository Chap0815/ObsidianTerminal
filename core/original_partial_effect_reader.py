"""Read explicit native partial shrink/SQL/pending-clear evidence in one scope.

Each input connection is already pinned by the caller. This is no namespace,
source, account or historical first-ACK authority. Native boolean returns alone
never stand in for the original state-file or accounting receipts.
"""
from __future__ import annotations

import math

from core.original_service_port_reader import _Budget, _read, read_private_port_pair
from trading.original_partial_effect_contract import PARTIAL_EFFECT_KIND, _WAL_FIELDS
from trading.original_persistence_receipts import canonical

_SERVICES = ('service.persist_partial_accounting_wal', 'service.save_partial_trade',
             'state.clear_partial_accounting')
_FALSE_FLAGS = dict(original_first_ack_verified=False, source_authority_verified=False,
    account_truth_verified=False, full_private_io_coverage_verified=False,
    retained_namespace_completeness_verified=False, promotion_eligible=False)


def _number(value, *, nonnegative=False):
    if type(value) not in (int, float):
        raise ValueError('native partial quantity or money is not a finite number')
    try:
        result = float(value)
    except OverflowError as error:
        raise ValueError('native partial number overflow') from error
    if not math.isfinite(result) or nonnegative and result < 0:
        raise ValueError('native partial quantity or money is not finite/nonnegative')
    return result


def _equal_number(left, right):
    return math.isclose(_number(left), _number(right), rel_tol=1e-9, abs_tol=0.)


def _result(state, pairs, **fields):
    return dict(state=state, pairs=pairs, available_by_ms=None, available_at_cutoff=False,
                state_records=[], accounting_records=[], accounting_facts=[],
                leaf_records=[], **_FALSE_FLAGS, **fields)


def _leaves(connections, pair, budget):
    rows = []
    for declaration in pair['leaf_records']:
        row = _read(connections, declaration['record_id'], budget)
        if row is None or declaration['queued'] is not True:
            return None
        rows.append(row)
    return rows


def _state_row(rows, request, updates, *, previous=None):
    if len(rows) != 1 or rows[0]['record']['kind'] != 'state_file_write_ack':
        return None
    record = rows[0]['record']
    symbol = request['request']['args'][1]
    row = record['facts']['snapshot'].get(symbol)
    if (type(row) is not dict
            or row.get('entry_id') != request['request']['state_generation']
            or any(key not in row or canonical(row[key]) != canonical(value)
                   for key, value in updates.items())):
        raise ValueError('native partial durable state contradicts its requested mutation')
    if previous is not None:
        expected = dict(previous)
        expected.update(updates)
        # Another native monitor may publish MFE/peak/audit metadata while SQL
        # commits. Generation-CAS does not promise a frozen diagnostic row. All
        # original entry and financial WAL fields must still be unchanged.
        protected = _WAL_FIELDS | {'futrend_original_order_coverage_v1', 'entry_id', 'buy', 'buy_time', 'entry_contract_size',
            'leverage', 'position_type', 'original_amount', 'initial_entry_fee',
            'funding_paid', 'entry_funding_window_unverified', 'provisional',
            'entry_price_unverified', 'unpriced_external_partials'}
        if canonical({key: row[key] for key in protected if key in row}) != canonical(
                {key: expected[key] for key in protected if key in expected}):
            raise ValueError('native pending-clear state changes more than its original WAL')
    return row


def _accounting_match(record, trade, scope):
    row = record['facts']['trade']
    from trading.funding_evidence import serialize_funding_evidence
    expected_funding = serialize_funding_evidence(trade['funding_evidence'],
        bot_name=trade['bot_name'], mode_is_sim=trade['mode_is_sim'], symbol=trade['symbol'],
        entry_id=trade['entry_id'], buy_time=trade['buy_time'], sell_time=trade['sell_time'],
        is_futures=True, is_partial=True, exchange_order_id=trade['exchange_order_id'],
        funding_paid=trade['funding_paid'])
    expected = {name: trade[name] for name in ('symbol', 'entry_id', 'buy_time', 'sell_time',
                'position_type', 'reason', 'exchange_order_id')}
    expected.update(bot_name=scope['bot'] + (' (SIM)' if scope['mode'] == 'SIM' else ''),
        is_sim=int(scope['mode'] == 'SIM'), is_futures=1, is_partial=1,
        funding_evidence_json=expected_funding)
    if any(canonical(row.get(name)) != canonical(value) for name, value in expected.items()):
        raise ValueError('native partial SQL identity differs from its exact WAL trade')
    for name in ('buy_price', 'sell_price', 'profit_pct', 'profit_usdt', 'invested_usdt',
                 'leverage', 'funding_paid', 'fees_usdt'):
        if not _equal_number(row[name], trade[name]):
            raise ValueError('native partial SQL cashflow differs from its exact WAL trade')


def read_original_partial_effect(connection, wal_request_event_id, wal_completion_event_id=None, *,
        accounting_request_event_id=None, accounting_completion_event_id=None,
        clear_request_event_id=None, clear_completion_event_id=None,
        expected_scope, expected_invocation_id, cutoff_ms=None, _budget=None):
    """Validate three explicitly supplied pairs and their actual durable leaves.

    Missing boundaries stay incomplete. Contradictory retained evidence is an
    error. Dedup-True without an original SQL receipt is UNCONFIRMED; neither a
    missing ACK nor a later recovery is assigned an earlier timestamp here.
    """
    connections = tuple(connection) if type(connection) in (list, tuple) else (connection,)
    budget = _Budget() if _budget is None else _budget
    identifiers = ((wal_request_event_id, wal_completion_event_id),
                   (accounting_request_event_id, accounting_completion_event_id),
                   (clear_request_event_id, clear_completion_event_id))
    pairs = []
    for service, (start, end) in zip(_SERVICES, identifiers):
        if start is None:
            return _result('UNFINISHED', pairs)
        pair = read_private_port_pair(connections, start, end, expected_scope=expected_scope,
            expected_invocation_id=expected_invocation_id, cutoff_ms=cutoff_ms, _budget=budget)
        if pair is None:
            return _result('UNFINISHED', pairs)
        request = pair['request']
        if request['kind'] != PARTIAL_EFFECT_KIND or request['request']['service'] != service:
            raise ValueError('native partial reader requires its exact three schema8 boundaries')
        if pairs:
            first = pairs[0]['request']
            previous = pairs[-1]
            if (canonical(request['partial_invocation']) != canonical(first['partial_invocation'])
                    or request['request']['state_generation'] != first['request']['state_generation']
                    or request['request']['ordinal'] <= previous['request']['request']['ordinal']):
                raise ValueError('native partial boundaries leave their original invocation/order')
            if previous['completion'] is not None:
                before = previous['completion']['observation']['monotonic_ns']
                after = request['observation']['monotonic_ns']
                if before is not None and after is not None and after < before:
                    raise ValueError('native partial next boundary precedes its predecessor completion')
        pairs.append(pair)
    for pair in pairs:
        if pair['state'] != 'RECORDED':
            return _result(pair['state'], pairs)
        if pair['completion']['outcome'] != {'status': 'returned', 'response': {'type': 'value', 'value': True}}:
            return _result('UNCONFIRMED', pairs)
    wal, sql, clear = (pair['request'] for pair in pairs)
    before, updates = wal['request']['args'][2:]
    trade = updates['accounting_pending_partials'][-1]
    if canonical(sql['request']['kwargs']) != canonical(trade):
        raise ValueError('native partial SQL request is not the frozen WAL fragment')
    clear_updates = clear['request']['args'][2]
    if canonical(clear_updates['accounting_pending_partials']) != canonical(updates['accounting_pending_partials'][:-1]):
        raise ValueError('native partial clear does not remove exactly its booked fragment')
    leaves = [_leaves(connections, pair, budget) for pair in pairs]
    if any(rows is None for rows in leaves):
        return _result('DATA_LOSS', pairs)
    after = _state_row(leaves[0], wal, updates)
    cleared = None if after is None else _state_row(leaves[2], clear, clear_updates, previous=after)
    accounting = leaves[1]
    if (after is None or cleared is None or len(accounting) != 1
            or accounting[0]['record']['kind'] != 'accounting_insert_commit_ack'):
        return _result('UNCONFIRMED', pairs)
    first_state, last_state = leaves[0][0]['record'], leaves[2][0]['record']
    if (first_state['writer_id'] != last_state['writer_id']
            or first_state['facts']['revision'] >= last_state['facts']['revision']):
        raise ValueError('native partial clear lost its original state writer/revision')
    _accounting_match(accounting[0]['record'], trade, expected_scope)
    quantity_before = _number(before.get('amount'), nonnegative=True)
    quantity_after = _number(after.get('amount'), nonnegative=True)
    margin_before = _number(before.get('invested_usdt'), nonnegative=True)
    margin_after = _number(after.get('invested_usdt'), nonnegative=True)
    fragment_quantity = quantity_before - quantity_after
    fragment_margin = margin_before - margin_after
    if (quantity_before <= 0 or fragment_quantity <= 0 or fragment_margin <= 0
            or not _equal_number(fragment_margin, trade['invested_usdt'])
            or not _equal_number(fragment_margin, margin_before * fragment_quantity / quantity_before)):
        raise ValueError('native partial shrink does not conserve its original quantity/margin')
    bounds = [pair['linked_evidence_available_by_ms'] for pair in pairs]
    available = max(bounds) if all(value is not None for value in bounds) else None
    budget.check()
    result = _result('RECORDED', pairs, request=wal, completion=pairs[-1]['completion'],
        partial_trade=trade, wal_before=before, wal_after=after, clear_after=cleared,
        quantity_before=quantity_before, quantity_after=quantity_after,
        margin_before=margin_before, margin_after=margin_after,
        fragment_quantity=fragment_quantity, fragment_margin=fragment_margin)
    result.update(state_records=[first_state, last_state],
        accounting_records=[accounting[0]['record']], accounting_facts=[accounting[0]['record']['facts']],
        leaf_records=[row['record'] for family in leaves for row in family],
        available_by_ms=available, available_at_cutoff=available is not None and (cutoff_ms is None or available <= cutoff_ms))
    return result


def read_original_recovered_partial_effect(connection, wal_request_event_id, wal_completion_event_id=None, *,
        recovery_request_event_id, recovery_completion_event_id=None, expected_scope,
        expected_invocation_id, expected_recovery_invocation_id, cutoff_ms=None, _budget=None):
    """Join a durable original shrink to a later native recovery SQL/clear graph.

    No schema8 event is invented for the later caller. The separate V6 graph,
    its actual validated WAL operand, SQL receipt and durable clear remain the
    authority for that later effect's availability, never the old sell time.
    """
    from core.original_recovery_graph_reader import read_original_recovery_graph
    from trading.original_close_graph_contract import document_parts, document_plain_value
    from trading.original_native_profiles import validate_original_native_target
    from trading.loaded_code_identity import freeze_function
    from core.futures_bot_exits import FuturesExitsMixin
    from bot_utils.trade_state import validated_pending_partial_accounting_item
    connections = tuple(connection) if type(connection) in (list, tuple) else (connection,)
    budget = _Budget() if _budget is None else _budget
    wal_pair = read_private_port_pair(connections, wal_request_event_id, wal_completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, _budget=budget)
    if wal_pair is None or wal_pair['state'] != 'RECORDED':
        return _result('UNFINISHED', [] if wal_pair is None else [wal_pair])
    wal = wal_pair['request']
    if wal['kind'] != PARTIAL_EFFECT_KIND or wal['request']['service'] != _SERVICES[0]:
        raise ValueError('recovered partial requires its exact original schema8 WAL')
    validate_original_native_target(wal['target_loaded'], 'core.futures_bot_exits', '_persist_futures_partial_accounting_wal')
    if wal_pair['completion']['outcome'] != {'status': 'returned', 'response': {'type': 'value', 'value': True}}:
        return _result('UNCONFIRMED', [wal_pair])
    wal_leaves = _leaves(connections, wal_pair, budget)
    if wal_leaves is None:
        return _result('DATA_LOSS', [wal_pair])
    before, updates = wal['request']['args'][2:]
    after = _state_row(wal_leaves, wal, updates)
    if after is None:
        return _result('UNCONFIRMED', [wal_pair])
    trade, symbol = updates['accounting_pending_partials'][-1], wal['request']['args'][1]
    graph = read_original_recovery_graph(connections, recovery_request_event_id, recovery_completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_recovery_invocation_id,
        cutoff_ms=cutoff_ms, _budget=budget)
    if graph is None or graph['state'] != 'RECORDED':
        return _result('UNFINISHED', [wal_pair])
    root = graph['root']['request']
    validate_original_native_target(root['target_loaded'], 'trading.futrend_flow_helpers', 'handle_futrend_exit_recovery_gate')
    facts = root['close_invocation']['caller_facts']
    if (facts['symbol'] != wal['partial_invocation']['caller_facts']['symbol']
            or facts['row'].get('entry_id') != wal['request']['state_generation']
            or canonical(facts['row'].get('accounting_pending_partials')) != canonical(updates['accounting_pending_partials'])):
        return _result('UNCONFIRMED', [wal_pair])
    if (root['process_id'] == wal['process_id'] and
            root['observation']['monotonic_ns'] is not None and
            wal_pair['completion']['observation']['monotonic_ns'] is not None and
            root['observation']['monotonic_ns'] < wal_pair['completion']['observation']['monotonic_ns']):
        raise ValueError('recovery graph precedes its original durable partial WAL')

    def arguments(event, *, state=False):
        snapshot = event['document_before']
        nodes, args, kwargs, _ = document_parts(snapshot)
        tokens = nodes[args['document']]['items']
        if state:
            if (len(tokens) != 4 or type(tokens[0]) is not dict
                    or set(tokens[0]) != {'native_ref', 'kind', 'role'} or tokens[0]['kind'] != 'state'):
                raise ValueError('partial recovery state operands are not the original native call')
            receivers = {canonical(pair['request']['receiver']) for pair in graph['pairs']
                if pair['request']['request']['service'] == 'state.get' and pair['request'].get('receiver') is not None}
            if receivers != {canonical(tokens[0])}:
                raise ValueError('partial recovery clear changes another native state owner')
            values = [document_plain_value(snapshot, token) for token in tokens[1:]]
        else:
            values = document_plain_value(snapshot, args)
        return values, document_plain_value(snapshot, kwargs)

    def returned_true(pair):
        end = pair['completion']
        if end is None or end['outcome']['status'] != 'returned':
            return False
        snapshot = end['document_after']
        result = document_parts(snapshot, after=True)[3]
        return document_plain_value(snapshot, result) is True

    def current_target(event, function, *, bound=False):
        import importlib
        from types import FunctionType
        role = (('core.futures_bot_exits', 'FuturesExitsMixin._retry_pending_partial_accounting') if bound
                else ('bot_utils.trade_state', 'validated_pending_partial_accounting_item'))
        if (type(function) is not FunctionType or (function.__module__, function.__qualname__) != role
                or function.__globals__ is not vars(importlib.import_module(role[0]))):
            return False
        manifest = dict(event['target_loaded'])
        if manifest['binding_kind'] != ('bound_method' if bound else 'function'):
            return False
        manifest['binding_kind'] = 'function'
        target = freeze_function(function)
        return target.matches(function) and canonical(target.manifest) == canonical(manifest)

    retries = [pair for pair in graph['pairs']
        if pair['request']['request']['service'] == 'host._retry_pending_partial_accounting']
    if len(retries) != 1 or not current_target(retries[0]['request'],
            FuturesExitsMixin._retry_pending_partial_accounting, bound=True):
        return _result('UNCONFIRMED', [wal_pair])
    retry = retries[0]
    args, _ = arguments(retry['request'])
    if (len(args) != 2 or args[0] != symbol or type(args[1]) is not dict
            or args[1].get('entry_id') != trade['entry_id']
            or canonical(args[1].get('accounting_pending_partials')) != canonical(updates['accounting_pending_partials'])):
        raise ValueError('recovery retry does not consume the original partial WAL state')
    parents = {pair['request']['request']['sha256']: pair['request'].get('parent_request_sha256')
               for pair in graph['pairs']}
    def descendant(pair):
        parent = pair['request'].get('parent_request_sha256')
        visited = set()
        while parent is not None and parent not in visited:
            if parent == retry['request']['request']['sha256']:
                return True
            visited.add(parent)
            parent = parents.get(parent)
        return False
    sqls, clears, validations = [], [], []
    clear_guard = {'accounting_pending_partials': updates['accounting_pending_partials']}
    if after.get('buy_time'):
        clear_guard['buy_time'] = after['buy_time']
    for pair in graph['pairs']:
        event, service = pair['request'], pair['request']['request']['service']
        if not descendant(pair):
            continue
        if service == 'service.save_trade_db':
            args, kwargs = arguments(event)
            if not args and canonical(kwargs) == canonical(trade):
                sqls.append(pair)
        elif service == 'service.validated_pending_partial_accounting_item':
            args, kwargs = arguments(event)
            if canonical(args) == canonical([trade]) and canonical(kwargs) == canonical(dict(symbol=symbol, bot_name=expected_scope['bot'],
                    mode_is_sim=expected_scope['mode'] == 'SIM', is_futures=True)):
                validations.append(pair)
        elif service == 'service.update_many_if_current':
            args, kwargs = arguments(event, state=True)
            if (args[0] == symbol and type(args[1]) is dict
                    and set(args[1]) == {'accounting_pending_partials'}
                    and canonical(args[1]['accounting_pending_partials']) == canonical(updates['accounting_pending_partials'][:-1])
                    and (not kwargs or canonical(kwargs) == canonical({'expected_fields': clear_guard}))):
                clears.append((pair, args))
    if len(sqls) != 1 or len(clears) != 1 or len(validations) != 1:
        return _result('UNCONFIRMED', [wal_pair])
    sql, (clear, clear_args), validation = sqls[0], clears[0], validations[0]
    expected_row = clear_args[2]
    if (type(expected_row) is not dict or expected_row.get('entry_id') != trade['entry_id']
            or not _equal_number(expected_row.get('amount'), after['amount'])
            or not _equal_number(expected_row.get('invested_usdt'), after['invested_usdt'])
            or any(canonical(expected_row.get(key)) != canonical(after.get(key)) for key in
                ('buy', 'buy_time', 'entry_contract_size', 'leverage', 'position_type', 'original_amount'))):
        raise ValueError('recovered partial clear uses another filled entry/quantity/margin preimage')
    if not validation['request']['request']['ordinal'] < sql['request']['request']['ordinal'] < clear['request']['request']['ordinal']:
        raise ValueError('recovered partial validation/SQL/clear order differs')
    if not current_target(validation['request'], validated_pending_partial_accounting_item):
        return _result('UNCONFIRMED', [wal_pair])
    validated_end = validation['completion']
    if validated_end is None or validated_end['outcome']['status'] != 'returned':
        return _result('UNCONFIRMED', [wal_pair])
    validated_result = document_parts(validated_end['document_after'], after=True)[3]
    if canonical(document_plain_value(validated_end['document_after'], validated_result)) != canonical(trade):
        raise ValueError('native validated recovery trade differs from the original WAL')
    for pair, role in ((sql, ('core.database', 'save_trade_db')), (clear, ('bot_utils.trade_state', 'update_many_if_current'))):
        validate_original_native_target(pair['request']['target_loaded'], *role)
    if not returned_true(sql) or not returned_true(clear):
        return _result('UNCONFIRMED', [wal_pair])
    sql_leaves, clear_leaves = (_leaves(connections, pair, budget) for pair in (sql, clear))
    if sql_leaves is None or clear_leaves is None:
        return _result('DATA_LOSS', [wal_pair])
    if len(sql_leaves) != 1 or sql_leaves[0]['record']['kind'] not in ('accounting_insert_commit_ack', 'accounting_existing_trade_read_ack'):
        return _result('UNCONFIRMED', [wal_pair])
    cleared = _state_row(clear_leaves, wal, clear_args[1], previous=after)
    if cleared is None:
        return _result('UNCONFIRMED', [wal_pair])
    first_state, last_state = wal_leaves[0]['record'], clear_leaves[0]['record']
    if first_state['writer_id'] != last_state['writer_id'] or first_state['facts']['revision'] >= last_state['facts']['revision']:
        return _result('UNCONFIRMED', [wal_pair])
    _accounting_match(sql_leaves[0]['record'], trade, expected_scope)
    quantity_before, quantity_after = (_number(row.get('amount'), nonnegative=True) for row in (before, after))
    margin_before, margin_after = (_number(row.get('invested_usdt'), nonnegative=True) for row in (before, after))
    fragment_quantity, fragment_margin = quantity_before - quantity_after, margin_before - margin_after
    if (quantity_before <= 0 or fragment_quantity <= 0 or fragment_margin <= 0
            or not _equal_number(fragment_margin, trade['invested_usdt'])
            or not _equal_number(fragment_margin, margin_before * fragment_quantity / quantity_before)):
        raise ValueError('recovered partial does not conserve original quantity and margin')
    bounds = (wal_pair['linked_evidence_available_by_ms'], graph['linked_evidence_available_by_ms'])
    available = max(bounds) if all(value is not None for value in bounds) else None
    result = _result('RECORDED', [wal_pair, sql, clear], request=wal, completion=clear['completion'],
        partial_trade=trade, wal_before=before, wal_after=after, clear_after=cleared,
        quantity_before=quantity_before, quantity_after=quantity_after, margin_before=margin_before,
        margin_after=margin_after, fragment_quantity=fragment_quantity, fragment_margin=fragment_margin,
        recovery_graph=graph)
    result.update(state_records=[first_state, last_state], accounting_records=[sql_leaves[0]['record']],
        accounting_facts=[sql_leaves[0]['record']['facts']],
        leaf_records=[row['record'] for row in wal_leaves + sql_leaves + clear_leaves],
        available_by_ms=available, available_at_cutoff=available is not None and (cutoff_ms is None or available <= cutoff_ms))
    return result
