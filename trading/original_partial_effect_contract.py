"""Closed native partial accounting observations, without namespace authority.

The existing partial caller still executes its own financial formulas and
mutations. These operands link its real shrink, accounting and pending-clear
effects; neither a boolean return nor a list supplied by a caller grants ACKs.
"""
from __future__ import annotations

import re
import math


PARTIAL_EFFECT_SCHEMA = 8
PARTIAL_EFFECT_KIND = 'original_partial_effect_port_event_v1'
PARTIAL_EFFECT_PORTS = frozenset({
    'service.persist_partial_accounting_wal',
    'service.save_partial_trade',
    'state.clear_partial_accounting',
})
PARTIAL_EFFECT_TARGETS = {
    'service.persist_partial_accounting_wal':
        ('core.futures_bot_exits', '_persist_futures_partial_accounting_wal'),
    'service.save_partial_trade': ('core.database', 'save_trade_db'),
    'state.clear_partial_accounting': ('bot_utils.trade_state', 'update_many_if_current'),
}
_BASE = re.compile(r'[A-Z0-9]{1,24}\Z')
_TRADE_FIELDS = frozenset('''bot_name mode_is_sim symbol buy_price sell_price
    buy_time sell_time profit_pct profit_usdt invested_usdt reason rsi_15m rsi_1h
    rsi_4h change_pct btc_trend fear_greed is_futures position_type leverage
    liquidation_price funding_paid funding_evidence is_partial fees_usdt
    exchange_order_id entry_quality_score entry_quality_label entry_quality_reasons
    entry_id'''.split())
_WAL_FIELDS = frozenset('''partial_sold break_even partial_tp_blocked_min_notional
    partial_tp_blocked_min_notional_until amount invested_usdt fees_paid
    partial_profit_realized funding_booked_on_partials funding_booked_on_partials_known
    funding_partial_close_time partial_exit_client_order_id partial_exit_requested_amount
    partial_exit_position_side partial_exit_mode partial_exit_observed_filled
    partial_exit_created_at accounting_pending_partials'''.split())


def _freeze(value):
    from trading.original_service_port_contract import _freeze as freeze
    return freeze(value)


def _generation(row):
    from trading.original_service_port_contract import _generation as generation
    return generation((row,))


def _trade(value):
    if (type(value) is not dict or set(value) != _TRADE_FIELDS
            or value['bot_name'] != 'FUTREND' or type(value['mode_is_sim']) is not bool
            or value['is_partial'] is not True or value['is_futures'] is not True
            or value['position_type'] != 'LONG'
            or type(value['symbol']) is not str or not _BASE.fullmatch(value['symbol'])):
        raise ValueError('invalid native partial trade operands')
    return _generation(value)



def _coverage_wal(row, updates, symbol, partial_trade):
    from trading.futrend_original_order_coverage import (
        FIELD, validate_order_coverage, assert_order_coverage_transition)
    value=validate_order_coverage(updates[FIELD],row=row,symbol=symbol)
    if value['scope']['bot']!='FUTREND' or value['scope']['mode']!='LIVE' or value['scope']['venue']!='mexc':
        raise ValueError('partial WAL coverage leaves native FUTREND MEXC LIVE scope')
    before=row.get(FIELD)
    if before is not None:
        checked=validate_order_coverage(before,row=row,symbol=symbol)
        assert_order_coverage_transition(row,{**row,FIELD:value})
        if len(value['orders'])!=len(checked['orders'])+1 or value['orders'][:-1]!=checked['orders']:
            raise ValueError('partial WAL coverage is not one new order')
    elif len(value['orders'])!=1:
        raise ValueError('partial WAL cannot backfill prior reservations')
    item=value['orders'][-1]; cid=row.get('partial_exit_client_order_id')
    if (type(cid) is not str or not cid or item['client_id']!=cid
            or item['consumer_id']!='original-partial:'+cid
            or partial_trade.get('exchange_order_id')!=item['order_id']):
        raise ValueError('partial WAL coverage differs from original order intent')
    before_amount=row.get('amount');after_amount=updates.get('amount')
    if (type(before_amount) not in (int,float) or type(after_amount) not in (int,float)
            or not math.isfinite(before_amount) or not math.isfinite(after_amount)
            or after_amount<0 or before_amount<=after_amount
            or not math.isclose(before_amount-after_amount,item['quantity'],rel_tol=1e-9,abs_tol=1e-12)):
        raise ValueError('partial WAL coverage differs from original shrink')
    return value

def validate_partial_effect_operands(service, args, kwargs):
    """Validate already frozen wire values; never resolve or invoke objects."""
    if service not in PARTIAL_EFFECT_PORTS:
        raise ValueError('unsupported native partial effect')
    if type(args) is not list or type(kwargs) is not dict:
        raise ValueError('native partial effect requires frozen operands')
    _freeze({'args': args, 'kwargs': kwargs})
    if service == 'service.save_partial_trade':
        if args:
            raise ValueError('native partial accounting has keyword operands only')
        return _trade(kwargs)
    if (len(args) != 4 or kwargs or type(args[0]) is not dict
            or args[0] != {'reference': 'state'} or type(args[1]) is not str
            or not _BASE.fullmatch(args[1])):
        raise ValueError('native partial mutation lost its state owner or symbol')
    if service == 'service.persist_partial_accounting_wal':
        row, updates = args[2:]
        coverage_key = 'futrend_original_order_coverage_v1'
        if (type(row) is not dict or type(updates) is not dict
                or set(updates) - {coverage_key} not in (_WAL_FIELDS, _WAL_FIELDS | {'funding_paid'})
                or type(updates['accounting_pending_partials']) is not list
                or not updates['accounting_pending_partials']):
            raise ValueError('native partial shrink WAL has another operand shape')
        generation = _generation(row)
        partial_trade = updates['accounting_pending_partials'][-1]
        if _trade(partial_trade) != generation or partial_trade['symbol'] != args[1]:
            raise ValueError('native partial WAL does not bind its own trade generation')
        if coverage_key in updates:
            _coverage_wal(row, updates, args[1], partial_trade)
    else:
        updates, row = args[2:]
        if (type(row) is not dict or type(updates) is not dict
                or set(updates) != {'accounting_pending_partials'}
                or type(updates['accounting_pending_partials']) is not list):
            raise ValueError('native partial pending clear has another operand shape')
        generation = _generation(row)
    return generation


def encode_partial_effect_operands(owner, service, args, kwargs):
    if type(args) not in (tuple, list) or type(kwargs) is not dict:
        raise ValueError('invalid native partial effect call')
    values = list(args)
    if service != 'service.save_partial_trade':
        if len(values) != 4 or values[0] is not owner.state:
            raise ValueError('native partial effect cannot borrow a state writer')
        values[0] = {'reference': 'state'}
    packet = _freeze({'args': values, 'kwargs': kwargs})
    generation = validate_partial_effect_operands(service, packet['args'], packet['kwargs'])
    if (owner.BOT_NAME != 'FUTREND' or type(owner.simulation) is not bool
            or (service == 'service.save_partial_trade'
                and packet['kwargs']['mode_is_sim'] is not owner.simulation)
            or (service == 'service.persist_partial_accounting_wal'
                and packet['args'][3]['accounting_pending_partials'][-1]['mode_is_sim']
                is not owner.simulation)):
        raise ValueError('native partial effect leaves its actual bot or mode')
    if service == 'service.persist_partial_accounting_wal':
        coverage=packet['args'][3].get('futrend_original_order_coverage_v1')
        if coverage is not None:
            from trading.futures_reduce_fill_ledger import runtime_scope
            if coverage['scope'] != runtime_scope(owner):
                raise ValueError('partial WAL coverage leaves its actual owner scope')
    return packet['args'], packet['kwargs'], generation


def validate_partial_effect_target(service, manifest):
    module, name = PARTIAL_EFFECT_TARGETS[service]
    if (type(manifest) is not dict or manifest.get('binding_kind') != 'function'
            or manifest.get('callable_role') != {'module': module, 'qualname': name}):
        raise ValueError('native partial effect target is not its declared production function')


def validate_partial_effect_function(service, function):
    """Admit the already loaded defining function, without executing a getter.

    Module/qualname strings alone can be assigned to an unrelated function.
    The defining module dictionary and its actual function binding must agree.
    """
    import sys
    from types import FunctionType, ModuleType
    module_name, name = PARTIAL_EFFECT_TARGETS[service]
    module = sys.modules.get(module_name)
    if (type(module) is not ModuleType or type(function) is not FunctionType
            or module.__dict__.get(name) is not function
            or function.__globals__ is not module.__dict__
            or function.__module__ != module_name or function.__qualname__ != name):
        raise ValueError('native partial effect lost its exact defining function')


def validate_partial_effect_invocation(invocation, event):
    from trading.original_persistence_receipts import digest
    from trading.original_runtime_capture import _caller_symbols, _facts, _operand_symbols
    fields = {'invocation_id', 'parent_invocation_id', 'parent_invocation_sha256',
        'caller_kind', 'caller_facts', 'caller_loaded_sha256', 'scope', 'symbols',
        'capture_process_id', 'binding_kind', 'roster_mode'}
    if (type(invocation) is not dict or set(invocation) != fields
            or invocation['binding_kind'] != 'native_persistence_invocation_v2'
            or invocation['roster_mode'] != 'actual_operands'
            or invocation['caller_kind'] != 'private_partial_tp'
            or invocation['invocation_id'] != event['invocation_id']
            or invocation['capture_process_id'] != event['process_id']
            or invocation['scope'] != event['scope']
            or digest(invocation) != event['invocation_sha256']
            or invocation['scope']['bot'] != 'FUTREND'
            or invocation['scope']['market_type'] != 'swap'):
        raise ValueError('native partial effect lost its original invocation')
    symbols = _operand_symbols(invocation['symbols'])
    if symbols != _caller_symbols('private_partial_tp', invocation['caller_facts']):
        raise ValueError('native partial effect has another operand roster')
    _facts('private_partial_tp', invocation['caller_facts'], symbols)
    request = event['request']
    generation = validate_partial_effect_operands(request['service'], request['args'], request['kwargs'])
    if (generation != request['state_generation']
            or generation != _generation(invocation['caller_facts']['row'])):
        raise ValueError('native partial effect leaves its root generation')
    mode = invocation['scope']['mode'] == 'SIM'
    if request['service'] == 'service.save_partial_trade':
        trade = request['kwargs']
    elif request['service'] == 'service.persist_partial_accounting_wal':
        trade = request['args'][3]['accounting_pending_partials'][-1]
    else:
        trade = None
    if trade is not None and (trade['mode_is_sim'] is not mode
            or trade['symbol'] + '/USDT:USDT' != invocation['caller_facts']['symbol']):
        raise ValueError('native partial trade leaves its original mode or symbol')
    if request['service']=='service.persist_partial_accounting_wal':
        coverage=request['args'][3].get('futrend_original_order_coverage_v1')
        if coverage is not None and any(coverage['scope'][key]!=invocation['scope'][key] for key in ('bot','mode','venue')):
            raise ValueError('partial WAL coverage leaves its invocation scope')
    validate_partial_effect_target(request['service'], event['target_loaded'])
