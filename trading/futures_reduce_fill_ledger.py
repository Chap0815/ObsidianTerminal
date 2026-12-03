"""Bounded durable consumption DATA for original futures history selectors.

IDs and contract allocations prevent an original history row being booked twice.
They do not qualify its transport, native fill, fee, funding, cash or authority.
"""
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import math


FIELD = 'futures_reduce_fill_ledger_v1'


def _raw(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
        allow_nan=False).encode('utf8')


def _text(value, limit=256):
    if (type(value) is not str or not value or value != value.strip() or len(value) > limit
            or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError('bounded canonical ledger text required')
    return value


def _number(value, *, positive=False):
    if type(value) not in (int, float) or not math.isfinite(value) or positive and value <= 0:
        raise ValueError('finite original ledger quantity required')
    return value


def _shape(value, keys):
    if type(value) is not dict or set(value) != set(keys):
        raise ValueError('closed original reduce-fill ledger required')


def validate_ledger(value, *, row=None, symbol=None, scope=None):
    _shape(value, ('schema', 'entry_id', 'symbol', 'position_type', 'buy_time',
        'scope', 'unit', 'original_contracts', 'fills'))
    if type(value['schema']) is not int or value['schema'] != 1 or value['unit'] != 'contracts':
        raise ValueError('original reduce-fill ledger schema/unit differs')
    _text(value['entry_id'], 64); _text(value['symbol'], 64)
    if not value['symbol'].endswith('/USDT:USDT') or value['position_type'] not in ('LONG', 'SHORT'):
        raise ValueError('exact futures ledger symbol/side required')
    opened = datetime.strptime(value['buy_time'], '%Y-%m-%d %H:%M:%S')
    if opened.strftime('%Y-%m-%d %H:%M:%S') != value['buy_time']:
        raise ValueError('canonical ledger generation time required')
    boundary = int(opened.replace(tzinfo=timezone.utc).timestamp()*1000)+1000
    _shape(value['scope'], ('bot', 'mode', 'venue', 'account_scope'))
    subject = value['scope']
    if subject['bot'] not in ('CROSS', 'FUTURES', 'FUTREND') or subject['mode'] not in ('LIVE', 'SIM'):
        raise ValueError('futures ledger bot/mode differs')
    _text(subject['venue'], 32)
    if subject['mode'] == 'LIVE':
        account = subject['account_scope']
        if type(account) is not str or len(account) != 64 or any(c not in '0123456789abcdef' for c in account):
            raise ValueError('ledger account scope fingerprint required')
    elif subject['account_scope'] is not None:
        raise ValueError('SIM ledger cannot claim a private account scope')
    original = _number(value['original_contracts'], positive=True)
    if symbol is not None:
        expected = symbol if '/' in symbol else symbol+'/USDT:USDT'
        if value['symbol'] != expected:
            raise ValueError('reduce-fill ledger symbol changed')
    if scope is not None and _raw(subject) != _raw(scope):
        raise ValueError('reduce-fill ledger account scope changed')
    if row is not None:
        for ledger_key, row_key in (('entry_id', 'entry_id'), ('position_type', 'position_type'), ('buy_time', 'buy_time')):
            if value[ledger_key] != row.get(row_key):
                raise ValueError('reduce-fill ledger generation changed')
        if row.get('original_amount') is not None and original != row['original_amount']:
            raise ValueError('reduce-fill ledger original contracts changed')
    fills = value['fills']
    if type(fills) is not list or len(fills) > 128:
        raise ValueError('bounded selected fill ledger required')
    ids, total = set(), 0.
    for fill in fills:
        _shape(fill, ('id', 'snapshot_sha256', 'contracts', 'price', 'timestamp_ms', 'fee_usdt', 'fee_known', 'allocations'))
        identity = _text(fill['id'])
        if identity in ids:
            raise ValueError('duplicate selected fill ID')
        ids.add(identity)
        digest = fill['snapshot_sha256']
        if type(digest) is not str or len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
            raise ValueError('original selected row fingerprint required')
        contracts = _number(fill['contracts'], positive=True); _number(fill['price'], positive=True)
        _number(fill['fee_usdt'])
        if (type(fill['fee_known']) is not bool or type(fill['timestamp_ms']) is not int
                or not boundary <= fill['timestamp_ms'] < 2**63):
            raise ValueError('original fill time/fee knownness differs')
        allocations = fill['allocations']
        if type(allocations) is not list or not 1 <= len(allocations) <= 256:
            raise ValueError('bounded selected fill allocations required')
        consumers, allocated = set(), 0.
        for allocation in allocations:
            _shape(allocation, ('consumer_id', 'contracts'))
            consumer = _text(allocation['consumer_id'], 512)
            if consumer in consumers:
                raise ValueError('duplicate fill allocation consumer')
            consumers.add(consumer)
            allocated += _number(allocation['contracts'], positive=True)
        if not math.isfinite(allocated) or allocated > contracts:
            raise ValueError('selected fill overallocated')
        total += allocated
    if not math.isfinite(total) or total > original or len(_raw(value)) > 32*1024:
        raise ValueError('reduce-fill ledger exceeds generation/byte budget')
    return deepcopy(value)


def runtime_scope(bot):
    mode = getattr(bot, 'simulation', None)
    venue = getattr(bot.ex, 'id', None)
    if type(mode) is not bool:
        raise ValueError('explicit ledger mode required')
    _text(venue, 32)
    account = None
    if not mode:
        key = getattr(bot.ex, 'apiKey', None)
        _text(key, 4096)
        account = hashlib.sha256((venue+'\0'+key).encode('utf8')).hexdigest()
    return dict(bot=bot.BOT_NAME, mode='SIM' if mode else 'LIVE', venue=venue, account_scope=account)


def original_ledger(bot, symbol, row):
    scope = runtime_scope(bot)
    if any(row.get(key) is not None and row.get(key) is not False
            for key in ('claim_registry_pending', 'claim_conflict')):
        raise ValueError('current consumption/claim coordination is unavailable')
    if row.get('accounting_pending_partials') or row.get('unpriced_external_partials'):
        raise ValueError('earlier partial accounting/unknown slices must be resolved first')
    if FIELD in row:
        return validate_ledger(row[FIELD], row=row, symbol=symbol, scope=scope)
    original = row.get('original_amount')
    if original is None:
        original = row.get('amount')
    if (row.get('partial_sold') is True or row.get('accounting_pending_partials')
            or row.get('unpriced_external_partials') or original != row.get('amount')):
        raise ValueError('legacy partial consumption is unknown')
    ledger = dict(schema=1, entry_id=row.get('entry_id'), symbol=symbol,
        position_type=row.get('position_type'), buy_time=row.get('buy_time'), scope=scope,
        unit='contracts', original_contracts=original, fills=[])
    return validate_ledger(ledger, row=row, symbol=symbol, scope=scope)


def has_allocation(bot, symbol, row, consumer_id):
    ledger = validate_ledger(row.get(FIELD), row=row, symbol=symbol, scope=runtime_scope(bot))
    _text(consumer_id, 512)
    return any(allocation['consumer_id'] == consumer_id
        for fill in ledger['fills'] for allocation in fill['allocations'])


def available_contracts(ledger, trade, *, identity, contracts, price, timestamp_ms, fee_usdt, fee_known):
    _text(identity)
    info = trade.get('info')
    if ledger['scope']['venue'] == 'mexc' and type(info) is dict and 'positionMode' in info:
        # The pinned MEXC parser generates a timestamp/side/amount ID when its
        # raw private deal ID is absent. That fallback is not a private fill ID.
        raw_id = info.get('id')
        native_id = str(raw_id) if type(raw_id) is int and raw_id > 0 else raw_id
        if _text(native_id) != identity:
            raise ValueError('MEXC private deal ID missing or inconsistent')
    timestamp = _number(timestamp_ms, positive=True)
    if timestamp != int(timestamp):
        raise ValueError('integral private fill millisecond required')
    current = dict(id=identity, snapshot_sha256=hashlib.sha256(_raw(trade)).hexdigest(),
        contracts=contracts, price=price, timestamp_ms=int(timestamp), fee_usdt=fee_usdt,
        fee_known=fee_known, allocations=[])
    existing = next((fill for fill in ledger['fills'] if fill['id'] == identity), None)
    if existing is None:
        return contracts, current
    for key in current:
        if key != 'allocations' and _raw(current[key]) != _raw(existing[key]):
            raise ValueError('previously consumed private fill changed')
    return contracts-sum(a['contracts'] for a in existing['allocations']), deepcopy(existing)


def allocate_selected(ledger, selected, *, consumer_id):
    _text(consumer_id, 512)
    result = deepcopy(ledger)
    for source, contracts in selected:
        fill = next((row for row in result['fills'] if row['id'] == source['id']), None)
        if fill is None:
            fill = deepcopy(source); result['fills'].append(fill)
        if any(a['consumer_id'] == consumer_id for a in fill['allocations']):
            raise ValueError('selected consumer already reserved this private fill')
        fill['allocations'].append(dict(consumer_id=consumer_id, contracts=contracts))
    return validate_ledger(result)


def assert_ledger_transition(before, after):
    """Existing consumption may grow, never disappear or be reallocated."""
    if type(before) is not dict or FIELD not in before:
        return
    if type(after) is not dict or FIELD not in after or before.get('entry_id') != after.get('entry_id'):
        raise ValueError('active generation cannot discard its fill consumption')
    previous, current = validate_ledger(before[FIELD]), validate_ledger(after[FIELD])
    if _raw({k: v for k, v in previous.items() if k != 'fills'}) != _raw({k: v for k, v in current.items() if k != 'fills'}):
        raise ValueError('active consumption generation/scope changed')
    for old in previous['fills']:
        new = next((fill for fill in current['fills'] if fill['id'] == old['id']), None)
        if new is None or _raw({k: v for k, v in old.items() if k != 'allocations'}) != _raw({k: v for k, v in new.items() if k != 'allocations'}):
            raise ValueError('previously consumed fill disappeared or changed')
        for allocation in old['allocations']:
            if not any(_raw(allocation) == _raw(candidate) for candidate in new['allocations']):
                raise ValueError('previous fill allocation disappeared or changed')
