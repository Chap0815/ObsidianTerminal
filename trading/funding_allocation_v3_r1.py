"""Pure allocation DATA. No SQL, clock, SDK, source, ACK or label authority.

One payment is allocated over every feasible native event ordering and every
homogeneous charged/uncharged quantity split. Native IDs never break time ties.
Only supplied exposure-time evidence constrains @charge; settle_time_ms is a
cash date, not an exposure snapshot. Each returned event-order family contains
the full coupled prefix-flow constraints, not independently combinable bounds.
"""
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import re

MAX_DEALS = 500
MAX_CONSUMERS = 128
MAX_BYTES = 8 * 1024 * 1024
MAX_FRONTIER = 2048
CHARGE = '@charge'
OPEN = '@open'
AUTHORITY_FIELDS = ('account_truth_verified', 'source_authority_verified',
    'original_first_ack_verified', 'receipt_ack_verified', 'pit_availability_verified',
    'native_exposure_verified', 'venue_trade_fee_verified', 'finance_qualified',
    'training_label_eligible', 'promotion_eligible', 'serving_eligible')


def authority_flags():
    return {key: False for key in AUTHORITY_FIELDS}


def shape(value, fields):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError('closed allocation DATA fields required')


def token(value):
    if (type(value) is not str or not 1 <= len(value) <= 256
            or value.strip() != value or any(ord(c) < 33 or ord(c) > 126 for c in value)):
        raise ValueError('bounded original identity text required')
    return value


def native_id(value):
    if type(value) is not str or re.fullmatch('[1-9][0-9]{0,18}', value) is None or int(value) >= 2**63:
        raise ValueError('exact positive native ID text required')
    return value


def refs(value):
    if (type(value) is not list or not 1 <= len(value) <= 16
            or any(type(x) is not str or re.fullmatch('[0-9a-f]{64}', x) is None for x in value)
            or len(set(value)) != len(value)):
        raise ValueError('explicit bounded source references required')


def decimal_fraction(value, *, nonnegative=False, positive=False):
    if (type(value) is not str or len(value) > 256
            or re.fullmatch(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?', value) is None):
        raise ValueError('canonical exact decimal text required')
    number = Decimal(value)
    canonical = format(number, 'f')
    if '.' in canonical:
        canonical = canonical.rstrip('0').rstrip('.')
    if not number:
        canonical = '0'
    if (value != canonical or abs(number.adjusted()) > 100
            or nonnegative and number < 0 or positive and number <= 0):
        raise ValueError('decimal quantity/value violates its declared bounds')
    result = Fraction(number)
    pack(result)
    return result


def rational(value):
    shape(value, ('num', 'den'))
    n, d = value['num'], value['den']
    if (type(n) is not str or type(d) is not str or max(len(n), len(d)) > 1024
            or re.fullmatch(r'(?:0|-?[1-9][0-9]*)', n) is None
            or re.fullmatch('[1-9][0-9]*', d) is None):
        raise ValueError('canonical bounded rational text required')
    result = Fraction(int(n), int(d))
    pack(result)
    if str(result.numerator) != n or str(result.denominator) != d:
        raise ValueError('rational must be reduced with positive denominator')
    return result


def pack(value):
    if value.numerator.bit_length() > 4096 or value.denominator.bit_length() > 4096:
        raise ValueError('rational representation budget exceeded')
    numerator, denominator = str(value.numerator), str(value.denominator)
    if max(len(numerator), len(denominator)) > 1024:
        raise ValueError('canonical rational text budget exceeded')
    return dict(num=numerator, den=denominator)


def _integer(value, lower=0, upper=2**63-1):
    if type(value) is not int or not lower <= value <= upper:
        raise ValueError('bounded exact integer required')
    return value


def _interval(value):
    if type(value) is not list or len(value) != 2:
        raise ValueError('native time interval must contain two milliseconds')
    low, high = (_integer(x, 1) for x in value)
    if low > high:
        raise ValueError('reversed native time interval')
    return low, high


def _value_bounds(value, *, positive=False, nonnegative=False):
    if type(value) is not list or len(value) != 2:
        raise ValueError('two source-supported bounds required')
    lo, hi = (decimal_fraction(x, positive=positive, nonnegative=nonnegative) for x in value)
    if lo > hi:
        raise ValueError('reversed source-supported bounds')
    return lo, hi


def _validate(data):
    shape(data, ('schema', 'scope', 'identity', 'payment', 'deals', 'consumers',
                 'constraints', 'allocation_basis', 'booked_prefix', 'budget'))
    if type(data['schema']) is not int or data['schema'] != 3:
        raise ValueError('explicit allocation contract 3 required')
    scope = data['scope']
    shape(scope, ('bot', 'mode', 'venue', 'account_scope'))
    if (scope['bot'], scope['mode'], scope['venue']) != ('FUTREND', 'LIVE', 'mexc'):
        raise ValueError('original FUTREND LIVE MEXC scope required')
    refs([scope['account_scope']])
    identity = data['identity']
    shape(identity, ('entry_id', 'position_id', 'symbol', 'entry_order_id',
        'entry_client_order_id', 'entry_quantity', 'remaining_quantity',
        'contract_size', 'quantity_step', 'source_refs'))
    token(identity['entry_id']); native_id(identity['position_id']); token(identity['symbol'])
    if not identity['symbol'].endswith('/USDT:USDT'):
        raise ValueError('explicit linear USDT symbol required')
    native_id(identity['entry_order_id']); token(identity['entry_client_order_id']); refs(identity['source_refs'])
    original = decimal_fraction(identity['entry_quantity'], positive=True)
    remaining = decimal_fraction(identity['remaining_quantity'], nonnegative=True)
    contract = decimal_fraction(identity['contract_size'], positive=True)
    step = None if identity['quantity_step'] is None else decimal_fraction(identity['quantity_step'], positive=True)
    payment = data['payment']
    shape(payment, ('event_id', 'position_id', 'symbol', 'signed_cost', 'settle_time_ms', 'source_refs'))
    native_id(payment['event_id']); _integer(payment['settle_time_ms'], 1); refs(payment['source_refs'])
    if payment['position_id'] != identity['position_id'] or payment['symbol'] != identity['symbol']:
        raise ValueError('native payment leaves original PID/symbol')
    cost = decimal_fraction(payment['signed_cost'])
    if type(data['deals']) is not list or not 1 <= len(data['deals']) <= MAX_DEALS:
        raise ValueError('bounded complete native deal inventory required')
    deals, ownership = {}, True
    for row in data['deals']:
        shape(row, ('deal_id', 'order_id', 'client_order_id', 'entry_id', 'position_id',
                    'symbol', 'side', 'quantity', 'time_basis', 'time_ms', 'source_refs'))
        did = native_id(row['deal_id']); native_id(row['order_id']); token(row['client_order_id']); refs(row['source_refs'])
        if did in deals or row['side'] not in ('entry', 'close') or row['time_basis'] != 'native_deal_time':
            raise ValueError('duplicate deal or nonnative execution basis')
        if row['position_id'] != identity['position_id'] or row['symbol'] != identity['symbol']:
            raise ValueError('native deal leaves original PID/symbol')
        if row['entry_id'] is not None:
            token(row['entry_id'])
        ownership &= row['entry_id'] == identity['entry_id']
        if row['side'] == 'entry':
            ownership &= (row['order_id'] == identity['entry_order_id']
                          and row['client_order_id'] == identity['entry_client_order_id'])
        q = decimal_fraction(row['quantity'], positive=True)
        if step is not None and (q / step).denominator != 1:
            raise ValueError('native quantity is outside the supplied native grid')
        deals[did] = (row, q, _interval(row['time_ms']))
    if type(data['consumers']) is not list or len(data['consumers']) > MAX_CONSUMERS:
        raise ValueError('bounded actual physical consumer inventory required')
    consumers, deal_owner = {}, {}
    for row in data['consumers']:
        shape(row, ('consumer_id', 'entry_id', 'order_id', 'client_order_id', 'quantity', 'deal_ids', 'source_refs'))
        cid = token(row['consumer_id']); native_id(row['order_id']); token(row['client_order_id']); refs(row['source_refs'])
        if cid == OPEN or cid in consumers or row['entry_id'] != identity['entry_id']:
            raise ValueError('physical consumer generation/identity differs')
        if type(row['deal_ids']) is not list or not row['deal_ids'] or len(row['deal_ids']) > MAX_DEALS:
            raise ValueError('actual consumer deal membership required')
        quantity = decimal_fraction(row['quantity'], positive=True)
        actual = Fraction(0)
        for did in row['deal_ids']:
            if did not in deals or did in deal_owner:
                raise ValueError('consumer repeats or invents native deal membership')
            deal, q, _ = deals[did]
            if (deal['side'] != 'close' or deal['order_id'] != row['order_id']
                    or deal['client_order_id'] != row['client_order_id']):
                raise ValueError('consumer/native order-CID-side join differs')
            deal_owner[did] = cid; actual += q
        if actual != quantity:
            raise ValueError('consumer/native quantities differ exactly')
        consumers[cid] = row
    if set(deal_owner) != {did for did, (row, _, _) in deals.items() if row['side'] == 'close'}:
        raise ValueError('physical consumers do not cover every native closing deal')
    total_entry = sum((q for row, q, _ in deals.values() if row['side'] == 'entry'), Fraction(0))
    total_close = sum((q for row, q, _ in deals.values() if row['side'] == 'close'), Fraction(0))
    if ownership and (total_entry != original or total_close + remaining != original):
        raise ValueError('complete original native quantities do not conserve')
    basis = data['allocation_basis']
    if basis is not None:
        shape(basis, ('weight', 'homogeneous_linear', 'source_refs'))
        if basis['weight'] != 'charged_contracts' or basis['homogeneous_linear'] is not True:
            raise ValueError('no unnamed lot or allocation rule is supported')
        refs(basis['source_refs'])
    rules = data['constraints']
    shape(rules, ('precedence', 'charge_time', 'charged_quantities', 'valuation'))
    if type(rules['precedence']) is not list or len(rules['precedence']) > 2048:
        raise ValueError('bounded native precedence evidence required')
    for edge in rules['precedence']:
        shape(edge, ('before', 'after', 'source_refs')); refs(edge['source_refs'])
        if (edge['before'] == edge['after'] or edge['before'] not in {*deals, CHARGE}
                or edge['after'] not in {*deals, CHARGE}):
            raise ValueError('precedence must reference actual native events or exposure sampling')
    charge_time = None
    if rules['charge_time'] is not None:
        item = rules['charge_time']; shape(item, ('time_basis', 'time_ms', 'source_refs')); refs(item['source_refs'])
        if item['time_basis'] not in ('native_exposure_time', 'source_supported_exposure_bounds'):
            raise ValueError('nominal settlement time is not a charged exposure window')
        charge_time = _interval(item['time_ms'])
    quantity_filter = None
    if rules['charged_quantities'] is not None:
        item = rules['charged_quantities']; shape(item, ('values', 'source_refs')); refs(item['source_refs'])
        if type(item['values']) is not list or not 1 <= len(item['values']) <= 64:
            raise ValueError('bounded native charged-quantity candidates required')
        quantity_filter = {decimal_fraction(x, nonnegative=True) for x in item['values']}
        if len(quantity_filter) != len(item['values']):
            raise ValueError('duplicate charged-quantity candidate')
    valuation = None
    if rules['valuation'] is not None:
        item = rules['valuation']
        shape(item, ('position_value_bounds', 'fair_price_bounds', 'rate_bounds', 'cost_equation_error_bounds', 'source_refs'))
        refs(item['source_refs'])
        v = _value_bounds(item['position_value_bounds'], nonnegative=True)
        price = _value_bounds(item['fair_price_bounds'], positive=True)
        rate = None if item['rate_bounds'] is None else _value_bounds(item['rate_bounds'])
        error = None if item['cost_equation_error_bounds'] is None else _value_bounds(item['cost_equation_error_bounds'])
        valuation = (v, price, rate, error)
    budget = data['budget']; shape(budget, ('max_states', 'max_paths', 'max_vectors'))
    for key, cap in (('max_states', 100000), ('max_paths', 10000), ('max_vectors', 1024)):
        _integer(budget[key], 1, cap)
    if type(data['booked_prefix']) is not list or len(data['booked_prefix']) > MAX_CONSUMERS:
        raise ValueError('bounded original booking prefix required')
    seen = set()
    for row in data['booked_prefix']:
        shape(row, ('consumer_id', 'event_id', 'allocation_schema', 'exact_cost', 'source_refs')); refs(row['source_refs'])
        if row['consumer_id'] not in consumers or row['consumer_id'] in seen or row['event_id'] != payment['event_id']:
            raise ValueError('original booked event/consumer membership differs')
        _integer(row['allocation_schema'], 1, 3)
        if row['exact_cost'] is not None:
            rational(row['exact_cost'])
        seen.add(row['consumer_id'])
    raw = json.dumps(data, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf8')
    if len(raw) > MAX_BYTES:
        raise ValueError('allocation input byte budget exceeded')
    return deals, consumers, deal_owner, cost, remaining, contract, charge_time, quantity_filter, valuation, ownership, hashlib.sha256(raw).hexdigest()


def _charged_allowed(q, cost, contract, quantities, valuation):
    if (q == 0 and cost != 0) or quantities is not None and q not in quantities:
        return False
    if valuation is None:
        return True
    (vl, vu), (pl, pu), rate, error = valuation
    lo, hi = max(vl, q * contract * pl), min(vu, q * contract * pu)
    if lo > hi:
        return False
    if rate is not None and error is not None:
        products = [v * r for v in (lo, hi) for r in rate]
        if not min(products) + error[0] <= cost <= max(products) + error[1]:
            return False
    return True


def _flow_extreme(order, deals, owners, sampled, consumer, maximize, spend):
    """Optimize ONE consumer over all homogeneous quantity splits.

    Preserve charged units for a target to maximize it, or spend them on other
    consumers to minimize it. Forced consumption is exactly close-minus-available
    uncharged quantity. This is a bound calculation, not an adopted lot policy.
    """
    charged, uncharged, allocated = sampled, Fraction(0), Fraction(0)
    for name in order[order.index(CHARGE) + 1:]:
        spend()
        row, q, _ = deals[name]
        if row['side'] == 'entry':
            uncharged += q
            continue
        low, high = max(Fraction(0), q - uncharged), min(q, charged)
        want_charged = (owners[name] == consumer) == maximize
        if consumer == OPEN:
            want_charged = not maximize
        taken = high if want_charged else low
        charged -= taken
        uncharged -= q - taken
        if owners[name] == consumer:
            allocated += taken
    return charged if consumer == OPEN else allocated


def _family(order, deals, owners, sampled):
    """Complete coupled membership model for one feasible native event order.

    For every listed prefix: lower <= sum(x for prefix variables) <= upper;
    each x is within [0, its actual close quantity], and follows a native grid
    only when the input supplies that grid. OPEN = sampled - sum(all x).
    """
    variables, prefixes = [], []
    close_sum = entry_sum = Fraction(0)
    for name in order[order.index(CHARGE) + 1:]:
        row, q, _ = deals[name]
        if row['side'] == 'entry':
            entry_sum += q
        else:
            variables.append(dict(deal_id=name, consumer_id=owners[name], upper=pack(q)))
            close_sum += q
            prefixes.append(dict(variable_count=len(variables),
                lower=pack(max(Fraction(0), close_sum - entry_sum)), upper=pack(sampled)))
    return dict(event_order=list(order), charged_total=pack(sampled), variables=variables,
                prefix_sum_bounds=prefixes, open_equation='charged_total-sum(variables)',
                consumer_equation='sum(variables with matching consumer_id)')


class _BudgetExhausted(Exception):
    pass


def resolve_allocation_v3(data):
    """Return conditional DATA, never a permission, accounting write or label."""
    _validate(data)
    # Closed JSON snapshot prevents later caller mutation of returned references.
    data = json.loads(json.dumps(data, sort_keys=True, separators=(',', ':'), allow_nan=False))
    (deals, consumers, owners, cost, remaining, contract, charge_time,
     quantity_filter, valuation, ownership, fingerprint) = _validate(data)
    names = sorted(consumers)
    components_order = names + [OPEN]
    basis = ownership and data['allocation_basis'] is not None
    nodes = sorted(deals) + [CHARGE]  # canonical traversal only; ALL ties branch.
    count = len(nodes); full = (1 << count) - 1
    indexes = {name: i for i, name in enumerate(nodes)}
    intervals = [deals[name][2] if name != CHARGE else charge_time for name in nodes]
    prerequisites = [0] * count
    for i in range(count):
        for j in range(count):
            if intervals[i] is not None and intervals[j] is not None and intervals[i][1] < intervals[j][0]:
                prerequisites[j] |= 1 << i
    for edge in data['constraints']['precedence']:
        prerequisites[indexes[edge['after']]] |= 1 << indexes[edge['before']]
    budget = data['budget']
    operations = paths = 0
    families = []
    quantity_bounds = [None] * len(components_order)
    cost_bounds = [None] * len(components_order)
    sampled_quantities = set()

    def spend():
        nonlocal operations
        operations += 1
        if operations > budget['max_states']:
            raise _BudgetExhausted

    # mask, actual native balance, sampled quantity, last feasible native time,
    # actual ordering. There is deliberately no inferred @charge timestamp.
    frontier = [(0, Fraction(0), None, None, ())]
    exhausted = False
    try:
        while frontier:
            spend()
            mask, balance, sampled, last, order = frontier.pop()
            if mask == full:
                if balance != remaining or sampled is None:
                    continue
                paths += 1
                if paths > budget['max_paths'] or len(families) >= budget['max_vectors']:
                    raise _BudgetExhausted
                families.append(_family(order, deals, owners, sampled))
                sampled_quantities.add(sampled)
                for i, consumer in enumerate(components_order):
                    lo = _flow_extreme(order, deals, owners, sampled, consumer, False, spend)
                    hi = _flow_extreme(order, deals, owners, sampled, consumer, True, spend)
                    old = quantity_bounds[i]
                    quantity_bounds[i] = (lo, hi) if old is None else (min(old[0], lo), max(old[1], hi))
                    if basis:
                        values = (Fraction(0), Fraction(0)) if sampled == 0 else (cost * lo / sampled, cost * hi / sampled)
                        low, high = min(values), max(values)
                        old = cost_bounds[i]
                        cost_bounds[i] = (low, high) if old is None else (min(old[0], low), max(old[1], high))
                continue
            for i, name in enumerate(nodes):
                spend()
                bit = 1 << i
                if mask & bit or prerequisites[i] & ~mask:
                    continue
                interval = intervals[i]
                next_time = last
                if interval is not None:
                    next_time = interval[0] if last is None else max(last, interval[0])
                    if next_time > interval[1]:
                        continue
                next_balance, next_sample = balance, sampled
                if name == CHARGE:
                    if not _charged_allowed(balance, cost, contract, quantity_filter, valuation):
                        continue
                    next_sample = balance
                else:
                    row, q, _ = deals[name]
                    if row['side'] == 'entry':
                        next_balance += q
                    elif balance >= q:
                        next_balance -= q
                    else:
                        continue
                if len(frontier) >= min(budget['max_states'], MAX_FRONTIER):
                    raise _BudgetExhausted
                frontier.append((mask | bit, next_balance, next_sample, next_time, order + (name,)))
    except _BudgetExhausted:
        exhausted = True
    if exhausted:
        # A visited subset cannot prove uniqueness or exact extrema.
        families = []
        quantity_bounds = [None] * len(components_order)
        cost_bounds = [None] * len(components_order)
        sampled_quantities.clear()
    components = []
    unresolved_members = []
    resolved_total = Fraction(0)
    for i, name in enumerate(components_order):
        qb, cb = quantity_bounds[i], cost_bounds[i]
        amount = cb[0] if cb is not None and cb[0] == cb[1] else None
        if amount is None:
            unresolved_members.append(name)
        else:
            resolved_total += amount
        components.append(dict(consumer_id=name, kind='open' if name == OPEN else 'trade',
            exact_cost=None if amount is None else pack(amount),
            cost_bounds=None if cb is None else dict(lower=pack(cb[0]), upper=pack(cb[1])),
            charged_quantity=None if qb is None or qb[0] != qb[1] else pack(qb[0]),
            quantity_bounds=None if qb is None else dict(lower=pack(qb[0]), upper=pack(qb[1]))))
    conflicts = []
    for old in data['booked_prefix']:
        component = components[components_order.index(old['consumer_id'])]
        if (old['exact_cost'] is None or component['exact_cost'] is None
                or rational(old['exact_cost']) != rational(component['exact_cost'])):
            conflicts.append(dict(consumer_id=old['consumer_id'], allocation_schema=old['allocation_schema'],
                                 original_exact_cost=old['exact_cost'], computed_exact_cost=component['exact_cost']))
    status = ('budget_exhausted' if exhausted else 'evidence_inconsistent' if not families
              else 'policy_missing' if not basis else 'legacy_conflict' if conflicts
              else 'ambiguous' if unresolved_members else 'computed_unique')
    unique_exposure = (len(sampled_quantities) == 1
                       and all(q is not None and q[0] == q[1] for q in quantity_bounds))
    result = dict(schema=3, kind='funding_allocation_resolution_v3', input_sha256=fingerprint,
        status=status, scope=dict(data['scope']), entry_id=data['identity']['entry_id'],
        native_cash=dict(event_id=data['payment']['event_id'], position_id=data['payment']['position_id'],
            symbol=data['payment']['symbol'], exact_signed_cost=pack(cost),
            settle_time_ms=data['payment']['settle_time_ms'], source_refs=list(data['payment']['source_refs']),
            status='input_complete'),
        exposure_status='unavailable' if not families else 'unique' if unique_exposure else 'ambiguous',
        exposure_semantics='consumer charged-quantity vector, not native per-lot identification',
        allocation_status='policy_missing' if not basis else 'unavailable' if not families else 'partial' if unresolved_members else 'computed_unique',
        components=components,
        unresolved=dict(exact_cost=pack(cost - resolved_total), members=unresolved_members,
                        constraint='sum(member_costs)=exact_cost; individual bounds are coupled'),
        admissible_families=sorted(families, key=lambda x: x['event_order']),
        quantity_step=data['identity']['quantity_step'],
        coupling_semantics='union of event-order prefix-flow systems, never independent bound choices',
        legacy_conflicts=conflicts, booked_prefix_unchanged=True,
        budget=dict(operations=operations, completed_event_orders=paths, exhaustive=not exhausted),
        unused_constraints=['rate_bounds_without_cost_equation_error_bounds'] if valuation is not None and valuation[2] is not None and valuation[3] is None else [],
        authority_flags=authority_flags())
    if len(json.dumps(result, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf8')) > MAX_BYTES:
        # No unbounded result or uniqueness claim escapes a representation cap.
        result.update(status='budget_exhausted', exposure_status='unavailable',
                      allocation_status='unavailable', admissible_families=[])
        result['budget']['exhaustive'] = False
        result['legacy_conflicts'] = []
        for item in result['components']:
            item.update(exact_cost=None, cost_bounds=None, charged_quantity=None, quantity_bounds=None)
        result['unresolved'] = dict(exact_cost=pack(cost), members=components_order,
                                   constraint='sum(member_costs)=exact_cost; bounds not computed')
    return result
