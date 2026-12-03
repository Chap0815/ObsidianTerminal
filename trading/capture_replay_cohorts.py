"""Bounded independent model accounts after an unknown held capture path.

These are counterfactual research cohorts, not recovered exchange positions,
cash or runtime state. Only the native simulator decides where a held path
becomes unknown. Unheld market gaps never create an extra reset here.
"""
from __future__ import annotations

from bisect import bisect_left
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import inspect
import json
import math
import time

METHOD = 'counterfactual_independent_flat_start_v1'
_GAP = 'segment_warmup_censor_v1'
_HELD = frozenset(('held_mark_window_unobserved', 'held_funding_window_unobserved'))
_FLAGS = {'research_only': True, 'promotion_eligible': False,
    'actual_start_state_verified': False, 'continuous_runtime_pnl_verified': False,
    'source_authority_verified': False, 'account_truth_verified': False}


def _dt(value):
    if type(value) is str:
        try:
            value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError as error:
            raise ValueError('invalid cohort timestamp') from error
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError('cohort timestamps must be timezone aware')
    return value.astimezone(timezone.utc)


def _safe(value, depth=0, _budget=None, _active=None):
    if _budget is None:
        _budget, _active = [500000, 32 * 1024 * 1024], set()
    _budget[0] -= 1
    _budget[1] -= 32
    if depth > 96 or _budget[0] < 0 or _budget[1] < 0:
        raise ValueError('cohort evidence exceeds its depth limit')
    if isinstance(value, datetime):
        return _dt(value).isoformat()
    kind = type(value)
    if kind is str:
        if len(value) > min(1024 * 1024, _budget[1]):
            raise ValueError('cohort evidence string exceeds its byte budget')
        _budget[1] -= len(value.encode('utf-8'))
        if _budget[1] < 0:
            raise ValueError('cohort evidence exceeds its byte budget')
        return value
    if kind is int and value.bit_length() > 16384:
        raise ValueError('cohort evidence integer exceeds its budget')
    if value is None or kind in (int, bool):
        return value
    if kind is float and math.isfinite(value):
        return value
    if kind in (list, tuple, dict):
        if id(value) in _active or len(value) * (2 if kind is dict else 1) > _budget[0]:
            raise ValueError('cohort evidence contains cycles or exceeds its node budget')
        _active.add(id(value))
        try:
            if kind is dict:
                if any(type(key) is not str for key in value):
                    raise ValueError('cohort evidence mapping keys must be plain strings')
                return {_safe(key, depth + 1, _budget, _active):
                        _safe(item, depth + 1, _budget, _active) for key, item in value.items()}
            return [_safe(item, depth + 1, _budget, _active) for item in value]
        finally:
            _active.remove(id(value))
    raise ValueError('cohort evidence must be finite plain JSON or aware timestamps')


def _canonical(value):
    return json.dumps(_safe(value), sort_keys=True, ensure_ascii=True,
                      separators=(',', ':'), allow_nan=False).encode('ascii')


def _sha(value):
    return hashlib.sha256(_canonical(value)).hexdigest()


def _number(value):
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError('cohort cashflows must be finite native numbers')
    return value


def _equal(actual, expected):
    if not math.isclose(_number(actual), _number(expected), rel_tol=1e-10, abs_tol=1e-9):
        raise ValueError('cohort accounting is inconsistent')


def _sources():
    from tools import backtester
    from trading.loaded_code_identity import freeze_function
    native = freeze_function(backtester.simulate_fast)
    if native.manifest['callable_role'] != {'module': 'tools.backtester', 'qualname': 'simulate_fast'}:
        raise ValueError('cohorts require the canonical loaded simulator')
    helpers = {name: freeze_function(globals()[name]).sha256 for name in (
        '_dt', '_safe', '_canonical', '_sha', '_number', '_equal', '_sources',
        '_funding_binding', '_setup', '_work', '_campaigns', '_boundary', '_aggregate', '_cohort', '_finalize', '_validate',
        'run_independent_cohorts', 'validate_cohort_report', 'next_cohort_work')}
    helpers.update({name: freeze_function(getattr(backtester, name)).sha256 for name in (
        '_closed_position_summaries', '_compute_stats')})
    return native, {'simulate_fast': native.sha256, 'helpers': helpers,
                    'global_dependencies_verified': False}


def _funding_binding(timeline):
    if timeline is None:
        return None
    from trading.historical_futures_evidence import HistoricalFundingTimeline, FundingPeriod
    if type(timeline) is not HistoricalFundingTimeline:
        raise ValueError('cohorts require the exact native historical funding timeline')
    values = {name: inspect.getattr_static(timeline, name) for name in (
        '_periods', '_observations', '_announcements', '_settled_history')}
    periods = values['_periods']
    if (type(periods) is not dict or type(values['_observations']) is not dict
            or type(values['_announcements']) is not dict or type(values['_settled_history']) is not bool):
        raise ValueError('invalid native historical funding state')
    rows = {}
    for symbol, entries in periods.items():
        if type(symbol) is not str or type(entries) is not tuple:
            raise ValueError('invalid native funding period roster')
        rows[symbol] = []
        for entry in entries:
            if type(entry) is not FundingPeriod:
                raise ValueError('invalid native funding period type')
            rows[symbol].append({name: inspect.getattr_static(entry, name) for name in (
                'symbol', 'settlement_time', 'rate', 'observed_time', 'event_id',
                'mark_price', 'collection_cycle_hours')})
    return _sha({**values, '_periods': rows})


def _setup(indexed, all_times, params, dataset_fingerprint, task_binding):
    if (type(dataset_fingerprint) is not str or len(dataset_fingerprint) != 64
            or any(char not in '0123456789abcdef' for char in dataset_fingerprint)
            or type(params) is not dict or type(task_binding) is not dict
            or params.get('capture_replay') is not True
            or params.get('capture_gap_policy') != _GAP):
        raise ValueError('cohorts require bound original capture replay inputs')
    if type(indexed) is not dict or type(all_times) not in (list, tuple):
        raise ValueError('invalid cohort input roster or time grid')
    times = [_dt(item) for item in all_times]
    if any(right <= left for left, right in zip(times, times[1:])):
        raise ValueError('cohort times must increase strictly without duplicates')
    for when in times[1:]:
        delta = when - times[0]
        microseconds = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
        if microseconds % 150000000:
            raise ValueError('cohort times must preserve the native 150-second scan grid')
    roster = sorted(indexed)
    if any(type(symbol) is not str or not symbol for symbol in roster):
        raise ValueError('invalid cohort symbol roster')
    lookup = {when: index for index, when in enumerate(times)}
    selected, positions = {}, {}
    fingerprint = hashlib.sha256()
    for symbol in roster:
        if type(indexed[symbol]) is not dict:
            raise ValueError('cohort symbol ticks must be a mapping')
        rows = {}
        for raw, tick in indexed[symbol].items():
            when = _dt(raw)
            if when in lookup:
                if when in rows or type(tick) is not dict:
                    raise ValueError('invalid or duplicate cohort tick')
                _safe(tick)
                rows[when] = deepcopy(tick)
        selected[symbol] = dict(sorted(rows.items()))
        positions[symbol] = [lookup[when] for when in selected[symbol]]
        for when, tick in selected[symbol].items():
            fingerprint.update(_canonical([symbol, when, tick]))
            fingerprint.update(b'\n')
    native, sources = _sources()
    context = {'method': METHOD, 'dataset_fingerprint': dataset_fingerprint,
        'task_binding': _safe(task_binding),
        'params': _safe({key: value for key, value in params.items()
                         if key != 'historical_funding_timeline'}),
        'funding_timeline_sha256': _funding_binding(params.get('historical_funding_timeline')),
        'times_sha256': _sha(times), 'timestamps': len(times), 'symbols': roster,
        'indexed_sha256': fingerprint.hexdigest(), 'sources': sources}
    return times, selected, positions, context, native


def _work(times, positions, start):
    return (len(times) - start) * (1 + len(positions)) + sum(
        len(indices) - bisect_left(indices, start) for indices in positions.values())


def _boundary(result, times, start):
    if type(result) is not dict or result.get('invalid_reason') is not None:
        raise ValueError('native cohort result is invalid')
    evidence = result.get('capture_censoring')
    if type(evidence) is not dict or evidence.get('gap_policy') != _GAP:
        raise ValueError('native cohort censor evidence is missing')
    if (evidence.get('promotion_eligible') is not False
            or evidence.get('continuous_runtime_pnl_verified') is not False
            or evidence.get('performance_scope') != 'complete_campaigns_before_first_unknown_portfolio_path'):
        raise ValueError('native censor evidence cannot grant continuous portfolio authority')
    reason = evidence.get('reason')
    if evidence.get('dependent_portfolio_execution_halted') is not (reason is not None):
        raise ValueError('native censor halt state differs from its reason')
    if reason is None:
        if evidence.get('continuous_execution_complete') is not True or evidence.get('censored_positions'):
            raise ValueError('native cohort completion conflicts with unresolved positions')
        return len(times) - 1, None
    if reason not in _HELD | {'terminal_campaign_unresolved'}:
        raise ValueError('unknown native cohort censor reason')
    if evidence.get('continuous_execution_complete') is not False:
        raise ValueError('native cohort censor cannot claim complete execution')
    if not evidence.get('censored_positions'):
        raise ValueError('native held-path censor needs an unresolved position')
    when = _dt(evidence.get('censored_at'))
    at = bisect_left(times, when)
    if at >= len(times) or times[at] != when or at < start:
        raise ValueError('native cohort censor is outside its supplied suffix')
    if reason == 'terminal_campaign_unresolved':
        if at != len(times) - 1:
            raise ValueError('native terminal censor is not terminal')
        return at, None
    if at <= start:
        raise ValueError('native cohort censor makes no strict time progress')
    return at - 1, at


def _campaigns(result, times, start, end, cohort_id, result_id, symbols):
    from tools.backtester import _closed_position_summaries, _compute_stats
    fills, positions = result.get('closed_trades'), result.get('closed_positions')
    if type(fills) is not list or type(positions) is not list:
        raise ValueError('native cohort campaign evidence is missing')
    native_fills, groups = [], {}
    allowed = set(times[start:end + 1])
    for row in fills:
        if type(row) is not dict:
            raise ValueError('invalid cohort fill')
        identity = row.get('position_id')
        if (type(identity) is not int or identity <= 0 or row.get('symbol') not in symbols
                or type(row.get('is_partial')) is not bool):
            raise ValueError('invalid cohort campaign identity')
        entry, exit_ = _dt(row.get('entry_time')), _dt(row.get('exit_time'))
        if entry not in allowed or exit_ not in allowed or exit_ < entry:
            raise ValueError('cohort fill crosses its processed time boundary')
        for key in ('gross', 'fees', 'funding', 'cost', 'net', 'notional'):
            _number(row.get(key))
        if row['fees'] < 0 or row['notional'] <= 0:
            raise ValueError('invalid cohort fees or notional')
        _equal(row['cost'], row['fees'] + row['funding'])
        _equal(row['net'], row['gross'] - row['cost'])
        copy = {**row, 'entry_time': entry, 'exit_time': exit_}
        native_fills.append(copy)
        groups.setdefault(identity, []).append(copy)
    summaries = _closed_position_summaries(native_fills)
    if summaries is None or _canonical(summaries) != _canonical(positions):
        raise ValueError('cohort complete campaigns differ from their native fill groups')
    reconstructed = _compute_stats(native_fills,
        math.fsum(row['cost'] for row in native_fills),
        math.fsum(row['gross'] for row in native_fills))
    if any(_canonical(result.get(key)) != _canonical(value) for key, value in reconstructed.items()):
        raise ValueError('cohort native financial statistics differ from their complete fills')
    if fills:
        for field, column in (('gross', 'gross'), ('costs', 'cost'), ('net', 'net'),
                              ('total_fees', 'fees'), ('total_funding', 'funding')):
            _equal(result.get(field), math.fsum(row[column] for row in fills))
    samples = []
    for position in summaries:
        rows = groups[position['position_id']]
        samples.append({**_safe(position), 'cohort_id': cohort_id,
            'campaign_id': _sha([result_id, position['position_id']]),
            'gross': math.fsum(row['gross'] for row in rows),
            'fees': math.fsum(row['fees'] for row in rows),
            'funding': math.fsum(row['funding'] for row in rows),
            'complete_campaign': True, **_FLAGS})
    censored = result['capture_censoring'].get('censored_positions')
    if type(censored) is not list:
        raise ValueError('native unresolved campaign evidence is missing')
    seen = set(groups)
    unresolved = {}
    for position in censored:
        if type(position) is not dict:
            raise ValueError('invalid unresolved cohort campaign')
        identity = position.get('position_id')
        if (type(identity) is not int or identity <= 0 or identity in seen
                or position.get('symbol') not in symbols or position.get('net_label_eligible') is not False):
            raise ValueError('unresolved cohort campaign has an invalid complete label')
        seen.add(identity)
        unresolved[identity] = position
        if _number(position.get('remaining_margin')) <= 0:
            raise ValueError('invalid unresolved campaign margin')
        entry = _dt(position.get('entry_time'))
        allowed_entry = set(times[start:end + 2] if result['capture_censoring']['reason'] in _HELD
                            else times[start:end + 1])
        if entry not in allowed_entry:
            raise ValueError('unresolved cohort entry leaves its original censor window')
    fragments = result['capture_censoring'].get('descriptive_booked_fragments')
    if type(fragments) is not list:
        raise ValueError('native descriptive partial evidence is missing')
    fragment_keys = set()
    for fragment in fragments:
        if type(fragment) is not dict or fragment.get('position_id') not in unresolved:
            raise ValueError('descriptive fragment has no unresolved native campaign')
        position = unresolved[fragment['position_id']]
        if (fragment.get('is_partial') is not True or fragment.get('liquidated') is not False
                or fragment.get('symbol') != position['symbol']
                or _dt(fragment.get('entry_time')) != _dt(position['entry_time'])
                or _dt(fragment.get('exit_time')) not in allowed):
            raise ValueError('descriptive fragment cannot become a complete campaign')
        identity = (fragment['position_id'], _dt(fragment['exit_time']))
        if identity in fragment_keys:
            raise ValueError('descriptive fragment repeats a booked cashflow')
        fragment_keys.add(identity)
        for key in ('gross', 'fees', 'funding', 'cost', 'net', 'notional'):
            _number(fragment.get(key))
        if fragment['fees'] < 0 or fragment['notional'] <= 0:
            raise ValueError('invalid descriptive fragment cost evidence')
        _equal(fragment['cost'], fragment['fees'] + fragment['funding'])
        _equal(fragment['net'], fragment['gross'] - fragment['cost'])
    return samples


def _aggregate(cohorts):
    samples = [sample for cohort in cohorts for sample in cohort['campaign_samples']]
    identities = [sample['campaign_id'] for sample in samples]
    if len(identities) != len(set(identities)):
        raise ValueError('cohort aggregation repeats a complete campaign')
    totals = {key: math.fsum(sample[key] for sample in samples)
              for key in ('gross', 'fees', 'funding', 'net')}
    for value in totals.values():
        _number(value)
    return {'scope': 'descriptive_complete_campaign_cashflows_across_independent_model_accounts',
        'complete_campaigns': len(samples), **totals,
        'wins': sum(sample['net'] > 0 for sample in samples),
        'losses': sum(sample['net'] < 0 for sample in samples),
        'unresolved_campaigns': sum(len(cohort['result']['capture_censoring']['censored_positions'])
                                    for cohort in cohorts),
        'continuous_account_metrics_defined': False, **_FLAGS}


def _cohort(result, times, start, context):
    end, next_ = _boundary(result, times, start)
    identity = _sha({'method': METHOD, 'dataset_fingerprint': context['dataset_fingerprint'],
        'symbols': context['symbols'], 'first': times[start], 'last': times[end]})
    result_id = _sha([_sha(context), identity])
    samples = _campaigns(result, times, start, end, identity, result_id, context['symbols'])
    return {'cohort_id': identity, 'result_id': result_id,
        'start_kind': 'counterfactual_independent_flat_start',
        'start_index': start, 'last_processed_index': end, 'next_unprocessed_index': next_,
        'first_time': times[start], 'last_processed_time': times[end],
        'scope_symbols': context['symbols'], 'result': result,
        'campaign_samples': samples, **_FLAGS}


def _finalize(report):
    report['aggregate'] = _aggregate(report['cohorts'])
    report['report_sha256'] = _sha({key: value for key, value in report.items() if key != 'report_sha256'})
    return report


def _validate(report, times, positions, context):
    if (type(report) is not dict or report.get('method') != METHOD
            or _canonical(report.get('context_binding')) != _canonical(context)
            or report.get('context_sha256') != _sha(context)
            or any(report.get(key) is not value for key, value in _FLAGS.items())
            or report.get('report_sha256') != _sha({key: value for key, value in report.items()
                                                  if key != 'report_sha256'})):
        raise ValueError('cohort report context, source or immutable ledger differs')
    cohorts = report.get('cohorts')
    if type(cohorts) is not list or len(cohorts) > len(times):
        raise ValueError('invalid cohort ledger length')
    next_, work = (0 if times else None), 0
    for cohort in cohorts:
        if next_ is None or cohort.get('start_index') != next_:
            raise ValueError('cohort ledger overlaps or skips unprocessed times')
        expected = _cohort(cohort['result'], times, next_, context)
        if _canonical(expected) != _canonical(cohort):
            raise ValueError('cohort labels or window metadata differ from native evidence')
        work += _work(times, positions, next_)
        next_ = cohort['next_unprocessed_index']
    if _canonical(report.get('reference_result')) != _canonical(cohorts[0]['result'] if cohorts else None):
        raise ValueError('cohort reference result differs from its first native model account')
    if _canonical(report.get('aggregate')) != _canonical(_aggregate(cohorts)):
        raise ValueError('cohort aggregate differs from its complete campaign ledger')
    if report.get('complete') is not (next_ is None):
        raise ValueError('cohort report falsely claims complete execution')
    cursor = report.get('continuation_cursor')
    expected_cursor = None if next_ is None else {
        'next_index': next_, 'next_time': times[next_], 'context_sha256': _sha(context),
        'completed_cohort_ledger_sha256': _sha(cohorts)}
    if _canonical(cursor) != _canonical(expected_cursor):
        raise ValueError('cohort continuation cursor differs from its exact native boundary')
    if (type(report.get('remaining_timestamps')) is not int
            or report['remaining_timestamps'] != (0 if next_ is None else len(times) - next_)):
        raise ValueError('cohort remaining time accounting differs')
    if ((next_ is None and report.get('stop_reason') is not None)
            or (next_ is not None and report.get('stop_reason') not in (
                'input_work_budget', 'run_budget', 'deadline_budget'))):
        raise ValueError('cohort budget stop cannot claim complete execution')
    usage = report.get('budget_usage')
    if (type(usage) is not dict or any(type(usage.get(key)) is not int or usage[key] < 0
            for key in ('cumulative_input_work', 'cumulative_runs', 'batch_input_work', 'batch_runs'))
            or usage.get('cumulative_input_work') != work
            or usage.get('cumulative_runs') != len(cohorts)):
        raise ValueError('cohort cumulative work accounting differs')
    batch = usage.get('batch_runs')
    limits = usage.get('limits')
    if (type(batch) is not int or not 0 <= batch <= len(cohorts) or type(limits) is not dict
            or set(limits) != {'max_input_work', 'max_runs', 'max_seconds'}
            or any(type(limits[key]) is not int or limits[key] < 0 for key in ('max_input_work', 'max_runs'))
            or type(limits['max_seconds']) not in (int, float)
            or not math.isfinite(limits['max_seconds']) or not 0 < limits['max_seconds'] <= 3600
            or batch > limits['max_runs']
            or usage.get('deadline_is_cooperative_between_native_calls') is not True
            or type(usage.get('deadline_overrun')) is not bool):
        raise ValueError('invalid cohort batch budget evidence')
    batch_work = sum(_work(times, positions, row['start_index']) for row in cohorts[len(cohorts) - batch:]) if batch else 0
    if usage.get('batch_input_work') != batch_work or batch_work > limits['max_input_work']:
        raise ValueError('cohort batch work exceeds its explicit budget')
    return deepcopy(report)


def validate_cohort_report(report, indexed, all_times, params, *, dataset_fingerprint, task_binding):
    """Check fresh/ISO consistency without resimulation or origin authentication.

    Checksums bind the supplied ledger; they are not signatures or proof that
    an arbitrary supplied report was originally produced by native execution.
    """
    times, _selected, positions, context, _native = _setup(
        indexed, all_times, params, dataset_fingerprint, task_binding)
    return _validate(report, times, positions, context)


def next_cohort_work(report, indexed, all_times, params, *, dataset_fingerprint, task_binding):
    """Reserve the whole next native suffix before scheduling any simulation."""
    times, _selected, positions, context, _native = _setup(
        indexed, all_times, params, dataset_fingerprint, task_binding)
    checked = _validate(report, times, positions, context)
    if checked['complete']:
        return 0
    return _work(times, positions, checked['continuation_cursor']['next_index'])


def run_independent_cohorts(indexed, all_times, params, *, dataset_fingerprint,
                            task_binding, budget=None, continuation=None,
                            deadline_monotonic=None):
    """Run the native portfolio once per dependent unknown-path suffix.

    A deadline is cooperative between native calls, never a thread kill. A
    completed call is retained even if it overruns; remaining work stays pending.
    Batch budgets renew only on an explicit continuation call with its full
    context-validated previous report. No symbols or times are silently dropped.
    """
    began = time.monotonic()
    if (deadline_monotonic is not None and (type(deadline_monotonic) not in (int, float)
            or not math.isfinite(deadline_monotonic))):
        raise ValueError('invalid transient cohort monotonic deadline')
    times, selected, positions, context, native = _setup(
        indexed, all_times, params, dataset_fingerprint, task_binding)
    symbol_times = {symbol: list(rows) for symbol, rows in selected.items()}
    native_params = deepcopy({key: value for key, value in params.items()
                              if key != 'historical_funding_timeline'})
    if 'historical_funding_timeline' in params:
        native_params['historical_funding_timeline'] = params['historical_funding_timeline']
    first_work = _work(times, positions, 0)
    limits = {'max_input_work': max(first_work, 16000000), 'max_runs': 64, 'max_seconds': 60.0}
    if budget is not None:
        if type(budget) is not dict or set(budget) - set(limits):
            raise ValueError('invalid cohort batch budget fields')
        limits.update(budget)
    for key in ('max_input_work', 'max_runs'):
        if type(limits[key]) is not int or limits[key] < 0:
            raise ValueError('invalid deterministic cohort work budget')
    if (type(limits['max_seconds']) not in (int, float)
            or not math.isfinite(limits['max_seconds']) or not 0 < limits['max_seconds'] <= 3600):
        raise ValueError('invalid cohort cooperative deadline')
    deadline = began + limits['max_seconds']
    if deadline_monotonic is not None:
        deadline = min(deadline, deadline_monotonic)
    if continuation is None:
        report = {'method': METHOD, 'context_binding': context, 'context_sha256': _sha(context),
            'reference_result': None, 'cohorts': [], **_FLAGS,
            'selection_bias': 'restart boundaries depend on strategy-held unknown paths; not a live restart rule',
            'warmup': 'unchanged causal precomputed indicators; no filled gaps or borrowed future history'}
        next_, lifetime_work = (0 if times else None), 0
    else:
        report = _validate(continuation, times, positions, context)
        next_ = None if report['complete'] else report['continuation_cursor']['next_index']
        lifetime_work = report['budget_usage']['cumulative_input_work']
    used, runs, stop = 0, 0, None
    while next_ is not None:
        needed = _work(times, positions, next_)
        if runs >= limits['max_runs']:
            stop = 'run_budget'
            break
        if needed > limits['max_input_work'] - used:
            stop = 'input_work_budget'
            break
        if time.monotonic() >= deadline:
            stop = 'deadline_budget'
            break
        start = next_
        suffix_times = times[start:]
        suffix = {symbol: {when: selected[symbol][when] for when in symbol_times[symbol][
                    bisect_left(positions[symbol], start):]} for symbol in selected}
        if time.monotonic() >= deadline:
            stop = 'deadline_budget'
            break
        used += needed
        lifetime_work += needed
        runs += 1
        result = native.function(suffix, suffix_times, 'FUTURES', False, native_params)
        from tools.backtester import simulate_fast
        if not native.matches(simulate_fast):
            raise ValueError('native cohort simulator changed during execution')
        if _funding_binding(native_params.get('historical_funding_timeline')) != context['funding_timeline_sha256']:
            raise ValueError('native funding evidence changed during cohort execution')
        cohort = _cohort(result, times, start, context)
        report['cohorts'].append(cohort)
        if report['reference_result'] is None:
            report['reference_result'] = result
        next_ = cohort['next_unprocessed_index']
    report['complete'] = next_ is None
    report['continuation_cursor'] = None if next_ is None else {
        'next_index': next_, 'next_time': times[next_], 'context_sha256': _sha(context),
        'completed_cohort_ledger_sha256': _sha(report['cohorts'])}
    report['stop_reason'] = stop
    report['remaining_timestamps'] = 0 if next_ is None else len(times) - next_
    report['budget_usage'] = {'limits': limits, 'batch_input_work': used, 'batch_runs': runs,
        'cumulative_input_work': lifetime_work, 'cumulative_runs': len(report['cohorts']),
        'deadline_is_cooperative_between_native_calls': True,
        'deadline_overrun': time.monotonic() > deadline}
    return _finalize(report)
