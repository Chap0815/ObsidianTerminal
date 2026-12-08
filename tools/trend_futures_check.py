"""Antwortet zwei Fragen zum Futures-Trend-Entry:
  1) Wie viele Trades/Tag ber den ganzen Korb (Ensemble, Long/Flat)?
  2) Bringt SHORTEN (Long/Short) Edge gg. Long/Flat  inkl. Funding?

Run: PYTHONIOENCODING=utf-8 python -m tools.trend_futures_check [days] [coins...]
"""

import sys


def _fetch_ohlc(*args, **kwargs):
    from tools.trend_check import _fetch_ohlc as operation
    return operation(*args, **kwargs)


def _sig_ensemble(*args, **kwargs):
    from tools.trend_check import _sig_ensemble as operation
    return operation(*args, **kwargs)


def _safe_exc(exc):
    from tools.trend_check import _safe_exc as operation
    return operation(exc)


def _max_dd(*args, **kwargs):
    from tools.trend_check import _max_dd as operation
    return operation(*args, **kwargs)


def get_public_futures_exchange_connection():
    from config.exchange_config import get_public_futures_exchange_connection as operation
    return operation()

DEFAULT_DAYS = 720
MIN_DAYS = 200
MAX_DAYS = 3_650
MAX_COINS = 100
MAX_COIN_LENGTH = 20
DEFAULT_COINS = [
    "BTC",
    "ETH",
    "BNB",
    "XRP",
    "SOL",
    "ADA",
    "AVAX",
    "LINK",
    "DOT",
    "LTC",
    "DOGE",
    "TRX",
]
FUND_DAY = 0.0003  # 0.03%/Tag Funding-Drag whrend man eine Position hlt


def run_bt(c, h, low, mode, fund_day=0.0):
    """mode 'lf' = long/flat (Cash im Downtrend), 'ls' = long/short."""
    import numpy as np
    if mode not in {"lf", "ls"}:
        raise ValueError("mode must be 'lf' or 'ls'")
    if isinstance(fund_day, bool):
        raise ValueError("funding drag must be finite and in [0, 1)")
    try:
        fund_day = float(fund_day)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("funding drag must be finite and in [0, 1)") from exc
    if not np.isfinite(fund_day) or not 0.0 <= fund_day < 1.0:
        raise ValueError("funding drag must be finite and in [0, 1)")
    from tools.trend_check import COST
    inm = _sig_ensemble(c, h, low)
    n = len(c)
    eq = np.ones(n)
    entry_eq = None
    trades, wins, days_in = [], 0, 0
    for i in range(1, n):
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            r = c[i] / c[i - 1] - 1.0
        if not np.isfinite(r):
            raise ValueError("non-finite futures trend equity transition")
        prev = 1 if inm[i - 1] else 0
        if mode == "lf":
            ret = r if prev == 1 else 0.0
            in_pos = prev == 1
        else:  # ls  immer im Markt (long ODER short)
            ret = r if prev == 1 else -r
            in_pos = True
        e = eq[i - 1] * (1 + ret)
        if in_pos:
            days_in += 1
            e *= 1 - fund_day
        new = 1 if inm[i] else 0
        if new != prev:
            opening_equity = e
            e *= 1 - (COST if mode == "lf" else 2 * COST)
            if entry_eq is not None and (mode == "ls" or prev == 1):
                tr = e / entry_eq - 1
                trades.append(tr)
                if tr > 0:
                    wins += 1
            entry_eq = (opening_equity if mode == "lf" else e) if mode == "ls" or new == 1 else None
        if not np.isfinite(e):
            raise ValueError("non-finite futures trend equity transition")
        eq[i] = e
    return {
        "ret": (eq[-1] - 1) * 100.0,
        "dd": _max_dd(eq),
        "n_trades": len(trades),
        "win_rate": (100.0 * wins / len(trades)) if trades else 0.0,
        "pct_in": 100.0 * days_in / max(1, n - 1),
    }


_EVENT_SOURCE_FILES = (
    'trading/futrend_io_contract.py', 'trading/loaded_code_identity.py',
    'trading/original_runtime_capture.py', 'trading/original_persistence_receipts.py',
    'core/original_receipt_store.py',
    'tools/trend_futures_check.py', 'tools/futrend_event_replay.py',
    'tools/futrend_caller_replay.py', 'trading/futrend_entry_policy.py',
    'tools/futrend_close_replay_ports.py', 'tools/futures_partial_replay_ports.py',
    'tools/futrend_flow_replay_ports.py', 'trading/futrend_flow_helpers.py',
    'trading/futrend_close_policy.py', 'trading/close_protection.py', 'trading/futures_partial_exit_policy.py',
    'trading/entry_quality.py',
    'tools/backtester.py', 'tools/simulation_workspace.py',
    'trading/file_paths.py',
    'trading/strategy_event_contract.py', 'trading/futrend_execution_policy.py',
    'trading/futures_math.py', 'trading/fee_math.py', 'trading/safe_numeric.py',
    'trading/cooldown_policy.py', 'trading/trend_signal.py', 'trading/vol_target.py',
    'trading/profit_experiments.py', 'shared_limits.py',
    'core/trend_futures_bot.py', 'requirements.lock.txt',
    'trading/profit_research_runner.py', 'trading/experiment_registry_contract.py',
    'trading/experiment_registry.py',
    'sqlite_safety.py',
)
_EVENT_SOURCE_MAX_BYTES = 2 * 1024 * 1024
_EVENT_SOURCE_TOTAL_BYTES = 32 * 1024 * 1024
_EVENT_MAX_SECONDS = 45.0


def _event_stable_bytes(path, *, maximum_bytes):
    import os
    import stat
    from tools.simulation_workspace import (
        _absolute_without_links, _same_file_object, _stat_identity,
    )
    path = _absolute_without_links(path, label='FUTREND event input')
    with path.open('rb') as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= maximum_bytes:
            raise ValueError('FUTREND event input must be a bounded nonempty regular file')
        raw = stream.read(maximum_bytes + 1)
        after = os.fstat(stream.fileno())
    current = _absolute_without_links(path, label='FUTREND event input').stat()
    if (len(raw) != before.st_size or len(raw) > maximum_bytes
            or _stat_identity(before) != _stat_identity(after)
            or not _same_file_object(_stat_identity(after), _stat_identity(current))):
        raise ValueError('FUTREND event input changed during read')
    return raw


def _event_source_hashes(source_root=None):
    import hashlib
    from pathlib import Path
    root = Path(__file__).absolute().parents[1] if source_root is None else Path(source_root)
    result = {}
    total = 0
    for relative in _EVENT_SOURCE_FILES:
        raw = _event_stable_bytes(root / relative, maximum_bytes=_EVENT_SOURCE_MAX_BYTES)
        total += len(raw)
        if total > _EVENT_SOURCE_TOTAL_BYTES:
            raise ValueError('FUTREND source fingerprint exceeds aggregate byte budget')
        result[relative] = hashlib.sha256(raw).hexdigest()
    return result


def build_event_replay_report(path, *, registry_root=None, trial_id=None):
    """One original receipt trace; never reinterpret its fills as a variant."""
    import hashlib
    import platform
    import time
    from tools import futrend_event_replay as engine
    from tools.simulation_workspace import register_planned_trial, validate_trial_registry_options
    from trading.strategy_event_contract import MAX_TRACE_BYTES, canonical_json, decode_trace

    started = time.monotonic()

    def checkpoint():
        observed = time.monotonic()
        if not 0 <= observed - started <= _EVENT_MAX_SECONDS:
            raise ValueError('FUTREND event evaluation exceeded time budget')

    validate_trial_registry_options(registry_root, trial_id)
    if registry_root is None:
        raise ValueError("event evaluation requires explicit registry_root and trial_id")
    child_id = None if trial_id is None else trial_id + ':explicit'
    if child_id is not None:
        validate_trial_registry_options(registry_root, child_id)
    sources = _event_source_hashes()
    raw = _event_stable_bytes(path, maximum_bytes=MAX_TRACE_BYTES)
    validated = decode_trace(raw, expected_bot='FUTREND')
    trace = validated.to_dict()
    original = validated.canonical_bytes
    dataset = {'input_file_sha256': hashlib.sha256(raw).hexdigest(),
               'canonical_trace_sha256': validated.sha256}
    controls = {key: trace[key] for key in ('scope', 'symbols', 'policy', 'execution_model',
                                          'initial_state', 'inputs', 'source_sha256', 'input_kind')}
    environment = {'python_version': platform.python_version(),
                   'python_implementation': platform.python_implementation(),
                   'python_cache_tag': sys.implementation.cache_tag}
    baseline = {'policy': 'explicit_original_receipts_no_comparison',
                'no_benchmark_performance_claim': True}
    split = {'method': 'explicit_ordered_trace_exploratory_only',
             'historical_trace_provenance_verified': False, 'independent_holdout_verified': False}
    checkpoint()
    trials = []
    if registry_root is not None:
        trials.append(register_planned_trial(
            registry_root, child_id, experiment_name='futrend_explicit_event_replay',
            sources=sources, dataset=dataset, controls={**controls, 'environment': environment},
            baseline=baseline, split_policy=split))
    # Registration is I/O; recheck its frozen inputs before actual evaluation.
    if (_event_stable_bytes(path, maximum_bytes=MAX_TRACE_BYTES) != raw
            or _event_source_hashes() != sources):
        raise ValueError('FUTREND event inputs changed before evaluation')
    checkpoint()
    result = engine.simulate_futrend_events(trace)
    checkpoint()
    if (canonical_json(trace) != original
            or _event_stable_bytes(path, maximum_bytes=MAX_TRACE_BYTES) != raw
            or _event_source_hashes() != sources):
        raise ValueError('FUTREND event inputs changed during evaluation')
    identity = {'dataset': dataset, 'sources': sources, 'controls': controls,
                'environment': environment, 'baseline': baseline, 'split_policy': split}
    report = {'schema_version': 1, 'kind': 'futrend_explicit_event_cli',
              'verdict': 'NO_GO', 'promotion_eligible': False,
              'observed_trace_provenance_verified': False,
              'full_runtime_execution_verified': False, 'independent_oos_verified': False,
              'historical_account_truth': False,
              'comparison_policy': baseline['policy'], 'dataset': dataset,
              'source_sha256': sources, 'environment': environment,
              'experiment_identity_sha256': hashlib.sha256(canonical_json(identity)).hexdigest(),
              'result': result}
    if trials:
        report['trial_registration'] = trials
    canonical_json(report)
    checkpoint()
    return report


def event_replay_main(arguments):
    import argparse
    import hashlib
    import json
    from pathlib import Path
    from tools.simulation_workspace import (
        _absolute_without_links, _atomic_write,
        validate_trial_registry_options,
    )
    from trading.strategy_event_contract import canonical_json

    parser = argparse.ArgumentParser(description='Offline FUTREND explicit receipt replay; research only')
    parser.add_argument('--event-trace', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path, help='fresh immutable JSON report')
    parser.add_argument("--registry-root", type=Path, required=True,
        help="explicit existing offline project with an experiment registry")
    parser.add_argument("--trial-id", required=True,
        help="unique immutable planned evaluation id")
    try:
        args = parser.parse_args(arguments)
        validate_trial_registry_options(args.registry_root, args.trial_id)
        output = _absolute_without_links(args.output, label='FUTREND event output')
        if output.exists():
            raise ValueError('FUTREND event output must be fresh')
        report = build_event_replay_report(args.event_trace, registry_root=args.registry_root,
                                         trial_id=args.trial_id)
        raw = canonical_json(report)
        _atomic_write(output, raw, existing='veto')
        print(json.dumps({'report': str(output), 'sha256': hashlib.sha256(raw).hexdigest(),
                          'promotion_eligible': False}, sort_keys=True))
        return 0
    except SystemExit as exc:
        return int(exc.code)
    except Exception as exc:
        # CLI boundary: fail closed without importing a runtime redactor or
        # disclosing arbitrary trace/config/registry exception contents.
        print('Invalid FUTREND event replay: ' + type(exc).__name__)
        return 2


def main():
    args = sys.argv[1:]
    event_flags = {'--event-trace', '--output', '--registry-root', '--trial-id'}
    if any(argument.split('=', 1)[0] in event_flags for argument in args):
        return event_replay_main(args)
    import numpy as np
    if args:
        try:
            days = int(args[0])
        except (TypeError, ValueError, OverflowError):
            print(f"Invalid days argument: {args[0]!r}")
            return 2
        if not MIN_DAYS <= days <= MAX_DAYS:
            print(f"Invalid days argument: {args[0]!r}")
            return 2
    else:
        days = DEFAULT_DAYS
    coins = [coin.upper() for coin in args[1:]] if len(args) > 1 else DEFAULT_COINS
    if (
        not 1 <= len(coins) <= MAX_COINS
        or len(set(coins)) != len(coins)
        or any(
            not coin
            or len(coin) > MAX_COIN_LENGTH
            or not coin.isascii()
            or not coin.isalnum()
            for coin in coins
        )
    ):
        print("Invalid coin scope: use 1-100 unique ASCII bases")
        return 2

    try:
        ex = get_public_futures_exchange_connection()
        ex.timeout = 30000
        markets = ex.load_markets()
    except Exception as exc:
        print(f"Connection failed: {_safe_exc(exc)}")
        return 1
    if (
        not isinstance(markets, dict)
        or not markets
        or any(not isinstance(symbol, str) for symbol in markets)
    ):
        print("Invalid or empty market catalog; cannot run.")
        return 1
    data = {}
    for coin in coins:
        sym = f"{coin}/USDT:USDT"
        market = markets.get(sym)
        if not isinstance(market, dict) or market.get("swap") is not True or market.get("linear") is not True or market.get("active") is not True or market.get("quote") != "USDT" or market.get("settle") != "USDT":
            continue
        ohlc = _fetch_ohlc(ex, sym, days)
        if len(ohlc) < days:
            continue
        ohlc = ohlc[-days:]
        arr = np.array(ohlc, dtype=float)
        data[coin] = (arr[:, 4], arr[:, 2], arr[:, 3])
    if not data:
        print("No data  aborting.")
        return 1
    days_real = max(len(v[0]) for v in data.values()) - 1
    print(f"Coins geladen: {len(data)} | ~{days_real} Tage\n")

    #  1) FREQUENZ (Ensemble, Long/Flat)
    lf = [run_bt(c, h, low, "lf") for c, h, low in data.values()]
    tot_trades = sum(p["n_trades"] for p in lf)
    per_coin = tot_trades / len(lf)
    print("#### 1) TRADE-FREQUENZ (Ensemble vote>=2, Long/Flat) ####")
    print(f"  Trades/Coin ber {days_real}d:  {per_coin:.1f}")
    print(f"  Gesamt ber Korb ({len(lf)} Coins):  {tot_trades} Trades")
    print(
        f"  {tot_trades / days_real:.2f} Trades/Tag  "
        f"( 1 Trade alle {days_real / max(tot_trades, 1):.1f} Tage)"
    )
    print(f"  Zeit im Markt: {np.mean([p['pct_in'] for p in lf]):.0f}%")

    #  2) SHORTEN: Long/Flat vs Long/Short ( ber Coins)
    def avg(runs, key):
        return float(np.mean([r[key] for r in runs]))

    lf_ = lf
    ls0 = [run_bt(c, h, low, "ls", 0.0) for c, h, low in data.values()]
    lsf = [run_bt(c, h, low, "ls", FUND_DAY) for c, h, low in data.values()]
    lff = [run_bt(c, h, low, "lf", FUND_DAY) for c, h, low in data.values()]
    print(
        "\n#### 2) SHORTEN? Long/Flat vs Long/Short "
        f"( ber Coins, {days_real}d) ####"
    )
    print(f"{'Modus':<26}{'Ret%':>8}{'maxDD%':>8}{'Trades':>8}{'%InMkt':>8}")
    print("  " + "-" * 56)
    rows = [
        ("Long/Flat (Spot, kein Fund)", lf_),
        ("Long/Flat + Funding", lff),
        ("Long/Short (kein Fund)", ls0),
        ("Long/Short + Funding", lsf),
    ]
    for name, runs in rows:
        print(
            f"{name:<26}{avg(runs, 'ret'):>7.1f}%{avg(runs, 'dd'):>7.1f}%"
            f"{avg(runs, 'n_trades'):>8.0f}{avg(runs, 'pct_in'):>7.0f}%"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
