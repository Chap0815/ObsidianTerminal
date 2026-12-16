"""Run checkpointed cost and leakage validation on a MEXC capture dataset."""

# ruff: noqa: E402  # update barrier must run before project/runtime imports

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import math
import os
import secrets
import stat
import sys
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from launcher.tool_processes import guard_tool_entrypoint

guard_tool_entrypoint(__file__, __name__)

from trading.file_paths import checked_path, io_path, is_linklike, logical_path

from tools.backtester import calc_round_trip, simulate_fast
from tools.futures_capture_replay import _json_safe
from tools.simulation_workspace import ReproducibleRun, canonical_evidence_sha256
from core.constants import SIM_CAPTURE_CONTRACT_SCHEMA
from trading.capture_replay_validation import (
    _time_number,
    analyze_independent_positions,
    build_temporal_replay_splits,
    calibrated_cost_profiles,
    collect_sim_cost_evidence,
    require_cost_calibration_scope,
    load_cost_evidence,
)
from trading.futures_capture_replay import (
    build_capture_replay_index,
    load_replay_dataset,
    verify_replay_dataset,
)
from trading.promotion_producers import build_validation_promotion_fragment


_WORKER_INDEXED = None
_WORKER_FUNDING = None
_WORKER_CONFIG = None
_WORKER_GAP_POLICY = None
_WORKER_DATASET_FINGERPRINT = None
_RESERVED_CONFIG = {
    "capture_replay",
    "futures_screener_parity",
    "historical_funding_timeline",
    "round_trip_cost_bps",
}
_RUNTIME_TO_REPLAY_KEYS = {
    "MIN_PUMP": "min_pump",
    "ACTIVATION_PROFIT": "activation_profit",
    "TRAILING_DISTANCE": "trailing_distance",
    "POST_PARTIAL_TRAILING_DISTANCE": "post_partial_trailing_distance",
    "INITIAL_STOP_LOSS": "stop_loss",
    "PARTIAL_SELL_PCT": "partial_pct",
    "RSI_MAX": "rsi_max",
    "POSITION_SIZE": "position_size",
    "POSITION_SIZE_MAX": "position_size_max",
    "MAX_OPEN_TRADES": "max_open_trades",
    "LEVERAGE": "leverage",
    "LIQ_SAFETY_PCT": "liq_safety_pct",
    "BREAKEVEN_TRIGGER": "breakeven_trigger",
    "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED": (
        "pre_activation_giveback_stop_enabled"
    ),
    "PRE_ACTIVATION_MIN_MFE_PCT": "pre_activation_min_mfe_pct",
    "PRE_ACTIVATION_GIVEBACK_PCT": "pre_activation_giveback_pct",
    "MFE_FALLBACK_STOP_ENABLED": "mfe_fallback_stop_enabled",
    "MFE_FALLBACK_MIN_AGE_MINUTES": "mfe_fallback_min_age_minutes",
    "MFE_FALLBACK_MIN_MFE_PCT": "mfe_fallback_min_mfe_pct",
    "MFE_FALLBACK_EXIT_MOVE_PCT": "mfe_fallback_exit_move_pct",
    "COOLDOWN_AFTER_SL": "cooldown_after_stop_minutes",
    "OWN_MOMENTUM_FILTER": "own_momentum_filter",
    "OWN_MOMENTUM_WINDOW": "own_momentum_window",
    "OWN_MOMENTUM_MIN_LOSS_PCT": "own_momentum_min_loss_pct",
    "MAX_DAILY_LOSS": "max_daily_loss",
    "MAX_DAILY_LOSS_HARD_MULT": "max_daily_loss_hard_mult",
    "ENTRY_QUALITY_FILTER_ENABLED": "entry_quality_filter_enabled",
    "ENTRY_QUALITY_MIN_SCORE": "entry_quality_min_score",
}
_PHASE2_CODE_FILES = (
    "tools/futures_capture_phase2.py",
    "tools/futures_capture_replay.py",
    "tools/backtester.py",
    "tools/simulation_workspace.py",
    "tools/cohort_workspace.py",
    "trading/file_paths.py",
    "trading/capture_replay_cohorts.py",
    "bots/main_bot_futures.py",
    "bot_utils/config.py",
    "trading/capture_replay_validation.py",
    "trading/capture_integrity.py",
    "trading/capture_window_eligibility.py",
    "trading/sim_evidence_availability.py",
    "trading/execution_cost_model.py",
    "sqlite_safety.py", "sqlite_snapshot.py",
    "trading/cooldown_utils.py",
    "trading/cooldown_policy.py",
    "trading/futures_capture_replay.py",
    "trading/historical_futures_evidence.py",
    "trading/promotion_assembly.py",
    "trading/promotion_gate.py",
    "trading/promotion_producers.py",
    "trading/entry_quality.py",
    "trading/futures_peak_trail.py",
    "trading/futures_mfe_fallback.py",
    "bot_utils/indicators.py",
    "bot_utils/futures_funding.py",
    "bot_utils/futures_math.py",
    "trading/futures_math.py",
    "core/constants.py",
    "trading/profit_research_runner.py",
    "trading/experiment_registry_contract.py",
    "trading/experiment_registry.py",
)
_GIB = 1024**3
_MIN_WORKER_RSS_BYTES = 512 * 1024**2
_REPLAY_CONFIG_MAX_BYTES = 1024 * 1024
_RUNTIME_CONFIG_MAX_BYTES = 2 * 1024 * 1024
_MAX_DURABILITY_PARENT_DEPTH = 64
_RUNTIME_ENV_REPLAY_FIELDS = {
    "FUT_EXT_FILTER": ("futures_extension_filter", bool),
    "FUT_MAX_EXT_PCT": ("futures_max_extension_pct", float),
    "FUT_VOL_FILTER": ("futures_volume_filter", bool),
    "FUT_MIN_VOL_SURGE": ("futures_min_volume_surge", float),
    "FUT_RS_FILTER": ("futures_relative_strength_filter", bool),
    "FUT_MIN_RS_PCT": ("futures_min_relative_strength_pct", float),
}


def _is_linklike(path: Path) -> bool:
    return is_linklike(path)

def _absolute_without_links(path: Path, *, label: str) -> Path:
    try:
        return checked_path(path, label=label)
    except ValueError as error:
        raise ValueError(f"{label} must be a real path without links") from error

def _unique_json_object(pairs: list[tuple[str, object]]) -> dict:
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError(f"duplicate JSON key: {key}")
        value[key] = item
    return value


def _reject_json_constant(value: str):
    raise ValueError(f"non-standard JSON constant: {value}")


def _require_finite_json(value, *, label: str) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{label} must contain finite JSON values")
    if isinstance(value, dict):
        for item in value.values():
            _require_finite_json(item, label=label)
    elif isinstance(value, list):
        for item in value:
            _require_finite_json(item, label=label)


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least one")
    return parsed


def _memory_safe_worker_limit(
    *,
    process_rss_bytes: int,
    available_bytes: int,
    total_bytes: int,
) -> int:
    """Estimate safe spawned workers while reserving OS/headroom memory."""
    values = (process_rss_bytes, available_bytes, total_bytes)
    if any(isinstance(value, bool) or not isinstance(value, int) or value <= 0 for value in values):
        raise ValueError("worker memory evidence must be positive integer bytes")
    if available_bytes > total_bytes or process_rss_bytes > total_bytes:
        raise ValueError("worker memory evidence is inconsistent")
    reserve = max(4 * _GIB, total_bytes // 5)
    per_worker = max(process_rss_bytes, _MIN_WORKER_RSS_BYTES)
    # Spawned Windows workers load and index the immutable dataset separately.
    # Keep 10% overhead above the observed parent footprint.
    per_worker = (per_worker * 11 + 9) // 10
    budget = max(0, available_bytes - reserve)
    return budget // per_worker


def _enforce_worker_memory(workers: int) -> None:
    if workers == 1:
        return
    try:
        import psutil

        memory = psutil.virtual_memory()
        process_rss = psutil.Process().memory_info().rss
        safe_limit = _memory_safe_worker_limit(
            process_rss_bytes=int(process_rss),
            available_bytes=int(memory.available),
            total_bytes=int(memory.total),
        )
    except (AttributeError, ImportError, OSError, TypeError, ValueError) as exc:
        raise RuntimeError("cannot prove safe phase-2 worker memory") from exc
    if workers > safe_limit:
        recommendation = max(1, safe_limit)
        raise MemoryError(
            f"--workers {workers} exceeds the memory-safe limit {recommendation}; "
            f"rerun with --workers {recommendation} or lower"
        )


def _validated_config(config: dict) -> dict:
    if not isinstance(config, dict):
        raise ValueError("phase-2 config must be an object")
    conflicts = sorted(_RESERVED_CONFIG.intersection(config))
    if conflicts:
        raise ValueError(
            "phase-2 config contains reserved keys: " + ", ".join(conflicts)
        )
    # Round-trip through strict JSON so run identity cannot depend on aliases,
    # custom objects or non-finite Python values.
    try:
        encoded = json.dumps(config, sort_keys=True, allow_nan=False)
        normalized = json.loads(encoded)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("phase-2 config must contain finite JSON values") from exc
    return normalized


def _runtime_replay_config(root_config: dict) -> tuple[dict, list[str]]:
    """Resolve FUTURES exactly like runtime and expose remaining parity gaps."""
    from bot_utils.config import merge_runtime_config
    from bots.main_bot_futures import FuturesExchangeBot

    resolved = merge_runtime_config(
        "FUTURES", FuturesExchangeBot.DEFAULTS, root_config
    )
    replay = {
        replay_key: resolved[runtime_key]
        for runtime_key, replay_key in _RUNTIME_TO_REPLAY_KEYS.items()
    }
    gaps = []
    runtime_env = root_config.get("_RUNTIME_ENV")
    timezone_name = runtime_env.get("BOT_TIMEZONE") if isinstance(runtime_env, dict) else None
    if not isinstance(timezone_name, str) or not timezone_name.strip():
        gaps.append("daily_loss_timezone_not_bound")
    else:
        try:
            ZoneInfo(timezone_name)
        except (ValueError, ZoneInfoNotFoundError):
            gaps.append("daily_loss_timezone_invalid")
        else:
            replay["daily_loss_timezone"] = timezone_name
    for env_key, (replay_key, value_type) in _RUNTIME_ENV_REPLAY_FIELDS.items():
        if not isinstance(runtime_env, dict) or env_key not in runtime_env:
            gaps.append(f"runtime_env_{env_key.lower()}_not_bound")
            continue
        raw = runtime_env[env_key]
        if value_type is bool:
            if not isinstance(raw, bool):
                gaps.append(f"runtime_env_{env_key.lower()}_invalid")
                continue
            replay[replay_key] = raw
            continue
        if isinstance(raw, bool):
            gaps.append(f"runtime_env_{env_key.lower()}_invalid")
            continue
        try:
            parsed = float(raw)
        except (TypeError, ValueError, OverflowError):
            parsed = math.nan
        if not math.isfinite(parsed):
            gaps.append(f"runtime_env_{env_key.lower()}_invalid")
            continue
        replay[replay_key] = parsed
    return _validated_config(replay), gaps


def _load_json_config_snapshot(
    path: Path,
    *,
    maximum_bytes: int,
    label: str,
) -> tuple[dict, str]:
    try:
        requested = _absolute_without_links(path, label=label)
    except ValueError as exc:
        raise ValueError(f"{label} must be a real file without links") from exc
    if not io_path(requested).is_file() or _is_linklike(requested):
        raise ValueError(f"{label} must be a real file without links")
    try:
        with io_path(requested).open("rb") as handle:
            raw = handle.read(maximum_bytes + 1)
    except OSError as exc:
        raise ValueError(f"{label} must be a readable real file") from exc
    if len(raw) > maximum_bytes:
        raise ValueError(f"{label} is oversized")
    try:
        root_config = json.loads(
            raw.decode("utf-8-sig"),
            object_pairs_hook=_unique_json_object,
            parse_constant=_reject_json_constant,
        )
        _require_finite_json(root_config, label=label)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise ValueError(f"{label} is invalid JSON") from exc
    if not isinstance(root_config, dict):
        raise ValueError(f"{label} must be a JSON object")
    return root_config, hashlib.sha256(raw).hexdigest()


def _load_runtime_replay_config(path: Path) -> tuple[dict, dict]:
    root_config, source_sha256 = _load_json_config_snapshot(
        path,
        maximum_bytes=_RUNTIME_CONFIG_MAX_BYTES,
        label="runtime config",
    )
    replay, gaps = _runtime_replay_config(root_config)
    return replay, {
        "source": "futures_runtime_config",
        "source_sha256": source_sha256,
        "runtime_parity_ready": not gaps,
        "parity_gaps": gaps,
    }


def _load_research_replay_config(path: Path) -> tuple[dict, dict]:
    config, source_sha256 = _load_json_config_snapshot(
        path,
        maximum_bytes=_REPLAY_CONFIG_MAX_BYTES,
        label="replay config",
    )
    return config, {
        "source": "research_config",
        "source_sha256": source_sha256,
        "runtime_parity_ready": False,
        "parity_gaps": ["runtime_config_not_bound"],
    }


def _validated_config_evidence(value: dict) -> dict:
    if not isinstance(value, dict):
        raise ValueError("config evidence must be an object")
    try:
        normalized = json.loads(json.dumps(value, sort_keys=True, allow_nan=False))
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("config evidence must contain finite JSON values") from exc
    source = normalized.get("source")
    ready = normalized.get("runtime_parity_ready")
    gaps = normalized.get("parity_gaps")
    if not isinstance(source, str) or not source.strip():
        raise ValueError("config evidence source must be a non-empty string")
    if not isinstance(ready, bool):
        raise ValueError("runtime_parity_ready must be boolean")
    if (
        not isinstance(gaps, list)
        or any(not isinstance(gap, str) or not gap.strip() for gap in gaps)
        or len(set(gaps)) != len(gaps)
    ):
        raise ValueError("config evidence parity_gaps must be unique strings")
    if ready and gaps:
        raise ValueError("runtime parity cannot be ready while gaps remain")
    return normalized


def _phase2_code_files() -> list[Path]:
    """Return every source that can change deterministic capture replay output."""
    root = Path(_PROJECT_ROOT)
    return [root / Path(relative) for relative in _PHASE2_CODE_FILES]


def _phase2_dependency_lock_file() -> Path:
    return Path(_PROJECT_ROOT) / "requirements.lock.txt"


def _params(config: dict, funding, *, cost_bps: float | None = None, gap_policy=None) -> dict:
    values = dict(config)
    values.update({
        "capture_replay": True,
        "futures_screener_parity": True,
        "historical_funding_timeline": funding,
    })
    values.pop("capture_gap_policy", None)
    if gap_policy is not None:
        values["capture_gap_policy"] = gap_policy
    if cost_bps is not None:
        values["round_trip_cost_bps"] = cost_bps
    return values


def _period_index(indexed: dict, times: tuple) -> dict:
    selected = set(times)
    return {
        symbol: {time: tick for time, tick in rows.items() if time in selected}
        for symbol, rows in indexed.items()
    }


def _run_task(indexed: dict, funding, config: dict, task: dict, *, gap_policy=None,
              dataset_fingerprint=None, cohort_budget=None) -> dict:
    times = tuple(task["times"])
    period_index = _period_index(indexed, times)
    params = _params(config, funding, cost_bps=task["round_trip_cost_bps"], gap_policy=gap_policy)
    cohorts = None
    if gap_policy is not None and dataset_fingerprint is not None:
        from trading.capture_replay_cohorts import run_independent_cohorts
        cohorts = run_independent_cohorts(period_index, times, params,
            dataset_fingerprint=dataset_fingerprint,
            task_binding=_json_safe({key: value for key, value in task.items() if key != "times"}),
            budget=cohort_budget)
        raw_stats = cohorts["reference_result"]
        if raw_stats is None:
            raise ValueError("phase-2 cohort reference was not evaluated")
    else:
        raw_stats = simulate_fast(period_index, list(times), "FUTURES", False, params)
    stats = _normalized_phase2_stats(raw_stats)
    positions = analyze_independent_positions(
        stats,
        indexed=indexed,
        allowed_times=times,
    )
    return _json_safe({
        "task": {key: value for key, value in task.items() if key != "times"},
        "period": {
            "start": times[0],
            "end": times[-1],
            "timestamps": len(times),
        },
        "stats": stats,
        "positions": positions,
        **({"cohort_research": cohorts} if cohorts is not None else {}),
    })


def _worker_initialize(dataset_path: str, config: dict) -> None:
    global _WORKER_CONFIG, _WORKER_FUNDING, _WORKER_INDEXED, _WORKER_GAP_POLICY, _WORKER_DATASET_FINGERPRINT
    dataset = load_replay_dataset(dataset_path)
    indexed, _times, _evidence = build_capture_replay_index(
        dataset,
        min_pump=float(config.get("min_pump", 1.0)),
    )
    _WORKER_INDEXED = indexed
    _WORKER_FUNDING = dataset.funding
    _WORKER_CONFIG = config
    _WORKER_GAP_POLICY = dataset.manifest["fingerprint_payload"].get("gap_policy")
    _WORKER_DATASET_FINGERPRINT = dataset.manifest["dataset_fingerprint"]


def _worker_run(task: dict, cohort_budget=None) -> tuple[int, dict]:
    if _WORKER_INDEXED is None or _WORKER_CONFIG is None:
        raise RuntimeError("phase-2 worker was not initialized")
    return task["candidate_index"], _run_task(
        _WORKER_INDEXED,
        _WORKER_FUNDING,
        _WORKER_CONFIG,
        task,
        gap_policy=_WORKER_GAP_POLICY,
        dataset_fingerprint=_WORKER_DATASET_FINGERPRINT,
        cohort_budget=cohort_budget,
    )


def _worker_continue(payload: dict) -> dict:
    if _WORKER_INDEXED is None or _WORKER_CONFIG is None:
        raise RuntimeError("phase-2 continuation worker was not initialized")
    return _continue_cohort(payload, _WORKER_INDEXED, _WORKER_FUNDING,
        _WORKER_CONFIG, _WORKER_GAP_POLICY, _WORKER_DATASET_FINGERPRINT)


def _continue_cohort(payload, indexed, funding, config, gap_policy, dataset_fingerprint):
    """Use the parent's transient deadline; never renew it in a worker."""
    from trading.capture_replay_cohorts import run_independent_cohorts
    if time.monotonic() >= payload["deadline_monotonic"]:
        return payload["report"]
    task, times = payload["task"], tuple(payload["times"])
    selected = indexed if task is None else _period_index(indexed, times)
    params = _params(config, funding, gap_policy=gap_policy,
        **({"cost_bps": task["round_trip_cost_bps"]} if task is not None else {}))
    binding = {"scope": "full_baseline"} if task is None else _json_safe(
        {key: value for key, value in task.items() if key != "times"})
    return run_independent_cohorts(selected, times, params,
        dataset_fingerprint=dataset_fingerprint, task_binding=binding,
        budget=payload["budget"], continuation=payload["report"],
        deadline_monotonic=payload["deadline_monotonic"])


def _task_params(task: dict, config: dict) -> dict:
    return {
        "strategy_config": config,
        "scope": task["scope"],
        "fold_index": task["fold_index"],
        "cost_profile": task["cost_profile"],
        "round_trip_cost_bps": task["round_trip_cost_bps"],
        "period_start": task["times"][0],
        "period_end": task["times"][-1],
        "period_timestamps": len(task["times"]),
    }


def _values_match(actual: float, expected: float) -> bool:
    try:
        difference = abs(actual - expected)
        tolerance = max(
            1e-12,
            8.0 * math.ulp(actual),
            8.0 * math.ulp(expected),
        )
    except (OverflowError, TypeError, ValueError):
        return False
    return math.isfinite(difference) and difference <= tolerance


def _normalized_phase2_stats(stats: dict) -> dict:
    """Turn the backtester's no-trade ranking sentinel into zero PnL evidence."""
    if not isinstance(stats, dict):
        raise ValueError("phase-2 backtest stats must be an object")
    trades = stats.get("closed_trades")
    if trades == [] and "invalid_reason" not in stats:
        normalized = dict(stats)
        normalized.update({
            "trades": 0,
            "full_trades": 0,
            "trade_count": 0,
            "gross": 0.0,
            "costs": 0.0,
            "net": 0.0,
            "max_dd": 0.0,
            "total_fees": 0.0,
            "total_funding": 0.0,
        })
        return normalized
    return stats


def _validated_phase2_stats(stats: dict, *, label: str) -> dict:
    """Prove per-fill and aggregate accounting from primary trade rows."""
    if not isinstance(stats, dict) or stats.get("invalid_reason") is not None:
        raise ValueError(f"{label} backtest evidence is invalid")
    trades = stats.get("closed_trades")
    if not isinstance(trades, list):
        raise ValueError(f"{label} closed-trade evidence is missing")
    totals = {
        "net": [],
        "gross": [],
        "costs": [],
        "total_fees": [],
        "total_funding": [],
    }

    def number(value, name: str, *, minimum: float | None = None) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{label} {name} must be finite")
        result = float(value)
        if not math.isfinite(result) or (minimum is not None and result < minimum):
            raise ValueError(f"{label} {name} must be finite")
        return result

    for trade in trades:
        if not isinstance(trade, dict):
            raise ValueError(f"{label} closed trade must be an object")
        gross = number(trade.get("gross"), "closed-trade gross")
        fees = number(trade.get("fees"), "closed-trade fees", minimum=0.0)
        funding = number(trade.get("funding"), "closed-trade funding")
        cost = number(trade.get("cost"), "closed-trade cost")
        net = number(trade.get("net"), "closed-trade net")
        if not _values_match(cost, fees + funding):
            raise ValueError(f"{label} closed-trade cost accounting is inconsistent")
        if not _values_match(net, gross - cost):
            raise ValueError(f"{label} closed-trade net accounting is inconsistent")
        totals["gross"].append(gross)
        totals["total_fees"].append(fees)
        totals["total_funding"].append(funding)
        totals["costs"].append(cost)
        totals["net"].append(net)
    try:
        reconstructed = {
            name: math.fsum(values) for name, values in totals.items()
        }
    except (OverflowError, ValueError) as exc:
        raise ValueError(f"{label} trade accounting is nonfinite") from exc
    for name, expected in reconstructed.items():
        actual = number(stats.get(name), f"aggregate {name}")
        if not _values_match(actual, expected):
            raise ValueError(f"{label} aggregate {name} accounting is inconsistent")
    reported_counts = {
        name: stats.get(name) for name in ("trades", "full_trades", "trade_count")
    }
    for name, actual in reported_counts.items():
        if (
            isinstance(actual, bool)
            or not isinstance(actual, int)
            or actual < 0
        ):
            raise ValueError(f"{label} aggregate {name} count is inconsistent")
    if (
        reported_counts["trades"] != len(trades)
        or reported_counts["full_trades"] != reported_counts["trade_count"]
    ):
        raise ValueError(f"{label} aggregate trade counts are inconsistent")
    return stats


def _validated_baseline_result(result: dict, indexed: dict, times: tuple) -> dict:
    stats = _validated_phase2_stats(
        _json_safe(result), label="phase-2 baseline"
    )
    canonical_times = tuple(_json_safe(value) for value in times)
    canonical_indexed = {
        symbol: {
            _json_safe(timestamp): tick for timestamp, tick in rows.items()
        }
        for symbol, rows in indexed.items()
    }
    positions = analyze_independent_positions(
        stats,
        indexed=canonical_indexed,
        allowed_times=canonical_times,
    )
    if positions.get("evidence_valid") is not True:
        raise ValueError("phase-2 baseline position evidence is invalid")
    return stats


def _validated_cohort_research(report, stats, indexed, times, params, *,
                               dataset_fingerprint, task_binding):
    from trading.capture_replay_cohorts import validate_cohort_report
    report = validate_cohort_report(report, indexed, times, params,
        dataset_fingerprint=dataset_fingerprint, task_binding=_json_safe(task_binding))
    reference = report.get("reference_result")
    if reference is None or _json_safe(_normalized_phase2_stats(reference)) != _json_safe(stats):
        raise ValueError("phase-2 cohort reference differs from continuous model evidence")
    for cohort in report["cohorts"]:
        local = _validated_phase2_stats(
            _json_safe(_normalized_phase2_stats(cohort["result"])), label="phase-2 counterfactual cohort")
        allowed = tuple(times[cohort["start_index"]:cohort["last_processed_index"] + 1])
        scope_index = _period_index(indexed, allowed)
        canonical_index = {symbol: {_json_safe(when): tick for when, tick in rows.items()}
                           for symbol, rows in scope_index.items()}
        evidence = analyze_independent_positions(local, indexed=canonical_index,
            allowed_times=tuple(_json_safe(when) for when in allowed))
        if evidence.get("evidence_valid") is not True:
            raise ValueError("phase-2 counterfactual cohort positions are invalid")
    return report


def _phase2_record(record: dict, task: dict, indexed: dict, *, cohort_context=None) -> dict:
    """Validate fresh and resumed task evidence before it can reach gates."""
    if not isinstance(record, dict):
        raise ValueError("phase-2 task record must be an object")
    expected_task = _json_safe({
        key: value for key, value in task.items() if key != "times"
    })
    expected_period = _json_safe({
        "start": task["times"][0],
        "end": task["times"][-1],
        "timestamps": len(task["times"]),
    })
    if record.get("task") != expected_task or record.get("period") != expected_period:
        raise ValueError("phase-2 task record identity is inconsistent")
    stats = record.get("stats")
    positions = record.get("positions")
    if not isinstance(positions, dict):
        raise ValueError("phase-2 task evidence is incomplete")
    stats = _validated_phase2_stats(stats, label="phase-2 task")
    evidence_valid = positions.get("evidence_valid")
    if not isinstance(evidence_valid, bool):
        raise ValueError("phase-2 position validity must be boolean")
    if evidence_valid is False:
        if (
            set(positions) != {"evidence_valid", "reason"}
            or not isinstance(positions.get("reason"), str)
            or not positions["reason"].strip()
        ):
            raise ValueError("invalid phase-2 position evidence is malformed")
    else:
        count = positions.get("independent_positions")
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError("phase-2 independent position count is invalid")
        if stats.get("full_trades") != count:
            raise ValueError("phase-2 position count conflicts with stats")
        if positions.get("position_ids_unique_within_period") is not True:
            raise ValueError("phase-2 position identity evidence is invalid")

        def counts(name: str) -> dict:
            values = positions.get(name)
            if not isinstance(values, dict):
                raise ValueError(f"phase-2 {name} is invalid")
            for key, value in values.items():
                if (
                    not isinstance(key, str)
                    or not key
                    or isinstance(value, bool)
                    or not isinstance(value, int)
                    or value < 0
                ):
                    raise ValueError(f"phase-2 {name} is invalid")
            if sum(values.values()) != count:
                raise ValueError(f"phase-2 {name} does not cover all positions")
            return values

        symbol_counts = counts("symbol_counts")
        regime_counts = counts("regime_counts")

        def positive_nets(name: str, available: dict) -> None:
            values = positions.get(name)
            if not isinstance(values, dict) or not set(values).issubset(available):
                raise ValueError(f"phase-2 {name} is invalid")
            for key, value in values.items():
                if isinstance(value, bool):
                    raise ValueError(f"phase-2 {name} is invalid")
                try:
                    number = float(value)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValueError(f"phase-2 {name} is invalid") from exc
                if not math.isfinite(number) or number <= 0.0:
                    raise ValueError(f"phase-2 {name} is invalid")

        positive_nets("positive_net_by_symbol", symbol_counts)
        positive_nets("positive_net_by_regime", regime_counts)
    canonical_allowed_times = tuple(_json_safe(value) for value in task["times"])
    period_index = _period_index(indexed, tuple(task["times"]))
    canonical_indexed = {
        symbol: {
            _json_safe(timestamp): tick for timestamp, tick in rows.items()
        }
        for symbol, rows in period_index.items()
    }
    reconstructed_positions = analyze_independent_positions(
        stats,
        indexed=canonical_indexed,
        allowed_times=canonical_allowed_times,
    )
    if positions != _json_safe(reconstructed_positions):
        raise ValueError(
            "phase-2 position evidence conflicts with closed trades"
        )
    cohort_report = record.get("cohort_research")
    if cohort_context is not None and cohort_context["gap_policy"] is not None:
        params = _params(cohort_context["config"], cohort_context["funding"],
            cost_bps=task["round_trip_cost_bps"], gap_policy=cohort_context["gap_policy"])
        _validated_cohort_research(cohort_report, stats, period_index, tuple(task["times"]), params,
            dataset_fingerprint=cohort_context["dataset_fingerprint"], task_binding=expected_task)
    elif cohort_report is not None:
        raise ValueError("phase-2 cohort evidence needs its bound replay context")
    return record


def _tasks(splits, profiles: dict) -> list[dict]:
    periods = [("initial_train", None, splits.initial_train)]
    periods.extend(
        ("walk_forward", index, values)
        for index, values in enumerate(splits.walk_forward_tests)
    )
    periods.append(("final_holdout", None, splits.final_holdout))
    result = []
    for profile_name, cost_key in (
        ("normal", "normal_round_trip_bps"),
        ("stressed", "stressed_round_trip_bps"),
    ):
        for scope, fold_index, times in periods:
            result.append({
                "candidate_index": len(result),
                "scope": scope,
                "fold_index": fold_index,
                "cost_profile": profile_name,
                "round_trip_cost_bps": profiles[cost_key],
                "times": tuple(times),
            })
    return result


def _aggregate_concentration(records: list[dict]) -> dict:
    symbol_profit = {}
    regime_profit = {}
    symbol_counts = Counter()
    regime_counts = Counter()
    positions = 0
    valid = True
    for record in records:
        evidence = record.get("positions") or {}
        valid = valid and evidence.get("evidence_valid") is True
        positions += int(evidence.get("independent_positions", 0) or 0)
        symbol_counts.update(evidence.get("symbol_counts") or {})
        regime_counts.update(evidence.get("regime_counts") or {})
        for key, value in (evidence.get("positive_net_by_symbol") or {}).items():
            symbol_profit[key] = symbol_profit.get(key, 0.0) + float(value)
        for key, value in (evidence.get("positive_net_by_regime") or {}).items():
            regime_profit[key] = regime_profit.get(key, 0.0) + float(value)
    total_positive = math.fsum(symbol_profit.values())

    def share(values: dict) -> float | None:
        return max(values.values()) / total_positive if total_positive > 0.0 and values else None

    symbol_share = share(symbol_profit)
    regime_share = share(regime_profit)
    regimes = sorted(name for name in regime_counts if name != "UNKNOWN")
    return {
        "evidence_valid": valid,
        "independent_positions": positions,
        "symbol_counts": dict(sorted(symbol_counts.items())),
        "regime_counts": dict(sorted(regime_counts.items())),
        "maximum_symbol_profit_share": symbol_share,
        "maximum_regime_profit_share": regime_share,
        "symbol_concentration_pass": bool(
            symbol_share is not None and symbol_share <= 0.25
        ),
        "regime_concentration_pass": bool(
            regime_share is not None and regime_share <= 0.80 and len(regimes) >= 2
        ),
        "regimes_observed": regimes,
    }


def _summary(
    records: list[dict],
    profiles: dict,
    *,
    runtime_parity_ready: bool = False,
) -> dict:
    by_profile = {}
    for profile in ("normal", "stressed"):
        selected = [row for row in records if row["task"]["cost_profile"] == profile]
        folds = [row for row in selected if row["task"]["scope"] == "walk_forward"]
        holdout = next(
            row for row in selected if row["task"]["scope"] == "final_holdout"
        )
        fold_nets = [float(row["stats"]["net"]) for row in folds]
        valid_folds = [
            row for row in folds if row["positions"].get("evidence_valid") is True
            and row["stats"].get("capture_censoring", {}).get("continuous_execution_complete", True) is True
        ]
        positive = sum(value > 0.0 for value in fold_nets)
        by_profile[profile] = {
            "round_trip_cost_bps": profiles[f"{profile}_round_trip_bps"],
            "walk_forward_nets": fold_nets,
            "positive_walk_forward_folds": positive,
            "walk_forward_fold_count": len(folds),
            "walk_forward_majority_positive": bool(
                len(valid_folds) == len(folds) and positive > len(folds) / 2.0
            ),
            "final_holdout_net": holdout["stats"]["net"],
            "final_holdout_positive": bool(
                holdout["stats"]["net"] > 0.0
                and holdout["stats"].get("capture_censoring", {}).get("continuous_execution_complete", True) is True
            ),
            **({"performance_scope": "complete_campaign_prefix_only",
                "temporal_scope_starts_flat_by_model": True,
                "continuous_runtime_pnl_verified": False,
            } if "capture_censoring" in holdout["stats"] else {}),
        }
    stressed_oos = [
        row for row in records
        if row["task"]["cost_profile"] == "stressed"
        and row["task"]["scope"] in {"walk_forward", "final_holdout"}
    ]
    concentration = _aggregate_concentration(stressed_oos)
    all_positions_valid = all(
        row["positions"].get("evidence_valid") is True for row in records
    )
    gates = {
        "cost_calibration_ready": profiles["simulation_ready"] is True,
        "markout_coverage_ready": profiles["promotion_evidence_ready"] is True,
        "runtime_parity_ready": bool(runtime_parity_ready),
        "position_grouping_valid": all_positions_valid,
        "minimum_300_independent_positions": concentration["independent_positions"] >= 300,
        "walk_forward_majority_positive_normal": by_profile["normal"]["walk_forward_majority_positive"],
        "walk_forward_majority_positive_stressed": by_profile["stressed"]["walk_forward_majority_positive"],
        "stressed_final_holdout_positive": by_profile["stressed"]["final_holdout_positive"],
        "symbol_concentration_pass": concentration["symbol_concentration_pass"],
        "regime_concentration_pass": concentration["regime_concentration_pass"],
    }
    if any("capture_censoring" in row["stats"] for row in records):
        gates["continuous_execution_coverage_complete"] = all(
            row["stats"].get("capture_censoring", {}).get("continuous_execution_complete") is True
            for row in records
        )
    return {
        "profiles": by_profile,
        "stressed_oos_concentration": concentration,
        "gates": gates,
        "phase2_evidence_passed": all(gates.values()),
        # Capture parity gaps and the later Monte-Carlo/DSR/PBO/forward gates
        # intentionally keep this report from ever promoting a strategy alone.
        "promotion_eligible": False,
        "classification": (
            "phase2_passed_research_only"
            if all(gates.values())
            else "exploratory_only"
        ),
    }


def _validation_position_identity(position_id, task: dict, period: dict):
    if isinstance(position_id, bool) or not isinstance(position_id, (int, str)):
        raise ValueError("phase-2 position identity is invalid")
    if isinstance(position_id, str):
        if not position_id.strip():
            raise ValueError("phase-2 position identity is invalid")
        return position_id
    if position_id <= 0:
        raise ValueError("phase-2 local simulation position identity is invalid")
    # simulate_fast restarts its positive integer counter for every fold.
    # Global string campaign IDs retain their original cross-period identity.
    return "simulation:" + canonical_evidence_sha256({
        "identity_type": "positive_local_simulation_integer",
        "scope": task.get("scope"), "fold_index": task.get("fold_index"),
        "period_start": _time_number(period.get("start")),
        "period_end": _time_number(period.get("end")),
        "local_position_id": position_id,
    })


def _snapshot_cost_evidence(evidence: dict) -> dict:
    """Detach a sealed report from caller-owned mutable data before qualification."""
    scalar_types = (str, int, float, bool, type(None))

    def is_scalar_type(kind):
        return any(kind is scalar for scalar in scalar_types)

    def copy_value(value):
        kind = type(value)
        if kind is dict:
            copy = {}
            for key, item in value.items():
                if not is_scalar_type(type(key)):
                    raise ValueError("cost evidence contract is inconsistent")
                copy[key] = copy_value(item)
            return copy
        if kind is list:
            return [copy_value(item) for item in value]
        if kind is tuple:
            return tuple(copy_value(item) for item in value)
        if is_scalar_type(kind):
            return value
        raise ValueError("cost evidence contract is inconsistent")

    if type(evidence) is not dict:
        raise ValueError("cost evidence contract is inconsistent")
    try:
        return copy_value(evidence)
    except RuntimeError as exc:
        raise ValueError("cost evidence contract is inconsistent") from exc


def build_validation_fragment_inputs(
    records: list[dict], cost_evidence: dict, *, replay_symbols=None
) -> dict:
    """Reconstruct validation producer inputs from raw Phase-2 evidence."""
    cost_evidence = _snapshot_cost_evidence(cost_evidence)
    evidence_body = require_cost_calibration_scope(
        cost_evidence, bot_name="FUTURES", venue="mexc", market_type="swap"
    )
    if evidence_body["source"]["availability_integrity_valid"] is not True:
        raise ValueError("cost evidence availability integrity failed")
    training_anchors = {}
    for record in records:
        if not isinstance(record, dict) or not isinstance(record.get("task"), dict):
            raise ValueError("phase-2 validation record is incomplete")
        task = record["task"]
        if task.get("scope") != "initial_train":
            continue
        profile = task.get("cost_profile")
        period = record.get("period")
        if profile not in {"normal", "stressed"} or profile in training_anchors or not isinstance(period, dict):
            raise ValueError("initial training time anchors are inconsistent")
        try:
            bounds = (_time_number(period.get("start")), _time_number(period.get("end")))
        except ValueError as exc:
            raise ValueError("initial training time anchor is unavailable") from exc
        if bounds[0] >= bounds[1]:
            raise ValueError("initial training time anchors are inconsistent")
        training_anchors[profile] = bounds
    if (
        set(training_anchors) != {"normal", "stressed"}
        or training_anchors["normal"] != training_anchors["stressed"]
    ):
        raise ValueError("initial training time anchors are unavailable or inconsistent")
    require_cost_calibration_scope(
        cost_evidence, bot_name="FUTURES", venue="mexc", market_type="swap",
        not_after=training_anchors["normal"][1], replay_symbols=replay_symbols,
    )
    costs = evidence_body.get("costs")
    markouts = evidence_body.get("markouts")
    if not isinstance(costs, dict) or not isinstance(markouts, dict):
        raise ValueError("cost evidence counters are unavailable")
    contract_costs = costs.get("capture_contract")
    contract_markouts = markouts.get("capture_contract")
    if not isinstance(contract_costs, dict) or not isinstance(
        contract_markouts, dict
    ):
        raise ValueError("cost evidence capture cohort is unavailable")
    if (
        contract_costs.get("schema_version") != SIM_CAPTURE_CONTRACT_SCHEMA
        or contract_markouts.get("schema_version")
        != SIM_CAPTURE_CONTRACT_SCHEMA
    ):
        raise ValueError("cost evidence capture cohort schema is unsupported")
    paired = contract_costs.get("valid_samples")
    horizons = contract_markouts.get("by_horizon")
    if (
        isinstance(paired, bool)
        or not isinstance(paired, int)
        or paired < 1
        or not isinstance(horizons, dict)
        or not horizons
    ):
        raise ValueError("cost evidence coverage scope is unavailable")
    complete = []
    noncausal = 0
    for horizon in horizons.values():
        if not isinstance(horizon, dict):
            raise ValueError("markout horizon evidence is invalid")
        count = horizon.get("complete_entries")
        rejected = horizon.get("rejected")
        if (
            isinstance(count, bool)
            or not isinstance(count, int)
            or count < 0
            or count > paired
            or not isinstance(rejected, dict)
        ):
            raise ValueError("markout horizon counters are invalid")
        complete.append(count)
        value = rejected.get("noncausal_complete_markout", 0)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError("markout causality counter is invalid")
        noncausal += value
    rejected_costs = contract_costs.get("rejected")
    if not isinstance(rejected_costs, dict):
        raise ValueError("cost rejection counters are invalid")
    for key in ("noncausal_pair", "noncausal_candidate_anchor"):
        value = rejected_costs.get(key, 0)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError("cost causality counter is invalid")
        noncausal += value
    periods = []
    for record in records:
        task = record.get("task")
        period = record.get("period")
        stats = record.get("stats")
        positions = record.get("positions")
        if not all(isinstance(value, dict) for value in (task, period, stats, positions)):
            raise ValueError("phase-2 validation record is incomplete")
        if task.get("scope") == "initial_train":
            # Training metrics are not out-of-sample promotion evidence.
            continue
        raw_positions = positions.get("positions")
        if positions.get("evidence_valid") is not True or not isinstance(raw_positions, list):
            raise ValueError("phase-2 independent positions are unavailable")
        initial_capital = stats.get("initial_capital")
        if (
            isinstance(initial_capital, bool)
            or not isinstance(initial_capital, (int, float))
            or not math.isfinite(float(initial_capital))
            or float(initial_capital) <= 0.0
        ):
            raise ValueError("phase-2 position summaries conflict with raw evidence")
        equity = peak = float(initial_capital)
        reconstructed_drawdown = 0.0
        nets_by_exit: dict[float, list[float]] = {}
        reconstructed_liquidations = 0
        for row in raw_positions:
            if not isinstance(row, dict):
                raise ValueError("phase-2 raw position evidence is invalid")
            exit_time = row.get("exit_time")
            net = row.get("net")
            liquidated = row.get("liquidated")
            if (
                isinstance(exit_time, bool)
                or not isinstance(exit_time, (int, float))
                or not math.isfinite(float(exit_time))
                or isinstance(net, bool)
                or not isinstance(net, (int, float))
                or not math.isfinite(float(net))
                or not isinstance(liquidated, bool)
            ):
                raise ValueError("phase-2 raw position evidence is invalid")
            nets_by_exit.setdefault(float(exit_time), []).append(float(net))
            reconstructed_liquidations += int(liquidated)
        for exit_time in sorted(nets_by_exit):
            equity += math.fsum(nets_by_exit[exit_time])
            peak = max(peak, equity)
            if peak > 0.0:
                reconstructed_drawdown = max(
                    reconstructed_drawdown,
                    (peak - equity) / peak * 100.0,
                )
        if (
            not _values_match(stats.get("max_dd"), reconstructed_drawdown)
            or stats.get("liquidation_count") != reconstructed_liquidations
        ):
            raise ValueError("phase-2 position summaries conflict with raw evidence")
        periods.append({
            "profile": task.get("cost_profile"),
            "scope": task.get("scope"),
            "fold_index": task.get("fold_index"),
            "period_start": period.get("start"),
            "period_end": period.get("end"),
            "initial_capital": initial_capital,
            "positions": [
                {
                    "position_id": _validation_position_identity(
                        row.get("position_id"), task, period
                    ),
                    "symbol": row.get("symbol"),
                    "regime": row.get("regime"),
                    "exit_time": row.get("exit_time"),
                    "net": row.get("net"),
                    "liquidated": row.get("liquidated"),
                }
                for row in raw_positions
            ],
            "max_drawdown_pct": reconstructed_drawdown,
            "liquidation_count": reconstructed_liquidations,
        })
    return {
        "eligible_observation_count": paired,
        "covered_observation_count": min(complete),
        "noncausal_observation_count": noncausal,
        "periods": periods,
    }
def _validated_continuation_budget(value):
    policy = {"max_runs": 64, "max_input_work": None, "max_seconds": 60.0}
    if value is not None:
        if type(value) is not dict or set(value) - set(policy):
            raise ValueError("invalid phase-2 cohort continuation budget fields")
        policy.update(value)
    if type(policy["max_runs"]) is not int or not 0 <= policy["max_runs"] <= 4096:
        raise ValueError("cohort continuation max_runs must be between 0 and 4096")
    work = policy["max_input_work"]
    if work is not None and (type(work) is not int or not 0 <= work <= 10**15):
        raise ValueError("cohort continuation max_input_work must be a non-negative integer")
    seconds = policy["max_seconds"]
    if (type(seconds) not in (int, float) or not math.isfinite(seconds)
            or not 0 < seconds <= 3600):
        raise ValueError("cohort continuation max_seconds must be between 0 and 3600")
    policy["max_seconds"] = float(seconds)
    return policy


def _advance_cohort_research(run, baseline, records, tasks, indexed, all_times,
        funding, config, gap_policy, dataset_fingerprint, dataset_path, workers, policy, mandatory_calls):
    from tools.cohort_workspace import CohortContinuationStore
    from trading.capture_replay_cohorts import next_cohort_work
    store = CohortContinuationStore(run)
    entities = [("baseline", None), *((task["candidate_index"], task) for task in tasks)]
    entries = []
    for entity, task in entities:
        params = config if task is None else _task_params(task, config)
        view = store.head(entity, params)
        times = tuple(all_times) if task is None else tuple(task["times"])
        selected = indexed if task is None else _period_index(indexed, times)
        native_params = _params(config, funding, gap_policy=gap_policy,
            **({"cost_bps": task["round_trip_cost_bps"]} if task is not None else {}))
        binding = {"scope": "full_baseline"} if task is None else _json_safe(
            {key: value for key, value in task.items() if key != "times"})
        stats = ({key: value for key, value in baseline["result"].items()
                  if key != "cohort_research"} if task is None else records[entity]["stats"])
        validated = _validated_cohort_research(view["report"], stats, selected, times, native_params,
            dataset_fingerprint=dataset_fingerprint, task_binding=binding)
        needed = 0
        if not validated["complete"]:
            needed = next_cohort_work(validated, selected, times, native_params,
                dataset_fingerprint=dataset_fingerprint, task_binding=binding)
        entries.append({"entity": entity, "task": task, "params": params,
            "times": times, "binding": binding, "native_params": native_params,
            "stats": stats, "view": view, "needed": needed})
    effective_work = policy["max_input_work"]
    if effective_work is None:
        effective_work = max(16_000_000, max((entry["needed"] for entry in entries), default=0))
    usage = {"mandatory_reference_calls": mandatory_calls, "optional_native_calls": 0,
        "reserved_native_calls": 0, "reserved_input_work": 0, "consumed_input_work": 0,
        "resolved_max_input_work": effective_work,
        "input_work_resolution": "max_16000000_and_largest_pending_suffix" if policy["max_input_work"] is None else "explicit",
        "max_optional_native_calls_per_entity_per_invocation": 1,
        "deadline_is_cooperative_between_native_calls": True, "deferred": []}
    pending = sorted((entry for entry in entries if not entry["view"]["report"]["complete"]),
        key=lambda entry: (entry["view"]["generation"], -1 if entry["entity"] == "baseline" else entry["entity"]))

    # Every head needs validation, even when optional runs are disabled.
    # Share one absolute deadline from reservation through native execution.
    deadline = time.monotonic() + policy["max_seconds"]

    def reserve(entry):
        reason = None
        if time.monotonic() >= deadline:
            reason = "deadline_budget"
        elif usage["reserved_native_calls"] >= policy["max_runs"]:
            reason = "run_budget"
        elif entry["needed"] > effective_work - usage["reserved_input_work"]:
            reason = "input_work_budget"
        if reason is not None:
            usage["deferred"].append({"entity": entry["entity"], "reason": reason})
            return None
        # Reserve a complete suffix before either local execution or submit.
        usage["reserved_native_calls"] += 1
        usage["reserved_input_work"] += entry["needed"]
        return {"task": entry["task"], "times": entry["times"], "report": entry["view"]["report"],
            "deadline_monotonic": deadline,
            "budget": {"max_runs": 1, "max_input_work": entry["needed"], "max_seconds": policy["max_seconds"]}}

    def retain(entry, report):
        selected = indexed if entry["task"] is None else _period_index(indexed, entry["times"])
        _validated_cohort_research(report, entry["stats"], selected, entry["times"], entry["native_params"],
            dataset_fingerprint=dataset_fingerprint, task_binding=entry["binding"])
        advanced = len(report["cohorts"]) - len(entry["view"]["report"]["cohorts"])
        if advanced == 0:
            if canonical_evidence_sha256(report["cohorts"]) != canonical_evidence_sha256(entry["view"]["report"]["cohorts"]):
                raise ValueError("cohort continuation changed a prefix without native progress")
            usage["deferred"].append({"entity": entry["entity"], "reason": "deadline_before_native_call"})
            return
        if (advanced != 1 or report["budget_usage"]["batch_runs"] != 1
                or report["budget_usage"]["batch_input_work"] != entry["needed"]):
            raise ValueError("cohort continuation exceeded its complete-suffix reservation")
        usage["optional_native_calls"] += 1
        usage["consumed_input_work"] += entry["needed"]
        entry["view"] = store.record(entry["entity"], entry["params"],
            expected_head_token=entry["view"]["head_token"], report=report)

    if workers == 1:
        for entry in pending:
            payload = reserve(entry)
            if payload is not None:
                retain(entry, _continue_cohort(payload, indexed, funding, config, gap_policy, dataset_fingerprint))
    elif pending:
        executor = None
        futures = {}
        try:
            for entry in pending:
                payload = reserve(entry)
                if payload is None:
                    continue
                if executor is None:
                    executor = concurrent.futures.ProcessPoolExecutor(max_workers=workers,
                        initializer=_worker_initialize,
                        initargs=(str(_absolute_without_links(dataset_path, label="phase-2 continuation dataset")), config))
                futures[executor.submit(_worker_continue, payload)] = entry
            for future in concurrent.futures.as_completed(futures):
                retain(futures[future], future.result())
        finally:
            if executor is not None:
                executor.shutdown(wait=True)
    for entry in entries:
        if entry["entity"] != "baseline":
            record = {**records[entry["entity"]], "cohort_research": entry["view"]["report"]}
            if entry["view"]["generation"]:
                record["cohort_continuation"] = {key: value for key, value in entry["view"].items() if key != "report"}
            records[entry["entity"]] = record
    usage["deadline_overrun"] = time.monotonic() > deadline
    usage["pending_entities"] = sum(not entry["view"]["report"]["complete"] for entry in entries)
    return entries[0]["view"], usage


def run_phase2(
    dataset_path: Path,
    config: dict,
    cost_evidence: dict,
    workspace: Path,
    *,
    seed: int,
    workers: int,
    resume: bool,
    walk_forward_steps: int = 4,
    embargo_bars: int = 24,
    config_evidence: dict | None = None,
    registry_root: Path | None = None,
    trial_id: str | None = None,
    cohort_continuation_budget: dict | None = None,
    report_output: Path | None = None,
) -> dict:
    from tools.simulation_workspace import register_planned_trial_family, validate_trial_registry_options
    validate_trial_registry_options(registry_root, trial_id)
    if registry_root is None:
        raise ValueError("phase-2 evaluation requires explicit registry_root and trial_id")
    continuation_policy = _validated_continuation_budget(cohort_continuation_budget)
    normalized_config = _validated_config(config)
    if config_evidence is None:
        config_evidence = {
            "source": "research_config",
            "runtime_parity_ready": False,
            "parity_gaps": ["runtime_config_not_bound"],
        }
    config_evidence = _validated_config_evidence(config_evidence)
    dataset = load_replay_dataset(dataset_path)
    indexed, all_times, dataset_report = build_capture_replay_index(
        dataset,
        min_pump=float(normalized_config.get("min_pump", 1.0)),
    )
    gap_policy = dataset.manifest["fingerprint_payload"].get("gap_policy")
    cohort_context = {"gap_policy": gap_policy, "config": normalized_config,
        "funding": dataset.funding, "dataset_fingerprint": dataset_report["dataset_fingerprint"]}
    _enforce_worker_memory(workers)
    splits = build_temporal_replay_splits(
        all_times,
        walk_forward_steps=walk_forward_steps,
        embargo_bars=embargo_bars,
    )
    cost_evidence = _snapshot_cost_evidence(cost_evidence)
    require_cost_calibration_scope(
        cost_evidence, bot_name="FUTURES", venue="mexc", market_type="swap",
        not_after=splits.initial_train[-1], replay_symbols=indexed,
    )
    default_cost = calc_round_trip(False, "FUTURES") * 10_000.0
    profiles = calibrated_cost_profiles(
        cost_evidence,
        default_round_trip_bps=default_cost,
    )
    tasks = _tasks(splits, profiles)
    run_config = {
        "method": "mexc_futures_capture_phase2_v1",
        "strategy_config": normalized_config,
        "config_evidence": config_evidence,
        "cost_profiles": profiles,
        "cost_evidence_sha256": cost_evidence["evidence_sha256"],
    }
    if gap_policy is not None:
        run_config["cohort_continuation_policy"] = {**continuation_policy,
            "max_optional_native_calls_per_entity_per_invocation": 1,
            "fresh_mandatory_native_references_per_entity": 1,
            "entity_order": "generation_then_baseline_and_candidate_index"}
    if registry_root is not None:
        registry_root = _absolute_without_links(registry_root, label="explicit phase-2 registry")
        identities = [trial_id + ":baseline", *(
            trial_id + ":task-" + str(task["candidate_index"]) for task in tasks)]
        for identity in identities:
            validate_trial_registry_options(registry_root, identity)
        run_config["trial_registration"] = {"protocol": "immutable_original_planned_v1",
            "registry_root": str(registry_root), "family_id": trial_id}
    run = ReproducibleRun(
        workspace,
        dataset_path,
        run_config=run_config,
        splits=splits.specification,
        seed=seed,
        workers=workers,
        code_files=_phase2_code_files(),
        dependency_lock_file=_phase2_dependency_lock_file(),
        resume=resume,
        dataset_verifier=verify_replay_dataset,
    )
    if dataset_report["dataset_fingerprint"] != run.spec["dataset_fingerprint"]:
        raise ValueError("loaded phase-2 dataset fingerprint changed before evaluation")
    trial_receipts = []
    if registry_root is not None:
        sources = {row["path"]: {"sha256": row["sha256"], "bytes": row["bytes"]}
                   for row in run.spec["code"]}
        if run.spec["dependency_lock"] is not None:
            sources["requirements.lock.txt"] = run.spec["dependency_lock"]
        plans = [(trial_id + ":baseline", {"strategy_config": normalized_config, "evaluation": "full_baseline"})]
        plans.extend((trial_id + ":task-" + str(task["candidate_index"]),
                      _task_params(task, normalized_config)) for task in tasks)
        trial_receipts = register_planned_trial_family(registry_root,
            experiment_name="futures_capture_phase2", sources=sources,
            dataset={"dataset_fingerprint": dataset_report["dataset_fingerprint"], "run_id": run.run_id},
            plans=[(identity, _json_safe(controls)) for identity, controls in plans],
            baseline={"strategy_config": normalized_config},
            split_policy={"specification": _json_safe(splits.specification),
                          "cost_calibration_as_of": profiles["calibration_scope"]["calibration_as_of"],
                          "independent_holdout_verified": False},
            resume=resume)
    mandatory_calls = 0
    baseline = run.baseline(normalized_config)
    if baseline is None:
        params = _params(normalized_config, dataset.funding, gap_policy=gap_policy)
        cohort_report = None
        if gap_policy is not None:
            from trading.capture_replay_cohorts import run_independent_cohorts
            cohort_report = run_independent_cohorts(indexed, all_times, params,
                dataset_fingerprint=dataset_report["dataset_fingerprint"],
                task_binding={"scope": "full_baseline"}, budget={"max_runs": 1})
            raw_baseline = cohort_report["reference_result"]
            if raw_baseline is None:
                raise ValueError("phase-2 cohort baseline was not evaluated")
        else:
            raw_baseline = simulate_fast(indexed, all_times, "FUTURES", False, params)
        baseline_stats = _normalized_phase2_stats(raw_baseline)
        baseline_stats = _validated_baseline_result(
            baseline_stats, indexed, tuple(all_times)
        )
        if cohort_report is not None:
            _validated_cohort_research(cohort_report, baseline_stats, indexed, tuple(all_times), params,
                dataset_fingerprint=dataset_report["dataset_fingerprint"],
                task_binding={"scope": "full_baseline"})
            baseline_stats = {**baseline_stats, "cohort_research": cohort_report}
        baseline = run.record_baseline(
            normalized_config,
            baseline_stats,
        )
        mandatory_calls += 1
    else:
        stored_stats = {key: value for key, value in baseline["result"].items()
                        if key != "cohort_research"}
        _validated_baseline_result(
            stored_stats, indexed, tuple(all_times)
        )
        if gap_policy is not None:
            _validated_cohort_research(baseline["result"].get("cohort_research"),
                stored_stats, indexed, tuple(all_times),
                _params(normalized_config, dataset.funding, gap_policy=gap_policy),
                dataset_fingerprint=dataset_report["dataset_fingerprint"],
                task_binding={"scope": "full_baseline"})
        elif baseline["result"].get("cohort_research") is not None:
            raise ValueError("legacy phase-2 baseline cannot assert unbound cohorts")

    records: dict[int, dict] = {}
    pending = []
    for task in tasks:
        index = task["candidate_index"]
        params = _task_params(task, normalized_config)
        checkpoint = run.checkpoint(index, params)
        if checkpoint is None:
            pending.append(task)
        else:
            records[index] = _phase2_record(checkpoint, task, indexed, cohort_context=cohort_context)
    if workers == 1:
        completed = (
            (task["candidate_index"], _run_task(
                indexed, dataset.funding, normalized_config, task, gap_policy=gap_policy,
                dataset_fingerprint=dataset_report["dataset_fingerprint"],
                **({"cohort_budget": {"max_runs": 1}} if gap_policy is not None else {})
            ))
            for task in pending
        )
        for index, record in completed:
            task = tasks[index]
            record = _phase2_record(record, task, indexed, cohort_context=cohort_context)
            run.record_checkpoint(index, _task_params(task, normalized_config), record)
            records[index] = record
            mandatory_calls += 1
    elif pending:
        with concurrent.futures.ProcessPoolExecutor(
            max_workers=workers,
            initializer=_worker_initialize,
            initargs=(str(_absolute_without_links(dataset_path, label="phase-2 worker dataset")), normalized_config),
        ) as executor:
            futures = {executor.submit(_worker_run, task,
                **({"cohort_budget": {"max_runs": 1}} if gap_policy is not None else {})): task for task in pending}
            for future in concurrent.futures.as_completed(futures):
                index, record = future.result()
                task = tasks[index]
                record = _phase2_record(record, task, indexed, cohort_context=cohort_context)
                run.record_checkpoint(index, _task_params(task, normalized_config), record)
                records[index] = record
                mandatory_calls += 1
    baseline_cohort_head = None
    cohort_invocation = None
    if gap_policy is not None:
        baseline_cohort_head, cohort_invocation = _advance_cohort_research(run, baseline, records,
            tasks, indexed, tuple(all_times), dataset.funding, normalized_config, gap_policy,
            dataset_report["dataset_fingerprint"], dataset_path, workers, continuation_policy, mandatory_calls)
    ordered = [records[index] for index in range(len(tasks))]
    candidate_fingerprint = canonical_evidence_sha256(normalized_config)
    validation_fragment_inputs = None
    validation_fragment = None
    validation_fragment_error = None
    try:
        validation_fragment_inputs = build_validation_fragment_inputs(
            ordered, cost_evidence, replay_symbols=indexed
        )
        validation_fragment = build_validation_promotion_fragment(
            strategy="FUTURES",
            run_id=run.run_id,
            dataset_fingerprint=dataset_report["dataset_fingerprint"],
            candidate_fingerprint=candidate_fingerprint,
            **validation_fragment_inputs,
        )
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        validation_fragment_error = f"{type(exc).__name__}: {str(exc)[:160]}"
    report = {
        "method": "mexc_futures_capture_phase2_v1",
        "strategy": "FUTURES",
        "run_id": run.run_id,
        "candidate_params": normalized_config,
        "candidate_fingerprint": candidate_fingerprint,
        "run_root": run.root,
        "replay_dataset_root": str(_absolute_without_links(Path(dataset_path), label="phase-2 dataset")),
        "config_evidence": config_evidence,
        "dataset": dataset_report,
        "splits": splits.specification,
        "cost_profiles": profiles,
        "baseline": baseline,
        "evaluations": ordered,
        "validation_cost_evidence": cost_evidence,
        "validation_promotion_fragment": validation_fragment,
        "validation_promotion_fragment_error": validation_fragment_error,
        "summary": _summary(
            ordered,
            profiles,
            runtime_parity_ready=bool(
                config_evidence.get("runtime_parity_ready", False)
            ),
        ),
        "research_only": True,
        "changes_runtime": False,
    }
    if trial_receipts:
        run._revalidate_sources()
        if verify_replay_dataset(dataset_path)["dataset_fingerprint"] != run.spec["dataset_fingerprint"]:
            raise ValueError("registered phase-2 dataset changed during evaluation")
        report["trial_registration"] = trial_receipts
    if gap_policy is not None:
        from trading.capture_replay_cohorts import METHOD
        report["cohort_research"] = {"method": METHOD,
            "reference_metrics_unchanged": True, "included_in_promotion_gates": False,
            "statistical_independence_verified": False,
            "all_evaluations_complete": all(row["cohort_research"]["complete"] for row in ordered),
            "baseline_complete": baseline_cohort_head["report"]["complete"],
            "baseline_head": baseline_cohort_head,
            "continuation_policy": run_config["cohort_continuation_policy"],
            "invocation": cohort_invocation,
            "campaign_examples_by_profile": {
                profile: [{"task": row["task"],
                    "complete_campaigns": row["cohort_research"]["aggregate"]["complete_campaigns"],
                    "cohorts": len(row["cohort_research"]["cohorts"]),
                    "remaining_timestamps": row["cohort_research"]["remaining_timestamps"]}
                    for row in ordered if row["task"]["cost_profile"] == profile]
                for profile in ("normal", "stressed")}}
    report = _json_safe(report)
    if report_output is not None:
        if gap_policy is not None:
            report["cohort_research"]["latest_heads"] = _publication_heads(run, report, tasks)
        _publish_phase2_report(report_output, report, run=run, tasks=tasks, resume=resume)
    return report


def _sync_phase2_output_directory(path: Path) -> None:
    directory = logical_path(io_path(path).resolve(strict=True), label="phase-2 directory")
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.LPVOID,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        create_file.restype = wintypes.HANDLE
        flush_file_buffers = kernel32.FlushFileBuffers
        flush_file_buffers.argtypes = [wintypes.HANDLE]
        flush_file_buffers.restype = wintypes.BOOL
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL

        handle = create_file(
            str(io_path(directory)),
            0x40000000,  # GENERIC_WRITE
            0x00000007,  # FILE_SHARE_READ | WRITE | DELETE
            None,
            3,  # OPEN_EXISTING
            0x02000000,  # FILE_FLAG_BACKUP_SEMANTICS
            None,
        )
        invalid_handle = ctypes.c_void_p(-1).value
        if not handle or int(handle) == invalid_handle:
            raise ctypes.WinError(ctypes.get_last_error())
        primary_error: BaseException | None = None
        try:
            if not flush_file_buffers(handle):
                raise ctypes.WinError(ctypes.get_last_error())
        except BaseException as exc:
            primary_error = exc
            raise
        finally:
            close_error: BaseException | None = None
            try:
                if not close_handle(handle):
                    close_error = ctypes.WinError(ctypes.get_last_error())
            except BaseException as exc:
                close_error = exc
            if close_error is not None:
                if primary_error is None:
                    raise close_error
                try:
                    primary_error.add_note(
                        "close phase-2 output directory after sync failure: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        return

    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    directory_fd = os.open(str(io_path(directory)), flags)
    primary_error = None
    try:
        os.fsync(directory_fd)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            os.close(directory_fd)
        except BaseException as close_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "close phase-2 output directory after sync failure: "
                    f"{type(close_error).__name__}: {close_error}"
                )
            except BaseException:
                pass


def _sync_phase2_publication_chain(path: Path, *, stop_at: Path | None = None) -> None:
    """Sync every changed namespace through the stable caller boundary."""
    directory = logical_path(io_path(path).resolve(strict=True), label="phase-2 directory")
    boundary = (logical_path(io_path(stop_at).resolve(strict=True), label="phase-2 boundary")
                if stop_at is not None else None)
    if boundary is not None and not directory.is_relative_to(boundary):
        raise ValueError("phase-2 durability boundary is outside output ancestry")
    for _depth in range(_MAX_DURABILITY_PARENT_DEPTH):
        _sync_phase2_output_directory(directory)
        if directory == boundary:
            return
        parent = directory.parent
        if parent == directory:
            return
        directory = parent
    raise ValueError("phase-2 output directory depth exceeds durability limit")


def _windows_phase2_publication_boundary(path: Path) -> tuple[Path, tuple[int, int]]:
    """Use an existing profile/first-level namespace, never bypass a failed flush.

    A non-admin Windows writer cannot flush C:\\ or C:\\Users. It never changes
    their existing profile reference. Custom drive/UNC locations must still pass
    their actual native barrier; creating a new first level requires root access.
    """
    anchor = Path(path.anchor)
    profile = Path.home().absolute()
    if profile != anchor and path.parent.is_relative_to(profile) and io_path(profile).is_dir():
        boundary = _absolute_without_links(profile, label="phase-2 profile boundary")
    else:
        relative = path.parent.relative_to(anchor)
        boundary = anchor / relative.parts[0] if relative.parts else anchor
    if boundary == anchor or not io_path(boundary).is_dir():
        # Check before mkdir so a denied root barrier cannot leave new root refs.
        _sync_phase2_output_directory(anchor)
        boundary = anchor
    boundary = _absolute_without_links(boundary, label="phase-2 durability boundary")
    identity = io_path(boundary).stat(follow_symlinks=False)
    if not stat.S_ISDIR(identity.st_mode):
        raise ValueError("phase-2 durability boundary must be a directory")
    return boundary, (identity.st_dev, identity.st_ino)


def _atomic_json(path: Path, payload: dict) -> None:
    encoded = (
        json.dumps(
            payload,
            indent=2,
            sort_keys=True,
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    path = _absolute_without_links(path, label="immutable JSON output path")
    boundary, boundary_identity = (
        _windows_phase2_publication_boundary(path) if os.name == "nt" else (None, None)
    )
    io_path(path.parent).mkdir(parents=True, exist_ok=True)
    path = _absolute_without_links(path, label="immutable JSON output path")
    if boundary is not None:
        current = io_path(boundary).stat(follow_symlinks=False)
        if (_is_linklike(boundary) or not stat.S_ISDIR(current.st_mode)
                or (current.st_dev, current.st_ino) != boundary_identity):
            raise ValueError("phase-2 durability boundary changed during parent creation")

    def existing_matches() -> bool:
        if not io_path(path).is_file() or _is_linklike(path):
            return False
        try:
            if io_path(path).stat().st_size != len(encoded):
                return False
            with io_path(path).open("rb") as handle:
                return handle.read(len(encoded) + 1) == encoded
        except OSError:
            return False

    def sync_publication() -> None:
        _sync_phase2_publication_chain(path.parent, stop_at=boundary)

    if io_path(path).exists():
        if existing_matches():
            sync_publication()
            return
        raise FileExistsError("immutable JSON output conflict")
    temporary = path.with_name(
        f".{path.name}.{os.getpid()}.{secrets.token_hex(8)}.tmp"
    )
    temporary_owned = False
    temporary_identity: tuple[int, int] | None = None
    primary_error: BaseException | None = None
    try:
        handle = io_path(temporary).open("xb")
        temporary_owned = True
        write_primary: BaseException | None = None
        try:
            temporary_stat = os.fstat(handle.fileno())
            temporary_identity = (temporary_stat.st_dev, temporary_stat.st_ino)
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException as exc:
            write_primary = exc
            raise
        finally:
            try:
                handle.close()
            except BaseException as close_error:
                if write_primary is None:
                    raise
                try:
                    write_primary.add_note(
                        "close phase-2 output temporary after write failure: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        try:
            os.link(io_path(temporary), io_path(path))
        except FileExistsError as exc:
            if existing_matches():
                sync_publication()
                return
            raise FileExistsError("immutable JSON output conflict") from exc
        sync_publication()
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        cleanup_error: BaseException | None = None
        same_generation = False
        if temporary_owned and temporary_identity is not None:
            try:
                current = io_path(temporary).stat(follow_symlinks=False)
                same_generation = (
                    stat.S_ISREG(current.st_mode)
                    and not _is_linklike(temporary)
                    and (current.st_dev, current.st_ino) == temporary_identity
                )
            except FileNotFoundError:
                pass
            except BaseException as exc:
                cleanup_error = exc
        if same_generation:
            try:
                io_path(temporary).unlink()
            except FileNotFoundError:
                pass
            except BaseException as exc:
                cleanup_error = exc
        if cleanup_error is not None:
            if primary_error is None:
                raise cleanup_error
            try:
                primary_error.add_note(
                    "phase-2 owned temporary cleanup failed: "
                    f"{type(cleanup_error).__name__}: {cleanup_error}"
                )
            except BaseException:
                pass


_PUBLICATION_MAX_REPORT_BYTES = 64 * 1024 * 1024
_PUBLICATION_HEAD_FIELDS = frozenset({"entity", "generation", "head_token",
    "base_evidence_sha256", "evidence_sha256"})


def _publication_family(report):
    if (type(report) is not dict or report.get("method") != "mexc_futures_capture_phase2_v1"
            or type(report.get("dataset")) is not dict):
        raise ValueError("invalid phase-2 report publication")
    family = {"run_id": report.get("run_id"),
              "dataset_fingerprint": report["dataset"].get("dataset_fingerprint")}
    for value in family.values():
        if (type(value) is not str or len(value) != 64
                or any(character not in "0123456789abcdef" for character in value)):
            raise ValueError("invalid phase-2 publication identity")
    return family


def _publication_head_vector(report):
    research = report.get("cohort_research")
    if research is None:
        return []
    heads = research.get("latest_heads") if type(research) is dict else None
    if type(heads) is not list or not 1 <= len(heads) <= 128:
        raise ValueError("phase-2 publication requires all bound cohort heads")
    entities = []
    for head in heads:
        if type(head) is not dict or set(head) != _PUBLICATION_HEAD_FIELDS:
            raise ValueError("invalid phase-2 publication head fields")
        entity = head["entity"]
        if entity != "baseline" and (type(entity) is not int or entity < 0):
            raise ValueError("invalid phase-2 publication entity")
        if type(head["generation"]) is not int or not 0 <= head["generation"] <= 256:
            raise ValueError("invalid phase-2 publication generation")
        for key in _PUBLICATION_HEAD_FIELDS - {"entity", "generation"}:
            value = head[key]
            if (type(value) is not str or len(value) != 64
                    or any(character not in "0123456789abcdef" for character in value)):
                raise ValueError("invalid phase-2 publication head binding")
        entities.append(entity)
    if entities != ["baseline", *range(len(heads) - 1)]:
        raise ValueError("phase-2 publication head roster differs")
    return heads


def _publication_heads(run, report, tasks, *, store=None):
    """Use the real run/store validators, including generation-zero evidence."""
    if (type(run) is not ReproducibleRun or _publication_family(report)["run_id"] != run.run_id
            or str(report.get("run_root")) != str(run.root)
            or report["dataset"]["dataset_fingerprint"] != run.spec["dataset_fingerprint"]):
        raise ValueError("phase-2 publication differs from its genuine run")
    run._revalidate_sources()
    if canonical_evidence_sha256(run.baseline(report["candidate_params"])) != canonical_evidence_sha256(report["baseline"]):
        raise ValueError("phase-2 publication reference changed")
    if report.get("cohort_research") is None:
        return []
    from tools.cohort_workspace import CohortContinuationStore
    store = store if store is not None else CohortContinuationStore(run)
    rows = report.get("evaluations")
    if type(rows) is not list or len(rows) != len(tasks):
        raise ValueError("phase-2 publication task roster changed")
    research = report["cohort_research"]
    heads = []
    for entity, task, row in [("baseline", None, None), *(
            (task["candidate_index"], task, row) for task, row in zip(tasks, rows))]:
        if task is not None and row["task"] != _json_safe({key: value for key, value in task.items() if key != "times"}):
            raise ValueError("phase-2 publication task identity changed")
        params = report["candidate_params"] if task is None else _task_params(task, report["candidate_params"])
        view = store.head(entity, params)
        expected = research["baseline_head"] if task is None else {
            **({key: value for key, value in view.items() if key != "report"}),
            "report": row["cohort_research"]}
        if canonical_evidence_sha256(view) != canonical_evidence_sha256(expected):
            raise ValueError("phase-2 publication is behind the current workspace head")
        if task is not None and view["generation"] > 0:
            if row.get("cohort_continuation") != {key: value for key, value in view.items() if key != "report"}:
                raise ValueError("phase-2 task publication head binding differs")
        heads.append({"entity": entity, **{key: view[key] for key in _PUBLICATION_HEAD_FIELDS - {"entity"}}})
    if (research["baseline_complete"] is not research["baseline_head"]["report"]["complete"]
            or research["all_evaluations_complete"] is not all(row["cohort_research"]["complete"] for row in rows)):
        raise ValueError("phase-2 publication completion differs from its bound reports")
    return heads


def _publication_read(path, *, maximum_bytes):
    path = _absolute_without_links(path, label="phase-2 published evidence")
    before = io_path(path).stat(follow_symlinks=False)
    # _atomic_json may leave its owned temporary hard-linked after a crash
    # immediately following os.link. Reads prove bytes/identity independently;
    # they neither trust nor remove any other link to that file object.
    if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= maximum_bytes:
        raise ValueError("invalid phase-2 published evidence size or type")
    identity = lambda value: (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns)
    with io_path(path).open("rb") as stream:
        opened = os.fstat(stream.fileno())
        if identity(opened) != identity(before):
            raise ValueError("phase-2 publication changed before read")
        raw = stream.read(maximum_bytes + 1)
        if identity(os.fstat(stream.fileno())) != identity(opened):
            raise ValueError("phase-2 publication changed during read")
    if len(raw) != before.st_size or identity(io_path(path).stat(follow_symlinks=False)) != identity(before):
        raise ValueError("phase-2 publication changed after read")
    _absolute_without_links(path, label="phase-2 published evidence")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate phase-2 publication key")
            result[key] = value
        return result

    def reject(_value):
        raise ValueError("nonfinite phase-2 publication")
    value = json.loads(raw, object_pairs_hook=unique, parse_constant=reject)
    if type(value) is not dict:
        raise ValueError("phase-2 publication must be an object")
    return value, raw


def _publication_paths(output):
    output = _absolute_without_links(output, label="phase-2 report output")
    directory = _absolute_without_links(output.with_name(output.name + ".research"),
        label="phase-2 report publications")
    return output, directory, directory / "latest.json"


class Phase2PublicationBusy(OSError):
    """Another process holds the native publication lock."""


@contextmanager
def _publication_lock(directory, *, existing_only=False):
    """Coordinate publication or read an existing generation without write access."""
    if not existing_only:
        boundary = _windows_phase2_publication_boundary(directory / "latest.json")[0] if os.name == "nt" else None
        io_path(directory).mkdir(parents=True, exist_ok=True)
        _absolute_without_links(directory, label="phase-2 publication namespace")
        _sync_phase2_publication_chain(directory, stop_at=boundary)
    path = _absolute_without_links(directory / "publication.lock", label="phase-2 publication lock")
    if existing_only:
        try:
            stream = io_path(path).open("rb")
        except FileNotFoundError as exc:
            raise ValueError("observed SIM started trial has no publication lock") from exc
    else:
        try:
            stream = io_path(path).open("xb")
        except FileExistsError:
            stream = io_path(path).open("r+b")
    locked = False
    try:
        info = os.fstat(stream.fileno())
        current = io_path(path).stat(follow_symlinks=False)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 1
                or (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino)):
            raise ValueError("phase-2 publication lock generation changed")
        _absolute_without_links(path, label="phase-2 publication lock")
        stream.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                lock_mode = fcntl.LOCK_SH if existing_only else fcntl.LOCK_EX
                fcntl.flock(stream.fileno(), lock_mode | fcntl.LOCK_NB)
        except OSError as exc:
            import errno

            if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                raise Phase2PublicationBusy(exc.errno, "phase-2 publication lock is busy") from exc
            raise
        locked = True
        if existing_only:
            current = io_path(path).stat(follow_symlinks=False)
            if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
                raise ValueError("phase-2 publication lock generation changed")
        yield (info.st_dev, info.st_ino)
    finally:
        try:
            if locked:
                if os.name == "nt":
                    import msvcrt
                    stream.seek(0)
                    msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
        finally:
            stream.close()


def _read_phase2_latest(output):
    _output, directory, latest = _publication_paths(output)
    value, _raw = _publication_read(latest, maximum_bytes=128 * 1024)
    fields = {"schema_version", "kind", "run_id", "dataset_fingerprint", "report_sha256",
        "report_filename", "latest_heads", "original_report_sha256"}
    digest = value.get("report_sha256")
    if (set(value) != fields or type(value["schema_version"]) is not int or value["schema_version"] != 1
            or value["kind"] != "phase2_research_publication_v1" or type(digest) is not str
            or len(digest) != 64 or any(character not in "0123456789abcdef" for character in digest)
            or value["report_filename"] != digest + ".json"):
        raise ValueError("invalid phase-2 latest publication")
    path = directory / value["report_filename"]
    report, raw = _publication_read(path, maximum_bytes=_PUBLICATION_MAX_REPORT_BYTES)
    if (_publication_family(report) != {key: value[key] for key in ("run_id", "dataset_fingerprint")}
            or hashlib.sha256(raw).hexdigest() != digest or _publication_head_vector(report) != value["latest_heads"]):
        raise ValueError("phase-2 latest report binding differs")
    original, original_raw = _publication_read(_output, maximum_bytes=_PUBLICATION_MAX_REPORT_BYTES)
    if (hashlib.sha256(original_raw).hexdigest() != value["original_report_sha256"]
            or _publication_family(original) != _publication_family(report)):
        raise ValueError("phase-2 original report binding differs")
    return {"output": str(path), "latest": str(latest), "report_sha256": digest, "report": report}


def _encode_phase2_report(report):
    encoded = (json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
    if len(encoded) > _PUBLICATION_MAX_REPORT_BYTES:
        raise ValueError("phase-2 report publication byte budget exceeded")
    return encoded


def _publish_phase2_report(output, report, *, run, tasks, resume):
    """Preserve the first report and publish monotone, content-bound successors."""
    output, directory, latest = _publication_paths(output)
    family = _publication_family(report)
    from tools.cohort_workspace import CohortContinuationStore
    store = CohortContinuationStore(run)
    with _publication_lock(directory):
        heads = _publication_heads(run, report, tasks, store=store)
        if heads != _publication_head_vector(report):
            raise ValueError("phase-2 report omits its current bound heads")
        original_exists = io_path(output).exists()
        if original_exists:
            original, _raw = _publication_read(output, maximum_bytes=_PUBLICATION_MAX_REPORT_BYTES)
            if _publication_family(original) != family:
                raise ValueError("phase-2 output belongs to another run or dataset")
        encoded = None
        if not original_exists or not resume:
            encoded = _encode_phase2_report(report)
            _atomic_json(output, report)
        _original, original_raw = _publication_read(output, maximum_bytes=_PUBLICATION_MAX_REPORT_BYTES)
        original_digest = hashlib.sha256(original_raw).hexdigest()
        previous = _read_phase2_latest(output) if io_path(latest).exists() else None
        if previous is not None:
            if _publication_family(previous["report"]) != family:
                raise ValueError("phase-2 latest belongs to another run or dataset")
            old = _publication_head_vector(previous["report"])
            if len(old) != len(heads):
                raise ValueError("phase-2 latest head roster changed")
            for before, after in zip(old, heads):
                if (before["entity"] != after["entity"] or before["generation"] > after["generation"]
                        or (before["generation"] == after["generation"] and before != after)
                        or before["base_evidence_sha256"] != after["base_evidence_sha256"]):
                    raise ValueError("stale or conflicting phase-2 publication")
            if old == heads:
                # Latest names the last confirmed research head, not each
                # invocation's diagnostics. Reuse it without orphan reports.
                boundary = _windows_phase2_publication_boundary(latest)[0] if os.name == "nt" else None
                _sync_phase2_publication_chain(directory, stop_at=boundary)
                if heads != _publication_heads(run, report, tasks, store=store):
                    raise ValueError("phase-2 workspace advanced during report publication")
                run._revalidate_sources()
                return previous
        if encoded is None:
            encoded = _encode_phase2_report(report)
        digest = hashlib.sha256(encoded).hexdigest()
        destination = directory / (digest + ".json")
        _atomic_json(destination, report)
        _value, actual = _publication_read(destination, maximum_bytes=_PUBLICATION_MAX_REPORT_BYTES)
        if actual != encoded:
            raise ValueError("phase-2 exported report bytes differ")
        if heads != _publication_heads(run, report, tasks, store=store):
            raise ValueError("phase-2 workspace advanced during report publication")
        pointer = {"schema_version": 1, "kind": "phase2_research_publication_v1", **family,
            "report_sha256": digest, "report_filename": destination.name, "latest_heads": heads,
            "original_report_sha256": original_digest}
        # Same-directory replace is protected by the OS lock; immutable report
        # bytes are durable first. Reuse the strict phase-2 namespace barriers.
        temporary = directory / (".latest." + secrets.token_hex(16) + ".json")
        temporary_identity = None
        try:
            _atomic_json(temporary, pointer)
            info = io_path(temporary).stat(follow_symlinks=False)
            temporary_identity = (info.st_dev, info.st_ino)
            _absolute_without_links(latest, label="phase-2 latest publication")
            os.replace(io_path(temporary), io_path(latest))
            temporary_identity = None
            boundary = _windows_phase2_publication_boundary(latest)[0] if os.name == "nt" else None
            _sync_phase2_publication_chain(directory, stop_at=boundary)
            run._revalidate_sources()
        finally:
            if temporary_identity is not None:
                try:
                    info = io_path(temporary).stat(follow_symlinks=False)
                    if (not _is_linklike(temporary) and stat.S_ISREG(info.st_mode)
                            and (info.st_dev, info.st_ino) == temporary_identity):
                        io_path(temporary).unlink()
                except FileNotFoundError:
                    pass
        return _read_phase2_latest(output)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    evidence = sub.add_parser(
        "cost-evidence", help="read-only aggregate SIM-TCA and markouts"
    )
    evidence.add_argument("--runtime-root", type=Path, required=True)
    evidence.add_argument("--json-output", type=Path, required=True)
    evidence.add_argument("--bot", choices=("SPOT", "TREND", "FUTURES", "FUTREND", "CROSS"))
    evidence.add_argument("--venue")
    evidence.add_argument("--symbol", action="append", help="exact venue symbol (repeat to select a cohort)")
    evidence.add_argument("--market-type", choices=("spot", "swap"))
    evidence.add_argument("--calibration-as-of", help="explicit UTC cutoff, e.g. 2026-08-13T00:00:00Z")

    run_parser = sub.add_parser(
        "run", help="run or resume immutable phase-2 replay validation"
    )
    run_parser.add_argument("--dataset", type=Path, required=True)
    config_group = run_parser.add_mutually_exclusive_group(required=True)
    config_group.add_argument("--config", type=Path)
    config_group.add_argument("--runtime-config", type=Path)
    run_parser.add_argument("--cost-evidence", type=Path, required=True)
    run_parser.add_argument("--workspace", type=Path, required=True)
    run_parser.add_argument("--json-output", type=Path, required=True)
    run_parser.add_argument("--seed", type=int, default=20260813)
    run_parser.add_argument("--workers", type=_positive_int, default=4)
    run_parser.add_argument("--walk-forward-steps", type=_positive_int, default=4)
    run_parser.add_argument("--embargo-bars", type=_positive_int, default=24)
    run_parser.add_argument("--resume", action="store_true")
    run_parser.add_argument("--publish-ui-status", type=Path, metavar="ROOT",
        help="publish this confirmed research report for the explicit local project UI")
    run_parser.add_argument("--cohort-max-runs", type=int, default=64,
        help="global optional cohort calls per invocation; completed checkpoints are reused")
    run_parser.add_argument("--cohort-max-input-work", type=int,
        help="global optional cohort work limit; default covers at least the largest pending suffix")
    run_parser.add_argument("--cohort-max-seconds", type=float, default=60.0,
        help="cooperative time limit for optional cohort continuation")
    from tools.simulation_workspace import validate_trial_registry_options
    run_parser.add_argument("--registry-root", type=Path, required=True,
        help="explicit existing offline project with an experiment registry")
    run_parser.add_argument("--trial-id", required=True,
        help="immutable planned family id; reuse the same id only with --resume")
    args = parser.parse_args(argv)
    if args.command == "cost-evidence":
        payload = collect_sim_cost_evidence(
            args.runtime_root, bot_name=args.bot, venue=args.venue,
            market_type=args.market_type, calibration_as_of=args.calibration_as_of,
            **({"symbols": args.symbol} if args.symbol is not None else {}),
        )
        output = _absolute_without_links(args.json_output, label="phase-2 JSON output")
        _atomic_json(output, payload)
        print(json.dumps({
            "classification": payload["readiness"]["classification"],
            "evidence_sha256": payload["evidence_sha256"],
            "output": str(output),
        }, sort_keys=True))
        return 0
    if not 1 <= args.workers <= 32:
        parser.error("--workers must be between 1 and 32")
    validate_trial_registry_options(args.registry_root, args.trial_id)
    if args.walk_forward_steps < 2 or args.walk_forward_steps > 12:
        parser.error("--walk-forward-steps must be between 2 and 12")
    if args.runtime_config is not None:
        strategy_config, config_evidence = _load_runtime_replay_config(
            args.runtime_config
        )
    else:
        strategy_config, config_evidence = _load_research_replay_config(
            args.config
        )
    report = run_phase2(
        args.dataset,
        strategy_config,
        load_cost_evidence(args.cost_evidence),
        args.workspace,
        seed=args.seed,
        workers=args.workers,
        resume=args.resume,
        walk_forward_steps=args.walk_forward_steps,
        embargo_bars=args.embargo_bars,
        config_evidence=config_evidence,
        registry_root=args.registry_root, trial_id=args.trial_id,
        cohort_continuation_budget={"max_runs": args.cohort_max_runs,
            "max_input_work": args.cohort_max_input_work, "max_seconds": args.cohort_max_seconds},
        report_output=args.json_output,
    )
    publication = _read_phase2_latest(args.json_output)
    if _publication_family(publication["report"]) != _publication_family(report):
        raise ValueError("phase-2 latest publication changed to another run")
    response = {
        "classification": publication["report"]["summary"]["classification"],
        "run_id": report["run_id"],
        "output": publication["output"], "latest": publication["latest"],
        "original_output": str(_publication_paths(args.json_output)[0]),
        "report_sha256": publication["report_sha256"],
    }
    if args.publish_ui_status is not None:
        try:
            from trading.training_status import publish_capture_research_ui_status
            publish_capture_research_ui_status(args.publish_ui_status,
                report=publication["report"], report_sha256=publication["report_sha256"])
            response["ui_status_published"] = True
        except Exception:
            response["ui_status_published"] = False
    print(json.dumps(response, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
