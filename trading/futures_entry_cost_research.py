"""Prospective registration for the fixed FUTURES SIM entry cost comparison."""

import ast
from datetime import datetime, timedelta, timezone
from fractions import Fraction
from hashlib import sha256
import json
import math
from pathlib import Path
import sys
from types import FunctionType


MAX_HALF_SPREAD_BPS = 5.0
PURGE = timedelta(days=8)
MIN_HOLDOUT = timedelta(days=30)

_ROLE_SOURCES = {
    "open_trade": ("core.futures_bot_scan", "FuturesScanMixin._try_open_trade"),
    "candidate_emit": ("trading.expectancy_telemetry", "emit_expectancy_candidate"),
    "candidate_commit": ("core.database", "save_expectancy_candidate"),
    "prefill": ("trading.expectancy_telemetry", "capture_prefill_feature_observation"),
    "state_tca_finalize": ("core.futures_bot", "FuturesBot._finalize_simulated_entry_tca"),
    "tca_capture": ("trading.candidate_microstructure", "capture_simulated_entry_tca"),
    "tca_commit": ("core.database", "persist_simulated_entry_tca_bundle"),
    "full_close": ("core.futures_bot_exits", "FuturesExitsMixin._execute_full_close"),
    "partial_close": ("trading.futures_partial_exit_policy", "execute_futures_partial_tp"),
    "full_recovery": ("core.futures_bot_reconcile", "FuturesReconcileMixin._record_offline_close"),
    "partial_recovery": ("core.futures_bot_exits", "FuturesExitsMixin._retry_pending_partial_accounting"),
    "trade_commit": ("core.database", "save_trade_db"),
    "exit_monitor": ("core.futures_bot_exits", "FuturesExitsMixin._check_position_exits"),
    "partial_dispatch": ("core.futures_bot_exits", "FuturesExitsMixin._execute_partial_tp"),
    "ticker_get": ("bot_utils.ticker_cache", "TickerCache.get"),
    "launcher_close": ("launcher.core.positions", "_direct_close_remaining_futures"),
}
_CODEC_PATH = "trading/loaded_code_identity.py"


def _baseline_roles(source_root, files, *, require_manifest_codec):
    from trading import loaded_code_identity
    from trading.cross_retention_baseline_roles import _function_code
    from trading.file_paths import checked_path
    from trading.futures_sim_entry_build import _bounded_bytes, _source_roles

    if sys.version_info[:3] != (3, 12, 10) or sys.flags.optimize:
        raise ValueError("FUTURES role fingerprints require unoptimized Python 3.12.10")
    manifest = {row["path"]: row for row in files}
    root = checked_path(source_root, label="frozen FUTURES baseline source")

    def source_bytes(relative):
        record = manifest.get(relative)
        if record is None:
            raise ValueError("FUTURES baseline manifest lacks the source for " + relative)
        path = checked_path(root / relative, label="frozen FUTURES role source")
        raw = _bounded_bytes(path, 2 * 1024 * 1024)
        if len(raw) != record["bytes"] or sha256(raw).hexdigest() != record["sha256"]:
            raise ValueError("FUTURES baseline source differs from its manifest")
        return raw

    if require_manifest_codec or _CODEC_PATH in manifest:
        if source_bytes(_CODEC_PATH) != Path(loaded_code_identity.__file__).read_bytes():
            raise ValueError("running FUTURES role codec differs from the baseline")
    modules, roles = {}, {}
    for role, (module, qualname) in _ROLE_SOURCES.items():
        relative = module.replace(".", "/") + ".py"
        if module not in modules:
            modules[module] = _source_roles(source_bytes(relative), relative)
        compiled, signatures = modules[module]
        code = _function_code(compiled, qualname)
        signature = signatures[(code.co_firstlineno, code.co_name)]
        defaults = tuple(ast.literal_eval(value) for value in signature.defaults) or None
        function = FunctionType(code, {"__name__": module}, argdefs=defaults)
        function.__kwdefaults__ = {
            name.arg: ast.literal_eval(value)
            for name, value in zip(signature.kwonlyargs, signature.kw_defaults, strict=True)
            if value is not None
        } or None
        roles[role] = loaded_code_identity.freeze_function(function).sha256
    return roles


def keep_entry(bid, ask):
    """Compare the round-trip decimal BBO against the inclusive half-spread limit."""
    if type(bid) not in (int, float) or type(ask) not in (int, float):
        return False
    try:
        bid, ask = Fraction(str(bid)), Fraction(str(ask))
    except ValueError:
        return False
    limit = Fraction(str(MAX_HALF_SPREAD_BPS))
    return 0 < bid < ask and 10_000 * (ask - bid) <= limit * (ask + bid)


def entry_arrival_time_proven(source_ms, receipt_ms, fill_ms):
    """Use the same arrival time bounds for the prospective filter and journal reader."""
    if any(type(value) not in (int, float) or not math.isfinite(value)
           for value in (source_ms, receipt_ms, fill_ms)):
        return False
    return (0 < source_ms <= receipt_ms <= fill_ms
            and receipt_ms - source_ms <= 30_000 and fill_ms - receipt_ms <= 1000)


def research_entry_cost_decision(book, *, receipt_ms, would_fill_ms, side, amount):
    """Evaluate the arrival already read by the SIM caller, before any fill is committed."""
    from trading.execution_quality import build_arrival_tca

    if book is None or not entry_arrival_time_proven(book.get("timestamp"), receipt_ms, would_fill_ms):
        return "entry_cost_research_arrival_unqualified", None
    try:
        arrival = build_arrival_tca(book, side=side, amount=amount, local_time_ms=int(receipt_ms))
    except (ValueError, TypeError, OverflowError):
        return "entry_cost_research_arrival_unqualified", None
    if arrival.book_age_ms is None:
        return "entry_cost_research_arrival_unqualified", None
    accepted = keep_entry(arrival.bid, arrival.ask)
    return (None if accepted else "entry_cost_research_spread_veto"), arrival.spread_bps


def _utc(value):
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("entry cost study requires explicit timezones")
    return value.astimezone(timezone.utc)


def register_plan(registry_root, trial_id, *, baseline_manifest, development_cutoff,
                  holdout_start, holdout_end, cohort, baseline_source_root=None, resume=False):
    from tools.simulation_workspace import register_planned_trial_family
    from tools.update_deploy_manifest import _manifest_build_id
    from trading.capture_research_training import _sources
    from trading.futures_sim_entry_build import _bounded_bytes
    from trading.observed_futures_sim_training import _observed_sources

    cutoff, start, end = map(_utc, (development_cutoff, holdout_start, holdout_end))
    if (start - cutoff < PURGE or end - start < MIN_HOLDOUT
            or start != start.replace(hour=0, minute=0, second=0, microsecond=0)
            or end != end.replace(hour=0, minute=0, second=0, microsecond=0)):
        raise ValueError("holdout requires whole UTC days, eight days of separation and at least thirty days")
    if not resume and start <= datetime.now(timezone.utc):
        raise ValueError("a new entry cost trial requires a future holdout")
    if cohort not in ("laboratory", "operating_sim"):
        raise ValueError("entry cost study requires an explicit evidence cohort")

    raw = _bounded_bytes(Path(baseline_manifest), 262144)
    manifest = json.loads(raw)
    files = manifest["files"]
    paths = {row["path"] for row in files}
    if (manifest["file_count"] != len(files)
            or not 1 <= len(paths) == len(files)
            or manifest["build_id"] != _manifest_build_id(files)):
        raise ValueError("entry cost baseline manifest identity does not match its records")
    if cohort == "operating_sim" and not {"trading/futures_sim_entry_build.py",
                                          "trading/futures_sim_close_build.py"} <= paths:
        raise ValueError("entry cost operating baseline lacks observed execution producers")
    if cohort == "operating_sim" and baseline_source_root is None:
        raise ValueError("entry cost operating baseline requires frozen role sources")
    manifest_sha256 = sha256(raw).hexdigest()
    scope = dict(bot_name="FUTURES", mode="SIM", venue="mexc", market_type="swap")
    root = Path(__file__).resolve().parents[1]
    sources = {**_observed_sources(), **_sources({
        "trading/futures_entry_cost_research.py": root / "trading/futures_entry_cost_research.py",
        "core/clock.py": root / "core/clock.py",
        "trading/candidate_microstructure.py": root / "trading/candidate_microstructure.py",
        "trading/original_persistence_receipts.py": root / "trading/original_persistence_receipts.py",
        "tools/futures_entry_cost_evaluate.py": root / "tools/futures_entry_cost_evaluate.py",
        "trading/observed_futures_sim_prediction.py": root / "trading/observed_futures_sim_prediction.py",
        "tools/simulation_workspace.py": root / "tools/simulation_workspace.py",
        "trading/experiment_registry.py": root / "trading/experiment_registry.py",
        "trading/experiment_registry_contract.py": root / "trading/experiment_registry_contract.py",
    })}
    baseline = dict(policy="original_executed_futures_entries",
                    deploy_build_id=manifest["build_id"], deploy_manifest_sha256=manifest_sha256,
                    identity_basis="supplied_manifest_bytes", operating_scope_verified=False)
    if baseline_source_root is not None:
        baseline["loaded_roles"] = _baseline_roles(
            baseline_source_root, files, require_manifest_codec=cohort == "operating_sim")
        sources.update(_sources({name: root / name for name in (
            _CODEC_PATH, "trading/cross_retention_baseline_roles.py",
        )}))
    split = dict(development_cutoff=cutoff.isoformat(), holdout_start=start.isoformat(),
                 holdout_end_exclusive=end.isoformat(), cohort_clock="prefill_through_fill_utc_day",
                 purge_seconds=int(PURGE.total_seconds()), min_valid_days=30,
                 min_independent_positions=300, training_min=1000, test_min=200)
    receipts = register_planned_trial_family(
        registry_root, experiment_name="observed_futures_sim_entry_cost",
        sources=sources, dataset={**scope, "basis": "future_observed_positions", "cohort": cohort,
                                  "holdout_content_bound": False},
        baseline=baseline, split_policy=split, resume=resume, prospective_before=start, plans=(
            (trial_id + ".baseline", dict(policy="as_executed")),
            (trial_id + ".spread5", dict(policy="max_pre_fill_half_spread",
                 max_half_spread_bps=MAX_HALF_SPREAD_BPS, spread_observation="verified_pre_fill_arrival_bbo_spread",
                 comparison_arithmetic="round_trip_decimal_bbo",
                 missing_observation="unqualified", estimand="paired_executed_entry_screening")),
        ))
    return dict(kind="futures_sim_entry_cost_plan_v1", scope=scope, baseline=baseline, cohort=cohort,
                split_policy=split, max_half_spread_bps=MAX_HALF_SPREAD_BPS,
                trial_registrations=receipts, holdout_content_bound=False,
                research_only=True, promotion_eligible=False)
