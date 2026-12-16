"""Operator CLI for fail-closed profit research; never places orders."""
from __future__ import annotations

import argparse
import json
import math
import re
import sys
from contextlib import ExitStack, contextmanager
from datetime import datetime
from pathlib import Path

sys.dont_write_bytecode = True
if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from launcher.tool_processes import guard_tool_entrypoint  # noqa: E402

guard_tool_entrypoint(__file__, __name__)

from trading.profit_research_runner import (  # noqa: E402
    _absolute_without_links,
    _real_project_root,
    build_carry_preview,
    build_research_status,
    check_promotion,
    register_experiment_trial,
    train_expectancy_candidate,
)
from trading.research_experiment_suite import (  # noqa: E402
    EXPERIMENT_CATALOG,
    build_ohlcv_archive_inventory,
    export_immutable_experiment_bundle,
    import_immutable_experiment_bundle,
    prune_experiment_bundle_staging,
    prune_ohlcv_archive_blobs,
    run_research_experiments,
    verify_immutable_experiment_bundle,
    verify_immutable_experiment_report,
    write_immutable_experiment_report,
    write_immutable_research_report,
)

from tools.simulation_workspace import validate_trial_registry_options  # noqa: E402

RESEARCH_JSON_MAX_BYTES = 4 * 1024 * 1024


def _reject_json_constant(value: str):
    raise ValueError(f"non-finite JSON constant is not allowed: {value}")


def _strict_json_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key is not allowed")
        result[key] = value
    return result


def _require_finite_json(value) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("JSON input must contain finite JSON values")
    if isinstance(value, dict):
        for item in value.values():
            _require_finite_json(item)
    elif isinstance(value, list):
        for item in value:
            _require_finite_json(item)


def _json_file(path: str) -> dict:
    try:
        requested = _absolute_without_links(Path(path), label="JSON input")
    except ValueError as exc:
        raise ValueError("JSON input must be a real file without links") from exc
    if not requested.is_file():
        raise ValueError("JSON input must be a real file without links")
    try:
        with requested.open("rb") as handle:
            raw = handle.read(RESEARCH_JSON_MAX_BYTES + 1)
    except OSError as exc:
        raise ValueError("JSON input must be a readable real file") from exc
    if len(raw) > RESEARCH_JSON_MAX_BYTES:
        raise ValueError(
            f"JSON input exceeds size limit ({RESEARCH_JSON_MAX_BYTES} bytes)"
        )
    payload = json.loads(
        raw.decode("utf-8-sig"),
        parse_constant=_reject_json_constant,
        object_pairs_hook=_strict_json_object,
    )
    _require_finite_json(payload)
    if not isinstance(payload, dict):
        raise ValueError("JSON input must be an object")
    return payload


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


def _nonnegative_int(value: str) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be nonnegative")
    return parsed


def _finite_float(value: str, *, positive: bool) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise argparse.ArgumentTypeError("must be a finite number") from exc
    if not math.isfinite(parsed):
        raise argparse.ArgumentTypeError("must be a finite number")
    if positive and parsed <= 0.0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    if not positive and parsed < 0.0:
        raise argparse.ArgumentTypeError("must be nonnegative")
    return parsed


def _positive_float(value: str) -> float:
    return _finite_float(value, positive=True)


def _nonnegative_float(value: str) -> float:
    return _finite_float(value, positive=False)


def _archive_age_hours(value: str) -> float:
    parsed = _positive_float(value)
    if parsed < 24.0:
        raise argparse.ArgumentTypeError("must be at least 24 hours")
    return parsed


def _print(payload: dict) -> None:
    print(json.dumps(payload, default=str, sort_keys=True, indent=2, allow_nan=False))


def _write_report(root: Path, payload: dict) -> Path:
    return write_immutable_research_report(root, payload, report_kind="status")



def _original_futrend_options(args):
    """Admit an explicit offline original corpus before opening any segment."""
    values = (args.original_segment, args.original_as_of, args.original_venue,
              args.original_cost_policy, args.original_account_scope, args.original_finance_snapshot)
    if all(value is None for value in values):
        return None
    if (any(value is None for value in values[:4])
            or str(args.bot).strip().upper() != "FUTREND"):
        raise ValueError("original corpus requires FUTREND and segment/as-of/venue/cost-policy together")
    if not 1 <= len(args.original_segment) <= 128:
        raise ValueError("original corpus requires 1..128 explicit receipt segments")
    from trading import original_futrend_training as original
    scope = original._scope(dict(bot="FUTREND", mode=args.mode.upper(),
        venue=args.original_venue, market_type="swap", account_scope=args.original_account_scope))
    as_of = original._utc(args.original_as_of)
    if (args.original_cost_policy == 'native_closed_receipt_pit_v1'
            and (scope['venue'] != 'mexc' or scope['account_scope'] is None)):
        raise ValueError('native closed PIT requires an explicit actual MEXC account scope')
    if (scope["mode"] == "LIVE") != (args.original_cost_policy in (
            "private_account_payments_v1", "private_position_payments_v2", "native_closed_receipt_pit_v1")):
        raise ValueError("original corpus cost policy is incompatible with its native mode")
    finance = None
    if args.original_cost_policy == "native_closed_receipt_pit_v1":
        from tools.original_futrend_train import _checked_live_finance_snapshot

        finance = _checked_live_finance_snapshot(args.original_finance_snapshot)
    elif args.original_finance_snapshot is not None:
        raise ValueError("original finance snapshot requires native closed LIVE finance policy")
    return {"segments": tuple(args.original_segment), "scope": scope,
            "as_of": as_of, "cost_policy": args.original_cost_policy, "finance": finance}


@contextmanager
def _original_futrend_snapshots(options, registry_root):
    """Use the original trainer's read-only snapshot/endpoint-identity pattern.

    These are explicit caller snapshots, not complete namespace admission or an
    atomic filesystem/whole-account snapshot. The Suite reads the handles once.
    """
    import stat
    from tools.original_futrend_train import (
        _open_receipt_snapshot, _require_live_receipt_separation, _require_live_registry_separation,
    )
    from trading.file_paths import checked_path, io_path
    segments = tuple(checked_path(path, label="original receipt segment")
                     for path in options["segments"])
    finance = options.get("finance")
    inputs = segments if finance is None else (*segments, finance)
    registry = checked_path(registry_root, label="original research registry")
    database = checked_path(registry / "data" / "trading_bot.db", label="original research registry database")
    live = options.get("scope", {}).get("mode") == "LIVE"
    if live:
        _require_live_registry_separation(database)
        _require_live_receipt_separation(segments)
    identities = []
    for path in inputs:
        info = io_path(path).stat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not info.st_ino:
            raise ValueError("original receipt segment must be a regular unaliased identifiable file")
        if path == database:
            raise ValueError("original receipts and the writable trial registry must be separate")
        identities.append((info.st_dev, info.st_ino))
    if len(set(identities)) != len(identities):
        raise ValueError("original receipt segment identity repeats")
    if io_path(database).exists():
        info = io_path(database).stat()
        if (info.st_dev, info.st_ino) in identities:
            raise ValueError("original receipts and the writable trial registry must be separate")

    def recheck():
        for path, identity in zip(inputs, identities, strict=True):
            info = io_path(checked_path(path, label="original research input")).stat()
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or (info.st_dev, info.st_ino) != identity):
                raise ValueError("original receipt segment was replaced during research")

    with ExitStack() as stack:
        connections = tuple(stack.enter_context(_open_receipt_snapshot(path, live=live)) for path in segments)
        recheck()
        yield connections, recheck
        recheck()


def _booked_timestamp(value: str) -> datetime:
    if re.search(r"[.,][0-9]{7}", value):
        raise argparse.ArgumentTypeError("booked PnL timestamps support at most six fractional digits")
    return datetime.fromisoformat(value)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Inspect and run research-only profit components. No command places "
            "orders or automatically deploys a model."
        )
    )
    parser.add_argument(
        "--root", type=Path, default=Path(__file__).resolve().parents[1]
    )
    sub = parser.add_subparsers(dest="command", required=True)

    cross = sub.add_parser("observed-cross-sim", help="read-only CROSS SIM booking and execution coverage")
    cross.add_argument("--venue", required=True)
    cross.add_argument("--as-of", type=_booked_timestamp, required=True,
                       help="cutoff for booking and entry witnesses, ISO timestamp with timezone")
    cross.add_argument("--slot-start", type=_booked_timestamp, help="inclusive UTC slot window start")
    cross.add_argument("--slot-end", type=_booked_timestamp, help="exclusive UTC slot window end")
    cross.add_argument("--closed-slot-cash", action="store_true", help="verify booked net for whole closed SIM slots")
    cross.add_argument("--marked-slot-net", action="store_true", help="reconcile marked CROSS SIM slots on an explicit window")

    cross_ready = sub.add_parser("observed-cross-sim-readiness", help="check grouped CROSS SIM inputs for research")
    cross_ready.add_argument("--venue", required=True)
    cross_ready.add_argument("--strategy", choices=("baseline", "retention_buffer3"), required=True)
    cross_ready.add_argument("--manifest-sha256", required=True)
    cross_ready.add_argument("--as-of", type=_booked_timestamp, required=True)
    cross_ready.add_argument("--slot-start", type=_booked_timestamp, required=True)
    cross_ready.add_argument("--slot-end", type=_booked_timestamp, required=True)
    cross_ready.add_argument("--slot-interval-seconds", type=_positive_int, required=True)
    cross_fit = sub.add_parser("observed-cross-sim-fit", parents=[cross_ready], add_help=False,
                               help="run one registered fit for a ready CROSS SIM research stand")
    cross_fit.add_argument("--registry-root", type=Path, required=True)
    cross_fit.add_argument("--output-root", type=Path, required=True)
    cross_fit.add_argument("--training-stand-sha256", required=True)
    cross_worker = sub.add_parser("observed-cross-sim-worker", help="poll snapshots and fit only qualified CROSS SIM stands")
    cross_worker.add_argument("--enable", action="store_true", required=True)
    cross_worker.add_argument("--local-journal", action="store_true", help="read the installation journal under --root")
    cross_worker.add_argument("--workspace", type=Path, help="private local workspace for a temporary SQLite copy")
    cross_worker.add_argument("--venue", required=True)
    cross_worker.add_argument("--strategy", choices=("baseline", "retention_buffer3"), required=True)
    cross_worker.add_argument("--manifest-sha256", required=True)
    cross_worker.add_argument("--registry-root", type=Path, required=True)
    cross_worker.add_argument("--output-root", type=Path, required=True)
    cross_worker.add_argument("--slot-interval-seconds", type=_positive_int, required=True)
    cross_worker.add_argument("--lookback-slots", type=_positive_int, default=2000)
    cross_worker.add_argument("--poll-seconds", type=_positive_int, default=60)
    cross_worker.add_argument("--once", action="store_true")

    status = sub.add_parser("status", help="read-only readiness and data report")
    status.add_argument("--minimum-cost-samples", type=_positive_int, default=50)
    status.add_argument("--minimum-expectancy-rows", type=_positive_int, default=1200)
    status.add_argument("--booked-from", type=_booked_timestamp,
                        help="inclusive terminal close for booked PnL, as an ISO timestamp with timezone")
    status.add_argument("--booked-until", type=_booked_timestamp,
                        help="exclusive terminal close for booked PnL, as an ISO timestamp with timezone")
    status.add_argument("--write-report", action="store_true")
    status.add_argument("--settled-funding-snapshot", action="append", type=Path,
                        help="local FUTURES SIM funding-cost diagnostics; never training labels")

    train = sub.add_parser(
        "train-expectancy", help="write a candidate model outside data/models"
    )
    train.add_argument("--bot", required=True)
    train.add_argument("--mode", required=True, choices=("LIVE", "SIM", "live", "sim"))
    train.add_argument("--min-train", type=_positive_int, default=1000)
    train.add_argument("--test-size", type=_positive_int, default=200)
    train.add_argument("--purge-days", type=_nonnegative_int, default=8)
    train.add_argument("--schema-version", type=_positive_int)
    train.add_argument("--shadow-output-root", type=Path,
                       help="separate output directory required for LIVE snapshot research")

    carry = sub.add_parser("carry-preview", help="SIM-only carry candidate preview")
    carry.add_argument("--notional", type=_positive_float, default=100.0)
    carry.add_argument("--funding-periods", type=_positive_int, default=3)
    carry.add_argument("--taker-fee", type=_nonnegative_float, default=0.001)
    carry.add_argument("--maker-fee", type=_nonnegative_float, default=0.0002)
    carry.add_argument("--entry-slippage-bps", type=_nonnegative_float, default=2.0)
    carry.add_argument("--exit-slippage-bps", type=_nonnegative_float, default=2.0)

    promotion = sub.add_parser(
        "promotion-check", help="evaluate evidence without deploying anything"
    )
    promotion.add_argument("--evidence", required=True)
    promotion.add_argument("--minimum-samples", type=_positive_int, required=True)
    promotion.add_argument("--manual-live-approval", action="store_true")

    trial = sub.add_parser(
        "register-trial", help="explicitly append one immutable experiment trial"
    )
    trial.add_argument("--trial-id", required=True)
    trial.add_argument("--name", required=True)
    trial.add_argument("--params", required=True)
    trial.add_argument(
        "--status", required=True,
        choices=("PLANNED", "RUNNING", "REJECTED", "COMPLETE"),
    )

    sub.add_parser(
        "experiment-catalog",
        help="show all research-only experiment definitions",
    )
    experiments = sub.add_parser(
        "run-experiments",
        help="run every measurable experiment without changing trading",
    )
    experiments.add_argument("--bot", required=True)
    experiments.add_argument(
        "--mode", required=True, choices=("LIVE", "SIM", "live", "sim")
    )
    experiments.add_argument("--minimum-expectancy-rows", type=_positive_int, default=1200)
    experiments.add_argument("--minimum-entry-rows", type=_positive_int, default=200)
    experiments.add_argument("--minimum-cost-samples", type=_positive_int, default=50)
    experiments.add_argument("--minimum-momentum-windows", type=_positive_int, default=30)
    experiments.add_argument("--as-of-ms", type=_positive_int)
    experiments.add_argument("--write-report", action="store_true")
    experiments.add_argument("--registry-root", type=Path, required=True,
                             help="explicit existing offline trial registry; no runtime default")
    experiments.add_argument("--trial-id", required=True,
                             help="unique immutable planned suite id")
    experiments.add_argument("--original-segment", type=Path, action="append",
                             help="explicit original FUTREND receipt segment; repeat for the pinned corpus")
    experiments.add_argument("--original-as-of", help="aware original-corpus cutoff; independent of OHLCV --as-of-ms")
    experiments.add_argument("--original-venue", help="canonical venue of the original FUTREND scope")
    experiments.add_argument("--original-account-scope", help="declared native scope; absent means explicit null")
    experiments.add_argument("--original-finance-snapshot", type=Path,
                             help="separate closed finance snapshot for native LIVE PIT")
    experiments.add_argument("--original-cost-policy", choices=(
        "private_account_payments_v1", "private_position_payments_v2", "native_closed_receipt_pit_v1",
        "public_settlements_v1", "public_current_rate_schedule_v1"))
    verify_report = sub.add_parser(
        "verify-experiment-report",
        help="read-only verification of a published experiment and current source",
    )
    verify_report.add_argument("--report", required=True, type=Path)
    sub.add_parser(
        "archive-status",
        help="read-only OHLCV report/blob reference and integrity inventory",
    )
    archive_gc = sub.add_parser(
        "archive-gc",
        help="dry-run old unreferenced OHLCV blob cleanup unless --apply is set",
    )
    archive_gc.add_argument(
        "--minimum-age-hours", type=_archive_age_hours, default=168.0
    )
    archive_gc.add_argument("--apply", action="store_true")
    staging_gc = sub.add_parser(
        "bundle-staging-gc",
        help="dry-run old inactive bundle-staging cleanup unless --apply is set",
    )
    staging_gc.add_argument(
        "--minimum-age-hours", type=_archive_age_hours, default=168.0
    )
    staging_gc.add_argument("--apply", action="store_true")
    export_bundle = sub.add_parser(
        "export-experiment-bundle",
        help="create one immutable report-plus-OHLCV transport bundle",
    )
    export_bundle.add_argument("--report", required=True, type=Path)
    export_bundle.add_argument("--output", required=True, type=Path)
    verify_bundle = sub.add_parser(
        "verify-experiment-bundle",
        help="read-only verification of a closed experiment transport bundle",
    )
    verify_bundle.add_argument("--bundle", required=True, type=Path)
    import_bundle = sub.add_parser(
        "import-experiment-bundle",
        help="dry-run a verified bundle import unless --apply is set",
    )
    import_bundle.add_argument("--bundle", required=True, type=Path)
    import_bundle.add_argument("--apply", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "run-experiments":
            validate_trial_registry_options(args.registry_root, args.trial_id)
            if len(args.trial_id) > 87:
                raise ValueError("run-experiments --trial-id must be at most 87 characters (unit suffix reserved)")
            original_options = _original_futrend_options(args)
        root = _real_project_root(args.root)
        if args.command == "observed-cross-sim-worker":
            from tools.cross_observed_sim_training import observed_cross_sim_worker

            if args.local_journal != (args.workspace is not None):
                raise ValueError("CROSS SIM local journal requires --local-journal and --workspace together")
            return observed_cross_sim_worker(root, registry_root=args.registry_root, output_root=args.output_root,
                venue=args.venue, strategy=args.strategy, manifest_sha256=args.manifest_sha256,
                interval=args.slot_interval_seconds, lookback_slots=args.lookback_slots,
                poll_seconds=args.poll_seconds, once=args.once, local_workspace=args.workspace)
        if args.command in ("observed-cross-sim-readiness", "observed-cross-sim-fit"):
            from tools.cross_observed_sim_training import prepare_observed_cross_sim_inputs, run_observed_cross_sim_fit

            options = dict(venue=args.venue, strategy=args.strategy,
                manifest_sha256=args.manifest_sha256, as_of=args.as_of, slot_start=args.slot_start,
                slot_end=args.slot_end, slot_interval_seconds=args.slot_interval_seconds)
            if args.command == "observed-cross-sim-fit":
                report = run_observed_cross_sim_fit(root, registry_root=args.registry_root, output_root=args.output_root,
                    training_stand_sha256=args.training_stand_sha256, **options)
            else:
                report, _ = prepare_observed_cross_sim_inputs(root, **options)
            _print(report)
            return 0
        if args.command == "observed-cross-sim":
            from trading.observed_cross_sim_campaign import summarize_observed_cross_sim
            if (args.slot_start is None) != (args.slot_end is None):
                raise ValueError("observed-cross-sim requires --slot-start and --slot-end together")
            slot_window = None if args.slot_start is None else (args.slot_start, args.slot_end)
            _print(summarize_observed_cross_sim(root, venue=args.venue, as_of=args.as_of, slot_window=slot_window,
                                                closed_slot_cash=args.closed_slot_cash, marked_slot_net=args.marked_slot_net))
            return 0
        if args.command == "status":
            funding_options = {}
            booked_window = None
            if args.booked_from is not None or args.booked_until is not None:
                booked_window = (args.booked_from, args.booked_until)
            if args.settled_funding_snapshot:
                from trading.settled_funding_model import load_settled_funding_provider
                funding_options["settled_funding_provider"] = load_settled_funding_provider(
                    args.settled_funding_snapshot)
            payload = build_research_status(
                root,
                minimum_cost_samples=args.minimum_cost_samples,
                minimum_expectancy_rows=args.minimum_expectancy_rows,
                booked_window=booked_window,
                **funding_options,
            )
            if args.write_report:
                payload["report"] = str(_write_report(root, payload))
            _print(payload)
            return 0
        if args.command == "train-expectancy":
            _print(
                train_expectancy_candidate(
                    root,
                    bot=args.bot,
                    mode=args.mode,
                    min_train=args.min_train,
                    test_size=args.test_size,
                    purge_days=args.purge_days,
                    schema_version=args.schema_version,
                    shadow_output_root=args.shadow_output_root,
                )
            )
            return 0
        if args.command == "carry-preview":
            _print(
                build_carry_preview(
                    root,
                    notional_usdt=args.notional,
                    expected_funding_periods=args.funding_periods,
                    taker_fee_rate=args.taker_fee,
                    maker_fee_rate=args.maker_fee,
                    entry_slippage_bps_per_leg=args.entry_slippage_bps,
                    exit_slippage_bps_per_leg=args.exit_slippage_bps,
                )
            )
            return 0
        if args.command == "promotion-check":
            payload = check_promotion(
                _json_file(args.evidence),
                minimum_samples=args.minimum_samples,
                manual_live_approval=args.manual_live_approval,
            )
            _print(payload)
            return 0 if payload["research_passed"] else 3
        if args.command == "register-trial":
            _print(
                register_experiment_trial(
                    root,
                    trial_id=args.trial_id,
                    experiment_name=args.name,
                    params=_json_file(args.params),
                    status=args.status,
                )
            )
            return 0
        if args.command == "experiment-catalog":
            from dataclasses import asdict

            _print(
                {
                    "experiments": [asdict(item) for item in EXPERIMENT_CATALOG],
                    "changes_orders": False,
                    "automatic_promotion": False,
                }
            )
            return 0
        if args.command == "run-experiments":
            if original_options is not None:
                if original_options["scope"]["mode"] == "LIVE":
                    from tools.original_futrend_train import _is_active_finance_file
                    from trading.file_paths import checked_path

                    research_database = checked_path(root / "data" / "trading_bot.db", label="LIVE research database")
                    if _is_active_finance_file(research_database):
                        raise ValueError("LIVE research root must be separate from the active finance database")
                with _original_futrend_snapshots(original_options, args.registry_root) as (connections, recheck), ExitStack() as finance_stack:
                    if original_options["cost_policy"] == "native_closed_receipt_pit_v1":
                        from tools.original_futrend_train import _actual_finance_connection
                        finance_connection=finance_stack.enter_context(
                            _actual_finance_connection(original_options["finance"]))
                    else:
                        finance_connection=None
                    payload = run_research_experiments(root,
                        registry_root=args.registry_root, trial_id=args.trial_id,
                        bot=args.bot, mode=args.mode,
                        minimum_expectancy_rows=args.minimum_expectancy_rows,
                        minimum_entry_rows=args.minimum_entry_rows,
                        minimum_cost_samples=args.minimum_cost_samples,
                        minimum_momentum_windows=args.minimum_momentum_windows, as_of_ms=args.as_of_ms,
                        original_futrend_connections=connections,
                        original_futrend_scope=original_options["scope"],
                        original_futrend_as_of=original_options["as_of"],
                        original_futrend_cost_policy=original_options["cost_policy"],
                        original_futrend_finance_connection=finance_connection)
                    recheck()
                recheck()
                if args.write_report:
                    payload["report"] = str(write_immutable_experiment_report(root, payload))
                    recheck()
                _print(payload)
                return 0
            payload = run_research_experiments(
                root,
                registry_root=args.registry_root,
                trial_id=args.trial_id,
                bot=args.bot,
                mode=args.mode,
                minimum_expectancy_rows=args.minimum_expectancy_rows,
                minimum_entry_rows=args.minimum_entry_rows,
                minimum_cost_samples=args.minimum_cost_samples,
                minimum_momentum_windows=args.minimum_momentum_windows,
                as_of_ms=args.as_of_ms,
            )
            if args.write_report:
                payload["report"] = str(
                    write_immutable_experiment_report(root, payload)
                )
            _print(payload)
            return 0
        if args.command == "verify-experiment-report":
            _print(verify_immutable_experiment_report(root, args.report))
            return 0
        if args.command == "archive-status":
            _print(build_ohlcv_archive_inventory(root))
            return 0
        if args.command == "archive-gc":
            _print(
                prune_ohlcv_archive_blobs(
                    root,
                    apply=args.apply,
                    minimum_age_seconds=args.minimum_age_hours * 60.0 * 60.0,
                )
            )
            return 0
        if args.command == "bundle-staging-gc":
            _print(
                prune_experiment_bundle_staging(
                    root,
                    apply=args.apply,
                    minimum_age_seconds=args.minimum_age_hours * 60.0 * 60.0,
                )
            )
            return 0
        if args.command == "export-experiment-bundle":
            _print(
                export_immutable_experiment_bundle(
                    root, args.report, args.output
                )
            )
            return 0
        if args.command == "verify-experiment-bundle":
            _print(verify_immutable_experiment_bundle(args.bundle))
            return 0
        if args.command == "import-experiment-bundle":
            _print(
                import_immutable_experiment_bundle(
                    root, args.bundle, apply=args.apply
                )
            )
            return 0
    except Exception as exc:
        _print({"ok": False, "error": f"{type(exc).__name__}: {exc}"})
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
