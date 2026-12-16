"""Explicit offline training from pinned original FUTREND receipt segments."""
from __future__ import annotations

import argparse
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--segment", type=Path, action="append", required=True)
    parser.add_argument("--mode", choices=("LIVE", "SIM"), required=True)
    parser.add_argument("--venue", required=True)
    parser.add_argument("--account-scope")
    parser.add_argument("--scope-version", type=int, choices=(1, 2), default=1,
        help="Explicit receipt cohort version; 2 selects credential-domain DATA, never native account UID")
    parser.add_argument("--as-of", required=True)
    parser.add_argument("--cost-policy", required=True, choices=("private_account_payments_v1", "private_position_payments_v2",
        "public_settlements_v1", "public_current_rate_schedule_v1", "native_closed_receipt_pit_v1"))
    parser.add_argument("--finance-snapshot", type=Path,
        help="Explicit read-only SQLite input for native closed LIVE finance evidence")
    parser.add_argument("--output", type=Path, required=True, help="Fresh offline research directory")
    parser.add_argument("--fit", action="store_true")
    parser.add_argument("--min-train", type=int, default=1000)
    parser.add_argument("--test-size", type=int, default=200)
    parser.add_argument("--purge-seconds", type=float, default=691200.)
    parser.add_argument("--ridge", type=float, default=1.)
    parser.add_argument("--calibration-fraction", type=float, default=.20)
    parser.add_argument("--min-calibration", type=int, default=30)
    parser.add_argument("--registry-root", type=Path)
    parser.add_argument("--trial-id")
    parser.add_argument("--raw-feature-mode", choices=("legacy", "original_typed_required_v1"), default="legacy",
        help="Select only original native raw-qualified rows in the explicit strict research mode")
    parser.add_argument("--raw-policy-sha256", help="Explicit native producer-policy cohort selector; never evidence")
    parser.add_argument("--artifact-contract", type=Path,
        help="Explicit bounded contract declaration for a separate research artifact result")
    parser.add_argument("--ui-status-root", type=Path,
        help="Optional existing local project root for advisory job and saved model review")
    return parser


def _artifact_contract(path):
    """Read one declaration snapshot; configuration cannot supply historical facts."""
    from trading.file_paths import checked_path, io_path
    source = checked_path(path, label="research artifact contract")
    with open(io_path(source), "rb") as stream:
        raw = stream.read(64 * 1024 + 1)
    if not raw or len(raw) > 64 * 1024:
        raise ValueError("research artifact contract byte budget exceeded")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("research artifact contract contains duplicate fields")
            result[key] = value
        return result

    def nonfinite(_):
        raise ValueError("research artifact contract contains nonfinite data")

    result = json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=nonfinite)
    if (type(result) is not dict
            or set(result) != {"scope", "feature_contract", "target_contract", "decision_policy"}
            or any(type(section) is not dict for section in result.values())):
        raise ValueError("research artifact contract sections are invalid")
    return result


def _is_active_finance_file(path):
    from core import database as db
    from trading.file_paths import checked_path, io_path

    active = checked_path(db.DB_PATH, label="active finance database")
    return path == active or (io_path(path).exists() and io_path(active).exists()
                              and io_path(path).samefile(io_path(active)))


def _require_live_registry_separation(database):
    if _is_active_finance_file(database):
        raise ValueError("LIVE research registry must be separate from the active finance database")


def _checked_live_finance_snapshot(snapshot):
    from trading.file_paths import checked_path

    message = "LIVE native PIT requires a separate explicit finance snapshot"
    if snapshot is None:
        raise ValueError(message)
    snapshot = checked_path(snapshot, label="original finance snapshot")
    if _is_active_finance_file(snapshot):
        raise ValueError(message)
    return snapshot


def _require_live_receipt_separation(segments):
    if any(_is_active_finance_file(path) for path in segments):
        raise ValueError("LIVE research receipts must be separate from the active finance database")


def _prepare_paths(args):
    from trading.file_paths import checked_path, io_path
    if not 1 <= len(args.segment) <= 128:
        raise ValueError("original training requires 1..128 explicit receipt segments")
    segments = [checked_path(path, label="original receipt segment") for path in args.segment]
    if args.mode == "LIVE":
        _require_live_receipt_separation(segments)
    finance = None
    if args.cost_policy == "native_closed_receipt_pit_v1":
        finance = _checked_live_finance_snapshot(args.finance_snapshot)
    elif args.finance_snapshot is not None:
        raise ValueError("finance snapshot requires native closed LIVE finance policy")
    inputs = segments if finance is None else [*segments, finance]
    identities = []
    for path in inputs:
        info = io_path(path).stat()
        if not io_path(path).is_file() or info.st_nlink != 1:
            raise ValueError("original receipt and finance inputs must be regular unaliased files")
        identities.append((info.st_dev, info.st_ino))
    if len(set(identities)) != len(identities):
        raise ValueError("original receipt segment identity repeats")
    output = checked_path(args.output, label="original training output")
    repository = Path(__file__).resolve().parents[1]
    if output == repository or repository in output.parents:
        raise ValueError("original research output must be outside the product repository")
    if io_path(output).exists():
        raise FileExistsError("original research output must be fresh")
    if any(output == source or output in source.parents for source in inputs):
        raise ValueError("original research output overlaps input evidence")
    if args.registry_root is not None:
        registry = checked_path(args.registry_root, label="original training registry")
        database = checked_path(registry / "data" / "trading_bot.db", label="original training registry database")
        aliases_input = False
        if io_path(database).exists():
            registered = io_path(database).stat()
            aliases_input = (registered.st_dev, registered.st_ino) in identities
        if (database in inputs or aliases_input or output == registry
                or registry in output.parents or output in registry.parents):
            raise ValueError("research output, registry and native receipts must be separate")
        if args.mode == "LIVE":
            _require_live_registry_separation(database)
    return segments, finance, inputs, output, identities


def _export_digest(output, exports):
    """Verify the exclusive export files against the bytes prepared by the trainer."""
    from trading.file_paths import checked_path, io_path
    import stat
    identities = {}
    for name, expected in exports.items():
        path = io_path(checked_path(output / name, label="original published export"))
        before = path.stat()
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
            raise ValueError("original published export must remain an unaliased file")
        with path.open("rb") as stream:
            observed = stream.read(len(expected) + 1)
        after = path.stat()
        fields = ("st_dev", "st_ino", "st_size", "st_mtime_ns", "st_ctime_ns", "st_nlink")
        if observed != expected or any(getattr(before, key) != getattr(after, key) for key in fields):
            raise ValueError("original published export changed before job commit")
        identities[name] = hashlib.sha256(observed).hexdigest()
    return hashlib.sha256(json.dumps(identities, sort_keys=True,
        separators=(",", ":"), allow_nan=False).encode("utf-8")).hexdigest()


def _publish_export(output, exports, *, inputs, identities, cost_policy, sources):
    from tools.simulation_workspace import _atomic_write, _fsync_directory, _mkdir_with_parent_fsync
    from trading.file_paths import checked_path, io_path
    from trading.original_futrend_training import _sources_for_policy

    output = checked_path(output, label="original FUTREND staging destination")
    _mkdir_with_parent_fsync(output.parent)
    with TemporaryDirectory(prefix=".futrend-export-", dir=io_path(output.parent)) as directory:
        stage = checked_path(directory, label="original FUTREND staging")
        for name, raw in exports.items():
            _atomic_write(stage / name, raw, existing="veto")
        staged_sha = _export_digest(stage, exports)
        for path, identity in zip(inputs, identities, strict=True):
            current = io_path(checked_path(path, label="original training input")).stat()
            if (current.st_dev, current.st_ino) != identity:
                raise ValueError("original training input was replaced during training")
        if _sources_for_policy(cost_policy) != sources:
            raise ValueError("original training source changed before export")
        output = checked_path(output, label="original FUTREND publication")
        if io_path(output).exists():
            raise FileExistsError("original research output must be fresh")
        os.rename(io_path(stage), io_path(output))
        _fsync_directory(output.parent)
    if _export_digest(output, exports) != staged_sha:
        raise ValueError("original FUTREND export differs from its staged bytes")


@contextmanager
def _ui_observer(args, segments, output):
    """Advisory observation owns its lease through original SQL cleanup."""
    state = dict(job=None, export=None, ui_status_published=False,
                 model_review_status_published=False, export_sha256=None)
    if args.ui_status_root is not None:
        from trading.capture_training_jobs import (CaptureTrainingJobBusy,
            start_capture_training_job, validate_original_training_status_root)
        try:
            status_root = validate_original_training_status_root(args.ui_status_root,
                segments=segments, output=output, registry_root=args.registry_root,
                artifact_contract=args.artifact_contract)
        except OSError:
            status_root = None
        try:
            if status_root is not None:
                state["job"] = start_capture_training_job(status_root,
                    mode="fit" if args.fit else "corpus")
        except CaptureTrainingJobBusy:
            raise
        except Exception:
            # Status failure does not change the original research operation.
            # An unowned or corrupt status namespace is never rewritten here.
            pass
    job = state["job"]
    try:
        yield state
        if job is not None and state["export"] is not None:
            report, encoded, bound_result, exports = state["export"]
            try:
                digest = _export_digest(output, exports)
                job.commit_export(training_state={"corpus_only": "not_requested", "fitted": "fitted"}[report["state"]],
                    report_sha256=hashlib.sha256(encoded).hexdigest(), export_sha256=digest,
                    accepted_campaigns=report["corpus"]["qualified_labels"])
                if not job.wait_for_export_commit():
                    raise OSError("original export status publication not confirmed")
                state["export_sha256"] = digest
            except Exception:
                pass
            if state["export_sha256"] is not None:
                try:
                    from trading.model_review_status import build_original_model_review
                    from trading.training_status import publish_model_review_ui_status
                    review = build_original_model_review(report,
                        report_sha256=hashlib.sha256(encoded).hexdigest(), bound_result=bound_result)
                    publish_model_review_ui_status(args.ui_status_root, review=review)
                    state["model_review_status_published"] = True
                except Exception:
                    pass
    except BaseException as original_error:
        if job is not None:
            try:
                job.fail(interrupted=not isinstance(original_error, Exception))
            except Exception:
                pass
        raise
    finally:
        if job is not None:
            try:
                state["ui_status_published"] = job.close()
            except Exception:
                pass



def _actual_finance_connection(snapshot):
    from core import database as finance_db

    return finance_db.read_only_training_finance_connection(snapshot)

@contextmanager
def _open_receipt_snapshot(path, *, live):
    from sqlite_safety import _preflight_write_file, harden_sqlite_connection
    from trading.file_paths import io_path, sqlite_file_uri

    if live:
        # Read-only SQLite can still create or update WAL shared-memory files.
        _preflight_write_file(io_path(path), time.monotonic() + 1.0)
    with closing(sqlite3.connect(sqlite_file_uri(path, mode="ro"), uri=True, timeout=1.0)) as conn:
        harden_sqlite_connection(conn, close_on_failure=False)
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        yield conn


def main(argv=None):
    from trading.original_futrend_training import train_original_futrend
    args = _parser().parse_args(argv)
    if (args.cost_policy == 'native_closed_receipt_pit_v1'
            and (args.mode != 'LIVE' or args.venue != 'mexc' or not args.account_scope)):
        raise ValueError('actual LIVE MEXC account scope required for native closed PIT')
    if args.raw_policy_sha256 is not None and (args.raw_feature_mode == "legacy"
            or len(args.raw_policy_sha256) != 64 or any(c not in "0123456789abcdef" for c in args.raw_policy_sha256)):
        raise ValueError("raw policy selector requires strict mode and an exact SHA256")
    selected_scope = dict(bot="FUTREND", mode=args.mode, venue=args.venue,
        market_type="swap", account_scope=args.account_scope)
    if args.scope_version == 2:
        from trading.original_futrend_training import _scope
        selected_scope = _scope(dict(selected_scope, scope_version=2))
    segments, finance, inputs, output, identities = _prepare_paths(args)
    declaration = None if args.artifact_contract is None else _artifact_contract(args.artifact_contract)
    as_of = datetime.fromisoformat(args.as_of.replace("Z", "+00:00"))
    fit_observations = []
    strict_options = {}
    if args.raw_feature_mode != "legacy":
        strict_options = dict(raw_feature_mode=args.raw_feature_mode, raw_policy_sha256=args.raw_policy_sha256)
        if args.fit:
            strict_options["fit_observation_callback"] = fit_observations.append
    with _ui_observer(args, inputs, output) as observed:
        with ExitStack() as stack:
            connections = [stack.enter_context(_open_receipt_snapshot(path, live=args.mode == "LIVE"))
                           for path in segments]
            finance_connection = stack.enter_context(_actual_finance_connection(finance)) if finance is not None else None
            report = train_original_futrend(connections,
                scope=selected_scope,
                as_of=as_of, cost_policy=args.cost_policy, fit=args.fit,
                min_train=args.min_train, test_size=args.test_size, purge_seconds=args.purge_seconds,
                ridge=args.ridge, calibration_fraction=args.calibration_fraction,
                min_calibration=args.min_calibration, registry_root=args.registry_root, trial_id=args.trial_id,
                finance_connection=finance_connection, **strict_options)
        encoded = json.dumps(report, sort_keys=True, ensure_ascii=False, allow_nan=False).encode("utf-8")
        fit_encoded = None
        if args.fit and args.raw_feature_mode != "legacy":
            if len(fit_observations) != 1:
                raise ValueError("strict fit requires exactly one actual native fit observation")
            event = fit_observations[0]
            from trading.original_raw_artifact_contract import validate_native_fit_observation
            validate_native_fit_observation(event, report)
            fit_encoded = json.dumps(event, sort_keys=True, ensure_ascii=False, allow_nan=False).encode("utf8")
        bound_result = bound_encoded = None
        if declaration is not None:
            from trading.original_futrend_artifact import build_original_futrend_artifact_candidate
            bound_result = build_original_futrend_artifact_candidate(report, expected_contract=declaration)
            if bound_result.state == "invalid_report":
                raise ValueError("original report and declared artifact contract are incompatible")
            bound_encoded = json.dumps(bound_result.to_native(), sort_keys=True,
                ensure_ascii=False, allow_nan=False).encode("utf-8")
        report_path = output / "original_futrend.report.json"
        exports = {report_path.name: encoded}
        if report["model"] is not None:
            exports["original_futrend.candidate.json"] = json.dumps({
                    "kind": "original_futrend_research_candidate", "model": report["model"],
                    "feature_schema": report["corpus"]["feature_schema"],
                    "label_basis": report["corpus"]["label_basis"],
                    "label_cost_policy": args.cost_policy, "scope": report["corpus"]["scope"],
                    "experiment_sha256": report["experiment_sha256"],
                    "runtime_compatible_verified": False, "promotion_eligible": False},
                    sort_keys=True, allow_nan=False).encode("utf-8")
        if bound_encoded is not None:
            exports["original_futrend.bound_candidate.json"] = bound_encoded
        if fit_encoded is not None:
            exports["original_futrend.fit_observation.json"] = fit_encoded
        if observed["job"] is not None:
            try:
                observed["job"].stage_exporting()
            except Exception:
                pass
        _publish_export(output, exports, inputs=inputs, identities=identities,
            cost_policy=args.cost_policy, sources=report["sources"])
        observed["export"] = (report, encoded, bound_result, exports)
    summary = {"state": report["state"], "qualified_labels": report["corpus"]["qualified_labels"],
        "report": str(report_path), "report_sha256": hashlib.sha256(encoded).hexdigest(),
        "promotion_eligible": False}
    if bound_result is not None:
        summary.update(bound_candidate_state=bound_result.state,
            bound_candidate=str(output / "original_futrend.bound_candidate.json"),
            bound_candidate_sha256=hashlib.sha256(bound_encoded).hexdigest())
    if args.raw_feature_mode != "legacy":
        summary.update(raw_feature_mode=args.raw_feature_mode, raw_training_state=report["corpus"]["raw_training"]["state"],
            cash_qualified_rows=report["corpus"]["raw_training"]["cash_audit"]["cash_qualified_rows"])
    if fit_encoded is not None:
        summary.update(fit_observation=str(output / "original_futrend.fit_observation.json"),
            fit_observation_sha256=hashlib.sha256(fit_encoded).hexdigest())
    if args.ui_status_root is not None:
        summary.update(ui_status_published=observed["ui_status_published"],
            model_review_status_published=observed["model_review_status_published"],
            ui_export_sha256=observed["export_sha256"])
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
