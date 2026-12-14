"""Explicit offline capture-research fitting; no model activation or live data."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import time

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from launcher.tool_processes import guard_tool_entrypoint

guard_tool_entrypoint(__file__, __name__)

from trading.capture_research_training import (MAX_REPORT_BYTES, _validate_namespaces,
    capture_fit_trial, train_capture_research)
from trading.file_paths import checked_path, io_path
from tools.simulation_workspace import _atomic_write


def _observed_sim_readiness(argv):
    from trading.observed_futures_sim_campaign import summarize_observed_futures_sim

    parser = argparse.ArgumentParser(description="Check an original FUTURES SIM snapshot for booked campaigns.")
    parser.add_argument("--snapshot-root", type=Path, required=True)
    parser.add_argument("--as-of", type=datetime.fromisoformat, required=True, help="ISO-8601 time with UTC offset")
    parser.add_argument("--manifest-sha256", help="Check fit readiness for a single deployment manifest")
    args = parser.parse_args(argv)
    if args.manifest_sha256 is None:
        report = summarize_observed_futures_sim(args.snapshot_root, as_of=args.as_of)
    else:
        from trading.observed_futures_sim_training import prepare_observed_futures_sim_inputs

        report, _ = prepare_observed_futures_sim_inputs(args.snapshot_root, as_of=args.as_of,
                                                         manifest_sha256=args.manifest_sha256)
    print(json.dumps(report, sort_keys=True))
    return 0


def _publish_report(report, output, job, trial):
    raw = (json.dumps(report, sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
    if len(raw) > MAX_REPORT_BYTES:
        raise ValueError("serialized capture research output byte limit")
    if job is not None:
        try:
            job.stage_exporting()
        except Exception:
            pass
    if trial is not None:
        trial.check_started()
    _atomic_write(output, raw, existing="veto")
    if trial is not None:
        trial.confirm_export()
    if job is not None:
        try:
            job.commit_export(training_state=report["training"]["state"], report_sha256=report["report_sha256"],
                              export_sha256=hashlib.sha256(raw).hexdigest(),
                              accepted_campaigns=report["counts"]["accepted"])
        except Exception:
            pass


def _observed_fit_namespaces(args, output):
    from trading.capture_training_jobs import validate_original_training_status_root

    snapshot = checked_path(args.snapshot_root, label="observed SIM snapshot")
    registry = checked_path(args.registry_root, label="observed SIM registry")
    workspace = checked_path(args.workspace, label="observed SIM workspace")
    output = checked_path(output, label="observed SIM report")
    source = checked_path(Path(_PROJECT_ROOT), label="capture training project")
    if (any(registry.is_relative_to(root) or root.is_relative_to(registry) for root in (snapshot, workspace, source))
            or any(output.is_relative_to(root) for root in (snapshot, registry, workspace, source))):
        raise ValueError("observed SIM research output and registry must be separate from inputs and source")
    validate_original_training_status_root(args.ui_status_root, segments=[snapshot, workspace],
                                           output=output, registry_root=registry)
    return snapshot, registry, workspace, output


def _run_observed_fit(args, paths, *, preflight, mode, as_of):
    from trading.capture_training_jobs import start_capture_training_job
    from trading.observed_futures_sim_training import (
        fit_registered_observed_futures_sim, observed_futures_sim_trial_id,
    )

    snapshot, registry, workspace, output = paths
    input_sha256 = preflight["input_sha256"]
    trial_id = observed_futures_sim_trial_id(input_sha256)
    with capture_fit_trial(mode, fit=True, registry_root=registry, trial_id=trial_id,
                           workspace=workspace, output=output) as trial:
        trial.check_unstarted()
        job = start_capture_training_job(args.ui_status_root, mode="fit")
        try:
            report = fit_registered_observed_futures_sim(snapshot, as_of=as_of,
                manifest_sha256=args.manifest_sha256, input_sha256=input_sha256,
                expected_sources=preflight["inputs"]["sources"], trial=trial)
            _publish_report(report, output, job, trial)
        except BaseException as exc:
            try:
                job.fail(interrupted=not isinstance(exc, Exception))
            except Exception:
                pass
            raise
        finally:
            try:
                published = job.close()
            except Exception:
                published = False
    return dict(kind=report["kind"], input_sha256=report["input_sha256"], trial_id=trial_id,
        report_sha256=report["report_sha256"], training_state=report["training"]["state"],
        accepted_campaigns=report["counts"]["accepted"], ui_status_published=published)


def _observed_sim_fit(argv):
    from trading.observed_futures_sim_training import prepare_observed_futures_sim_inputs

    parser = argparse.ArgumentParser(description="Run one registered research fit from observed FUTURES SIM positions.")
    for name in ("snapshot-root", "workspace", "output", "registry-root", "ui-status-root"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--as-of", required=True, type=datetime.fromisoformat)
    for name in ("manifest-sha256", "input-sha256"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--trial-mode", required=True, choices=("plan-new", "resume-registered"))
    args = parser.parse_args(argv)
    paths = _observed_fit_namespaces(args, args.output)
    snapshot, _, _, output = paths
    if io_path(output).exists():
        raise FileExistsError("observed SIM report already exists")
    preflight, _ = prepare_observed_futures_sim_inputs(snapshot, as_of=args.as_of,
                                                         manifest_sha256=args.manifest_sha256)
    if preflight["input_sha256"] != args.input_sha256:
        raise ValueError("observed SIM inputs differ from the requested fit")
    if not preflight["ready_for_fit"]:
        print(json.dumps(preflight, sort_keys=True))
        return 0

    result = _run_observed_fit(args, paths, preflight=preflight, mode=args.trial_mode, as_of=args.as_of)
    print(json.dumps(result, sort_keys=True))
    return 0


def _observed_worker_step(args, *, as_of, expected_sources):
    from tools.futures_capture_phase2 import Phase2PublicationBusy
    from trading.capture_replay_validation import EvidenceReadBudgetExceeded
    from trading.capture_training_jobs import CaptureTrainingJobBusy
    from trading.observed_futures_sim_campaign import (
        MAX_TERMINAL_ROWS, ObservedFuturesSimEvidenceConflict, ObservedFuturesSimInventoryLimit,
    )
    from trading.observed_futures_sim_training import (
        ObservedFuturesSimSnapshotBusy, ObservedFuturesSimStandChanged,
        observed_futures_sim_attempt, prepare_observed_futures_sim_inputs,
    )

    try:
        readiness, _ = prepare_observed_futures_sim_inputs(args.snapshot_root, as_of=as_of,
                                                            manifest_sha256=args.manifest_sha256)
    except ObservedFuturesSimSnapshotBusy:
        return {"state": "snapshot_busy"}
    except ObservedFuturesSimInventoryLimit:
        return {"state": "snapshot_limit", "terminal_row_limit": MAX_TERMINAL_ROWS}
    except ObservedFuturesSimEvidenceConflict:
        return {"state": "snapshot_invalid"}
    except EvidenceReadBudgetExceeded as exc:
        return {"state": "snapshot_read_budget", "limit_kind": exc.limit_kind}
    if readiness["inputs"]["sources"] != expected_sources:
        raise ValueError("observed FUTURES SIM worker sources changed since startup")
    stand = readiness["input_sha256"]
    if not readiness["ready_for_fit"]:
        return dict(state="not_ready", input_sha256=stand, readiness=readiness["readiness"],
                    coverage=readiness["coverage"], qualification_gaps=readiness["qualification_gaps"])
    paths = _observed_fit_namespaces(args, args.output_root / f"observed-{stand}.json")
    _, registry, _, output = paths
    observed = dict(input_sha256=stand, accepted_campaigns=readiness["readiness"]["accepted_rows"])
    attempt = observed_futures_sim_attempt(registry, output, input_sha256=stand)
    if attempt["state"] != "pending":
        return {**observed, **attempt}
    try:
        fit = _run_observed_fit(args, paths, preflight=readiness, mode="auto", as_of=as_of)
    except (CaptureTrainingJobBusy, Phase2PublicationBusy):
        return dict(state="busy", trial_id=attempt["trial_id"], **observed)
    except (FileExistsError, ObservedFuturesSimSnapshotBusy, ObservedFuturesSimInventoryLimit,
            ObservedFuturesSimEvidenceConflict, EvidenceReadBudgetExceeded, ObservedFuturesSimStandChanged) as exc:
        current = observed_futures_sim_attempt(registry, output, input_sha256=stand)
        if current["state"] == "pending":
            if isinstance(exc, ObservedFuturesSimSnapshotBusy):
                return {"state": "snapshot_busy"}
            if isinstance(exc, ObservedFuturesSimInventoryLimit):
                return {"state": "snapshot_limit", "terminal_row_limit": MAX_TERMINAL_ROWS}
            if isinstance(exc, ObservedFuturesSimEvidenceConflict):
                return {"state": "snapshot_invalid"}
            if isinstance(exc, EvidenceReadBudgetExceeded):
                return {"state": "snapshot_read_budget", "limit_kind": exc.limit_kind}
            if isinstance(exc, ObservedFuturesSimStandChanged):
                return {"state": "snapshot_changed"}
            raise
        return {**observed, **current}
    return dict(state="fitted", **fit)


def _observed_sim_worker(argv):
    from trading.observed_futures_sim_training import _observed_sources

    parser = argparse.ArgumentParser(description="Explicit background worker for observed FUTURES SIM snapshots.")
    parser.add_argument("--enable", action="store_true", required=True)
    for name in ("snapshot-root", "workspace", "output-root", "registry-root", "ui-status-root"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--poll-seconds", default=60, type=int)
    args = parser.parse_args(argv)
    if not 5 <= args.poll_seconds <= 300:
        parser.error("--poll-seconds must be between 5 and 300")
    output = checked_path(args.output_root, label="observed SIM worker reports")
    if not io_path(output).is_dir():
        raise FileNotFoundError("the observed SIM worker requires an existing report directory")
    args.output_root = output
    _observed_fit_namespaces(args, output / "observed-input.json")
    expected_sources = _observed_sources()
    previous = None
    while True:
        result = _observed_worker_step(args, as_of=datetime.now(timezone.utc), expected_sources=expected_sources)
        serialized = json.dumps(result, sort_keys=True)
        if serialized != previous:
            print(serialized, flush=True)
            previous = serialized
        if args.once:
            return 0
        time.sleep(args.poll_seconds)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "observed-sim-entry-cost-plan":
        from trading.futures_entry_cost_research import register_plan

        parser = argparse.ArgumentParser(description="Register a future FUTURES SIM entry cost comparison.")
        parser.add_argument("--registry-root", type=Path, required=True)
        parser.add_argument("--trial-id", required=True)
        parser.add_argument("--baseline-manifest", type=Path, required=True)
        parser.add_argument("--baseline-source-root", type=Path)
        parser.add_argument("--cohort", required=True, choices=("laboratory", "operating_sim"))
        for name in ("development-cutoff", "holdout-start", "holdout-end"):
            parser.add_argument("--" + name, type=datetime.fromisoformat, required=True)
        parser.add_argument("--resume", action="store_true")
        print(json.dumps(register_plan(**vars(parser.parse_args(argv[1:]))), sort_keys=True))
        return 0
    if argv and argv[0] == "observed-sim-readiness":
        return _observed_sim_readiness(argv[1:])
    if argv and argv[0] == "observed-sim-fit":
        return _observed_sim_fit(argv[1:])
    if argv and argv[0] == "observed-sim-worker":
        return _observed_sim_worker(argv[1:])
    parser = argparse.ArgumentParser(description=__doc__,
        epilog="Use observed-sim-readiness --help for original SIM journal coverage.")
    parser.add_argument("--phase2-output", required=True, type=Path)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--workspace", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--output", type=Path,
        help="new immutable research report, including any nested research model")
    mode.add_argument("--readiness-only", action="store_true",
        help="validate the sealed cohort and print fit preconditions without creating a report or trial")
    parser.add_argument("--cost-profile", required=True, choices=("normal", "stressed"))
    parser.add_argument("--fit", action="store_true")
    parser.add_argument("--registry-root", type=Path, help="explicit existing offline research registry")
    parser.add_argument("--trial-id")
    parser.add_argument("--trial-mode", choices=("plan-new", "resume-registered"),
        help="prepare a recoverable fit or continue its registered pre-fit generation")
    parser.add_argument("--min-train", type=int, default=1000)
    parser.add_argument("--test-size", type=int, default=200)
    parser.add_argument("--purge-seconds", type=float, default=691200.0)
    parser.add_argument("--ridge", type=float, default=1.0)
    parser.add_argument("--calibration-fraction", type=float, default=0.20)
    parser.add_argument("--min-calibration", type=int, default=30)
    parser.add_argument("--ui-status-root", type=Path,
        help="optional existing local project root/data for advisory job observation")
    args = parser.parse_args(argv)
    controls = dict(min_train=args.min_train, test_size=args.test_size,
        purge_seconds=args.purge_seconds, ridge=args.ridge,
        calibration_fraction=args.calibration_fraction, min_calibration=args.min_calibration)
    if args.readiness_only:
        if args.fit or any(value is not None for value in (
                args.registry_root, args.trial_id, args.trial_mode, args.ui_status_root)):
            parser.error("--readiness-only cannot be combined with fit, trial or UI status options")
        report = train_capture_research(args.phase2_output, args.dataset, args.workspace,
            cost_profile=args.cost_profile, **controls)
        bindings = report["bindings"]
        identity = json.dumps({"bindings": bindings, "controls": report["controls"]},
            sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        summary = dict(kind="capture_research_readiness_v1",
            input_sha256=hashlib.sha256(identity).hexdigest(),
            phase2_report_sha256=bindings["report_sha256"],
            dataset_fingerprint=bindings["dataset_fingerprint"],
            cost_profile=bindings["cost_profile"], accepted_campaigns=report["counts"]["accepted"],
            utc_day_groups=report["counts"]["utc_day_groups"], readiness=report["readiness"],
            historical_forward_availability_verified=report["time_axes"]["historical_forward_availability_verified"],
            research_only=True, runtime_model_changed=False)
        print(json.dumps(summary, sort_keys=True))
        return 0
    if args.trial_mode is not None:
        from tools.simulation_workspace import validate_trial_registry_options
        validate_trial_registry_options(args.registry_root, args.trial_id)
        if not args.fit or args.registry_root is None:
            raise ValueError("registered capture fit requires --fit, --registry-root and --trial-id")
    output = checked_path(args.output, label="new capture research report")
    _validate_namespaces(args.phase2_output, args.dataset, args.workspace,
        args.registry_root, output=output)
    if io_path(output).exists():
        raise FileExistsError("capture research output already exists")
    job, ui_status_published = None, False
    if args.ui_status_root is not None:
        from trading.capture_training_jobs import (CaptureTrainingJobBusy,
            start_capture_training_job, validate_capture_training_status_root)
        validate_capture_training_status_root(args.ui_status_root, phase2_output=args.phase2_output,
            dataset_path=args.dataset, workspace=args.workspace, registry_root=args.registry_root)
        status_data = checked_path(args.ui_status_root / "data", label="capture training job data")
        if output.is_relative_to(status_data):
            raise ValueError("research output must be separate from UI status data")
        try:
            job = start_capture_training_job(args.ui_status_root, mode="fit" if args.fit else "corpus")
        except CaptureTrainingJobBusy:
            raise
        except Exception:
            # Status is optional. Do not rewrite corrupt history to hide it.
            pass
    try:
        with capture_fit_trial(args.trial_mode, fit=args.fit, registry_root=args.registry_root,
                trial_id=args.trial_id, workspace=args.workspace, output=output) as trial:
            report = train_capture_research(args.phase2_output, args.dataset, args.workspace,
                cost_profile=args.cost_profile, fit=args.fit, registry_root=args.registry_root,
                trial_id=args.trial_id, **controls,
                **({"_registered_fit": trial} if trial is not None else {}))
            _publish_report(report, output, job, trial)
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
                ui_status_published = job.close()
            except Exception:
                pass
    summary = {"kind": report["kind"], "report_sha256": report["report_sha256"],
        "accepted_campaigns": report["counts"]["accepted"],
        "training_state": report["training"]["state"], "research_only": True,
        "runtime_model_changed": False}
    if args.ui_status_root is not None:
        summary["ui_status_published"] = ui_status_published
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
