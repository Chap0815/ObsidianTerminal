"""Explicit offline capture-research fitting; no model activation or live data."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from launcher.tool_processes import guard_tool_entrypoint

guard_tool_entrypoint(__file__, __name__)

from trading.capture_research_training import (MAX_REPORT_BYTES, _validate_namespaces,
    capture_fit_trial, train_capture_research)
from trading.file_paths import checked_path, io_path
from tools.simulation_workspace import _atomic_write


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase2-output", required=True, type=Path)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--workspace", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path,
        help="new immutable research report, including any nested research model")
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
                trial_id=args.trial_id, min_train=args.min_train, test_size=args.test_size,
                purge_seconds=args.purge_seconds, ridge=args.ridge,
                calibration_fraction=args.calibration_fraction, min_calibration=args.min_calibration,
                **({"_registered_fit": trial} if trial is not None else {}))
            raw = (json.dumps(report, sort_keys=True, indent=2, ensure_ascii=False,
                allow_nan=False) + "\n").encode("utf-8")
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
                    job.commit_export(training_state=report["training"]["state"],
                        report_sha256=report["report_sha256"], export_sha256=hashlib.sha256(raw).hexdigest(),
                        accepted_campaigns=report["counts"]["accepted"])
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
