"""Pure, shared display projection for desktop and browser research status."""
from __future__ import annotations

from datetime import datetime, timezone
import math


def _job_utc(value):
    if type(value) is not str or len(value) > 40 or not value.isascii():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if (parsed.tzinfo is not None and parsed.utcoffset() == timezone.utc.utcoffset(parsed)
                and parsed.isoformat().replace("+00:00", "Z") == value):
            return value
    except ValueError:
        pass
    return None


def _observed_sim_worker_cards(status: dict) -> tuple[dict[str, str], ...]:
    item = status.get("observed_sim_worker")
    if type(item) is not dict or type(item.get("state")) is not str:
        return ()
    bot = "CROSS" if item.get("bot") == "CROSS" else "FUTURES"
    research_scope = f"{bot} SIM"
    headline = {
        "unavailable": f"{research_scope} worker status unavailable",
        "checking": "Checking SIM snapshot",
        "snapshot_busy": "Waiting for SIM snapshot",
        "snapshot_unavailable": f"{research_scope} snapshot unavailable",
        "snapshot_limit": "SIM snapshot exceeds the inventory limit",
        "snapshot_read_budget": "SIM snapshot read budget exhausted",
        "snapshot_changed": "SIM snapshot changed before fit",
        "snapshot_invalid": "SIM snapshot evidence conflict",
        "registry_busy": "Waiting for fit registry",
        "not_ready": f"{research_scope} data not ready",
        "busy": "Fit already owned",
        "fitting": f"{research_scope} fit in progress",
        "fitted": f"{research_scope} fit exported",
        "exported": "Verified fit already exists",
        "export_invalid": "Fit report failed verification",
        "started_without_local_export": "Previous fit has no local export",
        "stopping": "Stopping worker",
        "stop_unconfirmed": f"{research_scope} worker stop unconfirmed",
        "cleanup_unconfirmed": f"{research_scope} snapshot cleanup pending",
        "stopped": f"{research_scope} worker stopped",
        "failed": f"{research_scope} worker exited with an error",
    }.get(item["state"])
    if headline is None:
        return ()
    detail = []
    limit = item.get("terminal_row_limit")
    if item["state"] == "snapshot_limit" and type(limit) is int and limit > 0:
        detail.append(f"Limit {limit} terminal rows. Waiting for a smaller snapshot")
    if item["state"] == "snapshot_read_budget":
        if item.get("limit_kind") == "rows_or_bytes":
            detail.append("The snapshot reached the row or byte limit. The worker will check again.")
        elif item.get("limit_kind") == "time":
            detail.append("The snapshot reached the read time limit. The worker will check again.")
    if item["state"] == "snapshot_changed":
        detail.append("The worker will check the new data before starting a fit.")
    if item["state"] == "snapshot_unavailable":
        detail.append("The worker will check again when the snapshot database is readable.")
    if item["state"] == "snapshot_invalid":
        detail.append("The execution or booking evidence failed validation. The worker will check again.")
    if item["state"] == "export_invalid":
        detail.append("This report blocks a fit for the current input. The worker will check again.")
    if item["state"] == "stop_unconfirmed":
        detail.append("Retry Stop worker before starting another fit or updating.")
    if item["state"] == "cleanup_unconfirmed":
        detail.append("The worker exited. Retry Stop worker to remove its local journal copy.")
    accepted = item.get("accepted")
    if type(accepted) is int and accepted >= 0:
        detail.append(f"Eligible {'rebalance slots' if bot == 'CROSS' else 'campaigns'} {accepted}")
    missing = item.get("missing_tables")
    reasons = item.get("reason_codes")
    journal_gaps = item.get("journal_gaps")
    gaps = item.get("gaps")
    if type(missing) is int and missing > 0:
        detail.append("The snapshot has no complete execution journal")
    if type(reasons) is tuple:
        reason_names = {
            "insufficient_labeled_candidates": ("Too few complete labeled rebalance slots" if bot == "CROSS"
                                                else "Too few complete labeled campaigns"),
            "no_ready_grouped_walk_forward_fold": "No fold meets 1,000 train, 200 test and 8-day separation",
            "probability calibration requires both outcome classes": "Calibration needs both outcome classes",
            "insufficient rows for grouped disjoint calibration": "Too few separate calibration rows",
            "grouped calibration purge leaves too few fitting rows": "Too few training rows after calibration purge",
        }
        detail.extend(reason_names[code] for code in reasons if type(code) is str and code in reason_names)
    if type(journal_gaps) is tuple:
        journal_names = {
            "legacy_terminal_row_scope": "Legacy closing rows without current SIM scope",
            "terminal_row_without_valid_entry_id": "Closing rows without a valid entry ID",
            "terminal_rows_without_requested_manifest_hint": "Closing rows without the requested entry manifest tag",
            "missing_prefill_feature_evidence": "Missing pre-entry feature evidence",
            "missing_entry_commit_availability": "Missing entry commit receipt",
            "missing_observed_entry_capture_contract": "Missing entry execution and cost evidence",
            "missing_closed_campaign": "Incomplete position close",
            "missing_fragment_commit_availability": "Missing booking commit receipt",
            "missing_booked_sim_funding": "Missing booked funding evidence",
            "campaign_not_available_at_cutoff": "Campaigns not yet available at the cutoff",
        }
        detail.extend(f"{journal_names[key]} ({count})" for key, count in journal_gaps if key in journal_names)
    if type(gaps) is tuple and gaps:
        gap_names = {
            "missing_or_other_entry_manifest": "Missing or different entry manifest",
            "economic_close_manifest_differs": "Exit build differs from entry build",
            "economic_close_build_id_conflict": "Exit build ID conflicts with the entry manifest",
            "booking_build_id_conflict": "Booking build ID conflicts with the entry manifest",
            "exit_spread_and_slippage": "Missing exit quotes",
            "terminal_fill_order_unproven": "Unverified order of exits in the same second",
            "exit_fill_order_unproven": "Exit fills do not establish the booked sequence",
            "exit_execution_timing_unproven": "Exit fill timing unverified against entry and booking",
            "close_process_builds": "Missing exit or booking build",
            "entry_process_build": "Missing entry build",
            "entry_and_close_process_builds": "Missing entry, exit and booking builds",
            "entry_arrival_source_time_unproven": "Entry quote source time is unverified",
            "missing_entry_quote_timing": "Missing pre-fill order book timing",
            "inconsistent_entry_quote_timing": "Conflicting order book and fill times",
            "missing_entry_arrival_spread": "Missing verified entry order book spread",
            "closed_second_precedes_entry_fill": "Booked close time precedes the entry fill",
            "label_not_ready_at_observed_cutoff": "Booking label is later than the snapshot cutoff",
            "booking_process_builds": "Missing booking build",
            "close_origin_process_builds": "Missing exit build",
            "prior_slot_rank_unproven": "Missing prior slot ranking",
            "target_slot_strategy_unproven": "Missing target slot decision",
            "marked_basket_outcome_unproven": "Missing booked basket result",
            "marked_basket_execution_manifest_differs": "Basket build differs from the selected manifest",
        }
        detail.extend(f"{gap_names[key]} ({count})" for key, count in gaps if key in gap_names)
    report = item.get("report_sha256")
    if type(report) is str and len(report) == 64:
        detail.append(f"Report {report[:12]}")
    stand = item.get("input_sha256")
    if type(stand) is str and len(stand) == 64:
        detail.append(f"{'Data stand' if bot == 'CROSS' else 'Snapshot'} {stand[:12]}")
        if item.get("trial_id") == f"observed-{bot.lower()}-sim-{stand}":
            detail.append(f"Trial observed-{bot.lower()}-sim-{stand[:12]}")
    return ({"section": f"{research_scope} fit", "title": f"Observed {research_scope}",
             "value": headline, "detail": ". ".join(detail)},)


def _capture_training_job_cards(status: dict) -> tuple[dict[str, str], ...]:
    """Render only backend observations; never infer progress or process exit."""
    if "capture_training_job" not in status:
        return ()
    job = status["capture_training_job"]
    states = {"not_run", "unknown", "processing", "completed", "not_ready", "failed", "interrupted"}
    observations = {"not_run", "live", "stale", "dead", "reused", "unknown", "terminal"}
    valid = (type(job) is dict and type(job.get("schema_version")) is int
        and job["schema_version"] == 1 and type(job.get("unavailable")) is bool
        and type(job.get("state")) is str and job["state"] in states
        and type(job.get("observation")) is str and job["observation"] in observations
        and (job.get("mode") is None or type(job["mode"]) is str and job["mode"] in {"corpus", "fit"})
        and (job.get("stage") is None or type(job["stage"]) is str and job["stage"] in {"processing", "exporting", "terminal"})
        and all(type(job.get(key)) is bool for key in ("owner_verified", "freshness_known", "export_committed"))
        and (job.get("lease_held") is None or type(job["lease_held"]) is bool)
        and job.get("research_only") is True and job.get("promotion_eligible") is False
        and job.get("runtime_model_changed") is False)
    if not valid:
        job = {}
    if valid and job["state"] == "not_run" and job.get("last_successful_export") is None:
        return ()

    def count(value):
        return value if type(value) is int and 0 <= value <= 10**18 else None

    state = job.get("state", "unknown")
    if job.get("unavailable", True) and state != "not_run":
        state = "unknown"
    mode, observation = job.get("mode"), job.get("observation", "unknown")
    accepted = count(job.get("accepted_campaigns"))
    value = "Not assessed"
    detail = "The current job observation could not be verified."
    if state == "processing":
        if (observation == "live" and job.get("owner_verified") is True
                and job.get("freshness_known") is True and job.get("lease_held") is True
                and mode in ("corpus", "fit")):
            value = "Corpus job observed active" if mode == "corpus" else "Fit job observed active"
            detail = "The recorded process identity, lease and heartbeat were observed."
            if job.get("stage") == "exporting":
                detail += " The job reports that it is exporting its research report."
        else:
            value = {"stale": "Observation stale", "dead": "Owner no longer observed",
                     "reused": "Owner identity changed"}.get(observation, "Activity unverified")
            detail = "The saved processing state does not establish current activity."
        detail += " A heartbeat does not prove work progress."
    elif state == "completed" and job.get("export_committed") is True:
        if mode == "corpus" and job.get("training_state") == "not_requested":
            if accepted == 0:
                value, detail = "No qualified campaigns", "The research report was saved with zero accepted campaigns."
            else:
                value, detail = "Corpus exported", "A research corpus report was committed; no model fit was requested."
        elif mode == "fit" and job.get("training_state") == "fitted":
            value, detail = "Research model fitted", "A research model report was committed."
    elif state == "not_ready" and mode == "fit" and job.get("training_state") == "not_ready":
        value, detail = "Fit not ready", "The job did not produce a fitted model."
        if job.get("export_committed") is True:
            detail += " Its not-ready report was committed."
    elif state in ("failed", "interrupted"):
        value = "Failed" if state == "failed" else "Interrupted"
        detail = ("The job recorded a failure." if state == "failed" else
                  "The backend no longer verifies the recorded job owner as active.")
    elif state == "not_run":
        value, detail = "Not run", "No current attempt is recorded."
    if mode in ("corpus", "fit"):
        detail += " Requested operation: " + ("corpus preparation." if mode == "corpus" else "research model fit.")
    for key, label in (("started_utc", "Started"), ("updated_utc", "Last recorded update"),
                       ("finished_utc", "Job record finished")):
        stamp = _job_utc(job.get(key))
        if stamp:
            detail += f" {label}: {stamp}."
    age = job.get("heartbeat_age_seconds")
    if type(age) in (int, float) and 0 <= age <= 10**12 and math.isfinite(age):
        detail += f" Observed heartbeat age: {age:.0f} s."
    if accepted is not None and job.get("export_committed") is True:
        detail += f" {accepted:,} accepted campaigns in the export."
    exit_code = job.get("observer_exit_code")
    detail += (f" Observed process exit code: {exit_code}." if type(exit_code) is int and abs(exit_code) <= 2**32
               else " No OS process exit was observed.")
    detail += " Research only; this does not approve or activate a runtime model."

    previous = job.get("last_successful_export")
    history_value, history_detail = "Not recorded", "No successful corpus or fitted-model export is recorded."
    if previous is not None:
        history_value, history_detail = "Not assessed", "Previous export evidence could not be verified."
        if type(previous) is dict:
            previous_count = count(previous.get("accepted_campaigns"))
            kind = None
            if previous.get("mode") == "corpus" and previous.get("training_state") == "not_requested":
                kind = "No qualified campaigns" if previous_count == 0 else "Corpus exported"
            elif previous.get("mode") == "fit" and previous.get("training_state") == "fitted":
                kind = "Research model fitted"
            stamp = _job_utc(previous.get("finished_utc"))
            hashes = all(type(previous.get(key)) is str and len(previous[key]) == 64
                         and all(char in "0123456789abcdef" for char in previous[key])
                         for key in ("report_sha256", "export_sha256"))
            if kind and stamp and hashes and previous_count is not None:
                history_value = f"{kind} · {stamp}"
                history_detail = (f"{previous['accepted_campaigns']:,} accepted campaigns. "
                    "This saved export is separate from the current attempt. "
                    "It does not prove current process activity, model approval or runtime activation.")
    if not valid or state == "unknown" and previous is None:
        history_value, history_detail = "Not assessed", "Previous export evidence could not be verified."
    return tuple({"section": "Capture training job", "layout": "wide", "title": title,
                  "value": text, "detail": evidence}
                 for title, text, evidence in (("Current attempt", value, detail),
                    ("Last successful export", history_value, history_detail)))


def _capture_research_cards(status: dict) -> tuple[dict[str, str], ...]:
    """Present stored strategy progress without inferring a running job or fitter."""
    research = status.get("capture_research")
    states = {"unknown": "Not assessed", "not_run": "Not run",
              "partial": "Partial", "complete": "Research complete",
              "budget_blocked": "Budget paused"}
    if (type(research) is not dict or type(research.get("state")) is not str
            or research["state"] not in states
            or type(research.get("schema_version")) is not int
            or research["schema_version"] != 1
            or type(research.get("unavailable")) is not bool
            or research.get("research_only") is not True
            or research.get("promotion_eligible") is not False
            or research.get("runtime_model_changed") is not False):
        research = {}

    def count(key):
        value = research.get(key)
        return value if type(value) is int and 0 <= value <= 10**18 else None

    def utc(key):
        value = research.get(key)
        if type(value) is not str or len(value) > 40 or not value.isascii():
            return None
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if (parsed.tzinfo is not None
                    and parsed.utcoffset() == timezone.utc.utcoffset(parsed)
                    and parsed.isoformat().replace("+00:00", "Z") == value):
                return value
        except ValueError:
            pass
        return None

    if research.get("unavailable", True):
        research = {}
    state = research.get("state", "unknown")
    completed, total = count("completed_entities"), count("total_entities")
    pending, remaining = count("pending_entities"), count("remaining_timestamps")
    saved = count("saved_generations")
    progress = (f"{completed:,} of {total:,} entities completed. "
                if completed is not None and total is not None else "Completion counts unavailable. ")
    progress += (f"{saved:,} saved generations across entity heads."
                 if saved is not None else "Saved progress not recorded.")
    remaining_text = (f"{remaining:,} timestamps · {pending:,} entities pending"
                      if remaining is not None and pending is not None else "Not assessed")
    reasons = {"run_budget": "Run budget reached", "input_work_budget": "Input work budget reached",
               "deadline_budget": "Time budget reached",
               "deadline_before_native_call": "Time budget reached before native evaluation"}
    recorded_reasons = research.get("budget_reasons")
    budget = "; ".join(dict.fromkeys(reasons[item] for item in recorded_reasons[:4]
        if type(item) is str and item in reasons)) if type(recorded_reasons) is list else ""
    work_detail = (budget + ". " if budget else "")
    work_detail += "Stored remaining work; this does not indicate an active process."
    cutoff = utc("dataset_as_of_utc")
    observed_detail = "Recorded publication time; not a freshness or running-process check."
    if cutoff:
        observed_detail += f" Dataset cutoff: {cutoff}."
    scope_detail = "Strategy research does not confirm model fitting, approval or live activation."
    if saved and state in ("partial", "budget_blocked"):
        scope_detail += " Saved checkpoints retain progress for continuation."
    rows = (
        ("Research progress", states[state], progress),
        ("Remaining work", remaining_text, work_detail),
        ("Last observed · UTC", utc("last_update_utc") or "Not recorded", observed_detail),
        ("Research scope", "Strategy research only", scope_detail),
    )
    return tuple({"section": "Capture strategy research", "title": title,
                  "value": value, "detail": detail} for title, value, detail in rows)


def _original_model_review_cards(status):
    value = status.get("original_model_review")
    if value is None or type(value) is dict and value.get("reason") == "model_review_missing":
        return ()
    try:
        from trading.model_review_status import validate_original_model_review
        if type(value) is not dict or value.get("unavailable") is True:
            raise ValueError("saved review unavailable")
        review = validate_original_model_review({k:v for k,v in value.items()
            if k not in {"unavailable", "saved_age_seconds", "dataset_age_seconds"}})
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return ({"section":"Saved model review", "layout":"wide", "title":"Saved model evidence",
            "value":"Not assessed", "detail":"The saved model review could not be verified."},)
    report, artifact, slot = review["report"], review["artifact"], review["slot"]
    scope = report["scope"]
    spot_sim = scope["bot"] in ("SPOT", "TREND") and scope["market_type"] == "spot" and scope["execution_mode"] == "SIM"
    def short(value):return "Not observed" if value is None else value[:12]
    domain = f"{scope['bot']} · {scope['execution_mode']} · {scope['venue']} · {scope['market_type']}"
    detail = ("Saved report " + short(report["report_sha256"]) + ". Artifact "
        + ("not bound." if artifact is None else short(artifact["artifact_sha256"]) + ".")
        + " This view does not approve or activate a model.")
    units, unit_detail = "Not established", "An incomplete or unbound contract does not establish model units or cost policy."
    if artifact is not None and artifact["contract_state"] == "complete":
        units = artifact["output_unit"] or "Not established"
        unit_detail = (f"Denominator: {artifact['denominator_basis']}. Label: {artifact['label_basis']}. "
            f"Cost policy: {artifact['cost_policy']}. Saved declared contract; no execution approval.")
    if scope.get("scope_version") == 2:
        domain += " - Scope 2 research"
        detail += " " + {
            "not_requested": "No artifact review was requested.",
            "no_fitted_model": "No fitted model was published.",
            "reader_profile_unavailable": "The native reader profile for this scope is unavailable.",
        }[report["scope2_candidate_status"]]
    if spot_sim:
        state = {"corpus_only":"Recorded research data", "fit_unready":"Not ready for fitting", "fitted":"Fitted research model"}[report["state"]]
        domain += " - " + state
        detail = ("Saved SIM research report " + short(report["report_sha256"]) + ". "
            + "This view does not approve or activate a model.")
        if report["state"] == "fit_unready":
            gaps = report["modeled_training"]["fit_gaps"]
            detail += (f" Modeled SIM campaigns: {gaps['actual_rows']:,} / {gaps['required_rows']:,}; "
                f"UTC day groups: {gaps['actual_UTC_day_groups']:,} / {gaps['minimum_necessary_groups']:,}. "
                "These are minimum necessary counts; further checks apply.")
        units = "Modeled quote return (basis points)"
        unit_detail = ("SIM campaign returns use modeled entry and exit costs, relative to the entry investment and modeled entry fee. "
            + ("No fitted artifact is recorded." if artifact is None else "Saved research contract; no execution approval."))
    def age(name):
        number=value.get(name)
        return f"{number:.0f} s" if type(number) in (int,float) and math.isfinite(number) and 0<=number<=10**12 else "unknown"
    time_detail = (f"Saved view: {review['saved_at_utc']} (age {age('saved_age_seconds')}). "
        f"Dataset age: {age('dataset_age_seconds')}. {report['qualified_labels']} labels in the recorded corpus.")
    if spot_sim:time_detail = time_detail.replace(" labels in the recorded corpus.", " modeled SIM campaigns in the recorded corpus.")
    coverage = report["raw_coverage"]
    time_detail += (f" Raw coverage: {coverage['known_rows']} known, {coverage['unknown_rows']} unknown."
        if coverage["state"] == "known" else " Raw coverage not established.")
    slot_value = (f"Saved generation {slot['generation']}" if slot["state"] == "snapshot" else
        f"Saved empty slot · generation {slot['generation']}" if slot["state"] == "empty" else "Not observed")
    slot_detail = ("No native slot read is recorded; no bootstrap generation is inferred." if slot["state"] == "unavailable" else
        f"Read recorded: {slot['read_recorded_at_utc']}. Native UTC clock: {slot['native_clock_status']}. "
        f"Active artifact {short(slot['active_artifact_sha256'])}; head {short(slot['head_event_sha256'])}; "
        f"previous artifact {short(slot['prior_artifact_sha256'])}. Saved observation only.")
    cards = [("Artifact scope",domain,detail),("Model units and costs",units,unit_detail),
        ("Dataset cutoff · UTC",report["dataset_as_of_utc"],time_detail),("Observed DEV slot",slot_value,slot_detail)]
    draft = review["dev_request_draft"]
    if draft is not None:
        cards.append(("DEV request draft",draft["action"] + " · " + draft["state"],
            f"Saved CAS generation {draft['expected_generation']}, head {short(draft['expected_head_event_sha256'])}, "
            f"target {short(draft['new_artifact_sha256'])}. Draft only; no authority or execution."
            + (" Missing evidence: " + draft["unavailable_reason"] if draft["unavailable_reason"] else "")))
    return tuple({"section":"Saved model review","layout":"wide","title":title,
        "value":text,"detail":evidence} for title,text,evidence in cards)


def _research_process_cards(status: dict) -> tuple[dict[str, str], ...]:
    """Present only the manager's bounded process observation, never authority."""
    value = status.get("research_process")
    states = {"idle", "starting", "ready", "requested", "running",
              "cleanup_pending", "cancelling", "awaiting_exit", "completed",
              "failed", "cancelled", "expired", "unconfirmed"}
    if (type(value) is not dict or type(value.get("state")) is not str
            or value["state"] not in states):
        return ()
    state = value["state"]
    active = value.get("active") is True
    closed = value.get("resources_closed") is True
    if state == "completed" and (active or not closed):
        state = "unconfirmed"
    labels = {
        "idle": ("Not started", "No research child has been started."),
        "starting": ("Starting", "The owned research process tree is being established."),
        "ready": ("Ready", "The research child is ready. Explicit evaluation ends collection; readiness does not prove dataset coverage."),
        "requested": ("Requested", "Research was requested; this does not prove work progress."),
        "running": ("Running", "Research is active; this does not prove work progress."),
        "cleanup_pending": ("Cleanup pending", "Research resources are closing."),
        "cancelling": ("Cancellation requested", "Cleanup is still being observed."),
        "awaiting_exit": ("Awaiting process exit", "Resource closure was reported; process-tree exit is still checked."),
        "completed": ("Research complete", "The owned process tree exited cleanly; saved review is shown separately."),
        "failed": ("Research failed", "The controller reported failure; no model approval or activation is implied."),
        "cancelled": ("Research cancelled", "The request was cancelled and process cleanup is observed separately."),
        "expired": ("Research expired", "A bounded research deadline expired; process cleanup is observed separately."),
        "unconfirmed": ("Outcome unconfirmed", "The saved result does not establish a verified clean completion."),
    }
    title, detail = labels[state]
    if active and state not in {"cancelling", "cleanup_pending", "awaiting_exit"}:
        detail += " Process ownership remains active."
    if value.get("error_type") and state in {"failed", "expired", "unconfirmed"}:
        error_type = value["error_type"]
        if type(error_type) is str and error_type.isidentifier():
            detail += " Controller error type: " + error_type[:80] + "."
    return ({"section": "SIM research process", "layout": "wide",
             "title": "Current research run", "value": title,
             "detail": detail + " Research does not approve or activate a runtime model."},)


def training_status_cards(status: dict | None) -> tuple[dict[str, str], ...]:
    """Display evidence without deriving model approval or runtime authority."""
    status = status if isinstance(status, dict) else {}

    def text(key: str, fallback: str) -> str:
        value = status.get(key)
        if not isinstance(value, str) or not value.strip():
            return fallback
        # Normalize whitespace and cap the text passed to either renderer.
        return " ".join(value.split())[:400]

    return (
        {"title": "Data readiness",
         "value": text("data_status", "Not assessed"),
         "detail": text("data_detail", "No verified training report is available.")},
        {"title": "Latest training · UTC",
         "value": text("last_run_utc", "Not recorded"),
         "detail": "Recorded training time; dataset age is assessed separately."},
        {"title": "Validation result",
         "value": text("result_status", "Not assessed"),
         "detail": text("result_detail", "Training results are unavailable.")},
        {"title": "Model approval",
         "value": text("approval_status", "No approval recorded"),
         "detail": text("approval_detail", "Training completion does not confirm live activation.")},
    ) + _capture_research_cards(status) + _capture_training_job_cards(status) + _observed_sim_worker_cards(status) + _original_model_review_cards(status) + _research_process_cards(status)
