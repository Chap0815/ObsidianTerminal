"""Join a DEV shadow-model decision to a booked original FUTURES SIM campaign."""

from collections import Counter
from dataclasses import asdict
from datetime import datetime
import math

from trading.capture_replay_validation import _evidence_timestamp
from trading.entry_model_pin import _model_feature_snapshot
from trading.entry_model_pin_store import DevPinAuthority, read_original_entry_model_pin
from trading.observed_futures_sim_campaign import (
    FuturesSimJournalUnavailable,
    _scan_observed_futures_sim,
    read_observed_futures_sim_campaign,
)
from trading.observed_futures_sim_training import _label, read_observed_futures_sim_research_model
from trading.profit_experiments import LinearExpectancyModel, decide_net_expectancy


class _OtherResearchFit(ValueError):
    """A valid pin may belong to a different model in the same deployment."""


# Match the fixed net-return sensitivities in the microstructure research.
_COST_SURCHARGE_BPS = (5, 10, 20)
_TOP_OF_BOOK_PARTICIPATION_LIMIT = 0.10


def read_observed_futures_sim_prediction(
    connection, entry_id, *, as_of_ms, pin_connection, pin_authority, deadline,
    research_registry=None, research_report=None, research_input_sha256=None,
):
    """Read a diagnostic association across two caller-owned DEV sources.

    The cutoff applies to the booking snapshot. The model pin is read now and
    carries its original decision interval, rather than a historical commit ACK.
    """
    if connection is pin_connection or type(pin_authority) is not DevPinAuthority:
        raise ValueError("forward SIM diagnostics require a separate authorized DEV pin connection")
    research_inputs = (research_registry, research_report, research_input_sha256)
    match_research_fit = any(value is not None for value in research_inputs)
    if match_research_fit and any(value is None for value in research_inputs):
        raise ValueError("a registered SIM fit requires its explicit registry, export and input digest")
    campaign = read_observed_futures_sim_campaign(connection, entry_id, as_of_ms=as_of_ms)
    fit = None
    if match_research_fit:
        fit = read_observed_futures_sim_research_model(
            research_registry, research_report, input_sha256=research_input_sha256,
            manifest_sha256=_research_build(campaign)["deploy_manifest_sha256"],
        )
    return _join_prediction(campaign, pin_connection=pin_connection, pin_authority=pin_authority,
                            deadline=deadline, fit=fit)


def _research_build(campaign):
    scope = campaign["scope"]
    if scope["venue"] != "mexc":
        raise ValueError("registered FUTURES SIM fit requires the MEXC campaign scope")
    build = scope.get("entry_process_build")
    if build is None:
        raise FuturesSimJournalUnavailable("original_prediction_build_unavailable")
    return build


def _join_prediction(campaign, *, pin_connection, pin_authority, deadline, fit):
    entry_id = campaign["entry_id"]
    result = read_original_entry_model_pin(
        pin_connection, entry_id=entry_id, scope_sha256=pin_authority.scope_sha256,
        dev_authority=pin_authority, deadline=deadline,
    )
    if result.state != "recorded":
        raise FuturesSimJournalUnavailable("original_shadow_prediction_pin_unavailable")
    record = result.data
    context = record["context"]
    core = record["decision_core"]
    selection = record["selection_payload"]
    scope = campaign["scope"]
    expected_scope = {
        "bot": scope["bot_name"], "execution_mode": scope["mode"], "account_scope": None,
        "venue": scope["venue"], "market_type": scope["market_type"],
        "symbol": scope["venue_symbol"], "direction": scope["direction"],
    }
    if (scope["bot_name"] != "FUTURES" or scope["mode"] != "SIM" or scope["market_type"] != "swap"
            or any(context["caller_scope"][key] != value for key, value in expected_scope.items())):
        raise ValueError("original shadow prediction scope differs from the booked SIM campaign")
    if (context["gate_mode"] != "shadow" or core["allowed"] is not True
            or core["availability_status"] != "legacy_unbound" or record["capsule"] is not None
            or selection is None or selection["kind"] not in ("legacy_numeric_model_snapshot_v1",
                                                               "legacy_numeric_model_snapshot_v2")
            or selection["numeric_payload"] is None or core["probability_positive"] is None):
        raise FuturesSimJournalUnavailable("original_shadow_numeric_prediction_unavailable")

    model_read = selection["actual_model_read_interval"]
    decision = context["actual_model_decision_interval"]
    candidate_time = _evidence_timestamp(campaign["candidate_time"])
    if (model_read["status"] != "known" or decision["status"] != "known"
            or model_read["process_nonce"] != decision["process_nonce"]
            or model_read["clock_loaded_manifest_sha256"] != decision["clock_loaded_manifest_sha256"]
            or model_read["monotonic_after_ns"] > decision["monotonic_before_ns"]
            or candidate_time is None or decision["upper_ms"] < candidate_time.timestamp() * 1000
            or decision["lower_ms"] > campaign["decision_upper_ms"]
            or decision["upper_ms"] >= campaign["entry_fill_time_ms"]):
        raise FuturesSimJournalUnavailable("original_shadow_prediction_order_unproven")

    model = LinearExpectancyModel(**selection["numeric_payload"])
    recorded_features_sha256 = selection.get("consumed_features_sha256")
    if recorded_features_sha256 is not None:
        snapshot = _model_feature_snapshot(model, campaign["features"])
        if snapshot is None or snapshot[1] != recorded_features_sha256:
            raise ValueError("features consumed by the pinned model differ from the booked SIM candidate")
    replayed = asdict(decide_net_expectancy(model, campaign["features"], mode="shadow"))
    if any(core[key] != value for key, value in replayed.items()):
        raise ValueError("original shadow prediction differs when replayed on the observed SIM candidate features")

    report = {
        "kind": "observed_futures_sim_prediction_close_v1",
        "research_only": True,
        "promotion_eligible": False,
        "prediction_availability": "legacy_unbound",
        "historical_pin_commit_verified": False,
        "account_truth_verified": False,
        "source_authority_verified": False,
        "entry_id": entry_id,
        "scope": scope,
        "pin_scope_sha256": record["scope_sha256"],
        "pin_record_sha256": record["record_sha256"],
        "decision_sha256": core["decision_sha256"],
        "model_snapshot_sha256": selection["payload_sha256"],
        "consumed_features_sha256": recorded_features_sha256,
        "consumed_features_verified": recorded_features_sha256 is not None,
        "model_version": core["model_version"],
        "expected_net_bps": core["expected_net_bps"],
        "probability_positive": core["probability_positive"],
        "shadow_allowed": core["shadow_allowed"],
        "prediction_lower_ms": decision["lower_ms"],
        "prediction_upper_ms": decision["upper_ms"],
        "prediction_before_prefill_verified": decision["upper_ms"] < campaign["decision_lower_ms"],
        "prefill_lower_ms": campaign["decision_lower_ms"],
        "prefill_upper_ms": campaign["decision_upper_ms"],
        "candidate_time": campaign["candidate_time"],
        "entry_fill_time_ms": campaign["entry_fill_time_ms"],
        "label_closed_time": campaign["label_closed_time"],
        "label_available_by_ms": campaign["label_available_by_ms"],
        "booked_net_usdt": campaign["booked_net_usdt"],
        "booked_fees_usdt": campaign["booked_fees_usdt"],
        "booked_modeled_funding_usdt": campaign["booked_modeled_funding_usdt"],
        "entry_pair_sha256": campaign["entry_pair_sha256"],
        "feature_receipt_sha256": campaign["feature_receipt_sha256"],
        "prefill_binding_availability_sha256": campaign["prefill_binding_availability_sha256"],
        "fragment_receipt_sha256": [fragment["availability_sha256"] for fragment in campaign["fragments"]],
    }
    ack = result.to_native()["first_commit_ack"]
    if ack is not None:
        interval = ack["observed_interval"]
        report["pin_commit_ack_sha256"] = ack["ack_sha256"]
        report["pin_commit_ack_upper_ms"] = interval["upper_ms"]
        report["historical_pin_commit_verified"] = (
            interval["process_nonce"] == decision["process_nonce"]
            and interval["clock_loaded_manifest_sha256"] == decision["clock_loaded_manifest_sha256"]
            and interval["monotonic_before_ns"] >= decision["monotonic_after_ns"]
            and interval["upper_ms"] < campaign["entry_fill_time_ms"]
        )
    if fit is not None:
        build = _research_build(campaign)
        if fit.deploy_build_id != build["deploy_build_id"] or fit.deploy_manifest_sha256 != build["deploy_manifest_sha256"]:
            raise ValueError("registered SIM fit differs from the pinned entry model or build")
        if fit.model != model:
            raise _OtherResearchFit("registered SIM fit differs from the pinned entry model or build")
        if fit.training_as_of >= candidate_time:
            raise ValueError("registered SIM fit cutoff must predate the entry candidate")
        report["registered_research_fit"] = {
            "trial_id": fit.trial_id,
            "input_sha256": fit.input_sha256,
            "report_sha256": fit.report_sha256,
            "model_sha256": fit.model_sha256,
            "training_as_of": fit.training_as_of.isoformat(),
            "publication_before_candidate_verified": False,
            "publication_before_model_read_verified": False,
        }
        if fit.publication_observation is not None:
            evidence = fit.publication_observation
            publication = evidence["observed_interval"]
            report["registered_research_fit"].update(
                publication_observation_sha256=evidence["observation_sha256"],
                publication_upper_ms=publication["upper_ms"],
                publication_before_model_read_verified=(
                    publication["clock_loaded_manifest_sha256"] == model_read["clock_loaded_manifest_sha256"]
                    and publication["upper_ms"] < model_read["lower_ms"]
                    and (publication["process_nonce"] != model_read["process_nonce"]
                         or publication["monotonic_after_ns"] <= model_read["monotonic_before_ns"])
                ),
            )
    return report


def _booked_cost_sensitivity(campaign):
    booked_net = campaign["booked_net_usdt"]
    entry_notional = campaign["entry_notional_usdt"]
    # Double fees and adverse funding, and remove any funding credits. Apply
    # the increment to booked net to retain its cash rounding and fill prices.
    extra_funding = math.fsum(abs(fragment["booked_modeled_funding_usdt"]) for fragment in campaign["fragments"])
    extra_fees = campaign["booked_fees_usdt"]
    return dict(entry_notional_usdt=entry_notional,
        entry_spread_bps=campaign["entry_spread_bps"],
        entry_shortfall_vs_mid_bps=campaign["entry_shortfall_bps"],
        extra_fees_usdt=extra_fees, extra_modeled_funding_usdt=extra_funding,
        net_under_fee_funding_stress_usdt=math.fsum((booked_net, -extra_fees, -extra_funding)),
        net_under_fixed_entry_notional_surcharge_usdt={
            str(bps): math.fsum((booked_net, -entry_notional * (bps / 10_000))) for bps in _COST_SURCHARGE_BPS})


def _entry_notional_allocations(campaign):
    """Allocate the original entry notional once across the closing legs."""
    entry_notional = campaign["entry_notional_usdt"]
    fragments = campaign["fragments"]
    quantity = math.fsum(fragment["base_quantity"] for fragment in fragments)
    return [entry_notional * (fragment["base_quantity"] / quantity) for fragment in fragments]


def _booked_execution_exposure(campaign):
    """Measure turnover and time-weighted entry notional from closed fragments."""
    entry_notional = campaign["entry_notional_usdt"]
    opened = campaign["entry_fill_time_ms"]
    fragments = campaign["fragments"]
    allocations = _entry_notional_allocations(campaign)
    quotes = [fragment["exit_quote"] for fragment in fragments]
    exit_notional = math.fsum(fragment["base_quantity"] * quote["fill_price"]
                             for fragment, quote in zip(fragments, quotes, strict=True))
    return dict(entry_notional_usdt=entry_notional, exit_notional_usdt=exit_notional,
        turnover_usdt=math.fsum((entry_notional, exit_notional)),
        entry_notional_time_lower_usdt_seconds=math.fsum(
            share * ((quote["fill_lower_ms"] - opened) / 1000) for share, quote in zip(allocations, quotes, strict=True)),
        entry_notional_time_upper_usdt_seconds=math.fsum(
            share * ((quote["fill_upper_ms"] - opened) / 1000) for share, quote in zip(allocations, quotes, strict=True)))


def _realized_drawdown_bounds(rows):
    """Bound realized USDT drawdown for the included booked fragments."""
    events = sorted((fragment["exit_quote"]["fill_lower_ms"], fragment["exit_quote"]["fill_upper_ms"],
                     fragment["booked_net_usdt"])
                    for row in rows for fragment in row["booking_fragments"])
    groups = []
    for earliest, latest, net in events:
        if not groups or earliest > groups[-1][0]:
            groups.append((latest, [net]))
        else:
            previous_latest, outcomes = groups[-1]
            outcomes.append(net)
            groups[-1] = (max(previous_latest, latest), outcomes)

    balance = confirmed_peak = possible_peak = lower = upper = 0.0
    for _, outcomes in groups:
        gains = math.fsum(net for net in outcomes if net > 0)
        losses = math.fsum(net for net in outcomes if net < 0)
        # The final balance is known for each group. Within a group the
        # adverse ordering can put every loss ahead of the next recovery.
        upper = max(upper, possible_peak - math.fsum((balance, losses)))
        possible_peak = max(possible_peak, math.fsum((balance, gains)))
        balance = math.fsum((balance, gains, losses))
        confirmed_peak = max(confirmed_peak, balance)
        lower = max(lower, confirmed_peak - balance)
    return dict(fragment_count=len(events), overlapping_groups=sum(len(outcomes) > 1 for _, outcomes in groups),
                max_drawdown_lower_usdt=lower, max_drawdown_upper_usdt=upper)


def _booked_prediction_quality(rows):
    """Score the pinned predictions once per accepted closed position."""
    if not rows:
        return None
    count = len(rows)
    positive = sum(row["outcome"] for row in rows)
    errors = [row["expected_net_bps"] - row["booked_net_bps"] for row in rows]
    finite_errors = all(math.isfinite(error) for error in errors)
    return dict(position_count=count, positive_positions=positive,
        mean_predicted_probability=math.fsum(row["probability_positive"] / count for row in rows),
        positive_fraction=positive / count,
        brier_score=math.fsum((row["probability_positive"] - row["outcome"]) ** 2 / count for row in rows),
        has_probability_variation=len({row["probability_positive"] for row in rows}) > 1,
        has_outcome_variation=0 < positive < count,
        mean_signed_error_bps=math.fsum(error / count for error in errors) if finite_errors else None,
        mean_absolute_error_bps=math.fsum(abs(error) / count for error in errors) if finite_errors else None)


def read_observed_futures_sim_forward(
    snapshot_root, *, period_start, as_of, manifest_sha256, research_registry, research_report,
    research_input_sha256, pin_connection, pin_authority, deadline,
):
    """Collect original forward rows for one registered model from a bounded SIM snapshot."""
    if (type(pin_authority) is not DevPinAuthority
            or any(not isinstance(value, datetime) or value.utcoffset() is None for value in (period_start, as_of))
            or as_of <= period_start):
        raise ValueError("authorized pin reader and chronological forward window required")
    fit = read_observed_futures_sim_research_model(
        research_registry, research_report, input_sha256=research_input_sha256, manifest_sha256=manifest_sha256,
    )
    if period_start <= fit.training_as_of:
        raise ValueError("registered SIM forward window must follow the training cutoff")
    start_ms = period_start.timestamp() * 1000
    rows, days, gaps = [], set(), Counter()
    entry_capacity_samples, entry_capacity_gaps = [], Counter()

    def consume(campaign):
        closed = _evidence_timestamp(campaign["label_closed_time"])
        if not period_start <= closed <= as_of:
            return
        scope = campaign["scope"]
        if scope["venue"] != "mexc" or scope.get("entry_process_build", {}).get("deploy_manifest_sha256") != manifest_sha256:
            gaps["other_or_missing_entry_build"] += 1
            return
        if campaign["missing_evidence"]:
            gaps.update(campaign["missing_evidence"])
            return
        close_builds = [fragment["close_origin_process_build"]["process_build"] for fragment in campaign["fragments"]]
        if any((build["deploy_manifest_sha256"], build["deploy_build_id"]) != (manifest_sha256, fit.deploy_build_id)
               for build in close_builds):
            gaps["economic_close_build_differs"] += 1
            return
        try:
            label = _label(campaign)
            row = _join_prediction(campaign, pin_connection=pin_connection, pin_authority=pin_authority,
                                   deadline=deadline, fit=fit)
        except FuturesSimJournalUnavailable as exc:
            gaps[str(exc)] += 1
            return
        except _OtherResearchFit:
            gaps["other_registered_model"] += 1
            return
        checks = {
            "prediction_outside_forward_window": row["prediction_lower_ms"] >= start_ms,
            "model_publication_before_read_unproven": row["registered_research_fit"]["publication_before_model_read_verified"],
            "consumed_features_unproven": row["consumed_features_verified"],
            "original_pin_commit_unproven": row["historical_pin_commit_verified"],
        }
        missing = [key for key, passed in checks.items() if not passed]
        if missing:
            gaps.update(missing)
            return
        capacity = campaign["entry_capacity"]
        if "gap" in capacity:
            entry_capacity_gaps[capacity["gap"]] += 1
        else:
            capacity = dict(capacity, within_limit=capacity["participation_rate"] <= _TOP_OF_BOOK_PARTICIPATION_LIMIT)
            entry_capacity_samples.append(capacity)
        days.add(closed.date().isoformat())
        rows.append(dict(row, outcome=int(row["booked_net_usdt"] > 0),
            booked_net_bps=label.net_return_bps,
            entry_top_of_book_capacity=capacity,
            cost_sensitivity=_booked_cost_sensitivity(campaign),
            execution_exposure=_booked_execution_exposure(campaign),
            exit_reason=campaign["exit_reason"],
            booking_fragments=[dict(receipt_sha256=fragment["availability_sha256"],
                                    base_quantity=fragment["base_quantity"],
                                    booked_net_usdt=fragment["booked_net_usdt"],
                                    economic_close_build=origin,
                                    booking_build=fragment["booking_process_build"]["process_build"],
                                    exit_quote=fragment["exit_quote"],
                                    exit_capacity_gap="ticker_without_executable_quantity")
                               for fragment, origin in zip(campaign["fragments"], close_builds, strict=True)]))

    coverage = _scan_observed_futures_sim(snapshot_root, as_of=as_of, consume=consume, manifest_sha256=manifest_sha256,
                                         include_entry_capacity=True)
    sensitivity = None
    execution_exposure = None
    if rows:
        per_position = [row["cost_sensitivity"] for row in rows]
        sensitivity = dict(position_count=len(per_position),
            net_under_fee_funding_stress_usdt=math.fsum(row["net_under_fee_funding_stress_usdt"] for row in per_position),
            net_under_fixed_entry_notional_surcharge_usdt={str(bps): math.fsum(
                row["net_under_fixed_entry_notional_surcharge_usdt"][str(bps)] for row in per_position)
                for bps in _COST_SURCHARGE_BPS})
        execution_exposure = {key: math.fsum(row["execution_exposure"][key] for row in rows)
                              for key in rows[0]["execution_exposure"]}
    return dict(kind="observed_futures_sim_forward_research_v1", period_start=period_start.isoformat(),
        as_of=as_of.isoformat(), manifest_sha256=manifest_sha256, build_id=fit.deploy_build_id,
        trial_id=fit.trial_id, research_input_sha256=fit.input_sha256, model_sha256=fit.model_sha256,
        accepted_campaigns=len(rows), booked_utc_days=sorted(days), positions=rows,
        journal_coverage=coverage, forward_gaps=dict(sorted(gaps.items())),
        cost_sensitivity=sensitivity, execution_exposure=execution_exposure,
        realized_drawdown=_realized_drawdown_bounds(rows) if rows else None,
        booked_prediction_quality=_booked_prediction_quality(rows),
        entry_top_of_book_capacity=dict(max_participation_rate=_TOP_OF_BOOK_PARTICIPATION_LIMIT,
            observed_positions=len(entry_capacity_samples),
            positions_over_limit=sum(not row["within_limit"] for row in entry_capacity_samples),
            gaps=dict(sorted(entry_capacity_gaps.items()))),
        exit_capacity_gaps={"ticker_without_executable_quantity": sum(len(row["booking_fragments"]) for row in rows)}
        if rows else {},
        capacity_evidence_present=False, cost_stress_evidence_present=False,
        research_only=True, promotion_eligible=False)
