"""Dependency-light causal feature logging for later expectancy research."""
from __future__ import annotations

import math
import os
import threading
import time
import uuid

from bot_utils.runtime_threads import thread_definitely_never_started
from trading.candidate_feature_evidence import FeatureContext, FeatureReceiptOutput


EXPECTANCY_FEATURES: dict[str, tuple[str, ...]] = {
    "CROSS": ("score", "spread_bps", "side_sign", "target_side_count"),
    "FUTURES": (
        "score", "spread_bps", "funding_rate_pct", "oi_change_pct",
        "change_pct", "btc_change_pct",
    ),
    "FUTREND": (
        "score", "spread_bps", "funding_rate_pct", "trend_votes",
        "realized_vol",
    ),
    "SPOT": (
        "score", "confidence", "change_pct", "rsi_15m", "rsi_1h", "rsi_4h",
    ),
    "TREND": ("trend_votes", "realized_vol", "size_multiplier"),
}

# Version 1 remains the runtime-compatible baseline.  New schemas are additive
# and research tooling must never mix rows from different versions.
EXPECTANCY_FEATURE_SCHEMAS: dict[str, dict[int, tuple[str, ...]]] = {
    bot: {1: features} for bot, features in EXPECTANCY_FEATURES.items()
}
EXPECTANCY_FEATURE_SCHEMAS["CROSS"][2] = (
    *EXPECTANCY_FEATURES["CROSS"],
    "rank_position",
    "rank_count",
    "return_pct",
    "funding_rate_pct",
    "universe_count",
    "universe_median_return_pct",
    "universe_dispersion_pct",
    "market_breadth_positive_pct",
    "long_short_separation_pct",
    "separation_to_dispersion",
    "btc_return_pct",
    "btc_realized_vol_24h_pct",
    "average_pairwise_correlation",
    "correlation_pair_count",
    "liquidity_max_symbol_share",
    "expected_funding_carry_8h_pct",
    "funding_coverage",
)

_RETENTION_LOCK = threading.Lock()
_NEXT_RETENTION_CHECK = 0.0
_RETENTION_RUNNING = False
_RETENTION_THREAD: threading.Thread | None = None
_RETENTION_GENERATION = None
_RETENTION_TERMINAL = False
_RETENTION_INTERVAL_SECONDS = 3600.0
_RETENTION_RETRY_SECONDS = 60.0
_RETENTION_ADVISORY_LOCK_NAME = "research_telemetry_retention"
_RETENTION_ADVISORY_TTL_SECONDS = 900
_FEATURE_PROCESS_NONCE = uuid.uuid4().hex


def capture_prefill_feature_observation(*, entry_id, receipt, context, deadline_monotonic=None):
    """Re-read real committed feature evidence before the actual SIM calculation.

    Missing storage/clock authority is observational unavailability, never an
    entry gate. A restart finalizer must not call this function to mint history.
    """
    try:
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return None
        from trading.candidate_feature_evidence import (
            build_prefill_observation, normalize_feature_receipt,
        )
        from core.database import get_candidate_feature_receipt
        from core.clock import availability_time_interval_ms

        expected = normalize_feature_receipt(receipt, expected_entry_id=entry_id,
                                              expected_context=context)
        if expected["context"]["schema_version"] in (3, 4):
            from trading.futures_sim_entry_build import verify_futures_sim_entry_publication

            if not verify_futures_sim_entry_publication(entry_id, expected["context"]["entry_process_build"], "prefill"):
                return None
        retrieved = get_candidate_feature_receipt(
            entry_id=entry_id, expected_fact_sha256=expected["feature_fact_sha256"], context=context,
            **({"deadline": deadline_monotonic} if deadline_monotonic is not None else {}))
        retrieved = normalize_feature_receipt(retrieved, expected_entry_id=entry_id,
                                               expected_context=context,
                                               expected_fact_sha256=expected["feature_fact_sha256"])
        if retrieved != expected:
            return None
        received_monotonic = time.monotonic()
        if expected["context"]["bot_name"] == "CROSS":
            cross_deadline = received_monotonic + .005
            deadline_monotonic = cross_deadline if deadline_monotonic is None else min(deadline_monotonic, cross_deadline)
        interval = (availability_time_interval_ms() if deadline_monotonic is None
                    else availability_time_interval_ms(deadline_monotonic=deadline_monotonic))
        before_sim_execution = time.monotonic()
        if deadline_monotonic is not None and before_sim_execution >= deadline_monotonic:
            return None
        return build_prefill_observation(retrieved, process_nonce=_FEATURE_PROCESS_NONCE,
            retrieved_monotonic=received_monotonic,
            before_sim_execution_monotonic=before_sim_execution, decision_interval_ms=interval)
    except Exception:
        return None


def _log_telemetry_error(context: str, exc: BaseException) -> None:
    try:
        from bot_utils.silent_log import silent_log

        silent_log(context, exc)
    except Exception:
        pass


def _run_retention_cleanup() -> None:
    global _NEXT_RETENTION_CHECK, _RETENTION_RUNNING, _RETENTION_THREAD
    failure = None
    acquired = False
    contended = False
    holder_id = (
        f"retention:{os.getpid()}:{threading.get_native_id()}:"
        f"{time.monotonic_ns()}"
    )
    try:
        from core.database import (
            acquire_advisory_lock,
            enforce_research_telemetry_retention,
            release_advisory_lock,
        )

        acquired = acquire_advisory_lock(
            _RETENTION_ADVISORY_LOCK_NAME,
            holder_id,
            ttl_sec=_RETENTION_ADVISORY_TTL_SECONDS,
        )
        if not acquired:
            contended = True
            return
        enforce_research_telemetry_retention()
    except Exception as exc:
        failure = exc
        _log_telemetry_error("research telemetry retention", exc)
    finally:
        if acquired:
            try:
                if not release_advisory_lock(
                    _RETENTION_ADVISORY_LOCK_NAME, holder_id
                ):
                    raise RuntimeError("retention advisory lock release failed")
            except Exception as exc:
                if failure is None:
                    failure = exc
                _log_telemetry_error(
                    "release research telemetry retention lock", exc
                )
        with _RETENTION_LOCK:
            current = threading.current_thread()
            if _RETENTION_THREAD is None or _RETENTION_THREAD is current:
                if failure is not None or contended:
                    retry_at = time.monotonic() + _RETENTION_RETRY_SECONDS
                    _NEXT_RETENTION_CHECK = min(
                        _NEXT_RETENTION_CHECK,
                        retry_at,
                    )
                _RETENTION_RUNNING = False
                _RETENTION_THREAD = None


def _schedule_retention_cleanup(now: float | None = None, *, deadline_monotonic=None) -> None:
    global _NEXT_RETENTION_CHECK, _RETENTION_GENERATION
    global _RETENTION_RUNNING, _RETENTION_THREAD
    observed = time.monotonic() if now is None else now
    if observed < _NEXT_RETENTION_CHECK or (deadline_monotonic is not None and observed >= deadline_monotonic):
        return
    start_error = None
    if not _RETENTION_LOCK.acquire(blocking=deadline_monotonic is None):
        return
    try:
        existing = _RETENTION_GENERATION
        if existing is not None and not _retention_generation_unresolved(existing):
            if _RETENTION_GENERATION is existing:
                _RETENTION_GENERATION = None
                if _RETENTION_THREAD is existing.get("thread"):
                    _RETENTION_THREAD = None
                _RETENTION_RUNNING = False
        if (
            _RETENTION_TERMINAL
            or observed < _NEXT_RETENTION_CHECK
            or _RETENTION_RUNNING
            or _retention_generation_unresolved(_RETENTION_GENERATION)
        ):
            return
        _RETENTION_RUNNING = True
        _NEXT_RETENTION_CHECK = observed + _RETENTION_INTERVAL_SECONDS
        candidate = None
        generation = {"thread": None, "done": threading.Event()}

        def run_retention_generation() -> None:
            try:
                _run_retention_cleanup()
            finally:
                generation["done"].set()

        try:
            candidate = threading.Thread(
                target=run_retention_generation,
                name="research-telemetry-retention",
                daemon=True,
            )
            generation["thread"] = candidate
            _RETENTION_THREAD = candidate
            _RETENTION_GENERATION = generation
            candidate.start()
        except BaseException as exc:
            start_error = exc
            definite_prelaunch = (
                candidate is None
                or (
                    isinstance(exc, Exception)
                    and thread_definitely_never_started(candidate)
                )
            )
            if definite_prelaunch:
                generation["done"].set()
                _RETENTION_RUNNING = False
                if _RETENTION_THREAD is candidate:
                    _RETENTION_THREAD = None
                if _RETENTION_GENERATION is generation:
                    _RETENTION_GENERATION = None
                _NEXT_RETENTION_CHECK = (
                    observed + _RETENTION_RETRY_SECONDS
                )
    finally:
        _RETENTION_LOCK.release()
    if start_error is not None:
        if deadline_monotonic is None:
            _log_telemetry_error("start research telemetry retention", start_error)
        if not isinstance(start_error, Exception):
            raise start_error


def _retention_generation_unresolved(generation) -> bool:
    if generation is None:
        return False
    if not generation["done"].is_set():
        return True
    thread = generation.get("thread")
    if thread is None:
        return False
    try:
        return bool(thread.is_alive())
    except BaseException:
        return True


def shutdown_expectancy_telemetry_resources(timeout: float = 0.0) -> bool:
    """Terminally prevent new retention jobs and await the active DB job."""
    global _RETENTION_GENERATION, _RETENTION_RUNNING
    global _RETENTION_TERMINAL, _RETENTION_THREAD
    if type(timeout) not in (int, float):
        return False
    try:
        budget = float(timeout)
    except (TypeError, ValueError, OverflowError):
        return False
    if not math.isfinite(budget):
        return False
    budget = min(max(0.0, budget), threading.TIMEOUT_MAX)
    deadline = time.monotonic() + budget
    # Close admission even when a concurrent scheduler currently owns the
    # lifecycle lock. Work admitted before this edge remains generation-owned.
    _RETENTION_TERMINAL = True
    lock_timeout = min(
        max(0.0, deadline - time.monotonic()),
        threading.TIMEOUT_MAX,
    )
    if not _RETENTION_LOCK.acquire(timeout=lock_timeout):
        return False
    try:
        generation = _RETENTION_GENERATION
        thread = (
            generation.get("thread")
            if generation is not None
            else _RETENTION_THREAD
        )
    finally:
        _RETENTION_LOCK.release()
    if thread is not None and thread is not threading.current_thread():
        try:
            thread.join(
                timeout=min(
                    max(0.0, deadline - time.monotonic()),
                    threading.TIMEOUT_MAX,
                )
            )
        except BaseException:
            return False
    lock_timeout = min(
        max(0.0, deadline - time.monotonic()),
        threading.TIMEOUT_MAX,
    )
    if not _RETENTION_LOCK.acquire(timeout=lock_timeout):
        return False
    try:
        if generation is not None:
            if _retention_generation_unresolved(generation):
                return False
            if _RETENTION_GENERATION is generation:
                _RETENTION_GENERATION = None
                if _RETENTION_THREAD is thread:
                    _RETENTION_THREAD = None
                _RETENTION_RUNNING = False
        return (
            not _RETENTION_RUNNING
            and (
                _RETENTION_THREAD is None
                or not _RETENTION_THREAD.is_alive()
            )
        )
    finally:
        _RETENTION_LOCK.release()


def _finite(value) -> float | None:
    if (
        value is None
        or isinstance(value, bool)
        or not isinstance(value, (int, float))
    ):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def expectancy_feature_value(value, *, missing_default: float = 0.0):
    """Default only absent evidence without erasing an invalid source type."""
    return missing_default if value is None or value == "" else value


def expectancy_feature_bps(value):
    """Scale numeric percentages while preserving invalid source evidence."""
    normalized = expectancy_feature_value(value)
    if isinstance(normalized, bool) or not isinstance(normalized, (int, float)):
        return normalized
    return normalized * 100.0


def _quality_decision(value: dict | None) -> dict | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        return None
    score = _finite(value.get("score"))
    minimum_score = _finite(value.get("minimum_score"))
    label = str(value.get("label") or "").strip().upper()
    reasons = value.get("reasons")
    would_block = value.get("would_block")
    if (
        score is None
        or not 0.0 <= score <= 100.0
        or minimum_score is None
        or not 0.0 <= minimum_score <= 100.0
        or not label
        or len(label) > 32
        or not isinstance(reasons, (list, tuple))
        or len(reasons) > 32
        or not isinstance(would_block, bool)
    ):
        return None
    normalized_reasons = []
    for reason in reasons:
        if not isinstance(reason, str):
            return None
        normalized_reason = reason.strip()
        if not normalized_reason or len(normalized_reason) > 64:
            return None
        if normalized_reason not in normalized_reasons:
            normalized_reasons.append(normalized_reason)
    return {
        "score": score,
        "minimum_score": minimum_score,
        "label": label,
        "reasons": normalized_reasons,
        "would_block": would_block,
    }


def emit_expectancy_candidate(
    *,
    bot: str,
    entry_id: str,
    symbol: str,
    mode: str,
    direction: str,
    features: dict,
    quality_decision: dict | None = None,
    log_struct=None,
    persist_candidate=None,
    venue_symbol: str | None = None,
    feature_fact_context: FeatureContext | None = None,
    feature_receipt_out: FeatureReceiptOutput | None = None,
    deadline_monotonic: float | None = None,
) -> bool:
    """Persist the exact causal feature vector later joined to a closed trade."""
    if type(feature_receipt_out) is dict:
        feature_receipt_out.clear()
    normalized_bot = str(bot).strip().upper()
    normalized_direction = str(direction).strip().upper()
    normalized_mode = str(mode).strip().upper()
    bounded = deadline_monotonic is not None
    if bounded and (
        normalized_bot != "FUTURES" or normalized_mode not in {"LIVE", "SIM"}
        or persist_candidate is not None or (normalized_mode == "LIVE" and feature_fact_context is not None)
    ):
        raise ValueError("absolute deadline requires default FUTURES candidate telemetry")
    if bounded and time.monotonic() >= deadline_monotonic:
        return False
    deadline_options = {"deadline_monotonic": deadline_monotonic} if bounded else {}
    schemas = EXPECTANCY_FEATURE_SCHEMAS.get(normalized_bot)
    if (
        not schemas
        or not str(entry_id).strip()
        or not str(symbol).strip()
        or normalized_direction not in {"LONG", "SHORT"}
    ):
        return False
    schema_version = None
    normalized_features = None
    for version in sorted(schemas, reverse=True):
        candidate = {}
        for name in schemas[version]:
            value = _finite((features or {}).get(name))
            if value is None:
                break
            candidate[name] = value
        if len(candidate) == len(schemas[version]):
            schema_version = version
            normalized_features = candidate
            break
    if schema_version is None or normalized_features is None:
        return False
    feature_score = normalized_features.get("score")
    if feature_score is not None and not 0.0 <= feature_score <= 100.0:
        return False
    normalized_decision = _quality_decision(quality_decision)
    if quality_decision is not None and normalized_decision is None:
        return False
    if (
        normalized_decision is not None
        and normalized_decision["score"] != normalized_features.get("score")
    ):
        return False
    if normalized_bot == "CROSS":
        side_sign = normalized_features.get("side_sign")
        expected_sign = 1.0 if normalized_direction == "LONG" else -1.0
        if side_sign is None or side_sign == 0.0 or side_sign * expected_sign <= 0.0:
            return False
    from core.clock import utc_now_str

    try:
        candidate_time = utc_now_str(**deadline_options)
    except TimeoutError:
        return False
    snapshot_payload = {
        **normalized_features,
        "direction": normalized_direction,
        "sequence_valid": False,
        "sequence_status": "not_applicable_strategy_features",
        "queue_position_claimed": False,
    }
    persisted = False
    default_persistence = persist_candidate is None
    persistence_error = None
    expected_feature_fact = None
    feature_wire_receipt = {}
    try:
        if default_persistence:
            from core.database import save_expectancy_candidate as persister
        else:
            persister = persist_candidate
        persistence_fields = dict(
            entry_id=str(entry_id),
            bot_name=normalized_bot,
            symbol=str(symbol),
            mode=normalized_mode,
            candidate_time=candidate_time,
            schema_version=schema_version,
            features=normalized_features,
            direction=normalized_direction,
        )
        if default_persistence:
            persistence_fields["feature_snapshot"] = snapshot_payload
            if normalized_mode == "LIVE" and normalized_bot in {"FUTURES", "CROSS"}:
                persistence_fields["observe_live_timing"] = True
            if feature_fact_context is not None:
                try:
                    import core.database as feature_store
                    if not callable(getattr(feature_store, "get_candidate_feature_receipt", None)):
                        raise ValueError("feature evidence store is not available")
                    from trading.candidate_feature_evidence import build_feature_fact
                    expected_feature_fact = build_feature_fact(
                        entry_id=str(entry_id), context=feature_fact_context,
                        candidate_time=candidate_time, feature_schema_version=schema_version,
                        features=normalized_features)
                    if (expected_feature_fact["context"]["bot_name"] != normalized_bot
                            or expected_feature_fact["context"]["mode"] != normalized_mode
                            or expected_feature_fact["context"]["symbol"] != str(symbol)
                            or expected_feature_fact["context"]["direction"] != normalized_direction):
                        raise ValueError("feature context conflicts with emitted candidate")
                except Exception:
                    expected_feature_fact = None
                if expected_feature_fact is not None:
                    persistence_fields["feature_fact_context"] = expected_feature_fact["context"]
                    persistence_fields["feature_receipt_out"] = feature_wire_receipt
        if normalized_decision is not None:
            persistence_fields["quality_decision"] = normalized_decision
        persistence_result = persister(**persistence_fields, **deadline_options)
        persisted = (
            persistence_result is True
            if default_persistence
            else bool(persistence_result)
        )
    except Exception as exc:
        persistence_error = exc
        persisted = False
    if persisted and expected_feature_fact is not None and type(feature_receipt_out) is dict:
        try:
            from trading.candidate_feature_evidence import (
                feature_fact_sha256, normalize_feature_receipt,
            )
            if set(feature_wire_receipt) != {"receipt"}:
                raise ValueError("feature receipt result is absent or ambiguous")
            feature_receipt_out["receipt"] = normalize_feature_receipt(
                feature_wire_receipt["receipt"], expected_entry_id=str(entry_id),
                expected_context=expected_feature_fact["context"],
                expected_fact_sha256=feature_fact_sha256(expected_feature_fact))
        except Exception:
            feature_receipt_out.clear()
    if bounded and time.monotonic() >= deadline_monotonic:
        return persisted
    if default_persistence and not persisted and not bounded:
        _log_telemetry_error(
            "persist expectancy candidate",
            persistence_error
            or RuntimeError("candidate persistence returned false"),
        )
    if persisted and default_persistence:
        try:
            from core.database import request_venue_capture_priority

            if (
                normalized_bot in {"FUTURES", "CROSS", "FUTREND"}
                and not (
                    normalized_decision is not None
                    and normalized_decision["would_block"]
                )
            ):
                priority_persisted = request_venue_capture_priority(
                    symbol=str(venue_symbol or symbol),
                    bot_name=normalized_bot,
                    mode=normalized_mode,
                    reason="expectancy_candidate",
                    **deadline_options,
                )
                if bounded and time.monotonic() >= deadline_monotonic:
                    return persisted
                if priority_persisted is not True and not bounded:
                    _log_telemetry_error(
                        "persist candidate venue priority",
                        RuntimeError(
                            "candidate venue priority persistence returned false"
                        ),
                    )
        except Exception as exc:
            if not bounded:
                _log_telemetry_error("persist candidate enrichment", exc)
        _schedule_retention_cleanup(**deadline_options)
    if bounded and time.monotonic() >= deadline_monotonic:
        return persisted
    try:
        if log_struct is None:
            from core.logger import log_struct as writer, try_log_struct
            if bounded:
                writer = try_log_struct
        else:
            writer = log_struct
        log_fields = dict(
            schema_version=schema_version,
            bot=normalized_bot,
            entry_id=str(entry_id),
            symbol=str(symbol),
            mode=normalized_mode,
            direction=normalized_direction,
            candidate_time=candidate_time,
            durable=persisted,
            features=normalized_features,
        )
        if normalized_decision is not None:
            log_fields["quality_decision"] = normalized_decision
        writer("expectancy_candidate", **log_fields)
    except Exception:
        pass
    return persisted
