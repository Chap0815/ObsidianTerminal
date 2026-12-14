"""
Bot-lifecycle commands wired up as plain functions that take the running
:class:`ObsidianApp` as their first argument.

These used to be ``_start_bot``, ``_stop_bot``, ``_restart_bot`` etc.
methods on the app. Pulling them out keeps ``app.py`` from becoming a
2-thousand-line god class while still letting the UI buttons call into
the same logic.

UI / dialog presentation lives in :mod:`launcher.ui.dialogs.shutdown`
this module only owns the start / stop / restart **decisions** and
the async workers they delegate to.
"""

from __future__ import annotations

import sys
import threading
import time
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import dataclass, field

from launcher.config.settings import (
    BOT_META,
    audit_event,
    effective_default_config,
    save_config_merge,
)
from launcher.core.positions import (
    direct_close_remaining_futures,
    direct_close_remaining_spot,
    get_open_futures_positions,
    get_open_spot_positions,
    mode_switch_blockers,
    read_close_position_inventory,
)
from launcher.core.runtime_status_values import (
    positive_int_or_zero,
    strict_bool_or_none,
)
from launcher.state.poller import _runtime_or_config_sim, _runtime_status_is_fresh
from launcher.ui.logging_panel import begin_log_session, log_to_card
from launcher.ui.theme import simulation_badge_style
from core.pre_start_check import (
    format_issues,
    has_errors,
    run_pre_start_checks,
)
from bot_utils.runtime_threads import thread_definitely_never_started


_RESTART_UI_HANDOFF_TIMEOUT_SECONDS = 10.0
_START_UI_HANDOFF_TIMEOUT_SECONDS = 10.0
_READINESS_MONITOR_LOCK = threading.Lock()


def _write_stderr_best_effort(message: str) -> None:
    """Emit a diagnostic when a console exists; never mask lifecycle errors."""
    stderr = sys.stderr
    if stderr is None:
        return
    try:
        stderr.write(message)
    except Exception:
        pass


def _post_ui(app, callback, *, delay_ms: int = 0) -> bool:
    post = getattr(app, "post_ui", None)
    if callable(post):
        return post(callback, delay_ms=delay_ms) is True
    app.after(delay_ms, callback)
    return True


def _post_ui_lifecycle(app, callback, *, delay_ms: int = 0) -> bool:
    post = getattr(app, "post_ui_lifecycle", None)
    if callable(post):
        return post(callback, delay_ms=delay_ms) is True
    return _post_ui(app, callback, delay_ms=delay_ms)


def _start_critical_worker(
    app,
    target,
    *,
    name: str,
    on_definite_prelaunch_failure=None,
):
    def notify_prelaunch_failure() -> None:
        if not callable(on_definite_prelaunch_failure):
            return
        try:
            on_definite_prelaunch_failure()
        except BaseException:
            pass

    registry = getattr(app, "critical_workers", None)
    start = getattr(registry, "start", None)
    if callable(start):
        try:
            return start(target, name=name, daemon=True)
        except BaseException:
            active_names = getattr(registry, "active_names", None)
            if callable(active_names):
                try:
                    if name not in active_names():
                        notify_prelaunch_failure()
                except BaseException:
                    pass
            raise
    try:
        thread = threading.Thread(target=target, name=name, daemon=True)
    except BaseException:
        notify_prelaunch_failure()
        raise
    try:
        thread.start()
    except BaseException as exc:
        if (
            isinstance(exc, Exception)
            and thread_definitely_never_started(thread)
        ):
            notify_prelaunch_failure()
        raise
    return thread


def _bounded_exception_summary(exc: BaseException, limit: int = 240) -> str:
    """Return a one-line, redacted UI diagnostic for lifecycle failures."""
    kind = type(exc).__name__
    try:
        detail = str(exc).replace("\r", " ").replace("\n", " ")
    except Exception:
        detail = ""
    try:
        from core.logger import redact

        detail = redact(detail)
    except Exception:
        # Error details can contain command lines or environment-derived
        # values. If the redactor itself is unavailable, retain only the
        # exception type rather than risking a credential in the UI.
        detail = ""
    detail = detail[:max(0, int(limit))].strip()
    return f"{kind}: {detail}" if detail else kind


def _fmt_num(value, default=0, precision=1) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        number = float(default)
    if number.is_integer():
        return str(int(number))
    return f"{number:.{precision}f}".rstrip("0").rstrip(".")


def _fmt_int(value, default=0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return int(default)


def _release_dead_process_close_locks(
    process_identity: tuple[int, str] | None,
) -> None:
    if process_identity is None:
        return
    try:
        pid, run_id = process_identity
        from core.database import release_advisory_locks_for_dead_process
        release_advisory_locks_for_dead_process(
            int(pid), str(run_id), "close:"
        )
    except Exception:
        pass


def _stop_bot_process_verified(
    bot,
    *,
    graceful_close: bool,
    close_scope=None,
) -> tuple[int, str] | None:
    """Stop one bot and return its proven-dead process incarnation."""
    prior_proc = None
    prior_pid = None
    prior_run_id = ""
    try:
        prior_proc = getattr(bot, "proc", None)
        prior_pid = getattr(prior_proc, "pid", None)
        prior_run_id = str(getattr(bot, "run_id", "") or "")
    except Exception:
        prior_pid = None
        prior_run_id = ""
    research_run = getattr(bot, "_research_serving_run", None)
    if research_run is not None:
        with bot._lifecycle_lock:
            opener = research_run.spawn.proc
            if (bot._research_serving_run is not research_run or bot.run_id != research_run.run_id
                    or (opener is not bot.proc
                        and (bot.proc is not None or research_run.spawn.product_release_attempted))):
                raise RuntimeError("Research stop owner changed before verification")
            prior_run_id = research_run.run_id
            prior_pid = research_run.runtime_pid
            if prior_pid is None:
                prior_pid = getattr(opener, "pid", None)
    stop_error: Exception | None = None
    stop_error_detail = ""
    try:
        scope = ({"close_scope": close_scope} if close_scope is not None
                 and (prior_proc is not None or research_run is not None) else {})
        stopped_pid = bot.stop(graceful_close=graceful_close, **scope)
    except Exception as exc:
        stopped_pid = None
        stop_error = exc
        stop_error_detail = _bounded_exception_summary(exc)
    try:
        still_running = bool(bot.is_running())
    except Exception as exc:
        raise RuntimeError("bot stop outcome could not be verified") from exc
    if still_running:
        detail = f": {stop_error_detail}" if stop_error is not None else ""
        raise RuntimeError(
            f"bot is still running after stop escalation{detail}"
        ) from stop_error
    if research_run is not None and (stop_error is not None or stopped_pid is None and prior_pid is not None):
        raise RuntimeError("Research stop outcome could not be verified") from stop_error
    if stop_error is not None:
        stderr = sys.stderr
        if stderr is not None:
            try:
                stderr.write(
                    "[Stop] process exited despite stop error: "
                    f"{stop_error_detail}\n"
                )
            except Exception:
                pass
    resolved_pid = stopped_pid if stopped_pid is not None else prior_pid
    if (
        isinstance(resolved_pid, bool)
        or not isinstance(resolved_pid, int)
        or not 1 <= resolved_pid <= 2_147_483_647
    ):
        return None
    if (
        prior_pid is not None
        and (
            isinstance(prior_pid, bool)
            or not isinstance(prior_pid, int)
            or prior_pid != resolved_pid
        )
    ):
        raise RuntimeError("bot stop returned a different process identity")
    normalized_run_id = prior_run_id.lower()
    if (
        len(normalized_run_id) != 32
        or not normalized_run_id.isascii()
        or any(
            char not in "0123456789abcdef"
            for char in normalized_run_id
        )
    ):
        return None
    translate_terminal_pid = getattr(type(bot), "stopped_runtime_pid", None)
    if research_run is None and translate_terminal_pid is not None:
        resolved_pid = translate_terminal_pid(bot, resolved_pid, normalized_run_id)
    return resolved_pid, normalized_run_id


def format_start_params(name: str, snapshot: dict) -> str:
    pos = _fmt_num(snapshot.get("POSITION_SIZE"), 0)
    max_open = _fmt_int(snapshot.get("MAX_OPEN_TRADES", 5), 5)

    if name == "TREND":
        return (
            f"Trend check {snapshot.get('TREND_CHECK_HOURS', '?')}h | "
            f"SMA {snapshot.get('TREND_SMA_FAST', '?')}/"
            f"{snapshot.get('TREND_SMA_SLOW', '?')} | "
            f"Cross {snapshot.get('TREND_CROSS_FAST', '?')}/"
            f"{snapshot.get('TREND_CROSS_SLOW', '?')} | "
            f"Vote {snapshot.get('TREND_VOTE_MIN', '?')}/"
            f"{snapshot.get('TREND_EXIT_VOTE', '?')} | "
            f"Pos {pos}USDT | Max {max_open} trades"
        )

    if name == "CROSS":
        return (
            f"Cross K {snapshot.get('XSEC_K', '?')}/side | "
            f"Lookback {snapshot.get('XSEC_LOOKBACK_HOURS', '?')}h | "
            f"Rebalance {snapshot.get('XSEC_REBALANCE_HOURS', '?')}h | "
            f"Universe {snapshot.get('XSEC_UNIVERSE_SIZE', '?')} | "
            f"Capital {_fmt_num(snapshot.get('BASE_CAPITAL_USDT'), 0)}USDT | "
            f"MaxGross {_fmt_num(snapshot.get('MAX_GROSS_EXPOSURE_PCT'), 0)}% | "
            f"Leverage {_fmt_num(snapshot.get('LEVERAGE'), 1)}x"
        )

    if name == "FUTREND":
        return (
            f"TF {snapshot.get('TREND_TIMEFRAME', '?')} | "
            f"SMA {snapshot.get('TREND_SMA_FAST', '?')}/"
            f"{snapshot.get('TREND_SMA_SLOW', '?')} | "
            f"Cross {snapshot.get('TREND_CROSS_FAST', '?')}/"
            f"{snapshot.get('TREND_CROSS_SLOW', '?')} | "
            f"Vote {snapshot.get('TREND_VOTE_MIN', '?')}/"
            f"{snapshot.get('TREND_EXIT_VOTE', '?')} | "
            f"TP+{_fmt_num(snapshot.get('ACTIVATION_PROFIT'), 0)}% | "
            f"Trail {_fmt_num(snapshot.get('TRAILING_DISTANCE'), 0)}% | "
            f"Stop {_fmt_num(snapshot.get('INITIAL_STOP_LOSS'), 0)}% | "
            f"Pos {pos}USDT | Max {max_open} trades | "
            f"Leverage {_fmt_num(snapshot.get('LEVERAGE'), 1)}x | "
            f"LiqBuffer {_fmt_num(snapshot.get('LIQ_SAFETY_PCT'), 0)}%"
        )

    param_line = (
        f"Pump>={_fmt_num(snapshot.get('MIN_PUMP'), 0)}% | "
        f"TP+{_fmt_num(snapshot.get('ACTIVATION_PROFIT'), 0)}% | "
        f"Trail {_fmt_num(snapshot.get('TRAILING_DISTANCE'), 0)}% | "
        f"Stop {_fmt_num(snapshot.get('INITIAL_STOP_LOSS'), 0)}% | "
        f"Pos {pos}USDT | Max {max_open} trades"
    )
    if BOT_META[name]["is_futures"]:
        param_line += (
            f" | Leverage {_fmt_num(snapshot.get('LEVERAGE'), 3)}x"
            f" | LiqBuffer {_fmt_num(snapshot.get('LIQ_SAFETY_PCT'), 15)}%"
        )
    return param_line


def _wait_for_bot_ready(
    name: str,
    bot,
    timeout_sec: float = 180.0,
    *,
    expected_run_id: str | None = None,
    expected_pid: int | None = None,
) -> tuple[bool, str]:
    import time as _time
    try:
        from core.runtime_status import read_runtime_status
    except Exception as e:
        return False, f"readiness unavailable: {e}"

    log_dir = BOT_META[name]["log_dir"]
    from research_serving import current_binding
    research_serving = current_binding() is not None
    if research_serving:
        log_dir = bot.runtime_log_dir(log_dir)
        identity = bot.current_running_identity()
        if type(identity) is not tuple or len(identity) != 2:
            return False, "Research runtime peer unavailable"
        if expected_pid is not None and expected_pid != identity[0]:
            return False, "superseded by newer runtime peer"
        expected_pid = identity[0]
    run_id = expected_run_id
    if run_id is None:
        run_id = getattr(bot, "run_id", None) or ""
    start_config = getattr(bot, "start_config", None)
    mode_required = (
        isinstance(start_config, dict) and "SIMULATION" in start_config
    )
    expected_simulation = (
        strict_bool_or_none(start_config.get("SIMULATION"))
        if mode_required else None
    )
    started_proc = getattr(bot, "proc", None)
    owns_windows_runtime = getattr(type(bot), "owns_windows_runtime", None)
    identity_required = expected_pid is not None
    if expected_pid is None:
        expected_pid = positive_int_or_zero(getattr(started_proc, "pid", 0))
        identity_required = expected_pid > 0
    else:
        expected_pid = positive_int_or_zero(expected_pid)
    deadline = _time.monotonic() + timeout_sec
    last = {}
    while _time.monotonic() < deadline:
        if current_binding() is not None and bot.current_running_identity() != (expected_pid, run_id):
            return False, "Research runtime peer exited or changed"
        if not bot.is_running():
            return False, "process exited before readiness"
        if str(getattr(bot, "run_id", None) or "") != str(run_id):
            return False, "superseded by newer run"
        last = read_runtime_status(log_dir)
        threads = last.get("threads") if isinstance(last.get("threads"), dict) else {}
        runtime_pid = positive_int_or_zero(last.get("pid"))
        runtime_run_id = last.get("run_id")
        runtime_simulation = strict_bool_or_none(last.get("simulation"))
        mode_matches = not mode_required or (
            expected_simulation is not None
            and runtime_simulation is expected_simulation
        )
        heartbeat_fresh = (
            _runtime_status_is_fresh(last) if identity_required else True
        )
        current_status = (
            isinstance(runtime_run_id, str)
            and runtime_run_id == run_id
            and runtime_pid > 0
            and mode_matches
            and heartbeat_fresh
        )
        if current_status and identity_required:
            current_status = bool(run_id and expected_pid and (
                runtime_pid == expected_pid
                or (
                    not research_serving
                    and mode_required
                    and last.get("bot") == name
                    and getattr(started_proc, "pid", None) == expected_pid
                    and owns_windows_runtime is not None
                    and owns_windows_runtime(bot, started_proc, run_id, runtime_pid)
                )
            ))
        core_threads_running = all(
            threads.get(k) is True for k in ("monitor", "scan", "reconcile")
        )
        if current_status and core_threads_running and last.get("status") == "ready":
            return True, str(last.get("build_id") or "unknown")
        if (
            current_status and core_threads_running and identity_required
            and name == "CROSS" and last.get("bot") == name
            and expected_simulation is True and last.get("status") == "degraded"
        ):
            health = last.get("strategy_health")
            if (
                isinstance(health, dict)
                and health.get("component") == "cross_scan"
                and health.get("ok") is False
                and health.get("risk_history_ready") is False
                and health.get("risk_history_state") == "migration_required"
                and health.get("rebalance_state_load_error") == "RecoveryConflict"
                and health.get("rebalance_deferred_reason") == "pending_operation_RecoveryConflict"
            ):
                return False, (
                    "CROSS SIM risk history requires operator review. "
                    "See Getting Started > Prepare a new CROSS simulation."
                )
        _time.sleep(0.25)
    status = last.get("status") or "missing"
    seen_run = last.get("run_id") or ""
    return False, f"timeout waiting for ready (status={status}, run_id={seen_run})"


def _start_readiness_monitor(app, name: str, bot, card) -> None:
    expected_run_id = str(getattr(bot, "run_id", None) or "")
    expected_proc = getattr(bot, "proc", None)
    expected_pid = positive_int_or_zero(getattr(expected_proc, "pid", 0))
    from research_serving import current_binding
    research_serving = current_binding() is not None
    if research_serving:
        identity = bot.current_running_identity()
        if type(identity) is not tuple or len(identity) != 2 or identity[1] != expected_run_id:
            raise RuntimeError('Research readiness requires the actual private runtime peer')
        expected_pid = identity[0]
    state = {
        "run_id": expected_run_id,
        "pid": expected_pid,
        "thread": None,
        "entered": threading.Event(),
        "done": threading.Event(),
        "fatal": None,
    }

    def commit(detail: str, severity: str, message: str) -> None:
        with _READINESS_MONITOR_LOCK:
            if getattr(bot, "_readiness_monitor_state", None) is not state:
                return
            current_run_id = str(getattr(bot, "run_id", None) or "")
            current_proc = getattr(bot, "proc", None)
            current_pid = positive_int_or_zero(getattr(current_proc, "pid", 0))
            if research_serving:
                identity = bot.current_running_identity()
                current_pid = identity[0] if type(identity) is tuple and len(identity) == 2 else 0
            if current_run_id != expected_run_id or (
                expected_pid and current_pid != expected_pid
            ):
                bot._readiness_monitor_state = None
                return
            bot._readiness_monitor_state = None
            log_to_card(card, severity, message.format(detail=detail))

    def ready_worker() -> None:
        posted = False
        state["entered"].set()
        try:
            ready, detail = _wait_for_bot_ready(
                name,
                bot,
                expected_run_id=expected_run_id,
                expected_pid=expected_pid,
            )
            if detail == "superseded by newer run":
                return
            if ready:
                severity = "system"
                message = "Started - ready ({detail})"
            elif bot.is_running():
                severity = "warn"
                message = "Started but not ready: {detail}"
            else:
                severity = "error"
                message = "Start failed: {detail}"
            posted = _post_ui(
                app,
                lambda d=detail, s=severity, m=message: commit(d, s, m),
            )
        except BaseException as exc:
            state["fatal"] = exc
            if isinstance(exc, Exception):
                detail = _bounded_exception_summary(exc)
                try:
                    posted = _post_ui(
                        app,
                        lambda d=detail: commit(
                            d,
                            "warn",
                            "Started; readiness monitor failed: {detail}",
                        ),
                    )
                except Exception:
                    posted = False
        finally:
            state["done"].set()
            if not posted:
                with _READINESS_MONITOR_LOCK:
                    if getattr(bot, "_readiness_monitor_state", None) is state:
                        bot._readiness_monitor_state = None

    try:
        worker = threading.Thread(
            target=ready_worker,
            name=f"ready-{name}",
            daemon=True,
        )
    except BaseException as exc:
        if not isinstance(exc, Exception):
            raise
        log_to_card(
            card,
            "warn",
            "Started; readiness monitor unavailable: "
            f"{_bounded_exception_summary(exc)}",
        )
        return
    state["thread"] = worker
    with _READINESS_MONITOR_LOCK:
        bot._readiness_monitor_state = state
    try:
        worker.start()
    except BaseException as exc:
        safe_prelaunch = False
        if (
            isinstance(exc, Exception)
            and thread_definitely_never_started(worker)
        ):
            with _READINESS_MONITOR_LOCK:
                safe_prelaunch = (
                    getattr(bot, "_readiness_monitor_state", None) is state
                )
                if safe_prelaunch:
                    state["done"].set()
                    bot._readiness_monitor_state = None
        if not isinstance(exc, Exception):
            raise
        if safe_prelaunch:
            log_to_card(
                card,
                "warn",
                "Started; readiness monitor unavailable: "
                f"{_bounded_exception_summary(exc)}",
            )


def _has_unsaved_params(app, name: str) -> bool:
    dirty_by_bot = getattr(app, "_dirty_param_keys", {})
    if isinstance(dirty_by_bot, dict) and dirty_by_bot.get(name):
        return True
    try:
        card = app.cards.get(name) or {}
        lbl = card.get("unsaved_lbl")
        return bool(str(lbl.cget("text") or "").strip())
    except Exception:
        return False


def dirty_parameter_updates(app, name: str, keys) -> dict:
    rows = getattr(app, "param_rows", {}).get(name, {})
    drafts = getattr(app, "_param_drafts", {}).get(name, {})
    missing = sorted(key for key in keys if key not in rows and key not in drafts)
    if missing:
        raise ValueError("dirty parameter rows unavailable: " + ", ".join(missing))
    return {key: rows[key].value if key in rows else drafts[key] for key in keys}


def parameter_write_pending(app, name: str | None = None) -> bool:
    numeric = getattr(app, "_parameter_writes", ())
    hours = getattr(app, "bad_hours_rows", {})
    if name is None:
        return bool(numeric) or any(getattr(row, "write_pending", False) is True
                                    for row in hours.values())
    return name in numeric or getattr(hours.get(name), "write_pending", False) is True


def _save_current_config(app, name: str) -> None:
    if parameter_write_pending(app, name):
        raise ValueError("Parameter save is still in progress")
    if not _has_unsaved_params(app, name):
        # Persist missing DEFAULT_CONFIG keys before starting. load_config()
        # fills them only in memory; without a write, a bot with older own
        # hardcoded defaults can still start with stale values.
        defaults = effective_default_config().get(name, {})
        section = app.config.get(name) if isinstance(app.config, dict) else {}
        section = section if isinstance(section, dict) else {}
        missing = [
            key for key in defaults
            if key not in section
        ] if isinstance(defaults, dict) else []
        if missing:
            app.config = save_config_merge({name: {}})
        return
    dirty = getattr(app, "_dirty_param_keys", {}).get(name) or set()
    if dirty:
        app.config = save_config_merge({name: dirty_parameter_updates(app, name, dirty)})
    else:
        raise ValueError("unsaved parameter label has no tracked dirty keys")


#  Start 

@dataclass
class _StartPrecheck:
    cancelled: threading.Event = field(default_factory=threading.Event)
    finished: threading.Event = field(default_factory=threading.Event)


def start_precheck_pending(app, name: str) -> bool:
    request = getattr(app, "_start_prechecks", {}).get(name)
    return request is not None and not request.finished.is_set()


def parameter_lifecycle_blocker(app, name: str) -> str | None:
    if name in getattr(app, "_restart_in_progress", ()):
        return "Bot restart is in progress"
    if start_precheck_pending(app, name):
        return "Bot start check is in progress"
    return None


def start_bot(app, name: str, *, background: bool = False, owned_restart: bool = False) -> None:
    """Start ``name``'s subprocess if it isn't already running."""
    card = app.cards[name]
    bot = app.bots[name]
    if bot.is_running():
        log_to_card(card, "system", f"{name} already running")
        return
    if start_precheck_pending(app, name):
        log_to_card(card, "system", "Pre-start check already in progress")
        return
    if not owned_restart and name in getattr(app, "_restart_in_progress", ()):
        log_to_card(card, "system", "Restart already in progress")
        return
    if background and (getattr(app, "_ui_dispatch_closed", False)
                       or getattr(app, "_inflight_update_process", None) is not None):
        log_to_card(card, "warn", "Start unavailable while the launcher is closing or updating")
        return
    try:
        _save_current_config(app, name)
    except Exception as e:
        log_to_card(card, "error", f"Config save failed - start aborted: {e}")
        return
    app._mark_dirty(name, False)
    snapshot = deepcopy(app.config.get(name, {}))

    if background:
        _start_precheck_worker(app, name, bot, card, snapshot)
    else:
        issues, failure = _read_start_issues(name, app=app)
        _finish_validated_start(app, name, bot, card, snapshot, issues, failure)


def _read_start_issues(name, *, app, cancelled=None, **options):
    # A real launcher start is the safe ownership boundary for retiring a
    # crashed predecessor's stale heartbeat. Standalone diagnostics remain
    # read-only because run_pre_start_checks() still defaults cleanup=False.
    try:
        retry_database = getattr(app, "_retry_database_init", None)
        if retry_database is not None:
            retry_database(cancelled)
        return run_pre_start_checks(name, cleanup=True, **options), None
    except Exception as exc:
        return None, _bounded_exception_summary(exc)


def _start_precheck_worker(app, name, bot, card, snapshot) -> None:
    from bot_utils.sim_flag import _to_bool as parse_runtime_simulation

    requests = getattr(app, "_start_prechecks", None)
    if requests is None:
        requests = app._start_prechecks = {}
    request = requests[name] = _StartPrecheck()
    run_id = getattr(bot, "run_id", None)
    proc = getattr(bot, "proc", None)
    expected_mode = parse_runtime_simulation(snapshot.get("SIMULATION"))
    handled = threading.Event()
    handoff_lock = threading.Lock()

    def check() -> None:
        try:
            issues, failure = _read_start_issues(
                name, app=app, cancelled=request.cancelled,
                expected_simulation=expected_mode,
            )

            def complete() -> None:
                with handoff_lock:
                    try:
                        if (requests.get(name) is not request or request.cancelled.is_set()
                                or request.finished.is_set()):
                            return
                        if (getattr(app, "_ui_dispatch_closed", False)
                                or getattr(app, "_inflight_update_process", None) is not None
                                or app.bots.get(name) is not bot or app.cards.get(name) is not card
                                or getattr(bot, "run_id", None) != run_id
                                or getattr(bot, "proc", None) is not proc or bot.is_running()
                                or parameter_write_pending(app, name)
                                or app.config.get(name, {}) != snapshot or _has_unsaved_params(app, name)):
                            log_to_card(card, "warn", "Start cancelled because its launcher context changed")
                            return
                        _finish_validated_start(app, name, bot, card, snapshot, issues, failure)
                    finally:
                        handled.set()

            accepted = _post_ui_lifecycle(app, complete)
            if not accepted or not handled.wait(_START_UI_HANDOFF_TIMEOUT_SECONDS):
                with handoff_lock:
                    if not handled.is_set():
                        request.cancelled.set()
                        _write_stderr_best_effort(f"[{name}] Pre-start UI handoff did not complete\n")
        finally:
            request.finished.set()

    log_to_card(card, "system", "Checking start prerequisites")
    try:
        _start_critical_worker(app, check, name=f"pre-start-{name}",
                               on_definite_prelaunch_failure=request.finished.set)
    except Exception as exc:
        request.cancelled.set()
        log_to_card(card, "error", f"Pre-start worker launch failed: {_bounded_exception_summary(exc)}")


def _finish_validated_start(app, name, bot, card, snapshot, issues, failure) -> None:
    if failure is not None:
        log_to_card(
            card,
            "error",
            f"Pre-start check failed - start aborted: {failure}",
        )
        return
    if issues:
        for line in format_issues(issues):
            severity = "error" if line.startswith("ERROR ") else "warn"
            log_to_card(card, severity, f"Pre-start: {line}")
        if has_errors(issues):
            log_to_card(card, "error", "Start aborted by pre-start check")
            offer = getattr(app, "_offer_cross_live_first_run", None)
            if (name == "CROSS" and callable(offer)
                    and [i.code for i in issues if i.severity == "error"] == ["cross_live_first_run"]):
                request = getattr(app, "_start_prechecks", {}).get(name)
                registry = getattr(app, "critical_workers", None)
                deadline = time.monotonic() + 2.0

                def offer_when_idle():
                    if (getattr(app, "_ui_dispatch_closed", False)
                            or getattr(app, "_start_prechecks", {}).get(name) is not request):
                        return
                    if (start_precheck_pending(app, name)
                            or (registry is not None and f"pre-start-{name}" in registry.active_names())):
                        if time.monotonic() < deadline:
                            app.after(25, offer_when_idle)
                        else:
                            log_to_card(card, "warn", "Startprüfung läuft noch. Klicke erneut auf Start.")
                        return
                    offer(bot, card, snapshot)

                app.after_idle(offer_when_idle)
            return

    # Close the previous run's display-only aggregation, reset warning/state
    # fingerprints and retain an explicit visual boundary before new stdout.
    # This never touches durable logs.
    try:
        begin_log_session(card, name, emit=log_to_card)
    except Exception:
        # A cosmetic display helper must never prevent a validated bot start.
        pass
    log_to_card(card, "system", "Loading: " + format_start_params(name, snapshot))
    try:
        bot.start(current_config_snapshot=snapshot)
    except Exception as exc:
        # A Windows CreateProcess/guard/thread-start failure belongs to this
        # button action. Do not let it escape through Tk's callback dispatcher
        # and leave the operator with only a console traceback.
        log_to_card(
            card,
            "error",
            f"Start failed: {_bounded_exception_summary(exc)}",
        )
        return

    _start_readiness_monitor(app, name, bot, card)


#  Stop 

def _position_modes_for_stop(name: str) -> list[bool]:
    try:
        primary = bool(_runtime_or_config_sim(name))
    except Exception:
        primary = True
    return [primary, not primary]


def open_positions_for_stop(name: str) -> list:
    """Read both SIM/LIVE state buckets for Stop/Quit fail-closed checks.

    Runtime mode is probed first, but stale config must never make an open LIVE
    position invisible and route Stop into the instant hard-terminate path.
    """
    out: list = []
    seen: set[tuple] = set()
    read_errors: list[Exception] = []
    for is_sim in _position_modes_for_stop(name):
        try:
            if BOT_META[name].get("is_futures"):
                rows = get_open_futures_positions(
                    name, mode_is_sim=is_sim, strict=True)
            else:
                rows = get_open_spot_positions(
                    name, mode_is_sim=is_sim, strict=True)
        except Exception as exc:
            read_errors.append(exc)
            rows = []
        if not isinstance(rows, list):
            read_errors.append(TypeError("position reader returned a non-list"))
            continue
        for row in rows:
            if not isinstance(row, dict):
                read_errors.append(TypeError("position reader returned a non-object row"))
                continue
            symbol = str(row.get("symbol") or row.get("base") or "")
            key = (symbol, bool(is_sim))
            if key in seen:
                continue
            seen.add(key)
            item = dict(row)
            item.setdefault("mode", "SIM" if is_sim else "LIVE")
            out.append(item)
    if read_errors:
        raise RuntimeError(
            f"{name}: position state read failed; stop/quit cannot prove flat"
        ) from read_errors[0]
    return out


def close_modes_for_stop(name: str) -> list[bool]:
    """Return SIM/LIVE buckets that currently contain positions for ``name``.

    Falls back to the runtime/config mode only when no state rows are visible.
    This keeps the direct close fallback aligned with the fail-closed position
    search and avoids stale config hiding a LIVE book.
    """
    modes: list[bool] = []
    rows = open_positions_for_stop(name)
    for row in rows or []:
        mode = str(row.get("mode") or "").upper()
        if mode == "LIVE":
            val = False
        elif mode == "SIM":
            val = True
        else:
            continue
        if val not in modes:
            modes.append(val)
    if modes:
        return modes
    return _position_modes_for_stop(name)[:1]


def _validated_close_modes_for_action(name: str) -> list[bool]:
    modes = close_modes_for_stop(name)
    if (
        not isinstance(modes, list)
        or not modes
        or any(type(mode) is not bool for mode in modes)
        or len(set(modes)) != len(modes)
    ):
        raise RuntimeError(
            f"{name}: position mode verification returned an invalid result"
        )
    return modes


def _validated_close_failures(result) -> list[str]:
    if (
        not isinstance(result, dict)
        or not isinstance(result.get("failed"), list)
    ):
        raise RuntimeError("fallback close returned an invalid result")
    failed = result["failed"]
    if any(
        not isinstance(symbol, str) or not symbol.strip()
        for symbol in failed
    ):
        raise RuntimeError("fallback close returned an invalid failure entry")
    return [symbol.strip() for symbol in failed]


@dataclass(frozen=True)
class CloseStopPreview:
    bot_name: str
    process: object
    run_id: str | None
    live_runtime: bool
    live_positions: frozenset[tuple[str, tuple]]
    sim_positions: frozenset[tuple[str, tuple]]

    def positions(self, mode_is_sim: bool) -> frozenset[tuple[str, tuple]]:
        return self.sim_positions if mode_is_sim else self.live_positions

    def native_scope(self) -> dict[str, frozenset[str]]:
        from bot_utils.shutdown_control import close_generation_token

        return {
            mode: frozenset(close_generation_token(symbol, generation) for symbol, generation in positions)
            for mode, positions in (("SIM", self.sim_positions), ("LIVE", self.live_positions))
        }


def read_close_stop_preview(app, name: str) -> CloseStopPreview:
    from launcher.ui.dialogs.shutdown import _quick_close_is_live

    bot = app.bots[name]
    process = getattr(bot, "proc", None)
    is_futures = bool(BOT_META[name].get("is_futures"))
    return CloseStopPreview(
        name, process, getattr(bot, "run_id", None),
        _quick_close_is_live(app, name, allow_config=process is None),
        read_close_position_inventory(name, False, is_futures=is_futures),
        read_close_position_inventory(name, True, is_futures=is_futures),
    )


def _require_owned_close_target(app, name: str | None = None, *,
                                managed_sim=frozenset(), stopped_sim=frozenset()) -> frozenset[int]:
    """Return unresolved PIDs only for a bounded native SIM operation."""
    unresolved = frozenset()
    try:
        active = app._externally_active_bots()
    except RuntimeError as exc:
        from launcher.ui.app import _IncompleteBotProcessScan

        if not isinstance(exc, _IncompleteBotProcessScan) or not exc.bracketed_pids:
            raise
        if managed_sim:
            if not managed_sim <= exc.confirmed_bots:
                raise
        elif stopped_sim != exc.bracketed_pids:
            raise
        unresolved = exc.bracketed_pids
        active = exc.external
    if not isinstance(active, dict) or (active if name is None else name in active):
        raise RuntimeError("Launcher cannot verify exclusive process ownership")
    return unresolved


def _managed_sim_runs(app, previews, running) -> dict[str, tuple[int, str]]:
    """Require every affected position to belong to a confirmed SIM run."""
    runs = {}
    for name, preview in previews.items():
        if preview.live_positions or preview.bot_name != name:
            return {}
        if name not in running:
            if preview.process is not None or preview.sim_positions:
                return {}
            continue
        bot = app.bots[name]
        reader = getattr(bot, "current_running_identity", None)
        identity = reader() if callable(reader) else None
        if (preview.live_runtime or preview.process is None or bot.proc is not preview.process
                or not preview.run_id or bot.run_id != preview.run_id
                or not isinstance(identity, tuple) or len(identity) != 2
                or type(identity[0]) is not int or identity[0] <= 0 or identity[1] != preview.run_id
                or app._runtime_sim_for_running_bot(name) is not True):
            return {}
        runs[name] = identity
    return runs


def _check_managed_sim_claims(name, positions) -> None:
    from bot_utils.shutdown_control import close_position_generation_key
    from core.database import _base_symbol, _strict_claim_extra_object, get_open_positions_db

    if get_open_positions_db(name):
        raise RuntimeError(f"{name}: LIVE claim outside confirmed SIM scope")
    for claim in get_open_positions_db(f"{name} (SIM)"):
        extra = _strict_claim_extra_object(claim.get("extra_json"))
        if extra is None:
            raise RuntimeError(f"{name}: invalid SIM claim metadata")
        opening = dict(claim, entry_id=extra.get("entry_id"),
                       original_amount=extra.get("original_amount"))
        key = (_base_symbol(claim["symbol"]), close_position_generation_key(opening))
        if key not in positions:
            raise RuntimeError(f"{name}: claim outside confirmed SIM scope")


def _validate_close_stop_previews(app, previews, running, *, target=None) -> frozenset[int]:
    """Check the whole confirmed action before sending its first shutdown request."""
    runs = _managed_sim_runs(app, previews, running)
    unresolved = _require_owned_close_target(app, target, managed_sim=frozenset(runs))
    for name, preview in previews.items():
        current = read_close_stop_preview(app, name)
        if (preview.bot_name != name or current.process is not preview.process
                or current.run_id != preview.run_id
                or current.live_runtime and not preview.live_runtime
                or not current.live_positions <= preview.live_positions
                or not current.sim_positions <= preview.sim_positions):
            raise RuntimeError(f"{name}: close scope changed; confirm again")
        if unresolved:
            _check_managed_sim_claims(name, current.sim_positions)
    if unresolved and runs != _managed_sim_runs(app, previews, running):
        raise RuntimeError("Managed SIM run changed during process verification")
    return unresolved


def _approved_fallback_modes(app, previews, unresolved, *, target=None) -> dict[str, list[bool]]:
    """A partial scan can confirm an empty result, never authorize fallback."""
    partial = _require_owned_close_target(app, target, stopped_sim=unresolved)
    modes = {}
    for name, preview in previews.items():
        current = read_close_stop_preview(app, name)
        if (not current.live_positions <= preview.live_positions
                or not current.sim_positions <= preview.sim_positions):
            raise RuntimeError(f"{name}: position inventory changed after close confirmation")
        modes[name] = [mode for mode in (True, False) if current.positions(mode)]
        if partial:
            from core.database import get_open_positions_db

            if (modes[name] or current.process is not None or app.bots[name].is_running()
                    or get_open_positions_db(name) or get_open_positions_db(f"{name} (SIM)")):
                raise RuntimeError(f"{name}: cannot verify empty inventory after SIM shutdown")
    return modes


@dataclass(frozen=True)
class StopTarget:
    """The exact launcher slot shown when the user initiated a stop."""
    bot: object
    process: object
    run_id: str | None

    @classmethod
    def capture(cls, app, name):
        bot = getattr(app, "bots", {}).get(name)
        return cls(bot, getattr(bot, "proc", None), getattr(bot, "run_id", None))

    def current(self, app, name) -> bool:
        bot = app.bots[name]
        return (bot is self.bot and getattr(bot, "proc", None) is self.process
                and getattr(bot, "run_id", None) == self.run_id and bot.is_running())


def stop_bot(app, name: str) -> None:
    """Stop ``name``'s subprocess.

    Without positions, request a preserving stop immediately. Otherwise
    let the operator choose between preserving and closing positions.

    The instant-stop path runs off the UI thread (no grab_set busy-modal)
    so the other bot cards stay responsive.
    """
    from launcher.ui.dialogs.shutdown import (
        show_state_read_error_dialog,
        show_futures_stop_dialog,
        show_spot_stop_dialog,
    )
    card = app.cards[name]
    bot = app.bots[name]
    request = getattr(app, "_start_prechecks", {}).get(name)
    if request is not None and not request.finished.is_set():
        request.cancelled.set()
        log_to_card(card, "system", "Pending start cancelled")
        if not bot.is_running():
            return
    if not bot.is_running():
        log_to_card(card, "system", f"{name} not running")
        return

    target = StopTarget.capture(app, name)
    #  Check for open positions 
    # CROSS is a futures-type bot (is_futures=True)  it stores positions in
    # futures_state, NOT spot trades.json. Branch on is_futures (not == FUTURES)
    # so the CROSS stop/close goes through the FUTURES path that books realized
    # PnL and clears futures_state, rather than trying to spot-sell perps.
    if BOT_META[name].get("is_futures"):
        try:
            open_positions = open_positions_for_stop(name)
        except Exception as exc:
            log_to_card(card, "error", f"Stop aborted: {exc}")
            show_state_read_error_dialog(app, f"Stop {name}", str(exc))
            return
        if open_positions:
            # Has positions  confirm dialog blocks until user decides
            show_futures_stop_dialog(app, name, open_positions, target=target)
            return
    else:
        try:
            open_spot = open_positions_for_stop(name)
        except Exception as exc:
            log_to_card(card, "error", f"Stop aborted: {exc}")
            show_state_read_error_dialog(app, f"Stop {name}", str(exc))
            return
        if open_spot:
            show_spot_stop_dialog(app, name, open_spot, target=target)
            return

    #  No open positions  instant stop 
    # Run the verified shutdown off the UI thread.
    log_to_card(card, "system", "Stopping bot")

    def _instant_stop_worker():
        try:
            with bot.exclusive_stop_operation():
                if not target.current(app, name):
                    raise RuntimeError("Bot changed before stop. Confirm again.")
                stopped_pid = _stop_bot_process_verified(
                    bot,
                    graceful_close=False,
                )
                _release_dead_process_close_locks(stopped_pid)
            _post_ui(app, lambda: log_to_card(card, "system", "Stopped"))
        except Exception as e:
            detail = _bounded_exception_summary(e)
            _post_ui(app, lambda err=detail: log_to_card(
                card, "warn", f"Stop failed: {err}"))

    try:
        _start_critical_worker(
            app,
            _instant_stop_worker,
            name=f"stop-{name}",
        )
    except Exception as exc:
        log_to_card(
            card,
            "error",
            "Stop worker launch failed: "
            f"{_bounded_exception_summary(exc)}",
        )


#  Restart 

def restart_bot(app, name: str) -> None:
    """Restart with the current parameters.

      Restart always reloads the current config (save before restart).
      Restart NEVER asks about open positions  it's just a process
        cycle, the bot itself picks the positions back up from state.
      Stop quickly via terminate() (no graceful close  positions stay
        in trades.json and are reconciled on startup).

    Sequence:
      1. save_config()  persist the new params to bot_config.json
      2. terminate the old  fast, ~1s on Windows via TerminateProcess
      3. wait for poll==None (typically <500ms)
      4. start_bot()  reads fresh config and restarts
    """
    card = app.cards[name]
    bot = app.bots[name]
    in_flight = getattr(app, "_restart_in_progress", set())
    if name in in_flight:
        log_to_card(card, "warn", f"{name} restart already in progress")
        return
    if start_precheck_pending(app, name):
        log_to_card(card, "warn", "Pre-start check already in progress")
        return
    app._restart_in_progress = in_flight

    def start_after_stop():
        button_handler = getattr(app, "_start_bot", None)
        if callable(button_handler):
            button_handler(name, owned_restart=True)
        else:
            start_bot(app, name)

    pending_close = getattr(bot, "close_shutdown_pending", None)
    try:
        close_is_pending = callable(pending_close) and pending_close()
    except Exception as exc:
        log_to_card(
            card,
            "error",
            f"Restart aborted: shutdown state unavailable: {exc}",
        )
        return
    if close_is_pending:
        log_to_card(
            card,
            "warn",
            "Restart blocked: close-position shutdown is still pending",
        )
        return

    # Persist current params first  the new subprocess will read them
    try:
        _save_current_config(app, name)
    except Exception as e:
        log_to_card(card, "error", f"Config save failed - restart aborted: {e}")
        return
    app._mark_dirty(name, False)

    # If the bot isn't running, "restart" degenerates to "start"
    if not bot.is_running():
        start_after_stop()
        return

    audit_event("restart_apply", bot=name,
                restart_required=config_changed_since_start(app, name))
    log_to_card(card, "system", "Restarting (config reloaded)")
    in_flight.add(name)

    def _restart_worker():
        try:
            # Step 1: terminate the running process (fast path, no emergency
            # close). The state file already has open positions, the next
            # start_bot will reconcile them.
            try:
                with bot.exclusive_stop_operation():
                    stopped_pid = _stop_bot_process_verified(
                        bot,
                        graceful_close=False,
                    )
                    _release_dead_process_close_locks(stopped_pid)
            except Exception as e:
                _post_ui(app, lambda err=e: log_to_card(
                    card, "warn", f"Restart aborted: {err}"))
                return

            # Step 2: start with the new config (on the UI thread, since
            # start_bot touches widgets). Keep the critical worker and the
            # per-bot restart claim alive until that handoff has actually run.
            # Otherwise a clean launcher close between queueing and dispatch
            # can strand the already-stopped bot with no remaining owner.
            handoff_complete = threading.Event()
            handoff_lock = threading.Lock()
            handoff_state = {"cancelled": False, "started": False}

            def _start_on_ui() -> None:
                with handoff_lock:
                    if handoff_state["cancelled"]:
                        return
                    handoff_state["started"] = True
                try:
                    start_after_stop()
                finally:
                    handoff_complete.set()

            accepted = _post_ui_lifecycle(app, _start_on_ui)
            if accepted:
                try:
                    handoff_timeout = max(
                        0.01,
                        float(_RESTART_UI_HANDOFF_TIMEOUT_SECONDS),
                    )
                except (TypeError, ValueError, OverflowError):
                    handoff_timeout = 10.0
                if not handoff_complete.wait(timeout=handoff_timeout):
                    cancelled_before_start = False
                    with handoff_lock:
                        if not handoff_state["started"]:
                            handoff_state["cancelled"] = True
                            cancelled_before_start = True
                    if cancelled_before_start:
                        message = (
                            "Restart aborted: UI start handoff timed out; "
                            "bot remains stopped"
                        )
                        stderr = sys.stderr
                        if stderr is not None:
                            try:
                                stderr.write(f"[Restart] {name}: {message}\n")
                            except Exception:
                                pass
                        _post_ui(
                            app,
                            lambda msg=message: log_to_card(card, "error", msg),
                        )
                    else:
                        # The UI callback acquired ownership immediately before
                        # the deadline. Retain the claim until start_bot() has
                        # actually returned; cancelling mid-start could permit
                        # a concurrent stop/restart against a partial launch.
                        handoff_complete.wait()
            else:
                stderr = sys.stderr
                if stderr is not None:
                    try:
                        stderr.write(
                            f"[Restart] {name}: UI start handoff rejected; "
                            "bot remains stopped\n"
                        )
                    except Exception:
                        pass
        finally:
            in_flight.discard(name)

    try:
        _start_critical_worker(
            app,
            _restart_worker,
            name=f"restart-{name}",
            on_definite_prelaunch_failure=lambda: in_flight.discard(name),
        )
    except Exception as exc:
        log_to_card(
            card,
            "error",
            "Restart worker launch reported failure: "
            f"{_bounded_exception_summary(exc)}",
        )


#  Simulation toggle helper 

def apply_simulation(app, bot_name: str, sim: bool, card: dict) -> None:
    """Persist the SIM/LIVE flag and re-style the pill button accordingly."""

    blocker = parameter_lifecycle_blocker(app, bot_name)
    if blocker or parameter_write_pending(app, bot_name):
        log_to_card(card, "warn", blocker or "Parameter save is still in progress")
        return
    bot = app.bots.get(bot_name)
    try:
        running = bot is not None and bot.is_running()
    except Exception as exc:
        log_to_card(
            card,
            "error",
            "SIM/LIVE switch blocked: runtime state unavailable "
            f"({_bounded_exception_summary(exc)})",
        )
        return
    if running:
        start_cfg = getattr(bot, "start_config", None)
        actual_sim = (
            start_cfg.get("SIMULATION") if isinstance(start_cfg, dict) else None
        )
        if type(actual_sim) is not bool:
            log_to_card(
                card,
                "error",
                "SIM/LIVE switch blocked: active runtime mode unavailable",
            )
            return
        log_to_card(card, "warn",
                    "Stop or restart the bot before switching SIM/LIVE mode")
        app.config[bot_name]["SIMULATION"] = actual_sim
        card["sim_btn"].configure(**simulation_badge_style(actual_sim))
        return

    try:
        blockers = mode_switch_blockers(bot_name)
    except Exception as exc:
        log_to_card(
            card,
            "error",
            "SIM/LIVE switch blocked: position guard unavailable "
            f"({_bounded_exception_summary(exc)})",
        )
        return
    if blockers:
        log_to_card(
            card, "error",
            "SIM/LIVE switch blocked: close or repair open state first "
            f"({', '.join(blockers)})",
        )
        current_sim = bool(app.config[bot_name].get("SIMULATION", True))
        card["sim_btn"].configure(**simulation_badge_style(current_sim))
        return

    previous_sim = app.config[bot_name].get("SIMULATION", True)
    app.config[bot_name]["SIMULATION"] = sim
    try:
        app.config = save_config_merge({bot_name: {"SIMULATION": sim}})
    except Exception as e:
        log_to_card(card, "error", f"Config save failed - mode unchanged: {e}")
        app.config[bot_name]["SIMULATION"] = previous_sim
        return
    card["sim_btn"].configure(**simulation_badge_style(sim))
    mode = "SIMULATION" if sim else "LIVE"
    log_to_card(card, "warn" if not sim else "system",
                f"Mode set to {mode} for the next start")


#  Parameter-change detection 

def config_changed_since_start(app, name: str) -> bool:
    """Return ``True`` if the user changed any parameter since the bot
    was started  used to show the "restart required" hint."""
    return bool(config_restart_required_reason(app, name))


def config_restart_required_reason(app, name: str) -> str:
    """Human-readable restart reason for params that differ from boot config."""
    bot = app.bots[name]
    if not bot.is_running() or bot.start_config is None:
        return ""
    current = app.config.get(name, {})
    changed = []
    for key, val in current.items():
        try:
            if abs(bot.start_config.get(key, val) - val) > 1e-6:
                changed.append(key)
        except TypeError:
            if bot.start_config.get(key, val) != val:
                changed.append(key)
    if not changed:
        return ""
    if "LEVERAGE" in changed:
        return "Leverage changed - restart required"
    if "SIMULATION" in changed:
        return "Mode changed - restart required"
    return "Parameters changed - restart required"


#  Async workers (run on background threads) 

def async_simple_stop(app, name: str, card: dict, update, *, target: StopTarget | None = None) -> None:
    """Stop only the confirmed run and hold the restart barrier until verified."""
    with app.bots[name].exclusive_stop_operation():
        if target is not None and not target.current(app, name):
            update("Bot changed after confirmation. Open the stop dialog again.")
            _post_ui(app, lambda: log_to_card(card, "warn", "Stop cancelled. Bot run changed."))
            return
        _async_simple_stop_owned(app, name, card, update)


def _async_simple_stop_owned(app, name: str, card: dict, update) -> None:
    """Cleanly stop the runtime WITHOUT closing exchange positions."""
    update("Stopping bot. Positions stay open.")
    bot = app.bots[name]
    research_stop = getattr(bot, "_research_serving_run", None) is not None
    try:
        # Run-bound preserve request: workers, DB and logs close cleanly while
        # the exchange positions remain untouched.
        stopped_pid = _stop_bot_process_verified(bot, graceful_close=False)
        _release_dead_process_close_locks(stopped_pid)
    except Exception as e:
        stderr = sys.stderr
        if stderr is not None:
            try:
                stderr.write(f"[Stop] hard stop {name} failed: {e}\n")
            except Exception:
                pass
        update("Stop failed - bot is still running; positions unchanged")
        _post_ui(app, lambda: log_to_card(
            card,
            "error",
            "Stop failed: bot is still running; no success was reported",
        ))
        return
    confirm_marker = None if research_stop else getattr(bot, "preserve_terminal_marker_confirmed", None)
    marker_confirmed = confirm_marker(stopped_pid) if callable(confirm_marker) else None
    if callable(confirm_marker) and stopped_pid is None and marker_confirmed is None:
        update("No verified stopped runtime is available.")
        _post_ui(app, lambda: log_to_card(card, "warn", "No verified stopped runtime is available."))
        return
    if callable(confirm_marker) and marker_confirmed is not True:
        update("Bot stopped. Positions left open. Terminal status publication incomplete.")
        _post_ui(app, lambda: log_to_card(
            card, "warn", "Bot stopped (positions kept open). Terminal status publication incomplete."
        ))
        if confirm_marker(stopped_pid, retry=True) is not True:
            return
    update("Done. Positions left open  reconciled on next start.")
    _post_ui(app, lambda: log_to_card(
        card, "system", "Stopped (positions kept open)"
    ))


def async_close_and_stop_spot(app, name: str, update, *,
                              preview: CloseStopPreview | None = None) -> None:
    """Keep restart blocked across stop, fallback close, and accounting."""
    with app.bots[name].exclusive_stop_operation():
        _async_close_and_stop_spot_owned(app, name, update, preview)


def _async_close_and_stop_spot_owned(app, name: str, update, preview=None) -> None:
    """Graceful shutdown of a spot bot (its own handler closes positions),
    then verify + cleanup."""
    card = app.cards[name]
    def _log(severity, msg):
        _post_ui(app, lambda: log_to_card(card, severity, msg))

    try:
        if preview is not None:
            unresolved = _validate_close_stop_previews(app, {name: preview}, [name], target=name)
        else:
            close_modes = _validated_close_modes_for_action(name)
    except Exception as e:
        _write_stderr_best_effort(
            f"[Stop] position mode verification failed: {e}\n"
        )
        _log("error", f"Close aborted; position mode verification failed: {e}")
        update("Position verification failed - bot remains running; close aborted")
        return

    update("Sending shutdown signal to bot")
    try:
        scope = {"close_scope": preview.native_scope()} if preview is not None else {}
        stopped_pid = _stop_bot_process_verified(
            app.bots[name], graceful_close=True, **scope,
        )
        _release_dead_process_close_locks(stopped_pid)
    except Exception as e:
        _write_stderr_best_effort(f"[Stop] graceful stop failed: {e}\n")
        _log("error", f"Stop failed; launcher fallback aborted: {e}")
        update("Stop failed - bot is still running; fallback close aborted")
        return
    update("Verifying positions closed")

    # Fallback: if the bot's handler couldn't close everything, do it here in
    # the same SIM/LIVE buckets the pre-stop position scan found.
    failed: list[str] = []
    try:
        if preview is not None:
            if unresolved and (stopped_pid is None or stopped_pid[1] != preview.run_id):
                raise RuntimeError("Managed SIM exit could not be verified")
            close_modes = _approved_fallback_modes(app, {name: preview}, unresolved, target=name)[name]
        for sim_only in close_modes:
            scope = ({"authorized_inventory": preview.positions(sim_only)}
                     if preview is not None else {})
            result = direct_close_remaining_spot(
                name, _log, sim_only, reason="Manual Close & Stop", **scope)
            failed.extend(_validated_close_failures(result))
    except Exception as e:
        _write_stderr_best_effort(f"[Stop] fallback close failed: {e}\n")
        _log("error", f"Fallback close failed: {e}; manual review required")
        update("Close failed - manual review needed")
        return
    if failed:
        msg = "Fallback close failed for: " + ", ".join(sorted(set(failed)))
        _log("error", msg)
        update("Close failed - manual review needed")
        return
    update("Done.")


def async_close_and_stop_futures(app, name: str, card: dict, update,
                                  reason: str = "Manual Close & Stop", *,
                                  preview: CloseStopPreview | None = None) -> None:
    """Keep restart blocked across stop, fallback close, and accounting."""
    with app.bots[name].exclusive_stop_operation():
        _async_close_and_stop_futures_owned(app, name, card, update, reason, preview)


def _async_close_and_stop_futures_owned(
    app,
    name: str,
    card: dict,
    update,
    reason: str,
    preview=None,
) -> None:
    """Graceful shutdown + fallback close for FUTURES."""
    def _log(severity, msg):
        _post_ui(app, lambda: log_to_card(card, severity, msg))

    try:
        if preview is not None:
            unresolved = _validate_close_stop_previews(app, {name: preview}, [name], target=name)
        else:
            close_modes = _validated_close_modes_for_action(name)
    except Exception as e:
        _write_stderr_best_effort(
            f"[Stop] position mode verification failed: {e}\n"
        )
        _log("error", f"Close aborted; position mode verification failed: {e}")
        update("Position verification failed - bot remains running; close aborted")
        return

    update("Sending shutdown signal to bot")
    try:
        scope = {"close_scope": preview.native_scope()} if preview is not None else {}
        stopped_pid = _stop_bot_process_verified(
            app.bots[name], graceful_close=True, **scope,
        )
        _release_dead_process_close_locks(stopped_pid)
    except Exception as e:
        _write_stderr_best_effort(f"[Stop] graceful stop failed: {e}\n")
        _log("error", f"Stop failed; launcher fallback aborted: {e}")
        update("Stop failed - bot is still running; fallback close aborted")
        return
    update("Verifying all positions closed")

    # Pass bot_name=name so a CROSS "Close & Stop" closes the CROSS book
    # (it defaults to "FUTURES" otherwise).
    failed: list[str] = []
    try:
        if preview is not None:
            if unresolved and (stopped_pid is None or stopped_pid[1] != preview.run_id):
                raise RuntimeError("Managed SIM exit could not be verified")
            close_modes = _approved_fallback_modes(app, {name: preview}, unresolved, target=name)[name]
        for sim_only in close_modes:
            scope = ({"authorized_inventory": preview.positions(sim_only)}
                     if preview is not None else {})
            result = direct_close_remaining_futures(
                _log, sim_only, reason=reason, bot_name=name, **scope)
            failed.extend(_validated_close_failures(result))
    except Exception as e:
        _write_stderr_best_effort(f"[Stop] fallback close failed: {e}\n")
        _log("error", f"Fallback close failed: {e}; manual review required")
        update("Close failed - manual review needed")
        return
    if failed:
        msg = "Fallback close failed for: " + ", ".join(sorted(set(failed)))
        _log("error", msg)
        update("Close failed - manual review needed")
        return
    update("Done.")


def async_emergency_close(app, card: dict, bot_was_running: bool, update) -> None:
    """Hold every futures restart barrier through the emergency fallback."""
    futures_bots = [
        name for name, meta in BOT_META.items() if meta.get("is_futures")
    ]
    with ExitStack() as stack:
        for bot_name in futures_bots:
            bot = app.bots.get(bot_name)
            if bot is not None:
                stack.enter_context(bot.exclusive_stop_operation())
        _async_emergency_close_owned(
            app,
            card,
            bot_was_running,
            update,
            futures_bots,
        )


def _async_emergency_close_owned(
    app,
    card: dict,
    bot_was_running: bool,
    update,
    futures_bots: list[str],
) -> None:
    """Emergency Close  all futures-type bots.

      NO confirmation dialog  the dialog already confirmed.
      Close positions DIRECTLY via the exchange, do NOT wait for the
        bot's own emergency-close handler (which can take 30-60s).
      Terminate the bot subprocess immediately afterwards.

    Sequence:
      1. terminate() the bot (fast, ~1s)  stops it from interfering
      2. direct_close_remaining_futures()  fires reduceOnly orders
         against the exchange in parallel with terminate cleanup
      3. log final status

    This trades graceful-close behaviour (each position closed by the
    bot with full DB attribution) for SPEED (~3-5s total). The
    direct-close path still records each trade to the DB  just via
    the launcher's own path, not the bot's.
    """
    close_modes_by_bot: dict[str, list[bool]] = {}
    mode_errors: dict[str, str] = {}

    for bot_name in futures_bots:
        try:
            close_modes_by_bot[bot_name] = _validated_close_modes_for_action(
                bot_name
            )
        except Exception as exc:
            # Emergency close is explicitly a last-resort action. If we cannot
            # prove the active namespace, try both buckets after killing the bot
            # and make the degraded path visible.
            close_modes_by_bot[bot_name] = [False, True]
            mode_errors[bot_name] = str(exc)

    def _log(severity, msg):
        _post_ui(app, lambda: log_to_card(card, severity, msg))

    # Step 1: kill futures subprocesses immediately. We don't want them to
    # race with the launcher by trying to close the same positions.
    update("Terminating futures bots")
    stop_failures: list[str] = []
    for bot_name in futures_bots:
        try:
            bot = app.bots.get(bot_name)
            if bot is not None and bot.is_running():
                stopped_pid = _stop_bot_process_verified(
                    bot, graceful_close=False
                )
                _release_dead_process_close_locks(stopped_pid)
        except Exception as e:
            _write_stderr_best_effort(
                f"[Emergency] terminate {bot_name} failed: {e}\n"
            )
            stop_failures.append(bot_name)
            _log("error", f"{bot_name}: stop failed; emergency fallback aborted: {e}")

    # Step 2: direct close. The bot is now dead, the launcher owns
    # the exchange state.
    if len(stop_failures) == len(futures_bots):
        update("Emergency close aborted - bot is still running")
        return
    update("Closing all open positions")

    emergency_incomplete = bool(stop_failures)
    for bot_name in futures_bots:
        if bot_name in stop_failures:
            continue
        if bot_name in mode_errors:
            _log("warn",
                 f"{bot_name}: mode detection failed before emergency close; "
                 f"trying LIVE and SIM buckets ({mode_errors[bot_name]})")
        failed: list[str] = []
        for sim_only in close_modes_by_bot.get(bot_name, [False, True]):
            try:
                result = direct_close_remaining_futures(
                    _log, sim_only, reason="Emergency Close", bot_name=bot_name)
                failed.extend(_validated_close_failures(result))
            except Exception as exc:
                failed.append(f"{bot_name}:{type(exc).__name__}")
                detail = _bounded_exception_summary(exc)
                _log(
                    "error",
                    f"{bot_name}: emergency close fallback failed: {detail}",
                )
        if failed:
            emergency_incomplete = True
            _log("error",
                 f"{bot_name}: emergency close incomplete for "
                 + ", ".join(sorted(set(failed))))
    if emergency_incomplete:
        update("Emergency close incomplete - manual review needed")
        return
    update("Done.")
