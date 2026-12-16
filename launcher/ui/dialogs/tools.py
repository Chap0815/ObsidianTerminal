"""
Sidebar tool dialogs: run a backtest, run the optimizer, show the
win/loss heatmap.

Backtest + optimizer share the same generic "run a tool subprocess,
stream its stdout into the dialog" engine implemented in
:func:`run_tool_dialog`. The heatmap reads a snapshot off the Tk thread
and updates a reusable grid.
"""

from __future__ import annotations

import math
import os
import queue
import re
import subprocess
import threading
from collections import deque as _deque

import customtkinter as ctk

from bot_utils.config import _read_config_json
from bot_utils.runtime_threads import thread_definitely_never_started
from launcher.config.settings import (
    BOT_META,
    BOT_ORDER,
    COLORS,
    FONT_BODY,
    PROJECT_ROOT,
    ConfigMergeConflict,
    _get_python_exe,
    capture_config_merge_expectations,
    load_config,
    save_config_merge,
    subprocess_no_window_kwargs,
)
from launcher.tool_processes import (
    start_registered_tool_process,
    stop_tool_processes,
    tool_root_xoption,
)
from launcher.ui.components.widgets import (
    safe_geometry, keyboard_button, AdaptiveActionRow, _action_columns,
)
from launcher.ui.logging_panel import classify_severity
from launcher.ui.theme import force_dark_titlebar

# Realistic 8h funding magnitude for leveraged-perp backtests so leveraged EV
# isn't overstated by modelling zero carry. ~0.01%/8h  0.03%/day. Overridable
# via the FUTURES config key FUNDING_RATE_8H.
DEFAULT_FUTURES_FUNDING_8H = 0.0001

_BACKTEST_CONFIG_FLAGS = {
    "MIN_PUMP": ("--pump", None),
    "ACTIVATION_PROFIT": ("--activation", None),
    "TRAILING_DISTANCE": ("--trailing", None),
    "INITIAL_STOP_LOSS": ("--stop", abs),
    "PARTIAL_SELL_PCT": ("--partial", None),
    "RSI_MAX": ("--rsimax", None),
    "LEVERAGE": ("--leverage", None),
}


def _post_ui(app, callback, *, delay_ms: int = 0) -> bool:
    """Hand worker completions to Tk only through the app-owned dispatcher."""
    post = getattr(app, "post_ui", None)
    if callable(post):
        return post(callback, delay_ms=delay_ms) is not False
    app.after(delay_ms, callback)
    return True


OPTIMIZER_CONFIG_MAPPING = {
    "min_pump":          "MIN_PUMP",
    "activation_profit": "ACTIVATION_PROFIT",
    "trailing_distance": "TRAILING_DISTANCE",
    "stop_loss":         "INITIAL_STOP_LOSS",
    "partial_pct":       "PARTIAL_SELL_PCT",
    "rsi_max":           "RSI_MAX",
}
OPTIMIZER_CONFIG_BOUNDS = {
    "min_pump": (0.5, 20.0),
    "activation_profit": (1.0, 20.0),
    "trailing_distance": (0.25, 10.0),
    "stop_loss": (-15.0, -0.5),
    "partial_pct": (0.05, 1.0),
    "rsi_max": (40.0, 90.0),
}

OPTIMIZER_MIN_HOLDOUT_TRADES = 30
TOOL_OUTPUT_MAX_PENDING_LINES = 1_000
TOOL_OUTPUT_MAX_RAW_LINE_BYTES = 16 * 1024
TOOL_OUTPUT_DRAIN_BATCH_LINES = 100
OPTIMIZER_BEST_CONFIG_START = "<<<BEST_CONFIG>>>"
PROMOTION_APPLY_PROVENANCE_FIELDS = {
    "artifact_schema",
    "artifact_kind",
    "promotion_apply_artifact_sha256",
    "optimizer_source_sha256",
    "promotion_bundle_sha256",
}


class _BoundedToolOutputBuffer:
    """Thread-safe drop-oldest queue with one aggregated UI warning."""

    def __init__(self, *, max_lines: int = TOOL_OUTPUT_MAX_PENDING_LINES):
        if not isinstance(max_lines, int) or isinstance(max_lines, bool) or max_lines <= 0:
            raise ValueError("max_lines must be a positive integer")
        self._max_lines = max_lines
        self._lines = _deque()
        self._dropped_since_drain = 0
        self._lock = threading.Lock()

    def append(self, line) -> None:
        with self._lock:
            if len(self._lines) >= self._max_lines:
                self._lines.popleft()
                self._dropped_since_drain += 1
            self._lines.append(line)

    def drain(self, limit: int) -> list:
        if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
            return []
        batch = []
        with self._lock:
            remaining = limit
            if self._dropped_since_drain:
                batch.append(
                    f"[WARN] {self._dropped_since_drain} older "
                    f"tool-output lines dropped (buffer limit "
                    f"{self._max_lines})"
                )
                self._dropped_since_drain = 0
                remaining -= 1
            while self._lines and remaining > 0:
                batch.append(self._lines.popleft())
                remaining -= 1
        return batch

    def __bool__(self) -> bool:
        with self._lock:
            return bool(self._lines or self._dropped_since_drain)

    def __len__(self) -> int:
        with self._lock:
            return len(self._lines)


class _DelimitedByteFramer:
    """Frame bounded binary pipe output on CR/LF without partial decoding."""

    def __init__(self, *, max_bytes: int = TOOL_OUTPUT_MAX_RAW_LINE_BYTES):
        if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes <= 0:
            raise ValueError("max_bytes must be a positive integer")
        self._max_bytes = max_bytes
        self._pending = bytearray()
        self._discard_until_delimiter = False
        self._skip_lf_after_cr = False

    @property
    def pending_bytes(self) -> int:
        return len(self._pending)

    def feed(self, chunk) -> list[bytes]:
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise TypeError("tool output chunk must be bytes-like")
        framed = []
        for byte in bytes(chunk):
            if self._skip_lf_after_cr:
                self._skip_lf_after_cr = False
                if byte == 0x0A:
                    continue
            if self._discard_until_delimiter:
                if byte in (0x0A, 0x0D):
                    self._discard_until_delimiter = False
                    self._skip_lf_after_cr = byte == 0x0D
                continue
            if byte in (0x0A, 0x0D):
                if self._pending:
                    framed.append(bytes(self._pending))
                    self._pending.clear()
                self._skip_lf_after_cr = byte == 0x0D
                continue
            if len(self._pending) >= self._max_bytes:
                self._pending.clear()
                self._discard_until_delimiter = True
                framed.append(
                    f"[WARN] overlong tool-output line discarded "
                    f"(limit {self._max_bytes} bytes)".encode("ascii")
                )
                continue
            self._pending.append(byte)
        return framed

    def finish(self) -> list[bytes]:
        if self._discard_until_delimiter:
            self._pending.clear()
            self._discard_until_delimiter = False
            self._skip_lf_after_cr = False
            return []
        framed = [bytes(self._pending)] if self._pending else []
        self._pending.clear()
        self._skip_lf_after_cr = False
        return framed


def _drain_tool_output_batch(
    buffer,
    append_line,
    *,
    done: bool,
    limit: int = TOOL_OUTPUT_DRAIN_BATCH_LINES,
) -> bool:
    """Render one bounded batch and report whether another UI tick is needed."""
    drain = getattr(buffer, "drain", None)
    if callable(drain):
        for line in drain(limit):
            append_line(line)
        return not done or bool(buffer)
    count = 0
    while buffer and count < limit:
        append_line(buffer.popleft())
        count += 1
    return not done or bool(buffer)


def _finite_optimizer_number(value) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _read_tool_bot_config(bot: str, *, path=None) -> dict:
    """Read one bot section through the shared bounded config reader."""
    if path is None:
        from core.paths import BOT_CONFIG

        path = BOT_CONFIG
    config = _read_config_json(str(path))
    if not isinstance(config, dict):
        return {}
    section = config.get(bot)
    return section if isinstance(section, dict) else {}


def _backtest_config_cli_args(bot_cfg: dict) -> list[str]:
    """Build backtester overrides from finite numeric config values only."""
    if not isinstance(bot_cfg, dict):
        return []
    args: list[str] = []
    for cfg_key, (flag, transform) in _BACKTEST_CONFIG_FLAGS.items():
        value = _finite_optimizer_number(bot_cfg.get(cfg_key))
        if value is None:
            continue
        if transform:
            value = transform(value)
        args.extend((flag, str(round(value, 4))))
    return args


def optimizer_promotion_reasons(cfg: dict) -> list[str]:
    """Return fail-closed reasons why an optimizer payload is not promotable."""
    if not isinstance(cfg, dict):
        return ["payload is not an object"]
    reasons = []
    for key, expected in (
        ("research_only", False),
        ("promotion_eligible", True),
        ("changes_runtime", False),
    ):
        if cfg.get(key) is not expected:
            reasons.append(f"{key} is not explicitly {str(expected).lower()}")
    run_id = cfg.get("reproducible_run_id")
    dataset_fingerprint = cfg.get("dataset_fingerprint")
    candidate_fingerprint = cfg.get("optimizer_candidate_fingerprint")
    if not isinstance(run_id, str) or re.fullmatch(r"[0-9a-f]{64}", run_id) is None:
        reasons.append("reproducible optimizer run id is invalid")
    if (
        not isinstance(dataset_fingerprint, str)
        or re.fullmatch(r"[0-9a-f]{64}", dataset_fingerprint) is None
    ):
        reasons.append("optimizer dataset fingerprint is invalid")
    if (
        not isinstance(candidate_fingerprint, str)
        or re.fullmatch(r"[0-9a-f]{64}", candidate_fingerprint) is None
    ):
        reasons.append("optimizer candidate fingerprint is invalid")
    candidate_params = cfg.get("optimizer_candidate_params")
    if not isinstance(candidate_params, dict):
        reasons.append("optimizer candidate parameters are invalid")
    else:
        try:
            from tools.simulation_workspace import canonical_evidence_sha256

            actual_candidate_fingerprint = canonical_evidence_sha256(candidate_params)
        except (TypeError, ValueError, OverflowError):
            reasons.append("optimizer candidate parameters are invalid")
        else:
            if actual_candidate_fingerprint != candidate_fingerprint:
                reasons.append("optimizer candidate fingerprint does not match")
        for key in OPTIMIZER_CONFIG_MAPPING:
            if key not in cfg and key not in candidate_params:
                continue
            emitted = _finite_optimizer_number(cfg.get(key))
            bound = _finite_optimizer_number(candidate_params.get(key))
            if (
                emitted is None
                or bound is None
                or not math.isclose(emitted, bound, rel_tol=1e-12, abs_tol=1e-12)
            ):
                reasons.append(f"{key} does not match optimizer candidate")
    envelope = cfg.get("promotion_envelope")
    if not isinstance(envelope, dict):
        reasons.append("shared promotion envelope is missing")
    else:
        evidence = envelope.get("evidence")
        if not isinstance(evidence, dict):
            reasons.append("shared promotion evidence is invalid")
        elif (
            evidence.get("optimizer_strategy") != cfg.get("strategy")
            or evidence.get("optimizer_candidate_fingerprint")
            != candidate_fingerprint
            or evidence.get("optimizer_run_id") != run_id
            or evidence.get("dataset_fingerprint") != dataset_fingerprint
        ):
            reasons.append("shared promotion provenance does not match optimizer run")
        else:
            minimum_samples = envelope.get("minimum_samples")
            manual_approval = envelope.get("manual_live_approval")
            if (
                not isinstance(minimum_samples, int)
                or isinstance(minimum_samples, bool)
                or minimum_samples < 1
                or not isinstance(manual_approval, bool)
            ):
                reasons.append("shared promotion controls are invalid")
            else:
                try:
                    from trading.profit_research_runner import check_promotion
                    from trading.promotion_assembly import verify_promotion_envelope

                    verified_envelope = verify_promotion_envelope(envelope)
                    verified = check_promotion(
                        verified_envelope["evidence"],
                        minimum_samples=minimum_samples,
                        manual_live_approval=manual_approval,
                    )
                except (TypeError, ValueError, OverflowError):
                    reasons.append("shared promotion envelope is invalid")
                else:
                    if verified.get("research_passed") is not True:
                        reasons.append("shared research promotion gate did not pass")
                    if verified.get("live_allowed") is not True:
                        reasons.append("shared live promotion gate did not pass")
                    if verified.get("deployment_performed") is not False:
                        reasons.append("shared promotion boundary is invalid")
                    if (
                        envelope.get("decision_input_schema")
                        != verified.get("decision_input_schema")
                        or envelope.get("decision_input_sha256")
                        != verified.get("decision_input_sha256")
                    ):
                        reasons.append("shared promotion fingerprint does not match")
    for key in (
        "robust",
        "deep_validation_complete",
        "deployment_validated",
        "deployment_trustworthy",
        "final_holdout_pass",
        "holdout_net_consistent",
        "holdout_sample_consistent",
        "holdout_outcomes_consistent",
        "cost_stress_pass",
    ):
        if cfg.get(key) is not True:
            reasons.append(f"{key} is not explicitly true")
    holdout_net = _finite_optimizer_number(cfg.get("holdout_net"))
    if holdout_net is None or holdout_net <= 0.0:
        reasons.append("holdout_net must be finite and positive")

    holdout_trades = _finite_optimizer_number(cfg.get("holdout_trades"))
    if holdout_trades is None or not holdout_trades.is_integer():
        reasons.append("holdout trade count must be a finite integer")
    elif holdout_trades < 0.0:
        reasons.append("holdout trade count must be nonnegative")

    holdout_full_trades = _finite_optimizer_number(cfg.get("holdout_full_trades"))
    if holdout_full_trades is None or not holdout_full_trades.is_integer():
        reasons.append("holdout full-trade count must be a finite integer")
    elif holdout_full_trades < OPTIMIZER_MIN_HOLDOUT_TRADES:
        reasons.append("holdout full-trade count is below minimum")
    elif holdout_trades is not None and holdout_full_trades > holdout_trades:
        reasons.append("holdout full-trade count exceeds trade rows")

    dsr = _finite_optimizer_number(cfg.get("dsr"))
    if dsr is None or not 0.95 <= dsr <= 1.0:
        reasons.append("DSR must be finite and between 0.95 and 1.0")

    pbo = _finite_optimizer_number(cfg.get("pbo"))
    if pbo is None or not 0.0 <= pbo <= 0.25:
        reasons.append("PBO must be finite and between 0.0 and 0.25")

    for key, (minimum, maximum) in OPTIMIZER_CONFIG_BOUNDS.items():
        if key not in cfg:
            continue
        value = _finite_optimizer_number(cfg.get(key))
        if value is None or not minimum <= value <= maximum:
            reasons.append(
                f"{key} must be finite and between {minimum:g} and {maximum:g}"
            )
    return reasons


def optimizer_config_from_promotion_artifact(
    source, *, expected_strategy: str | None = None
) -> dict:
    """Load one finalized artifact and revalidate it for manual Launcher apply."""
    from tools.promotion_bundle import load_promotion_apply_artifact

    result = load_promotion_apply_artifact(source)
    payload = result.get("apply_payload") if isinstance(result, dict) else None
    if not isinstance(payload, dict):
        raise TypeError("promotion apply artifact payload is invalid")
    if expected_strategy is not None and payload.get("strategy") != expected_strategy:
        raise ValueError("promotion apply artifact strategy mismatch")
    reasons = optimizer_promotion_reasons(payload)
    if reasons:
        raise ValueError(
            "promotion apply artifact is not promotable: " + "; ".join(reasons)
        )
    optimizer_apply_provenance(payload)
    return payload


def optimizer_apply_provenance(cfg: dict) -> dict:
    """Return exact apply-artifact identities or fail closed."""
    provenance = cfg.get("promotion_apply_provenance") if isinstance(cfg, dict) else None
    if (
        type(provenance) is not dict
        or set(provenance) != PROMOTION_APPLY_PROVENANCE_FIELDS
        or type(provenance.get("artifact_schema")) is not int
        or provenance.get("artifact_schema") != 1
        or provenance.get("artifact_kind") != "optimizer_promotion_apply"
    ):
        raise ValueError("optimizer promotion apply provenance is invalid")
    for key in (
        "promotion_apply_artifact_sha256",
        "optimizer_source_sha256",
        "promotion_bundle_sha256",
    ):
        value = provenance.get(key)
        if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("optimizer promotion apply provenance is invalid")
    return dict(provenance)


def optimizer_best_config_updates(cfg: dict) -> tuple[dict, list[str]]:
    """Return only config keys explicitly emitted by the optimizer."""
    if not isinstance(cfg, dict):
        return {}, []
    updates: dict = {}
    applied: list[str] = []
    for opt_key, cfg_key in OPTIMIZER_CONFIG_MAPPING.items():
        if opt_key not in cfg:
            continue
        val = _finite_optimizer_number(cfg[opt_key])
        if val is None:
            continue
        updates[cfg_key] = val
        applied.append(f"{cfg_key}={val}")
    return updates, applied


class _OptimizerApplyBusy(RuntimeError):
    """The staged result can be retried after the launcher action ends."""


def apply_optimizer_best_config_to_app(
    app,
    strategy: str,
    cfg: dict,
    *,
    expected_section_values: dict | None = None,
) -> list[str]:
    """Apply optimizer-emitted keys to UI memory and persist only those keys."""
    if not isinstance(cfg, dict) or cfg.get("strategy") != strategy:
        raise ValueError("optimizer strategy mismatch")
    updates, applied = optimizer_best_config_updates(cfg)
    reasons = optimizer_promotion_reasons(cfg)
    if reasons:
        raise ValueError("optimizer result is not promotable: " + "; ".join(reasons))
    provenance = optimizer_apply_provenance(cfg)
    if not updates:
        return applied
    from launcher.core.bot_controller import parameter_lifecycle_blocker, parameter_write_pending
    blocker = parameter_lifecycle_blocker(app, strategy)
    if blocker or parameter_write_pending(app, strategy):
        raise _OptimizerApplyBusy(blocker or f"{strategy} parameter write is still in progress")
    dirty_by_strategy = getattr(app, "_dirty_param_keys", {})
    dirty_keys = (
        dirty_by_strategy.get(strategy, set())
        if isinstance(dirty_by_strategy, dict)
        else set()
    )
    dirty_overlap = sorted(set(updates).intersection(dirty_keys or ()))
    if dirty_overlap:
        raise ConfigMergeConflict(
            f"{strategy} optimizer targets have unsaved launcher edits: "
            + ", ".join(dirty_overlap)
        )
    if type(expected_section_values) is not dict:
        raise ValueError("optimizer config staging expectation is missing")
    from tools.simulation_workspace import canonical_evidence_sha256

    audit_context = {
        **provenance,
        "strategy": strategy,
        "config_update_sha256": canonical_evidence_sha256({
            "strategy": strategy,
            "updates": updates,
        }),
        "updated_keys": sorted(updates),
    }
    persisted_config = save_config_merge(
        {strategy: dict(updates)},
        expected_section_values=expected_section_values,
        audit_source="optimizer_promotion_apply",
        audit_context=audit_context,
    )
    app.config = persisted_config
    for cfg_key, val in updates.items():
        try:
            row = app.param_rows.get(strategy, {}).get(cfg_key)
            if row:
                row.set_value(val)
        except Exception:
            pass
    return applied


def _restore_optimizer_apply_targets_from_disk(app, strategy: str) -> None:
    """Refresh only optimizer-owned UI values after a failed config write."""
    disk_config = load_config()
    disk_section = disk_config.get(strategy, {})
    current_section = app.config.get(strategy, {})
    if type(disk_section) is not dict or type(current_section) is not dict:
        raise ValueError("optimizer config section is invalid")
    rows = app.param_rows.get(strategy, {})
    dirty_keys = getattr(app, "_dirty_param_keys", {}).get(strategy, set())
    for cfg_key in OPTIMIZER_CONFIG_MAPPING.values():
        if cfg_key not in disk_section or cfg_key in dirty_keys:
            continue
        value = disk_section[cfg_key]
        current_section[cfg_key] = value
        row = rows.get(cfg_key)
        if row:
            try:
                row.set_value(value)
            except Exception:
                pass


def reset_optimizer_apply_run_state(parse_state: dict, apply_btn_ref: dict) -> bool:
    """Invalidate any prior Apply action before a new tool run starts."""
    button = apply_btn_ref.get("btn")
    if button is not None:
        inactive = False
        try:
            inactive = not bool(button.winfo_exists())
        except Exception:
            pass
        if not inactive:
            try:
                button.configure(state="disabled", command=lambda: None)
                inactive = True
            except Exception:
                pass
        try:
            button.destroy()
            inactive = True
        except Exception:
            pass
        if not inactive:
            return False
    try:
        generation = int(parse_state.get("run_generation", 0)) + 1
    except (TypeError, ValueError, OverflowError):
        generation = 1
    apply_btn_ref["btn"] = None
    parse_state.clear()
    parse_state.update({
        "best_config": None,
        "run_generation": generation,
        "output_complete": False,
        "expected_strategy": None,
        "apply_expectations": None,
    })
    return True


def finalize_optimizer_apply_run(
    parse_state: dict,
    apply_btn_ref: dict,
    exit_code,
    publish,
) -> bool:
    """Publish a staged optimizer result only after a proven clean exit."""
    clean_exit = type(exit_code) is int and exit_code == 0
    cfg = parse_state.get("best_config")
    expected_strategy = parse_state.get("expected_strategy")
    if (
        not clean_exit
        or parse_state.get("output_complete") is not True
        or not isinstance(parse_state.get("apply_expectations"), dict)
        or not isinstance(cfg, dict)
        or (
            expected_strategy is not None
            and cfg.get("strategy") != expected_strategy
        )
        or optimizer_promotion_reasons(cfg)
    ):
        if clean_exit:
            parse_state["best_config"] = None
        else:
            reset_optimizer_apply_run_state(parse_state, apply_btn_ref)
        return False
    generation = parse_state.get("run_generation")
    try:
        published = publish(generation) is True
    except Exception:
        reset_optimizer_apply_run_state(parse_state, apply_btn_ref)
        return False
    if not published:
        reset_optimizer_apply_run_state(parse_state, apply_btn_ref)
        return False
    return True


def _futures_funding_8h(bot_cfg: dict) -> float:
    """8h funding rate to model for a FUTURES run: live config override else default."""
    try:
        value = _finite_optimizer_number(bot_cfg.get("FUNDING_RATE_8H"))
        if value is not None:
            return value
    except (AttributeError, TypeError):
        pass
    return DEFAULT_FUTURES_FUNDING_8H


#  Public entry points 

def open_backtest_dialog(app) -> None:
    run_tool_dialog(
        app,
        title="Run Backtest",
        tool_name="backtest",
        description=(
            "Run a historical backtest using your current parameters.\n"
            "Models historical price signals and trading costs.\n"
            "AI prompts and contemporaneous news are not replayed."
        ),
    )


def open_optimizer_dialog(app) -> None:
    run_tool_dialog(
        app,
        title="Optimize Parameters",
        tool_name="optimizer",
        description=(
            "Compare parameter combinations with cross-validation. "
            "Quick mode searches a smaller set of combinations."
        ),
    )


def open_selftest_dialog(app) -> None:
    run_tool_dialog(
        app,
        title="Run Self-Test",
        tool_name="selftest",
        description=(
            "Runs the full invariant suite when tests are installed.\n"
            "Packaged releases without DEV tests run an integrity and\n"
            "source-compile smoke check instead.\n"
            "Run it after editing code, before going live."
        ),
    )


def _read_heatmap(bot, result):
    """The worker owns its SQLite connection and never holds a Tk object."""
    try:
        from core.database import close_thread_local_conn, get_winloss_heatmap

        try:
            data = get_winloss_heatmap(bot_name=None if bot == "ALL" else bot, days=30)
            slots = data.get("by_hour_dow", {})
        finally:
            close_thread_local_conn()
    except Exception:
        slots = None
    result.put(slots)


def open_heatmap_dialog(app) -> None:
    """Show a 30-day win/loss heatmap by hour and day of week."""
    import queue
    import tkinter as tk
    from tkinter import font as tkfont

    from launcher.ui.components.widgets import wrap_label_to_width

    dlg = ctk.CTkToplevel(app)
    dlg.title("Win/Loss Heatmap")
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    safe_geometry(dlg, 960, 620, parent=app)

    dlg.bind("<Escape>", lambda _event: dlg.destroy())

    # Reserve the controls before allocating the remaining area to the grid.
    footer = ctk.CTkFrame(dlg, fg_color="transparent")
    footer.pack(side="bottom", fill="x", padx=16, pady=10)
    keyboard_button(footer, text="Close", height=32, width=86,
                    fg_color=COLORS["panel_hover"], hover_color=COLORS["border"],
                    command=dlg.destroy).pack(side="right")
    keyboard_button(footer, text="Refresh", height=32, width=86,
                    fg_color=COLORS["panel_hover"], hover_color=COLORS["border"],
                    command=lambda: request()).pack(side="right", padx=8)
    stats_var = ctk.StringVar(value="")
    stats = ctk.CTkLabel(footer, textvariable=stats_var, width=0, height=48,
                         font=ctk.CTkFont(app.mono_font, 11), anchor="w", justify="left",
                         text_color=COLORS["text_subtle"])
    stats.pack(side="left", fill="x", expand=True)
    wrap_label_to_width(stats)

    ctk.CTkLabel(dlg, text="Win rate by hour and weekday",
                 font=ctk.CTkFont(FONT_BODY, 16, "bold"),
                 text_color=COLORS["text"]).pack(padx=16, pady=(12, 0), anchor="w")
    ctk.CTkLabel(dlg, text="Last 30 days · Win rate (%) above trade count · Blank cells have no trades",
                 font=ctk.CTkFont(FONT_BODY, 11),
                 text_color=COLORS["text_dim"]).pack(padx=16, anchor="w")

    sel_frame = ctk.CTkFrame(dlg, fg_color="transparent")
    sel_frame.pack(fill="x", padx=16, pady=8)
    bot_var = ctk.StringVar(value="ALL")
    for index, label in enumerate(("ALL", *BOT_ORDER)):
        sel_frame.grid_columnconfigure(index, weight=1, uniform="bots")
        ctk.CTkRadioButton(
            sel_frame, text=label, variable=bot_var, value=label, width=76,
            font=ctk.CTkFont(FONT_BODY, 11),
            text_color=COLORS.get(label.lower(), COLORS["text"]),
            fg_color=COLORS.get(label.lower(), COLORS["balanced"]),
            hover_color=COLORS["panel_hover"],
        ).grid(row=0, column=index, sticky="w")

    legend = ctk.CTkFrame(dlg, fg_color="transparent")
    legend.pack(side="bottom", pady=4)
    for label, color in [("≤40%", "#dc2626"), ("40–55%", "#1f2937"),
                         ("≥55%", "#0d7050")]:
        ctk.CTkFrame(legend, fg_color=color, width=14, height=14).pack(side="left", padx=(8, 2))
        ctk.CTkLabel(legend, text=label, font=ctk.CTkFont(FONT_BODY, 10),
                     text_color=COLORS["text_dim"]).pack(side="left")

    grid_outer = ctk.CTkFrame(dlg, fg_color=COLORS["bg"], corner_radius=0)
    grid_outer.pack(fill="both", expand=True, padx=16, pady=4)
    message = ctk.CTkLabel(grid_outer, text="", text_color=COLORS["text_dim"])
    message.pack(fill="both", expand=True)
    cells = {}
    inner = None

    def _color_for(wr: float, n: int) -> str:
        """Heat colour based on win rate."""
        if n == 0:
            return COLORS["bg"]
        if wr >= 0.55:
            t = min(1.0, (wr - 0.55) / 0.30)
            if t > 0.6:
                return "#0d9b6c"
            if t > 0.3:
                return "#0d7050"
            return "#143d2e"
        elif wr <= 0.40:
            t = min(1.0, (0.40 - wr) / 0.30)
            if t > 0.6:
                return "#dc2626"
            if t > 0.3:
                return "#7c1d1d"
            return "#3a1414"
        else:
            return "#1f2937"

    DOW_NAMES = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

    def build_grid():
        # Native labels share a font and the available pixels. In particular,
        # the 24 columns do not grow beyond the viewport at 125% widget scale.
        frame = tk.Frame(grid_outer, bg=COLORS["bg"])
        font = tkfont.Font(root=dlg, family=app.mono_font, size=-11, weight="bold")

        def fit(event):
            size = max(8, min(round(11 * grid_outer._get_widget_scaling()),
                              event.width // 70, event.height // 22))
            if font.cget("size") != -size:
                font.configure(size=-size)

        frame.bind("<Configure>", fit)
        for col in range(25):
            frame.grid_columnconfigure(col, weight=1, uniform="hours")
        for row in range(8):
            frame.grid_rowconfigure(row, weight=1, uniform="days")
            for col in range(25):
                if row == col == 0:
                    continue
                caption = ""
                if row == 0:
                    caption = f"{col - 1:02d}"
                elif col == 0:
                    caption = DOW_NAMES[row - 1]
                label = tk.Label(frame, text=caption, font=font, bg=COLORS["bg"],
                                 fg=COLORS["text_dim"] if caption else "#ffffff",
                                 width=1, height=1, borderwidth=0, padx=0, pady=0)
                label.grid(row=row, column=col, sticky="nsew", padx=1, pady=1)
                if row and col:
                    cells[row - 1, col - 1] = label
        return frame

    previous = {}

    def render(hd):
        nonlocal inner, previous
        if hd is None:
            message.configure(text="Error loading data. Select Refresh to try again.",
                              text_color=COLORS["danger"])
            return
        if not hd:
            message.configure(text="No trade data for this selection.")
            return
        if inner is None:
            inner = build_grid()
        total_n = 0
        total_w = 0.0
        for key, label in cells.items():
            cell = hd.get(key)
            if not cell:
                if key in previous:
                    label.configure(bg=COLORS["bg"], text="")
                continue
            wr, n = cell["wr"], cell["n"]
            total_n += n
            total_w += wr * n
            if cell != previous.get(key):
                label.configure(bg=_color_for(wr, n), text=f"{int(wr*100)}\n{n}")
        previous = hd
        message.pack_forget()
        inner.pack(fill="both", expand=True)

        # Best/worst slots
        sorted_slots = sorted(
            hd.items(),
            key=lambda kv: (kv[1]["wr"] if kv[1]["n"] >= 3 else -1, kv[1]["n"]),
            reverse=True
        )
        best = [s for s in sorted_slots if s[1]["n"] >= 3][:3]
        worst = sorted(
            [s for s in sorted_slots if s[1]["n"] >= 3],
            key=lambda kv: kv[1]["wr"]
        )[:3]

        avg_wr = (total_w / total_n * 100) if total_n else 0.0
        stats_text = f"Overall: {total_n} trades  {avg_wr:.1f}% avg win rate"
        if best:
            top = best[0]
            d, h = top[0]
            stats_text += (f"\nBest slot: {DOW_NAMES[d]} {h:02d}:00 "
                            f"({top[1]['wr']*100:.0f}% in {top[1]['n']} trades)")
        if worst:
            bad = worst[0]
            d, h = bad[0]
            stats_text += (f"\nWorst slot: {DOW_NAMES[d]} {h:02d}:00 "
                            f"({bad[1]['wr']*100:.0f}% in {bad[1]['n']} trades)")
        stats_var.set(stats_text)

    # Keep one read in flight. A newer selection supersedes the result without
    # building a backlog. The dialog owns the timer, including during teardown.
    generation = 0
    timer = None

    def poll(result, started):
        nonlocal timer
        try:
            slots = result.get_nowait()
        except queue.Empty:
            timer = dlg.after(25, poll, result, started)
            return
        timer = None
        if started != generation:
            request()
        else:
            render(slots)

    def request(*_):
        nonlocal generation, timer
        generation += 1
        stats_var.set("")
        if inner is not None:
            inner.pack_forget()
        message.configure(text="Loading…", text_color=COLORS["text_dim"])
        message.pack(fill="both", expand=True)
        if timer is not None:
            return
        result = queue.SimpleQueue()
        worker = threading.Thread(target=_read_heatmap, args=(bot_var.get(), result),
                                  name="heatmap-read", daemon=True)
        try:
            worker.start()
        except Exception:
            if thread_definitely_never_started(worker):
                render(None)
                return
        timer = dlg.after(25, poll, result, generation)

    def cancel_poll(event):
        if event.widget is dlg and timer is not None:
            dlg.after_cancel(timer)

    dlg.bind("<Destroy>", cancel_poll, add="+")
    bot_var.trace_add("write", request)
    request()


#  Generic tool runner (backtest + optimizer) 

def _daily_validator(tool_name: str, bot: str) -> tuple[str, str, tuple[str, ...]] | None:
    """Return the displayed check, module and flags for strategies with daily data."""
    if tool_name == "selftest":
        return None
    if bot == "TREND":
        if tool_name == "optimizer":
            return "Trend robustness sweep", "tools.trend_check", ("--sweep",)
        return "Trend check", "tools.trend_check", ()
    if bot == "FUTREND":
        return "Leverage scenarios", "tools.trend_leverage_check", ()
    if bot == "CROSS":
        return "Cross-sectional momentum check", "tools.xsec_momentum", ()
    return None


def _layout_tool_choices(row):
    """Wrap the strategy and day selectors at the actual widget scale."""
    buttons = row.winfo_children()
    available = row.winfo_width() / row._get_widget_scaling()
    columns = _action_columns(available, [button.cget("width") for button in buttons])
    for index, button in enumerate(buttons):
        button.grid(row=index // columns, column=index % columns,
                    sticky="w", padx=(0, 8), pady=3)


def run_tool_dialog(app, title: str, tool_name: str, description: str) -> None:
    """Two-phase tool runner:

    1. Config phase: user picks strategy, days, mode
    2. Run phase: subprocess starts and its stdout/stderr is streamed
       live into the dialog (a dedicated reader thread pulls the pipe).
    """
    dlg = ctk.CTkToplevel(app)
    dlg.title(title)
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    # minsize clamped so a short screen can't force it taller than usable area.
    width, height = safe_geometry(dlg, 620, 580, parent=app)
    try:
        dlg.minsize(min(600, width), min(560, height))
    except Exception:
        pass

    # Subprocess state
    proc_state: dict = {
        "proc": None, "reader_thread": None,
        "reader_state": None,
        "buffer": _BoundedToolOutputBuffer(),
        "done": False, "exit_code": None, "stop_reading": False,
        "stopping_proc": None,
    }

    # Reserve wrapping actions before any content consumes the window height.
    btns = AdaptiveActionRow(dlg, fg_color="transparent")
    btns.pack(side="bottom", fill="x", padx=20, pady=16)

    #  PHASE 1: scrollable configuration and introduction
    config_frame = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                        scrollbar_button_color=COLORS["border"])
    config_frame.pack(fill="both", expand=True, padx=24)

    #  Header 
    ctk.CTkLabel(config_frame, text=title,
                  font=ctk.CTkFont(FONT_BODY, 16, "bold"),
                  text_color=COLORS["text"]
                  ).pack(pady=(20, 4), padx=24, anchor="w")
    introduction = ctk.CTkLabel(config_frame, text=description, anchor="w",
                                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                                text_color=COLORS["text_muted"], justify="left", wraplength=460)
    introduction.pack(pady=(0, 16), padx=24, anchor="w", fill="x")

    # Always defined (used by _start_run); the pickers are only shown for
    # tools that actually need a strategy/timeframe. The self-test runs the
    # whole pytest suite and needs neither.
    bot_var = ctk.StringVar(value="TREND")
    days_var = ctk.StringVar(value="30")
    quick_var = ctk.BooleanVar(value=True)

    if tool_name != "selftest":
        from launcher.ui.components.widgets import wrap_label_to_width

        wrap_label_to_width(introduction)
        # Bot selector
        ctk.CTkLabel(config_frame, text="Strategy",
                      font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                      text_color=COLORS["text_muted"]
                      ).pack(pady=(0, 4), anchor="w")

        bot_row = ctk.CTkFrame(config_frame, fg_color="transparent")
        bot_row.pack(fill="x")
        for bot in BOT_ORDER:
            meta = BOT_META[bot]
            ctk.CTkRadioButton(
                bot_row, text=bot, variable=bot_var, value=bot, width=92,
                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                fg_color=meta["accent"], hover_color=meta["accent_dim"],
                text_color=COLORS["text_dim"]
            )
        _layout_tool_choices(bot_row)
        bot_row.bind("<Configure>", lambda _event: _layout_tool_choices(bot_row), add="+")

        # Days
        ctk.CTkLabel(config_frame, text="Historical days",
                      font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                      text_color=COLORS["text_muted"]
                      ).pack(pady=(16, 4), anchor="w")

        days_row = ctk.CTkFrame(config_frame, fg_color="transparent")
        days_row.pack(fill="x")
        days_row.bind("<Configure>", lambda _event: _layout_tool_choices(days_row), add="+")

        if tool_name == "optimizer":
            quick_switch = ctk.CTkSwitch(
                config_frame, text="Quick mode", variable=quick_var,
                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                text_color=COLORS["text_dim"], progress_color=COLORS["aggressive"],
            )

        # Window presets depend on the selected strategy's underlying tool:
        # FUTURES/SPOT run the hourly backtester (short windows are meaningful);
        # TREND/FUTREND/CROSS run daily validators (TREND's SMA200 needs ~200
        # daily bars), so 7-90d would just return "No data". Rebuild the buttons
        # whenever the strategy changes and snap days_var to a valid value.
        _DAY_PRESETS = {"hourly": (["7", "14", "30", "60", "90"], "30"),
                        "daily":  (["365", "730", "1095"], "365")}

        def _select_strategy(*_):
            bot = bot_var.get()
            validator = _daily_validator(tool_name, bot)
            if tool_name == "optimizer":
                if validator:
                    quick_switch.pack_forget()
                else:
                    quick_switch.pack(pady=(16, 8), anchor="w")
            if validator:
                introduction.configure(text=f"{bot} · {validator[0]} using daily data.")
            else:
                introduction.configure(text=description)
            for _w in days_row.winfo_children():
                _w.destroy()
            choices, default = _DAY_PRESETS["daily" if validator else "hourly"]
            if days_var.get() not in choices:
                days_var.set(default)
            for d in choices:
                ctk.CTkRadioButton(
                    days_row, text=f"{d}d", variable=days_var, value=d, width=76,
                    font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                    fg_color=COLORS["purple"], hover_color=COLORS["purple_dim"],
                    text_color=COLORS["text_dim"]
                )
            _layout_tool_choices(days_row)

        _select_strategy()
        bot_var.trace_add("write", _select_strategy)

    #  PHASE 2: output frame (initially hidden) 
    output_frame = ctk.CTkFrame(dlg, fg_color="transparent")
    # not packed yet

    output_header = ctk.CTkFrame(output_frame, fg_color="transparent")
    output_header.pack(fill="x", padx=24, pady=(0, 8))

    run_label_var = ctk.StringVar(value="")
    ctk.CTkLabel(output_header, textvariable=run_label_var,
                  font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                  text_color=COLORS["text_dim"], anchor="w"
                  ).pack(side="left")

    # Live activity spinner
    spinner_var = ctk.StringVar(value="")
    spinner_lbl = ctk.CTkLabel(output_header, textvariable=spinner_var,
                                  font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                                  text_color=COLORS["balanced"])
    spinner_lbl.pack(side="right", padx=(0, 4))

    # Scrollable text output
    log_outer = ctk.CTkFrame(output_frame, fg_color=COLORS["bg"],
                                corner_radius=8,
                                border_width=1, border_color=COLORS["border"])
    log_outer.pack(fill="both", expand=True, padx=24, pady=(0, 8))

    log_text = ctk.CTkTextbox(
        log_outer, fg_color=COLORS["bg"],
        text_color=COLORS["text"],
        font=ctk.CTkFont(app.mono_font, 10),
        wrap="none", corner_radius=8,
        border_width=0,
    )
    log_text.pack(fill="both", expand=True, padx=2, pady=2)
    log_text.configure(state="disabled")

    #  Optimizer progress bar (hidden until first PROGRESS marker) 
    accent = COLORS["balanced"] if tool_name == "backtest" else COLORS["aggressive"]

    progress_frame = ctk.CTkFrame(dlg, fg_color="transparent", height=44)
    progress_frame.pack(fill="x", padx=24, pady=(2, 0))
    progress_frame.pack_propagate(False)

    progress_label = ctk.CTkLabel(
        progress_frame, text="",
        font=ctk.CTkFont(FONT_BODY, 10, "bold"),
        text_color=COLORS["text_dim"],
        anchor="w"
    )
    progress_label.pack(fill="x", pady=(2, 2))

    progress_bar = ctk.CTkProgressBar(
        progress_frame,
        height=10, corner_radius=4,
        fg_color=COLORS["bg"],
        progress_color=accent,
        border_width=0
    )
    progress_bar.set(0)
    # Don't pack initially  appears only when a progress marker arrives
    progress_state = {"shown": False}

    def _update_progress(payload: dict) -> None:
        """Called when a <<<PROGRESS>>>...<<<END>>> marker is parsed."""
        try:
            pct      = float(payload.get("pct", 0))
            done     = int(payload.get("done", 0))
            total    = int(payload.get("total", 1))
            eta_s    = int(payload.get("eta_s", 0))
            best     = payload.get("best")
            elapsed  = int(payload.get("elapsed_s", 0))
            label    = payload.get("label", "Sim")
        except (TypeError, ValueError):
            return

        if not progress_state["shown"]:
            progress_bar.pack(fill="x", pady=(2, 4))
            progress_state["shown"] = True

        progress_bar.set(max(0.0, min(1.0, pct)))

        if eta_s >= 60:
            eta_str = f"{eta_s // 60}m {eta_s % 60:02d}s"
        else:
            eta_str = f"{eta_s}s"

        best_str = ""
        if best is not None:
            try:
                bv = float(best)
                best_str = f"  Best: {bv:+.2f}"
            except (TypeError, ValueError):
                pass

        progress_label.configure(
            text=f"{label}: {done}/{total} ({pct*100:.0f}%)  "
                 f"Elapsed {elapsed}s  ETA {eta_str}{best_str}"
        )

    #  Status 
    status_var = ctk.StringVar(value="")
    status_lbl = ctk.CTkLabel(dlg, textvariable=status_var,
                                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                                text_color=COLORS["warning"])
    status_lbl.pack(pady=(0, 4), padx=24, anchor="w")

    #  Bottom buttons (state-dependent) 
    run_btn = keyboard_button(btns, text=f" {title}",
                               height=36, corner_radius=8, width=180,
                               font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                               fg_color=accent, hover_color=COLORS["panel_hover"],
                               text_color="#ffffff")
    cancel_btn = keyboard_button(btns, text="Cancel",
                                   height=36, corner_radius=8, width=100,
                                   font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                                   fg_color="transparent", hover_color=COLORS["panel_hover"],
                                   text_color=COLORS["text_dim"],
                                   border_width=1, border_color=COLORS["border"],
                                   command=dlg.destroy)

    run_btn.pack(side="right")
    cancel_btn.pack(side="right", padx=(0, 8))

    #  Output formatting / classification 
    log_text._textbox.tag_configure("info",  foreground=COLORS["text"])
    log_text._textbox.tag_configure("good",  foreground=COLORS["success"])
    log_text._textbox.tag_configure("bad",   foreground=COLORS["danger"])
    log_text._textbox.tag_configure("warn",  foreground=COLORS["warning"])
    log_text._textbox.tag_configure("dim",   foreground=COLORS["text_dim"])
    log_text._textbox.tag_configure("hdr",   foreground=COLORS["balanced"])
    # Trophy tags are foreground-colour only (no background/spacing) so
    # they read as text highlights rather than full-width coloured bars.
    log_text._textbox.tag_configure(
        "trophy",
        foreground="#fbbf24",                   # gold
        font=(app.mono_font, 11, "bold"),
    )
    log_text._textbox.tag_configure(
        "trophy_val",
        foreground=COLORS["success"],
        font=(app.mono_font, 10, "bold"),
    )

    def _classify_line(line: str) -> str:
        up = line.upper()
        severity = classify_severity(line)
        if severity in {"error", "critical"}:
            return "bad"
        if severity == "warn":
            return "warn"
        if "BESTE KONFIGURATION" in up:
            return "trophy"
        if any(t in line for t in ("Avg Netto:", "Konsistenz:", "Folds:",
                                      "Vollperiode:")) and "BESTE" not in up:
            return "trophy_val"
        if any(t in up for t in ("ROBUST", "WIN", "PROFIT")):
            return "good"
        if "===" in line:
            return "hdr"
        return "info"

    parse_state: dict = {
        "best_config": None,
        "run_generation": 0,
        "output_complete": False,
        "expected_strategy": None,
        "apply_expectations": None,
    }

    def _append_line(line: str) -> None:
        """Append a line to the log. Filters out machine markers."""
        # Progress marker  update bar, don't render line
        if "<<<PROGRESS>>>" in line and "<<<END>>>" in line:
            try:
                payload = line.split("<<<PROGRESS>>>", 1)[1]
                payload = payload.split("<<<END>>>", 1)[0]
                import json as _json
                data = _json.loads(payload)
                dlg.after(0, lambda d=data: _update_progress(d))
            except Exception:
                pass
            return

        # Stdout cannot supply the promotion artifact required for Apply.
        if OPTIMIZER_BEST_CONFIG_START in line:
            parse_state["best_config"] = None
            return

        tag = _classify_line(line)
        log_text.configure(state="normal")
        log_text._textbox.insert("end", line + "\n", tag)
        # Cap optimizer log at 2200 lines so a 30k-combination FULL_SPACE
        # run doesn't choke the UI thread.
        try:
            line_count = int(log_text._textbox.index("end-1c").split(".")[0])
            if line_count > 2200:
                log_text._textbox.delete("1.0", f"{line_count - 2000}.0")
        except Exception:
            pass
        log_text.configure(state="disabled")
        log_text.see("end")

    #  Apply-best-config button (appears when optimizer finishes) 
    apply_btn_ref: dict = {"btn": None}
    promotion_timer = None

    def _read_promotion_async(source, strategy, complete):
        nonlocal promotion_timer
        result = queue.SimpleQueue()

        def read():
            try:
                cfg = optimizer_config_from_promotion_artifact(source, expected_strategy=strategy)
            except Exception as exc:
                result.put((None, exc))
            else:
                result.put((cfg, None))

        def poll():
            nonlocal promotion_timer
            try:
                cfg, error = result.get_nowait()
            except queue.Empty:
                if worker.is_alive():
                    promotion_timer = dlg.after(25, poll)
                    return
                try:
                    cfg, error = result.get_nowait()
                except queue.Empty:
                    cfg, error = None, RuntimeError("Promotion verification did not finish")
            promotion_timer = None
            complete(cfg, error)

        worker = threading.Thread(target=read, name="optimizer-promotion-read", daemon=True)
        try:
            worker.start()
        except Exception as exc:
            if thread_definitely_never_started(worker):
                complete(None, exc)
                return
        promotion_timer = dlg.after(25, poll)

    def _cancel_promotion_poll(event):
        if event.widget is dlg and promotion_timer is not None:
            dlg.after_cancel(promotion_timer)

    def _invalidate_promotion_on_strategy_change(*_):
        expected = parse_state.get("expected_strategy")
        if (promotion_timer is not None or parse_state.get("best_config") is not None) and expected != bot_var.get():
            if not reset_optimizer_apply_run_state(parse_state, apply_btn_ref):
                # The callback also checks the generation if Tk could not remove the widget.
                parse_state["run_generation"] += 1
            status_var.set(" Load a promotion artifact for the selected strategy.")
            status_lbl.configure(text_color=COLORS["warning"])

    if tool_name == "optimizer":
        dlg.bind("<Destroy>", _cancel_promotion_poll, add="+")
        bot_var.trace_add("write", _invalidate_promotion_on_strategy_change)

    def _show_apply_button(run_generation: int) -> bool:
        if run_generation != parse_state.get("run_generation"):
            return False
        if apply_btn_ref["btn"] is not None:
            return False
        cfg = parse_state.get("best_config")
        if not cfg or not parse_state.get("promotion_source") or cfg.get("strategy") != bot_var.get():
            return False
        if optimizer_promotion_reasons(cfg):
            return False
        try:
            optimizer_apply_provenance(cfg)
        except ValueError:
            return False
        if not isinstance(parse_state.get("apply_expectations"), dict):
            return False

        try:
            apply_btn = keyboard_button(
                btns,
                text=f" Apply best config to {cfg.get('strategy', '?')}",
                height=36, corner_radius=8, width=260,
                font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                fg_color=COLORS["success"], hover_color="#0d9b6c",
                text_color="#ffffff",
                command=lambda: _request_optimizer_apply(run_generation, apply_btn)
            )
            apply_btn_ref["btn"] = apply_btn
            apply_btn.pack(side="left", padx=(0, 8))
        except Exception:
            return False
        return True

    def _request_optimizer_apply(run_generation: int, button):
        if (promotion_timer is not None or run_generation != parse_state.get("run_generation")
                or button is not apply_btn_ref.get("btn")):
            return
        cfg = parse_state.get("best_config")
        source = parse_state.get("promotion_source")
        strategy = bot_var.get()
        if not isinstance(cfg, dict) or not source or cfg.get("strategy") != strategy:
            return
        provenance = optimizer_apply_provenance(cfg)
        button.configure(state="disabled")
        status_var.set(" Verifying promotion evidence…")
        status_lbl.configure(text_color=COLORS["warning"])

        def finish(verified, error):
            if (run_generation != parse_state.get("run_generation") or bot_var.get() != strategy
                    or button is not apply_btn_ref.get("btn") or cfg is not parse_state.get("best_config")):
                return
            if error is None and (verified != cfg or optimizer_apply_provenance(verified) != provenance):
                error = ValueError("Promotion evidence changed after import. Load the artifact again.")
            if error is not None:
                if not reset_optimizer_apply_run_state(parse_state, apply_btn_ref):
                    parse_state["best_config"] = None
                status_var.set(f" Promotion artifact rejected: {error}")
                status_lbl.configure(text_color=COLORS["danger"])
                return
            button.configure(state="normal")
            _apply_best_config(verified)

        _read_promotion_async(source, strategy, finish)

    def _apply_best_config(cfg: dict):
        """Promote the optimizer's best config into ``app.config``."""
        strategy = cfg.get("strategy")
        if not strategy or strategy not in app.config:
            status_var.set(f" Unknown strategy: {strategy}")
            status_lbl.configure(text_color=COLORS["danger"])
            return

        # The momentum keys below (MIN_PUMP/RSI_MAX/) are NOT read by the live
        # TREND bot  it trades the SMA-ensemble (TREND_SMA_*/TREND_VOTE_*).
        # Refuse to write them so a stray marker can't corrupt the TREND config.
        if strategy == "TREND":
            status_var.set(" TREND tunes via tools.trend_check (SMA-ensemble); "
                           "momentum params don't apply.")
            status_lbl.configure(text_color=COLORS["danger"])
            return

        try:
            applied = apply_optimizer_best_config_to_app(
                app,
                strategy,
                cfg,
                expected_section_values=parse_state.get("apply_expectations"),
            )
        except _OptimizerApplyBusy as exc:
            status_var.set(f" {exc}. Apply again when it finishes.")
            status_lbl.configure(text_color=COLORS["warning"])
            return
        except Exception as exc:
            stale_conflict = isinstance(exc, ConfigMergeConflict)
            try:
                _restore_optimizer_apply_targets_from_disk(app, strategy)
            except Exception:
                pass
            if stale_conflict:
                reset_optimizer_apply_run_state(parse_state, apply_btn_ref)
            status_var.set(f" Config rejected for {strategy}: {exc}")
            status_lbl.configure(text_color=COLORS["danger"])
            _append_line("")
            _append_line(f" Configuration rejected for {strategy}: {exc}")
            return
        if not applied:
            status_var.set(f" No optimizer parameters to apply for {strategy}.")
            status_lbl.configure(text_color=COLORS["danger"])
            _append_line("")
            _append_line(f" No optimizer parameters to apply for {strategy}.")
            return
        status_var.set(f" Applied {len(applied)} parameter(s) to {strategy}. "
                        f"Restart bot to activate.")
        status_lbl.configure(text_color=COLORS["success"])

        _append_line("")
        _append_line(f" Configuration applied to {strategy} bot:")
        for a in applied:
            _append_line(f"    {a}")
        _append_line(f"  Restart the {strategy} bot to use the new parameters.")

        parse_state["best_config"] = None
        try:
            apply_btn_ref["btn"].configure(state="disabled",
                                              text=" Applied")
        except Exception:
            pass

    def _import_promotion_artifact() -> None:
        """Stage a verified file; config still changes only on the Apply click."""
        if tool_name != "optimizer":
            return
        if promotion_timer is not None:
            return
        if _owned_process_is_active(proc_state.get("proc")):
            status_var.set(" Stop the running optimizer before importing evidence")
            status_lbl.configure(text_color=COLORS["danger"])
            return
        from tkinter import filedialog

        selected = filedialog.askopenfilename(
            parent=dlg,
            title="Load promotion artifact",
            filetypes=(("Promotion JSON", "*.json"), ("All files", "*.*")),
        )
        if (not selected or promotion_timer is not None
                or _owned_process_is_active(proc_state.get("proc"))):
            return
        expected_strategy = bot_var.get()
        generation = parse_state["run_generation"]
        status_var.set(" Verifying promotion evidence…")
        status_lbl.configure(text_color=COLORS["warning"])

        def finish(cfg, error):
            if generation != parse_state.get("run_generation") or expected_strategy != bot_var.get():
                return
            try:
                if error is not None:
                    raise error
                updates, _applied = optimizer_best_config_updates(cfg)
                if not updates:
                    raise ValueError("promotion artifact contains no applicable parameters")
                expectations = capture_config_merge_expectations({cfg["strategy"]: updates})
            except Exception as exc:
                status_var.set(f" Promotion artifact rejected: {exc}")
                status_lbl.configure(text_color=COLORS["danger"])
                return
            if not reset_optimizer_apply_run_state(parse_state, apply_btn_ref):
                status_var.set(" Cannot invalidate the previous optimizer result")
                status_lbl.configure(text_color=COLORS["danger"])
                return
            parse_state["best_config"] = cfg
            parse_state["promotion_source"] = selected
            parse_state["expected_strategy"] = cfg["strategy"]
            parse_state["output_complete"] = True
            parse_state["apply_expectations"] = expectations
            if not _show_apply_button(parse_state["run_generation"]):
                reset_optimizer_apply_run_state(parse_state, apply_btn_ref)
                status_var.set(" Cannot safely publish the verified promotion")
                status_lbl.configure(text_color=COLORS["danger"])
                return
            status_var.set(f" Promotion verified for {cfg['strategy']}; review and Apply manually")
            status_lbl.configure(text_color=COLORS["success"])

        _read_promotion_async(selected, expected_strategy, finish)

    if tool_name == "optimizer":
        import_promotion_btn = keyboard_button(
            btns,
            text="Load promotion artifact",
            height=36,
            corner_radius=8,
            width=190,
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            fg_color="transparent",
            hover_color=COLORS["panel_hover"],
            text_color=COLORS["text"],
            border_width=1,
            border_color=COLORS["border"],
            command=_import_promotion_artifact,
        )
        import_promotion_btn.pack(side="left", padx=(0, 8))

    #  Subprocess output reader thread 
    def _read_stdout(proc, run_generation, reader_state):
        # Pattern to detect the terminal-style progress bar emitted by the
        # optimizer on stderr (which is merged into stdout via stderr=STDOUT).
        # Example: "  Optimize [] 45/648 (7%) ETA 3s Best: +-1.99"
        # The structured <<<PROGRESS>>> marker already drives the in-UI bar,
        # so the raw stderr bar is just noise in the log.
        _PROGRESS_BAR_RE = re.compile(
            r"^\s*\w+\s*\[[\u2588\u2591#=\->\s]+\]\s+\d+/\d+\s+\(\d+%\)"
        )
        framer = _DelimitedByteFramer()
        normal_eof = False

        def _append_raw_output(raw: bytes) -> None:
            if not raw:
                return
            try:
                line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            except Exception:
                line = str(raw)
            line = re.sub(r'\x1b\[[0-9;]*m', '', line)
            if not line.strip() or _PROGRESS_BAR_RE.match(line):
                return
            reader_state["buffer"].append(line)

        try:
            # When the optimizer uses '\r' to repaint the same line, readline
            # will block until the next '\n'. Split on \r too so we can
            # discard the in-progress bar frames quickly.
            while True:
                chunk = proc.stdout.read(256)
                if not chunk:
                    normal_eof = True
                    break
                if reader_state["stop_reading"]:
                    break
                for raw in framer.feed(chunk):
                    _append_raw_output(raw)
        except Exception as e:
            reader_state["buffer"].append(f"[Reader-Error] {e}")
        finally:
            for raw in framer.finish():
                _append_raw_output(raw)
            try:
                reader_state["exit_code"] = proc.wait()
            except Exception:
                reader_state["exit_code"] = -1
            reader_state["output_complete"] = bool(
                normal_eof and not reader_state["stop_reading"]
            )
            if not _process_is_alive(proc):
                try:
                    registry = getattr(app, "tool_processes", None)
                    if registry is not None:
                        registry.unregister(proc)
                except Exception:
                    pass

    def _reader_main(reader_state):
        reader_state["entered"].set()
        fatal_error = None
        try:
            _read_stdout(
                reader_state["proc"],
                reader_state["run_generation"],
                reader_state,
            )
        except BaseException as exc:
            fatal_error = exc
            reader_state["fatal_error"] = exc
            raise
        finally:
            if fatal_error is not None:
                try:
                    reader_state["buffer"].append(
                        "[Reader-Fatal] "
                        f"{type(fatal_error).__name__}: {fatal_error}"
                    )
                except BaseException:
                    pass
            # Publish completion only while this exact reader generation is
            # still current.  An old reader can therefore never complete or
            # overwrite a successor run (including after LaunchThenRaise).
            if proc_state.get("reader_state") is reader_state:
                proc_state["exit_code"] = reader_state["exit_code"]
                if parse_state.get("run_generation") == reader_state["run_generation"]:
                    parse_state["output_complete"] = reader_state[
                        "output_complete"
                    ]
                proc_state["done"] = True
            reader_state["done"].set()

    #  UI tick: poll the buffer every 120ms 
    spinner_chars = ["  ", "  ", "  ", "  "]
    spinner_idx = [0]

    def _process_is_alive(proc) -> bool:
        if proc is None:
            return False
        try:
            return proc.poll() is None
        except Exception:
            return True

    def _owned_process_is_active(proc) -> bool:
        if _process_is_alive(proc):
            return True
        if proc is None:
            return False
        registry = getattr(app, "tool_processes", None)
        snapshot = getattr(registry, "snapshot", None)
        if not callable(snapshot):
            return registry is not None
        try:
            return any(candidate is proc for candidate in snapshot())
        except Exception:
            return True

    def _stop_owned_process(proc) -> bool:
        registry = getattr(app, "tool_processes", None)
        stopped = False
        if registry is not None:
            try:
                stopped = registry.stop(proc) is True
            except Exception:
                pass
        if not stopped:
            try:
                stopped = stop_tool_processes([proc]) is True
            except Exception:
                pass
        return stopped and not _process_is_alive(proc)

    def _mark_process_survivor() -> None:
        status_var.set(" Process could not be stopped; launcher still owns it")
        status_lbl.configure(text_color=COLORS["danger"])
        run_btn.configure(
            text=" Process still running",
            state="disabled",
            command=lambda: None,
        )
        cancel_btn.configure(
            text="Close",
            fg_color="transparent",
            text_color=COLORS["text_dim"],
            command=_on_close,
        )

    def _mark_process_survivor_if_open(proc) -> None:
        try:
            if (
                dlg.winfo_exists()
                and proc_state.get("proc") is proc
                and _owned_process_is_active(proc)
            ):
                _mark_process_survivor()
        except Exception:
            pass

    def _ui_tick():
        reader_state = proc_state.get("reader_state")
        if (
            reader_state is not None
            and reader_state.get("start_uncertain")
            and not reader_state["entered"].is_set()
            and not reader_state["done"].is_set()
        ):
            _mark_process_survivor()
            return
        # Cap at 100 lines per tick so the Tk main thread isn't blocked
        # for seconds when the optimizer dumps 10,000+ lines at once.
        buf = proc_state["buffer"]
        keep_polling = _drain_tool_output_batch(
            buf,
            _append_line,
            done=bool(proc_state["done"]),
        )

        if keep_polling:
            if not proc_state["done"]:
                spinner_idx[0] = (spinner_idx[0] + 1) % len(spinner_chars)
                spinner_var.set(spinner_chars[spinner_idx[0]])
            dlg.after(0 if proc_state["done"] else 120, _ui_tick)
        else:
            if _owned_process_is_active(proc_state.get("proc")):
                _mark_process_survivor()
                return
            ec = proc_state["exit_code"]
            published = finalize_optimizer_apply_run(
                parse_state,
                apply_btn_ref,
                ec,
                _show_apply_button,
            )
            if ec == 0:
                spinner_var.set("")
                spinner_lbl.configure(text_color=COLORS["success"])
                if published:
                    status_var.set(" Completed  best config available below")
                else:
                    status_var.set(" Completed successfully")
                status_lbl.configure(text_color=COLORS["success"])
            else:
                spinner_var.set("")
                spinner_lbl.configure(text_color=COLORS["danger"])
                status_var.set(f" Exited with code {ec} (see log above)")
                status_lbl.configure(text_color=COLORS["danger"])

            try:
                cancel_btn.configure(text="Close",
                                      fg_color="transparent",
                                      text_color=COLORS["text_dim"],
                                      command=_on_close)
            except Exception:
                pass

            try:
                run_btn.configure(text=" Run Again",
                                   state="normal",
                                   command=_start_run)
            except Exception:
                pass

            try:
                withdrawn = str(dlg.state()).strip().lower() == "withdrawn"
            except Exception:
                withdrawn = False
            if withdrawn:
                dlg.destroy()

    def _hide_dialog() -> None:
        try:
            dlg.grab_release()
        except Exception as exc:
            status_var.set(f" Cannot hide dialog: {exc}")
            status_lbl.configure(text_color=COLORS["danger"])
            return
        try:
            dlg.withdraw()
        except Exception as exc:
            try:
                dlg.grab_set()
            except Exception:
                pass
            status_var.set(f" Cannot hide dialog: {exc}")
            status_lbl.configure(text_color=COLORS["danger"])

    #  Stop button: hard-kill the subprocess 
    def _stop_subprocess():
        """Stop the running subprocess without blocking the UI.

        Terminate, bounded-wait, kill if needed, and reap in a background
        thread. Streams are closed only after process exit so a reader holding
        the buffered-pipe lock cannot make shutdown itself unbounded.
        """
        import threading as _threading

        proc = proc_state.get("proc")
        if proc is not None and proc_state.get("stopping_proc") is proc:
            return True
        proc_state["stop_reading"] = True
        reader_state = proc_state.get("reader_state")
        if reader_state is not None:
            reader_state["stop_reading"] = True
        if proc is not None:
            proc_state["stopping_proc"] = proc
            reap_entered = _threading.Event()

            def _reap():
                reap_entered.set()
                if not _stop_owned_process(proc):
                    try:
                        _post_ui(
                            app,
                            lambda stopped_proc=proc: (
                                _mark_process_survivor_if_open(stopped_proc)
                            ),
                        )
                    except Exception:
                        pass

            reaper = _threading.Thread(
                target=_reap,
                daemon=True,
                name="proc-reap",
            )
            try:
                reaper.start()
            except Exception:
                if reap_entered.is_set():
                    pass
                elif thread_definitely_never_started(reaper):
                    if not _stop_owned_process(proc):
                        _mark_process_survivor()
                        return False
                else:
                    _mark_process_survivor()
                    return False

            status_var.set("Stopping process...")
        else:
            status_var.set("Stopped by user")
        return True

    #  Start function: fired on Run click 
    def _start_run():
        previous_reader = proc_state.get("reader_state")
        if (
            previous_reader is not None
            and not previous_reader["done"].is_set()
        ):
            status_var.set(" Previous output reader is still owned")
            status_lbl.configure(text_color=COLORS["danger"])
            return
        if _owned_process_is_active(proc_state.get("proc")):
            _mark_process_survivor()
            return

        if proc_state.get("reader_state") is previous_reader:
            proc_state["reader_state"] = None
            proc_state["reader_thread"] = None

        bot = bot_var.get()
        days = days_var.get()

        if not reset_optimizer_apply_run_state(parse_state, apply_btn_ref):
            status_var.set(" Cannot invalidate the previous optimizer result")
            status_lbl.configure(text_color=COLORS["danger"])
            return
        parse_state["expected_strategy"] = (
            bot if tool_name == "optimizer" else None
        )
        run_generation = parse_state["run_generation"]

        # Phase switch: hide config, show output
        config_frame.pack_forget()
        output_frame.pack(fill="both", expand=True, padx=0, pady=(0, 0))

        # Enlarge window so the log has room (clamped to usable screen)
        safe_geometry(dlg, 780, 680, parent=app)

        validator = _daily_validator(tool_name, bot)
        quick = tool_name == "optimizer" and not validator and quick_var.get()
        if tool_name == "selftest":
            run_label_var.set("Self-Test  invariant suite or package smoke")
        else:
            run_name = validator[0] if validator else tool_name.title()
            run_label_var.set(f"{run_name}  {bot}  {days}d{' (Quick)' if quick else ''}")

        # Clear any previous log
        log_text.configure(state="normal")
        log_text._textbox.delete("1.0", "end")
        log_text.configure(state="disabled")
        if tool_name == "selftest":
            _append_line("Running self-test...")
            _append_line(
                "Full invariant suite when tests are installed; "
                "otherwise package integrity smoke. Live output below:"
            )
        else:
            _append_line(f"Starting {run_name} for {bot} on {days} days of data...")
            _append_line("This may take a few minutes. Live output below:")
        _append_line("" * 60)

        # State reset
        proc_state["proc"] = None
        proc_state["buffer"] = _BoundedToolOutputBuffer()
        proc_state["done"] = False
        proc_state["exit_code"] = None
        proc_state["stop_reading"] = False
        proc_state["stopping_proc"] = None

        # Run button  Stop button
        run_btn.configure(text=" Stop", fg_color="transparent",
                            text_color=COLORS["danger"],
                            border_width=1, border_color=COLORS["danger"],
                            command=_stop_subprocess)
        cancel_btn.configure(text="Hide (keeps running)",
                              command=_hide_dialog)

        proc = None
        try:
            env = os.environ.copy()
            env["PYTHONIOENCODING"] = "utf-8"
            env["PYTHONUTF8"]       = "1"
            env["PYTHONUNBUFFERED"] = "1"  # required for live output

            base_cmd = [
                _get_python_exe(),
                "-u",
                "-X",
                tool_root_xoption(PROJECT_ROOT),
                "-m",
            ]
            if tool_name == "selftest":
                cmd = [*base_cmd, "tools.selftest"]
            elif validator:
                _, module, flags = validator
                cmd = [*base_cmd, module, days, *flags]
            elif tool_name == "backtest":
                cmd = [*base_cmd, "tools.backtester", bot, days]
                # Read current parameters from bot_config.json and pass
                # as CLI args so the backtest reflects what the user saved.
                # Without this, backtester falls back to STRATEGY_DEFAULTS
                # (hardcoded values) regardless of what's set in the UI.
                try:
                    _b = _read_tool_bot_config(bot)
                    cmd += _backtest_config_cli_args(_b)
                    if bot == "FUTURES":
                        cmd += ["--funding", str(_futures_funding_8h(_b))]
                except Exception as _e:
                    _append_line(f"[WARN] bot_config.json nicht gelesen: {_e}  nutze Defaults")
            else:
                cmd = [*base_cmd, "tools.optimizer", bot, days]
                if quick:
                    cmd.append("--quick")
                if bot == "FUTURES":
                    try:
                        _b = _read_tool_bot_config(bot)
                    except Exception:
                        _b = {}
                    cmd += ["--funding", str(_futures_funding_8h(_b))]

            kw = subprocess_no_window_kwargs()

            registry = getattr(app, "tool_processes", None)
            proc = start_registered_tool_process(
                registry,
                cmd,
                root=PROJECT_ROOT,
                cwd=PROJECT_ROOT,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,  # merged
                # bufsize=-1: Python 3.13 raises RuntimeWarning for bufsize=1
                # on binary pipes. The subprocess uses -u (unbuffered) so
                # output is flushed immediately regardless of bufsize.
                bufsize=-1,
                **kw,
            )
            proc_state["proc"] = proc

            reader_state = {
                "proc": proc,
                "run_generation": run_generation,
                "buffer": proc_state["buffer"],
                "thread": None,
                "entered": threading.Event(),
                "done": threading.Event(),
                "stop_reading": False,
                "exit_code": None,
                "output_complete": False,
                "fatal_error": None,
                "start_uncertain": False,
            }
            reader = threading.Thread(
                target=_reader_main,
                args=(reader_state,),
                daemon=True,
            )
            reader_state["thread"] = reader
            # Ownership is visible before start(): a custom start() may launch
            # the target and then raise, so post-start publication is unsafe.
            proc_state["reader_state"] = reader_state
            proc_state["reader_thread"] = reader
            try:
                reader.start()
            except BaseException as start_error:
                if (
                    thread_definitely_never_started(reader)
                    and proc_state.get("reader_state") is reader_state
                ):
                    proc_state["reader_state"] = None
                    proc_state["reader_thread"] = None
                    reader_state["done"].set()
                    raise
                reader_state["start_uncertain"] = True
                if not isinstance(start_error, Exception):
                    raise
                reader_state["buffer"].append(
                    "[Reader-Start-Uncertain] "
                    f"{type(start_error).__name__}: {start_error}"
                )

            dlg.after(100, _ui_tick)

            status_var.set("")
        except BaseException as e:
            proc = proc or proc_state.get("proc")
            stopped = False
            cleanup_error = None
            try:
                stopped = proc is None
                if proc is not None:
                    stopped = _stop_owned_process(proc)
            except BaseException as exc:
                cleanup_error = exc
            if cleanup_error is not None:
                try:
                    e.add_note(
                        "tool process cleanup after reader-start failure: "
                        f"{type(cleanup_error).__name__}: {cleanup_error}"
                    )
                except BaseException:
                    pass
            if not isinstance(e, Exception):
                # Preserve fatal control-flow after the already-spawned child
                # has either stopped or remains explicitly registry-owned.
                raise
            _append_line(f"[ERROR] Failed to start subprocess: {e}")
            status_var.set(f" Failed: {e}")
            status_lbl.configure(text_color=COLORS["danger"])
            proc_state["exit_code"] = -1
            if stopped:
                proc_state["done"] = True
                dlg.after(0, _ui_tick)
            else:
                proc_state["done"] = False
                _mark_process_survivor()

    run_btn.configure(command=_start_run)

    # Cleanup on dialog close: kill the subprocess
    def _on_close():
        try:
            _stop_subprocess()
        finally:
            dlg.destroy()
    dlg.protocol("WM_DELETE_WINDOW", _on_close)
