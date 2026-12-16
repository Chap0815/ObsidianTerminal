"""
launcher.ui.app  the slimmed-down ObsidianApp main window.

The heavy lifting (bot lifecycle, position queries, log severity
classification, all dialogs) has been extracted to dedicated modules
under :mod:`launcher.core`, :mod:`launcher.ui.dialogs`, and
:mod:`launcher.ui.logging_panel`. The methods that remain on the class
are limited to UI construction, the periodic ``_refresh`` loop, and a
handful of pure-UI helpers. Methods that were extracted survive only as
thin shims so the dozens of internal call-sites (``self._start_bot``,
``self._get_open_futures_positions`` etc.) keep working without
touching the caller methods.
"""
# ruff: noqa: E402  # compatibility helpers intentionally precede modular imports

from __future__ import annotations

import json
import math
import os
import queue
import re
import socket
import subprocess
import sys
import threading
import time
import tkinter as tk
import webbrowser
from contextlib import suppress
from datetime import datetime
from pathlib import Path

import customtkinter as ctk
import requests as _req

from bot_utils.atomic_publish import atomic_write_bytes
from bot_utils.config import _read_config_json
from bot_utils.runtime_threads import thread_definitely_never_started
from bot_utils.subprocess_capture import run_bounded_capture
from core.version import APP_NAME, APP_VERSION

try:
    import psutil  # noqa: F401  (used inside _refresh via HAS_PSUTIL)
except ImportError:
    pass


def _ui_finite_float(value, default: float | None = 0.0) -> float | None:
    if isinstance(value, bool):
        return default
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return parsed if math.isfinite(parsed) else default


def _ui_pnl_presentation(value, suffix: str = "", *, unavailable: str = "OFFEN") -> tuple[str, str]:
    amount = _ui_finite_float(value, default=None)
    if amount is None:
        return unavailable, COLORS["warning"]
    color = (COLORS["success"] if amount > 0 else
             COLORS["danger"] if amount < 0 else COLORS["text_dim"])
    return f"{amount:+.2f}{suffix}", color


def _ui_today_presentation(bot: str, stats: dict, cache: dict) -> tuple[str, str]:
    text, color = _ui_pnl_presentation(stats.get("today_pnl"))
    modes = cache.get("mode_is_sim")
    if (bot == "FUTREND" and cache.get("futrend_mode_source") == "owned_runtime"
            and isinstance(modes, dict) and modes.get("FUTREND") is False):
        # A midnight can occur after get_all, before this actual widget paint.
        try:
            from launcher.core.metrics_service import _metrics_day_bounds
            read_day = stats.get("today_day")
            current = type(read_day) is str and read_day == _metrics_day_bounds()[0]
        except Exception:
            current = False
        if not current:
            return "OFFEN / OFFEN POS", COLORS["warning"]
        count = stats.get("today_cnt")
        count_text = str(count) if type(count) is int and count >= 0 else "OFFEN"
        return f"{text} / {count_text} POS", color
    return text, color


def _ui_observed_day_caption(bot: str, stats: dict, cache: dict) -> str:
    """A visible witnessed subset; never substitute it for economic TODAY."""
    modes = cache.get("mode_is_sim")
    if (bot != "FUTREND" or cache.get("futrend_mode_source") != "owned_runtime"
            or not isinstance(modes, dict) or modes.get("FUTREND") is not False):
        return ""
    value = stats.get("observed_day")
    if value is None:
        return ""
    try:
        from datetime import datetime, timezone
        from launcher.core.metrics_service import _metrics_day_bounds
        from trading.futrend_closed_consumer_adapter_v1 import validate_futrend_observed_ui_day_v1
        from trading.funding_allocation_v3_r1 import rational
        validate_futrend_observed_ui_day_v1(value, day=_metrics_day_bounds()[0])
        if value["status"] == "unavailable_legacy":
            return ""
        if value["status"] == "no_observed_components":
            return "Keine bezeugten Teilbeträge"
        exact = rational(value["known_total_exact"])
        amount = value["known_total_usdt"]
        if exact and abs(exact) * 200 < 1:
            number = ("+" if exact > 0 else "-") + "<0.01"
        else:
            number = f"{amount:+.2f}" if abs(amount) < 1e9 else f"{amount:+.8g}"
        observed = datetime.fromtimestamp(value["worker_observed_interval_ms"][1] / 1000,
            tz=timezone.utc).strftime("%H:%M UTC")
        return f"Erfasste Teilbeträge: {number} USDT\nbeobachtet um {observed}"
    except Exception:
        return ""


def _ui_pnl_total(stats: list[dict], key: str) -> float | None:
    if not stats:
        return None
    amounts = [_ui_finite_float(row.get(key), default=None) for row in stats]
    if any(amount is None for amount in amounts):
        return None
    try:
        total = math.fsum(amounts)
    except (OverflowError, ValueError):
        return None
    return total if math.isfinite(total) else None


def _ui_position_total(stats: list[dict]) -> int | None:
    counts = [row.get("total") for row in stats]
    if not counts or any(type(value) is not int or value < 0 for value in counts):
        return None
    return sum(counts)


def _ui_weighted_win_rate(stats: list[dict]) -> float | None:
    count = _ui_position_total(stats)
    if not count:
        return None
    terms = []
    for row in stats:
        if row["total"] == 0:
            continue
        rate = _ui_finite_float(row.get("wr"), default=None)
        if rate is None or not 0 <= rate <= 100:
            return None
        terms.append(rate * (row["total"] / count))
    return math.fsum(terms)


def _ui_nonnegative_int(value, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    try:
        parsed = int(float(value))
    except (TypeError, ValueError, OverflowError):
        return default
    return parsed if parsed >= 0 else default


def _read_ui_configured_model(default: str) -> str:
    try:
        if not os.path.exists(CONFIG_FILE):
            return default
        config = _read_config_json(CONFIG_FILE)
        raw_model = config.get("LLM_MODEL") if isinstance(config, dict) else None
        if not isinstance(raw_model, str):
            return default
        model = raw_model.strip()
        return model if 0 < len(model) <= 256 else default
    except Exception:
        return default

# Modular launcher imports
from launcher.config.settings import (
    BOT_META,
    BOT_ORDER,
    COLORS,
    CONFIG_FILE,
    DB_PATH,
    DEFAULT_CONFIG,
    FONT_BODY,
    OLLAMA_URL,
    PARAM_DEFS_FUTURES,
    PARAM_DEFS_SPOT,
    PROJECT_ROOT,
    _get_python_exe,
    _get_pythonw_exe,
    _safe_mono_font,
    _safe_display_font,
    effective_default_config,
    load_config,
    save_config_merge,
    subprocess_no_window_kwargs,
)
from launcher.tool_processes import ToolProcessRegistry, stop_tool_processes
from launcher.ui.concurrency import CriticalWorkerRegistry

_ERROR_LOG_VIEW_MAX_BYTES = 1024 * 1024
_UPDATE_CHECK_CAPTURE_MAX_BYTES = 256 * 1024
_UI_DISPATCH_QUEUE_MAX = 4096


def _windows_process_name_snapshot() -> dict[int, str]:
    """Read executable names without opening individual process handles."""
    import ctypes
    from ctypes import wintypes

    class ProcessEntry32W(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ProcessID", wintypes.DWORD),
            ("th32DefaultHeapID", ctypes.c_size_t),
            ("th32ModuleID", wintypes.DWORD),
            ("cntThreads", wintypes.DWORD),
            ("th32ParentProcessID", wintypes.DWORD),
            ("pcPriClassBase", wintypes.LONG),
            ("dwFlags", wintypes.DWORD),
            ("szExeFile", wintypes.WCHAR * 260),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel32.CreateToolhelp32Snapshot
    create.argtypes = [wintypes.DWORD, wintypes.DWORD]
    create.restype = wintypes.HANDLE
    first = kernel32.Process32FirstW
    next_entry = kernel32.Process32NextW
    for function in (first, next_entry):
        function.argtypes = [wintypes.HANDLE, ctypes.POINTER(ProcessEntry32W)]
        function.restype = wintypes.BOOL
    close = kernel32.CloseHandle
    close.argtypes = [wintypes.HANDLE]
    close.restype = wintypes.BOOL

    handle = create(0x00000002, 0)  # TH32CS_SNAPPROCESS
    if handle is None or handle == ctypes.c_void_p(-1).value:
        raise OSError(ctypes.get_last_error(), "process name snapshot unavailable")
    try:
        entry = ProcessEntry32W()
        entry.dwSize = ctypes.sizeof(entry)
        if not first(handle, ctypes.byref(entry)):
            raise OSError(ctypes.get_last_error(), "process name snapshot first failed")
        names: dict[int, str] = {}
        while True:
            pid = int(entry.th32ProcessID)
            if pid in names:
                raise RuntimeError("duplicate PID in process name snapshot")
            names[pid] = str(entry.szExeFile)
            if not next_entry(handle, ctypes.byref(entry)):
                error = ctypes.get_last_error()
                if error != 18:  # ERROR_NO_MORE_FILES is the only complete end.
                    raise OSError(error, "process name snapshot next failed")
                return names
    finally:
        if not close(handle):
            raise OSError(ctypes.get_last_error(), "process name snapshot close failed")


class _IncompleteBotProcessScan(RuntimeError):
    """A fresh inventory may resolve an otherwise ambiguous process scan."""

    def __init__(self, message, *, can_close_idle_launcher=False,
                 inventory=None, bracketed_pids=frozenset()):
        super().__init__(message)
        self.can_close_idle_launcher = can_close_idle_launcher
        self.inventory = inventory or {}
        self.bracketed_pids = bracketed_pids
        self.confirmed_bots = frozenset()
        self.external = None


def _scan_active_bot_processes(
    *,
    process_iter=None,
    current_pid: int | None = None,
    snapshot_provider=None,
    include_pids: bool = False,
) -> dict[str, dict]:
    """Return bot processes in this runtime root or fail closed.

    Runtime-status files are telemetry, not proof that no process exists. A
    complete OS process scan is therefore required before lifecycle actions may
    conclude that the bot set is empty. An unreadable Python process whose
    identity could be one of ours makes that proof incomplete.
    """
    if process_iter is None and snapshot_provider is None and os.name == "nt":
        snapshot_provider = _windows_process_name_snapshot
    if process_iter is None:
        try:
            import psutil  # type: ignore
        except Exception as exc:
            raise RuntimeError("bot process scan unavailable") from exc
        process_iter = psutil.process_iter

    from core.process_identity import cmdline_bot_match_kind

    def canonical_path(path) -> str:
        return os.path.normcase(
            os.path.realpath(os.path.abspath(str(path)))
        )

    try:
        expected_root = canonical_path(PROJECT_ROOT)
    except Exception as exc:
        raise RuntimeError("bot process path canonicalization failed") from exc
    own_pid = os.getpid() if current_pid is None else int(current_pid)
    saw_current = False
    scan_incomplete = False
    current_owner = ""
    incomplete_candidate_owners: list[str] = []
    unreadable_python_candidates: list[tuple[int, str]] = []
    unknown_identity_candidates: list[tuple[int, str]] = []
    seen_pids: set[int] = set()
    found: dict[str, dict] = {}
    python_name = re.compile(r"python(?:w|[0-9.]*)?(?:\.exe)?$")

    def normalized_owner(value) -> str:
        try:
            return str(value or "").strip().casefold()
        except Exception:
            return ""

    def name_snapshot():
        if snapshot_provider is None:
            return None
        try:
            snapshot = snapshot_provider()
            if not isinstance(snapshot, dict) or any(
                isinstance(pid, bool) or not isinstance(pid, int) or pid < 0
                for pid in snapshot
            ):
                return None
            return dict(snapshot)
        except Exception:
            return None

    def known_non_python_name(value) -> bool:
        return (
            isinstance(value, str)
            and bool(value.strip())
            and value == value.strip()
            and not any(char in value for char in ("/", "\\", "\x00"))
            # OS-name evidence must also retain launcher/debug/PyPy aliases;
            # it is deliberately more conservative than positive bot matching.
            and value.lower() not in {"py", "py.exe"}
            and not value.lower().startswith(("python", "pypy"))
        )

    before_names = name_snapshot()

    try:
        processes = process_iter(
            ["pid", "name", "exe", "cmdline", "cwd", "username"]
        )
        for proc in processes:
            try:
                info = proc.info
                pid = int(info.get("pid") or 0)
                seen_pids.add(pid)
                if pid == own_pid:
                    saw_current = True
                    current_owner = normalized_owner(info.get("username"))
                    continue
                if pid <= 0:
                    if pid < 0:
                        scan_incomplete = True
                    continue

                raw_name = info.get("name")
                raw_exe = info.get("exe")
                raw_cmdline = info.get("cmdline")
                executable_names = [raw_name, raw_exe]
                if isinstance(raw_cmdline, (list, tuple)) and raw_cmdline:
                    executable_names.append(raw_cmdline[0])
                python_like = any(
                    python_name.fullmatch(
                        os.path.basename(str(value or "")).lower()
                    )
                    for value in executable_names
                )
                identity_known = any(
                    str(value or "").strip() for value in executable_names
                )
                if not identity_known:
                    unknown_identity_candidates.append(
                        (pid, normalized_owner(info.get("username")))
                    )
                    continue
                if not isinstance(raw_cmdline, (list, tuple)) or not raw_cmdline:
                    if python_like:
                        owner = normalized_owner(info.get("username"))
                        if raw_cmdline is None:
                            unreadable_python_candidates.append((pid, owner))
                        else:
                            incomplete_candidate_owners.append(owner)
                    continue
                if not python_like:
                    continue

                cmdline = subprocess.list2cmdline(
                    [str(part) for part in raw_cmdline]
                )
                raw_cwd = info.get("cwd")
                script_token = None
                module_identity_missing = False
                token_index = 1
                while token_index < len(raw_cmdline):
                    token = str(raw_cmdline[token_index] or "").strip('"\'')
                    if token in {"-m", "-c"}:
                        if token == "-m":
                            module_identity_missing = (
                                token_index + 1 >= len(raw_cmdline)
                                or not str(
                                    raw_cmdline[token_index + 1] or ""
                                ).strip('"\'').strip()
                            )
                        break
                    if token == "--":
                        token_index += 1
                        if token_index < len(raw_cmdline):
                            script_token = raw_cmdline[token_index]
                        break
                    if token.startswith("-"):
                        token_index += 2 if token in {"-W", "-X"} else 1
                        continue
                    script_token = raw_cmdline[token_index]
                    break
                if module_identity_missing:
                    incomplete_candidate_owners.append(
                        normalized_owner(info.get("username"))
                    )
                    continue
                for bot in BOT_ORDER:
                    expected_script = canonical_path(
                        os.path.join(PROJECT_ROOT, BOT_META[bot]["script"])
                    )
                    expected_relative = os.path.normcase(
                        os.path.normpath(BOT_META[bot]["script"])
                    )
                    expected_basename = os.path.basename(expected_script)
                    script_proven = False
                    relative_script_without_cwd = False
                    script_tokens = (
                        () if script_token is None else (script_token,)
                    )
                    for raw_token in script_tokens:
                        token = str(raw_token or "").strip('"\'')
                        if not token:
                            continue
                        if os.path.isabs(token):
                            candidate = canonical_path(token)
                        elif raw_cwd:
                            candidate = canonical_path(
                                os.path.join(str(raw_cwd), token)
                            )
                        else:
                            normalized_token = os.path.normcase(
                                os.path.normpath(token)
                            )
                            if (
                                normalized_token == expected_relative
                                or os.path.basename(normalized_token)
                                == expected_basename
                            ):
                                relative_script_without_cwd = True
                            continue
                        if candidate == expected_script:
                            script_proven = True
                            break

                    module_seen = (
                        cmdline_bot_match_kind(bot, cmdline) == "module"
                    )
                    # Absolute scripts and unrelated Python invocations do not
                    # need cwd evidence. Only a matching module needs its root.
                    process_root = (
                        canonical_path(raw_cwd)
                        if module_seen and raw_cwd
                        else ""
                    )
                    if script_proven or (
                        module_seen and process_root == expected_root
                    ):
                        evidence = found.setdefault(bot, {"pid": pid})
                        if include_pids:
                            evidence.setdefault("pids", []).append(pid)
                    elif relative_script_without_cwd or (
                        module_seen and not process_root
                    ):
                        # A relative script/module invocation without cwd cannot
                        # be assigned to this or a foreign runtime root.
                        incomplete_candidate_owners.append(
                            normalized_owner(info.get("username"))
                        )
            except Exception:
                scan_incomplete = True
    except Exception:
        scan_incomplete = True

    after_names = name_snapshot()
    snapshots_usable = (
        before_names is not None
        and after_names is not None
        and own_pid in before_names
        and own_pid in after_names
    )
    for pid, owner in unknown_identity_candidates:
        if (
            snapshots_usable
            and pid in before_names
            and pid in after_names
            and before_names[pid] == after_names[pid]
            and known_non_python_name(after_names[pid])
        ):
            continue
        incomplete_candidate_owners.append(owner)
    if after_names is not None:
        # Extra OS evidence must not overlook Python processes born after the
        # psutil scan. Bracketing names are not a process-generation proof.
        if any(
            not known_non_python_name(name)
            and (
                pid not in seen_pids
                or (
                    before_names is not None
                    and pid in before_names
                    and before_names[pid] != name
                )
            )
            for pid, name in after_names.items()
        ):
            scan_incomplete = True

    def possibly_owned(owner):
        return not current_owner or not owner or owner == current_owner

    unresolved_identity = any(possibly_owned(owner) for owner in incomplete_candidate_owners)
    unreadable_pids = [pid for pid, owner in unreadable_python_candidates if possibly_owned(owner)]
    unreadable_pids_bracketed = snapshots_usable and all(
        pid in before_names and pid in after_names
        and before_names[pid] == after_names[pid]
        and isinstance(after_names[pid], str) and python_name.fullmatch(after_names[pid].lower())
        for pid in unreadable_pids
    )

    if scan_incomplete or not saw_current or unresolved_identity or unreadable_pids:
        bracketed_unreadable_only = (
            bool(unreadable_pids) and unreadable_pids_bracketed
            and not scan_incomplete and not unresolved_identity and saw_current
        )
        raise _IncompleteBotProcessScan(
            "bot process scan incomplete",
            can_close_idle_launcher=bracketed_unreadable_only and not found,
            inventory=found,
            bracketed_pids=frozenset(unreadable_pids) if bracketed_unreadable_only else frozenset(),
        )
    return found


def _error_log_path() -> str:
    from launcher.config.settings import _RUNTIME_ROOT
    return os.path.join(_RUNTIME_ROOT, "error_log.txt")


def _read_error_log_tail(
    path: str | None = None,
    *,
    max_bytes: int = _ERROR_LOG_VIEW_MAX_BYTES,
) -> str:
    target = path or _error_log_path()
    limit = max(1, int(max_bytes))
    with open(target, "rb") as handle:
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        start = max(0, size - limit)
        handle.seek(start)
        raw = handle.read(limit)
    if start:
        _separator, found, tail = raw.partition(b"\n")
        raw = tail if found else raw
    text = raw.decode("utf-8", errors="replace").strip()
    return f"[... error log truncated ...]\n{text}" if start else text

# Defensive: PARAM_DEFS_TREND is new (v3.5). If an OLDER settings.py is
# deployed alongside this app.py, a hard import would blank the entire UI.
# Fall back to the spot param set so the launcher always loads.
try:
    from launcher.config.settings import PARAM_DEFS_TREND
except ImportError:
    PARAM_DEFS_TREND = PARAM_DEFS_SPOT
# Defensive: PARAM_DEFS_CROSS is new (4th bot). Fall back to futures so the
# launcher always loads against an older settings.py.
try:
    from launcher.config.settings import PARAM_DEFS_CROSS
except ImportError:
    PARAM_DEFS_CROSS = PARAM_DEFS_FUTURES
# Defensive: PARAM_DEFS_FUTREND is new (5th bot  leveraged trend futures).
try:
    from launcher.config.settings import PARAM_DEFS_FUTREND
except ImportError:
    PARAM_DEFS_FUTREND = PARAM_DEFS_FUTURES
from launcher.core.process_manager import BotProcess, BoundedLogQueue
from launcher.core.metrics_service import read_ollama_model_names
from launcher.core.runtime_status_values import (
    finite_float_or_none,
    positive_int_or_zero,
    strict_bool_or_none,
)
from core.runtime_status import _read_json, read_runtime_status
from launcher.core.system_monitor import HAS_PSUTIL
from launcher.state.poller import DataPoller, _runtime_status_is_fresh
from launcher.ui.components.widgets import (
    safe_geometry,
    keyboard_button,
    AdaptiveActionRow,
    BadHoursRow,
    MiniBar,
    ParamRow,
    Sparkline,
    TrainingStatusPanel,
    attach_tooltip,
    enable_keyboard_activation,
    wrap_label_to_width,
)
from launcher.ui.cadence import PeriodicGate
from launcher.ui.dialogs.prompt_editor import PromptEditor
from launcher.ui.scaling import apply_scaling
from launcher.ui.theme import force_dark_titlebar, simulation_badge_style
from launcher.ui.training_presenter import training_status_cards
from trading.capture_quality_status import capture_runtime_quality


def _fetch_ollama_model_names(endpoint: str, *, timeout: float) -> list[str]:
    path = str(endpoint or "").strip()
    if not path.startswith("/") or any(ord(char) < 32 for char in path):
        raise ValueError("invalid Ollama probe endpoint")
    from config.native_http_policy import get
    response = get(
        f"{OLLAMA_URL.rstrip('/')}{path}",
        profile='ollama',
        timeout=timeout,
        stream=True,
    )
    names = read_ollama_model_names(response)
    return names if names is not None else []


ctk.set_appearance_mode("dark")
ctk.set_default_color_theme("dark-blue")


def _runtime_simulation_flag(rs: dict | None) -> bool | None:
    if not isinstance(rs, dict):
        return None
    return strict_bool_or_none(rs.get("simulation"))


def _runtime_monotonic_age(rs: dict, *, now: float | None = None) -> float | None:
    mono = finite_float_or_none(rs.get("monotonic_ts"))
    if mono is None or mono <= 0.0:
        return None
    return (time.monotonic() if now is None else now) - mono


def _runtime_card_status_label(bot: str, rs: dict, status: str, *, live_verified: bool) -> str:
    if bot == "CROSS" and rs.get("bot") == bot and live_verified and status == "degraded":
        health = rs.get("strategy_health")
        if (isinstance(health, dict) and health.get("ok") is False
                and health.get("reason") == "mexc_account_opening_restricted"):
            return "MEXC 6009 · Entry blocked"
        recovery = rs.get("entry_recovery_health")
        if (isinstance(recovery, dict) and recovery.get("component") == "entry_recovery"
                and recovery.get("ok") is False and recovery.get("state") == "blocked"
                and positive_int_or_zero(recovery.get("unresolved_count")) > 0):
            reason = recovery.get("reason")
            if reason == "source_unavailable":
                return "Order lookup unavailable"
            if reason in ("unresolved_intents", "position_confirmation_pending"):
                return "Entry recovery pending"
    build = str(rs.get("build_id") or "")
    return f"{status.title()} - {build[:8]}" if build and build != "unknown" else status.title()


def _runtime_card_led_color(
    status,
    *,
    stale_age,
    simulation: bool,
):
    """Return a mode color only for a fresh, explicitly healthy runtime."""
    age = finite_float_or_none(stale_age)
    runtime_healthy = (
        str(status or "").strip().lower()
        in {"ready", "running", "started"}
        and age is not None
        and -5.0 <= age <= 45.0
    )
    if not runtime_healthy:
        return COLORS["warning"]
    return COLORS["info"] if simulation else COLORS["success"]


def _runtime_snapshot_card_led_color(rs, *, run_id) -> str:
    """Color only a known run's fresh health and explicit runtime mode."""
    if (
        not isinstance(rs, dict)
        or not isinstance(run_id, str)
        or not run_id.strip()
        or run_id != run_id.strip()
        or rs.get("run_id") != run_id
    ):
        return COLORS["warning"]
    simulation = _runtime_simulation_flag(rs)
    if simulation is None:
        return COLORS["warning"]
    return _runtime_card_led_color(
        rs.get("status"),
        stale_age=_runtime_monotonic_age(rs),
        simulation=simulation,
    )


def _post_ui(app, callback, *, delay_ms: int = 0) -> None:
    post = getattr(app, "post_ui", None)
    if callable(post):
        post(callback, delay_ms=delay_ms)
        return
    app.after(delay_ms, callback)


def _set_windows_app_id() -> None:
    """Set the taskbar identity before Tk creates its first native window."""
    if sys.platform == "win32":
        try:
            import ctypes

            ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID(
                "anthropic.obsidian.trading.terminal"
            )
        except Exception:
            pass


def _set_window_icon(window) -> None:
    """Use the product icon for this window and future Tk toplevels."""
    candidates = (
        os.path.join(PROJECT_ROOT, "launcher", "ui", "components", "obsidian.ico"),
        os.path.join(PROJECT_ROOT, "launcher", "ui", "obsidian.ico"),
        os.path.join(PROJECT_ROOT, "obsidian.ico"),
        os.path.join(PROJECT_ROOT, "assets", "obsidian.ico"),
    )
    icon = next((path for path in candidates if os.path.isfile(path)), None)
    if icon:
        try:
            window.iconbitmap(icon, default=icon)
        except Exception:
            pass


def _apply_mapped_window_icon(event) -> None:
    # CTk toplevels schedule their own default icon after creation. Set the
    # product icon before that callback, including dialogs in other modules.
    if isinstance(event.widget, (ctk.CTk, ctk.CTkToplevel)):
        _set_window_icon(event.widget)


class ObsidianApp(ctk.CTk):
    def __init__(self):
        _set_windows_app_id()
        super().__init__()
        # The launcher applies its own dark title bar. Avoid CTk hiding and
        # remapping the entire populated window on entry to mainloop().
        self._deactivate_windows_window_header_manipulation = True
        _set_window_icon(self)
        self.bind_class("Toplevel", "<Map>", _apply_mapped_window_icon, add="+")

        self._ui_owner_thread = threading.get_ident()
        self._ui_dispatch_queue: queue.Queue[tuple[int, object]] = (
            queue.Queue(maxsize=_UI_DISPATCH_QUEUE_MAX)
        )
        # Final lifecycle handoffs must not compete with best-effort status
        # updates for the bounded worker-to-UI queue.  Only the small set of
        # stop/restart/shutdown completions uses this reserved lane.
        self._ui_lifecycle_queue: queue.SimpleQueue[tuple[int, object]] = (
            queue.SimpleQueue()
        )
        self._ui_dispatch_retry: tuple[int, object] | None = None
        self._ui_dispatch_closed = False
        self._ui_dispatch_pump_stopped = True
        self._clean_shutdown_completed = False
        self.critical_workers = CriticalWorkerRegistry()
        self._arm_ui_dispatch_pump()
        self.tool_processes = ToolProcessRegistry()
        self._dashboard_processes = ToolProcessRegistry()
        self._research_manager = None
        self.config = load_config()
        self._ollama_switch_lock = threading.Lock()
        self._ollama_switch_desired: str | None = None
        self._ollama_switch_generation = 0
        self._ollama_switch_terminal = False
        self._ollama_switch_thread: threading.Thread | None = None
        self._ollama_switch_state: dict | None = None
        self._update_check_lock = threading.Lock()
        self._update_check_started = False
        self._update_check_state: dict | None = None

        self.title(f"{APP_NAME} v{APP_VERSION}")
        from research_serving import current_binding
        if current_binding() is not None:
            self.title(f"{APP_NAME} v{APP_VERSION} - RESEARCH LAB (keine Kontofreigabe)")
        # Resolution-adaptive scaling: shrink the 2K/4K-baseline layout so it
        # fits the real screen (1080p .. 4K, ultrawide). Override via env
        # UI_SCALE=<factor> or config UI.SCALE. Must run before geometry.
        self._ui_scale, _win_w, _win_h = apply_scaling(self, self.config)
        self.geometry(f"{_win_w}x{_win_h}+0+0")
        # minsize derived from the design baseline at the active scale so it
        # never exceeds the fitted window on small screens.
        self.minsize(min(_win_w, int(1400 * self._ui_scale)),
                     min(_win_h, int(1000 * self._ui_scale)))
        self.configure(fg_color=COLORS["bg"])
        self.update_idletasks()

        # Windows Titlebar dunkel machen
        force_dark_titlebar(self)

        # Always start maximized  content is scaled to fit, so it never clips
        # on any resolution/aspect ratio (16:9, 16:10, 21:9, 4:3). Re-asserted
        # after the UI is realized (some WMs ignore an early 'zoomed'). F11
        # toggles true borderless fullscreen, Esc leaves it.
        self._is_fullscreen = False
        self._maximize()
        self.after(120, self._reassert_chrome)
        self.bind("<F11>", self._toggle_fullscreen)
        self.bind("<Escape>", self._exit_fullscreen)


        self.mono_font = _safe_mono_font()
        self.display_font = _safe_display_font()

        # Self-heal missing prompt files.
        self._ensure_prompt_files_exist()

        # Per bot: queue, process wrapper, card refs. Bound log queues so long
        # runs cannot grow memory unbounded if UI reads slower than bots write.
        self.log_queues = {bot: BoundedLogQueue(maxsize=5000) for bot in BOT_ORDER}
        # All bots support graceful close: SIGINT/SIGTERM/SIGBREAK handlers
        # are registered in each bot's run_bot()  they close all open positions
        # via market orders before exit.
        # Pass the `module` kwarg so the subprocess uses `python -m bots.main_bot_X`
        # (correct sys.path for sub-package imports) instead of running the script
        # path directly (which would break `from core.X import ...`).
        self.bots = {bot: BotProcess(BOT_META[bot]["script"], self.log_queues[bot],
                                       supports_graceful=True,
                                       module=BOT_META[bot].get("module", ""),
                                       bot_name=bot)
                      for bot in BOT_ORDER}
        self.cards = {}  # bot_name  card dict
        self.streamlit = None
        self._dashboard_port = None

        self._pulse_step = 0
        self._dashboard_refresh_gate = PeriodicGate(interval_seconds=1.0)
        self._vc_offset  = 0.0   # Virtual Capital Anzeigeoffset (kein DB-Reset)
        self._bad_hours_refresh_ctr = 0   # throttle: refresh BadHoursRow every ~30s
        self.param_rows     = {bot: {} for bot in BOT_ORDER}
        self._dirty_param_keys = {bot: set() for bot in BOT_ORDER}
        self._parameter_editor = None
        self._param_drafts = {}
        self._param_edit_tokens = {}
        self._parameter_writes = set()
        self.bad_hours_rows = {}  # bot_name  BadHoursRow widget
        self._pending_update_data = None
        self._inflight_update_process = None
        self._update_status_override = ""
        self._update_status_override_until = 0.0
        self._update_notice_shown = False
        # Load visibility from config.
        ui_cfg = self.config.get("UI", {})
        self._visible = {bot: (bot in ui_cfg.get("VISIBLE_BOTS", list(BOT_ORDER)))
                          for bot in BOT_ORDER}
        self._saved_visibility = self._visible
        self._visibility_lock = threading.Lock()
        self._visibility_pending = None

        if HAS_PSUTIL:
            with suppress(Exception):
                psutil.cpu_percent(interval=None)

        self.poller = DataPoller(
            futrend_identity=self.bots["FUTREND"].current_running_identity,
            futrend_subject=self.bots["FUTREND"].current_runtime_read_subject,
        )

        self._build_ui()
        self._training_status_busy = False
        self._training_status_after_id = None
        self.after(100, self._refresh_training_status)
        self._set_content_minsize()
        self._refresh_tick()
        self._pulse()
        if os.path.isfile(os.path.join(PROJECT_ROOT, "logs", "cross_live_setup_status.json")):
            self.after_idle(self._show_recent_cross_live_setup_result)
        serving_binding = current_binding()
        if serving_binding is None or serving_binding.role != "gui":
            self.after(2500, self._check_for_updates_async)
        self.protocol("WM_DELETE_WINDOW", self._on_close)

    def post_ui(self, callback, *, delay_ms: int = 0) -> bool:
        """Schedule a callback without ever entering Tcl from a worker."""
        if not callable(callback) or self._ui_dispatch_closed:
            return False
        delay = max(0, int(delay_ms))
        if threading.get_ident() == self._ui_owner_thread:
            self.after(delay, callback)
        else:
            try:
                self._ui_dispatch_queue.put_nowait((delay, callback))
            except queue.Full:
                return False
        return True

    def post_ui_lifecycle(self, callback, *, delay_ms: int = 0) -> bool:
        """Schedule a bounded-producer lifecycle handoff on a reserved lane."""
        if not callable(callback) or self._ui_dispatch_closed:
            return False
        delay = max(0, int(delay_ms))
        if threading.get_ident() == self._ui_owner_thread:
            self.after(delay, callback)
        else:
            self._ui_lifecycle_queue.put((delay, callback))
        return True

    def _arm_ui_dispatch_pump(self) -> bool:
        """Schedule exactly one owner-thread dispatch pump generation."""
        if self._ui_dispatch_closed:
            return False
        if not getattr(self, "_ui_dispatch_pump_stopped", True):
            return True
        try:
            self.after(25, self._drain_posted_ui)
        except Exception:
            return False
        self._ui_dispatch_pump_stopped = False
        return True

    def _drain_posted_ui(self) -> None:
        self._ui_dispatch_pump_stopped = True
        if self._ui_dispatch_closed:
            return
        for _index in range(256):
            pending = getattr(self, "_ui_dispatch_retry", None)
            if pending is not None:
                self._ui_dispatch_retry = None
                delay, callback = pending
            else:
                lifecycle_queue = getattr(self, "_ui_lifecycle_queue", None)
                lifecycle_item = None
                if lifecycle_queue is not None:
                    try:
                        lifecycle_item = lifecycle_queue.get_nowait()
                    except queue.Empty:
                        pass
                if lifecycle_item is not None:
                    delay, callback = lifecycle_item
                else:
                    try:
                        delay, callback = self._ui_dispatch_queue.get_nowait()
                    except queue.Empty:
                        break
            try:
                self.after(delay, callback)
            except Exception:
                # Preserve order and retry on the next drain. A transient Tcl
                # scheduling error must not permanently sever every later
                # worker-to-UI completion notification.
                self._ui_dispatch_retry = (delay, callback)
                break
        # Expected to fail only while Tcl is being torn down. The stopped flag
        # lets an aborted teardown re-arm exactly one pump generation later.
        ObsidianApp._arm_ui_dispatch_pump(self)

    def _set_content_minsize(self) -> None:
        """Floor the window at the measured natural content size so dragging it
        smaller stops right before the layout would clip. Measured (not guessed)
        so it auto-tracks the active scaling; capped to the usable screen."""
        try:
            self.update_idletasks()
            try:
                sc = float(ctk.ScalingTracker.get_window_scaling(self)) or 1.0
            except Exception:
                sc = 1.0
            # winfo_req* is physical px; CTk.minsize() scales its args by the
            # window factor, so convert physical  logical ( sc).
            req_w = self.winfo_reqwidth()
            req_h = self.winfo_reqheight()
            phys_w = max(800, min(req_w, self.winfo_screenwidth() - 16))
            phys_h = max(600, min(req_h, self.winfo_screenheight() - 80))
            self.minsize(int(phys_w / sc), int(phys_h / sc))
        except Exception:
            pass

    def _reassert_chrome(self) -> None:
        """Re-maximize + re-apply the dark titlebar once the window is mapped.
        An early DWM dark-mode call gets reverted to a light frame after the
        first post-realization state change on Windows, so re-assert it here."""
        self._maximize()
        try:
            force_dark_titlebar(self)
        except Exception:
            pass

    def _maximize(self) -> None:
        """Maximize to the work area (keeps the titlebar  still movable)."""
        try:
            self.state("zoomed")              # Windows / most WMs
        except Exception:
            try:
                self.attributes("-zoomed", True)   # some Linux WMs
            except Exception:
                try:
                    self.geometry(f"{self.winfo_screenwidth()}x"
                                  f"{self.winfo_screenheight()}+0+0")
                except Exception:
                    pass

    def _toggle_fullscreen(self, _evt=None) -> str:
        """F11: toggle true borderless fullscreen (no titlebar/taskbar)."""
        self._is_fullscreen = not getattr(self, "_is_fullscreen", False)
        try:
            self.attributes("-fullscreen", self._is_fullscreen)
        except Exception:
            self._is_fullscreen = False
        if not self._is_fullscreen:
            self.after(50, self._reassert_chrome)
        return "break"

    def _exit_fullscreen(self, _evt=None) -> None:
        """Esc: leave borderless fullscreen back to maximized."""
        if getattr(self, "_is_fullscreen", False):
            self._is_fullscreen = False
            try:
                self.attributes("-fullscreen", False)
            except Exception:
                pass
            self.after(50, self._reassert_chrome)

    def _build_ui(self):
        # Layout: sidebar on the left, main content on the right.
        self.grid_columnconfigure(0, weight=0, minsize=240)  # Sidebar fix
        self.grid_columnconfigure(1, weight=1)               # Main flex
        self.grid_rowconfigure(0, weight=0)                  # Header
        self.grid_rowconfigure(1, weight=1)                  # Cards
        self.grid_rowconfigure(2, weight=0)                  # Footer

        # Sidebar spans all rows.
        self._build_sidebar()
        # Header in the main column.
        self._build_header()
        # Cards in der Mitte
        self._build_main()
        # Status-Footer ganz unten
        self._build_statusbar()

    #  HEADER (kompakte Bar in Main-Spalte) 

    def _build_header(self):
        bar = ctk.CTkFrame(self, fg_color=COLORS["panel"], height=62, corner_radius=0)
        bar.grid(row=0, column=1, sticky="ew")
        bar.grid_propagate(False)
        # Bottom-Border
        ctk.CTkFrame(self, fg_color=COLORS["border"], height=1, corner_radius=0
                      ).grid(row=0, column=1, sticky="sew")

        # Persistent show/hide filters; selected cards have a filled surface.
        pill_label = ctk.CTkLabel(bar, text="Show bots",
                                    font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                                    text_color=COLORS["text_muted"])
        pill_label.pack(side="left", padx=(16, 10), pady=12)

        # TabsList Container  bg-muted/50 border
        pill_box = ctk.CTkFrame(bar, fg_color=COLORS["bg_alt"], corner_radius=8,
                                  height=36,
                                  border_width=1,
                                  border_color=COLORS["border_soft"])
        pill_box.pack(side="left", pady=12)

        self.visibility_pills = {}
        inner_pills = ctk.CTkFrame(pill_box, fg_color="transparent")
        inner_pills.pack(padx=3, pady=3)

        for bot in BOT_ORDER:
            meta = BOT_META[bot]
            is_visible = self._visible[bot]
            # Short labels keep all five filters usable on laptop screens.
            label_text = meta['label'].title()
            pill = keyboard_button(
                inner_pills, text=label_text,
                width=108 if bot == "FUTREND" else 84, height=32, corner_radius=6,
                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                # Filled active surface and readable text distinguish selection.
                fg_color=COLORS["purple_dim"] if is_visible else "transparent",
                hover_color=COLORS["panel_hover"],
                text_color=(COLORS["accent_text"] if is_visible else COLORS["text_muted"]),
                border_width=1,
                border_color=(COLORS["purple"] if is_visible else COLORS["border"]),
                command=lambda b=bot: self._toggle_visibility(b)
            )
            pill.pack(side="left", padx=1)
            self.visibility_pills[bot] = pill
            attach_tooltip(
                pill,
                f"Show / hide the {meta['label']} bot card.\n"
                f"{meta['subtitle']}\n"
                f"Hidden bots keep running if started  purely visual.",
                delay_ms=400
            )

        # Open Dashboard (rechts)
        dash_btn = keyboard_button(
            bar, text="Browser dashboard",
            width=144, height=34, corner_radius=8,
            font=ctk.CTkFont(FONT_BODY, 12, "bold"),
            fg_color="transparent", hover_color=COLORS["panel_hover"],
            text_color=COLORS["text"],
            border_width=1, border_color=COLORS["border"],
            command=self._open_dashboard
        )
        dash_btn.pack(side="right", padx=16, pady=12)
        attach_tooltip(
            dash_btn,
            "Open the full analytics dashboard in your browser.\n"
            "Streamlit app with charts, live positions and trade journal.",
            delay_ms=400
        )

        # Emergency-Close-Btn ist nicht mehr hier  er sitzt jetzt im FUTURES-Card
        self.emergency_btn = None  # Backward-Compat for older refresh paths
        self.emergency_btns = {}

    #  SIDEBAR 

    def _build_sidebar(self):
        sb = ctk.CTkFrame(self, fg_color=COLORS["panel"], corner_radius=0, width=240)
        sb.grid(row=0, column=0, rowspan=3, sticky="nsew")
        sb.grid_propagate(False)
        ctk.CTkFrame(self, fg_color=COLORS["border"], width=1, corner_radius=0
                    ).grid(row=0, column=0, rowspan=3, sticky="nse")

        # Logo oben (kompakt)
        logo_box = ctk.CTkFrame(sb, fg_color="transparent", height=60)
        logo_box.pack(fill="x", padx=18, pady=(14, 8))
        logo_box.pack_propagate(False)
        ctk.CTkLabel(logo_box, text="",
                      font=ctk.CTkFont(self.mono_font, 18, "bold"),
                      text_color=COLORS["purple"]
                      ).pack(side="left", padx=(0, 8), pady=2)
        logo_text = ctk.CTkFrame(logo_box, fg_color="transparent")
        logo_text.pack(side="left", fill="y")
        ctk.CTkLabel(logo_text, text="Obsidian",
                      font=ctk.CTkFont(self.display_font, 20, "bold"),
                      text_color=COLORS["text"], anchor="w", height=28
                      ).pack(anchor="w", pady=(4, 0))
        ctk.CTkLabel(logo_text, text=f"TRADING TERMINAL  /  {APP_VERSION}",
                      font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                      text_color=COLORS["text_subtle"], anchor="w", height=16
                      ).pack(anchor="w")

        # Separator unter Logo
        ctk.CTkFrame(sb, fg_color=COLORS["border_soft"], height=1).pack(fill="x", padx=10, pady=(2, 4))

        # Keep tools and system evidence one keyboard-accessible click away.
        # Switching this display-only deck does not pause any data collection.
        navigation = ctk.CTkFrame(sb, fg_color=COLORS["bg_alt"], corner_radius=8)
        navigation.pack(fill="x", padx=12, pady=(4, 10))
        self.sidebar_navigation = {}
        self.sidebar_views = {}
        view_area = ctk.CTkFrame(sb, fg_color="transparent")
        view_area.pack(fill="both", expand=True, padx=(10, 2), pady=2)
        view_area.grid_columnconfigure(0, weight=1)
        view_area.grid_rowconfigure(0, weight=1)
        for index, section in enumerate(("Overview", "System", "Tools")):
            navigation.grid_columnconfigure(index, weight=1)
            button = keyboard_button(
                navigation, text=section, width=64, height=32, corner_radius=6,
                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                fg_color="transparent", hover_color=COLORS["panel_hover"],
                text_color=COLORS["text_muted"],
                command=lambda selected=section: self._select_sidebar_view(selected))
            button.grid(row=0, column=index, sticky="ew", padx=2, pady=3)
            self.sidebar_navigation[section] = button
            frame = ctk.CTkScrollableFrame(
                view_area, fg_color="transparent",
                scrollbar_button_color=COLORS["border"],
                scrollbar_button_hover_color=COLORS["text_muted"])
            self.sidebar_views[section] = frame
        inner = self.sidebar_views["Overview"]

        # MARKET  gerahmte Karte
        _c = self._sb_card(inner)
        self._sb_section(_c, "MARKET")
        self.sb_phase = self._sb_metric(_c, "Phase", "", COLORS["text"])
        self.sb_btc  = self._sb_metric(_c, "BTC 24h", "", COLORS["text"])
        self.sb_fg  = self._sb_metric(_c, "Fear & Greed", "", COLORS["text"])

        # ACCOUNT  gerahmte Karte
        _c = self._sb_card(inner)
        self._sb_section(_c, "ACCOUNT")
        self.sb_balance_live = self._sb_metric_big(_c, "Live Wallet Equity", "", COLORS["balanced"])
        self.sb_balance_free = self._sb_metric(_c, "Available (USDT eq.)", "", COLORS["text_dim"])
        attach_tooltip(
            self.sb_balance_live._lbl,
            "Equity includes open-position margin and unrealized PnL in futures,\n"
            "and priced holdings in spot. The total requires every active wallet.",
            delay_ms=500
        )
        attach_tooltip(self.sb_balance_free._lbl,
                       "Free cash and eligible stablecoins reported by the active wallets, valued in USDT.",
                       delay_ms=500)
        # Separate spot/futures wallet rows. Shown only when both wallet types
        # are relevant; otherwise the main Available Capital row is enough.
        self.sb_balance_spot  = self._sb_metric(_c, "  Spot Wallet Equity",  "", COLORS["text_dim"])
        self.sb_balance_futures = self._sb_metric(_c, "  Futures Wallet Equity", "", COLORS["text_dim"])
        attach_tooltip(
            self.sb_balance_spot._lbl,
            "Spot wallet equity:\n"
            "  free USDT (+ other stables 1:1)\n"
            "  +  (coin holding  current ticker price)\n\n"
            "Coins worth < 0.50 USDT are filtered out as dust.",
            delay_ms=500
        )
        # Capture the Futures-Wallet tooltip so we can update its text
        # each refresh with the live positions breakdown. _refresh() looks
        # for this attribute and calls update_text() on it.
        self._futures_wallet_tooltip = attach_tooltip(
            self.sb_balance_futures._lbl,
            "Futures wallet equity:\n"
            "  free margin\n"
            "  +  initial margin of open positions\n"
            "  +  unrealized PnL\n\n"
            "NOTE: ccxt's 'used' field is unreliable on MEXC  we\n"
            "compute position margin directly from fetch_positions(),\n"
            "which works the same way across all ccxt exchanges.",
            delay_ms=500
        )
        # Initially hidden; refresh shows them when needed.
        self.sb_balance_spot._wrap.pack_forget()
        self.sb_balance_futures._wrap.pack_forget()
        self.sb_balance_free._wrap.pack_forget()

        # Virtual Capital row with reset button.
        sim_header_row = ctk.CTkFrame(_c, fg_color="transparent")
        sim_header_row.pack(fill="x", pady=0)

        # Create the button first and pack it on the right.
        self.sb_reset_btn = keyboard_button(
            sim_header_row, text="", width=20, height=20, corner_radius=4,
            font=ctk.CTkFont(FONT_BODY, 12, "bold"),
            fg_color="transparent", hover_color=COLORS["panel_hover"],
            text_color=COLORS["text_subtle"],
            command=self._reset_virtual_capital
        )
        self.sb_reset_btn.pack(side="right", padx=(4, 0))  # pack statt place
        attach_tooltip(self.sb_reset_btn, "Reset Virtual Capital to 1000 USDT", delay_ms=600)

        # Then the metric fills the remaining space.
        self.sb_balance_sim = self._sb_metric(sim_header_row, "Virtual Capital", "", COLORS["purple"])

        # Performance card.
        _c = self._sb_card(inner)
        self._sb_section(_c, "PERFORMANCE")
        self.sb_total   = self._sb_metric_big(_c, "Mode PnL", "+0.00 USDT", COLORS["text_dim"])
        self.sb_today   = self._sb_metric(_c, "Today", "+0.00 USDT", COLORS["text"])
        self.sb_unr_total = self._sb_metric(_c, "Unrealized", "", COLORS["text_muted"])
        self.sb_trades  = self._sb_metric(_c, "Total Trades", "0", COLORS["text"])
        self.sb_winrate = self._sb_metric(_c, "Win Rate", "", COLORS["text"])
        self.sb_trend_pos = self._sb_metric(_c, "Trend Open", "0", COLORS["text"])
        self.sb_spot_pos  = self._sb_metric(_c, "Spot Open",  "0", COLORS["text"])
        self.sb_fut_pos = self._sb_metric(_c, "Futures Open", "0", COLORS["text"])
        self.sb_cross_pos = self._sb_metric(_c, "Cross Open", "0", COLORS["text"])
        self.sb_futrend_pos = self._sb_metric(_c, "Future Trend Open", "0", COLORS["text"])

        # System observations retain their own scroll position.
        inner = self.sidebar_views["System"]
        # System monitor card.
        _c = self._sb_card(inner)
        self._sb_section(_c, "SYSTEM MONITOR")
        bars_box = ctk.CTkFrame(_c, fg_color="transparent")
        bars_box.pack(fill="x", pady=(0, 2))
        self.bar_cpu  = MiniBar(bars_box, "CPU",  COLORS["balanced"],   height=20)
        self.bar_cpu.pack(fill="x", pady=1)
        self.bar_ram  = MiniBar(bars_box, "RAM",  COLORS["aggressive"], height=20)
        self.bar_ram.pack(fill="x", pady=1)
        self.bar_commit = MiniBar(
            bars_box, "COMMIT", COLORS["danger"], height=20
        )
        self.bar_commit.pack(fill="x", pady=1)
        self.bar_gpu  = MiniBar(bars_box, "GPU",  COLORS["purple"],     height=20)
        self.bar_gpu.pack(fill="x", pady=1)
        self.bar_vram = MiniBar(bars_box, "VRAM", COLORS["violet"],     height=20)
        self.bar_vram.pack(fill="x", pady=1)

        # Larger font for GPU model text.
        self.gpu_name_lbl = ctk.CTkLabel(bars_box, text="",
                                          font=ctk.CTkFont(self.mono_font, 11, "bold"),
                                          text_color=COLORS["text_dim"], anchor="w")
        self.gpu_name_lbl.pack(fill="x", pady=(2, 0))

        # Connections card.
        _c = self._sb_card(inner)
        self._sb_section(_c, "CONNECTIONS")
        self.sb_db = self._sb_status(_c, "Database", "", COLORS["text_muted"])
        self.sb_exchange = self._sb_status(_c, "Exchange", "", COLORS["text_muted"])
        self.sb_exchange_details = ctk.CTkLabel(
            _c, text="Public data: unverified\nPrivate API: unverified\nTrading: unverified",
            font=ctk.CTkFont(FONT_BODY, 10), text_color=COLORS["text_muted"],
            anchor="w", justify="left", wraplength=205,
        )
        self.sb_exchange_details.pack(fill="x", pady=(0, 3))
        self.sb_llm = self._sb_status(_c, "LLM", "", COLORS["text_muted"])

        # Larger font for LLM model text.
        self.sb_llm_model = ctk.CTkLabel(_c, text="",
                                          font=ctk.CTkFont(self.mono_font, 11, "bold"),
                                          text_color=COLORS["text_dim"], anchor="w")
        self.sb_llm_model.pack(fill="x", pady=(2, 2))

        keyboard_button(_c, text="Change Model", height=22, corner_radius=4,
                       font=ctk.CTkFont(FONT_BODY, 9, "bold"),
                       fg_color="transparent", hover_color=COLORS["panel_hover"],
                       text_color=COLORS["text_muted"],
                       border_width=1, border_color=COLORS["border"],
                       command=self._show_model_selector
                       ).pack(fill="x", pady=(0, 3))

        # Error log card.
        _c = self._sb_card(inner)
        err_row = ctk.CTkFrame(_c, fg_color="transparent")
        err_row.pack(fill="x", pady=(0, 2))

        # Slightly larger font for error status.
        ctk.CTkLabel(err_row, text="Error history",
                      font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                      text_color=COLORS["text_subtle"], anchor="w"
                      ).pack(side="left")
        self.sb_errors = ctk.StringVar(value="0 logged")
        err_lbl = ctk.CTkLabel(err_row, textvariable=self.sb_errors,
                                font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                                text_color=COLORS["text_muted"], anchor="e",
                                cursor="hand2")
        err_lbl.pack(side="right")
        err_lbl.bind("<Button-1>", lambda e: self._show_error_log())
        self.sb_errors._lbl = err_lbl
        attach_tooltip(
            err_lbl,
            "Entries retained in error_log.txt, including earlier sessions. "
            "This count does not indicate current bot health. Click to inspect the log.",
            delay_ms=400,
        )

        err_box = ctk.CTkFrame(_c, fg_color=COLORS["bg_alt"], corner_radius=5,
                                  border_width=1, border_color=COLORS["border_soft"])
        err_box.pack(fill="x", pady=(0, 4))
        self.sb_errors_text = ctk.CTkLabel(
            err_box, text="Logged events, not current health.",
            font=ctk.CTkFont(FONT_BODY, 10, slant="italic"),
            text_color=COLORS["text_subtle"], anchor="w", wraplength=200)
        self.sb_errors_text.pack(fill="x", padx=8, pady=6)

        inner = self.sidebar_views["Tools"]
        # TOOLS  gerahmte Karte
        _c = self._sb_card(inner)
        self._sb_section(_c, "TOOLS")
        tools_box = ctk.CTkFrame(_c, fg_color="transparent")
        tools_box.pack(fill="x", pady=(0, 2))
        from research_serving import current_binding, lab_profile_selected
        if current_binding() is None and lab_profile_selected():
            self.research_serving_button = keyboard_button(
                tools_box, text="Research UI (LAB)", height=26,
                command=self._start_research_serving_gui)
            self.research_serving_button.pack(fill="x", pady=(0, 3))

        bt_btn = keyboard_button(
            tools_box, text=" Run Backtest", height=26, corner_radius=5,
            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
            fg_color=COLORS["bg"], hover_color=COLORS["panel_hover"],
            text_color=COLORS["balanced"],
            border_width=1, border_color=COLORS["border"],
            command=self._open_backtest_dialog
        )
        bt_btn.pack(fill="x", pady=(0, 3))
        attach_tooltip(
            bt_btn,
            "Run a historical backtest with current parameters.\n"
            "Historical simulation is not proof of future returns or AI prompt quality.",
            delay_ms=400
        )

        opt_btn = keyboard_button(
            tools_box, text=" Optimize Parameters", height=26, corner_radius=5,
            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
            fg_color=COLORS["bg"], hover_color=COLORS["panel_hover"],
            text_color=COLORS["aggressive"],
            border_width=1, border_color=COLORS["border"],
            command=self._open_optimizer_dialog
        )
        opt_btn.pack(fill="x", pady=(0, 3))
        attach_tooltip(
            opt_btn,
            "Run K-Fold parameter optimization.\n"
            "5-90 min runtime depending on settings.",
            delay_ms=400
        )

        heatmap_btn = keyboard_button(
            tools_box, text=" Win/Loss Heatmap", height=26, corner_radius=5,
            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
            fg_color=COLORS["bg"], hover_color=COLORS["panel_hover"],
            text_color="#60a5fa",
            border_width=1, border_color=COLORS["border"],
            command=self._open_heatmap_dialog
        )
        heatmap_btn.pack(fill="x", pady=(0, 3))
        attach_tooltip(
            heatmap_btn,
            "Show win rate by hour of day and day of week.\n"
            "Helps identify when your bots perform best/worst.",
            delay_ms=400
        )

        selftest_btn = keyboard_button(
            tools_box, text=" Run Self-Test", height=26, corner_radius=5,
            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
            fg_color=COLORS["bg"], hover_color=COLORS["panel_hover"],
            text_color="#22c55e",
            border_width=1, border_color=COLORS["border"],
            command=self._open_selftest_dialog
        )
        selftest_btn.pack(fill="x", pady=(0, 3))
        attach_tooltip(
            selftest_btn,
            "Runs the full invariant suite when tests are installed.\n"
            "Packaged releases run an integrity/source-compile smoke.\n"
            "Run after code edits, before going live.",
            delay_ms=400
        )

        env_btn = keyboard_button(
            tools_box, text=" Env Settings (.env)", height=26, corner_radius=5,
            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
            fg_color=COLORS["bg"], hover_color=COLORS["panel_hover"],
            text_color=COLORS["text_muted"],
            border_width=1, border_color=COLORS["border"],
            command=self._open_env_reference
        )
        env_btn.pack(fill="x", pady=(0, 3))
        attach_tooltip(
            env_btn,
            "Open env_parameter.txt  the full reference of every .env\n"
            "setting you can change and what it does (English).",
            delay_ms=400
        )

        # KEINE Status/Time section  Time wird im Footer angezeigt
        # Backward-Compat: dummy StringVar damit Refresh-Loop nicht crasht
        self.sb_clk = ctk.StringVar(value="")
        self._select_sidebar_view("Overview")

    def _select_sidebar_view(self, selected: str):
        """Local navigation only; status refreshes continue for every section."""
        if selected not in self.sidebar_views:
            return
        for name, frame in self.sidebar_views.items():
            active = name == selected
            if active:
                frame.grid(row=0, column=0, sticky="nsew")
            else:
                frame.grid_remove()
            self.sidebar_navigation[name].configure(
                fg_color=COLORS["purple_dim"] if active else "transparent",
                text_color=COLORS["text"] if active else COLORS["text_muted"])

    def _open_env_reference(self):
        """Open env_parameter.txt (the full .env reference) in the OS default
        text viewer. Project root = three levels up from launcher/ui/app.py."""
        import os
        import subprocess
        import sys
        root = os.path.dirname(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))))
        path = os.path.join(root, "env_parameter.txt")
        try:
            if not os.path.exists(path):
                print(f"[Env] env_parameter.txt not found at {path}")
                return
            if sys.platform.startswith("win"):
                os.startfile(path)            # type: ignore[attr-defined]
            elif sys.platform == "darwin":
                subprocess.Popen(["open", path])
            else:
                subprocess.Popen(["xdg-open", path])
        except Exception as e:
            print(f"[Env] could not open {path}: {e}")

    def _sb_card(self, parent):
        """Framed sidebar section container; returns its inner frame."""
        card = ctk.CTkFrame(parent, fg_color=COLORS["panel_alt"],
                             border_color=COLORS["border"], border_width=1,
                             corner_radius=10)
        card.pack(fill="x", pady=(0, 12))
        inner = ctk.CTkFrame(card, fg_color="transparent")
        inner.pack(fill="x", padx=12, pady=11)
        return inner

    def _sb_section(self, parent, text):
        ctk.CTkLabel(parent, text=text,
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=COLORS["accent_text"], anchor="w"
                      ).pack(fill="x", pady=(0, 8))

    def _sb_metric(self, parent, label, value, color):
        row = ctk.CTkFrame(parent, fg_color="transparent")
        row.pack(fill="x", pady=2)
        ctk.CTkLabel(row, text=label,
                      font=ctk.CTkFont(FONT_BODY, 11, "normal"),
                      text_color=COLORS["text_muted"], anchor="w"
                      ).pack(side="left")
        var = ctk.StringVar(value=value)
        lbl = ctk.CTkLabel(row, textvariable=var,
                            font=ctk.CTkFont(self.mono_font, 10, "bold"),
                            text_color=color, anchor="e")
        lbl.pack(side="right")
        var._lbl  = lbl
        var._wrap = row  # Reference for pack_forget/pack.
        return var

    def _sb_metric_big(self, parent, label, value, color):
        wrap = ctk.CTkFrame(parent, fg_color="transparent")
        wrap.pack(fill="x", pady=(0, 4))  # reduziert
        header_lbl = ctk.CTkLabel(wrap, text=label,
                      font=ctk.CTkFont(self.display_font, 10, "bold"),
                      text_color=COLORS["text_muted"], anchor="w")
        header_lbl.pack(fill="x")
        var = ctk.StringVar(value=value)
        lbl = ctk.CTkLabel(wrap, textvariable=var,
                            font=ctk.CTkFont(self.mono_font, 16, "bold"),
                            text_color=color, anchor="w")
        lbl.pack(fill="x", pady=(0, 0))
        var._lbl        = lbl
        var._header_lbl = header_lbl  # Reference for dynamic label changes.
        var._wrap  = wrap  # Reference for pack_forget/pack.
        return var

    def _sb_status(self, parent, label, value, color):
        row = ctk.CTkFrame(parent, fg_color="transparent")
        row.pack(fill="x", pady=1)
        ctk.CTkLabel(row, text=label,
                      font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                      text_color=COLORS["text_muted"], anchor="w"
                      ).pack(side="left")
        var = ctk.StringVar(value=value)
        lbl = ctk.CTkLabel(row, textvariable=var,
                            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                            text_color=color, anchor="e")
        lbl.pack(side="right")
        var._lbl = lbl
        return var

    #  MAIN  Bot-Cards in dynamischem Grid 

    MAX_CARD_COLUMNS = 3

    def _card_columns_for_width(self, width: int) -> int:
        """Responsive card grid tuned for readable parameter controls."""
        try:
            # Configure events report physical pixels; controls use CTk units.
            width = int(width) / ctk.ScalingTracker.get_widget_scaling(self)
        except (TypeError, ValueError):
            width = 0
        if width < 1060:
            return 1
        if width < 1590:
            return 2
        return self.MAX_CARD_COLUMNS

    def _build_main(self):
        from research_serving import current_binding

        workspace = ctk.CTkFrame(self, fg_color="transparent")
        workspace.grid(row=1, column=1, sticky="nsew", padx=20, pady=(14, 20))
        workspace.grid_columnconfigure(0, weight=1)
        workspace.grid_rowconfigure(0, weight=1)
        main = ctk.CTkScrollableFrame(
            workspace,
            fg_color=COLORS["bg"],
            scrollbar_button_color=COLORS["border"],
            scrollbar_button_hover_color=COLORS["text_muted"],
        )
        main.grid(row=0, column=0, sticky="nsew")
        self.main_frame = main
        self._bind_card_area_mousewheel(main)

        def reveal_tab_target(event):
            # Tk sends TraverseIn only to the final keyboard target. Ordinary
            # clicks and intermediate FocusIn events must not move the view.
            target = event.widget
            parent = getattr(target, "master", None)
            while parent is not None:
                if isinstance(parent, ctk.CTkScrollableFrame):
                    canvas = parent._parent_canvas
                    top = target.winfo_rooty() - canvas.winfo_rooty()
                    bottom = top + target.winfo_height()
                    height = canvas.winfo_height()
                    if top < 0:
                        canvas.yview_scroll(top - 8, "units")
                    elif bottom > height:
                        canvas.yview_scroll(bottom - height + 8, "units")
                    target = canvas
                parent = getattr(parent, "master", None)

        self.bind("<<TraverseIn>>", reveal_tab_target, add="+")

        for col, bot in enumerate(BOT_ORDER):
            self.cards[bot] = self._build_bot_card(main, bot, col)
        can_start_worker = current_binding() is None
        can_start_cross_worker = can_start_worker and all((Path(PROJECT_ROOT) / source).is_file() for source in (
            "tools/cross_observed_sim_training.py", "tools/cross_retention_holdout.py", "trading/observed_cross_sim_campaign.py",
        ))
        self.training_panel = TrainingStatusPanel(
            main, compact=True, on_research_start=self._start_research,
            on_spot_research_start=lambda: self._start_research(bot="SPOT"),
            on_research_evaluate=self._evaluate_research,
            on_research_finish=self._research_finished,
            on_research_cancel=self._cancel_research,
            on_observed_worker_start=self._start_observed_sim_worker if can_start_worker else None,
            on_cross_worker_start=(lambda: self._start_observed_sim_worker(bot="CROSS")) if can_start_cross_worker else None,
            on_observed_worker_stop=self._stop_observed_sim_worker if can_start_worker else None)
        self.training_panel.set_cards(training_status_cards(None))
        # CTk scrollbars flush pending geometry during construction. Place
        # cards only once the viewport and persisted visibility are known.
        self._current_card_columns = self._card_columns_for_width(main._parent_canvas.winfo_width())
        main.bind("<Configure>", self._on_main_resize, add="+")
        self._refresh_visibility_layout()

    def _start_research_serving_gui(self):
        """Explicit LAB GUI process using the existing Research tree owner."""
        from hashlib import sha256
        from tkinter import filedialog
        from research_serving import current_binding, lab_profile_selected, read_lab_manifest
        if current_binding() is not None or not lab_profile_selected():
            return
        if (getattr(self, "_ui_dispatch_closed", False)
                or getattr(self, "_clean_shutdown_completed", False)):
            return
        try:
            manager = self._research_manager
            if manager is not None and manager.snapshot().get("active") is True:
                raise RuntimeError("existing Research ownership is still active")
            manifest = filedialog.askopenfilename(parent=self, title="Deklarierte LAB-Eingaben waehlen",
                filetypes=[("LAB JSON", "*.json")])
            if not manifest:
                return
            _, _, lab_raw = read_lab_manifest(manifest)
            lab_sha256 = sha256(lab_raw).hexdigest()
            workspace = filedialog.askdirectory(parent=self, title="Research-Arbeitsbereich in B/tmp waehlen", mustexist=True)
            if (not workspace or getattr(self, "_ui_dispatch_closed", False)
                    or getattr(self, "_clean_shutdown_completed", False)):
                return
            if manager is None:
                from research_process_manager import ResearchProcessManager
                manager = ResearchProcessManager(PROJECT_ROOT)
                self._research_manager = manager
            manager.start(Path(workspace), gui_lab_manifest=Path(manifest), gui_lab_sha256=lab_sha256)
        except Exception as error:
            self.status_text.set("Research-Oberflaeche nicht gestartet (" + type(error).__name__ + ")")
        self._refresh_training_status()

    def _start_research(self, *, bot="TREND"):
        """Explicitly start SIM collection; evaluation is a separate UI action."""
        from research_serving import current_binding
        if current_binding() is not None:
            self.status_text.set("LAB-Serving erteilt keine Trainingsfreigabe.")
            return
        if (getattr(self, "_ui_dispatch_closed", False)
                or getattr(self, "_clean_shutdown_completed", False)):
            return
        try:
            manager = self._research_manager
            if manager is not None and manager.snapshot().get("active") is True:
                return
            from tkinter import filedialog
            workspace_base = filedialog.askdirectory(
                parent=self, title="SIM-Research-Arbeitsbereich w\u00e4hlen",
                mustexist=True)
            # A native modal picker runs a nested Tk loop. Recheck ownership
            # before allocating a child with the selected bot.
            if (not workspace_base
                    or getattr(self, "_ui_dispatch_closed", False)
                    or getattr(self, "_clean_shutdown_completed", False)
                    or self._research_manager is not manager):
                return
            if manager is None:
                from research_process_manager import ResearchProcessManager
                manager = ResearchProcessManager(PROJECT_ROOT)
                self._research_manager = manager
            start_options = {} if bot == "TREND" else {"bot": bot}
            manager.start(Path(workspace_base), **start_options)
        except Exception as exc:
            try:
                self.status_text.set("Research nicht gestartet (" + type(exc).__name__ + ")")
            except Exception:
                pass
        self._refresh_training_status()

    def _evaluate_research(self):
        """End the ready collection and request its bot's research action."""
        from research_serving import current_binding
        if current_binding() is not None:
            self.status_text.set("LAB-Serving erteilt keine Trainingsfreigabe.")
            return
        if (getattr(self, "_ui_dispatch_closed", False)
                or getattr(self, "_clean_shutdown_completed", False)):
            return
        manager = getattr(self, "_research_manager", None)
        if manager is None:
            return
        try:
            current = manager.snapshot()
            if current.get("active") is not True or current.get("state") != "ready":
                return
            mode = "corpus" if current.get("bot") == "SPOT" else "fit"
            manager.request(mode=mode, max_job_seconds=900)
        except Exception as exc:
            try:
                self.status_text.set("Research-Auswertung nicht gestartet (" + type(exc).__name__ + ")")
            except Exception:
                pass
        self._refresh_training_status()

    def _cancel_research(self):
        manager = getattr(self, "_research_manager", None)
        if manager is None:
            return
        try:
            manager.cancel()
        except Exception as exc:
            try:
                self.status_text.set("Research-Abbruch nicht best\u00e4tigt (" + type(exc).__name__ + ")")
            except Exception:
                pass
        self._refresh_training_status()

    def _research_finished(self, _snapshot):
        if not getattr(self, "_ui_dispatch_closed", False):
            self.after(0, self._refresh_training_status)

    def _start_observed_sim_worker(self, *, bot="FUTURES"):
        from tkinter import messagebox

        from launcher.core.observed_sim_worker import ObservedSimWorker
        from launcher.ui.dialogs.observed_sim_worker import ask_observed_sim_worker
        from research_serving import current_binding

        if current_binding() is not None or self._ui_dispatch_closed:
            return
        worker = getattr(self, "_observed_sim_worker", None)
        if worker is not None and worker.snapshot()["active"]:
            return
        remembered = getattr(self, "_observed_sim_worker_settings", {})
        settings = ask_observed_sim_worker(self, bot=bot, initial=remembered.get(bot))
        if settings is None or self._ui_dispatch_closed:
            return
        worker = getattr(self, "_observed_sim_worker", None)
        try:
            if worker is None:
                worker = ObservedSimWorker(self.tool_processes, python=_get_python_exe(), project_root=PROJECT_ROOT)
                self._observed_sim_worker = worker
            worker.start(settings)
        except (OSError, RuntimeError, ValueError) as exc:
            messagebox.showerror(f"{bot} SIM worker", str(exc), parent=self)
            return
        self._observed_sim_worker_settings = {**remembered, bot: dict(settings)}
        self.training_panel.set_observed_worker_active(True)
        self._refresh_training_status()

    def _stop_observed_sim_worker(self):
        from launcher.core.bot_controller import _start_critical_worker

        worker = getattr(self, "_observed_sim_worker", None)
        target = worker.stop_target() if worker is not None else None
        if target is None:
            return

        def stop():
            try:
                stopped = worker.stop(target)
            except (OSError, RuntimeError):
                stopped = False

            def publish():
                if not stopped and worker.snapshot()["state"] == "stop_unconfirmed":
                    self.status_text.set("SIM training worker did not stop. Retry before updating.")
                self._refresh_training_status()

            self.post_ui(publish)

        try:
            _start_critical_worker(self, stop, name="stop-observed-sim-worker")
        except RuntimeError:
            self.status_text.set("SIM training worker stop could not be started.")

    def _refresh_training_status(self):
        """Bounded read-only I/O off Tcl's event thread; never start training."""
        from research_serving import current_binding
        if current_binding() is not None:
            self.training_panel.set_cards(training_status_cards(None))
            return  # Serving mode has no training reader/corpus capability.
        if self._ui_dispatch_closed:
            return
        if getattr(self, "_training_status_after_id", None) is None:
            def next_poll():
                self._training_status_after_id = None
                self._refresh_training_status()

            self._training_status_after_id = self.after(5_000, next_poll)
        if self._training_status_busy:
            return
        self._training_status_busy = True

        def read_status():
            research_snapshot = None
            worker_snapshot = None
            try:
                from trading.training_status import read_training_ui_status
                status = read_training_ui_status(PROJECT_ROOT)
                manager = getattr(self, "_research_manager", None)
                if manager is not None:
                    research_snapshot = manager.snapshot()
                    status["research_process"] = research_snapshot
                    review_root = manager.review_root
                    if review_root is not None:
                        saved = read_training_ui_status(review_root)
                        job = saved.get("capture_training_job")
                        if isinstance(job, dict) and job.get("unavailable") is not True:
                            status["capture_training_job"] = job
                        review = saved.get("original_model_review")
                        if (isinstance(review, dict)
                                and review.get("reason") != "model_review_missing"):
                            status["original_model_review"] = review
            except Exception:
                status = None
            worker = getattr(self, "_observed_sim_worker", None)
            worker_target = worker.stop_target() if worker is not None else None
            if worker is not None:
                try:
                    worker_snapshot = worker.snapshot()
                except (OSError, RuntimeError):
                    status = dict(status or {}, observed_sim_worker={"state": "unavailable"})
                else:
                    status = dict(status or {}, observed_sim_worker=worker_snapshot)
            cards = training_status_cards(status)

            def publish():
                self._training_status_busy = False
                current_worker = getattr(self, "_observed_sim_worker", None)
                if (current_worker is not worker
                        or worker is not None and worker.stop_target() is not worker_target):
                    self._refresh_training_status()
                    return
                self.training_panel.set_cards(cards)
                if research_snapshot is not None:
                    self.training_panel.set_research_state(research_snapshot)
                if worker_snapshot is not None:
                    self.training_panel.set_observed_worker_active(worker_snapshot["active"])

            if not self.post_ui(publish):
                # A saturated best-effort UI queue must not disable future
                # reads permanently. No Tk objects are touched by this worker.
                self._training_status_busy = False

        try:
            threading.Thread(target=read_status, name="training-status-read", daemon=True).start()
        except RuntimeError:
            self._training_status_busy = False
            self.training_panel.set_cards(training_status_cards(None))

    def _bind_card_area_mousewheel(self, frame) -> None:
        """Make mouse-wheel scrolling work over child widgets in bot cards."""
        canvas = getattr(frame, "_parent_canvas", None)
        if canvas is None:
            return
        state = {"inside": False}

        def _has_own_scroll(widget, below: bool) -> bool:
            while widget is not None and widget is not frame:
                if isinstance(widget, tk.Text):
                    return True
                if isinstance(widget, ctk.CTkScrollableFrame):
                    first, last = widget._parent_canvas.yview()
                    return last < 1.0 if below else first > 0.0
                widget = getattr(widget, "master", None)
            return False

        def _pointer_over_canvas(event) -> bool:
            try:
                x_root = int(getattr(event, "x_root", canvas.winfo_pointerx()))
                y_root = int(getattr(event, "y_root", canvas.winfo_pointery()))
                left = int(canvas.winfo_rootx())
                top = int(canvas.winfo_rooty())
                right = left + int(canvas.winfo_width())
                bottom = top + int(canvas.winfo_height())
                return left <= x_root <= right and top <= y_root <= bottom
            except Exception:
                return bool(state["inside"])

        def _wheel(event):
            if not state["inside"] and not _pointer_over_canvas(event):
                return None
            speed = 36
            if getattr(event, "num", None) == 4:
                units = -speed
            elif getattr(event, "num", None) == 5:
                units = speed
            else:
                delta = int(getattr(event, "delta", 0) or 0)
                if delta == 0:
                    return None
                steps = max(1, abs(delta) // 120) * speed
                units = -steps if delta > 0 else steps
            if _has_own_scroll(getattr(event, "widget", None), below=units > 0):
                return None
            canvas.yview_scroll(units, "units")
            return "break"

        def _enter(_event=None):
            state["inside"] = True

        def _leave(_event=None):
            state["inside"] = False

        # Handle main-window descendants before CTk's application-wide binding.
        # Other toplevel windows keep their own wheel handling.
        self.bind("<MouseWheel>", _wheel, add="+")
        self.bind("<Button-4>", _wheel, add="+")
        self.bind("<Button-5>", _wheel, add="+")
        frame.bind("<Enter>", _enter)
        frame.bind("<Leave>", _leave)

    def _schedule_main_scrollregion(self, _event=None) -> None:
        """Coalesce geometry bursts without delaying any data/status refresh."""
        if getattr(self, "_scrollregion_update_id", None) is None:
            self._scrollregion_update_id = self.after_idle(self._run_main_scrollregion_update)

    def _run_main_scrollregion_update(self) -> None:
        try:
            self._refresh_main_scrollregion()
        finally:
            self._scrollregion_update_id = None

    def _refresh_main_scrollregion(self) -> None:
        """Force CTk's canvas to know the full dynamic card grid height."""
        frame = getattr(self, "main_frame", None)
        if frame is None:
            return
        canvas = getattr(frame, "_parent_canvas", None)
        if canvas is None:
            return
        try:
            bbox = canvas.bbox("all")
            req_w = max(canvas.winfo_width(), frame.winfo_reqwidth())
            req_h = max(canvas.winfo_height(), frame.winfo_reqheight()) + 24
            if bbox:
                region = (
                    min(0, int(bbox[0])),
                    min(0, int(bbox[1])),
                    max(req_w, int(bbox[2])),
                    max(req_h, int(bbox[3]) + 24),
                )
            else:
                region = (0, 0, req_w, req_h)
            current = canvas.tk.splitlist(canvas.cget("scrollregion"))
            if tuple(map(float, current)) != region:
                canvas.configure(scrollregion=region)
        except Exception:
            pass

    def _on_main_resize(self, event):
        cols = self._card_columns_for_width(getattr(event, "width", 0))
        if cols != getattr(self, "_current_card_columns", None):
            self._current_card_columns = cols
            self._refresh_visibility_layout()
        else:
            self._schedule_main_scrollregion()

    def _build_bot_card(self, parent, name: str, col: int):
        meta = BOT_META[name]
        accent = meta["accent"]
        is_futures = meta["is_futures"]

        card = ctk.CTkFrame(parent, fg_color=COLORS["panel"], corner_radius=14,
                             border_width=1, border_color=COLORS["border"])
        card.grid_columnconfigure(0, weight=1)
        # Transparent layout frames need no rounded-corner canvas shapes.

        #  ROW 0: Header 
        head = ctk.CTkFrame(card, fg_color="transparent", corner_radius=0)
        head.grid(row=0, column=0, sticky="ew", padx=20, pady=(16, 6))
        head.grid_columnconfigure(0, weight=1)
        head.grid_columnconfigure(1, weight=0)

        name_block = ctk.CTkFrame(head, fg_color="transparent", corner_radius=0)
        name_block.grid(row=0, column=0, rowspan=2, sticky="nw")
        ctk.CTkLabel(name_block, text=meta["label"],
                      font=ctk.CTkFont(self.display_font, 21, "bold"),
                      text_color=COLORS["text"], anchor="w", height=24
                      ).pack(anchor="w")
        # Signature underline  the one accent that carries "Obsidian"
        # (brighter violet from the logo arrowhead, slightly bolder).
        ctk.CTkFrame(name_block, fg_color=COLORS["violet"], height=3, width=48,
                      corner_radius=2).pack(anchor="w", pady=(5, 2))

        subtitle_row = ctk.CTkFrame(name_block, fg_color="transparent", corner_radius=0)
        subtitle_row.pack(anchor="w", pady=(2, 0))
        capture_label = capture_tooltip = None
        if name == "FUTURES":
            # Reuse the common subtitle footprint so capture evidence never
            # adds a header row or shifts this card's metrics below its peers.
            quality = capture_runtime_quality({}, now_monotonic=0.0, now_wall=0.0)
            capture_label = ctk.CTkLabel(subtitle_row, text="Captures · Not assessed",
                font=ctk.CTkFont(FONT_BODY, 11), text_color=COLORS["text_muted"], height=18)
            capture_label.pack(side="left")
            capture_tooltip = attach_tooltip(capture_label, quality["detail"])
        else:
            ctk.CTkLabel(subtitle_row, text=meta["subtitle"],
                          font=ctk.CTkFont(FONT_BODY, 11),
                          text_color=COLORS["text_muted"], height=18
                          ).pack(side="left")

        status_row = ctk.CTkFrame(head, fg_color="transparent", corner_radius=0)
        status_row.grid(row=2, column=0, columnspan=2, sticky="w", pady=(4, 0))
        led = ctk.CTkLabel(status_row, text="●",
                            font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                            text_color=COLORS["text_muted"])
        led.pack(side="left", padx=(0, 6))
        status_var = ctk.StringVar(value="Stopped")
        ctk.CTkLabel(status_row, textvariable=status_var,
                      font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                      text_color=COLORS["text_muted"]
                      ).pack(side="left")

        # AI-Mode Badge (LLM vs Keyword Fallback)
        # Wird in _refresh aktualisiert basierend auf Ollama-Status + Bot-Logs
        ctk.CTkLabel(status_row, text="  ",
                      font=ctk.CTkFont(FONT_BODY, 11),
                      text_color=COLORS["text_subtle"]
                      ).pack(side="left", padx=(8, 0))
        ai_badge_var = ctk.StringVar(value="AI: ")
        ai_badge = ctk.CTkLabel(status_row, textvariable=ai_badge_var,
                                  font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                                  text_color=COLORS["text_muted"])
        ai_badge.pack(side="left")
        attach_tooltip(
            ai_badge,
            "Decision engine for this bot:\n"
            " LLM = Ollama AI is analyzing each setup (full prompt)\n"
            " Keyword = Fallback mode using keyword rules only\n"
            "  (used when LLM is offline or unreachable)",
            delay_ms=400
        )

        # Keep the shared scaled action-row footprint even for the mechanical
        # Trend card. Default empty CTk frames request 200px; 30 matches the
        # real buttons without a dummy control or a large empty header.
        action_frame = ctk.CTkFrame(head, fg_color="transparent", corner_radius=0, width=1, height=30)
        action_frame.grid(row=1, column=1, sticky="ne", padx=(12, 0), pady=(8, 0))

        prompt_btn = None
        if meta.get("uses_llm", True):
            prompt_btn = keyboard_button(
                action_frame, text="Prompt",
                width=76, height=30, corner_radius=6,
                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                fg_color="transparent", hover_color=COLORS["panel_hover"],
                text_color=COLORS["text_dim"],
                border_width=1, border_color=COLORS["border"],
                command=lambda n=name: self._open_prompt_editor(n)
            )
            prompt_btn.pack(side="left", padx=(0, 5))
            attach_tooltip(
                prompt_btn,
                "Edit the AI prompt for this bot.\n"
                "Changes are saved to prompts/*.txt and loaded fresh on the\n"
                "next LLM call  restart the bot to be safe.",
                delay_ms=400
            )

        if name == "CROSS":
            reb = keyboard_button(
                action_frame, text="Rebalance",
                width=90, height=30, corner_radius=6,
                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                fg_color="#6D28D9", hover_color="#5b21b6",
                text_color="#ffffff", border_width=0,
                command=self._force_cross_rebalance
            )
            reb.pack(side="left", padx=(0, 5))
            attach_tooltip(
                reb,
                "Force CROSS to rebuild its long/short book NOW\n"
                "(re-ranks the universe, dollar-neutral). Acts within ~60s,\n"
                "no restart. Use when the book opened short  e.g. a target\n"
                "coin was delisting. Only works while CROSS is running.",
                delay_ms=400
            )

        emerg = None
        if is_futures:
            emerg = keyboard_button(
                action_frame, text="Close & Stop",
                width=108, height=30, corner_radius=6,
                font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                fg_color="#2d0f0c", hover_color="#3d1410",
                text_color=COLORS["danger"],
                border_width=1, border_color=COLORS["danger"],
                command=lambda n=name: self._emergency_close_futures_and_stop(n)
            )
            emerg.pack(side="left", padx=(0, 5))
            self.emergency_btns[name] = emerg
            if name == "FUTURES":
                self.emergency_btn = emerg
            attach_tooltip(
                emerg,
                f"Immediately stop the {meta['label']} bot.\n"
                "In SIMULATION: clears all virtual positions.\n"
                "In LIVE: closes positions with reduceOnly orders.",
                delay_ms=400
            )

        # SIM/LIVE badge
        is_sim = self.config[name].get("SIMULATION", True)
        sim_btn = keyboard_button(
            head,
            width=68, height=30, corner_radius=6,
            font=ctk.CTkFont(FONT_BODY, 12, "bold"),
            border_width=0,
            command=lambda n=name: self._toggle_simulation(n),
            **simulation_badge_style(is_sim),
        )
        sim_btn.grid(row=0, column=1, sticky="ne", padx=(12, 0))
        attach_tooltip(
            sim_btn,
            "Toggle SIMULATION  LIVE mode.\n"
            "SIM: paper trading with a fake 1000 USDT balance.\n"
            "LIVE: real money via the configured exchange API.\n"
            "Switching to LIVE requires explicit confirmation.",
            delay_ms=400
        )

        #  ROW 1: PnL Hero in tinted Container-Box 
        hero_wrap = ctk.CTkFrame(card, fg_color=COLORS["bg"], corner_radius=10,
                                    border_width=1, border_color=COLORS["border_soft"])
        hero_wrap.grid(row=2, column=0, sticky="ew", padx=18, pady=(4, 10))

        hero = ctk.CTkFrame(hero_wrap, fg_color="transparent", corner_radius=0)
        hero.pack(fill="x", padx=14, pady=10)
        hero.grid_columnconfigure(0, weight=1)

        pnl_block = ctk.CTkFrame(hero, fg_color="transparent", corner_radius=0)
        pnl_block.grid(row=0, column=0, sticky="w")
        pnl_title_var = ctk.StringVar(value="REALIZED")
        ctk.CTkLabel(pnl_block, textvariable=pnl_title_var,
                      font=ctk.CTkFont(self.display_font, 11, "bold"),
                      text_color=COLORS["text_dim"], anchor="w", height=16
                      ).pack(fill="x", pady=(0, 3))

        # Profit inline mit USDT-Suffix daneben (statt darunter)
        pnl_row = ctk.CTkFrame(pnl_block, fg_color="transparent", corner_radius=0)
        pnl_row.pack(anchor="w")
        pnl_var = ctk.StringVar(value="+0.00")
        pnl_lbl = ctk.CTkLabel(pnl_row, textvariable=pnl_var,
                                font=ctk.CTkFont(self.mono_font, 30, "bold"),
                                text_color=COLORS["text_dim"], anchor="w")
        pnl_lbl.pack(side="left")
        ctk.CTkLabel(pnl_row, text=" USDT",
                      font=ctk.CTkFont(FONT_BODY, 11),
                      text_color=COLORS["text_subtle"], height=16
                      ).pack(side="left", anchor="s", pady=(0, 6))

        #  Unrealized PnL (Live-Wert offener Positionen) 
        unr_row = ctk.CTkFrame(pnl_block, fg_color="transparent", corner_radius=0)
        unr_row.pack(anchor="w", pady=(4, 0))
        unrealized_title = ctk.CTkLabel(unr_row, text="UNREALIZED",
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=COLORS["text_subtle"], height=18)
        unrealized_title.pack(side="left", padx=(0, 6))
        if name == "FUTREND":
            attach_tooltip(unrealized_title,
                "Bewertung aus dem Bot-State; keine bestaetigte aktuelle Kontozuordnung.", delay_ms=400)
        unr_var = ctk.StringVar(value="")
        unr_lbl = ctk.CTkLabel(unr_row, textvariable=unr_var,
                                font=ctk.CTkFont(self.mono_font, 13, "bold"),
                                text_color=COLORS["text_muted"], height=18)
        unr_lbl.pack(side="left")
        ctk.CTkLabel(unr_row, text="USDT",
                      font=ctk.CTkFont(FONT_BODY, 11),
                      text_color=COLORS["text_subtle"], height=16
                      ).pack(side="left", anchor="s", pady=(0, 3), padx=(4, 0))
        attach_tooltip(unr_lbl,
                        "Aktueller nicht-realisierter Gewinn/Verlust aller offenen Positionen.\n"
                        "Futures: Live aus der Positions-Tabelle.\n"
                        "Spot: berechnet aus aktuellen Tickerpreisen (alle 15s).\n"
                        " = keine offenen Positionen.",
                        delay_ms=400)

        # 4 Mini-Stats  kompakter und ohne eigene Container
        stats = ctk.CTkFrame(hero, fg_color="transparent", corner_radius=0)
        stats.grid(row=1, column=0, sticky="ew", pady=(10, 0))
        for column in range(5):
            stats.grid_columnconfigure(column, weight=1, uniform="metrics")

        open_var = ctk.StringVar(value="0")
        total_var = ctk.StringVar(value="0")
        today_var = ctk.StringVar(value="OFFEN" if name == "FUTREND" else "0")
        today_observed_var = ctk.StringVar(value="") if name == "FUTREND" else None
        wr_var = ctk.StringVar(value="")

        cells_data = [("OPEN", open_var, COLORS["text"]),
                       ("TOTAL", total_var, COLORS["text"]),
                       ("TODAY", today_var, COLORS["text"]),
                       ("WIN-%", wr_var, COLORS["text"])]
        for col_i, (label, var, col_color) in enumerate(cells_data):
            cell = ctk.CTkFrame(stats, fg_color="transparent", corner_radius=0)
            cell.grid(row=0, column=col_i, sticky="nsew", padx=3)
            stat_label = ctk.CTkLabel(cell, text=label,
                          font=ctk.CTkFont(self.display_font, 11, "bold"),
                          text_color=COLORS["text_muted"], height=16)
            stat_label.pack()
            if name == "FUTREND" and label == "TODAY":
                attach_tooltip(stat_label,
                    "LIVE: bezeugter Tages-Snapshot zum letzten Metricsrefresh\n"
                    "(etwa alle 5 Sekunden), keine synchrone Kontobestaetigung.\n"
                    "PnL / POS zeigt Tagesgewinn/-verlust und abgeschlossene Tagespositionen.\n"
                    "POS zaehlt keine Teilverkaufsfragmente oder offenen Positionen.\n"
                    "Beide Angaben koennen unabhaengig OFFEN sein; TOTAL bleibt der Lebenszeitwert.", delay_ms=400)
            if name == "FUTREND" and label == "OPEN":
                attach_tooltip(stat_label,
                    "Anzahl aus dem Bot-State; keine bestaetigte aktuelle Kontozuordnung.", delay_ms=400)
            ctk.CTkLabel(cell, textvariable=var,
                          font=ctk.CTkFont(self.mono_font, 14, "bold"),
                          text_color=col_color, height=24
                          ).pack(pady=(2, 0))

        #  PAYOFF-Zelle (-Win / |-Loss|)  die Edge-Kennzahl 
        payoff_var  = ctk.StringVar(value="")
        payoff_detail = ctk.StringVar(value="")
        payoff_cell = ctk.CTkFrame(stats, fg_color="transparent", corner_radius=0)
        payoff_cell.grid(row=0, column=len(cells_data), sticky="nsew", padx=3)
        ctk.CTkLabel(payoff_cell, text="PAYOFF",
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=COLORS["text_subtle"], height=16
                      ).pack()
        payoff_lbl = ctk.CTkLabel(payoff_cell, textvariable=payoff_var,
                                   font=ctk.CTkFont(self.mono_font, 14, "bold"),
                                   text_color=COLORS["text_dim"], height=24)
        payoff_lbl.pack(pady=(2, 0))
        ctk.CTkLabel(payoff_cell, textvariable=payoff_detail,
                      font=ctk.CTkFont(self.mono_font, 10),
                      text_color=COLORS["text_subtle"], height=12
                      ).pack()
        attach_tooltip(payoff_lbl,
                        "Payoff-Faktor = ØGewinn / |ØVerlust|.\n"
                        "Grün = positiver Erwartungswert bei aktueller Win-Rate,\n"
                        "Gelb = grenzwertig, Rot = negativer Erwartungswert.\n"
                        "N/A = no losing trade sample; normalized expectancy unavailable.\n"
                        "Faustregel: bei 67% WR brauchst du  ~0.49.",
                        delay_ms=400)

        if today_observed_var is not None:
            # The compact TODAY cell keeps the economic figure. Its separate
            # full-width note remains readable without a tooltip or aggregation.
            today_note = ctk.CTkLabel(hero, textvariable=today_observed_var,
                          font=ctk.CTkFont(FONT_BODY, 11),
                          text_color=COLORS["text_muted"], height=34,
                          anchor="w", justify="left", width=1)
        else:
            today_note = ctk.CTkFrame(hero, fg_color="transparent", corner_radius=0, width=1, height=34)
        today_note.grid(row=2, column=0, sticky="ew", pady=(4, 0))
        if today_observed_var is None:
            today_note.grid_remove()

        # Historical context follows the primary metrics and parameter controls.
        spark_wrap = ctk.CTkFrame(card, fg_color=COLORS["panel_alt"],
                                   border_color=COLORS["border"], border_width=1,
                                   corner_radius=10)
        spark_wrap.grid(row=4, column=0, sticky="ew", padx=18, pady=(8, 2))
        spark_wrap.grid_columnconfigure(0, weight=1)

        spark_head = ctk.CTkFrame(spark_wrap, fg_color="transparent", corner_radius=0)
        spark_head.grid(row=0, column=0, sticky="ew", padx=12, pady=(4, 0))
        ctk.CTkLabel(spark_head, text="PNL TREND",
                      font=ctk.CTkFont(self.display_font, 10, "bold"),
                      text_color=COLORS["text_dim"]
                      ).pack(side="left")
        ctk.CTkLabel(spark_head, text="last ~30 closed trades",
                      font=ctk.CTkFont(FONT_BODY, 10),
                      text_color=COLORS["text_subtle"]
                      ).pack(side="right")

        sparkline = Sparkline(spark_wrap, height=30)
        sparkline.grid(row=1, column=0, sticky="ew", padx=12, pady=(0, 8))
        attach_tooltip(sparkline,
                        ("LIVE FUTREND: urspruengliche Trade-Werte; spaetere\n"
                         "Settlementkorrekturen sind im Verlauf nicht enthalten."
                         if name == "FUTREND" else
                         "Kumulierter realisierter PnL ueber die letzten ~30\n"
                         "abgeschlossenen Trades. Gruen = aktuell im Plus,\n"
                         "rot = im Minus. Aktualisiert alle 15s."),
                        delay_ms=400)
        # Alias used by body_widgets visibility handling.
        spark_row = spark_wrap

        param_wrap = ctk.CTkFrame(card, fg_color=COLORS["panel_alt"], corner_radius=10,
                                  border_width=1, border_color=COLORS["border_soft"])
        param_wrap.grid(row=3, column=0, sticky="ew", padx=18, pady=(0, 2))
        params_button = keyboard_button(
            param_wrap, text="Parameters", width=122, height=28, corner_radius=5,
            font=ctk.CTkFont(self.display_font, 11, "bold"),
            fg_color="transparent", hover_color=COLORS["panel_hover"],
            text_color=COLORS["accent_text"], command=lambda: self._open_parameter_editor(name),
        )
        params_button.pack(side="left", padx=(12, 0), pady=6)
        unsaved_lbl = ctk.CTkLabel(
            param_wrap, text="", font=ctk.CTkFont(FONT_BODY, 9, "bold"),
            text_color=COLORS["warning"],
        )
        unsaved_lbl.pack(side="left", padx=(10, 0))

        #  ROW 5: Restart Hint 
        restart_hint = ctk.CTkLabel(card, text="", height=16,
                                     font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                                     text_color=COLORS["warning"], anchor="w")
        restart_hint.grid(row=5, column=0, sticky="ew", padx=22, pady=(2, 0))

        #  ROW 6: Separator 
        sep_6 = ctk.CTkFrame(card, fg_color=COLORS["border_soft"], height=1)
        sep_6.grid(row=6, column=0, sticky="ew", padx=22, pady=(4, 0))

        # Actions directly follow the bot identity and runtime state. The
        # original callbacks and refresh-controlled enabled states are retained.
        actions = ctk.CTkFrame(card, fg_color="transparent", corner_radius=0, height=46)
        actions.grid(row=1, column=0, sticky="ew", padx=18, pady=(4, 10))
        actions.grid_propagate(False)
        actions.pack_propagate(False)

        # Container mit pack  die 3 Buttons teilen sich die Breite gleich auf
        btn_row = ctk.CTkFrame(actions, fg_color="transparent", corner_radius=0)
        btn_row.pack(fill="both", expand=True)

        start_btn = keyboard_button(
            btn_row, text="Start", height=32, corner_radius=6,
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            fg_color=COLORS["success"],
            hover_color="#0d9b6c",
            text_color=COLORS["bg"],
            border_width=2,
            border_color="#a7f3d0",
            command=lambda n=name: self._start_bot(n)
        )
        start_btn.pack(side="left", fill="both", expand=True, padx=(0, 3))

        restart_btn = keyboard_button(
            btn_row, text="Restart", height=32, corner_radius=6,
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            fg_color="transparent",
            hover_color="#3a2a10",
            text_color=COLORS["warning"],
            border_width=2, border_color=COLORS["warning"],
            command=lambda n=name: self._restart_bot(n)
        )
        restart_btn.pack(side="left", fill="both", expand=True, padx=3)

        stop_btn = keyboard_button(
            btn_row, text="Stop", height=32, corner_radius=6,
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            fg_color="transparent",
            hover_color="#3a1820",
            text_color=COLORS["danger"],
            border_width=2, border_color=COLORS["danger"],
            command=lambda n=name: self._stop_bot(n)
        )
        stop_btn.pack(side="left", fill="both", expand=True, padx=(3, 0))

        #  ROW 8: Separator 
        sep_8 = ctk.CTkFrame(card, fg_color=COLORS["border_soft"], height=1)
        sep_8.grid(row=8, column=0, sticky="ew", padx=22)

        #  ROW 9: Activity Log  flexible height, grows with window 
        # Log has weight=1 (half of params' weight=2) with a compact minimum, so
        # the log and the params section scale together instead of the log
        # taking a fixed slice and clipping the bottom parameter rows.
        log_outer = ctk.CTkFrame(card, fg_color="transparent", corner_radius=0)
        log_outer.grid(row=9, column=0, sticky="nsew", padx=22, pady=(6, 12))
        card.grid_rowconfigure(9, weight=1, minsize=118)
        log_outer.grid_columnconfigure(0, weight=1)
        log_outer.grid_rowconfigure(1, weight=1)

        log_head = ctk.CTkFrame(log_outer, fg_color="transparent", corner_radius=0)
        log_head.grid(row=0, column=0, sticky="ew", pady=(0, 6))

        ctk.CTkLabel(log_head, text="ACTIVITY LOG",
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=COLORS["text_muted"]
                      ).pack(side="left")

        log_expand_btn = keyboard_button(
            log_head, text="Expand", width=68, height=22, corner_radius=4,
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            fg_color="transparent", hover_color=COLORS["panel_hover"],
            text_color=COLORS["accent_text"], border_width=1,
            border_color=COLORS["border"],
            command=lambda n=name: self._toggle_log_expanded(n),
        )
        log_expand_btn.pack(side="left", padx=(8, 0))
        enable_keyboard_activation(log_expand_btn)
        attach_tooltip(
            log_expand_btn,
            "Log auf 18 Zeilen vergrößern oder auf 8 Zeilen zurückklappen.\n"
            "Filter und Meldungen bleiben unverändert.", delay_ms=400,
        )

        auto_var = ctk.BooleanVar(value=True)
        ctk.CTkSwitch(log_head, text="Auto", variable=auto_var,
                       font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                       text_color=COLORS["text_dim"],
                       progress_color=accent,
                       button_color=COLORS["text"], width=36, height=18
                       ).pack(side="right", padx=(8, 0))

        details_var = ctk.BooleanVar(value=False)
        details_switch = ctk.CTkSwitch(
            log_head, text="Details", variable=details_var,
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            text_color=COLORS["text_dim"],
            progress_color=accent,
            button_color=COLORS["text"], width=36, height=18,
        )
        details_switch.pack(side="right", padx=(8, 0))
        attach_tooltip(
            details_switch,
            "Aus: Ereignisse und Warnungen; Routine nur als Zähler darunter.\n"
            "An: neue Zeilen ohne UI-Filter; Prozess-Vorverdichtung bleibt aktiv.\n"
            "Bereits ausgeblendete Zeilen werden nicht nachgeladen.",
            delay_ms=400,
        )

        keyboard_button(log_head, text="Clear", width=58, height=22,
                       font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                       fg_color="transparent", hover_color=COLORS["panel_hover"],
                       text_color=COLORS["text_muted"],
                       border_width=1, border_color=COLORS["border"], corner_radius=4,
                       command=lambda n=name: self._clear_card_log(n)
                       ).pack(side="right")

        log_wrap = ctk.CTkFrame(log_outer, fg_color=COLORS["bg"], corner_radius=8,
                              height=1)
        log_wrap.grid(row=1, column=0, sticky="nsew")

        log_box = tk.Text(
            log_wrap, bg=COLORS["bg"], fg=COLORS["text_dim"],
            font=(self.mono_font, 11), width=1, height=8,
            insertbackground=COLORS["text"],
            highlightthickness=0, bd=0, relief="flat",
            padx=12, pady=10, wrap="word",
            selectbackground=COLORS["border"]
        )
        log_box.pack(side="left", fill="both", expand=True)

        def _follow_log_resize(_event):
            # Geometry may settle after the toggle's idle callback. Follow the
            # actual Text resize as well, so shrinking does not lose the tail.
            if auto_var.get():
                log_box.after_idle(
                    lambda: log_box.see("end")
                    if log_box.winfo_exists() and auto_var.get() else None
                )

        log_box.bind("<Configure>", _follow_log_resize, add="+")

        scrollbar = tk.Scrollbar(log_wrap, command=log_box.yview,
                                  bg=COLORS["panel"], troughcolor=COLORS["bg"],
                                  activebackground=COLORS["text_muted"],
                                  borderwidth=0, highlightthickness=0)
        scrollbar.pack(side="right", fill="y")
        log_box.config(yscrollcommand=scrollbar.set)

        # Wrap-Lines: kleine Einrckung damit Continuations sichtbar zur
        # gleichen Message gehren, aber NICHT so viel dass bei 3 schmalen
        # Cards der Text gequetscht wird. KEIN extra vertikales Spacing
        # zwischen Entries  das erzeugte nervige Gaps.
        _WRAP_INDENT = 20

        log_box.tag_configure("time",   foreground=COLORS["text_muted"])
        log_box.tag_configure("info",   foreground=COLORS["text_dim"],
                                lmargin2=_WRAP_INDENT)
        log_box.tag_configure("warn",   foreground=COLORS["warning"],
                                lmargin2=_WRAP_INDENT)
        log_box.tag_configure("error",  foreground=COLORS["danger"],
                                lmargin2=_WRAP_INDENT)
        log_box.tag_configure("win",    foreground=COLORS["success"],
                                lmargin2=_WRAP_INDENT)
        log_box.tag_configure("monitor", foreground="#60a5fa",
                                lmargin2=_WRAP_INDENT)
        log_box.tag_configure("buy",    foreground=COLORS["success"],
                                lmargin2=_WRAP_INDENT)
        log_box.tag_configure("sell",   foreground="#22d3ee",
                                lmargin2=_WRAP_INDENT)
        log_box.tag_configure("system", foreground=COLORS["purple"],
                                font=(self.mono_font, 11, "bold"),
                                lmargin2=_WRAP_INDENT)

        # Badge-Style Tags  kein spacing1/3 damit keine Gaps entstehen
        _badge_font = (self.mono_font, 9, "bold")
        log_box.tag_configure(
            "badge_info",
            background="#0b2a3a", foreground="#22d3ee",
            font=_badge_font, lmargin1=2, lmargin2=2
        )
        log_box.tag_configure(
            "badge_ki",
            background="#1e1b3a", foreground="#a78bfa",
            font=_badge_font, lmargin1=2, lmargin2=2
        )
        log_box.tag_configure(
            "badge_error",
            background="#3a1820", foreground="#f87171",
            font=_badge_font, lmargin1=2, lmargin2=2
        )
        log_box.tag_configure(
            "badge_warn",
            background="#3a2a10", foreground="#fbbf24",
            font=_badge_font, lmargin1=2, lmargin2=2
        )
        log_box.tag_configure(
            "badge_ok",
            background="#0b3a25", foreground="#34d399",
            font=_badge_font, lmargin1=2, lmargin2=2
        )
        log_box.tag_configure(
            "badge_trade",
            background="#0b3a25", foreground="#34d399",
            font=_badge_font, lmargin1=2, lmargin2=2
        )
        log_box.tag_configure(
            "badge_loss",
            background="#3a1820", foreground="#f87171",
            font=_badge_font, lmargin1=2, lmargin2=2
        )
        log_box.tag_configure(
            "badge_monitor",
            background="#1a2a4a", foreground="#60a5fa",
            font=_badge_font, lmargin1=2, lmargin2=2
        )

        log_box.config(state="disabled")

        routine_var = ctk.StringVar(value="Routine hidden: 0")
        routine_label = ctk.CTkLabel(
            log_outer, textvariable=routine_var, anchor="w", height=18,
            font=ctk.CTkFont(FONT_BODY, 10), text_color=COLORS["text_muted"],
        )
        routine_label.grid(row=2, column=0, sticky="ew", padx=2, pady=(3, 0))
        attach_tooltip(routine_label,
                       "Seit Sitzungsbeginn oder Clear. Nur Anzeige verdichtet;\n"
                       "technische Aufzeichnungen bleiben unverändert.", delay_ms=400)

        self._write_log_to_box(log_box, auto_var, "system",
                                 f"{meta['label']} bot ready. Click Start to begin.")

        from launcher.ui.logging_panel import LiveLogDisplayFilter

        body_widgets = [hero_wrap, spark_row, param_wrap, restart_hint,
                         sep_6, actions, sep_8, log_outer]

        return {
            "led":          led,
            "status":       status_var,
            "capture_label": capture_label,
            "capture_tooltip": capture_tooltip,
            "sparkline":    sparkline,
            "pnl_title_var": pnl_title_var,
            "pnl_var":      pnl_var,
            "pnl_lbl":      pnl_lbl,
            "unr_var":      unr_var,
            "unr_lbl":      unr_lbl,
            "open_var":     open_var,
            "total_var":    total_var,
            "today_var":    today_var,
            "today_observed_var": today_observed_var,
            "today_note":    today_note,
            "wr_var":       wr_var,
            "payoff_var":   payoff_var,
            "payoff_lbl":   payoff_lbl,
            "payoff_detail": payoff_detail,
            "accent":       accent,
            "name":         name,
            "start_btn":    start_btn,
            "restart_btn":  restart_btn,
            "stop_btn":     stop_btn,
            "restart_hint": restart_hint,
            "log_box":      log_box,
            "log_expand_btn": log_expand_btn,
            "_log_expanded": False,
            "auto_var":     auto_var,
            "details_var":  details_var,
            "log_filter":   LiveLogDisplayFilter(
                emit_routine_summaries=False, summary_interval_seconds=120.0),
            "routine_var":  routine_var,
            "params_toggle": params_button,
            "sim_btn":      sim_btn,
            "save_btn":     None,
            "unsaved_lbl":  unsaved_lbl,
            "prompt_btn":   prompt_btn,
            "rebalance_btn": reb if name == "CROSS" else None,
            "ai_badge":     ai_badge,
            "ai_badge_var": ai_badge_var,
            "ai_mode":      "unknown",   # 'llm', 'keyword', 'unknown'
            "ai_mode_ts":   0,           # last update time
            "body_widgets": body_widgets,
            "col":          col,
            "frame":        card,
        }

    def _compute_card_pad(self, visible_index: int, visible_count: int) -> tuple[tuple, tuple]:
        """
        Return (padx, pady) for a visible card in the responsive grid.
        """
        cols = max(1, int(getattr(self, "_current_card_columns",
                                  self.MAX_CARD_COLUMNS)))
        col = visible_index % cols
        row = visible_index // cols
        last_row = (visible_count - 1) // cols if visible_count else 0
        left = 0 if col == 0 else 8
        right = 0 if col == cols - 1 else 8
        top = 0 if row == 0 else 14
        bottom = 0 if row == last_row else 14
        return (left, right), (top, bottom)

    def _close_parameter_editor(self, window, name: str, *, after_close=None) -> bool:
        if self._parameter_editor != (name, window):
            return True

        def close_now():
            self._parameter_editor = None
            self.param_rows[name] = {}
            self.bad_hours_rows.pop(name, None)
            self.cards[name]["save_btn"] = None
            self.cards[name].pop("param_status", None)
            self.cards[name].pop("param_actions", None)
            if window.parameter_build is not None:
                window.after_cancel(window.parameter_build)
            window.destroy()
            self.cards[name]["params_toggle"]._canvas.focus_set()

        def close_after_save():
            if self._parameter_editor == (name, window):
                close_now()
                if after_close is not None:
                    after_close()

        hours = self.bad_hours_rows.get(name)
        if hours is not None and not hours.request_close(close_after_save):
            return False
        close_now()
        return True

    def _open_parameter_editor(self, name: str) -> None:
        current = self._parameter_editor
        if current is not None:
            current_name, current_window = current
            if current_name == name:
                current_window.lift()
                current_window.focus_set()
                return
            if not self._close_parameter_editor(
                current_window, current_name, after_close=lambda: self._open_parameter_editor(name)
            ):
                return
        window = ctk.CTkToplevel(self)
        self._parameter_editor = (name, window)
        window.title(f"{name} Parameters")
        window.configure(fg_color=COLORS["bg_alt"])
        width, height = safe_geometry(window, 690, 740, parent=self)
        window.minsize(min(width, 420), min(height, 320))
        force_dark_titlebar(window)
        window.transient(self)
        close = lambda: self._close_parameter_editor(window, name)
        window.protocol("WM_DELETE_WINDOW", close)
        window.bind("<Escape>", lambda _event: close())
        header = ctk.CTkFrame(window, fg_color="transparent")
        header.pack(fill="x", padx=12, pady=(12, 4))
        ctk.CTkLabel(header, text=f"{name} Parameters", font=ctk.CTkFont(FONT_BODY, 16, "bold")
                     ).pack(side="left")
        keyboard_button(header, text="Close", width=72, command=close,
                        fg_color=COLORS["panel_hover"], hover_color=COLORS["border"]).pack(side="right")
        footer = ctk.CTkFrame(window, fg_color="transparent")
        footer.pack(side="bottom", fill="x", padx=12, pady=(4, 12))
        accent = BOT_META[name]["accent"]
        footer.grid_columnconfigure(0, weight=1)
        save = keyboard_button(footer, text="Save", width=82, state="disabled",
            fg_color="transparent", border_width=2, border_color=accent,
            text_color=COLORS["accent_text"], command=lambda: self._save_params(name))
        save.grid(row=0, column=2)
        reset = keyboard_button(footer, text="Defaults", width=82, state="disabled",
                                fg_color=COLORS["panel_hover"], hover_color=COLORS["border"],
                                command=lambda: self._reset_params(name))
        reset.grid(row=0, column=1, padx=(0, 8))
        self.cards[name]["save_btn"] = save
        status = ctk.CTkLabel(footer, text="", width=0, anchor="w", justify="left")
        status.grid(row=0, column=0, sticky="ew", padx=(4, 8))
        wrap_label_to_width(status)
        self.cards[name]["param_status"] = status
        if name in self._parameter_writes:
            status.configure(text="Saving parameters…")
        loading = ctk.CTkLabel(window, text="Loading parameters…")
        loading.pack(padx=12, pady=12)

        def build():
            window.parameter_build = None
            if self._parameter_editor != (name, window):
                return
            scroll = tk.Frame(window, bg=COLORS["panel_alt"])
            scroll.pack(fill="both", expand=True, padx=12, pady=4)
            canvas = tk.Canvas(scroll, bg=COLORS["panel_alt"], highlightthickness=0,
                               borderwidth=0, yscrollincrement=1)
            scrollbar = ctk.CTkScrollbar(scroll, orientation="vertical", width=14, command=canvas.yview,
                                         fg_color=COLORS["panel_alt"], button_color=COLORS["border"],
                                         button_hover_color=COLORS["text_subtle"])
            canvas.configure(yscrollcommand=scrollbar.set)
            scrollbar.pack(side="right", fill="y")
            canvas.pack(side="left", fill="both", expand=True)
            params = ctk.CTkFrame(canvas, fg_color=COLORS["panel_alt"], corner_radius=0)
            pane = canvas.create_window(0, 0, anchor="nw", window=params)
            params.bind("<Configure>", lambda _event: canvas.configure(scrollregion=canvas.bbox(pane)))
            canvas.bind("<Configure>", lambda event: canvas.itemconfigure(pane, width=event.width))

            def wheel(event):
                if event.num == 4 or event.delta > 0:
                    canvas.yview_scroll(-48, "units")
                elif event.num == 5 or event.delta < 0:
                    canvas.yview_scroll(48, "units")
                else:
                    return None
                return "break"

            def reveal(event):
                target = event.widget
                # Tk emits intermediate FocusIn events for the entire parent
                # chain. Only a control inside the parameter pane can scroll it.
                while target is not None and target is not params:
                    parent = getattr(target, "master", None)
                    if parent is params:
                        break
                    target = parent
                if target is None or target is params:
                    return
                content_height = params.winfo_height()
                top = target.winfo_rooty() - params.winfo_rooty()
                bottom = top + target.winfo_height()
                viewport_top = canvas.canvasy(0)
                height = canvas.winfo_height()
                if top < viewport_top:
                    canvas.yview_moveto(max(0, top - 8) / max(1, content_height))
                elif bottom > viewport_top + height:
                    canvas.yview_moveto((bottom - height + 8) / max(1, content_height))

            window.bind("<MouseWheel>", wheel)
            window.bind("<Button-4>", wheel)
            window.bind("<Button-5>", wheel)
            window.bind("<FocusIn>", reveal, add="+")
            fields = self._build_parameter_fields(params, name, accent)

            def render_next():
                window.parameter_build = None
                if self._parameter_editor != (name, window):
                    return
                try:
                    next(fields)
                except StopIteration:
                    loading.destroy()
                    self.cards[name]["param_actions"] = (save, reset)
                    self._update_parameter_actions(name)
                except Exception as exc:
                    scroll.destroy()
                    self.param_rows[name] = {}
                    self.bad_hours_rows.pop(name, None)
                    loading.configure(text="Could not load parameters. Close and reopen the editor.")
                    self._log_to_card(self.cards[name], "error", f"Parameter editor failed: {exc}")
                else:
                    window.parameter_build = window.after(1, render_next)

            render_next()

        window.parameter_build = window.after(25, build)

    def _build_parameter_fields(self, params_box, name: str, accent: str):
        drafts = self._param_drafts.get(name, {})
        params_box.grid_columnconfigure(0, weight=1)

        # Param-Set abhngig von Bot-Typ. TREND ist jetzt der "Trend"-Bot
        # (eigene Parameter), SPOT bleibt der Momentum-Spot-Bot.
        if name == "CROSS":
            params = PARAM_DEFS_CROSS
        elif name == "FUTREND":
            params = PARAM_DEFS_FUTREND
        elif BOT_META[name]["is_futures"]:
            params = PARAM_DEFS_FUTURES
        elif name == "TREND":
            params = PARAM_DEFS_TREND
        else:
            params = PARAM_DEFS_SPOT
        sections = (
            ("Entry & signals", (
                "NEW_ENTRIES_ENABLED", "MIN_PUMP", "RSI_MAX", "TREND_VOTE_MIN",
                "TREND_SMA_FAST", "TREND_SMA_SLOW", "TREND_CROSS_FAST", "TREND_CROSS_SLOW",
                "TREND_UNIVERSE_SIZE", "XSEC_K", "XSEC_LOOKBACK_HOURS", "XSEC_UNIVERSE_SIZE",
                "MIN_VOLUME", "XSEC_MAX_SPREAD_PCT", "ENTRY_QUALITY_FILTER_ENABLED",
                "ENTRY_QUALITY_MIN_SCORE",
            )),
            ("Position sizing", (
                "BASE_CAPITAL_USDT", "POSITION_SIZE", "POSITION_SIZE_MAX", "LEVERAGE",
                "MAX_GROSS_EXPOSURE_PCT", "MAX_OPEN_TRADES", "MAX_NEW_TRADES_PER_TICK",
                "TREND_VOL_TARGET", "TREND_VOL_TARGET_LOOKBACK",
            )),
            ("Stops & exits", (
                "INITIAL_STOP_LOSS", "PER_LEG_DISASTER_STOP", "LIQ_SAFETY_PCT",
                "ACTIVATION_PROFIT", "PARTIAL_SELL_PCT", "BREAKEVEN_TRIGGER",
                "TRAILING_DISTANCE", "POST_PARTIAL_TRAILING_DISTANCE",
                "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED", "PRE_ACTIVATION_MIN_MFE_PCT",
                "PRE_ACTIVATION_GIVEBACK_PCT", "MFE_FALLBACK_STOP_ENABLED",
                "MFE_FALLBACK_MIN_AGE_MINUTES", "MFE_FALLBACK_MIN_MFE_PCT", "MFE_FALLBACK_EXIT_MOVE_PCT",
                "FAILED_ENTRY_STOP_ENABLED", "FAILED_ENTRY_MAX_AGE_MIN", "FAILED_ENTRY_MIN_MFE_PCT",
                "FAILED_ENTRY_LOSS_PCT", "TREND_EXIT_VOTE", "TREND_EXIT_STALE_LIMIT",
            )),
            ("Risk limits", (
                "MAX_DAILY_LOSS", "MAX_DAILY_LOSS_HARD_MULT", "CRASH_FILTER",
                "OWN_MOMENTUM_WINDOW", "OWN_MOMENTUM_MIN_LOSS_PCT",
            )),
            ("Timing", (
                "SCAN_INTERVAL", "MONITOR_INTERVAL", "COOLDOWN_AFTER_SL", "XSEC_REBALANCE_HOURS",
                "TREND_CHECK_HOURS", "TREND_CHECK_MINUTES",
            )),
        )
        definitions = {param[0]: param for param in params}
        grouped_keys = {key for _, keys in sections for key in keys}
        sections += (("Other settings", tuple(key for key in definitions if key not in grouped_keys)),)
        index = 0
        for title, keys in sections:
            group = [definitions[key] for key in keys if key in definitions]
            if not group:
                continue
            ctk.CTkLabel(params_box, text=title, anchor="w", text_color=COLORS["accent_text"],
                         font=ctk.CTkFont(FONT_BODY, 13, "bold")).grid(
                row=index, column=0, sticky="ew", padx=16, pady=(10, 2),
            )
            index += 1
            for key, label, step, vmin, vmax, fmt, unit, *help_text in group:
                default_val = DEFAULT_CONFIG[name].get(key, 0)
                current = drafts.get(key, self.config[name].get(key, default_val))
                row = ParamRow(
                    params_box, self.mono_font, key, label, current, step, vmin, vmax, fmt, unit, accent,
                    on_change=lambda k, v, n=name: self._on_param_change(n, k, v),
                    tooltip=help_text[0] if help_text else "",
                )
                row.grid(row=index, column=0, sticky="ew", padx=6, pady=1)
                self.param_rows[name][key] = row
                index += 1
                if len(self.param_rows[name]) % 6 == 0:
                    yield

        from launcher.core.bot_controller import parameter_lifecycle_blocker

        bhr = BadHoursRow(
            params_box, bot_name=name, accent=accent, mono_font=self.mono_font,
            post_ui=self.post_ui_lifecycle, critical_workers=self.critical_workers,
            write_blocker=lambda: parameter_lifecycle_blocker(self, name),
        )
        bhr.grid(row=index, column=0, sticky="ew", padx=10, pady=(10, 4))
        self.bad_hours_rows[name] = bhr
        if name == 'FUTREND':
            # Blank is deliberate; an ordinary parameter save never chooses lag.
            policy_box = ctk.CTkFrame(params_box, fg_color='transparent')
            policy_box.grid(row=index + 1, column=0, sticky='ew', padx=10, pady=(4, 10))
            policy_label = ctk.CTkLabel(policy_box, width=0, anchor='w', justify='left',
                text='Maximaler Rückstand bestätigter Tagesdaten (Sekunden)')
            policy_label.pack(fill='x')
            wrap_label_to_width(policy_label)
            policy_value = ctk.CTkEntry(policy_box, placeholder_text='Ganze Sekunden eingeben')
            policy_value.pack(fill='x', pady=3)
            policy_status = ctk.CTkLabel(policy_box, width=0, anchor='w', justify='left',
                text='Keine neue Auswahl. Bestehende Einstellung bleibt unverändert.')
            policy_status.pack(fill='x')
            wrap_label_to_width(policy_status)
            keyboard_button(policy_box, text='Für LIVE-Konto übernehmen',
                command=lambda: self._apply_futrend_coverage_policy_setup(policy_value, policy_status)).pack(anchor='w', pady=3)

    def _toggle_visibility(self, bot: str):
        """Publish a new snapshot so an older save cannot undo this click."""
        self._visible = {**self._visible, bot: not self._visible.get(bot, True)}
        self._update_pill_appearance(bot)
        self._refresh_visibility_layout()
        self._persist_ui_prefs()

    def _update_pill_appearance(self, bot: str):
        pill = self.visibility_pills[bot]
        is_visible = self._visible.get(bot, True)
        if is_visible:
            pill.configure(fg_color=COLORS["purple_dim"],
                            hover_color=COLORS["panel_hover"],
                            text_color=COLORS["accent_text"],
                            border_width=1, border_color=COLORS["purple"])
        else:
            pill.configure(fg_color="transparent",
                            hover_color=COLORS["panel_hover"],
                            text_color=COLORS["text_muted"],
                            border_width=1, border_color=COLORS["border"])

    def _refresh_visibility_layout(self):
        """
        Single source of truth for card layout.
        Hides/shows each card and re-grids with consistent padding.
        """
        visible = [b for b in BOT_ORDER if self._visible.get(b, True)]
        training_index = len(visible)
        visible_count = training_index + 1
        cols = max(1, int(getattr(self, "_current_card_columns",
                                  self.MAX_CARD_COLUMNS)))
        # Reserve the note's height only in the visible row that contains it.
        observed_day_row = visible.index("FUTREND") // cols if "FUTREND" in visible else None
        for idx, bot in enumerate(visible):
            card = self.cards[bot]
            col = idx % cols
            row = idx // cols
            padx, pady = self._compute_card_pad(idx, visible_count)
            card["row"] = row
            card["col"] = col
            card["frame"].grid(row=row, column=col, sticky="nsew",
                                 padx=padx, pady=pady)
            if row == observed_day_row:
                card["today_note"].grid()
            else:
                card["today_note"].grid_remove()

        for bot in BOT_ORDER:
            if bot not in visible:
                self.cards[bot]["frame"].grid_forget()

        padx, pady = self._compute_card_pad(training_index, visible_count)
        self.training_panel.grid(
            row=training_index // cols, column=training_index % cols,
            sticky="new", padx=padx, pady=pady,
        )
        for i in range(self.MAX_CARD_COLUMNS):
            self.main_frame.grid_columnconfigure(
                i, weight=1 if i < cols else 0, minsize=0)
        for i in range(len(BOT_ORDER) + 1):
            self.main_frame.grid_rowconfigure(i, weight=0, minsize=0)

        # A single idle geometry pass serves this whole visibility change.
        try:
            self._schedule_main_scrollregion()
        except Exception:
            pass

    def _persist_ui_prefs(self):
        """Serialize filter changes without waiting for the config lock in Tk."""
        with self._visibility_lock:
            busy = self._visibility_pending is not None
            self._visibility_pending = self._visible
            if busy:
                return

        def visible_bots(snapshot):
            return [bot for bot in BOT_ORDER if snapshot[bot]]

        def finish(requested, saved, error):
            if self._visible is not requested:
                return
            # A concurrent edit may have changed the rest of the in-memory config.
            self.config.setdefault("UI", {})["VISIBLE_BOTS"] = visible_bots(saved)
            if error is not None:
                self._visible = saved
                changed = [bot for bot in BOT_ORDER if requested[bot] != saved[bot]]
                for bot in changed:
                    self._update_pill_appearance(bot)
                self._refresh_visibility_layout()
                self._log_to_card(self.cards[changed[0] if changed else BOT_ORDER[0]],
                                  "error", f"UI preference save failed: {error}")

        entered = threading.Event()

        def write():
            entered.set()
            while True:
                with self._visibility_lock:
                    requested = self._visibility_pending
                try:
                    save_config_merge({"UI": {"VISIBLE_BOTS": visible_bots(requested)}})
                except Exception as exc:
                    error = str(exc)
                else:
                    error = None
                with self._visibility_lock:
                    if error is None:
                        self._saved_visibility = requested
                    if self._visibility_pending is not requested:
                        continue
                    saved = self._saved_visibility
                    self._visibility_pending = None
                self.post_ui_lifecycle(lambda: finish(requested, saved, error))
                return

        name = "save-ui-visibility"
        try:
            self.critical_workers.start(write, name=name)
        except Exception as exc:
            if not entered.is_set() and name not in self.critical_workers.active_names():
                with self._visibility_lock:
                    self._visibility_pending = None
                finish(self._visible, self._saved_visibility, str(exc))

    #  STATUSBAR 

    def _build_statusbar(self):
        bar = ctk.CTkFrame(self, fg_color=COLORS["panel"], height=42, corner_radius=0)
        bar.grid(row=2, column=1, sticky="ew")
        bar.grid_propagate(False)
        ctk.CTkFrame(self, fg_color=COLORS["border"], height=1, corner_radius=0
                      ).grid(row=2, column=1, sticky="new")

        # Linke Seite: Status-Badge + Bot-Status-Text
        left = ctk.CTkFrame(bar, fg_color="transparent")
        left.pack(side="left", fill="x", expand=True, padx=20, pady=8)

        # "Ready" Pill mit grnem Punkt
        self.status_badge = ctk.CTkFrame(left, fg_color="#0b3a25",
                                            corner_radius=12,
                                            border_width=1, border_color="#1a4d35")
        self.status_badge.pack(side="left")
        ctk.CTkLabel(self.status_badge, text="",
                      font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                      text_color="#2ecc8b"
                      ).pack(side="left", padx=(10, 4), pady=4)
        self.status_badge_text = ctk.StringVar(value="Ready")
        ctk.CTkLabel(self.status_badge, textvariable=self.status_badge_text,
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color="#2ecc8b"
                      ).pack(side="left", padx=(0, 12))

        # Aktive-Bots-Anzeige rechts daneben
        self.status_text = ctk.StringVar(value="No bots active")
        ctk.CTkLabel(left, textvariable=self.status_text,
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=COLORS["text_muted"],
                      width=280,
                      anchor="w"
                      ).pack(side="left", fill="x", expand=True, padx=(14, 0))

        # Rechte Seite: Update-CTA + Version Info
        right = ctk.CTkFrame(bar, fg_color="transparent")
        right.pack(side="right", padx=22, pady=6)

        self.update_button = keyboard_button(
            right,
            text="Update",
            width=82,
            height=26,
            corner_radius=6,
            border_width=2,
            border_color="#fbbf24",
            fg_color="#2b2110",
            hover_color="#3a2a10",
            text_color="#fbbf24",
            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
            command=self._show_pending_update_prompt,
        )

        ctk.CTkLabel(right,
                      text=f"{APP_NAME} v{APP_VERSION}",
                      font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                      text_color=COLORS["text_subtle"]
                      ).pack(side="right")

    def _update_statusbar_state(self, cache=None):
        """
        Wird vom Refresh-Loop aufgerufen  zeigt Anzahl aktiver Bots und
        passt die Status-Pill an (grn=ready, orange=Live, cyan=Sim).
        """
        try:
            running = [b for b in BOT_ORDER if self.bots[b].is_running()]
            external = self._externally_active_bots(telemetry=True)
            active = running + [b for b in external if b not in running]
            if not active:
                self.status_badge_text.set("Ready")
                self.status_badge.configure(fg_color="#0b3a25",
                                              border_color="#1a4d35")
                for lbl in self.status_badge.winfo_children():
                    if isinstance(lbl, ctk.CTkLabel):
                        lbl.configure(text_color="#2ecc8b")
                self.status_text.set("No bots active")
            else:
                def _running_bot_is_sim(bot: str) -> bool | None:
                    rs = external.get(bot)
                    if rs is not None:
                        return (_runtime_simulation_flag(rs)
                                if _runtime_status_is_fresh(rs) else None)
                    return self._runtime_sim_for_running_bot(bot, cache) if cache is not None else self._runtime_sim_for_running_bot(bot)

                runtime_modes = [_running_bot_is_sim(b) for b in active]
                any_live = any(mode is False for mode in runtime_modes)

                if any_live:
                    # Mindestens einer ist Live  orange Warnung
                    self.status_badge_text.set("Live")
                    self.status_badge.configure(fg_color="#3a2a10",
                                                  border_color="#4d3a18")
                    for lbl in self.status_badge.winfo_children():
                        if isinstance(lbl, ctk.CTkLabel):
                            lbl.configure(text_color="#fbbf24")
                elif all(mode is True for mode in runtime_modes):
                    # Alle laufenden Bots sind in Simulation  entspanntes Cyan
                    self.status_badge_text.set("Sim")
                    self.status_badge.configure(fg_color="#0c2a3a",
                                                  border_color="#0e3850")
                    for lbl in self.status_badge.winfo_children():
                        if isinstance(lbl, ctk.CTkLabel):
                            lbl.configure(text_color="#22d3ee")
                else:
                    self.status_badge_text.set("Unknown")
                    self.status_badge.configure(fg_color=COLORS["panel"],
                                                border_color=COLORS["warning"])
                    for lbl in self.status_badge.winfo_children():
                        if isinstance(lbl, ctk.CTkLabel):
                            lbl.configure(text_color=COLORS["warning"])

                bot_names = ", ".join(active)
                suffix = f" ({len(external)} external)" if external else ""
                self.status_text.set(
                    f"{len(active)} bot(s) active: {bot_names}{suffix}")
            override = self._active_update_status_override()
            if override:
                self.status_text.set(override)
            if getattr(self, "_pending_update_data", None):
                self._set_update_cta_visible(True)
        except Exception:
            pass

    def _set_update_status_override(self, message: str, *, ttl_sec: float | None = None) -> None:
        self._update_status_override = self._compact_statusbar_message(message)
        if ttl_sec is None or not self._update_status_override:
            self._update_status_override_until = 0.0
        else:
            self._update_status_override_until = time.monotonic() + max(0.0, float(ttl_sec))
        if self._update_status_override:
            self.status_text.set(self._update_status_override)

    @staticmethod
    def _compact_statusbar_message(message: str, limit: int = 145) -> str:
        text = " ".join(str(message or "").split())
        if len(text) <= limit:
            return text
        return text[: max(0, limit - 3)].rstrip() + "..."

    def _clear_update_status_override(self) -> None:
        self._update_status_override = ""
        self._update_status_override_until = 0.0

    def _active_update_status_override(self) -> str:
        override = getattr(self, "_update_status_override", "")
        if not override:
            return ""
        until = float(getattr(self, "_update_status_override_until", 0.0) or 0.0)
        if until and time.monotonic() > until:
            self._clear_update_status_override()
            return ""
        return override

    def _set_update_cta_visible(self, visible: bool) -> None:
        try:
            if not hasattr(self, "update_button"):
                return
            packed = bool(self.update_button.winfo_manager())
            if visible and not packed:
                self.update_button.pack(side="left", padx=(0, 12))
            elif not visible and packed:
                self.update_button.pack_forget()
        except Exception:
            pass

    #  PARAMETER ACTIONS 

    def _apply_futrend_coverage_policy_setup(self, entry, status):
        """An explicit setup action, independent of ordinary parameter saving."""
        from tkinter import messagebox
        from config.exchange_config import get_futrend_policy_setup_scope
        from trading.futrend_risk_day_v4 import prepare_explicit_coverage_lag_setup
        from launcher.config.settings import _build_config_merge_expectations
        from launcher.core.bot_controller import parameter_lifecycle_blocker, parameter_write_pending

        def busy():
            if parameter_lifecycle_blocker(self, "FUTREND") or parameter_write_pending(self, "FUTREND"):
                status.configure(text="Start, Neustart oder Speichern läuft. Bitte erneut versuchen.")
                return True
            return False

        if busy():
            return
        try:
            scope = get_futrend_policy_setup_scope()
            seconds = entry.get()
            value = prepare_explicit_coverage_lag_setup(seconds, scope)
            if not messagebox.askyesno('Rückstand bestätigter Tagesdaten',
                    'LIVE-Konto bei ' + scope['venue'] + ' (Kennung ' + scope['account_scope'][:16] +
                    '...)\nMaximaler Rückstand: ' + seconds +
                    ' Sekunden.\nHandelsfreigaben bleiben gesondert geprüft.\n'
                    'Für dieses Konto beim nächsten Start übernehmen?'):
                return
            if busy():
                return
            if get_futrend_policy_setup_scope() != scope:
                raise ValueError('selected credential domain changed')
            updates = {'FUTREND': {'DAY_COVERAGE_POLICY_SETUP': value}}
            expected = _build_config_merge_expectations(self.config, updates)
            self.config = save_config_merge(updates, expected_section_values=expected,
                audit_source='explicit_futrend_coverage_policy_setup')
            entry.delete(0, 'end')
            status.configure(text='Für LIVE bei ' + scope['venue'] + ' (Kennung ' + scope['account_scope'][:16] +
                '...) vorgemerkt. Das Konto wird beim nächsten Start geprüft.')
        except Exception:
            # Never forward credential/config/exception payloads to the widget.
            status.configure(text='Nicht übernommen. Bitte ganze Sekunden eingeben und die Kontowahl erneut prüfen.')

    def _on_param_change(self, bot_name, key, value):
        if self._parameter_editor_blocked(bot_name):
            row = self.param_rows.get(bot_name, {}).get(key)
            if row is not None:
                row.set_value(self._param_drafts.get(bot_name, {}).get(
                    key, self.config[bot_name].get(key, DEFAULT_CONFIG[bot_name].get(key, 0))))
            return
        self.config[bot_name][key] = value
        self._param_drafts.setdefault(bot_name, {})[key] = value
        self._param_edit_tokens.setdefault(bot_name, {})[key] = object()
        self._dirty_param_keys.setdefault(bot_name, set()).add(key)
        self._mark_dirty(bot_name, True)

    def _mark_dirty(self, bot_name: str, dirty: bool):
        card = self.cards.get(bot_name)
        if not card:
            return
        if dirty:
            card["unsaved_lbl"].configure(text=" Unsaved")
        else:
            card["unsaved_lbl"].configure(text="")

            self._dirty_param_keys.setdefault(bot_name, set()).clear()
            self._param_drafts.pop(bot_name, None)
            self._param_edit_tokens.pop(bot_name, None)

    def _parameter_editor_blocked(self, bot_name):
        from launcher.core.bot_controller import parameter_lifecycle_blocker
        reason = parameter_lifecycle_blocker(self, bot_name)
        if reason is None:
            return False
        card = self.cards[bot_name]
        status = card.get("param_status")
        if status is not None:
            status.configure(text=reason)
        self._log_to_card(card, "warn", reason)
        return True

    def _update_parameter_actions(self, bot_name):
        state = "disabled" if bot_name in self._parameter_writes else "normal"
        for button in self.cards[bot_name].get("param_actions", ()):
            button.configure(state=state)

    def _save_params(self, bot_name: str):
        card = self.cards[bot_name]
        dirty = set(self._dirty_param_keys.get(bot_name) or set())
        if not dirty:
            self._log_to_card(card, "system", "No parameter changes to save")
            return
        from launcher.core.bot_controller import dirty_parameter_updates
        try:
            updates = dirty_parameter_updates(self, bot_name, dirty)
        except Exception as exc:
            self._log_to_card(card, "error", f"Config save failed: {exc}")
            return
        self._write_editor_parameters(bot_name, updates, "Parameters saved")

    def _write_editor_parameters(self, bot_name, updates, success_message):
        if bot_name in self._parameter_writes or self._parameter_editor_blocked(bot_name):
            return
        self._parameter_writes.add(bot_name)
        self._update_parameter_actions(bot_name)
        card = self.cards[bot_name]
        captured = dict(self._param_edit_tokens.get(bot_name, {}))
        name = f"save-parameters-{bot_name}"
        entered = threading.Event()

        def show(message):
            status = card.get("param_status")
            if status is not None:
                status.configure(text=message)

        def finish(values, error=None):
            self._parameter_writes.discard(bot_name)
            self._update_parameter_actions(bot_name)
            if error is not None:
                show("Save failed. Try again.")
                self._log_to_card(card, "error", f"Parameter save failed: {error}")
                return
            drafts = self._param_drafts.get(bot_name, {})
            tokens = self._param_edit_tokens.get(bot_name, {})
            dirty = self._dirty_param_keys.setdefault(bot_name, set())
            rows = self.param_rows[bot_name]
            for key, value in values.items():
                if tokens.get(key) is not captured.get(key):
                    continue
                self.config[bot_name][key] = value
                drafts.pop(key, None)
                tokens.pop(key, None)
                dirty.discard(key)
                if key in rows:
                    rows[key].set_value(value)
            self._mark_dirty(bot_name, bool(dirty))
            show("Saved. New edits pending." if dirty else success_message)
            self._log_to_card(card, "system", success_message)

        def write():
            entered.set()
            try:
                config = save_config_merge({bot_name: updates})
                values = {key: config[bot_name][key] for key in updates}
            except Exception as exc:
                self.post_ui_lifecycle(lambda error=exc: finish(None, error))
            else:
                self.post_ui_lifecycle(lambda: finish(values))

        show("Saving parameters…")
        try:
            self.critical_workers.start(write, name=name)
        except Exception as exc:
            if not entered.is_set() and name not in self.critical_workers.active_names():
                finish(None, exc)

    def _reset_params(self, bot_name):
        if bot_name in self._parameter_writes or self._parameter_editor_blocked(bot_name):
            return
        card = self.cards[bot_name]
        try:
            from tkinter import messagebox
            editor = self._parameter_editor
            ok = messagebox.askyesno(
                "Reset parameters",
                f"Reset visible {bot_name} parameters to defaults?\n\n"
                "SIM/LIVE mode and hidden technical config are not changed.",
                parent=editor[1] if editor is not None else None,
            )
            if not ok:
                return
        except Exception:
            return
        defaults = effective_default_config().get(bot_name, {})
        rows = self.param_rows.get(bot_name, {})
        reset_keys = [k for k in rows if k != "SIMULATION"]
        missing_defaults = (
            sorted(k for k in reset_keys if k not in defaults)
            if isinstance(defaults, dict)
            else sorted(reset_keys)
        )
        if missing_defaults:
            self._log_to_card(
                card,
                "error",
                "Config reset failed: defaults unavailable: "
                + ", ".join(missing_defaults),
            )
            status = card.get("param_status")
            if status is not None:
                status.configure(text="Defaults unavailable.")
            return
        updates = {key: defaults[key] for key in reset_keys}
        if updates:
            self._write_editor_parameters(bot_name, updates, "Parameters reset to defaults")

    def _toggle_simulation(self, bot_name: str):
        card = self.cards[bot_name]
        is_sim = self.config[bot_name].get("SIMULATION", True)
        new_sim = not is_sim
        is_futures = BOT_META[bot_name]["is_futures"]

        if not new_sim:
            dlg = ctk.CTkToplevel(self)
            dlg.title("Switch to LIVE Trading")
            safe_geometry(dlg, 480 if is_futures else 460,
                          280 if is_futures else 240, parent=self)
            dlg.configure(fg_color=COLORS["panel"])
            dlg.grab_set()
            dlg.transient(self)
            force_dark_titlebar(dlg)

            row = AdaptiveActionRow(dlg, fg_color="transparent")
            row.pack(side="bottom", fill="x", padx=12, pady=8)
            body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                          scrollbar_button_color=COLORS["border"])
            body.pack(fill="both", expand=True, padx=8, pady=4)

            ctk.CTkLabel(body, text="!",
                          font=ctk.CTkFont(self.mono_font, 36, "bold"),
                          text_color=COLORS["danger"]
                          ).pack(pady=(20, 4))
            ctk.CTkLabel(body, text="Switch to LIVE Trading?",
                          font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                          text_color=COLORS["text"]
                          ).pack()

            if is_futures:
                lev = _ui_finite_float(self.config[bot_name].get("LEVERAGE", 1))
                warn_text = (
                    f"Real money on FUTURES with {lev:g}x effective leverage.\n"
                    f"Margin and liquidation depend on the venue and account.\n\n"
                    f"Local protective exits require a running bot, fresh prices\n"
                    f"and successful exchange requests. They cannot guarantee\n"
                    f"an exit before liquidation or at the configured price."
                )
            else:
                warn_text = (
                    f"Real money will be used for {bot_name}.\n"
                    f"Make sure your API key has Trade permission\n"
                    f"and you understand the risks."
                )

            ctk.CTkLabel(body, text=warn_text,
                          font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                          text_color=COLORS["text_dim"], justify="center", wraplength=300
                          ).pack(pady=(8, 16))


            def _confirm():
                dlg.destroy()
                self._apply_simulation(bot_name, False, card)

            keyboard_button(row, text="Yes, go LIVE",
                           fg_color=COLORS["danger"], hover_color="#dc2626",
                           text_color="#ffffff", width=140, height=34, corner_radius=8,
                           font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                           command=_confirm
                           ).pack(side="left", padx=6)
            keyboard_button(row, text="Cancel",
                           fg_color="transparent", hover_color=COLORS["panel_hover"],
                           text_color=COLORS["text_dim"], width=110, height=34, corner_radius=8,
                           font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                           border_width=1, border_color=COLORS["border"],
                           command=dlg.destroy
                           ).pack(side="left", padx=6)
        else:
            self._apply_simulation(bot_name, True, card)

    def _apply_simulation(self, bot_name, sim, card):
        from launcher.core.bot_controller import apply_simulation
        apply_simulation(self, bot_name, sim, card)

    def _open_prompt_editor(self, bot_name: str):
        def _on_save(b):
            card = self.cards[b]
            self._log_to_card(card, "system",
                                "Prompt saved  restart bot to load new prompt")

        meta = BOT_META[bot_name]
        # Mechanical bots (Trend) have no LLM/prompt  nothing to edit.
        if not meta.get("uses_llm", True) or "prompt" not in meta:
            return
        PromptEditor(self, bot_name, meta["accent"], self.mono_font,
                      on_save_callback=_on_save)

    #  EMERGENCY CLOSE (Futures only) 

    def _emergency_close_futures(self):
        """Delegated to launcher.ui.dialogs.shutdown."""
        from launcher.ui.dialogs.shutdown import emergency_close_futures
        emergency_close_futures(self)

    def _cross_rebalance_runtime(self):
        """Read the current, exclusively owned CROSS runtime in its actual mode."""
        bot = self.bots["CROSS"]
        process = bot.proc
        identity = bot.current_running_identity()
        if process is None or type(identity) is not tuple:
            return None
        active = self._externally_active_bots()
        if not isinstance(active, dict) or "CROSS" in active:
            return None
        status = read_runtime_status(BOT_META["CROSS"]["log_dir"])
        age = _runtime_monotonic_age(status) if isinstance(status, dict) else None
        if (not isinstance(status, dict) or status.get("bot") != "CROSS"
                or status.get("run_id") != identity[1]
                or type(status.get("simulation")) is not bool
                or type(status.get("pid")) is not int or status["pid"] <= 0
                or status.get("status") not in {"started", "ready", "running", "degraded"}
                or age is None or not -5.0 <= age <= 45.0):
            return None
        pid = status["pid"]
        if pid != identity[0] and not bot.owns_windows_runtime(process, identity[1], pid):
            return None
        if (self.bots["CROSS"] is not bot or bot.proc is not process
                or bot.current_running_identity() != identity):
            return None
        return bot, process, pid, identity[1], status["simulation"]

    def _force_cross_rebalance(self):
        """Publish a manual request for the current CROSS card's owned run."""
        if getattr(self, "_cross_rebalance_dispatching", False):
            return
        card = self.cards.get("CROSS")
        self._cross_rebalance_dispatching = True
        try:
            from core.database import set_param
            from trading.cross_manual_rebalance import REQUEST_PARAM, CrossRebalanceRequest, read_scoped_requests

            preview = self._cross_rebalance_runtime()
            if preview is None:
                if card:
                    self._log_to_card(card, "warn",
                        "Rebalance unavailable. CROSS runtime ownership or mode could not be verified.")
                return
            bot, process, pid, run_id, simulation = preview
            previous_raw, acknowledged_raw = read_scoped_requests()
            previous = CrossRebalanceRequest.decode(previous_raw)
            if (previous is not None and previous.matches(pid, run_id, simulation)
                    and acknowledged_raw != previous_raw):
                return
            if not simulation:
                from tkinter import messagebox

                if not messagebox.askyesno(
                    "CROSS LIVE Rebalance",
                    f"Rebuild the CROSS LIVE long/short book for the running process "
                    f"(PID {pid})?\n\nThis may close positions and open new futures orders.",
                    parent=self,
                ):
                    return
            current = self._cross_rebalance_runtime()
            if (current is None or current[0] is not bot or current[1] is not process
                    or current[2:] != preview[2:]):
                if card:
                    self._log_to_card(card, "warn", "CROSS runtime changed. Confirm Rebalance again.")
                return
            token = time.time()
            if previous is not None and previous.token == token:
                import math

                token = math.nextafter(token, math.inf)
            request = CrossRebalanceRequest(pid, run_id, simulation, token)
            set_param("CROSS", REQUEST_PARAM, request.encode(), reason="manual UI rebalance button")
            if card:
                self._log_to_card(card, "system",
                    f"{'SIM' if simulation else 'LIVE'} Rebalance requested for CROSS.")
        except Exception as e:
            if card:
                self._log_to_card(card, "warn", f"Rebalance request failed: {e}")
        finally:
            self._cross_rebalance_dispatching = False

    def _async_emergency_close(self, card, bot_was_running, update):
        from launcher.core.bot_controller import async_emergency_close
        async_emergency_close(self, card, bot_was_running, update)

    def _start_bot(self, name, *, owned_restart=False):
        from launcher.core.bot_controller import start_bot, start_precheck_pending
        start_bot(self, name, background=True, owned_restart=owned_restart)
        if start_precheck_pending(self, name):
            self.cards[name]["start_btn"].configure(state="disabled")
            self.cards[name]["stop_btn"].configure(state="normal")

    def _stop_bot(self, name):
        from launcher.core.bot_controller import stop_bot
        stop_bot(self, name)

    def _get_open_spot_positions(self, bot_name):
        from launcher.core.bot_controller import open_positions_for_stop
        return open_positions_for_stop(bot_name)

    def _get_open_futures_positions(self, bot_name: str = None):
        if bot_name is None:
            from launcher.core.positions import get_open_futures_positions
            return get_open_futures_positions(None)
        from launcher.core.bot_controller import open_positions_for_stop
        return open_positions_for_stop(bot_name)

    def _emergency_close_futures_and_stop(self, name):
        from launcher.ui.dialogs.shutdown import emergency_close_futures_and_stop
        emergency_close_futures_and_stop(self, name)

    def _restart_bot(self, name):
        from launcher.core.bot_controller import restart_bot
        restart_bot(self, name)

    def _config_restart_required_reason(self, name):
        from launcher.core.bot_controller import config_restart_required_reason
        return config_restart_required_reason(self, name)

    def _open_backtest_dialog(self):
        from launcher.ui.dialogs.tools import open_backtest_dialog
        open_backtest_dialog(self)

    def _open_optimizer_dialog(self):
        from launcher.ui.dialogs.tools import open_optimizer_dialog
        open_optimizer_dialog(self)

    def _open_selftest_dialog(self):
        from launcher.ui.dialogs.tools import open_selftest_dialog
        open_selftest_dialog(self)

    def _open_heatmap_dialog(self):
        from launcher.ui.dialogs.tools import open_heatmap_dialog
        open_heatmap_dialog(self)

    def _ensure_prompt_files_exist(self):
        """
        Self-Healing: legt prompts/*.txt an wenn fehlend, mittels prompts_defaults.py.
        Wird einmal beim Launcher-Start aufgerufen. Pfade sind PROJECT_ROOT-relativ.
        """
        try:
            from launcher.config.settings import _RUNTIME_ROOT
            here = _RUNTIME_ROOT
            prompts_dir = os.path.join(here, "prompts")

            # Sind ALLE bentigten Dateien da?
            # Trend has no prompt (mechanical, no LLM)  not listed here.
            needed = ["spot.txt", "spot_default.txt",
                       "futures.txt", "futures_default.txt"]
            missing = [n for n in needed
                         if not os.path.exists(os.path.join(prompts_dir, n))]

            if not missing:
                return  # alles gut

            # Try import: project_root may be on sys.path so `news.` works
            try:
                from news import prompts_defaults
                written = prompts_defaults.write_all_defaults(prompts_dir)
                still_missing = [
                    n for n in needed
                    if not os.path.exists(os.path.join(prompts_dir, n))
                ]
                if still_missing:
                    print(
                        f"[Launcher] WARNING: prompt self-heal incomplete. "
                        f"Missing: {still_missing}"
                    )
                elif written:
                    print(
                        f"[Launcher] Self-heal: restored prompt files in "
                        f"{prompts_dir}: {written}"
                    )
            except ImportError:
                print(f"[Launcher] WARNING: news.prompts_defaults not found  "
                       f"prompt files cannot be auto-created. Missing: {missing}")
            except Exception as e:
                print(f"[Launcher] Self-heal failed: {e}")
        except Exception as e:
            print(f"[Launcher] _ensure_prompt_files_exist crashed: {e}")

    @staticmethod
    def _find_dashboard_port(preferred: int = 8501) -> int:
        """Return a local port for Streamlit without assuming 8501 is free."""
        if (
            not isinstance(preferred, int)
            or isinstance(preferred, bool)
            or not 0 <= preferred <= 65535
        ):
            raise ValueError("dashboard port must be an integer from 0 to 65535")
        for port in (preferred, 0):
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    sock.bind(("127.0.0.1", port))
                except OSError:
                    continue
                return int(sock.getsockname()[1])
        raise OSError("no local dashboard port available")

    def _dashboard_bind_address(self) -> str:
        """Return an explicit, bounded Streamlit listener address.

        Only loopback and the all-interface LAN/VPN mode are supported. This
        prevents malformed config from silently binding a public adapter while
        preserving the established remote-dashboard workflow when explicitly
        configured.
        """
        ui = self.config.get("UI") if isinstance(self.config, dict) else None
        raw = ui.get("DASHBOARD_BIND_ADDRESS") if isinstance(ui, dict) else None
        value = str(raw or "127.0.0.1").strip()
        return value if value in {"127.0.0.1", "0.0.0.0"} else "127.0.0.1"

    def _dashboard_url(self) -> str:
        return f"http://127.0.0.1:{int(self._dashboard_port or 8501)}"

    @staticmethod
    def _dashboard_health_ok(port: int, *, timeout: float = 0.35) -> bool:
        if (
            not isinstance(port, int)
            or isinstance(port, bool)
            or not 1 <= port <= 65535
        ):
            return False
        try:
            from config.native_http_policy import get
            response = get(
                f"http://127.0.0.1:{port}/_stcore/health",
                profile='loopback',
                timeout=timeout,
            )
            try:
                return response.status_code == 200
            finally:
                response.close()
        except Exception:
            return False

    @staticmethod
    def _dashboard_status_path() -> str:
        from launcher.config.settings import _RUNTIME_ROOT
        return os.path.join(_RUNTIME_ROOT, "logs", "dashboard_status.json")

    @staticmethod
    def _current_dashboard_build_id() -> str:
        try:
            manifest = _read_json(Path(PROJECT_ROOT) / "DEPLOY_MANIFEST.json")
            return str(manifest.get("build_id") or "")
        except Exception:
            return ""

    @staticmethod
    def _dashboard_process_is_current_root(parts, cwd) -> bool:
        from core.process_identity import dashboard_process_scope

        return dashboard_process_scope(parts, PROJECT_ROOT, cwd) == "root"

    @staticmethod
    def _running_dashboard_processes() -> list[dict[str, int | float]]:
        try:
            import psutil  # type: ignore
        except Exception:
            return []
        entries: list[dict[str, int | float]] = []
        for proc in psutil.process_iter(["pid", "cmdline", "cwd", "create_time"]):
            try:
                parts = [str(p) for p in (proc.info.get("cmdline") or [])]
                cwd = proc.info.get("cwd")
            except Exception:
                continue
            if not ObsidianApp._dashboard_process_is_current_root(parts, cwd):
                continue
            port = 8501
            for idx, part in enumerate(parts[:-1]):
                if part == "--server.port":
                    try:
                        port = int(parts[idx + 1])
                    except Exception:
                        port = 8501
                    break
            created = _ui_finite_float(proc.info.get("create_time"), 0.0)
            if created <= 0:
                try:
                    created = _ui_finite_float(proc.create_time(), 0.0)
                except Exception:
                    # The command line already proved this is a root-scoped
                    # dashboard. Preserve it as an unkillable barrier instead
                    # of silently treating the process set as empty.
                    created = 0.0
            try:
                entries.append({
                    "pid": int(proc.info.get("pid") or 0),
                    "port": int(port),
                    "create_time": created,
                })
            except Exception:
                continue
        return entries

    @staticmethod
    def _running_dashboard_ports() -> list[int]:
        return [entry["port"] for entry in ObsidianApp._running_dashboard_processes()]

    def _dashboard_process_matches_current_build(
        self, entry: dict[str, int | float]
    ) -> bool:
        try:
            status = _read_json(Path(self._dashboard_status_path()))
        except Exception:
            return False
        try:
            if int(status.get("pid") or -1) != int(entry.get("pid") or -2):
                return False
            if int(status.get("port") or -1) != int(entry.get("port") or -2):
                return False
        except Exception:
            return False
        status_root = str(status.get("project_root") or "").replace("\\", "/").lower()
        current_root = str(PROJECT_ROOT).replace("\\", "/").lower()
        if status_root != current_root:
            return False
        current_build = self._current_dashboard_build_id()
        return bool(current_build) and str(status.get("build_id") or "") == current_build

    @staticmethod
    def _terminate_dashboard_process(entry: dict[str, int | float]) -> bool:
        if not isinstance(entry, dict):
            return False
        pid = entry.get("pid")
        if (
            not isinstance(pid, int)
            or isinstance(pid, bool)
            or not 0 < pid <= 0xFFFFFFFF
        ):
            return False
        expected_created = _ui_finite_float(entry.get("create_time"), 0.0)
        try:
            import psutil  # type: ignore
        except Exception:
            return False

        no_such_types = tuple(
            cls
            for cls in (
                getattr(psutil, "NoSuchProcess", None),
                getattr(psutil, "ZombieProcess", None),
            )
            if isinstance(cls, type)
        )

        def _gone(exc: Exception) -> bool:
            return bool(no_such_types) and isinstance(exc, no_such_types)

        def _identity_status(proc) -> str:
            try:
                created = _ui_finite_float(proc.create_time(), 0.0)
                parts = proc.cmdline()
                cwd = proc.cwd()
            except Exception as exc:
                if _gone(exc):
                    return "gone"
                return "unknown"
            scoped = ObsidianApp._dashboard_process_is_current_root(parts, cwd)
            if expected_created <= 0 or created <= 0:
                return "unknown"
            if not math.isclose(
                created, expected_created, rel_tol=0.0, abs_tol=1e-6
            ):
                return "other-dashboard" if scoped else "reused-unrelated"
            return "same" if scoped else "unknown"

        try:
            proc = psutil.Process(pid)
        except Exception as exc:
            return _gone(exc)

        identity = _identity_status(proc)
        if identity in {"gone", "reused-unrelated"}:
            return True
        if identity != "same":
            return False

        try:
            proc.terminate()
            try:
                proc.wait(timeout=3.0)
            except psutil.TimeoutExpired:
                identity = _identity_status(proc)
                if identity in {"gone", "reused-unrelated"}:
                    return True
                if identity != "same":
                    return False
                proc.kill()
                proc.wait(timeout=2.0)
            return True
        except Exception as exc:
            return _gone(exc)

    @staticmethod
    def _stop_owned_dashboard_process(proc, registry=None) -> bool:
        """Boundedly stop an owned Streamlit child and prove it exited."""
        if proc is None:
            return True
        registry_stop = getattr(registry, "stop", None)
        if callable(registry_stop):
            try:
                stopped = registry_stop(proc) is True
            except Exception:
                # The registry pre-owns a live handle before attempting its
                # backend. Do not bypass its persistent uncertainty state.
                return False
            if not stopped:
                return False
            verify = getattr(registry, "resume_after_aborted_shutdown", None)
            return verify() is True if callable(verify) else True
        return stop_tool_processes(
            [proc], terminate_timeout=3.0, kill_timeout=2.0
        )

    def _write_dashboard_process_status(self) -> None:
        if self.streamlit is None or not getattr(self.streamlit, "pid", None):
            return
        try:
            status = {
                "pid": int(self.streamlit.pid),
                "port": int(self._dashboard_port or 0),
                "build_id": self._current_dashboard_build_id(),
                "project_root": str(PROJECT_ROOT),
                "script": os.path.join(PROJECT_ROOT, "tools", "dashboard.py"),
                "updated_at": datetime.utcnow().isoformat(timespec="seconds") + "Z",
                "source": "launcher",
            }
            path = self._dashboard_status_path()
            os.makedirs(os.path.dirname(path), exist_ok=True)
            encoded = json.dumps(
                status, ensure_ascii=True, sort_keys=True
            ).encode("utf-8")
            atomic_write_bytes(path, encoded)
        except Exception:
            pass

    def _open_existing_dashboard_if_healthy(self, cancelled=None) -> dict | bool | None:
        """Reuse a current dashboard, or prove stale dashboards are gone.

        ``None`` is a fail-closed stop barrier: at least one root-scoped
        process survived and a replacement must not be spawned.
        """
        seen: set[tuple[int, int]] = set()
        reusable: dict[str, int | float] | None = None
        for entry in self._running_dashboard_processes():
            if cancelled is not None and cancelled.is_set():
                return False
            key = (int(entry.get("pid") or 0), int(entry.get("port") or 0))
            if key in seen:
                continue
            seen.add(key)
            pid = int(entry.get("pid") or 0)
            port = int(entry.get("port") or 0)
            healthy = bool(port) and self._dashboard_health_ok(port)
            if (
                healthy
                and pid > 0 and _ui_finite_float(entry.get("create_time"), 0.0) > 0
                and self._dashboard_process_matches_current_build(entry)
                and reusable is None
            ):
                reusable = entry
                continue
            if cancelled is not None and cancelled.is_set():
                return False
            if pid <= 0 or not self._terminate_dashboard_process(entry):
                return None
        return reusable if reusable is not None else False

    @staticmethod
    def _dashboard_generation_is_current(entry: dict) -> bool:
        try:
            import psutil

            process = psutil.Process(entry["pid"])
            created = _ui_finite_float(process.create_time(), 0.0)
            expected = _ui_finite_float(entry.get("create_time"), 0.0)
            return expected > 0 and created > 0 and math.isclose(
                created, expected, rel_tol=0.0, abs_tol=1e-6
            ) and process.is_running()
        except Exception:
            return False

    def _cancel_dashboard_open(self) -> None:
        request = getattr(self, "_dashboard_open_request", None)
        if request is not None:
            request.set()

    def _wait_for_owned_dashboard(self, cancelled, proc, port) -> bool:
        for attempt in range(31):
            if cancelled.is_set():
                return False
            if proc.poll() is not None:
                raise RuntimeError("dashboard process exited before readiness")
            if self._dashboard_health_ok(port, timeout=0.6):
                if proc.poll() is not None:
                    raise RuntimeError("dashboard process exited during readiness probe")
                return not cancelled.is_set()
            if attempt < 30 and cancelled.wait(0.5):
                return False
        raise RuntimeError("dashboard readiness probe timed out")

    def _apply_dashboard_open_result(self, request, result, problem) -> None:
        if getattr(self, "_dashboard_open_request", None) is not request:
            return
        self._dashboard_open_request = None
        if (request.is_set() or self._ui_dispatch_closed
                or getattr(self, "_inflight_update_process", None) is not None):
            return
        if problem is not None:
            self.status_text.set(f"Dashboard: {problem}")
        elif result is not None:
            port, owned, reused = result
            if self.streamlit is not owned or (reused is not None and not self._dashboard_generation_is_current(reused)):
                self.status_text.set("Dashboard: process changed before opening")
                return
            if reused is None and (owned is None or owned.poll() is not None
                                   or int(self._dashboard_port or 8501) != port):
                self.status_text.set("Dashboard: process exited before opening")
                return
            self._dashboard_port = port
            try:
                opened = webbrowser.open(self._dashboard_url())
            except Exception:
                opened = False
            self.status_text.set("Dashboard ready" if opened else "Dashboard: browser could not open")

    def _open_dashboard(self):
        """Request one owned Dashboard open without running probes on Tk."""
        if (getattr(self, "_dashboard_open_request", None) is not None
                or self._ui_dispatch_closed or getattr(self, "_inflight_update_process", None) is not None):
            return
        cancelled = self._dashboard_open_request = threading.Event()
        bind_address = self._dashboard_bind_address()

        def run() -> None:
            result = problem = None
            try:
                result = self._open_dashboard_worker(cancelled, bind_address)
            except Exception as exc:
                problem = f"{type(exc).__name__}: {str(exc)[:180]}"
            finally:
                posted = False
                try:
                    posted = self.post_ui_lifecycle(
                        lambda: self._apply_dashboard_open_result(cancelled, result, problem))
                finally:
                    if not posted:
                        cancelled.set()
                        if self._dashboard_open_request is cancelled:
                            self._dashboard_open_request = None

        try:
            self.critical_workers.start(run, name="dashboard-open", daemon=True)
        except Exception:
            cancelled.set()
            if "dashboard-open" not in self.critical_workers.active_names():
                self._dashboard_open_request = None
            self.status_text.set("Dashboard: worker could not start")

    def _open_dashboard_worker(self, cancelled, bind_address):
        """Discover, replace, and probe the exact Dashboard generation."""
        owned = self.streamlit
        spawned_dashboard = None
        if cancelled.is_set():
            return None
        if owned is None or owned.poll() is not None:
            existing_dashboard = self._open_existing_dashboard_if_healthy(cancelled)
            if cancelled.is_set():
                return None
            if existing_dashboard is None:
                raise RuntimeError("existing dashboard could not be stopped")
            if existing_dashboard:
                return int(existing_dashboard["port"]), owned, existing_dashboard
            port = self._find_dashboard_port(8501)
            kw = subprocess_no_window_kwargs()
            env = os.environ.copy()
            env["PYTHONIOENCODING"] = "utf-8"
            env["PYTHONUTF8"] = "1"
            env["OBSIDIAN_DASHBOARD_PORT"] = str(port)
            env["OBSIDIAN_DASHBOARD_BUILD_ID"] = self._current_dashboard_build_id()
            env["OBSIDIAN_DASHBOARD_BIND_ADDRESS"] = bind_address
            dashboard_script = os.path.join(
                PROJECT_ROOT, "tools", "dashboard.py"
            )

            try:
                from update_barrier import process_start_guard

                with process_start_guard(PROJECT_ROOT):
                    # Another launcher may have spawned after our outer scan
                    # but before this serialized start point. Any root-scoped
                    # dashboard here is a singleton barrier; a later click can
                    # reuse it once healthy.
                    if self._running_dashboard_processes():
                        raise RuntimeError("another dashboard started; retry opening it")
                    if cancelled.is_set() or self.streamlit is not owned:
                        return None
                    spawned_dashboard = subprocess.Popen(
                        [_get_python_exe(), "-m", "streamlit", "run",
                         dashboard_script,
                         "--server.port", str(port),
                         "--server.address", bind_address,
                         "--server.enableXsrfProtection", "true",
                         "--server.enableCORS", "true",
                         "--server.headless", "true"],
                        env=env, cwd=PROJECT_ROOT, **kw
                    )
                    dashboard_registry = getattr(
                        self, "_dashboard_processes", None
                    )
                    register_dashboard = getattr(
                        dashboard_registry, "register", None
                    )
                    if not callable(register_dashboard) or not register_dashboard(
                        spawned_dashboard
                    ):
                        raise RuntimeError(
                            "dashboard process registry rejected the start"
                        )
                    self.streamlit = spawned_dashboard
                    self._dashboard_port = port
                    self._write_dashboard_process_status()
            except Exception:
                if spawned_dashboard is not None:
                    stopped = self._stop_owned_dashboard_process(
                        spawned_dashboard,
                        getattr(self, "_dashboard_processes", None),
                    )
                    if stopped and self.streamlit is spawned_dashboard:
                        self.streamlit = None
                    elif not stopped:
                        # A child created before a guard-release or later
                        # startup failure remains ours until a future shutdown
                        # can prove it exited.
                        self.streamlit = spawned_dashboard
                raise
            owned = spawned_dashboard
        else:
            port = int(self._dashboard_port or 8501)
        try:
            if self._wait_for_owned_dashboard(cancelled, owned, port):
                return port, owned, None
        finally:
            if cancelled.is_set() and spawned_dashboard is self.streamlit and spawned_dashboard is not None:
                if self._stop_owned_dashboard_process(spawned_dashboard, self._dashboard_processes):
                    self.streamlit = None
        return None

    def _check_for_updates_async(self) -> None:
        """Check private Git updates without blocking the launcher startup."""
        ownership_lock = self.__dict__.get("_update_check_lock")
        if ownership_lock is None:
            ownership_lock = threading.Lock()
            self._update_check_lock = ownership_lock

        def _worker(owner_state: dict) -> None:
            try:
                try:
                    update_python = _get_python_exe()
                    r = run_bounded_capture(
                        [update_python, "-m", "tools.update_check", "--json"],
                        cwd=PROJECT_ROOT,
                        timeout=15,
                        max_output_bytes=_UPDATE_CHECK_CAPTURE_MAX_BYTES,
                        wrapper_python=update_python,
                        **subprocess_no_window_kwargs(),
                    )
                    raw = (r.stdout or "").strip()
                    data = json.loads(raw) if raw else {}
                    if r.returncode != 0 and not data:
                        data = {
                            "ok": False,
                            "reason": "check_failed",
                            "message": (
                                r.stderr
                                or r.stdout
                                or "Update-Check fehlgeschlagen"
                            ).strip(),
                        }
                except Exception as exc:
                    data = {
                        "ok": False,
                        "reason": "check_failed",
                        "message": str(exc),
                    }
                _post_ui(self, lambda d=data: self._apply_update_check_result(d))
            finally:
                with ownership_lock:
                    owner_state["done"].set()
                    if self.__dict__.get("_update_check_state") is owner_state:
                        self._update_check_state = None

        report_start_failure = False
        worker = None
        owner_state = None
        with ownership_lock:
            if self.__dict__.get("_update_check_started", False):
                return
            self._update_check_started = True
            owner_state = {"done": threading.Event(), "thread": None}
            try:
                worker = threading.Thread(
                    target=lambda: _worker(owner_state),
                    daemon=True,
                    name="launcher-update-check",
                )
            except BaseException as exc:
                self._update_check_started = False
                if not isinstance(exc, Exception):
                    raise
                report_start_failure = True
            else:
                owner_state["thread"] = worker
                self._update_check_state = owner_state
        if worker is not None and owner_state is not None:
            try:
                worker.start()
            except BaseException as exc:
                with ownership_lock:
                    safe_prelaunch = (
                        isinstance(exc, Exception)
                        and thread_definitely_never_started(worker)
                        and self._update_check_state is owner_state
                    )
                    if safe_prelaunch:
                        owner_state["done"].set()
                        self._update_check_state = None
                        self._update_check_started = False
                if not isinstance(exc, Exception):
                    raise
                if not safe_prelaunch:
                    return
                report_start_failure = True
        if report_start_failure:
            try:
                self._apply_update_check_result({
                    "ok": False,
                    "reason": "check_failed",
                    "message": "Update-Check konnte nicht gestartet werden.",
                })
            except Exception:
                pass

    def _apply_update_check_result(self, data: dict) -> None:
        try:
            last_update = data.get("last_update") if isinstance(data.get("last_update"), dict) else {}
            if not data.get("ok"):
                reason = str(data.get("reason") or "")
                if reason == "git_missing":
                    msg = "Update-System nicht bereit: Git for Windows fehlt."
                elif reason == "repo_missing":
                    msg = "Update-System nicht konfiguriert."
                elif reason == "remote_unreachable":
                    msg = "Update-Check nicht erreichbar. Pruefe Netzwerk, Proxy und GitHub-Zugriff."
                elif reason == "check_failed":
                    detail = str(data.get("message") or "").strip()
                    msg = "Update-Check fehlgeschlagen" + (f": {detail[:180]}" if detail else ".")
                else:
                    msg = ""
                if reason in {"remote_unreachable", "branch_missing"} and last_update.get("status") == "failed":
                    detail = str(last_update.get("message") or "").strip()
                    local_msg = detail or "Letztes lokales Update fehlgeschlagen."
                    self._set_update_status_override(
                        f"{local_msg[:106]} | Remotecheck fehlgeschlagen.", ttl_sec=45.0,
                    )
                elif msg:
                    self._set_update_status_override(msg, ttl_sec=30.0)
                    if reason not in {"repo_missing", "git_missing", "remote_unreachable"} and not getattr(self, "_update_notice_shown", False):
                        self._update_notice_shown = True
                        try:
                            from tkinter import messagebox
                            messagebox.showwarning("Obsidian Update", msg)
                        except Exception:
                            pass
                return
            if not data.get("update_available"):
                self._pending_update_data = None
                self._clear_update_status_override()
                self._set_update_cta_visible(False)
                if last_update.get("status") == "failed":
                    self._set_update_status_override(
                        f"Letztes Update fehlgeschlagen: {last_update.get('message', '')}",
                        ttl_sec=45.0,
                    )
                return
            remote = str(data.get("remote") or "")[:8]
            failed_note = ""
            same_failed_remote = (
                last_update.get("status") == "failed"
                and str(last_update.get("remote") or "")
                and str(last_update.get("remote") or "") == str(data.get("remote") or "")
            )
            if last_update.get("status") == "failed":
                failed_note = f"\n\nLetzter Update-Versuch: {last_update.get('message', '')}"
            if same_failed_remote:
                self._pending_update_data = data
                self._set_update_cta_visible(True)
                detail = str(last_update.get("message") or "").strip()
                msg = (
                    f"Update {remote} ist verfuegbar, letzter Versuch fuer diesen Stand ist fehlgeschlagen."
                    + (f" Grund: {detail[:180]}" if detail else "")
                    + " Nach Behebung erneut per Update-Button starten."
                )
                self._set_update_status_override(msg, ttl_sec=60.0)
                return
            if data.get("bootstrap_required"):
                msg = ("Einmalige Update-Einrichtung ist verfuegbar. "
                       "Der Launcher wird geschlossen, der private Git-Stand "
                       "initialisiert und danach automatisch neu gestartet."
                       + failed_note)
            else:
                msg = (f"Update verfuegbar ({remote}). Der Launcher wird geschlossen, "
                       "das Update installiert und danach automatisch neu gestartet."
                       + failed_note)
            self._pending_update_data = data
            self._set_update_status_override(msg)
            self._set_update_cta_visible(True)
            if getattr(self, "_update_notice_shown", False):
                return
            self._update_notice_shown = True
            self._show_pending_update_prompt()
        except Exception:
            pass

    def _show_pending_update_prompt(self) -> None:
        try:
            data = getattr(self, "_pending_update_data", None)
            if not data:
                return
            remote = str(data.get("remote") or "")[:8]
            last_update = data.get("last_update") if isinstance(data.get("last_update"), dict) else {}
            failed_note = ""
            if last_update.get("status") == "failed":
                failed_note = f"\n\nLetzter Update-Versuch: {last_update.get('message', '')}"
            if data.get("bootstrap_required"):
                msg = ("Einmalige Update-Einrichtung ist verfuegbar. "
                       "Der Launcher wird geschlossen, der private Git-Stand "
                       "initialisiert und danach automatisch neu gestartet."
                       + failed_note)
            else:
                msg = (f"Update verfuegbar ({remote}). Der Launcher wird geschlossen, "
                       "das Update installiert und danach automatisch neu gestartet."
                       + failed_note)
            try:
                from tkinter import messagebox
                if messagebox.askyesno("Obsidian Update", msg + "\n\nJetzt installieren?"):
                    self._start_external_update_and_exit()
            except Exception:
                pass
        except Exception:
            pass

    def _show_recent_cross_live_setup_result(self) -> None:
        from launcher.ui.logging_panel import log_to_card
        from tools.cross_live_setup_launcher import read_recent_setup_outcome

        card = self.cards.get("CROSS")
        result = read_recent_setup_outcome()
        if card is not None and result is not None and not self._ui_dispatch_closed:
            ok, message = result
            log_to_card(card, "info" if ok else "error", message)

    def _offer_cross_live_first_run(self, bot, card, snapshot) -> None:
        from tkinter import messagebox
        from bot_utils.sim_flag import _to_bool
        from trading.cross_rebalance_evidence import configured_risk_scope

        if (self._ui_dispatch_closed or self._inflight_update_process is not None
                or self.bots.get("CROSS") is not bot or self.cards.get("CROSS") is not card
                or bot.is_running() or self.config.get("CROSS", {}) != snapshot
                or _to_bool(snapshot.get("SIMULATION")) is not False):
            return
        try:
            scope = configured_risk_scope(simulation=False)
        except (OSError, TypeError, ValueError):
            messagebox.showerror("CROSS LIVE einrichten", "Das konfigurierte Konto konnte nicht geprüft werden.", parent=self)
            return
        if messagebox.askyesno(
                "CROSS LIVE einrichten",
                "CROSS LIVE benötigt einen ersten Risikostand für das konfigurierte Konto.\n\n"
                "Die Einrichtung schließt den Launcher und prüft das Konto und die lokalen Handelsdaten. "
                "Stoppe vorher alle Bots. Die Prüfung kann mehrere Minuten dauern.\n\n"
                "Der Risikostand beginnt ohne historische Renditen. Anschließend öffnet sich der Launcher "
                "wieder und du kannst CROSS mit Start aktivieren.\n\nJetzt einrichten?",
                parent=self):
            if (self.bots.get("CROSS") is bot and self.cards.get("CROSS") is card
                    and self.config.get("CROSS", {}) == snapshot):
                self._start_external_update_and_exit(cross_live_scope=scope)

    def _can_close_idle_ui_for_maintenance(self, scan_error) -> bool:
        """This fallback permits GUI teardown only. Maintenance proves exclusion."""
        from core.database import get_open_positions_db
        from launcher.core.bot_controller import read_close_stop_preview

        if (not scan_error.can_close_idle_launcher or scan_error.external
                or scan_error.inventory or scan_error.confirmed_bots
                or getattr(self, "_restart_in_progress", ())):
            return False
        try:
            if any(not bot.idle_for_launcher_close() for bot in self.bots.values()):
                return False
            for name in self.bots:
                preview = read_close_stop_preview(self, name)
                if (preview.sim_positions or preview.live_positions or get_open_positions_db(name)
                        or get_open_positions_db(f"{name} (SIM)")):
                    return False
        except Exception:
            return False
        return True

    def _start_external_update_and_exit(self, *, cross_live_scope: str | None = None) -> None:
        """Hand off exclusive maintenance to a helper and close the GUI.

        The helper waits for the launcher and its supervisor to exit before
        changing the installation or writing the initial CROSS LIVE epoch.
        """
        cross_setup = cross_live_scope is not None
        require_install_lease = False
        title = "CROSS LIVE einrichten" if cross_setup else "Obsidian Update"
        registry_prepared = False
        updater_process = None
        retained_updater_stopped = True
        try:
            from launcher.core.bot_controller import parameter_write_pending, start_precheck_pending
            from tkinter import messagebox
            if cross_setup:
                from trading.cross_rebalance_evidence import configured_risk_scope
                from bot_utils.sim_flag import read_simulation_flag
                if (self._ui_dispatch_closed or self._inflight_update_process is not None
                        or read_simulation_flag("CROSS") is not False
                        or configured_risk_scope(simulation=False) != cross_live_scope):
                    messagebox.showwarning(title, "CROSS-Modus oder Konto hat sich geändert. Klicke erneut auf Start.")
                    return
            if any(start_precheck_pending(self, name) for name in self.bots):
                messagebox.showwarning(title, "Eine Startprüfung läuft noch.")
                return
            if parameter_write_pending(self):
                messagebox.showwarning(title, "Parameter werden noch gespeichert.")
                return
            editor = getattr(self, "_parameter_editor", None)
            if editor is not None:
                if cross_setup:
                    messagebox.showwarning(title, "Schließe zuerst das Parameterfenster und klicke erneut auf Start.")
                    return
                name, window = editor
                if not self._close_parameter_editor(window, name, after_close=self._start_external_update_and_exit):
                    return
            running = [name for name, bot in self.bots.items() if bot.is_running()]
            try:
                external = self._externally_active_bots()
            except _IncompleteBotProcessScan as exc:
                if running or not ObsidianApp._can_close_idle_ui_for_maintenance(self, exc):
                    raise
                external = {}
                require_install_lease = True
            blockers = running + [b for b in external if b not in running]
            if blockers:
                if cross_setup:
                    messagebox.showwarning(title, "Stoppe zuerst die laufenden Bots: " + ", ".join(blockers))
                    return
                messagebox.showwarning(
                    "Obsidian Update",
                    "Update nicht gestartet. Stoppe zuerst alle laufenden Bots: "
                    + ", ".join(blockers)
                    + "\n\nDanach kannst du das Update ueber den gelben Update-Button starten.",
                )
                self._set_update_cta_visible(True)
                return
            runner_name = "cross_live_setup_launcher.py" if cross_setup else "update_launcher.py"
            runner = os.path.join(PROJECT_ROOT, "tools", runner_name)
            if not os.path.exists(runner):
                messagebox.showerror(title, "Installationsdatei fehlt: tools/" + runner_name)
                return
            if not ObsidianApp._stop_registered_tools_for_shutdown(self):
                return
            registry_prepared = True
            retained_updater_stopped = False
            retained_updater_stopped = (
                ObsidianApp._stop_or_retain_failed_update_process(self)
            )
            if not retained_updater_stopped:
                raise RuntimeError("previous update runner is still active")
            pyw = _get_pythonw_exe()
            exe = pyw if pyw and os.path.exists(str(pyw)) else _get_python_exe()
            cmd = [exe, runner, "--parent-pid", str(os.getpid())]
            if cross_setup:
                cmd.extend(["--expected-scope", cross_live_scope])
                self.status_text.set("CROSS LIVE wird eingerichtet. Der Launcher wird geschlossen …")
            else:
                cmd.extend(["--restart", "--progress-ui"])
                if require_install_lease:
                    cmd.append("--require-install-lease")
                pending = getattr(self, "_pending_update_data", None)
                if isinstance(pending, dict):
                    remote = str(pending.get("remote") or "").strip()
                    branch = str(pending.get("branch") or "").strip()
                    if remote:
                        cmd.extend(["--remote", remote])
                    if branch:
                        cmd.extend(["--branch", branch])
                self._set_update_cta_visible(False)
                self._clear_update_status_override()
                self.status_text.set("Update startet, Launcher wird geschlossen ...")
            updater_process = subprocess.Popen(
                cmd,
                cwd=PROJECT_ROOT,
                **subprocess_no_window_kwargs(),
            )
            self._inflight_update_process = updater_process
            if not self._shutdown_clean(tools_stopped=True):
                raise RuntimeError("launcher shutdown did not complete")
        except BaseException as exc:
            cleanup_errors: list[BaseException] = []
            updater_stopped = updater_process is None
            if updater_process is not None:
                try:
                    updater_stopped = (
                        ObsidianApp._stop_or_retain_failed_update_process(
                            self, updater_process
                        )
                    )
                except BaseException as cleanup_exc:
                    cleanup_errors.append(cleanup_exc)
                    updater_stopped = False
                if (
                    updater_stopped
                    and getattr(self, "_inflight_update_process", None)
                    is updater_process
                ):
                    self._inflight_update_process = None
            all_updaters_stopped = (
                retained_updater_stopped and updater_stopped
            )
            registry_reopened = False
            if registry_prepared and all_updaters_stopped:
                registry = getattr(self, "tool_processes", None)
                resume = getattr(registry, "resume_after_aborted_shutdown", None)
                if callable(resume):
                    try:
                        registry_reopened = bool(resume())
                    except BaseException as cleanup_exc:
                        cleanup_errors.append(cleanup_exc)
            if registry_reopened:
                try:
                    if not cross_setup:
                        self._set_update_cta_visible(True)
                    self.status_text.set("Einrichtung nicht gestartet" if cross_setup else "Update nicht gestartet")
                except BaseException as cleanup_exc:
                    cleanup_errors.append(cleanup_exc)
            cleanup_kinds = ", ".join(
                sorted({type(error).__name__ for error in cleanup_errors})
            )
            for cleanup_error in cleanup_errors:
                try:
                    exc.add_note(
                        "update rollback failure: "
                        f"{type(cleanup_error).__name__}"
                    )
                except Exception:
                    pass
            if cleanup_kinds:
                stderr = sys.stderr
                if stderr is not None:
                    try:
                        stderr.write(
                            "[Launcher] update rollback remained uncertain: "
                            f"{cleanup_kinds}\n"
                        )
                    except BaseException:
                        pass
            try:
                from tkinter import messagebox
                cleanup_note = (
                    f"\n\nRollback unvollstaendig: {cleanup_kinds}"
                    if cleanup_kinds
                    else ""
                )
                messagebox.showerror(
                    title,
                    ("Einrichtung konnte nicht gestartet werden.\n" + type(exc).__name__ if cross_setup
                     else f"Update konnte nicht gestartet werden:\n{exc}")
                    + cleanup_note,
                )
            except BaseException as report_exc:
                try:
                    exc.add_note(
                        "update error reporting failure: "
                        f"{type(report_exc).__name__}"
                    )
                except Exception:
                    pass
            if not isinstance(exc, Exception) and all_updaters_stopped:
                raise

    def _toggle_log_expanded(self, name):
        """Resize the existing display without touching messages or filters."""
        card = self.cards[name]
        box = card["log_box"]
        top_index = box.index("@0,0")
        expanded = not card.get("_log_expanded", False)
        box.configure(height=18 if expanded else 8)
        card["_log_expanded"] = expanded
        card["log_expand_btn"].configure(text="Compact" if expanded else "Expand")

        def restore_view():
            if not box.winfo_exists():
                return
            if card["auto_var"].get():
                box.see("end")
            else:
                box.yview(top_index)
            self._refresh_main_scrollregion()

        self.after_idle(restore_view)

    def _clear_card_log(self, name):
        card = self.cards[name]
        log_box = card["log_box"]
        log_box.config(state="normal")
        log_box.delete("1.0", "end")
        log_box.config(state="disabled")
        display_filter = card.get("log_filter")
        reset = getattr(display_filter, "reset", None)
        if callable(reset):
            reset()

    #  LLM MODEL SELECTOR 

    def _ollama_switch_is_current(
        self,
        model: str,
        generation: int | None,
    ) -> bool:
        with self._ollama_switch_lock:
            try:
                if self.config.get("LLM_MODEL") != model:
                    return False
            except Exception:
                return False
            if generation is None:
                return True
            return (
                self._ollama_switch_generation == generation
                and self._ollama_switch_desired == model
            )

    def _publish_ollama_cache_if_current(
        self,
        model: str,
        generation: int | None,
    ) -> bool:
        with self._ollama_switch_lock:
            try:
                current = self.config.get("LLM_MODEL") == model
            except Exception:
                current = False
            if generation is not None:
                current = current and (
                    self._ollama_switch_generation == generation
                    and self._ollama_switch_desired == model
                )
            if not current:
                return False
            try:
                with self.poller.lock:
                    self.poller.cache["llm"] = {
                        "online": True,
                        "model": model,
                        "loaded": True,
                    }
            except Exception:
                return False
        return True

    def _run_ollama_model_switch_worker(self, owner_state: dict) -> None:
        try:
            while True:
                with self._ollama_switch_lock:
                    model = self._ollama_switch_desired
                    generation = self._ollama_switch_generation
                if not model:
                    return
                try:
                    self._switch_ollama_model_async(model, generation=generation)
                except Exception as exc:
                    error_text = (
                        f"Ollama model switch failed: "
                        f"{type(exc).__name__}: {exc}"
                    )

                    def _log_current_worker_error(
                        target=model,
                        target_generation=generation,
                        message=error_text,
                    ):
                        if self._ollama_switch_is_current(
                            target,
                            target_generation,
                        ):
                            self._log_to_card(
                                self.cards[BOT_ORDER[0]],
                                "warn",
                                message,
                            )

                    try:
                        _post_ui(self, _log_current_worker_error)
                    except Exception:
                        pass
                with self._ollama_switch_lock:
                    if (
                        self._ollama_switch_generation == generation
                        and self._ollama_switch_desired == model
                    ):
                        # Retire admission under the quiescence lock. A new
                        # request after unlock must acquire its own worker.
                        owner_state["done"].set()
                        if self._ollama_switch_state is owner_state:
                            self._ollama_switch_state = None
                            if self._ollama_switch_thread is owner_state.get("thread"):
                                self._ollama_switch_thread = None
                        return
        finally:
            with self._ollama_switch_lock:
                owner_state["done"].set()
                if getattr(self, "_ollama_switch_state", None) is owner_state:
                    self._ollama_switch_state = None
                    if self._ollama_switch_thread is owner_state.get("thread"):
                        self._ollama_switch_thread = None

    def _request_ollama_model_switch(self, new_model: str) -> bool:
        model = str(new_model or "").strip()
        if not model:
            return False
        with self._ollama_switch_lock:
            if getattr(self, "_ollama_switch_terminal", False):
                return False
            self._ollama_switch_generation += 1
            self._ollama_switch_desired = model
            if getattr(self, "_ollama_switch_state", None) is not None:
                return True
            owner_state = {
                "done": threading.Event(),
                "thread": None,
            }
            try:
                worker = threading.Thread(
                    target=lambda: self._run_ollama_model_switch_worker(
                        owner_state
                    ),
                    name="ollama-switch-worker",
                    daemon=True,
                )
            except Exception:
                return False
            owner_state["thread"] = worker
            self._ollama_switch_state = owner_state
            self._ollama_switch_thread = worker
            try:
                worker.start()
            except BaseException as exc:
                if (
                    isinstance(exc, Exception)
                    and thread_definitely_never_started(worker)
                    and self._ollama_switch_state is owner_state
                ):
                    owner_state["done"].set()
                    self._ollama_switch_state = None
                    if self._ollama_switch_thread is worker:
                        self._ollama_switch_thread = None
                if not isinstance(exc, Exception):
                    raise
                return False
        return True

    def _switch_ollama_model_async(
        self,
        new_model: str,
        *,
        generation: int | None = None,
    ) -> None:
        """Actively switch the active model in Ollama's VRAM.

        Runs in a background thread (called from _apply via Thread.start).
        Three steps:

        1. List currently-loaded models via ``/api/ps``.
        2. For each model that's NOT the new one, send a generate request
           with ``keep_alive=0``  Ollama interprets that as "use it now
           then immediately unload". Empty prompt + num_predict=0 makes
           this a no-op that just frees VRAM.
        3. Warm up the new model with a 1-token generate + a long
           keep_alive (24h) so it stays resident.

        On success the sidebar's /api/ps probe will report ONLY the new
        model as loaded  which makes get_llm_info() return it
        unambiguously.

        We log progress to TREND's card by default (or whichever's
        running) so the user can see what's happening.
        """
        import requests as _rq
        from launcher.config.settings import OLLAMA_URL

        # Pick a card to log to (prefer a running bot, fallback to first)
        running = [n for n in BOT_ORDER if self.bots[n].is_running()]
        log_target = running[0] if running else BOT_ORDER[0]

        def _log(severity: str, msg: str) -> None:
            if not self._ollama_switch_is_current(new_model, generation):
                return
            def _emit_if_current() -> None:
                if self._ollama_switch_is_current(new_model, generation):
                    self._log_to_card(self.cards[log_target], severity, msg)
            try:
                _post_ui(self, _emit_if_current)
            except Exception:
                pass

        try:
            #  Step 1: probe what's loaded 
            try:
                loaded = _fetch_ollama_model_names("/api/ps", timeout=2.0)
            except Exception as e:
                _log("warn", f"Ollama probe failed ({type(e).__name__})  "
                              f"new model will load on first bot request")
                return

            #  Step 2: unload everything that isn't the new one 
            unloaded = []
            for m in loaded:
                if m == new_model:
                    continue
                try:
                    from config.native_http_policy import post
                    response = post(
                        f"{OLLAMA_URL}/api/generate",
                        profile='ollama',
                        json={
                            "model": m,
                            "prompt": "",
                            "keep_alive": 0,   # unload immediately
                            "options": {"num_predict": 0},
                        },
                        timeout=10,
                    )
                    response.close()
                    unloaded.append(m)
                except Exception:
                    pass  # silent  the load step below will succeed anyway

            #  Step 3: warm up the new model 
            # 24h keep_alive so the model stays resident across bot scan
            # cycles. The bot's own generate() calls will reset this
            # timer on each use.
            try:
                from config.native_http_policy import post
                r = post(
                    f"{OLLAMA_URL}/api/generate",
                    profile='ollama',
                    json={
                        "model": new_model,
                        "prompt": "hi",
                        "keep_alive": "24h",
                        "options": {"num_predict": 1},
                    },
                    timeout=120,   # cold-load of 14B can take 30-60s
                )
                status_code = r.status_code
                r.close()
                if status_code == 200:
                    if not self._publish_ollama_cache_if_current(
                        new_model,
                        generation,
                    ):
                        return
                    # ONE concise summary line, not three.
                    suffix = (f" (replaced {', '.join(unloaded)})"
                                if unloaded else "")
                    _log("system",
                          f" Ollama: {new_model} active{suffix}")
                elif status_code == 404:
                    _log("warn", f" Model {new_model} not installed. "
                                  f"Run: ollama pull {new_model}")
                else:
                    _log("warn", f" Ollama load: HTTP {status_code}")
            except _rq.Timeout:
                _log("warn", f"Ollama: {new_model} load timed out (>120s)")
            except Exception as e:
                _log("warn", f"Ollama: load failed ({type(e).__name__})")
        except Exception as e:
            _log("warn", f"Model switch failed ({type(e).__name__})")

    def _show_model_selector(self):
        dlg = ctk.CTkToplevel(self)
        dlg.title("Select LLM Model")
        width, height = safe_geometry(dlg, 480, 600, parent=self)
        dlg.minsize(min(480, width), min(560, height))
        dlg.configure(fg_color=COLORS["panel"])
        dlg.grab_set()
        dlg.transient(self)
        force_dark_titlebar(dlg)

        #  Apply / Cancel buttons  packed FIRST with side="bottom" so they
        # are always visible even when the radio-button list is dynamically
        # inserted above them by the background model-fetch thread.
        # (Old: packed last  130px ScrollableFrame pushed btn_row off-screen)
        btn_row = AdaptiveActionRow(dlg, fg_color="transparent")
        btn_row.pack(side="bottom", fill="x", padx=24, pady=16)
        body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                      scrollbar_button_color=COLORS["border"])
        body.pack(fill="both", expand=True, padx=8, pady=4)

        def _apply():
            new_model = manual_entry.get().strip() or selected_var.get()
            if not new_model:
                return
            save_failed_reason = None
            persisted_config = None
            try:
                persisted_config = save_config_merge({"LLM_MODEL": new_model})
                cfg_written = persisted_config.get("LLM_MODEL")
            except Exception as e:
                save_failed_reason = f"{type(e).__name__}: {e}"
                cfg_written = None

            if save_failed_reason or cfg_written != new_model:
                reason = (save_failed_reason
                            or f"verify failed (disk: {cfg_written!r})")
                self._log_to_card(self.cards[BOT_ORDER[0]], "warn",
                                    f"Failed to save LLM_MODEL: {reason}")
                # Show in the dialog too so the user doesn't miss it
                try:
                    self.sb_llm_model.configure(text="  (save failed)")
                except Exception:
                    pass
                return

            # Commit in-memory config and loading telemetry under the same
            # switch lock used by the worker's final cache publication.
            with self._ollama_switch_lock:
                self.config = persisted_config
                try:
                    with self.poller.lock:
                        self.poller.cache["llm"] = {
                            "online": True, "model": new_model, "loaded": False,
                        }
                except Exception:
                    pass

            # Update sidebar immediately so the user sees feedback
            self.sb_llm_model.configure(text=f"  {new_model}")

            dlg.destroy()

            # Writing bot_config.json alone doesn't make Ollama use the new
            # model  Ollama keeps the last-requested model in VRAM until its
            # keep_alive timer fires. So switch ACTIVELY in a background thread:
            #   1) unload the previous model (keep_alive=0 on a no-op generate)
            #   2) warm up the new model     (1-token generate, long keep_alive)
            # The bot subprocesses then see the new model already in VRAM on
            # their next generate()  no scan-cycle latency.
            if not self._request_ollama_model_switch(new_model):
                self._log_to_card(
                    self.cards[BOT_ORDER[0]],
                    "warn",
                    f"Ollama: could not start model switch for {new_model}",
                )

            # Single concise log line per card  the async switch worker
            # below adds 2-3 more lines to ONE card (the primary one) so
            # the user can follow progress. Logging to every card causes
            # visual noise with no extra info.
            primary_card = next(
                (n for n in BOT_ORDER if self.bots[n].is_running()),
                BOT_ORDER[0],
            )
            self._log_to_card(self.cards[primary_card], "system",
                                f"LLM_MODEL  {new_model} "
                                f"(loading into VRAM)")

        keyboard_button(btn_row, text="Apply", height=36, corner_radius=8,
                       font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                       fg_color=COLORS["purple"], hover_color=COLORS["purple_dim"],
                       text_color="#ffffff", width=120, command=_apply
                       ).pack(side="right")
        keyboard_button(btn_row, text="Cancel", height=36, corner_radius=8,
                       font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                       fg_color="transparent", hover_color=COLORS["panel_hover"],
                       text_color=COLORS["text_muted"],
                       border_width=1, border_color=COLORS["border"], width=90,
                       command=dlg.destroy
                       ).pack(side="right", padx=(0, 8))

        #  Content (top-anchored, fills space above the fixed buttons) 
        ctk.CTkLabel(body, text="Select LLM Model",
                      font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                      text_color=COLORS["text"]
                      ).pack(padx=24, pady=(20, 4), anchor="w")
        ctk.CTkLabel(body,
                      text="Any Ollama model that generates text works.\n"
                            "Reasoning models (deepseek-r1, qwen) give best results.",
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=COLORS["text_muted"], justify="left"
                      ).pack(padx=24, anchor="w")

        # Zentraler Default statt hartkodiertem Modellnamen
        try:
            from core.constants import LLM_MODEL_DEFAULT as _LLM_DEFAULT
        except Exception:
            _LLM_DEFAULT = "qwen2.5:14b"
        current = _read_ui_configured_model(_LLM_DEFAULT)

        # Show the currently-configured model prominently so the user can
        # tell at a glance whether their last "Apply" stuck.
        current_box = ctk.CTkFrame(body, fg_color=COLORS["bg"], corner_radius=6,
                                     border_width=1, border_color=COLORS["border"])
        current_box.pack(fill="x", padx=24, pady=(12, 4))
        ctk.CTkLabel(current_box, text="CURRENT (from bot_config.json):",
                      font=ctk.CTkFont(FONT_BODY, 9, "bold"),
                      text_color=COLORS["text_subtle"]
                      ).pack(side="left", padx=(10, 6), pady=8)
        ctk.CTkLabel(current_box, text=current,
                      font=ctk.CTkFont(self.mono_font, 12, "bold"),
                      text_color=COLORS["balanced"]
                      ).pack(side="left", pady=8)

        installed = []
        status_lbl = ctk.CTkLabel(body, text="Loading installed models...",
                                    font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                                    text_color=COLORS["text_muted"])
        status_lbl.pack(padx=24, pady=(12, 4), anchor="w")

        # Fetch the model list in a background thread, then hand the result
        # back to the UI via self.after()  a synchronous `_req.get` here would
        # freeze the Tkinter main thread for ~2s whenever Ollama is unreachable.
        scroll_container = {"widget": None}

        def _build_radio_list():
            """Build the radio button list. Called once installed is known."""
            if scroll_container["widget"] is not None:
                return  # already built
            if installed:
                scroll = ctk.CTkScrollableFrame(body, fg_color=COLORS["bg"], height=130,
                                                  scrollbar_button_color=COLORS["border"])
                # Pack BEFORE the "Or enter model name manually" label so the
                # visual order matches the original (radio list  divider  entry)
                scroll.pack(fill="x", padx=24, pady=(4, 0),
                              before=manual_label_ref.get("widget") if manual_label_ref.get("widget") else None)
                scroll_container["widget"] = scroll
                for model_name in installed:
                    is_current = model_name == current
                    ctk.CTkRadioButton(
                        scroll, text=model_name,
                        variable=selected_var, value=model_name,
                        font=ctk.CTkFont(self.mono_font, 11, "bold"),
                        text_color=COLORS["balanced"] if is_current else COLORS["text_dim"],
                        fg_color=COLORS["purple"], hover_color=COLORS["purple_dim"],
                        command=lambda m=model_name: manual_entry.delete(0, "end") or manual_entry.insert(0, m)
                    ).pack(anchor="w", padx=8, pady=3)

        def _fetch_models_bg():
            """Background worker: fetches model list, schedules UI update."""
            local_installed = []
            try:
                local_installed = _fetch_ollama_model_names(
                    "/api/tags", timeout=2.0
                )
            except Exception:
                pass
            # Apply on UI thread
            def _apply_models_to_ui():
                """Check widget existence before touching it  the user can
                close the model-selector dialog before Ollama responds, and
                without winfo_exists() the configure() would raise TclError.
                """
                import tkinter as _tk

                try:
                    if not status_lbl.winfo_exists():
                        return  # dialog was closed  bail silently
                except (_tk.TclError, AttributeError):
                    return

                try:
                    installed.extend(local_installed)
                    if installed:
                        status_lbl.configure(text=f"{len(installed)} model(s) installed")
                        _build_radio_list()
                    else:
                        status_lbl.configure(text="Ollama offline  enter model name manually")
                except _tk.TclError:
                    return  # widget destroyed mid-update
                except Exception:
                    return
            try:
                _post_ui(self, _apply_models_to_ui)
            except Exception:
                pass

        selected_var = ctk.StringVar(value=current)

        manual_label_ref = {}
        # side="bottom": Feld + Label direkt ueber den (ebenfalls bottom
        # gepackten) Apply/Cancel-Buttons verankern, damit die dynamisch
        # eingefgte Modell-Liste sie nie aus dem Fenster drckt. Wegen
        # bottom-Stacking zuerst das Feld (landet unten), dann das Label.
        manual_entry = ctk.CTkEntry(body, height=34, corner_radius=6,
                                      font=ctk.CTkFont(self.mono_font, 12),
                                      fg_color=COLORS["bg"], border_color=COLORS["border"],
                                      text_color=COLORS["text"],
                                      placeholder_text="e.g. llama3.2, qwen2.5:7b, mistral")
        manual_entry.pack(side="bottom", fill="x", padx=24, pady=(0, 4))
        manual_entry.insert(0, current)

        manual_label = ctk.CTkLabel(body, text="Or enter model name manually:",
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=COLORS["text_muted"])
        manual_label.pack(side="bottom", padx=24, pady=(12, 4), anchor="w")
        manual_label_ref["widget"] = manual_label

        # Start only after every closure dependency above is bound.  The
        # registry publishes ownership before Thread.start(), so an ambiguous
        # launch-then-raise cannot orphan a live fetch generation.  A proven
        # pre-launch failure leaves the fully built manual selector usable.
        try:
            self.critical_workers.start(
                _fetch_models_bg,
                name="ModelListFetch",
                daemon=True,
            )
        except BaseException as exc:
            if not isinstance(exc, Exception):
                raise
            try:
                status_lbl.configure(
                    text="Ollama offline  enter model name manually"
                )
            except Exception:
                pass

    #  ERROR LOG VIEWER 

    def _set_error_log_count(self, count):
        self.sb_errors.set(f"{count} logged")
        self.sb_errors._lbl.configure(
            text_color=COLORS["text_muted"],
            cursor="hand2",
        )

    def _show_error_log(self):
        error_log_path = _error_log_path()
        dlg = ctk.CTkToplevel(self)
        dlg.title("Error log history")
        safe_geometry(dlg, 780, 520, parent=self)
        dlg.configure(fg_color=COLORS["panel"])
        dlg.transient(self)
        force_dark_titlebar(dlg)

        head = ctk.CTkFrame(dlg, fg_color="transparent")
        head.pack(fill="x", padx=20, pady=(16, 8))
        ctk.CTkLabel(head, text="Error log history",
                      font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                      text_color=COLORS["text"]
                      ).pack(side="left")

        def _clear():
            """Surface PermissionError instead of a silent green tick. On
            Windows, error_log.txt may be held open by a bot subprocess; if the
            clear fails we must tell the user rather than falsely report "Error
            log cleared" (the badge would reappear on the next poll).
            """
            try:
                with open(error_log_path, "w", encoding="utf-8"):
                    pass
                box.config(state="normal")
                box.delete("1.0", "end")
                box.insert("end", "Error log cleared.")
                box.config(state="disabled")
                self._set_error_log_count(0)
            except PermissionError as e:
                # Show the actual error in the UI
                box.config(state="normal")
                box.insert(
                    "end",
                    f"\n\n Clear FAILED: a bot has the file open.\n"
                    f"Stop the bots first or wait for the next log rotation.\n"
                    f"({e})\n"
                )
                box.config(state="disabled")
                box.see("end")
            except OSError as e:
                box.config(state="normal")
                box.insert("end", f"\n\n Clear FAILED: {e}\n")
                box.config(state="disabled")
                box.see("end")

        def _copy():
            try:
                content = box.get("1.0", "end")
                self.clipboard_clear()
                self.clipboard_append(content)
            except Exception:
                pass

        btns = ctk.CTkFrame(head, fg_color="transparent")
        btns.pack(side="right")
        keyboard_button(btns, text="Copy All", width=90, height=28,
                       font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                       fg_color=COLORS["purple"], hover_color=COLORS["purple_dim"],
                       text_color="#ffffff", corner_radius=6, command=_copy
                       ).pack(side="left", padx=(0, 6))
        keyboard_button(btns, text="Clear Log", width=90, height=28,
                       font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                       fg_color="transparent", hover_color=COLORS["panel_hover"],
                       text_color=COLORS["danger"], border_width=1,
                       border_color=COLORS["border"], corner_radius=6, command=_clear
                       ).pack(side="left")

        ctk.CTkLabel(
            dlg,
            text="Recorded errors may be from earlier sessions. Check bot health for current status.",
            font=ctk.CTkFont(FONT_BODY, 11),
            text_color=COLORS["text_muted"], anchor="w", wraplength=740,
        ).pack(fill="x", padx=20, pady=(0, 8))

        log_frame = ctk.CTkFrame(dlg, fg_color=COLORS["bg"], corner_radius=8)
        log_frame.pack(fill="both", expand=True, padx=20, pady=(0, 20))

        box = tk.Text(log_frame, bg=COLORS["bg"], fg=COLORS["text_dim"],
                       font=(self.mono_font, 10, "bold"),
                       highlightthickness=0, bd=0, padx=12, pady=10,
                       wrap="word", state="disabled")
        box.pack(side="left", fill="both", expand=True)
        sb = tk.Scrollbar(log_frame, command=box.yview,
                           bg=COLORS["panel"], troughcolor=COLORS["bg"],
                           borderwidth=0, highlightthickness=0)
        sb.pack(side="right", fill="y")
        box.config(yscrollcommand=sb.set)
        box.config(state="normal")
        if os.path.exists(error_log_path):
            try:
                content = _read_error_log_tail(error_log_path)
                box.insert("end", content if content else "No errors logged.")
            except Exception:
                box.insert("end", "Could not read error log.")
        else:
            box.insert("end", "No errors logged yet.")
        box.config(state="disabled")
        box.see("end")

    #  LOG OUTPUT 

    def _log_to_card(self, card, severity, msg):
        from launcher.ui.logging_panel import log_to_card
        log_to_card(card, severity, msg)

    def _severity_to_badge(self, severity, msg=''):
        from launcher.ui.logging_panel import _severity_to_badge
        return _severity_to_badge(severity, msg)

    def _write_log_to_box(self, box, auto_var, severity, msg):
        from launcher.ui.logging_panel import write_log_to_box
        write_log_to_box(box, auto_var, severity, msg)

    def _update_ai_badge(self, card, running, global_llm_online, now_ts,
                         uses_llm=True):
        """Shim  delegates to launcher.ui.logging_panel.update_ai_badge.

        update_ai_badge reads ai_mode/ai_mode_ts directly from `card` and
        takes only `now_ts`.
        """
        from launcher.ui.logging_panel import update_ai_badge
        update_ai_badge(card, running, global_llm_online, now_ts, uses_llm)

    def _classify_severity(self, line):
        from launcher.ui.logging_panel import classify_severity
        return classify_severity(line)

    def _detect_ai_mode_from_log(self, line):
        from launcher.ui.logging_panel import detect_ai_mode_from_log
        return detect_ai_mode_from_log(line)

    def _reset_virtual_capital(self):
        """Reset the virtual-capital display to 1000 USDT.

        No DB rows are deleted; only the display offset is stored.
        """
        dlg = ctk.CTkToplevel(self)
        dlg.title("Reset Virtual Capital")
        safe_geometry(dlg, 400, 190, parent=self)
        dlg.configure(fg_color=COLORS["panel"])
        dlg.grab_set()
        dlg.transient(self)
        force_dark_titlebar(dlg)

        row = AdaptiveActionRow(dlg, fg_color="transparent")
        row.pack(side="bottom", fill="x", padx=12, pady=8)
        body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                      scrollbar_button_color=COLORS["border"])
        body.pack(fill="both", expand=True, padx=8, pady=4)

        ctk.CTkLabel(body, text="!",
                      font=ctk.CTkFont(self.mono_font, 36, "bold"),
                      text_color=COLORS["warning"]).pack(pady=(20, 4))
        ctk.CTkLabel(body, text="Reset Virtual Capital Display?",
                      font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                      text_color=COLORS["text"]).pack()
        ctk.CTkLabel(body,
                      text="The display resets to 1000 USDT.\nNo trades are deleted.",
                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=COLORS["text_dim"], justify="center").pack(pady=(8, 16))


        def _confirm():
            # Store current PnL as offset so the display jumps back to 1000.
            try:
                cache = self.poller.get_all()
                all_stats = cache.get("stats", {})
                if cache.get("metrics_error") and cache.get("metrics_error_scope") != "bot":
                    self.sb_balance_sim.set("Unavailable")
                    return
                modes = cache.get("mode_is_sim") or {}
                sim_stats = []
                for bot in BOT_ORDER:
                    mode = modes.get(bot, self.config.get(bot, {}).get("SIMULATION", True))
                    if type(mode) is not bool:
                        self.sb_balance_sim.set("Unavailable")
                        return
                    if mode:
                        sim_stats.append(all_stats.get(bot, {}))
                current_pnl = _ui_pnl_total(sim_stats, "pnl")
                if current_pnl is None:
                    self.sb_balance_sim.set("Unavailable")
                    return
                self._vc_offset = current_pnl
            except Exception:
                self.sb_balance_sim.set("Unavailable")
                return
            dlg.destroy()

        keyboard_button(row, text="Reset Display",
                       fg_color=COLORS["warning"], hover_color="#d97706",
                       text_color="#000000", width=130, height=34, corner_radius=8,
                       font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                       command=_confirm).pack(side="left", padx=6)
        keyboard_button(row, text="Cancel",
                       fg_color="transparent", hover_color=COLORS["panel_hover"],
                       text_color=COLORS["text_dim"], width=100, height=34, corner_radius=8,
                       font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                       border_width=1, border_color=COLORS["border"],
                       command=dlg.destroy).pack(side="left", padx=6)

    def _refresh_tick(self):
        """Guarded driver for the 500ms refresh loop. A widget/data error in
        _refresh must NEVER kill the loop  otherwise the whole UI freezes at
        defaults/0 (which is exactly what happened). Reschedule ALWAYS."""
        # A transient failure while the dispatch pump schedules its next
        # generation leaves the stopped flag set.  This independent owner-
        # thread cadence can safely re-arm it without letting workers enter
        # Tcl or creating a duplicate generation.
        if getattr(self, "_ui_dispatch_pump_stopped", False):
            ObsidianApp._arm_ui_dispatch_pump(self)
        try:
            self._refresh()
        except Exception as e:
            if not getattr(self, "_refresh_err_logged", False):
                try:
                    import sys as _sys
                    _sys.stderr.write(f"[UI] _refresh error (loop kept alive): {e}\n")
                except Exception:
                    pass
                self._refresh_err_logged = True
        else:
            self._refresh_err_logged = False
        finally:
            try:
                self.after(500, self._refresh_tick)
            except Exception:
                # A one-off Tcl scheduling failure must not permanently sever
                # the only log/status refresh cadence. During real teardown the
                # second attempt also fails and is intentionally ignored.
                try:
                    self.after(500, self._refresh_tick)
                except Exception:
                    pass

    def _safe_pack_before(self, widget, before, **kw):
        """pack(before=...) but never raise: on TclError (e.g. the reference
        widget isn't packed) fall back to a plain pack so one ordering glitch
        can't crash the entire refresh."""
        try:
            widget.pack(before=before, **kw)
        except Exception:
            try:
                widget.pack(**kw)
            except Exception:
                pass

    def _apply_sim_badge(self, bot: str, is_sim: bool):
        """Set a card's SIM/LIVE badge text+colours to match the given mode."""
        card = self.cards.get(bot)
        if not card:
            return
        btn = card.get("sim_btn")
        if not btn:
            return
        try:
            if not btn.winfo_exists():
                return
            btn.configure(**simulation_badge_style(is_sim))
        except Exception:
            pass

    def _runtime_sim_for_running_bot(self, bot: str, cache=None) -> bool | None:
        """Return a running bot's own SIM/LIVE mode when the heartbeat is fresh."""
        try:
            if not self.bots[bot].is_running():
                return None
            cached = self.poller.get_all() if cache is None else cache
            statuses = cached.get("runtime_status") or {}
            rs = statuses.get(bot) if isinstance(statuses, dict) else None
            if not isinstance(rs, dict):
                return None
            run_id = getattr(self.bots[bot], "run_id", "")
            if (
                not isinstance(run_id, str)
                or not run_id.strip()
                or run_id != run_id.strip()
                or rs.get("run_id") != run_id
            ):
                return None
            age = _runtime_monotonic_age(rs)
            if age is None:
                return None
            if age < -5.0 or age > 45.0:
                return None
            return _runtime_simulation_flag(rs)
        except Exception:
            return None
        return None

    def _external_runtime_status(
        self,
        bot: str,
        *,
        require_fresh: bool = False,
    ) -> dict | None:
        """Runtime status from a verified bot not owned by this launcher.

        Process identity remains a lifecycle blocker even if its heartbeat is
        stale. Callers that consume telemetry values can require freshness.
        """
        try:
            if self.bots[bot].is_running():
                return None
            rs = read_runtime_status(BOT_META[bot]["log_dir"])
            pid = positive_int_or_zero(rs.get("pid"))
            from core.process_identity import pid_matches_bot
            if not pid_matches_bot(pid, bot):
                return None
            if require_fresh and not _runtime_status_is_fresh(rs):
                return None
            return rs
        except Exception:
            return None

    def _externally_active_bots(
        self,
        *,
        telemetry: bool = False,
    ) -> dict[str, dict]:
        """Return externally owned bots for telemetry or lifecycle safety.

        UI refreshes may consume best-effort runtime-status rows. Quit and
        update callers use the default strict OS scan, because an empty or
        unreadable status file cannot prove that no bot process exists.
        """
        if not telemetry:
            can_close_idle_launcher = True
            unreadable = None
            confirmed_bots = set(BOT_ORDER)
            identified_pids = {}
            incomplete = None
            for attempt in range(3):
                try:
                    active = _scan_active_bot_processes(include_pids=True)
                except _IncompleteBotProcessScan as exc:
                    active = exc.inventory
                    can_close_idle_launcher &= exc.can_close_idle_launcher
                    unreadable = (exc.bracketed_pids if unreadable is None or
                                  unreadable == exc.bracketed_pids else frozenset())
                    incomplete = exc
                else:
                    incomplete = None
                # Keep *all* positive sightings, even when a later retry is
                # complete. A managed target must be visible in every pass.
                confirmed_bots.intersection_update(
                    name for name, evidence in active.items() if evidence.get("pids")
                )
                for name, evidence in active.items():
                    identified_pids.setdefault(name, set()).update(evidence["pids"])
                if incomplete is None or attempt == 2:
                    break
                time.sleep(0.1)
            external = {}
            for bot_name, pids in identified_pids.items():
                bot = self.bots[bot_name]
                proc = getattr(bot, "proc", None) if bot.is_running() else None
                opener_pid = getattr(proc, "pid", None)
                owns_runtime = getattr(bot, "owns_windows_runtime", None)
                for pid in pids:
                    if pid == opener_pid:
                        continue
                    if (proc is not None and callable(owns_runtime)
                            and owns_runtime(proc, bot.run_id, pid)):
                        continue
                    external[bot_name] = {"pid": pid}
                    break
            if incomplete is not None:
                # Never present a partial inventory as a complete scan.
                # Only bounded native SIM shutdown may use the corroborated
                # observations attached to this error.
                incomplete.can_close_idle_launcher = can_close_idle_launcher and bool(unreadable)
                incomplete.bracketed_pids = unreadable
                incomplete.confirmed_bots = frozenset(confirmed_bots)
                incomplete.external = external
                raise incomplete
            return external
        out: dict[str, dict] = {}
        for bot in BOT_ORDER:
            rs = self._external_runtime_status(bot)
            if rs is not None:
                out[bot] = rs
        return out

    def _sync_sim_state(self):
        """Keep the in-memory SIMULATION flags AND the per-card SIM/LIVE badge in
        sync with bot_config.json on disk. The flag can change OUTSIDE the launcher
        (a bot process, an external edit, the flag-file restore on restart); the
        launcher only loaded self.config once at startup. Without this the badge
        shows a STALE mode (e.g. LIVE while the bot is really SIM) and a later
        Save would write the stale in-memory mode back over the real on-disk one.
        Re-reading the authoritative flag fixes both. Throttled to ~2s."""
        now = time.monotonic()
        if now - getattr(self, "_sim_sync_ts", 0.0) < 2.0:
            return
        self._sim_sync_ts = now
        try:
            from bot_utils.sim_flag import read_simulation_flags
        except Exception:
            return
        disk_bots = []
        for bot in BOT_ORDER:
            runtime_sim = self._runtime_sim_for_running_bot(bot)
            if runtime_sim is not None:
                if bool(self.config.get(bot, {}).get("SIMULATION", True)) != runtime_sim:
                    self.config.setdefault(bot, {})["SIMULATION"] = runtime_sim
                    self._apply_sim_badge(bot, runtime_sim)
                continue
            if self.bots[bot].is_running():
                continue
            external_rs = self._external_runtime_status(bot)
            external_sim = (
                _runtime_simulation_flag(external_rs)
                if external_rs is not None
                and _runtime_status_is_fresh(external_rs)
                else None
            )
            if external_sim is not None:
                if bool(self.config.get(bot, {}).get("SIMULATION", True)) != external_sim:
                    self.config.setdefault(bot, {})["SIMULATION"] = external_sim
                    self._apply_sim_badge(bot, external_sim)
                continue
            disk_bots.append(bot)
        if not disk_bots:
            return
        try:
            # A transient lock, low-memory condition or half-written config must
            # not crash the UI loop or replace LIVE with a default SIM badge.
            disk_modes = read_simulation_flags(
                tuple(disk_bots), raise_on_corrupt=False
            )
        except Exception:
            return
        if disk_modes is None:
            return
        for bot in disk_bots:
            disk_sim = disk_modes[bot]
            if bool(self.config.get(bot, {}).get("SIMULATION", True)) != disk_sim:
                self.config.setdefault(bot, {})["SIMULATION"] = disk_sim
                self._apply_sim_badge(bot, disk_sim)

    def _refresh_capture_quality(self, cache, *, expected_run_id=None):
        """Project the already-polled FUTURES heartbeat; no extra I/O."""
        card = self.cards.get("FUTURES", {})
        label = card.get("capture_label")
        if label is None:
            return
        statuses = cache.get("runtime_status") if isinstance(cache, dict) else None
        runtime = statuses.get("FUTURES") if isinstance(statuses, dict) else None
        quality = capture_runtime_quality(runtime, now_monotonic=time.monotonic(),
            now_wall=time.time(), expected_run_id=expected_run_id)
        signature = (quality["summary"], quality["detail"], quality["severity"])
        if card.get("_capture_quality_signature") == signature:
            return
        color = {"error": COLORS["danger"], "warning": COLORS["warning"],
                 "success": COLORS["success"]}.get(quality["severity"], COLORS["text_muted"])
        caption = {"unknown": "Not assessed", "stale": "Stale report",
                   "invalid": "Invalid days", "gapped": "Usable with gaps",
                   "no_coverage": "Missing coverage", "complete": "Valid reports"}.get(
                       quality["state"], "Not assessed")
        if quality["state"] == "complete" and quality["severity"] == "warning":
            caption = "Partial coverage"
        label.configure(text=f"Captures · {caption}", text_color=color)
        if card.get("capture_tooltip") is not None:
            card["capture_tooltip"].update_text(quality["detail"])
        card["_capture_quality_signature"] = signature

    def _refresh(self):
        def configure_changed(button, **options):
            # CTk can redraw even when configure receives the existing colors.
            changed = {key: value for key, value in options.items()
                       if not hasattr(button, "cget") or button.cget(key) != value}
            if changed:
                button.configure(**changed)

        def set_changed(variable, value):
            if variable.get() != value:
                variable.set(value)

        now_ts = time.time()
        now_monotonic = time.monotonic()
        # Share a soft wall-clock budget across cards. Rotate the first card so
        # even a slow Tk insertion or an unusually costly line cannot starve
        # the same queues on consecutive ticks.
        clock = time.perf_counter
        log_deadline = clock() + 0.012
        first = self.__dict__.get("_log_refresh_start", 0)
        log_order = BOT_ORDER[first:] + BOT_ORDER[:first]
        self._log_refresh_start = (first + 1) % len(BOT_ORDER)
        for offset, bot in enumerate(log_order):
            started = clock()
            if offset and started >= log_deadline:
                break
            card_deadline = started + (log_deadline - started) / (len(log_order) - offset)
            card = self.cards[bot]
            q = self.log_queues[bot]
            display_filter = card.get("log_filter")
            details_var = card.get("details_var")
            detailed = bool(details_var.get()) if details_var else False
            messages = []
            count = 0
            try:
                backlog = q.qsize()
            except Exception:
                backlog = 0
            # Drain faster under pressure, but never blind-drop unique lines.
            # BoundedLogQueue protects important entries and reports any
            # mathematically unavoidable overflow explicitly.
            refresh_budget = 100 if backlog > 1000 else 25
            while count < refresh_budget and (not count or clock() < card_deadline):
                try:
                    if not count and backlog > 25 and isinstance(q, BoundedLogQueue):
                        line = q.get_nowait(prefer_error=True)
                    else:
                        line = q.get_nowait()
                except queue.Empty:
                    break

                sev = self._classify_severity(line)
                clean = re.sub(r'\x1b\[[0-9;]*m', '', line)
                mode = self._detect_ai_mode_from_log(clean)
                if mode is not None:
                    card["ai_mode"] = mode
                    card["ai_mode_ts"] = now_ts
                visible_lines = (
                    (clean,) if display_filter is None else display_filter.push(
                        clean, sev, detailed=detailed, now=now_monotonic
                    )
                )
                messages.extend(
                    (self._classify_severity(visible_line), visible_line)
                    for visible_line in visible_lines
                )
                count += 1

            if display_filter is not None:
                due_lines = (
                    display_filter.flush()
                    if detailed
                    else display_filter.poll_due(now=now_monotonic)
                )
                messages.extend(
                    (self._classify_severity(due_line), due_line) for due_line in due_lines
                )
                routine_var = card.get("routine_var")
                if routine_var is not None:
                    count = getattr(display_filter, "routine_hidden_count", 0)
                    label = f"Routine hidden: {count:,}"
                    if detailed:
                        label += " | Details on (new output)"
                    if routine_var.get() != label:
                        routine_var.set(label)

            if messages:
                emit = self._log_to_card
                default_emit = getattr(ObsidianApp, "_log_to_card", None)
                if default_emit is not None and getattr(emit, "__func__", None) is default_emit:
                    from launcher.ui.logging_panel import write_log_batch
                    write_log_batch(card["log_box"], card["auto_var"], messages)
                else:
                    for severity, message in messages:
                        emit(card, severity, message)

        # Log queues remain responsive at 500 ms, while the expensive full
        # CTk render and config/status reads run at most once per second.
        if not self._dashboard_refresh_gate.due(now_monotonic):
            return
        self._sync_sim_state()

        cache = self.poller.get_all()
        global_llm = cache.get("llm") or {"online": False}
        global_llm_online = bool(global_llm.get("online"))

        # Pro Bot
        from launcher.core.bot_controller import start_precheck_pending
        for bot in BOT_ORDER:
            card = self.cards[bot]
            running = self.bots[bot].is_running()
            checking_start = start_precheck_pending(self, bot)
            if bot == "FUTURES":
                self._refresh_capture_quality(cache,
                    expected_run_id=getattr(self.bots[bot], "run_id", None) if running else None)
            external_rs = None if running else self._external_runtime_status(bot)
            external_running = external_rs is not None
            card["_external_running"] = external_running
            _is_sim = bool(self.config.get(bot, {}).get("SIMULATION", True))
            runtime_mode_label = None
            if running:
                status_label = "Active"
                runtime_status_value = "starting"
                stale_age = None
                rs = {}
                try:
                    statuses = cache.get("runtime_status") or {}
                    rs = (
                        statuses.get(bot)
                        if isinstance(statuses, dict)
                        else {}
                    )
                    run_id = str(getattr(self.bots[bot], "run_id", "") or "")
                    if run_id and str(rs.get("run_id") or "") == run_id:
                        stale_age = _runtime_monotonic_age(rs)
                        runtime_status_value = str(
                            rs.get("status") or "starting"
                        ).strip().lower()
                        runtime_sim = _runtime_simulation_flag(rs)
                        if (runtime_sim is not None
                                and stale_age is not None
                                and -5.0 <= stale_age <= 45.0):
                            _is_sim = runtime_sim
                            runtime_mode_label = "SIM" if runtime_sim else "LIVE"
                        status_label = _runtime_card_status_label(
                            bot, rs, runtime_status_value, live_verified=runtime_mode_label == "LIVE",
                        )
                        if stale_age is not None and stale_age > 45.0:
                            status_label = f"Stale {int(stale_age)}s"
                    else:
                        status_label = "Starting"
                except Exception:
                    status_label = "Active"
                # Health-at-a-glance: green = running LIVE, cyan = running SIM.
                try:
                    set_changed(card["status"],
                        status_label + " - " + (runtime_mode_label or "MODE UNKNOWN"))
                    self._set_card_led_color(
                        card,
                        _runtime_snapshot_card_led_color(
                            rs,
                            run_id=getattr(self.bots[bot], "run_id", None),
                        ),
                    )
                except Exception:
                    pass
                configure_changed(card["start_btn"], state="disabled",
                                              fg_color=COLORS["border"],
                                              border_width=2,
                                              border_color="#4b4664",
                                              text_color=COLORS["text_muted"])
                configure_changed(card["stop_btn"], state="normal",
                                           fg_color="transparent",
                                           hover_color="#3a1820",
                                           text_color=COLORS["danger"],
                                           border_width=2,
                                           border_color=COLORS["danger"])
            elif external_running:
                try:
                    external_sim = (
                        _runtime_simulation_flag(external_rs)
                        if _runtime_status_is_fresh(external_rs)
                        else None
                    )
                    if external_sim is not None:
                        _is_sim = external_sim
                        runtime_mode_label = "SIM" if external_sim else "LIVE"
                    status_label = _runtime_card_status_label(
                        bot, external_rs, str(external_rs.get("status") or "running").strip().lower(),
                        live_verified=external_sim is False,
                    )
                    set_changed(card["status"],
                        f"External {status_label} - "
                        f"{runtime_mode_label or 'MODE UNKNOWN'}")
                    self._set_card_led_color(card, COLORS["warning"])
                except Exception:
                    set_changed(card["status"], "External Active")
                configure_changed(card["start_btn"], state="disabled",
                                              fg_color=COLORS["border"],
                                              border_width=2,
                                              border_color="#4b4664",
                                              text_color=COLORS["text_muted"])
                configure_changed(card["stop_btn"], state="normal" if checking_start else "disabled",
                                           fg_color="transparent",
                                           hover_color=COLORS["panel_hover"],
                                           text_color=COLORS["danger"] if checking_start else COLORS["text_muted"],
                                           border_width=2,
                                           border_color=COLORS["border"])
            else:
                card["status"].set("Checking startup" if checking_start else "Stopped")
                try:
                    self._set_card_led_color(card, COLORS["danger"])
                except Exception:
                    pass
                configure_changed(card["start_btn"], state="disabled" if checking_start else "normal",
                                              fg_color=COLORS["border"] if checking_start else COLORS["success"],
                                              hover_color="#1ea350",
                                              border_width=2,
                                              border_color="#a7f3d0",
                                              text_color=COLORS["bg"])
                configure_changed(card["stop_btn"], state="normal" if checking_start else "disabled",
                                           fg_color="transparent",
                                           hover_color=COLORS["panel_hover"],
                                           text_color=COLORS["danger"] if checking_start else COLORS["text_muted"],
                                           border_width=2,
                                           border_color=COLORS["border"])

            uses_llm = bool(BOT_META[bot].get("uses_llm", True)
                            and self.config.get(bot, {}).get("USE_LLM", False))
            # AI-Mode Badge updaten
            self._update_ai_badge(card, running or external_running,
                                  global_llm_online, now_ts,
                                  uses_llm=uses_llm)
            try:
                title = "REALIZED (SIM)" if _is_sim else "REALIZED (LIVE)"
                if bot == 'FUTREND':
                    mode_source = cache.get('futrend_mode_source')
                    mode_map = cache.get('mode_is_sim')
                    shown_mode = mode_map.get('FUTREND') if isinstance(mode_map, dict) else None
                    if mode_source == 'historical_config' and type(shown_mode) is bool:
                        title = 'REALIZED (SIM HIST)' if shown_mode else 'REALIZED (LIVE HIST)'
                    elif mode_source != 'owned_runtime' or type(shown_mode) is not bool:
                        title = 'REALIZED (MODUS OFFEN)'
                    else:
                        title = 'REALIZED (SIM)' if shown_mode else 'REALIZED (LIVE)'
                card["pnl_title_var"].set(title)
            except Exception:
                pass
            rebalance_btn = card.get("rebalance_btn")
            if rebalance_btn is not None:
                if running:
                    configure_changed(rebalance_btn,
                        state="normal",
                        fg_color="#6D28D9",
                        hover_color="#5b21b6",
                        text_color="#ffffff",
                        border_width=0,
                    )
                else:
                    configure_changed(rebalance_btn,
                        state="disabled",
                        fg_color="transparent",
                        hover_color=COLORS["panel_hover"],
                        text_color=COLORS["text_muted"],
                        border_width=1,
                        border_color=COLORS["border"],
                    )

            restart_reason = self._config_restart_required_reason(bot)
            if restart_reason:
                configure_changed(card["restart_hint"], text=f"! {restart_reason}")
            else:
                configure_changed(card["restart_hint"], text="")

            metrics_error = str(cache.get("metrics_error") or "").strip()
            if cache.get("metrics_error_scope") == "bot":
                metrics_error = str(
                    (cache.get("metrics_error_bots") or {}).get(bot) or ""
                ).strip()
            stats = cache.get("stats", {}).get(bot, {"pnl": None, "total": None, "wr": None,
                                                          "today_pnl": None, "today_cnt": None})
            if metrics_error:
                set_changed(card["pnl_var"],
                    "STATE ERR" if cache.get("metrics_error_scope") == "bot"
                    else "DB ERR"
                )
                configure_changed(card["pnl_lbl"], text_color=COLORS["warning"])
                set_changed(card["total_var"], "--")
                set_changed(card["today_var"], "--")
                if card.get("today_observed_var") is not None:
                    set_changed(card["today_observed_var"], "")
                set_changed(card["wr_var"], "")
                set_changed(card["open_var"],
                    str(_ui_nonnegative_int(cache.get("open", {}).get(bot)))
                    if cache.get("metrics_error_scope") == "bot" else "--"
                )
            else:
                pnl_text, pnl_color = _ui_pnl_presentation(stats.get("pnl"))
                set_changed(card["pnl_var"], pnl_text)
                configure_changed(card["pnl_lbl"], text_color=pnl_color)
                position_count = _ui_position_total([stats])
                set_changed(card["total_var"], "OFFEN" if position_count is None else str(position_count))
                today_text, _today_color = _ui_today_presentation(bot, stats, cache)
                set_changed(card["today_var"], today_text)
                if card.get("today_observed_var") is not None:
                    set_changed(card["today_observed_var"], _ui_observed_day_caption(bot, stats, cache))
                win_rate = _ui_finite_float(stats.get("wr"), default=None)
                if position_count is not None and position_count > 0 and win_rate is not None:
                    set_changed(card["wr_var"], f"{win_rate:.0f}%")
                else:
                    set_changed(card["wr_var"], "OFFEN" if position_count is None or win_rate is None else "")
                set_changed(card["open_var"], str(_ui_nonnegative_int(cache.get("open", {}).get(bot))))

            #  Sparkline (PnL-Trend) aktualisieren 
            try:
                spark_vals = [] if metrics_error else cache.get("sparkline", {}).get(bot, [])
                card["sparkline"].set_values(spark_vals)
            except Exception:
                pass

            #  Payoff-Kennzahl aktualisieren 
            # payoff = -Win / |-Loss|. Farbe: grn wenn der Erwartungswert
            # bei aktueller Win-Rate positiv ist, gelb (knapp), rot (negativ).
            # Ohne Verluststichprobe ist der Nenner unbekannt; reine Verluste
            # ergeben dagegen einen definierten Payoff von 0.
            try:
                payoff   = stats.get("payoff", 0.0)
                avg_win  = stats.get("avg_win", 0.0)
                avg_loss = stats.get("avg_loss", 0.0)
                if metrics_error:
                    set_changed(card["payoff_var"], "")
                    configure_changed(card["payoff_lbl"], text_color=COLORS["warning"])
                    set_changed(card["payoff_detail"],
                        "State unverified" if cache.get("metrics_error_scope") == "bot"
                        else "DB read failed"
                    )
                elif any(stats.get(key) is None for key in ("total", "wr", "payoff", "avg_win", "avg_loss")):
                    set_changed(card["payoff_var"], "OFFEN")
                    configure_changed(card["payoff_lbl"], text_color=COLORS["warning"])
                    set_changed(card["payoff_detail"], "Zuordnung offen")
                elif stats["total"] > 0 and avg_loss == 0:
                    set_changed(card["payoff_var"], "N/A")
                    configure_changed(card["payoff_lbl"], text_color=COLORS["text_dim"])
                    set_changed(card["payoff_detail"],
                        f"+{avg_win:.2f} (0 Loss)" if avg_win > 0
                        else "No loss sample")
                elif stats["total"] > 0:
                    wr_frac = stats["wr"] / 100.0
                    # Erwartungswert pro Trade in "R": wr*payoff - (1-wr)
                    ev = wr_frac * payoff - (1.0 - wr_frac)
                    if ev > 0.05:
                        pcol = COLORS["success"]
                    elif ev >= -0.05:
                        pcol = COLORS["warning"]
                    else:
                        pcol = COLORS["danger"]
                    set_changed(card["payoff_var"], f"{payoff:.2f}")
                    configure_changed(card["payoff_lbl"], text_color=pcol)
                    # Detail-Zeile: nur die Seiten zeigen, die Daten haben
                    if avg_win > 0 and avg_loss < 0:
                        set_changed(card["payoff_detail"], f"+{avg_win:.2f}/{avg_loss:.2f}")
                    elif avg_loss < 0:
                        set_changed(card["payoff_detail"], f"{avg_loss:.2f} (0 Wins)")
                    elif avg_win > 0:
                        set_changed(card["payoff_detail"], f"+{avg_win:.2f} (0 Loss)")
                    else:
                        set_changed(card["payoff_detail"], "")
                else:
                    set_changed(card["payoff_var"], "")
                    configure_changed(card["payoff_lbl"], text_color=COLORS["text_dim"])
                    set_changed(card["payoff_detail"], "")
            except Exception:
                pass

            # Unrealized PnL  live aus DataPoller-Cache
            unr_val = _ui_finite_float(cache.get("unrealized", {}).get(bot))
            open_count = _ui_nonnegative_int(cache.get("open", {}).get(bot))
            if metrics_error:
                set_changed(card["unr_var"], "--")
                configure_changed(card["unr_lbl"], text_color=COLORS["warning"])
            elif open_count == 0:
                set_changed(card["unr_var"], "")
                configure_changed(card["unr_lbl"], text_color=COLORS["text_muted"])
            else:
                sign = "+" if unr_val >= 0 else ""
                set_changed(card["unr_var"], f"{sign}{unr_val:.2f}")
                unr_color = (COLORS["success"] if unr_val > 0
                              else COLORS["danger"] if unr_val < 0
                              else COLORS["text_muted"])
                configure_changed(card["unr_lbl"], text_color=unr_color)
        m = cache.get("market")
        if m and m.get("regime") in {"BULL", "BEAR", "NEUTRAL"}:
            phase = m["regime"]
            phase_color = (COLORS["success"] if phase == "BULL" else
                            COLORS["danger"]  if phase == "BEAR" else
                            COLORS["warning"])
            self.sb_phase.set(phase)
            configure_changed(self.sb_phase._lbl, text_color=phase_color)
            btc_sign = "+" if m["btc_24h"] >= 0 else ""
            self.sb_btc.set(f"{btc_sign}{m['btc_24h']:.2f}%")
            btc_color = COLORS["success"] if m["btc_24h"] >= 0 else COLORS["danger"]
            configure_changed(self.sb_btc._lbl, text_color=btc_color)
        else:
            self.sb_phase.set("Unknown")
            configure_changed(self.sb_phase._lbl, text_color=COLORS["text_muted"])
            self.sb_btc.set("--")
            configure_changed(self.sb_btc._lbl, text_color=COLORS["text_muted"])
        fg = m.get("fg") if isinstance(m, dict) else None
        if type(fg) is int and 0 <= fg <= 100:
            fg_label = ("Extreme Fear" if fg <= 25 else
                         "Fear"          if m["fg"] <= 45 else
                         "Neutral"       if m["fg"] <= 55 else
                         "Greed"         if m["fg"] <= 75 else
                         "Extreme Greed")
            self.sb_fg.set(f"{fg}  {fg_label}")
            configure_changed(self.sb_fg._lbl, text_color=COLORS["text"])
        else:
            self.sb_fg.set("Unknown")
            configure_changed(self.sb_fg._lbl, text_color=COLORS["text_muted"])

        self._refresh_account_sidebar(cache)
        metrics_error = str(cache.get("metrics_error") or "").strip()

        # System Monitor
        sys_stats = cache.get("system") or {}
        if sys_stats.get("cpu") is not None:
            self.bar_cpu.update_value(sys_stats["cpu"])
        else:
            self.bar_cpu.value_var.set("N/A")
            self.bar_cpu.bar.set(0)
        if sys_stats.get("ram") is not None:
            ram_text = f"{sys_stats['ram_used_gb']:.1f}/{sys_stats['ram_total_gb']:.0f}GB"
            self.bar_ram.update_value(sys_stats["ram"], subtitle=ram_text)
        else:
            self.bar_ram.value_var.set("N/A")
            self.bar_ram.bar.set(0)
        if sys_stats.get("commit") is not None:
            commit_text = (
                f"{sys_stats['commit_used_gb']:.1f}/"
                f"{sys_stats['commit_limit_gb']:.0f}GB"
            )
            self.bar_commit.update_value(
                sys_stats["commit"], subtitle=commit_text
            )
        else:
            self.bar_commit.value_var.set("N/A")
            self.bar_commit.bar.set(0)
        if sys_stats.get("gpu") is not None:
            self.bar_gpu.update_value(sys_stats["gpu"])
        else:
            self.bar_gpu.value_var.set("N/A")
            self.bar_gpu.bar.set(0)
            self.bar_gpu.bar.configure(progress_color=COLORS["bar_bg"])
        if sys_stats.get("vram_pct") is not None:
            used_gb = sys_stats["vram_used_mb"] / 1024
            total_gb = sys_stats["vram_total_mb"] / 1024
            vram_text = f"{used_gb:.1f}/{total_gb:.0f}GB"
            self.bar_vram.update_value(sys_stats["vram_pct"], subtitle=vram_text)
        else:
            self.bar_vram.value_var.set("")
            self.bar_vram.bar.set(0)
            self.bar_vram.bar.configure(progress_color=COLORS["bar_bg"])
        if sys_stats.get("gpu_name"):
            name = sys_stats["gpu_name"]
            for prefix in ("NVIDIA GeForce ", "NVIDIA "):
                if name.startswith(prefix):
                    name = name[len(prefix):]
                    break
            configure_changed(self.gpu_name_lbl, text=f"  {name}")
        else:
            configure_changed(self.gpu_name_lbl, text="")

        # Connections
        if metrics_error and cache.get("metrics_error_scope") != "bot":
            self.sb_db.set("Read error")
            configure_changed(self.sb_db._lbl, text_color=COLORS["warning"])
        elif os.path.exists(DB_PATH):
            self.sb_db.set("Connected")
            configure_changed(self.sb_db._lbl, text_color=COLORS["success"])
        else:
            self.sb_db.set("Not found")
            configure_changed(self.sb_db._lbl, text_color=COLORS["danger"])

        ex = cache.get("exchange") or {"active": False, "label": ""}
        self.sb_exchange.set(ex["label"])
        configure_changed(self.sb_exchange._lbl,
            text_color=(COLORS["success"] if ex["active"] else
                        COLORS["warning"] if ex.get("unverified") else
                        COLORS["text_muted"])
        )
        configure_changed(self.sb_exchange_details, text=ex.get(
            "details", "Public data: unverified\nPrivate API: unverified\nTrading: unverified"
        ))

        llm_enabled = any(
            BOT_META.get(bot, {}).get("uses_llm", True)
            and self.config.get(bot, {}).get("USE_LLM", False)
            for bot in BOT_ORDER
        )
        llm = cache.get("llm") or {"online": False, "model": None, "loaded": False}
        if not llm_enabled:
            self.sb_llm.set("Disabled")
            configure_changed(self.sb_llm._lbl, text_color=COLORS["text_muted"])
            configure_changed(self.sb_llm_model, text="  USE_LLM=false")
        elif llm["online"]:
            if llm["loaded"]:
                self.sb_llm.set("Active")
                configure_changed(self.sb_llm._lbl, text_color=COLORS["success"])
            else:
                self.sb_llm.set("Ready")
                configure_changed(self.sb_llm._lbl, text_color=COLORS["balanced"])
            configure_changed(self.sb_llm_model, text=f"  {llm['model']}")
        else:
            self.sb_llm.set("Offline")
            configure_changed(self.sb_llm._lbl, text_color=COLORS["warning"])
            configure_changed(self.sb_llm_model, text="  Keyword fallback active")

        self.sb_clk.set(datetime.now().strftime("%H:%M:%S"))

        self._set_error_log_count(cache.get("error_count", 0))
        runtime_summary = cache.get("runtime_summary") or {}
        degraded = runtime_summary.get("degraded", 0)
        unverified = runtime_summary.get("unverified", len(BOT_ORDER))
        configure_changed(self.sb_errors_text,
            text=(f"Runtime: {degraded} degraded, {unverified} unverified.\n"
                  "Retained errors require review; history is not a recovery signal."),
            text_color=COLORS["warning"] if degraded or unverified else COLORS["text_subtle"],
        )

        # Statusbar mit Ready/Live Badge updaten
        self._update_statusbar_state(cache)

        #  Blocked Hours display: refresh from DB every ~30 s 
        # The risk_manager auto-updates bad_hours after learning from trades.
        # Polling at 500 ms  60 ticks = 30 s keeps the display in sync
        # without spamming the SQLite connection.
        self._bad_hours_refresh_ctr += 1
        if self._bad_hours_refresh_ctr >= 60:
            self._bad_hours_refresh_ctr = 0
            for bot, bhr in self.bad_hours_rows.items():
                try:
                    if bhr.winfo_exists():
                        bhr.refresh()
                except Exception:
                    pass

        # NOTE: rescheduling is handled by _refresh_tick() (the guarded driver),
        # so a crash anywhere above can never stop the refresh loop.

    @staticmethod
    def _set_card_led_color(card: dict, color: str) -> None:
        """Avoid expensive CTk redraws when the requested color is unchanged."""
        if card.get("_led_color") == color:
            return
        card["led"].configure(text_color=color)
        card["_led_color"] = color

    def _refresh_account_sidebar(self, cache):
        # Sidebar Account  Dynamisches Ein-/Ausblenden je nach Bot-Modus
        live_bal = cache.get("balance_live",  "")

        mode_cache = cache.get("mode_is_sim") or {}

        modes = {bot: mode_cache.get(bot, self.config.get(bot, {}).get("SIMULATION", True))
                 for bot in BOT_ORDER}
        any_live = any(mode is False for mode in modes.values())
        any_sim = any(mode is True for mode in modes.values())
        unknown_mode = any(type(mode) is not bool for mode in modes.values())
        free_metric = getattr(self, "sb_balance_free", None)

        # Live-Guthaben Sektion
        if any_live:
            self._safe_pack_before(self.sb_balance_live._wrap,
                                    self.sb_balance_sim._wrap.master,
                                    fill="x", pady=(0, 4))
            if "Error" in live_bal:
                self.sb_balance_live.set(live_bal)
                self.sb_balance_live._lbl.configure(text_color=COLORS["danger"])
            elif live_bal == "":
                self.sb_balance_live.set("Unavailable")
                self.sb_balance_live._lbl.configure(text_color=COLORS["text_muted"])
            else:
                self.sb_balance_live.set(live_bal)
                self.sb_balance_live._lbl.configure(text_color=COLORS["balanced"])
            if free_metric is not None:
                self._safe_pack_before(free_metric._wrap, self.sb_balance_sim._wrap.master,
                                       fill="x", pady=(0, 4))
                free_metric.set(cache.get("balance_live_free") or "Unavailable")

            # Aufschluesselung Spot/Futures anzeigen, wenn:
            #  Beide Wallets LIVE (Trennung sinnvoll), ODER
            #  Ein Wallet hat OFFENE POSITIONEN (equity > free  User
            #     sollte sehen, dass das Geld in Trades steckt, nicht
            #     "verschwunden" ist).
            spot_active    = cache.get("live_spot_active",    False)
            futures_active = cache.get("live_futures_active", False)
            spot_eq    = cache.get("spot_equity")    or {}
            futures_eq = cache.get("futures_equity") or {}
            spot_has_positions    = bool(spot_eq.get("open_count", 0))
            futures_has_positions = bool(futures_eq.get("open_count", 0))

            show_breakdown = (
                (spot_active and futures_active)
                or spot_has_positions
                or futures_has_positions
                or (not live_bal and bool(cache.get("balance_live_spot") or cache.get("balance_live_futures")))
            )

            if show_breakdown:
                # Nur Wallets zeigen, die WIRKLICH aktiv sind
                if spot_active:
                    self._safe_pack_before(self.sb_balance_spot._wrap,
                                            self.sb_balance_sim._wrap.master,
                                            fill="x", pady=0)
                    self.sb_balance_spot.set(cache.get("balance_live_spot") or "Unavailable")
                else:
                    self.sb_balance_spot._wrap.pack_forget()

                if futures_active:
                    self._safe_pack_before(self.sb_balance_futures._wrap,
                                            self.sb_balance_sim._wrap.master,
                                            fill="x", pady=(0, 4))
                    self.sb_balance_futures.set(cache.get("balance_live_futures") or "Unavailable")

                    # Live-Update des Tooltip-Textes mit der Positions-Aufschluesselung
                    tip = getattr(self, "_futures_wallet_tooltip", None)
                    if tip is not None and futures_eq:
                        try:
                            positions = futures_eq.get("positions") or []
                            free_v   = futures_eq.get("free")
                            in_pos_v = futures_eq.get("in_positions")
                            upnl_v   = futures_eq.get("unrealized")
                            equity_v = futures_eq.get("equity")

                            lines = [f"Futures wallet equity: {equity_v:.2f} USDT" if equity_v is not None
                                     else "Futures wallet equity unavailable", ""]
                            if positions:
                                lines.append(f"Open positions ({len(positions)}):")
                                # Fixed-width columns: symbol(8) side(5) margin(8) upnl(8)
                                for p in positions:
                                    sym = (p.get("symbol") or "?")[:8].ljust(8)
                                    side = (p.get("side") or "?")[:5].ljust(5)
                                    m = p.get("margin", 0.0)
                                    u = p.get("unrealized", 0.0)
                                    sign = "+" if u >= 0 else ""
                                    lines.append(
                                        f"  {sym} {side} {m:>6.2f}  {sign}{u:.2f}"
                                    )
                                lines.append("  " + "" * 30)
                                lines.append(f"  Free margin:   {free_v:>6.2f}")
                                lines.append(f"  in positions: {in_pos_v:>6.2f}")
                                sign_u = "+" if upnl_v >= 0 else ""
                                lines.append(f"  unrealized:  {sign_u}{upnl_v:>5.2f}")
                            elif equity_v is not None:
                                lines.append("No open positions.")
                                lines.append("")
                                lines.append(f"  Free margin:   {free_v:.2f} USDT")
                            elif free_v is not None:
                                lines.append(f"Available USDT: {free_v:.2f}")

                            tip.update_text("\n".join(lines))
                        except Exception:
                            # Bei jedem Fehler: statischer Default-Text bleibt aktiv
                            pass
                else:
                    self.sb_balance_futures._wrap.pack_forget()
            else:
                self.sb_balance_spot._wrap.pack_forget()
                self.sb_balance_futures._wrap.pack_forget()
        else:
            self.sb_balance_live._wrap.pack_forget()
            if free_metric is not None:
                free_metric._wrap.pack_forget()
            self.sb_balance_spot._wrap.pack_forget()
            self.sb_balance_futures._wrap.pack_forget()

        metrics_error = str(cache.get("metrics_error") or "").strip()

        # Virtual Capital Sektion (nur sichtbar wenn mind. 1 Bot auf SIM steht)
        # Local price failures do not invalidate realized DB aggregates/counts.
        if cache.get("metrics_error_scope") == "bot":
            metrics_error = ""
        if any_sim:
            self.sb_balance_sim._wrap.master.pack(fill="x", pady=0)
            # Offset abziehen damit die Anzeige nach Reset bei 1000 USDT startet.
            # Only SIM bots count toward the paper Virtual Capital  a LIVE
            # bot's realized PnL must not leak into it (separate worlds).
            if metrics_error:
                self.sb_balance_sim.set("DB ERR")
            elif unknown_mode:
                self.sb_balance_sim.set("OFFEN")
            else:
                all_stats = cache.get("stats", {})
                raw_pnl = _ui_pnl_total(
                    [all_stats.get(bot, {}) for bot in BOT_ORDER if modes[bot] is True], "pnl")
                offset = _ui_finite_float(self._vc_offset, default=None)
                vc_value = None if raw_pnl is None or offset is None else 1000.0 + raw_pnl - offset
                if vc_value is None or not math.isfinite(vc_value):
                    self.sb_balance_sim.set("Unavailable")
                else:
                    self.sb_balance_sim.set(f"{vc_value:.2f} USDT")
        else:
            self.sb_balance_sim._wrap.master.pack_forget()

        # Sidebar performance follows the active money scope: LIVE when at
        # least one live bot exists, otherwise SIM. This avoids mixing paper
        # and real PnL in one headline number.
        all_stats = cache.get("stats", {})
        scoped_bots = [bot for bot in BOT_ORDER if modes[bot] is (not any_live)]
        scoped_stats = [all_stats.get(bot, {}) for bot in scoped_bots]
        total = None if unknown_mode else _ui_pnl_total(scoped_stats, "pnl")
        total_today = None if unknown_mode else _ui_pnl_total(scoped_stats, "today_pnl")
        total_count = None if unknown_mode else _ui_position_total(scoped_stats)
        avg_wr = None if unknown_mode else _ui_weighted_win_rate(scoped_stats)

        try:
            self.sb_total._header_lbl.configure(
                text="PnL (mode unknown)" if unknown_mode else "LIVE PnL" if any_live else "SIM PnL")
        except Exception:
            pass
        if metrics_error:
            self.sb_total.set("DB ERR")
            self.sb_total._lbl.configure(text_color=COLORS["warning"])
            self.sb_today.set("--")
            self.sb_today._lbl.configure(text_color=COLORS["warning"])
            self.sb_trades.set("--")
            self.sb_winrate.set("")
        else:
            total_text, total_color = _ui_pnl_presentation(total, " USDT", unavailable="Unavailable")
            self.sb_total.set(total_text)
            self.sb_total._lbl.configure(text_color=total_color)

            today_text, today_color = _ui_pnl_presentation(total_today, " USDT", unavailable="Unavailable")
            self.sb_today.set(today_text)
            self.sb_today._lbl.configure(text_color=today_color)

            self.sb_trades.set("Unavailable" if total_count is None else str(total_count))
            if total_count is not None and total_count > 0 and avg_wr is not None:
                self.sb_winrate.set(f"{avg_wr:.0f}%")
                wr_color = COLORS["success"] if avg_wr >= 50 else COLORS["warning"] if avg_wr >= 40 else COLORS["danger"]
                self.sb_winrate._lbl.configure(text_color=wr_color)
            else:
                self.sb_winrate.set("Unavailable" if total_count is None or avg_wr is None else "")

        # Sidebar: total unrealized PnL across all bots.
        unr_cache = cache.get("unrealized", {})
        open_cache = cache.get("open", {})
        total_open = sum(
            _ui_nonnegative_int(open_cache.get(b))
            for b in scoped_bots
        )
        unrealized_unknown = unknown_mode or bool(metrics_error) or any(
            (cache.get("metrics_error_bots") or {}).get(b)
            for b in scoped_bots
        )
        if unrealized_unknown:
            self.sb_unr_total.set("--")
            self.sb_unr_total._lbl.configure(text_color=COLORS["warning"])
        elif total_open > 0:
            total_unr = sum(
                _ui_finite_float(unr_cache.get(b))
                for b in scoped_bots
            )
            sign_u = "+" if total_unr >= 0 else ""
            self.sb_unr_total.set(f"{sign_u}{total_unr:.2f} USDT")
            unr_color = (COLORS["success"] if total_unr > 0
                          else COLORS["danger"] if total_unr < 0
                          else COLORS["text_muted"])
            self.sb_unr_total._lbl.configure(text_color=unr_color)
        else:
            self.sb_unr_total.set("")
            self.sb_unr_total._lbl.configure(text_color=COLORS["text_muted"])
        # Per-bot open counts (same 'open' cache the poller fills for ALL bots,
        # scoped per bot). Futures-type bots show in their accent colour.
        for _pos_var, _key, _hl in (
                (self.sb_trend_pos,   "TREND",   COLORS["balanced"]),
                (self.sb_spot_pos,    "SPOT",    COLORS["balanced"]),
                (self.sb_cross_pos,   "CROSS",   COLORS["cross"]),
                (self.sb_futrend_pos, "FUTREND", COLORS["futrend"])):
            _n = _ui_nonnegative_int(open_cache.get(_key))
            _pos_var.set("--" if metrics_error else str(_n))
            try:
                _pos_var._lbl.configure(
                    text_color=COLORS["warning"] if metrics_error
                    else _hl if _n > 0 else COLORS["text"])
            except Exception:
                pass
        fut_open = _ui_nonnegative_int(open_cache.get("FUTURES"))
        self.sb_fut_pos.set("--" if metrics_error else str(fut_open))
        if metrics_error:
            self.sb_fut_pos._lbl.configure(text_color=COLORS["warning"])
        elif fut_open > 0:
            self.sb_fut_pos._lbl.configure(text_color=COLORS["futures"])
        else:
            self.sb_fut_pos._lbl.configure(text_color=COLORS["text"])

        for _bot, _count in (
                ("FUTURES", fut_open),
                ("CROSS", _ui_nonnegative_int(open_cache.get("CROSS"))),
                ("FUTREND", _ui_nonnegative_int(open_cache.get("FUTREND")))):
            _btn = self.emergency_btns.get(_bot)
            if _btn is None:
                continue
            if _count > 0:
                _btn.configure(
                    fg_color="#5d1010", hover_color="#7d1818",
                    text_color="#ffffff"
                )
            else:
                _btn.configure(
                    fg_color=COLORS["danger"], hover_color="#b91c1c",
                    text_color="#ffffff"
                )

    def _pulse(self):
        self._pulse_step = (self._pulse_step + 1) % 20
        phase = abs(10 - self._pulse_step) / 10.0

        # Health owns this LED.  AI mode has its own badge and cannot override
        # failed/stale health or turn an unverified runtime into a green light.
        cache = self.poller.get_all()
        statuses = cache.get("runtime_status") if isinstance(cache, dict) else None
        if not isinstance(statuses, dict):
            statuses = {}

        for bot in BOT_ORDER:
            card = self.cards[bot]
            if self.bots[bot].is_running():
                base_color = _runtime_snapshot_card_led_color(
                    statuses.get(bot),
                    run_id=getattr(self.bots[bot], "run_id", None),
                )
                # Pulse only explicitly healthy mode colors; warnings stay static.
                color = (
                    self._darker(base_color, 0.4)
                    if base_color in {COLORS["success"], COLORS["info"]} and phase <= 0.3
                    else base_color
                )
                self._set_card_led_color(card, color)
            else:
                # Reuse refresh's verified external-owner fact without doing any
                # process or disk lookup at the animation cadence.
                self._set_card_led_color(
                    card,
                    COLORS["warning"] if card.get("_external_running") is True else COLORS["danger"],
                )

        self.after(150, self._pulse)

    def _darker(self, hex_color, factor=0.65):
        h = hex_color.lstrip("#")
        r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
        r, g, b = int(r*factor), int(g*factor), int(b*factor)
        return f"#{r:02x}{g:02x}{b:02x}"

    #  CLOSE 

    def _on_close(self):
        """Handle the user clicking the X button on the main window.

        Workflow:
          1. If any bot has open positions  show comprehensive shutdown dialog
             with three options: Close All & Quit / Stop without closing / Cancel
          2. If bots running but no positions  ask Stop & Quit or Background
          3. If nothing running  close immediately
        """
        from launcher.core.bot_controller import parameter_write_pending, start_precheck_pending
        if any(start_precheck_pending(self, name) for name in self.bots):
            from tkinter import messagebox
            messagebox.showwarning("Obsidian Shutdown", "Eine Startprüfung läuft noch.")
            return
        if parameter_write_pending(self):
            from tkinter import messagebox
            messagebox.showwarning("Obsidian Shutdown", "Parameter werden noch gespeichert.")
            return
        editor = getattr(self, "_parameter_editor", None)
        if editor is not None:
            name, window = editor
            if not self._close_parameter_editor(window, name, after_close=self._on_close):
                return
        running = [name for name, bot in self.bots.items() if bot.is_running()]
        from launcher.core.bot_controller import read_close_stop_preview
        from launcher.config.settings import BOT_ORDER as _ORDER

        previews = {}
        open_summary = {}
        state_read_errors = []
        for _bot in _ORDER:
            try:
                preview = read_close_stop_preview(self, _bot)
                previews[_bot] = preview
                count = len(preview.sim_positions) + len(preview.live_positions)
                if count:
                    open_summary[_bot] = {"count": count}
            except Exception as exc:
                state_read_errors.append(f"{_bot}: {exc}")

        if state_read_errors:
            from launcher.ui.dialogs.shutdown import show_state_read_error_dialog
            show_state_read_error_dialog(
                self, "Quit Application", "\n".join(state_read_errors))
            return

        # Ask for the operator's intent before attempting any system-wide
        # ownership check. The preserve action only uses owned process handles;
        # the close-positions worker performs its own strict fresh scan.
        if open_summary:
            self._show_quit_with_positions_dialog(open_summary, previews=previews)
            return
        if running:
            self._show_quit_no_positions_dialog(previews=previews)
            return

        idle_close_only = False
        try:
            external = self._externally_active_bots()
        except Exception as exc:
            idle_close_only = (
                isinstance(exc, _IncompleteBotProcessScan) and exc.can_close_idle_launcher
                and not getattr(self, "_restart_in_progress", ())
            )
            if not idle_close_only:
                from tkinter import messagebox
                messagebox.showerror(
                    "Obsidian Shutdown",
                    "Der Launcher bleibt geoeffnet, weil der Bot-Prozessscan "
                    f"keine vollstaendige Windows-Prozessliste bestaetigen konnte.\n\n{exc}",
                )
                return
            external = {}
        if external:
            from tkinter import messagebox
            names = ", ".join(external.keys())
            messagebox.showwarning(
                "External bots running",
                "Der Launcher sieht laufende Bot-Prozesse, die nicht von "
                f"diesem Fenster gestartet wurden: {names}.\n\n"
                "Bitte diese Session zuerst sauber stoppen. Der Launcher "
                "schliesst jetzt nicht, damit kein Live-Prozess unbeaufsichtigt "
                "weiterlaeuft."
            )
            return

        if idle_close_only:
            if getattr(self, "_restart_in_progress", ()) or any(
                not bot.idle_for_launcher_close() or start_precheck_pending(self, name)
                for name, bot in self.bots.items()
            ):
                from tkinter import messagebox
                messagebox.showerror(
                    "Obsidian Shutdown",
                    "Der Bot-Prozessscan ist unvollstaendig und der Launcher "
                    "konnte keinen leeren, gestoppten Botbestand bestaetigen.",
                )
                return
            from core.database import get_open_positions_db
            try:
                has_claims = any(get_open_positions_db(claim_name)
                                 for name in _ORDER for claim_name in (name, f"{name} (SIM)"))
            except Exception:
                has_claims = True
            if has_claims:
                from tkinter import messagebox
                messagebox.showerror(
                    "Obsidian Shutdown",
                    "Der Bot-Prozessscan ist unvollstaendig und der Launcher "
                    "konnte keine leere Positionszuordnung bestaetigen.",
                )
                return
            # Closing the idle UI uses only launcher-owned cleanup. Do not
            # interpret the incomplete scan as authority to act on any bot.

        self._shutdown_clean()

    def _stop_registered_tools_for_shutdown(self) -> bool:
        """Fail closed unless every owned research tree and tool is stopped."""
        manager = getattr(self, "_research_manager", None)
        if manager is not None:
            try:
                if manager.shutdown_complete() is not True:
                    raise RuntimeError("research process tree cleanup is still pending")
            except Exception as exc:
                try:
                    from tkinter import messagebox
                    messagebox.showerror(
                        "Obsidian Shutdown",
                        "SIM-Research wird beendet. Der Launcher bleibt ge\u00f6ffnet ("
                        + type(exc).__name__
                        + "). Danach Update oder Schliessen erneut auswaehlen.")
                except Exception:
                    pass
                return False
        try:
            observed_worker = getattr(self, "_observed_sim_worker", None)
            if observed_worker is not None and observed_worker.stop() is not True:
                raise RuntimeError("the SIM training worker still needs a confirmed stop")
            registry = getattr(self, "tool_processes", None)
            if registry is not None and registry.stop_all() is not True:
                raise RuntimeError("at least one launcher tool is still running")
        except Exception as exc:
            try:
                from tkinter import messagebox
                messagebox.showerror(
                    "Obsidian Shutdown",
                    "Der Launcher bleibt geoeffnet, weil ein Tool-Prozess "
                    f"nicht sicher beendet werden konnte:\n{exc}",
                )
            except Exception:
                pass
            return False
        return True

    def _stop_or_retain_failed_update_process(self, proc=None) -> bool:
        """Stop one failed updater or retain its exact handle for retry."""
        if proc is None:
            proc = getattr(self, "_failed_update_process", None)
        if proc is None:
            return True
        self._failed_update_process = proc
        registry = getattr(self, "tool_processes", None)
        registry_stop = getattr(registry, "stop", None)
        attempted_registry_stop = False
        stopped = False
        if callable(registry_stop):
            attempted_registry_stop = True
            try:
                stopped = registry_stop(proc) is True
            except Exception:
                attempted_registry_stop = False
        if not attempted_registry_stop:
            try:
                stopped = stop_tool_processes([proc]) is True
            except Exception:
                stopped = False
        if stopped:
            if getattr(self, "_failed_update_process", None) is proc:
                self._failed_update_process = None
            return True
        return False

    def _shutdown_clean(self, *, tools_stopped: bool = False):
        """Clean shutdown after every owned process tree is proven stopped."""
        from launcher.core.bot_controller import parameter_write_pending

        def leave_open(reason: str) -> bool:
            # A failed quit is terminal for this confirmation. Never replay it
            # after the operator or a bot has changed the approved scope.
            try:
                self.status_text.set(reason)
            except Exception:
                pass
            if not tools_stopped and isinstance(self, tk.Misc):
                from tkinter import messagebox
                try:
                    messagebox.showwarning("Launcher bleibt geöffnet", reason, parent=self)
                except tk.TclError:
                    pass
            return False

        if parameter_write_pending(self):
            return leave_open("Parameter werden noch gespeichert. Danach erneut schließen.")
        ObsidianApp._cancel_dashboard_open(self)
        if getattr(self, "_poller_shutdown_waiting", False):
            return False
        from research_serving import current_binding
        if current_binding() is not None and any(
                getattr(bot, '_research_serving_run', None) is not None
                for bot in self.bots.values()):
            return leave_open("Research-Bot zuerst sauber stoppen. Danach erneut schließen.")
        manager = getattr(self, "_research_manager", None)
        if manager is not None:
            try:
                research_stopped = manager.shutdown_complete() is True
            except Exception:
                research_stopped = False
            if not research_stopped:
                # This close attempt has ended. A later explicit close repeats
                # the original bot/position decision; never schedule a stale
                # close after the dialog's stop barriers have been released.
                return leave_open("SIM-Research wird beendet. Danach erneut schließen.")
        switch_lock = getattr(self, "_ollama_switch_lock", None)
        switch_prepared = False
        if switch_lock is not None:
            with switch_lock:
                if getattr(self, "_ollama_switch_terminal", False):
                    return False
                self._ollama_switch_terminal = True
                switch_prepared = True
                switch_state = getattr(self, "_ollama_switch_state", None)
                switch_unresolved = False
                if switch_state is not None:
                    done = switch_state.get("done")
                    switch_unresolved = not (
                        isinstance(done, threading.Event) and done.is_set()
                    )
                    worker = switch_state.get("thread")
                    if not switch_unresolved and worker is not None:
                        try:
                            switch_unresolved = bool(worker.is_alive())
                        except BaseException:
                            switch_unresolved = True
                if switch_unresolved:
                    self._ollama_switch_terminal = False
                    switch_prepared = False
            # The modal dialog runs a nested Tk event loop. Release the lock
            # before entering it so the model switch can actually finish.
            if switch_unresolved:
                return leave_open("Der Modellwechsel läuft noch. Danach erneut schließen.")

        worker_registry = getattr(self, "critical_workers", None)
        prepare_workers = getattr(worker_registry, "prepare_shutdown", None)
        worker_registry_prepared = False
        if callable(prepare_workers):
            active = tuple(prepare_workers())
            worker_registry_prepared = not active
        else:
            active_names = getattr(worker_registry, "active_names", None)
            active = tuple(active_names()) if callable(active_names) else ()

        def resume_critical_workers() -> None:
            nonlocal switch_prepared
            if switch_prepared and switch_lock is not None:
                try:
                    with switch_lock:
                        self._ollama_switch_terminal = False
                    switch_prepared = False
                except Exception:
                    pass
            if not worker_registry_prepared:
                return
            resume_workers = getattr(
                worker_registry, "resume_after_aborted_shutdown", None
            )
            if callable(resume_workers):
                try:
                    resume_workers()
                except Exception:
                    pass

        if active:
            try:
                from tkinter import messagebox
                messagebox.showerror(
                    "Obsidian Shutdown",
                    "Der Launcher bleibt geoeffnet, weil eine kritische "
                    "Operation noch laeuft: " + ", ".join(active[:4]),
                )
            except Exception:
                pass
            resume_critical_workers()
            return False
        if (
            not tools_stopped
            and not ObsidianApp._stop_registered_tools_for_shutdown(self)
        ):
            resume_critical_workers()
            return False
        if not ObsidianApp._stop_or_retain_failed_update_process(self):
            resume_critical_workers()
            return leave_open("Der Updater konnte nicht sicher beendet werden. Bitte erneut schließen.")
        dashboard = getattr(self, "streamlit", None)
        if dashboard is not None:
            try:
                dashboard_stopped = ObsidianApp._stop_owned_dashboard_process(
                    dashboard,
                    getattr(self, "_dashboard_processes", None),
                )
            except Exception:
                dashboard_stopped = False
            if not dashboard_stopped:
                if not tools_stopped:
                    # A normal close that aborts here leaves the launcher and
                    # its poller operational. Reopen the now-empty tool
                    # registry so the still-running UI is not permanently
                    # degraded. The updater path owns its later resume and
                    # must stay sealed until that spawned updater is stopped.
                    registry = getattr(self, "tool_processes", None)
                    resume = getattr(
                        registry, "resume_after_aborted_shutdown", None
                    )
                    if callable(resume):
                        try:
                            resume()
                        except Exception:
                            pass
                try:
                    from tkinter import messagebox
                    messagebox.showerror(
                        "Obsidian Shutdown",
                        "Der Launcher bleibt geoeffnet, weil das Dashboard "
                        "nicht sicher beendet werden konnte.",
                    )
                except Exception:
                    pass
                resume_critical_workers()
                return False
            if self.streamlit is dashboard:
                self.streamlit = None
        try:
            if isinstance(self, tk.Misc) and not tools_stopped:
                from launcher.ui.dialogs.shutdown import wait_for_data_poller_shutdown
                poller_stopped = wait_for_data_poller_shutdown(self)
            else:
                poller_stopped = self.poller.stop()
        except Exception:
            poller_stopped = False
        if poller_stopped is False:
            if not tools_stopped:
                registry = getattr(self, "tool_processes", None)
                resume = getattr(
                    registry, "resume_after_aborted_shutdown", None
                )
                if callable(resume):
                    try:
                        resume()
                    except Exception:
                        pass
            poller_resumed = False
            resume_poller = getattr(
                self.poller, "resume_after_aborted_stop", None
            )
            if callable(resume_poller):
                try:
                    poller_resumed = bool(resume_poller())
                except Exception:
                    pass
            try:
                from tkinter import messagebox
                recovery_note = (
                    ""
                    if poller_resumed
                    else "\nDie Datenanzeige konnte nicht wieder aktiviert werden."
                )
                messagebox.showerror(
                    "Obsidian Shutdown",
                    "Der Launcher bleibt geoeffnet, weil der Datenpoller "
                    "noch einen laufenden Request besitzt."
                    + recovery_note,
                )
            except Exception:
                pass
            resume_critical_workers()
            return False
        self._ui_dispatch_closed = True
        self._clean_shutdown_completed = True
        try:
            self.destroy()
        except Exception as exc:
            # Tk teardown can fail transiently while Windows is processing a
            # nested modal callback. The root may still be usable; reopen the
            # dispatcher and every successfully stopped read-side lifecycle
            # instead of leaving a live but permanently stale/deaf UI.
            self._ui_dispatch_closed = False
            self._clean_shutdown_completed = False
            ObsidianApp._arm_ui_dispatch_pump(self)
            resume_poller = getattr(
                self.poller, "resume_after_aborted_stop", None
            )
            if callable(resume_poller):
                try:
                    resume_poller()
                except Exception:
                    pass
            if not tools_stopped:
                registry = getattr(self, "tool_processes", None)
                resume_registry = getattr(
                    registry, "resume_after_aborted_shutdown", None
                )
                if callable(resume_registry):
                    try:
                        resume_registry()
                    except Exception:
                        pass
            stderr = sys.stderr
            if stderr is not None:
                try:
                    stderr.write(
                        "[Launcher] window teardown failed; UI remains open: "
                        f"{type(exc).__name__}\n"
                    )
                except Exception:
                    pass
            resume_critical_workers()
            return leave_open("Das Fenster konnte nicht geschlossen werden. Bitte erneut schließen.")
        return True

    def _show_quit_no_positions_dialog(self, *, previews):
        from launcher.ui.dialogs.shutdown import show_quit_no_positions_dialog
        show_quit_no_positions_dialog(self, previews=previews)

    def _show_quit_with_positions_dialog(self, open_summary, *, previews):
        from launcher.ui.dialogs.shutdown import show_quit_with_positions_dialog
        show_quit_with_positions_dialog(self, open_summary, previews=previews)
