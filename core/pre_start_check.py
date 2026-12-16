"""Pre-start safety checks shared by launcher and CLI tools."""
from __future__ import annotations

import importlib.util
import hashlib
import json
import math
import sqlite3
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Iterable

from sqlite_safety import harden_sqlite_connection
from bot_utils.config import (
    _INT_FIELDS,
    _finite_integral_or_none,
    parse_explicit_bool,
)
from bot_utils.sim_flag import _find_bot_section, _find_simulation_value
from bot_utils.sim_flag import _to_bool as _parse_runtime_simulation
from core.paths import BOT_CONFIG, DB_PATH, PROJECT_ROOT
from research_runtime import research_runtime_paths
_RESEARCH_PATHS = research_runtime_paths(PROJECT_ROOT)
_RUNTIME_ROOT = _RESEARCH_PATHS.runtime_root if _RESEARCH_PATHS is not None else PROJECT_ROOT
from core.runtime_status import (
    get_build_info,
    read_runtime_status_with_path,
    write_runtime_status,
)
from tools.release_requirements import REQUIRED_MANIFEST_FILES


_MANIFEST_MAX_BYTES = 4 * 1024 * 1024
_MANIFEST_MAX_FILES = 4096
_MANIFEST_MAX_FILE_BYTES = 64 * 1024 * 1024
_MANIFEST_MAX_TOTAL_BYTES = 512 * 1024 * 1024


def _reject_json_constant(value: str):
    raise ValueError(f"non-standard JSON constant rejected: {value}")


def _config_object_without_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate config JSON key {key}")
        result[key] = value
    return result


def _state_object_without_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate state JSON key {key}")
        result[key] = value
    return result


POSITION_LIMIT_BY_BOT = {
    "SPOT": 500.0,
    "FUTURES": 500.0,
    "CROSS": 500.0,
    "TREND": 2500.0,
    "FUTREND": 2500.0,
}
LEVERAGE_LIMIT_BY_BOT = {
    "FUTURES": (1.0, 10.0),
    "FUTREND": (1.0, 6.0),
    "CROSS": (1.0, 3.0),
}
MAX_DAILY_LOSS_LIMIT = 1_000.0
MAX_DAILY_LOSS_MIN_ABS = 0.01
_PRE_START_CONFIG_JSON_MAX_BYTES = 2 * 1024 * 1024
_PRE_START_STATE_JSON_MAX_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True)
class CheckIssue:
    severity: str
    code: str
    message: str


def _issue(severity: str, code: str, message: str) -> CheckIssue:
    return CheckIssue(severity=severity, code=code, message=message)


def _read_json_bounded(
    path,
    max_bytes: int,
    label: str,
    *,
    reject_constants: bool = False,
    reject_duplicates: bool = False,
    duplicate_hook=None,
):
    with open(path, "rb") as stream:
        raw = stream.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError(f"{label} JSON exceeds size limit")
    kwargs = {"parse_constant": _reject_json_constant} if reject_constants else {}
    if reject_duplicates:
        kwargs["object_pairs_hook"] = (
            duplicate_hook or _config_object_without_duplicate_keys
        )
    return json.loads(raw.decode("utf-8-sig"), **kwargs)


def _read_config() -> tuple[dict, list[CheckIssue]]:
    try:
        cfg = _read_json_bounded(
            BOT_CONFIG,
            _PRE_START_CONFIG_JSON_MAX_BYTES,
            "bot_config",
            reject_constants=True,
            reject_duplicates=True,
        )
        if not isinstance(cfg, dict):
            return {}, [_issue("error", "config_type",
                               "bot_config.json root is not an object")]
        return cfg, []
    except Exception as e:
        return {}, [_issue("error", "config_read",
                           f"bot_config.json unreadable: {e}")]


def _to_bool(value) -> bool | None:
    return parse_explicit_bool(value)


def _finite_float(value) -> float:
    if isinstance(value, bool):
        raise ValueError("boolean is not numeric")
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError("not finite")
    return parsed


def _causal_entry_id_or_none(value) -> str | None:
    if not isinstance(value, str):
        return None
    entry_id = value.strip()
    if (
        not entry_id
        or len(entry_id) > 64
        or any(ord(char) < 32 or ord(char) == 127 for char in entry_id)
    ):
        return None
    return entry_id


def _pid_cmdline(pid: int) -> str:
    try:
        from core.process_identity import pid_cmdline

        return pid_cmdline(pid)
    except Exception:
        return ""


def _pid_alive(pid: int) -> bool:
    try:
        from core.process_identity import pid_alive

        return pid_alive(pid)
    except Exception:
        # Pre-start uncertainty must block rather than authorize a second
        # process.  The shared helper itself is exception-contained.
        return pid > 0


def _state_path(log_dir: str, simulation: bool) -> Path:
    from bot_utils.sim_flag import sim_state_path
    return _RUNTIME_ROOT / sim_state_path(f"{log_dir}/trades.json", simulation)


def _state_path_for_mode(log_dir: str, simulation: bool) -> Path:
    return _state_path(log_dir, simulation)


def _load_state(path: Path) -> tuple[dict, str | None]:
    if not path.exists():
        return {}, None
    try:
        data = _read_json_bounded(
            path,
            _PRE_START_STATE_JSON_MAX_BYTES,
            "state file",
            reject_duplicates=True,
            duplicate_hook=_state_object_without_duplicate_keys,
        )
        if data is None:
            return {}, None
        if not isinstance(data, dict):
            return {}, "state file root is not an object"
        return data, None
    except Exception as e:
        return {}, str(e)


def _validate_state(bot_name: str, raw: dict, is_futures: bool) -> list[CheckIssue]:
    if not raw:
        return []
    try:
        from bot_utils.state_persist import (
            validate_futures_state,
            validate_spot_state,
        )
        validator = validate_futures_state if is_futures else validate_spot_state
        _clean, rejected = validator(raw)
    except Exception as e:
        return [_issue("error", "state_validate",
                       f"{bot_name}: state validation crashed: {e}")]
    if rejected:
        return [_issue("error", "state_invalid",
                       f"{bot_name}: invalid state rows: {', '.join(rejected[:10])}")]
    return []


def _db_rows(table: str, where: str = "", params: Iterable = ()) -> tuple[list[dict], str | None]:
    con = None
    try:
        database_uri = f"{Path(DB_PATH).resolve().as_uri()}?mode=ro"
        con = harden_sqlite_connection(sqlite3.connect(database_uri, uri=True))
        con.row_factory = sqlite3.Row
        sql = f"SELECT * FROM {table}"
        if where:
            sql += f" WHERE {where}"
        rows = [dict(r) for r in con.execute(sql, tuple(params)).fetchall()]
        return rows, None
    except Exception as e:
        return [], str(e)
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass


def _check_database_integrity() -> list[CheckIssue]:
    connection = None
    try:
        database_uri = f"{Path(DB_PATH).resolve().as_uri()}?mode=ro"
        connection = harden_sqlite_connection(sqlite3.connect(database_uri, uri=True))
        quick = connection.execute("PRAGMA quick_check(1)").fetchone()
        if quick is None or str(quick[0]).lower() != "ok":
            detail = "no result" if quick is None else str(quick[0])
            return [_issue(
                "error",
                "db_quick_check",
                f"database quick_check failed: {detail}",
            )]
        foreign_key = connection.execute("PRAGMA foreign_key_check").fetchone()
        if foreign_key is not None:
            return [_issue(
                "error",
                "db_foreign_key_integrity",
                "database contains a foreign-key violation",
            )]
        return []
    except Exception as exc:
        return [_issue(
            "error",
            "db_integrity_read",
            f"database integrity checks failed: {exc}",
        )]
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass


def _check_manifest() -> list[CheckIssue]:
    from research_serving import current_binding, verify_source_admission
    if current_binding() is not None:
        try:
            verify_source_admission()
        except Exception:
            return [_issue("error", "research_source_integrity",
                "Research source closure unavailable or changed; no release authority")]
        return []
    issues: list[CheckIssue] = []
    manifest = PROJECT_ROOT / "DEPLOY_MANIFEST.json"
    if not manifest.exists():
        return [_issue("error", "manifest_missing",
                       "DEPLOY_MANIFEST.json missing; build cannot be identified")]
    build = get_build_info()
    if build.get("build_id") in ("", "unknown", None):
        issues.append(_issue("error", "manifest_unreadable",
                             "DEPLOY_MANIFEST.json exists but build_id is unknown"))
    try:
        with manifest.open("rb") as handle:
            raw = handle.read(_MANIFEST_MAX_BYTES + 1)
        if len(raw) > _MANIFEST_MAX_BYTES:
            raise ValueError("manifest exceeds size limit")
        payload = json.loads(
            raw.decode("utf-8-sig"),
            parse_constant=_reject_json_constant,
            object_pairs_hook=_config_object_without_duplicate_keys,
        )
        if not isinstance(payload, dict):
            raise ValueError("manifest root must be an object")
        files = payload.get("files")
        if (
            not isinstance(files, list)
            or not files
            or len(files) > _MANIFEST_MAX_FILES
        ):
            raise ValueError("manifest file list is invalid")
        file_count = payload.get("file_count")
        if (
            isinstance(file_count, bool)
            or not isinstance(file_count, int)
            or file_count != len(files)
        ):
            raise ValueError("manifest file count is inconsistent")
        build_id = payload.get("build_id")
        if (
            not isinstance(build_id, str)
            or len(build_id) != 16
            or any(char not in "0123456789abcdef" for char in build_id)
        ):
            raise ValueError("manifest build id is invalid")

        resolved_root = PROJECT_ROOT.resolve(strict=True)
        seen_targets: set[str] = set()
        total_bytes = 0
        build_digest = hashlib.sha256()
        for item in files:
            if not isinstance(item, dict):
                raise ValueError("manifest file entry must be an object")
            relative = item.get("path")
            if (
                not isinstance(relative, str)
                or not relative
                or len(relative) > 512
                or relative != relative.strip()
                or "\\" in relative
                or "\x00" in relative
                or ":" in relative
                or relative.startswith("/")
            ):
                raise ValueError("manifest contains an unsafe path")
            parts = relative.split("/")
            if any(
                not part
                or part in {".", ".."}
                or part.endswith((" ", "."))
                for part in parts
            ):
                raise ValueError("manifest contains an unsafe path")
            target_key = relative.casefold()
            if target_key in seen_targets:
                raise ValueError("manifest contains a duplicate target")
            seen_targets.add(target_key)

            expected_size = item.get("bytes")
            expected_hash = item.get("sha256")
            if (
                isinstance(expected_size, bool)
                or not isinstance(expected_size, int)
                or not 0 <= expected_size <= _MANIFEST_MAX_FILE_BYTES
            ):
                raise ValueError("manifest file size is invalid")
            if (
                not isinstance(expected_hash, str)
                or len(expected_hash) != 64
                or any(char not in "0123456789abcdef" for char in expected_hash)
            ):
                raise ValueError("manifest file hash is invalid")
            total_bytes += expected_size
            if total_bytes > _MANIFEST_MAX_TOTAL_BYTES:
                raise ValueError("manifest total size exceeds limit")

            target = PROJECT_ROOT.joinpath(*parts)
            try:
                resolved_target = target.resolve(strict=True)
                resolved_target.relative_to(resolved_root)
            except (OSError, ValueError) as exc:
                raise ValueError(
                    f"manifest file is missing or escaped root: {relative}"
                ) from exc
            if resolved_target != resolved_root.joinpath(*parts):
                raise ValueError(f"manifest path traverses a link: {relative}")
            if not resolved_target.is_file():
                raise ValueError(f"manifest target is not a file: {relative}")

            digest = hashlib.sha256()
            actual_size = 0
            with resolved_target.open("rb") as handle:
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    actual_size += len(chunk)
                    if actual_size > _MANIFEST_MAX_FILE_BYTES:
                        raise ValueError(
                            f"manifest target exceeds size limit: {relative}"
                        )
                    digest.update(chunk)
            if actual_size != expected_size:
                raise ValueError(f"manifest byte mismatch: {relative}")
            if digest.hexdigest() != expected_hash:
                raise ValueError(f"manifest hash mismatch: {relative}")
            build_digest.update(relative.encode("utf-8"))
            build_digest.update(expected_hash.encode("ascii"))
        missing_required = next(
            (
                relative
                for relative in REQUIRED_MANIFEST_FILES
                if relative.casefold() not in seen_targets
            ),
            None,
        )
        if missing_required is not None:
            raise ValueError(
                f"manifest missing required file: {missing_required}"
            )
        if build_digest.hexdigest()[:16] != build_id:
            raise ValueError("manifest build id does not match its file list")
    except (OSError, UnicodeError, ValueError, TypeError) as exc:
        issues.append(_issue(
            "error",
            "manifest_integrity",
            f"DEPLOY_MANIFEST.json integrity check failed: {exc}",
        ))
    for folder in ("bots", "core", "launcher", "config", "data", "logs"):
        if not (PROJECT_ROOT / folder).is_dir():
            issues.append(_issue("error", "root_incomplete",
                                 f"required folder missing or invalid: {folder}"))
    return issues


def _check_runtime(bot_name: str, meta: dict, *, cleanup: bool = False) -> list[CheckIssue]:
    log_dir = str(meta.get("log_dir", ""))
    status, status_path = read_runtime_status_with_path(log_dir)
    if not status:
        for candidate in (
            _RUNTIME_ROOT / log_dir / "runtime_status.json",
            _RUNTIME_ROOT / log_dir / "runtime_status.fallback.json",
        ):
            try:
                candidate.lstat()
            except FileNotFoundError:
                continue
            except OSError:
                pass
            return [_issue(
                "error",
                "runtime_status_invalid",
                f"{bot_name}: runtime_status exists but is not readable JSON",
            )]
        return []
    reported_bot = status.get("bot")
    if reported_bot is not None and reported_bot != bot_name:
        return [_issue(
            "error",
            "runtime_status_invalid",
            f"{bot_name}: runtime_status belongs to a different bot",
        )]
    raw_pid = status.get("pid")
    if (
        isinstance(raw_pid, bool)
        or not isinstance(raw_pid, int)
        or raw_pid < 0
        or raw_pid > 0xFFFFFFFF
    ):
        return [_issue(
            "error",
            "runtime_status_invalid",
            f"{bot_name}: runtime_status pid is not a valid process id",
        )]
    pid = raw_pid
    raw_state = status.get("status")
    state = raw_state.strip().lower() if isinstance(raw_state, str) else ""
    cmdline = _pid_cmdline(pid) if pid > 0 else ""
    expected_module = str(meta.get("module") or "")
    active_states = {"starting", "started", "ready", "running", "degraded"}
    if pid > 0 and _pid_alive(pid):
        try:
            path = status_path or _RUNTIME_ROOT / str(meta.get("log_dir", "")) / "runtime_status.json"
            age_sec = time.time() - path.stat().st_mtime
        except Exception:
            age_sec = 0.0
        try:
            from core.process_identity import cmdline_matches_bot
            matches_expected = cmdline_matches_bot(bot_name, cmdline)
        except Exception:
            matches_expected = bool(expected_module and expected_module in cmdline)
        if matches_expected:
            return [_issue("error", "bot_already_running",
                           f"{bot_name}: runtime_status reports live pid {pid}")]
        if not isinstance(raw_state, str) or not state:
            return [_issue(
                "error",
                "runtime_status_invalid",
                f"{bot_name}: live runtime_status state is not valid text",
            )]
        if state not in active_states:
            return []
        returncode = status.get("returncode")
        run_id = status.get("run_id")
        threads = status.get("threads")
        shutdown = status.get("shutdown")
        required_threads = {"monitor", "scan", "reconcile"}
        launcher_confirmed_exit = (
            status.get("launcher_terminal_marker") is True
            and status.get("stopped_by") == "launcher"
            and isinstance(returncode, int)
            and not isinstance(returncode, bool)
            and isinstance(run_id, str)
            and bool(run_id.strip())
            and isinstance(threads, dict)
            and required_threads.issubset(threads)
            and all(value is False for value in threads.values())
            and isinstance(shutdown, dict)
            and shutdown.get("complete") is False
        )
        if launcher_confirmed_exit:
            return [_issue(
                "warn",
                "runtime_launcher_exit_confirmed",
                f"{bot_name}: launcher confirmed prior pid {pid} exited "
                f"with returncode {returncode}; stale/reused pid ignored",
            )]
        if not cmdline:
            return [_issue(
                "error",
                "bot_runtime_identity_unknown",
                f"{bot_name}: runtime_status pid {pid} is alive but its "
                "process identity is unavailable",
            )]
        if age_sec < 300:
            return [_issue(
                "error", "bot_runtime_pid_alive",
                f"{bot_name}: runtime_status is fresh/live with pid {pid} "
                f"but cmdline did not match expected module"
            )]
        return [_issue(
            "warn", "runtime_pid_reused",
            f"{bot_name}: runtime_status pid {pid} is alive but stale/cmdline did not match bot"
        )]
    if state in active_states:
        try:
            path = status_path or _RUNTIME_ROOT / str(meta.get("log_dir", "")) / "runtime_status.json"
            age_sec = time.time() - path.stat().st_mtime
        except Exception:
            age_sec = 0.0
        if pid <= 0 and age_sec < 300:
            return [_issue(
                "error",
                "runtime_status_invalid",
                f"{bot_name}: fresh active runtime_status requires a "
                "positive process id",
            )]
        if age_sec >= 300:
            if cleanup:
                published = False
                try:
                    raw_simulation = status.get("simulation")
                    simulation = (
                        raw_simulation
                        if isinstance(raw_simulation, bool)
                        else True
                    )
                    published = write_runtime_status(
                        meta.get("log_dir", ""),
                        bot_name,
                        "stopped",
                        simulation,
                        process_pid=0,
                        threads={"monitor": False, "scan": False, "reconcile": False},
                        extra={
                            "previous_status": state,
                            "stopped_by": "pre_start_stale_cleanup",
                            "stale_pid": pid,
                            "stale_run_id": str(status.get("run_id") or ""),
                        },
                    )
                except Exception:
                    pass
                if published is True:
                    # The predecessor is conclusively absent and its last
                    # status was durably retired. The replacement status keeps
                    # the audit context; no unresolved warning remains for the
                    # operator-facing pre-start log.
                    return []
                msg = "status publish failed; left unchanged"
            else:
                msg = "left unchanged"
            return [_issue(
                "error" if cleanup else "warn", "runtime_status_stale",
                f"{bot_name}: stale runtime_status said {state} but pid {pid} is not alive; {msg}"
            )]
    return []


def _check_config(bot_name: str | None,
                  cfg: dict,
                  bot_meta: dict) -> list[CheckIssue]:
    issues: list[CheckIssue] = []
    targets = [bot_name] if bot_name else list(bot_meta)
    ui = cfg.get("UI", {})
    if not isinstance(ui, dict):
        return [_issue("error", "config_ui_invalid", "UI config section must be an object")]
    raw_visible = ui.get("VISIBLE_BOTS", [])
    if (not isinstance(raw_visible, list)
            or any(not isinstance(name, str) or name not in bot_meta for name in raw_visible)):
        return [_issue("error", "config_visible_bots_invalid",
                       "UI.VISIBLE_BOTS must be a list of known bot names")]
    visible = set(raw_visible)

    for name in targets:
        section = cfg.get(name)
        if not isinstance(section, dict):
            issues.append(_issue("error", "config_section_missing",
                                 f"{name}: config section missing"))
            continue
        sim = _to_bool(section.get("SIMULATION"))
        if sim is None:
            issues.append(_issue("error", "simulation_invalid",
                                 f"{name}: SIMULATION is not a boolean"))
            continue
        if not sim and name not in visible:
            issues.append(_issue("error", "hidden_live_bot",
                                 f"{name}: LIVE but hidden in UI.VISIBLE_BOTS"))
        if (
            name == "FUTREND"
            and "TREND_TIMEFRAME" in section
            and str(section["TREND_TIMEFRAME"]).strip().lower()
            not in {"1h", "4h", "1d"}
        ):
            issues.append(_issue(
                "error",
                "trend_timeframe_invalid",
                f"{name}: TREND_TIMEFRAME must be 1h, 4h, or 1d",
            ))
        for key in sorted(_INT_FIELDS):
            if key in section and _finite_integral_or_none(section[key]) is None:
                issues.append(_issue(
                    "error",
                    "config_integer_required",
                    f"{name}: {key} must be a finite whole number",
                ))
        for key in ("POSITION_SIZE", "MAX_OPEN_TRADES", "MAX_DAILY_LOSS"):
            try:
                val = _finite_float(section.get(key))
                if key == "MAX_OPEN_TRADES" and not (1.0 <= val <= 30.0):
                    issues.append(_issue(
                        "error", "max_open_trades_invalid",
                        f"{name}: MAX_OPEN_TRADES={val} outside 1-30"))
                if key == "MAX_DAILY_LOSS" and not (
                    -MAX_DAILY_LOSS_LIMIT <= val <= -MAX_DAILY_LOSS_MIN_ABS
                ):
                    issues.append(_issue(
                        "error", "max_daily_loss_invalid",
                        f"{name}: MAX_DAILY_LOSS={val} outside "
                        f"-{MAX_DAILY_LOSS_LIMIT:g}--{MAX_DAILY_LOSS_MIN_ABS:g}"))
            except Exception:
                issues.append(_issue("error", "config_numeric",
                                     f"{name}: {key} is not numeric/finite"))
        try:
            pos = _finite_float(section.get("POSITION_SIZE"))
            pos_max_raw = section.get("POSITION_SIZE_MAX", pos)
            pos_max = _finite_float(pos_max_raw)
            limit = POSITION_LIMIT_BY_BOT.get(name, 150.0)
            if pos <= 0 or pos > limit:
                issues.append(_issue(
                    "error", "position_size_invalid",
                    f"{name}: POSITION_SIZE={pos} outside 0-{limit}"))
            if pos_max <= 0 or pos_max > limit:
                issues.append(_issue(
                    "error", "position_size_max_invalid",
                    f"{name}: POSITION_SIZE_MAX={pos_max} outside 0-{limit}"))
            if pos > pos_max:
                issues.append(_issue(
                    "error", "position_size_gt_cap",
                    f"{name}: POSITION_SIZE={pos} exceeds POSITION_SIZE_MAX={pos_max}"))
        except Exception:
            issues.append(_issue("error", "position_size_numeric",
                                 f"{name}: POSITION_SIZE/POSITION_SIZE_MAX invalid"))
        lev_limits = LEVERAGE_LIMIT_BY_BOT.get(name)
        if lev_limits and "LEVERAGE" in section:
            try:
                lev = _finite_float(section.get("LEVERAGE"))
                lo, hi = lev_limits
                if not (lo <= lev <= hi):
                    issues.append(_issue(
                        "error", "leverage_invalid",
                        f"{name}: LEVERAGE={lev} outside {lo}-{hi}"))
                if name == "FUTURES" and abs(lev - round(lev)) > 1e-9:
                    issues.append(_issue(
                        "error", "leverage_integer_required",
                        f"{name}: LEVERAGE={lev} must be a whole number"))
            except Exception:
                issues.append(_issue("error", "leverage_numeric",
                                     f"{name}: LEVERAGE is not numeric"))
        try:
            initial_sl = _finite_float(section.get("INITIAL_STOP_LOSS"))
            if not (-100.0 < initial_sl < 0.0):
                issues.append(_issue(
                    "error", "initial_stop_loss_invalid",
                    f"{name}: INITIAL_STOP_LOSS={initial_sl} must be negative and > -100"))
            lev_raw = section.get("LEVERAGE", 1)
            lev = 1.0 if lev_raw is None else _finite_float(lev_raw)
            if lev > 1.0 and initial_sl <= -((100.0 / lev) * 0.9):
                issues.append(_issue(
                    "error", "initial_stop_loss_beyond_liq",
                    f"{name}: INITIAL_STOP_LOSS={initial_sl} sits at/beyond liquidation at {lev:g}x"))
        except Exception:
            issues.append(_issue("error", "initial_stop_loss_numeric",
                                     f"{name}: INITIAL_STOP_LOSS is not numeric"))
        if "PER_LEG_DISASTER_STOP" in section:
            try:
                pds = _finite_float(section.get("PER_LEG_DISASTER_STOP"))
                if pds >= 0.0:
                    issues.append(_issue(
                        "error", "per_leg_disaster_stop_invalid",
                        f"{name}: PER_LEG_DISASTER_STOP={pds} must be negative"))
            except Exception:
                issues.append(_issue("error", "per_leg_disaster_stop_numeric",
                                     f"{name}: PER_LEG_DISASTER_STOP is not numeric"))
        if "TRAILING_DISTANCE" in section and "ACTIVATION_PROFIT" in section:
            try:
                td = _finite_float(section.get("TRAILING_DISTANCE"))
                ap = _finite_float(section.get("ACTIVATION_PROFIT"))
                if 0.0 < ap <= 0.25:
                    issues.append(_issue(
                        "error",
                        "activation_profit_invalid",
                        f"{name}: ACTIVATION_PROFIT={ap:g} must be 0 "
                        "(disabled) or above 0.25",
                    ))
                if ap > 0 and td >= ap:
                    issues.append(_issue("error", "trailing_invalid",
                                         f"{name}: TRAILING_DISTANCE >= ACTIVATION_PROFIT"))
                if "POST_PARTIAL_TRAILING_DISTANCE" in section:
                    ptd = _finite_float(section.get("POST_PARTIAL_TRAILING_DISTANCE"))
                    if ptd <= 0:
                        issues.append(_issue("error", "post_partial_trailing_invalid",
                                             f"{name}: POST_PARTIAL_TRAILING_DISTANCE <= 0"))
                    elif ap > 0 and ptd >= ap:
                        issues.append(_issue("error", "post_partial_trailing_invalid",
                                             f"{name}: POST_PARTIAL_TRAILING_DISTANCE >= ACTIVATION_PROFIT"))
            except Exception:
                issues.append(_issue("error", "trailing_numeric",
                                     f"{name}: trailing/activation not numeric"))
        if name == "FUTURES" and "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED" in section:
            from trading.futures_peak_trail import validate_peak_trail_config

            _peak_config, peak_error = validate_peak_trail_config(
                enabled=section.get("PRE_ACTIVATION_GIVEBACK_STOP_ENABLED"),
                activation_mfe_pct=section.get("PRE_ACTIVATION_MIN_MFE_PCT"),
                giveback_pct=section.get("PRE_ACTIVATION_GIVEBACK_PCT"),
            )
            if peak_error:
                issues.append(_issue(
                    "error", "pre_activation_peak_trail_invalid",
                    f"FUTURES: invalid peak trail config: {peak_error}"))
        if name == "FUTURES" and "MFE_FALLBACK_STOP_ENABLED" in section:
            from trading.futures_mfe_fallback import (
                validate_mfe_fallback_config,
            )

            _fallback_config, fallback_error = validate_mfe_fallback_config(
                enabled=section.get("MFE_FALLBACK_STOP_ENABLED"),
                min_age_minutes=section.get("MFE_FALLBACK_MIN_AGE_MINUTES"),
                min_mfe_pct=section.get("MFE_FALLBACK_MIN_MFE_PCT"),
                exit_move_pct=section.get("MFE_FALLBACK_EXIT_MOVE_PCT"),
                initial_stop_loss_pct=section.get("INITIAL_STOP_LOSS"),
            )
            if fallback_error:
                issues.append(_issue(
                    "error", "mfe_fallback_invalid",
                    f"FUTURES: invalid MFE fallback config: {fallback_error}"))
        for mode_key in (
            "PORTFOLIO_RISK_MODE",
            "NET_EXPECTANCY_MODE",
            "TIME_DECAY_MODE",
            "DEPTH_GATE_MODE",
            "MAKER_FIRST_MODE",
        ):
            if (
                mode_key in section
                and str(section[mode_key]).strip().lower()
                not in {"disabled", "shadow", "enforce"}
            ):
                issues.append(_issue(
                    "error",
                    "config_mode_invalid",
                    f"{name}: {mode_key}={section[mode_key]!r} is invalid",
                ))
        for mode_key, allowed in (
            ("VENUE_RECORDER_MODE", {"disabled", "enabled"}),
            ("VENUE_L2_MODE", {"disabled", "shadow"}),
        ):
            if (
                mode_key in section
                and str(section[mode_key]).strip().lower() not in allowed
            ):
                issues.append(_issue(
                    "error",
                    "config_mode_invalid",
                    f"{name}: {mode_key}={section[mode_key]!r} is invalid",
                ))
        bounded_numeric = (
            ("SCAN_INTERVAL", 30.0, 600.0),
            ("MONITOR_INTERVAL", 5.0, 120.0),
            ("COOLDOWN_AFTER_SL", 0.0, 1440.0),
            ("MIN_VOLUME", 1_000_000.0, 1_000_000_000.0),
            ("BASE_CAPITAL_USDT", 50.0, 100_000.0),
            ("MAX_GROSS_EXPOSURE_PCT", 0.0, 200.0),
            ("TREND_VOTE_MIN", 1.0, 3.0),
            ("TREND_EXIT_VOTE", 1.0, 3.0),
            ("TREND_SMA_FAST", 10.0, 1000.0),
            ("TREND_SMA_SLOW", 20.0, 2000.0),
            ("TREND_CROSS_FAST", 1.0, 5000.0),
            ("TREND_CROSS_SLOW", 1.0, 5000.0),
            ("TREND_VOL_TARGET", 0.0, 1.0),
            ("TREND_VOL_TARGET_LOOKBACK", 10.0, 200.0),
            ("TREND_EXIT_STALE_LIMIT", 1.0, 10.0),
            ("MAX_NEW_TRADES_PER_TICK", 0.0, 10.0),
            ("OWN_MOMENTUM_WINDOW", 3.0, 50.0),
            ("OWN_MOMENTUM_MIN_LOSS_PCT", 0.0, 50.0),
            ("FAILED_ENTRY_MAX_AGE_MIN", 15.0, 360.0),
            ("FAILED_ENTRY_MIN_MFE_PCT", 0.0, 5.0),
            ("FAILED_ENTRY_LOSS_PCT", -10.0, -0.5),
            ("PRE_ACTIVATION_MIN_MFE_PCT", 0.0, 10.0),
            ("PRE_ACTIVATION_GIVEBACK_PCT", 0.25, 10.0),
            ("ACTIVATION_PROFIT", 0.0, 20.0),
            ("TRAILING_DISTANCE", 0.0, 10.0),
            ("POST_PARTIAL_TRAILING_DISTANCE", 0.25, 10.0),
            ("INITIAL_STOP_LOSS", -90.0, -0.5),
            ("PER_LEG_DISASTER_STOP", -90.0, -5.0),
            ("BREAKEVEN_TRIGGER", 0.0, 10.0),
            ("RSI_MAX", 40.0, 90.0),
            ("MIN_PUMP", 0.5, 20.0),
            ("LIQ_SAFETY_PCT", 5.0, 50.0),
            ("MAX_DAILY_LOSS_HARD_MULT", 1.0, 5.0),
            ("FUT_FLATTEN_BTC_CRASH_PCT", -100.0, 0.0),
            ("ENTRY_QUALITY_FILTER_ENABLED", 0.0, 1.0),
            ("NEW_ENTRIES_ENABLED", 0.0, 1.0),
            ("ENTRY_QUALITY_MIN_SCORE", 0.0, 100.0),
            ("ENTRY_QUALITY_SHADOW_ENABLED", 0.0, 1.0),
            ("ENTRY_QUALITY_SHADOW_MIN_SCORE", 0.0, 100.0),
            ("SPOT_EXIT_SHADOW_ENABLED", 0.0, 1.0),
            ("LEARNING_DISABLED", 0.0, 1.0),
            ("OWN_MOMENTUM_FILTER", 0.0, 1.0),
            ("CRASH_FILTER", 0.0, 1.0),
            ("FAILED_ENTRY_STOP_ENABLED", 0.0, 1.0),
            ("PRE_ACTIVATION_GIVEBACK_STOP_ENABLED", 0.0, 1.0),
            ("MFE_FALLBACK_STOP_ENABLED", 0.0, 1.0),
            ("XSEC_K", 1.0, 15.0),
            ("XSEC_MAX_FUNDING_PCT", 0.0, 5.0),
            ("XSEC_LOOKBACK_HOURS", 6.0, 336.0),
            ("XSEC_REBALANCE_HOURS", 6.0, 336.0),
            ("XSEC_UNIVERSE_SIZE", 10.0, 100.0),
            ("XSEC_TOPUP_MAX_ATTEMPTS", 1.0, 100.0),
            ("CROSS_DISASTER_BLACKLIST_HOURS", 0.0, 87_600.0),
            ("SINGLE_STOP_BLACKLIST_HOURS", 0.0, 87_600.0),
            ("BAD_SYMBOL_BLACKLIST_HOURS", 0.0, 87_600.0),
            ("BAD_SYMBOL_LOSS_COUNT", 1.0, 40.0),
            ("BAD_SYMBOL_LOOKBACK_DAYS", 1.0, 3650.0),
            ("SINGLE_STOP_MIN_LOSS_PCT", 0.0, 99.0),
            ("TREND_CHECK_MINUTES", 5.0, 240.0),
            ("TREND_UNIVERSE_SIZE", 10.0, 100.0),
            ("TREND_CHECK_HOURS", 1.0, 24.0),
            ("CRASH_WINDOW", 1.0, 50.0),
            ("XSEC_MAX_SPREAD_PCT", 0.01, 3.0),
            ("MAKER_FIRST_TTL_SECONDS", 0.0, 30.0),
            ("TCA_DEPTH_LEVELS", 5.0, 100.0),
            ("TIME_DECAY_MAX_AGE_MINUTES", 5.0, 10_080.0),
            ("TIME_DECAY_MIN_MFE_PCT", 0.0, 20.0),
            ("VENUE_RECORDER_MAX_SYMBOLS", 1.0, 50.0),
            ("VENUE_RECORDER_MICRO_INTERVAL_SECONDS", 1.0, 600.0),
            ("VENUE_RECORDER_OVERVIEW_INTERVAL_SECONDS", 5.0, 3600.0),
            ("VENUE_RECORDER_DEPTH_LEVELS", 5.0, 100.0),
            ("VENUE_RECORDER_RETENTION_DAYS", 1.0, 3650.0),
            ("VENUE_RECORDER_MAX_STORAGE_GIB", 0.1, 1000.0),
            ("VENUE_L2_SAMPLE_INTERVAL_SECONDS", 0.25, 60.0),
            ("VENUE_L2_STALE_AFTER_MS", 250.0, 60_000.0),
            ("PORTFOLIO_MAX_GROSS_PCT", 0.0, 1000.0),
            ("PORTFOLIO_MAX_NET_PCT", 0.0, 1000.0),
            ("PORTFOLIO_MIN_FREE_PCT", 0.0, 100.0),
            ("PORTFOLIO_MAX_CLUSTER_PCT", 0.0, 1000.0),
            ("PORTFOLIO_MAX_BETA_PCT", 0.0, 1000.0),
        )
        for key, lo, hi in bounded_numeric:
            if key not in section:
                continue
            try:
                if key in {
                    "ENTRY_QUALITY_FILTER_ENABLED",
                    "NEW_ENTRIES_ENABLED",
                    "ENTRY_QUALITY_SHADOW_ENABLED",
                    "SPOT_EXIT_SHADOW_ENABLED",
                    "LEARNING_DISABLED",
                    "OWN_MOMENTUM_FILTER",
                    "CRASH_FILTER",
                    "FAILED_ENTRY_STOP_ENABLED",
                    "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED",
                    "MFE_FALLBACK_STOP_ENABLED",
                }:
                    bool_val = _to_bool(section.get(key))
                    if bool_val is None:
                        issues.append(_issue(
                            "error", "config_range_invalid",
                            f"{name}: {key}={section.get(key)} outside {lo:g}-{hi:g}"))
                        continue
                    val = 1.0 if bool_val else 0.0
                else:
                    val = _finite_float(section.get(key))
                if not (lo <= val <= hi):
                    issues.append(_issue(
                        "error", "config_range_invalid",
                        f"{name}: {key}={section.get(key)} outside {lo:g}-{hi:g}"))
            except Exception:
                issues.append(_issue(
                    "error", "config_numeric",
                    f"{name}: {key} is not numeric/finite"))
        for fast_key, slow_key in (
            ("TREND_SMA_FAST", "TREND_SMA_SLOW"),
            ("TREND_CROSS_FAST", "TREND_CROSS_SLOW"),
        ):
            if fast_key not in section or slow_key not in section:
                continue
            fast = _finite_integral_or_none(section[fast_key])
            slow = _finite_integral_or_none(section[slow_key])
            if fast is not None and slow is not None and fast >= slow:
                issues.append(_issue(
                    "error",
                    "trend_window_order_invalid",
                    f"{name}: {fast_key}={fast} must be below "
                    f"{slow_key}={slow}",
                ))
    return issues


def _check_module(bot_name: str, meta: dict) -> list[CheckIssue]:
    module = str(meta.get("module") or "")
    if not module:
        return [_issue("error", "module_missing", f"{bot_name}: module missing")]
    if importlib.util.find_spec(module) is None:
        return [_issue("error", "module_not_found",
                       f"{bot_name}: module not importable: {module}")]
    return []


def _claim_exposure_values(row: dict) -> tuple[float, float] | None:
    amount = row.get("amount")
    invested = row.get("invested_usdt")
    if (
        isinstance(amount, bool)
        or not isinstance(amount, (int, float))
        or not math.isfinite(float(amount))
        or float(amount) < 0.0
        or isinstance(invested, bool)
        or not isinstance(invested, (int, float))
        or not math.isfinite(float(invested))
        or float(invested) < 0.0
    ):
        return None
    return float(amount), float(invested)


def _is_exact_transient_placeholder(
    row: dict,
    exposure: tuple[float, float] | None,
) -> bool:
    buy_price = row.get("buy_price")
    leverage = row.get("leverage")
    opened_at = row.get("opened_at")
    try:
        opened = datetime.strptime(opened_at, "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OverflowError):
        return False
    return (
        exposure == (0.0, 0.0)
        and not isinstance(buy_price, bool)
        and isinstance(buy_price, (int, float))
        and math.isfinite(float(buy_price))
        and float(buy_price) == 0.0
        and row.get("buy_time") == ""
        and not isinstance(leverage, bool)
        and isinstance(leverage, (int, float))
        and math.isfinite(float(leverage))
        and float(leverage) == 1.0
        and row.get("position_type") in {"SPOT", "FUTURES", "LONG", "SHORT"}
        and opened.strftime("%Y-%m-%d %H:%M:%S") == opened_at
    )


def _claim_metadata_valid(extra: dict | None) -> bool:
    if not isinstance(extra, dict):
        return False
    if "claim_release_pending" in extra and not isinstance(
        extra.get("claim_release_pending"), bool
    ):
        return False
    if "entry_id" not in extra:
        return True
    entry_id = extra.get("entry_id")
    return (
        isinstance(entry_id, str)
        and bool(entry_id.strip())
        and entry_id == entry_id.strip()
        and len(entry_id) <= 64
        and not any(
            ord(char) < 32 or ord(char) == 127 for char in entry_id
        )
    )


def _canonical_db_timestamp(value) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OverflowError):
        return False
    return parsed.strftime("%Y-%m-%d %H:%M:%S") == value


def _claim_terms_valid(row: dict, state: str) -> bool:
    buy_price = row.get("buy_price")
    leverage = row.get("leverage")
    buy_time = row.get("buy_time")
    return (
        not isinstance(buy_price, bool)
        and isinstance(buy_price, (int, float))
        and math.isfinite(float(buy_price))
        and float(buy_price) >= 0.0
        and (state != "OPEN" or float(buy_price) > 0.0)
        and not isinstance(leverage, bool)
        and isinstance(leverage, (int, float))
        and math.isfinite(float(leverage))
        and float(leverage) > 0.0
        and _canonical_db_timestamp(row.get("opened_at"))
        and (
            _canonical_db_timestamp(buy_time)
            or (state in {"CLAIMING", "ADOPTING"} and buy_time == "")
        )
    )


def _cross_flat_claim_recovery_bases(claims: list[dict]) -> set[str]:
    from trading.cross_close_evidence import FLAT_CLOSE_INTENT
    from trading.cross_rebalance_evidence import configured_risk_scope
    from trading.runtime_observability import claim_recovery_metadata

    try:
        scope = configured_risk_scope(simulation=False)
        metadata = claim_recovery_metadata(claims)
    except (TypeError, ValueError, OverflowError):
        return set()
    return {
        symbol for symbol, fields in metadata.items()
        if FLAT_CLOSE_INTENT in fields and fields[FLAT_CLOSE_INTENT]["scope"] == scope
        and not fields.get("claim_recovery_invalid") and not fields.get("partial_claim_recovery_invalid")
    }


def _futures_state_payload_valid(row: dict) -> bool:
    def finite_number(value) -> bool:
        return (
            not isinstance(value, bool)
            and isinstance(value, (int, float))
            and math.isfinite(float(value))
        )

    positive_terms = (
        row.get("entry_price"),
        row.get("current_price"),
        row.get("leverage"),
        row.get("margin_usdt"),
        row.get("position_size_usdt"),
    )
    signed_metrics = (
        row.get("unrealized_pnl"),
        row.get("unrealized_pct"),
        row.get("liq_distance_pct"),
        row.get("funding_paid"),
    )
    liquidation_price = row.get("liquidation_price")
    entry_id = row.get("entry_id")
    try:
        opened_at = row.get("opened_at")
        last_update = row.get("last_update")
        opened = datetime.strptime(opened_at, "%Y-%m-%d %H:%M:%S")
        updated = datetime.strptime(last_update, "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OverflowError):
        return False
    return (
        row.get("position_type") in {"LONG", "SHORT"}
        and all(finite_number(value) and float(value) > 0.0
                for value in positive_terms)
        and all(finite_number(value) for value in signed_metrics)
        and finite_number(liquidation_price)
        and float(liquidation_price) >= 0.0
        and opened.strftime("%Y-%m-%d %H:%M:%S") == opened_at
        and updated.strftime("%Y-%m-%d %H:%M:%S") == last_update
        and updated >= opened
        and (
            entry_id is None
            or _causal_entry_id_or_none(entry_id) == entry_id
        )
    )


def _check_cross_risk_start(simulation: bool, *, recovery: bool,
                            client_scope: str | None = None) -> list[CheckIssue]:
    """Check the exact runtime scope without creating a client or seeding history."""
    from contextlib import closing
    from config.exchange_config import get_active_exchange_name
    from core.database import cross_live_epoch_is_first_run
    from trading.cross_rebalance_evidence import (
        configured_risk_scope, cross_epoch_local_blockers, read_empty_cross_state_evidence,
    )
    from trading.cross_rebalance_journal import _risk, read_operation

    mode = "SIM" if simulation else "LIVE"
    recovery_allowed = False
    try:
        expected = configured_risk_scope(simulation=simulation)
        if client_scope is not None and expected != client_scope:
            return [_issue("error", "cross_client_scope", "CROSS: connected account differs from configuration.")]
        uri = Path(DB_PATH).resolve().as_uri() + "?mode=ro"
        with closing(harden_sqlite_connection(sqlite3.connect(uri, uri=True, timeout=1))) as conn:
            conn.execute("BEGIN")
            active = conn.execute(
                """SELECT operation_id FROM cross_rebalance_operations
                   WHERE phase IN ('CLOSES','OPEN_READY','APPLYING','READY_COMMIT')
                   LIMIT 2"""
            ).fetchall()
            if len(active) > 1 or (active and read_operation(conn, active[0][0])["scope"] != expected):
                return [_issue("error", "cross_journal_scope",
                               "CROSS: verify the active rebalance and its original account before startup.")]
            recovery = recovery or bool(active) or bool(conn.execute(
                """SELECT 1 FROM order_intents WHERE bot_name='CROSS'
                   AND (UPPER(TRIM(mode))='SIM')=?
                   AND COALESCE(status,'')!='FINALIZED'
                   UNION ALL
                   SELECT 1 FROM portfolio_reservations WHERE bot_name='CROSS' AND mode=?
                   AND COALESCE(status,'') NOT IN ('CONSUMED','RELEASED','EXPIRED') LIMIT 1""",
                (simulation, mode),
            ).fetchone())
            row = conn.execute(
                """SELECT CASE WHEN length(CAST(param_value AS BLOB)) <= 2048
                               THEN param_value END
                   FROM bot_params WHERE bot_name='CROSS' AND param_name='REBALANCE_STATE_V2'"""
            ).fetchone()
            if row is None and simulation and not recovery and conn.execute(
                """SELECT 1 FROM bot_params WHERE bot_name='CROSS'
                   AND param_name='SIM_EPOCH_BOOTSTRAP_V1' AND param_value='1'"""
            ).fetchone():
                return []
            if (row is None and not simulation and not recovery
                    and get_active_exchange_name() in {"mexc", "bitget"}
                    and cross_live_epoch_is_first_run(conn)
                    and not cross_epoch_local_blockers(conn, simulation=False)):
                read_empty_cross_state_evidence()
                return [_issue("error", "cross_live_first_run",
                               "CROSS LIVE: set up the initial risk state in the launcher.")]
            # Local orders alone cannot identify a LIVE account. A verified
            # journal or legacy binding can permit protection. The original
            # risk loader still has to authorize any new rebalance.
            recovery_allowed = recovery and (simulation or bool(active))
            if row is not None:
                from core.cross_bot import _decode_rebalance_state
                _decode_rebalance_state(row[0])
                payload = json.loads(row[0])
                stored = payload.get("risk", {}).get("scope", "")
                if stored.startswith("LIVE:") and not simulation and stored != expected:
                    return [_issue("error", "cross_live_scope_changed",
                                   "CROSS: LIVE credential binding changed. Verify the original account before recovery.")]
                if stored == expected:
                    recovery_allowed = recovery
                    if payload["schema"] == 3:
                        _risk(row[0])
                        return []
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
        pass

    # Reconciliation and protection of an existing book must remain reachable.
    # Original journal ownership still gates every rebalance and top-up.
    if recovery_allowed:
        return [_issue("warn", "cross_risk_recovery",
                       f"CROSS {mode}: risk history unverified. Check recovery before rebalancing.")]
    return [_issue("error", "cross_risk_epoch_required",
                   f"CROSS {mode}: risk history missing or bound to another mode or account. "
                   "Stop all bots and close the launcher before checking eligibility. "
                   f"From the installation directory, run .\\python\\python.exe -m tools.reset_cross_risk_epoch --mode {mode}. "
                   "The command only checks eligibility.")]


def _check_state_and_claims(bot_name: str | None,
                            cfg: dict,
                            bot_meta: dict) -> list[CheckIssue]:
    issues: list[CheckIssue] = []
    targets = [bot_name] if bot_name else list(bot_meta)
    all_claims, err = _db_rows("bot_open_positions")
    claims_readable = err is None
    if err:
        issues.append(_issue("error", "db_claims_read",
                             f"bot_open_positions unreadable: {err}"))
        all_claims = []
    invalid_claim_identity = []
    for index, row in enumerate(all_claims):
        claim_bot = row.get("bot_name")
        symbol = row.get("symbol")
        if (
            not isinstance(claim_bot, str)
            or claim_bot not in bot_meta
            or "/" in claim_bot
            or ":" in claim_bot
            or not isinstance(symbol, str)
            or not symbol.strip()
            or symbol != symbol.strip()
        ):
            invalid_claim_identity.append(index)
    if invalid_claim_identity:
        issues.append(_issue(
            "error", "invalid_claim_identity",
            "bot_open_positions has invalid identity rows at indexes: "
            f"{invalid_claim_identity}",
        ))
    all_fstate, err = _db_rows("futures_state")
    if err:
        issues.append(_issue("error", "db_futures_state_read",
                             f"futures_state unreadable: {err}"))
        all_fstate = []
    valid_fstate_bots = {
        namespace
        for name, meta in bot_meta.items()
        if meta.get("is_futures")
        for namespace in (name, f"{name} (SIM)")
    }
    invalid_fstate_rows = []
    for row in all_fstate:
        metric_bot = row.get("bot_name")
        symbol = row.get("symbol")
        if (
            not isinstance(metric_bot, str)
            or metric_bot not in valid_fstate_bots
            or not isinstance(symbol, str)
            or not symbol.strip()
            or symbol != symbol.strip()
            or len(symbol) > 64
            or any(ord(char) < 32 or ord(char) == 127 for char in symbol)
            or not _futures_state_payload_valid(row)
        ):
            invalid_fstate_rows.append(row.get("rowid"))
    if invalid_fstate_rows:
        issues.append(_issue(
            "error", "invalid_futures_state_rows",
            f"futures_state has invalid identity rows: {invalid_fstate_rows}",
        ))

    for name in targets:
        meta = bot_meta[name]
        section = cfg.get(name) if isinstance(cfg.get(name), dict) else {}
        sim = _to_bool(section.get("SIMULATION"))
        if bot_name == name == "CROSS":
            try:
                sim = _parse_runtime_simulation(_find_simulation_value(_find_bot_section(cfg, name)))
            except ValueError:
                sim = None
            if type(sim) is not bool:
                issues.append(_issue("error", "cross_mode_unverified", "CROSS: verify the SIM/LIVE setting."))
                continue
        if sim is None:
            sim = True
        state_path = _state_path(str(meta.get("log_dir")), sim)
        raw, state_err = _load_state(state_path)
        if state_err:
            issues.append(_issue("error", "state_read",
                                 f"{name}: {state_path} unreadable: {state_err}"))
            continue
        issues.extend(_validate_state(name, raw, bool(meta.get("is_futures"))))

        other_path = _state_path_for_mode(str(meta.get("log_dir")), not sim)
        other_raw, other_err = _load_state(other_path)
        if other_err:
            issues.append(_issue("warn", "inactive_state_read",
                                 f"{name}: inactive mode state unreadable: {other_path}: {other_err}"))
        elif other_raw:
            mode = "SIM" if not sim else "LIVE"
            issues.append(_issue("error", "inactive_state_present",
                                 f"{name}: stale {mode} state exists while configured for {'SIM' if sim else 'LIVE'}: {other_path}"))

        bases = {str(s).split("/")[0].split(":")[0].upper()
                 for s in raw.keys()}
        claims = [
            r for r in all_claims
            if r.get("bot_name") == name
            and str(r.get("state") or "").strip().upper()
            not in {"CLOSED", "FLAT"}
        ]
        if name == "CROSS" and bot_name == "CROSS":
            has_mirror = any(row.get("bot_name") == ("CROSS (SIM)" if sim else "CROSS")
                             for row in all_fstate)
            issues.extend(_check_cross_risk_start(sim, recovery=bool(raw or claims or has_mirror)))
        try:
            from core.database import _strict_claim_extra_object
        except ImportError:
            _strict_claim_extra_object = None
        invalid_claim_bases = set()
        for row in claims:
            raw_state = row.get("state")
            raw_position_type = row.get("position_type")
            try:
                extra = (
                    _strict_claim_extra_object(row.get("extra_json"))
                    if _strict_claim_extra_object is not None
                    else None
                )
            except (TypeError, ValueError):
                extra = None
            if (
                _claim_exposure_values(row) is None
                or not isinstance(raw_state, str)
                or raw_state not in {"CLAIMING", "ADOPTING", "OPEN"}
                or not isinstance(raw_position_type, str)
                or raw_position_type
                not in {"SPOT", "FUTURES", "LONG", "SHORT"}
                or not _claim_metadata_valid(extra)
                or not _claim_terms_valid(row, raw_state)
            ):
                invalid_claim_bases.add(
                    str(row.get("symbol") or "")
                    .split("/")[0]
                    .split(":")[0]
                    .upper()
                )
        if invalid_claim_bases:
            issues.append(_issue(
                "error", "invalid_claim_rows",
                f"{name}: claims have invalid exposure: "
                f"{sorted(invalid_claim_bases)}",
            ))
        claim_bases = {str(r.get("symbol") or "").split("/")[0].split(":")[0].upper()
                       for r in claims}
        if sim and claims:
            issues.append(_issue("error", "sim_bot_has_live_claims",
                                 f"{name}: SIM but has live claim rows: {sorted(claim_bases)}"))
        elif not sim and claim_bases - bases:
            missing = []
            recoverable = []
            pending_release = []
            pending_cross_closes = []
            cross_close_bases = _cross_flat_claim_recovery_bases(claims) if name == "CROSS" else set()
            for r in claims:
                base = str(r.get("symbol") or "").split("/")[0].split(":")[0].upper()
                if base in bases:
                    continue
                state = str(r.get("state") or "").upper()
                exposure = _claim_exposure_values(r)
                valid_exposure = exposure is not None
                try:
                    from core.database import _strict_claim_extra_object

                    extra = _strict_claim_extra_object(r.get("extra_json"))
                except (ImportError, TypeError, ValueError):
                    extra = None
                valid_metadata = _claim_metadata_valid(extra)
                if (
                    valid_exposure
                    and valid_metadata
                    and extra.get("claim_release_pending") is True
                ):
                    pending_release.append(base)
                elif (
                    state in {"CLAIMING", "ADOPTING"}
                    and valid_metadata
                    and _is_exact_transient_placeholder(r, exposure)
                ):
                    recoverable.append(base)
                elif (
                    base in cross_close_bases and base not in invalid_claim_bases
                    and exposure is not None and exposure[1] > 0
                ):
                    pending_cross_closes.append(base)
                else:
                    missing.append(base)
            if pending_release:
                issues.append(_issue(
                    "warn", "pending_claim_release_without_state",
                    f"{name}: explicitly pending claim release(s) without "
                    f"JSON state: {sorted(set(pending_release))}; startup "
                    f"recovery will compare-and-delete exact marked rows"))
            if recoverable:
                issues.append(_issue(
                    "warn", "pending_claims_without_state",
                    f"{name}: pending claim(s) without JSON state: "
                    f"{sorted(set(recoverable))}; startup reconciliation will resync/adopt"))
            if pending_cross_closes:
                issues.append(_issue(
                    "warn", "cross_close_recovery_without_state",
                    "CROSS: close accounting pending from SQL claims without JSON state: "
                    f"{sorted(set(pending_cross_closes))}; startup reconciliation will verify the close"))
            if missing:
                issues.append(_issue("error", "stale_claims",
                                     f"{name}: claims without state rows: {sorted(set(missing))}"))

        if not sim and claims_readable and bases - claim_bases:
            issues.append(_issue(
                "error",
                "live_json_state_without_claim",
                f"{name}: LIVE JSON state without claim rows: "
                f"{sorted(bases - claim_bases)}",
            ))

        if meta.get("is_futures"):
            current_fstate_bot = f"{name} (SIM)" if sim else name
            inactive_fstate_bot = name if sim else f"{name} (SIM)"
            f_rows = [
                r for r in all_fstate
                if r.get("bot_name") == current_fstate_bot
            ]
            inactive_f_rows = [
                r for r in all_fstate
                if r.get("bot_name") == inactive_fstate_bot
            ]
            if inactive_f_rows:
                inactive_bases = {
                    str(r.get("symbol") or "").split("/")[0]
                    .split(":")[0].upper()
                    for r in inactive_f_rows
                }
                inactive_mode = "LIVE" if sim else "SIM"
                issues.append(_issue(
                    "error",
                    "inactive_futures_state_present",
                    f"{name}: inactive {inactive_mode} futures_state rows "
                    f"exist while configured for {'SIM' if sim else 'LIVE'}: "
                    f"{sorted(inactive_bases)}",
                ))
            f_bases = {str(r.get("symbol") or "").split("/")[0].split(":")[0].upper()
                       for r in f_rows}
            if f_bases - bases:
                issues.append(_issue("warn", "stale_futures_state",
                                     f"{name}: futures_state rows not in JSON state: {sorted(f_bases - bases)}"))
            raw_by_base = {
                str(symbol).split("/")[0].split(":")[0].upper(): row
                for symbol, row in raw.items()
                if isinstance(row, dict)
            }
            mismatched_generations = set()
            for row in f_rows:
                base = str(row.get("symbol") or "").split("/")[0].split(":")[0].upper()
                local_row = raw_by_base.get(base)
                if local_row is None:
                    continue
                local_entry_id = _causal_entry_id_or_none(
                    local_row.get("entry_id")
                )
                dashboard_entry_id = _causal_entry_id_or_none(
                    row.get("entry_id")
                )
                if (
                    local_entry_id is not None
                    and dashboard_entry_id != local_entry_id
                ):
                    mismatched_generations.add(base)
            if mismatched_generations:
                issues.append(_issue(
                    "warn",
                    "stale_futures_state_generation",
                    f"{name}: futures_state generation differs from JSON "
                    f"state: {sorted(mismatched_generations)}; startup will "
                    "remove the stale dashboard generation",
                ))
    return issues


def run_pre_start_checks(bot_name: str | None = None,
                         *,
                         cleanup: bool = False,
                         expected_simulation: bool | None = None) -> list[CheckIssue]:
    from launcher.config.settings import BOT_META

    issues: list[CheckIssue] = []
    cfg, cfg_issues = _read_config()
    issues.extend(cfg_issues)
    issues.extend(_check_manifest())
    issues.extend(_check_database_integrity())
    if bot_name and bot_name not in BOT_META:
        issues.append(_issue("error", "unknown_bot", f"unknown bot: {bot_name}"))
        return issues
    if not cfg_issues:
        if expected_simulation is not None:
            try:
                section = _find_bot_section(cfg, bot_name) if bot_name is not None else {}
                mode = _parse_runtime_simulation(_find_simulation_value(section))
            except ValueError:
                mode = None
            if mode is not expected_simulation:
                issues.append(_issue(
                    "error", "start_mode_changed",
                    f"{bot_name}: stored SIM/LIVE mode differs from the launcher start request",
                ))
        issues.extend(_check_config(bot_name, cfg, BOT_META))
        issues.extend(_check_state_and_claims(bot_name, cfg, BOT_META))
    for name in ([bot_name] if bot_name else list(BOT_META)):
        if name:
            meta = BOT_META[name]
            issues.extend(_check_module(name, meta))
            issues.extend(_check_runtime(name, meta, cleanup=cleanup))
    return issues


def has_errors(issues: Iterable[CheckIssue]) -> bool:
    return any(i.severity == "error" for i in issues)


def format_issues(issues: Iterable[CheckIssue]) -> list[str]:
    return [f"{i.severity.upper()} {i.code}: {i.message}" for i in issues]


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    bot_name = argv[0].upper() if argv else None
    issues = run_pre_start_checks(bot_name)
    build = get_build_info()
    print(f"Build: {build.get('build_id', 'unknown')} ({build.get('source', 'fallback')})")
    if not issues:
        print("Pre-start check: OK")
        return 0
    for line in format_issues(issues):
        print(line)
    return 1 if has_errors(issues) else 0


if __name__ == "__main__":
    raise SystemExit(main())
