"""Git updater for installed Obsidian releases.

The updater never contains credentials. Users configure the official repository in
``config/update_config.json`` or via environment variables:

  OBSIDIAN_UPDATE_REPO_URL=https://github.com/Chap0815/ObsidianTerminal.git
  OBSIDIAN_UPDATE_BRANCH=main

It refuses to update while bot processes are still alive and preserves local
runtime/user files (.env, bot_config.json, prompt edits, logs/data).
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import tokenize
import uuid
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent
_ISOLATED_NATIVE_IMPORT_SMOKE = r"""
import os
import sys

if os.environ.get('SSLKEYLOGFILE'):
    raise RuntimeError('TLS key logging must be disabled before native imports')

if os.name == 'nt':
    # Imports run inside the deep recovery workspace before the runtime is moved.
    def extended_path(path):
        if not os.path.isabs(path) or path.startswith(('\\\\?\\', '\\\\.\\')):
            return path
        path = os.path.normpath(path)
        if path.startswith('\\\\'):
            return '\\\\?\\UNC\\' + path[2:]
        return '\\\\?\\' + path

    sys.path[:] = [extended_path(path) for path in sys.path]

import aiohttp
import ccxt.pro
import portalocker
"""
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bot_utils.subprocess_capture import (  # noqa: E402
    cim_inventory_count, process_inventory_wrapper_python, run_bounded_capture,
)
from trading.file_paths import io_path  # noqa: E402

try:
    from tools.ensure_git import find_git
    from tools.release_requirements import (
        REQUIRED_RELEASE_ITEMS,
        UPDATE_SMOKE_FILES,
        UPDATE_SMOKE_SOURCE_MAX_BYTES,
        UPDATE_SMOKE_SOURCE_MAX_BYTES_BY_PATH,
    )
    from tools.update_deploy_manifest import (
        PROTECTED_LOCAL_CONFIG_SUFFIXES as PROTECTED_LOCAL_CONFIG_SUFFIXES,
        _is_private_local_config_rel,
        _is_rotated_log_rel,
    )
except ModuleNotFoundError:
    from ensure_git import find_git
    from release_requirements import (
        REQUIRED_RELEASE_ITEMS,
        UPDATE_SMOKE_FILES,
        UPDATE_SMOKE_SOURCE_MAX_BYTES,
        UPDATE_SMOKE_SOURCE_MAX_BYTES_BY_PATH,
    )
    from update_deploy_manifest import (
        PROTECTED_LOCAL_CONFIG_SUFFIXES as PROTECTED_LOCAL_CONFIG_SUFFIXES,
        _is_private_local_config_rel,
        _is_rotated_log_rel,
    )

from update_barrier import (  # noqa: E402 - root bootstrap above
    exclusive_install_presence,
    update_lifecycle_lock,
    update_marker_exists,
)
from launcher.tool_processes import (  # noqa: E402 - root bootstrap above
    argv_has_absolute_tool_script,
    argv_has_root_tool_script,
    commandline_has_absolute_tool_script,
    commandline_has_tool_root_marker,
    commandline_has_root_tool_script,
    tool_module_from_argv,
    tool_module_from_commandline,
)

CONFIG_PATH = ROOT / "config" / "update_config.json"
CONFIG_EXAMPLE_PATH = ROOT / "config" / "update_config.example.json"
PINNED_KNOWN_HOSTS_PATH = ROOT / "config" / "github_known_hosts"
RUNTIME_KNOWN_HOSTS_PATH = Path.home() / ".ssh" / "obsidian_github_known_hosts"
BACKUP_ROOT = ROOT / "backups"
BACKUP_KEEP = 5
PROTECTED_FILES = [
    ".env",
    "bot_config.json",
    "bot_config.json.lock",
    "config/update_config.json",
    "prompts/spot.txt",
    "prompts/futures.txt",
]
PROTECTED_FILE_SET = {Path(rel).as_posix() for rel in PROTECTED_FILES}
PROTECTED_FILE_SET_LOWER = {rel.lower() for rel in PROTECTED_FILE_SET}
PROTECTED_DIRS = {"data", "logs", "backups", ".venv", "python", "prompts"}
PROTECTED_DIR_SET_LOWER = {name.lower() for name in PROTECTED_DIRS}
_CIM_SCAN_TIMEOUT_SEC = 8
_CIM_SCAN_MAX_OUTPUT_BYTES = 256 * 1024
_CIM_SCAN_ATTEMPTS = 2
CODE_DIRS = {
    "bots", "bot_utils", "config", "core", "launcher", "llm_slots",
    "news", "tools", "trading",
}
LIVE_STATUSES = {"starting", "started", "ready", "running", "degraded"}
UPDATE_MARKER = ROOT / ".update_in_progress"
UPDATE_SYNC_PATH = ROOT / ".update_synced.json"
UPDATE_STATUS_PATH = ROOT / "logs" / "update_status.json"
UPDATE_STATUS_JSON_MAX_BYTES = 1024 * 1024
UPDATE_CONFIG_JSON_MAX_BYTES = 1024 * 1024
UPDATE_MARKER_MAX_BYTES = 64 * 1024
DEPLOY_MANIFEST_JSON_MAX_BYTES = 4 * 1024 * 1024
GIT_SCALAR_OUTPUT_MAX_BYTES = 64 * 1024
GIT_PATH_LIST_MAX_OUTPUT_BYTES = 4 * 1024 * 1024
APP_SNAPSHOT_MANIFEST_MAX_BYTES = 4 * 1024 * 1024
RUNTIME_SNAPSHOT_MANIFEST_MAX_BYTES = 32 * 1024 * 1024
RUNTIME_STATUS_FALLBACK_JSON_MAX_BYTES = 2 * 1024 * 1024
PINNED_KNOWN_HOSTS_MAX_BYTES = 16 * 1024
PINNED_KNOWN_HOSTS_SHA256 = (
    "ba69972348dbe13a16aaeed854523c8c78bdeb0e04cbcc13c5fadf8e820cecdf"
)
REQUIREMENTS_LOCK_MAX_BYTES = 1024 * 1024
SMOKE_FILES = UPDATE_SMOKE_FILES
BLOCKED_TRACKED_PREFIXES = ("data/", "logs/", "backups/")
SNAPSHOT_COMPLETE = ".snapshot_complete"
RUNTIME_SNAPSHOT_COMPLETE_SUFFIX = ".runtime_snapshot_complete"
BRANCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/+,-]{0,127}$")
GIT_OBJECT_ID_RE = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
UPDATE_FORBIDDEN_PREFIXES = (
    ".agents/",
    ".claude/",
    ".codex/",
    ".git/",
    ".pytest_cache/",
    ".pytest_tmp_review/",
    "__pycache__/",
    "data/",
    "logs/",
    "backups/",
    "docs/",
    "installer/",
    "tests/",
    "optimizer_results/",
    "research_kitraining/",
    "research_run2/",
    "BOT ADDITIONAL/",
)
WINDOWS_RESERVED_NAMES = {
    "con", "prn", "aux", "nul",
    *(f"com{i}" for i in range(1, 10)),
    *(f"lpt{i}" for i in range(1, 10)),
}


@dataclass(frozen=True)
class _UpdateMarkerClaim:
    owner: str
    created: bool
    original: bytes | None = None


UPDATE_FORBIDDEN_NAMES = {
    ".env",
    ".gitignore",
    "bot_config.json",
    "bot_config.json.lock",
    "pytest.ini",
    "structured.jsonl",
    "TODO.md",
    "README_GITHUB.md",
}
UPDATE_FORBIDDEN_SUFFIXES = {
    ".db",
    ".db-shm",
    ".db-wal",
    ".exe",
    ".jsonl",
    ".key",
    ".log",
    ".pem",
    ".pyc",
    ".pyo",
    ".sqlite",
    ".sqlite-shm",
    ".sqlite-wal",
    ".sqlite3",
    ".sqlite3-shm",
    ".sqlite3-wal",
}


def _normalize_update_rel(rel: Any) -> str | None:
    raw = str(rel or "").replace("\\", "/")
    if raw != raw.strip():
        return None
    rel_posix = raw.strip()
    if not rel_posix or "\x00" in rel_posix:
        return None
    if rel_posix.startswith("/") or rel_posix.startswith("//"):
        return None
    if re.match(r"^[A-Za-z]:", rel_posix):
        return None
    parts = rel_posix.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        return None
    for part in parts:
        if part != part.strip() or part.endswith((".", " ")) or ":" in part:
            return None
        stem = part.split(".", 1)[0].lower()
        if stem in WINDOWS_RESERVED_NAMES:
            return None
    return "/".join(parts)


def _windows_manifest_target_key(rel: str) -> str:
    """Canonical identity for paths installed on the Windows runtime."""
    return rel.replace("\\", "/").casefold()


def _redact_text(value: Any) -> str:
    try:
        from core.logger import redact
        return redact(str(value))
    except Exception:
        text = str(value)
        text = re.sub(
            r"((?:authorization|proxy-authorization)\s*[:=]\s*bearer\s+)"
            r"([A-Za-z0-9._~+/=\-]{8,})",
            r"\1***REDACTED***", text, flags=re.IGNORECASE)
        text = re.sub(
            r"(api[_-]?key|secret|passphrase|password|token)"
            r"(['\"]?\s*[:=]\s*['\"]?)([^\s'\"&,}]{6,})",
            r"\1\2***REDACTED***", text, flags=re.IGNORECASE)
        text = re.sub(r"(://[^:/\s]+:)([^@/\s]{3,})(@)",
                      r"\1***REDACTED***\3", text)
        return text


def _redact_obj(value: Any) -> Any:
    if isinstance(value, str):
        return _redact_text(value)
    if isinstance(value, dict):
        return {k: _redact_obj(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact_obj(v) for v in value]
    return value


def _print(msg: str) -> None:
    print(_redact_text(msg), flush=True)


def _sync_directory(path: Path) -> None:
    """Durably publish a replaced updater file in its parent directory."""
    directory = path.resolve(strict=True)
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.LPVOID,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        create_file.restype = wintypes.HANDLE
        flush_file_buffers = kernel32.FlushFileBuffers
        flush_file_buffers.argtypes = [wintypes.HANDLE]
        flush_file_buffers.restype = wintypes.BOOL
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL

        handle = create_file(
            str(directory),
            0x40000000,  # GENERIC_WRITE
            0x00000007,  # FILE_SHARE_READ | WRITE | DELETE
            None,
            3,  # OPEN_EXISTING
            0x02000000,  # FILE_FLAG_BACKUP_SEMANTICS
            None,
        )
        invalid_handle = ctypes.c_void_p(-1).value
        if not handle or int(handle) == invalid_handle:
            raise ctypes.WinError(ctypes.get_last_error())
        primary_error: BaseException | None = None
        try:
            if not flush_file_buffers(handle):
                raise ctypes.WinError(ctypes.get_last_error())
        except BaseException as exc:
            primary_error = exc
            raise
        finally:
            close_error: BaseException | None = None
            try:
                if not close_handle(handle):
                    close_error = ctypes.WinError(ctypes.get_last_error())
            except BaseException as exc:
                close_error = exc
            if close_error is not None:
                if primary_error is None:
                    raise close_error
                try:
                    primary_error.add_note(
                        "close updater directory after sync failure: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        return

    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    directory_fd = os.open(str(directory), flags)
    primary_error: BaseException | None = None
    try:
        os.fsync(directory_fd)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            os.close(directory_fd)
        except BaseException as close_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "updater directory close failed: "
                    f"{type(close_error).__name__}: {close_error}"
                )
            except BaseException:
                pass


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = text.encode("utf-8")
    tmp = path.with_name(
        f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    )
    tmp_owned = False
    tmp_identity: tuple[int, int] | None = None
    primary_error: BaseException | None = None
    try:
        handle = tmp.open("xb")
        tmp_owned = True
        write_primary: BaseException | None = None
        try:
            tmp_stat = os.fstat(handle.fileno())
            if not stat.S_ISREG(tmp_stat.st_mode):
                raise ValueError("updater temporary must be a regular file")
            tmp_identity = (tmp_stat.st_dev, tmp_stat.st_ino)
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException as exc:
            write_primary = exc
            raise
        finally:
            try:
                handle.close()
            except BaseException as close_error:
                if write_primary is None:
                    raise
                try:
                    write_primary.add_note(
                        "close updater temporary after write failure: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        os.replace(tmp, path)
        tmp_owned = False
        _sync_directory(path.parent)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        cleanup_error: BaseException | None = None
        same_generation = False
        if tmp_owned and tmp_identity is not None:
            try:
                current = tmp.stat(follow_symlinks=False)
                same_generation = (
                    stat.S_ISREG(current.st_mode)
                    and not tmp.is_symlink()
                    and (current.st_dev, current.st_ino) == tmp_identity
                )
            except FileNotFoundError:
                pass
            except BaseException as exc:
                cleanup_error = exc
        if same_generation:
            try:
                tmp.unlink()
            except FileNotFoundError:
                pass
            except BaseException as exc:
                cleanup_error = exc
        if cleanup_error is not None:
            if primary_error is None:
                raise cleanup_error
            try:
                primary_error.add_note(
                    "updater owned temporary cleanup failed: "
                    f"{type(cleanup_error).__name__}: {cleanup_error}"
                )
            except BaseException:
                pass


def _write_update_status(
    status: str,
    message: str = "",
    *,
    returncode: int | None = None,
    **fields: Any,
) -> None:
    try:
        previous = _read_bounded_json_file(
            UPDATE_STATUS_PATH,
            UPDATE_STATUS_JSON_MAX_BYTES,
            "update status JSON",
            encoding="utf-8-sig",
        )
        if not isinstance(previous, dict):
            previous = {}
    except Exception:
        previous = {}
    payload: dict[str, Any] = {
        "status": status,
        "message": _redact_text(message)[:1200],
    }
    payload.update({k: _redact_obj(v) for k, v in fields.items() if v is not None})
    previous_running = previous.get("status") == "running"
    if previous_running:
        for key in ("remote", "branch"):
            if key not in payload and previous.get(key) is not None:
                payload[key] = _redact_obj(previous[key])
    now = datetime.now().isoformat(timespec="seconds")
    previous_started = str(previous.get("started_at") or "").strip()[:64]
    if status == "running":
        payload["started_at"] = (
            previous_started if previous_running and previous_started else now
        )
    else:
        if previous_running and previous_started:
            payload["started_at"] = previous_started
        payload["finished_at"] = now
    payload["updated_at"] = now
    if returncode is not None:
        payload["returncode"] = returncode
    try:
        _atomic_write_text(UPDATE_STATUS_PATH, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    except Exception:
        pass


def _write_sync_marker(repo_url: str, branch: str) -> None:
    try:
        git = _git()
        local = _run(
            [git, "rev-parse", "HEAD"],
            check=False,
            max_output_bytes=GIT_SCALAR_OUTPUT_MAX_BYTES,
        )
        commit = (local.stdout or "").strip() if local.returncode == 0 else ""
        if GIT_OBJECT_ID_RE.fullmatch(commit) is None:
            return
        payload = {
            "repo": _redact_repo_url(repo_url),
            "branch": branch,
            "commit": commit,
            "synced_at": datetime.now().isoformat(timespec="seconds"),
        }
        _atomic_write_text(UPDATE_SYNC_PATH, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    except Exception:
        pass


def _rmtree(path: Path) -> None:
    def _make_writable(func, target, exc_info):
        try:
            os.chmod(target, stat.S_IWRITE)
            func(target)
        except Exception:
            raise exc_info[1]

    if not path.exists():
        return
    shutil.rmtree(io_path(path), onerror=_make_writable)


def _ssh_path(path: Path) -> str:
    return path.resolve().as_posix()


def _quote_ssh_value(value: str) -> str:
    return f'"{value}"' if any(ch.isspace() for ch in value) else value


def _runtime_known_hosts() -> Path:
    """Copy pinned GitHub host keys to a user path without app-dir spaces."""
    fallback = (
        "github.com ssh-ed25519 "
        "AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl\n"
        "[ssh.github.com]:443 ssh-ed25519 "
        "AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl\n"
    )
    try:
        raw = _read_bounded_file_bytes(
            PINNED_KNOWN_HOSTS_PATH,
            PINNED_KNOWN_HOSTS_MAX_BYTES,
            "pinned known-hosts file",
        )
        if hashlib.sha256(raw).hexdigest() != PINNED_KNOWN_HOSTS_SHA256:
            raise ValueError("pinned known-hosts file hash mismatch")
        text = raw.decode("utf-8-sig")
    except Exception:
        text = fallback
    if "[ssh.github.com]:443" not in text:
        text = text.rstrip() + "\n" + fallback
    RUNTIME_KNOWN_HOSTS_PATH.parent.mkdir(parents=True, exist_ok=True)
    RUNTIME_KNOWN_HOSTS_PATH.write_text(
        text.replace("\r\n", "\n").replace("\r", "\n"),
        encoding="utf-8",
        newline="\n",
    )
    return RUNTIME_KNOWN_HOSTS_PATH


def _ssh_command() -> str:
    key = Path.home() / ".ssh" / "obsidian_update_ed25519"
    known_hosts = _runtime_known_hosts()
    base = (
        "ssh -o BatchMode=yes -o StrictHostKeyChecking=yes "
        f"-o UserKnownHostsFile={_quote_ssh_value(_ssh_path(known_hosts))}"
    )
    if key.exists():
        base += f" -i {_quote_ssh_value(_ssh_path(key))} -o IdentitiesOnly=yes"
    return base


def _redact_repo_url(repo: str) -> str:
    text = str(repo or "").strip()
    if "://" not in text:
        return text
    try:
        parsed = urlparse(text)
        if parsed.username or parsed.password:
            host = parsed.hostname or ""
            port = f":{parsed.port}" if parsed.port else ""
            return f"{parsed.scheme}://***@{host}{port}{parsed.path}"
    except Exception:
        pass
    return text


def _hidden_kwargs() -> dict:
    if sys.platform != "win32":
        return {}
    startupinfo = subprocess.STARTUPINFO()
    startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startupinfo.wShowWindow = subprocess.SW_HIDE
    return {
        "creationflags": subprocess.CREATE_NO_WINDOW,
        "startupinfo": startupinfo,
    }


_BOUNDED_STDOUT_OMISSION_RE = re.compile(
    r"^\[\.\.\. (?:\d+ earlier|undecodable) output bytes omitted \.\.\.\]\n"
)


def _run(
    cmd: list[str],
    *,
    cwd: Path = ROOT,
    check: bool = True,
    timeout: int = 120,
    max_output_bytes: int | None = None,
    git_index: Path | None = None,
) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    env["GIT_SSH_COMMAND"] = _ssh_command()
    if git_index is not None:
        env["GIT_INDEX_FILE"] = str(git_index)
    if max_output_bytes is None:
        r = subprocess.run(
            cmd, cwd=str(cwd), text=True, capture_output=True, env=env,
            timeout=timeout, **_hidden_kwargs()
        )
    else:
        r = run_bounded_capture(
            cmd,
            cwd=str(cwd),
            timeout=timeout,
            max_output_bytes=max_output_bytes,
            wrapper_python=sys.executable,
            env=env,
            **_hidden_kwargs(),
        )
        if _BOUNDED_STDOUT_OMISSION_RE.match(r.stdout or ""):
            cmd_str = _redact_text(" ".join(cmd))
            raise RuntimeError(
                f"command stdout exceeded capture limit: {cmd_str}"
            )
    if check and r.returncode != 0:
        out = _redact_text((r.stdout or "").strip())
        err = _redact_text((r.stderr or "").strip())
        cmd_str = _redact_text(" ".join(cmd))
        raise RuntimeError(
            f"command failed ({r.returncode}): {cmd_str}"
            + (f"\nSTDOUT:\n{out}" if out else "")
            + (f"\nSTDERR:\n{err}" if err else "")
        )
    return r


def _git() -> str:
    exe = find_git()
    if exe:
        return exe
    raise RuntimeError("Git wurde nicht gefunden. Bitte Git for Windows installieren.")


def is_valid_git_worktree(
    cwd: Path = ROOT,
    *,
    raise_on_error: bool = False,
) -> bool:
    """Return True only when ``cwd`` is exactly the app Git worktree root."""
    try:
        r = _run([_git(), "rev-parse", "--is-inside-work-tree"],
                 cwd=cwd, check=False)
        if r.returncode != 0 or (r.stdout or "").strip().lower() != "true":
            return False
        top = _run([_git(), "rev-parse", "--show-toplevel"],
                   cwd=cwd, check=False)
        if top.returncode != 0:
            return False
        return Path((top.stdout or "").strip()).resolve() == cwd.resolve()
    except Exception:
        if raise_on_error:
            raise
        return False


def _load_update_config() -> tuple[str, str]:
    repo = os.getenv("OBSIDIAN_UPDATE_REPO_URL", "").strip()
    env_branch = os.getenv("OBSIDIAN_UPDATE_BRANCH", "").strip()
    branch = env_branch or "main"
    if CONFIG_PATH.exists():
        try:
            data = _read_bounded_json_file(
                CONFIG_PATH,
                UPDATE_CONFIG_JSON_MAX_BYTES,
                "update config",
                encoding="utf-8-sig",
            )
            repo = repo or str(data.get("repo_url") or "").strip()
            branch = env_branch or str(data.get("branch") or branch or "main").strip()
        except Exception as exc:
            raise RuntimeError(f"{CONFIG_PATH.relative_to(ROOT)} ist nicht lesbar: {exc}") from exc
    if not repo and is_valid_git_worktree(ROOT):
        r = _run(
            [_git(), "remote", "get-url", "origin"],
            check=False,
            max_output_bytes=GIT_SCALAR_OUTPUT_MAX_BYTES,
        )
        if r.returncode == 0:
            repo = (r.stdout or "").strip()
    if not repo:
        raise RuntimeError(
            "Kein Update-Repo konfiguriert. Lege config/update_config.json "
            "aus config/update_config.example.json an oder setze OBSIDIAN_UPDATE_REPO_URL."
        )
    if not _is_allowed_repo_url(repo):
        raise RuntimeError(
            "Update-Repo nicht erlaubt. Erwartet wird das offizielle ObsidianTerminal-Repo "
            "ueber HTTPS oder SSH."
        )
    if repo.startswith("http://"):
        raise RuntimeError(
            "Unsichere Update-URL. Kein HTTP verwenden. "
            "Nutze SSH Deploy Key, z.B. ssh://git@ssh.github.com:443/Chap0815/ObsidianTerminal.git."
        )
    if not _is_valid_branch_name(branch):
        raise RuntimeError(
            "Update-Branch ist ungueltig. Erlaubt sind nur normale Git-Branch-Namen "
            "aus Buchstaben, Zahlen, Punkt, Unterstrich, Bindestrich und Slash."
        )
    return repo, branch or "main"


def _file_snapshot_signature(value: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        value.st_dev,
        value.st_ino,
        value.st_size,
        value.st_mtime_ns,
        value.st_ctime_ns,
    )


def _read_bounded_file_bytes(path: Path, max_bytes: int, label: str) -> bytes:
    with open(path, "rb") as stream:
        before = os.fstat(stream.fileno())
        raw = stream.read(max_bytes + 1)
        after = os.fstat(stream.fileno())
    with open(path, "rb") as verify_stream:
        verify_before = os.fstat(verify_stream.fileno())
        verify_raw = verify_stream.read(max_bytes + 1)
        verify_after = os.fstat(verify_stream.fileno())
    if (
        _file_snapshot_signature(before) != _file_snapshot_signature(after)
        or _file_snapshot_signature(verify_before)
        != _file_snapshot_signature(verify_after)
        or _file_snapshot_signature(before) != _file_snapshot_signature(verify_before)
        or raw != verify_raw
        or (before.st_size <= max_bytes and len(raw) != before.st_size)
        or (
            verify_before.st_size <= max_bytes
            and len(verify_raw) != verify_before.st_size
        )
    ):
        raise OSError(f"{label} changed during bounded read")
    if len(raw) > max_bytes:
        raise ValueError(f"{label} exceeds size limit")
    return raw


def _reject_json_constant(value: str):
    raise ValueError(f"non-finite JSON constant is not allowed: {value}")


def _json_object_without_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _loads_bounded_json_text(text: str, max_bytes: int, label: str):
    if not isinstance(text, str):
        raise ValueError(f"{label} is not text")
    if len(text.encode("utf-8")) > max_bytes:
        raise ValueError(f"{label} exceeds size limit")
    return json.loads(
        text,
        parse_constant=_reject_json_constant,
        object_pairs_hook=_json_object_without_duplicate_keys,
    )


def _read_bounded_json_file(
    path: Path,
    max_bytes: int,
    label: str,
    *,
    encoding: str,
):
    return json.loads(
        _read_bounded_file_bytes(path, max_bytes, label).decode(encoding),
        parse_constant=_reject_json_constant,
        object_pairs_hook=_json_object_without_duplicate_keys,
    )


def _is_valid_branch_name(branch: str) -> bool:
    text = str(branch or "").strip()
    if text == "HEAD":
        return False
    if not BRANCH_RE.fullmatch(text):
        return False
    if text.endswith((".", "/")):
        return False
    if ".." in text or "//" in text or "@{" in text:
        return False
    for part in text.split("/"):
        if not part or part.startswith(".") or part.endswith(".lock"):
            return False
    return True


def _set_origin_url(git: str, repo_url: str) -> None:
    r = _run([git, "remote", "set-url", "origin", repo_url], check=False)
    if r.returncode == 0:
        return
    add = _run([git, "remote", "add", "origin", repo_url], check=False)
    if add.returncode != 0:
        detail = (add.stderr or add.stdout or r.stderr or r.stdout or "origin remote update failed").strip()
        raise RuntimeError(f"Git origin konnte nicht gesetzt werden: {detail}")


def _remote_head(repo_url: str, branch: str) -> str:
    expected_ref = f"refs/heads/{branch}"
    try:
        r = _run(
            [_git(), "ls-remote", repo_url, expected_ref],
            check=False,
            timeout=30,
            max_output_bytes=GIT_SCALAR_OUTPUT_MAX_BYTES,
        )
        lines = (r.stdout or "").splitlines()
        if r.returncode == 0 and len(lines) == 1:
            fields = lines[0].split()
            if (
                len(fields) == 2
                and GIT_OBJECT_ID_RE.fullmatch(fields[0]) is not None
                and fields[1] == expected_ref
            ):
                return fields[0]
    except Exception:
        pass
    return ""


def _is_allowed_repo_url(repo: str) -> bool:
    text = repo.strip()
    if text in {
        "git@github.com:Chap0815/ObsidianTerminal.git",
        "https://github.com/Chap0815/ObsidianTerminal.git",
    }:
        return True
    if text.startswith("ssh://"):
        try:
            parsed = urlparse(text)
            host = (parsed.hostname or "").lower()
            port = parsed.port
        except ValueError:
            return False
        if parsed.password or parsed.username != "git" or parsed.query or parsed.fragment:
            return False
        path = parsed.path.strip("/")
        if host == "ssh.github.com" and port == 443 and path == "Chap0815/ObsidianTerminal.git":
            return True
        if host == "github.com" and port in (None, 22) and path == "Chap0815/ObsidianTerminal.git":
            return True
    return False


def _pid_alive(pid: int) -> bool:
    try:
        from core.process_identity import pid_alive
        return pid_alive(pid)
    except Exception:
        return False


def _read_runtime_status_fallback(path: Path) -> dict[str, Any]:
    data = _read_bounded_json_file(
        path,
        RUNTIME_STATUS_FALLBACK_JSON_MAX_BYTES,
        "runtime status fallback",
        encoding="utf-8-sig",
    )
    if not isinstance(data, dict):
        raise ValueError("runtime status fallback root must be an object")
    return data


def _runtime_pid(value: Any) -> int | None:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value <= 0
        or value > 0xFFFFFFFF
    ):
        return None
    return value


def _running_bots() -> list[str]:
    out: list[str] = []
    logs = ROOT / "logs"
    seen_pids: set[int] = set()
    if logs.exists():
        try:
            from core.runtime_status import read_runtime_status_with_path
        except Exception:
            read_runtime_status_with_path = None
        for path in logs.glob("*/runtime_status.json"):
            try:
                status_path = path
                if read_runtime_status_with_path is not None:
                    data, status_path = read_runtime_status_with_path(path.parent)
                else:
                    data = _read_runtime_status_fallback(path)
            except Exception:
                continue
            try:
                if status_path and time.time() - status_path.stat().st_mtime > 300:
                    continue
            except Exception:
                continue
            status = str(data.get("status") or "").lower()
            pid = _runtime_pid(data.get("pid"))
            if pid is None:
                continue
            bot = str(data.get("bot") or path.parent.name).upper()
            try:
                from core.process_identity import pid_matches_bot
                matches_bot = pid_matches_bot(pid, bot)
            except Exception:
                matches_bot = False
            if status in LIVE_STATUSES and matches_bot:
                seen_pids.add(pid)
                out.append(f"{bot} (pid {pid}, status {status})")
        for path in logs.glob("*/runtime_status.fallback.json"):
            if (path.parent / "runtime_status.json").exists():
                continue
            try:
                status_path = path
                if read_runtime_status_with_path is not None:
                    data, status_path = read_runtime_status_with_path(path.parent)
                else:
                    data = _read_runtime_status_fallback(path)
            except Exception:
                continue
            try:
                if status_path and time.time() - status_path.stat().st_mtime > 300:
                    continue
            except Exception:
                continue
            status = str(data.get("status") or "").lower()
            pid = _runtime_pid(data.get("pid"))
            if pid is None:
                continue
            bot = str(data.get("bot") or path.parent.name).upper()
            try:
                from core.process_identity import pid_matches_bot
                matches_bot = pid_matches_bot(pid, bot)
            except Exception:
                matches_bot = False
            if status in LIVE_STATUSES and matches_bot:
                seen_pids.add(pid)
                out.append(f"{bot} (pid {pid}, status {status})")
    for item in _scan_preserving_confirmed(_running_bot_processes, out, merge_complete=False):
        try:
            marker = "pid "
            pid_text = item.split(marker, 1)[1].split(")", 1)[0] if marker in item else ""
            pid = int(pid_text)
        except Exception:
            pid = 0
        if pid and pid in seen_pids:
            continue
        out.append(item)
    return out


def _running_bot_processes() -> list[str]:
    try:
        import psutil  # type: ignore
    except Exception:
        return _running_bot_processes_via_cim()
    current = os.getpid()
    from launcher.config.settings import BOT_META
    from core.process_identity import bot_process_scope
    out: list[str] = []
    scan_incomplete = False
    saw_current_pid = False
    try:
        processes = psutil.process_iter(["pid", "name", "exe", "cmdline", "cwd"])
        for proc in processes:
            try:
                pid = int(proc.info.get("pid") or 0)
                if pid == current:
                    saw_current_pid = True
                    continue
                if pid < 0:
                    scan_incomplete = True
                    continue
                if pid == 0:
                    continue
                raw_name = proc.info.get("name")
                raw_exe = proc.info.get("exe")
                raw_cmdline = proc.info.get("cmdline")
                raw_cwd = proc.info.get("cwd")
                name = str(raw_name or "").lower()
                exe_name = Path(str(raw_exe or "")).name.lower()
                cmd_exe_name = ""
                if isinstance(raw_cmdline, (list, tuple)) and raw_cmdline:
                    cmd_exe_name = Path(str(raw_cmdline[0])).name.lower()
                python_like = bool(
                    re.fullmatch(r"python(?:w|[0-9.]*)?\.exe", name)
                    or re.fullmatch(
                        r"python(?:w|[0-9.]*)?\.exe", exe_name
                    )
                    or re.fullmatch(
                        r"python(?:w|[0-9.]*)?\.exe", cmd_exe_name
                    )
                )
                if not isinstance(raw_cmdline, (list, tuple)):
                    if python_like or not (name or exe_name):
                        scan_incomplete = True
                    continue
                if not raw_cmdline and python_like:
                    scan_incomplete = True
                    continue
                scope = bot_process_scope(raw_cmdline, ROOT, BOT_META, raw_cwd)
            except Exception:
                scan_incomplete = True
                continue
            if python_like and scope == "unknown":
                scan_incomplete = True
                continue
            if python_like and scope == "root":
                out.append(f"bot process (pid {pid})")
    except Exception:
        scan_incomplete = True
    if not saw_current_pid:
        scan_incomplete = True
    if scan_incomplete:
        return _scan_preserving_confirmed(_running_bot_processes_via_cim, out)
    return out


class IncompleteRuntimeProcessScan(RuntimeError):
    """An inventory has unreadable processes or an interrupted check with confirmed actors."""

    def __init__(self, message, *, confirmed=()):
        super().__init__(message)
        self.confirmed = tuple(confirmed)


def _scan_preserving_confirmed(scan, confirmed, *, merge_complete=True):
    """Keep positive runtime evidence even when the fallback is incomplete."""
    try:
        result = scan()
    except IncompleteRuntimeProcessScan as exc:
        exc.confirmed = tuple(dict.fromkeys((*confirmed, *exc.confirmed)))
        raise
    except RuntimeError as exc:
        if not confirmed:
            raise
        raise IncompleteRuntimeProcessScan(str(exc), confirmed=confirmed) from exc
    if merge_complete and confirmed:
        return list(dict.fromkeys((*confirmed, *result)))
    return result


def _cim_python_process_rows(role: str, *, include_creation: bool = False, unreadable=None):
    """Project bounded CIM evidence; interpret targets with the shared argv parser."""
    from core.process_identity import commandline_argv

    creation_property = ",CreationDate" if include_creation else ""
    creation_output = (
        "$created=([datetime]$_.CreationDate).ToUniversalTime(); "
        "$origin=[datetime]::SpecifyKind([datetime]'1970-01-01',[DateTimeKind]::Utc); "
        "$epoch=($created-$origin).TotalSeconds; "
        "'|' + $epoch.ToString('R',[Globalization.CultureInfo]::InvariantCulture)"
        if include_creation else "''"
    )
    script = (
        "$ErrorActionPreference='Stop'; $ProgressPreference='SilentlyContinue'; "
        f"$current={os.getpid()}; $scanPid=$PID; "
        "$all=@(Get-CimInstance -ClassName Win32_Process "
        f"-Property ProcessId,ParentProcessId,Name,CommandLine{creation_property}); "
        "$capturePid=[int](($all | Where-Object { $_.ProcessId -eq $scanPid } | "
        "Select-Object -First 1).ParentProcessId); "
        "if (-not ($all.ProcessId -contains $current) -or "
        "-not ($all.ProcessId -contains $scanPid) -or $capturePid -le 0 -or "
        "-not ($all.ProcessId -contains $capturePid)) { "
        "throw 'process scan missing process-table anchor' }; "
        "$all | Where-Object { $_.ProcessId -gt 0 -and $_.ProcessId -ne $current "
        "-and $_.ProcessId -ne $scanPid -and $_.ProcessId -ne $capturePid } | "
        "ForEach-Object { $name=[string]$_.Name; $line=[string]$_.CommandLine; "
        "$pythonLike=($name.ToLower() -match '^python(?:w|[0-9.]*)?\\.exe$'); "
        "if (-not $name) { "
        "'process scan unknown (pid ' + $_.ProcessId + ')' "
        "} elseif ($pythonLike -and [string]::IsNullOrWhiteSpace($line)) { "
        "'process scan python unreadable (pid ' + $_.ProcessId + ')' "
        "} elseif ($pythonLike) { "
        "$encoded=[Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($line)); "
        f"$creation=$({creation_output}); "
        "'python pid ' + $_.ProcessId + ' cmd ' + $encoded + $creation } }; "
        "'process scan ok (count ' + $all.Count + ')'"
    )
    try:
        result = _run_cim_process_scan(script, footer="process scan ok")
    except Exception as exc:
        raise RuntimeError(f"{role} process scan unavailable via CIM") from exc
    if result.returncode != 0 or (result.stderr or "").strip():
        raise RuntimeError(f"{role} process scan unavailable via CIM (returncode {result.returncode})")
    lines = [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]
    count = cim_inventory_count(lines, footer="process scan ok")
    if count is None:
        raise RuntimeError(f"{role} process scan returned malformed CIM output")
    out = []
    seen = {}
    missing = set()
    pattern = r"python pid ([1-9][0-9]*) cmd ([A-Za-z0-9+/]+={0,2})"
    if include_creation:
        pattern += r"\|([0-9]+(?:\.[0-9]+)?)"
    for text in lines[:-1]:
        if re.fullmatch(r"process scan unknown \(pid [1-9][0-9]*\)", text):
            raise RuntimeError(f"{role} process scan returned incomplete CIM output")
        gap = re.fullmatch(r"process scan python unreadable \(pid ([1-9][0-9]*)\)", text)
        if gap:
            pid = int(gap.group(1))
            if pid == os.getpid() or pid > 0xFFFFFFFF or pid in seen or pid in missing:
                raise RuntimeError(f"{role} process scan returned malformed CIM output")
            missing.add(pid)
            continue
        match = re.fullmatch(pattern, text)
        if match is None:
            raise RuntimeError(f"{role} process scan returned malformed CIM output")
        pid = int(match.group(1))
        if pid == os.getpid() or pid > 0xFFFFFFFF or pid in missing:
            raise RuntimeError(f"{role} process scan returned malformed CIM output")
        try:
            commandline = base64.b64decode(match.group(2), validate=True).decode("utf-16-le")
            argv = commandline_argv(commandline)
            created = float(match.group(3)) if include_creation else None
            if not argv or (include_creation and not 0 < created < float("inf")):
                raise ValueError("invalid process identity")
        except (ValueError, UnicodeError) as exc:
            raise RuntimeError(f"{role} process scan returned malformed CIM output") from exc
        identity = (argv, created)
        if pid in seen:
            if seen[pid] != identity:
                raise RuntimeError(f"{role} process scan returned conflicting CIM identities")
            continue
        seen[pid] = identity
        out.append((pid, argv, created))
    if missing:
        if len(seen) + len(missing) + 3 > count:
            raise RuntimeError(f"{role} process scan returned malformed CIM output")
        if unreadable is None:
            raise RuntimeError(f"{role} process scan returned incomplete CIM output")
        unreadable.update(missing)
    return out


def _running_bot_processes_via_cim() -> list[str]:
    from core.process_identity import bot_process_scope
    from launcher.config.settings import BOT_META

    unreadable = set()
    rows = _cim_python_process_rows("bot", unreadable=unreadable)
    out = []
    for pid, argv, _created in rows:
        scope = bot_process_scope(argv, ROOT, BOT_META)
        if scope == "unknown":
            raise RuntimeError(f"bot process root scope unavailable for pid {pid}")
        if scope == "root":
            out.append(f"bot process (pid {pid})")
    if unreadable:
        raise IncompleteRuntimeProcessScan("bot process scan returned incomplete CIM output", confirmed=out)
    return out


def _run_cim_process_scan(script: str, *, footer: str | None = None) -> subprocess.CompletedProcess[str]:
    """Retry a failed capture or a textual scan that did not finish its inventory."""
    last_result: subprocess.CompletedProcess[str] | None = None
    last_error: BaseException | None = None
    for _attempt in range(_CIM_SCAN_ATTEMPTS):
        try:
            result = run_bounded_capture(
                ["powershell", "-NoProfile", "-Command", script],
                cwd=str(ROOT),
                timeout=_CIM_SCAN_TIMEOUT_SEC,
                max_output_bytes=_CIM_SCAN_MAX_OUTPUT_BYTES,
                wrapper_python=process_inventory_wrapper_python(),
                **_hidden_kwargs(),
            )
        except Exception as exc:
            last_error = exc
            continue
        last_result = result
        if result.returncode == 0 and not (result.stderr or "").strip():
            if footer is None:
                return result
            lines = (result.stdout or "").rstrip().splitlines()
            if cim_inventory_count(lines, footer=footer) is not None:
                return result
    if last_result is not None:
        return last_result
    assert last_error is not None
    raise last_error


def _running_launchers() -> list[str]:
    try:
        import psutil  # type: ignore
    except Exception:
        return _running_launchers_via_cim()
    current = os.getpid()
    out: list[str] = []
    scan_incomplete = False
    saw_current_pid = False
    try:
        for proc in psutil.process_iter(
            ["pid", "name", "exe", "cmdline", "cwd"]
        ):
            try:
                pid = int(proc.info.get("pid") or 0)
                if pid == current:
                    saw_current_pid = True
                    continue
                if pid < 0:
                    scan_incomplete = True
                    continue
                if pid == 0:
                    continue
                raw_name = proc.info.get("name")
                raw_exe = proc.info.get("exe")
                raw_cmdline = proc.info.get("cmdline")
                raw_cwd = proc.info.get("cwd")
                name = str(raw_name or "").lower()
                exe_name = Path(str(raw_exe or "")).name.lower()
                cmd_exe_name = ""
                if isinstance(raw_cmdline, (list, tuple)) and raw_cmdline:
                    cmd_exe_name = Path(str(raw_cmdline[0])).name.lower()
                python_like = any(
                    re.fullmatch(r"python(?:w|[0-9.]*)?\.exe", value)
                    for value in (name, exe_name, cmd_exe_name)
                )
                if not isinstance(raw_cmdline, (list, tuple)):
                    if python_like or not (name or exe_name):
                        scan_incomplete = True
                    continue
                if not raw_cmdline and python_like:
                    scan_incomplete = True
                    continue
                cmdline = " ".join(raw_cmdline)
            except Exception:
                scan_incomplete = True
                continue
            if python_like and _cmdline_is_launcher(cmdline.lower(), raw_cwd):
                out.append(f"launcher pid {pid}")
    except Exception:
        scan_incomplete = True
    if not saw_current_pid:
        scan_incomplete = True
    if scan_incomplete:
        return _scan_preserving_confirmed(_running_launchers_via_cim, out)
    return out


def _cmdline_is_launcher(cmdline_lower: str, cwd: object = None) -> bool:
    compact = " ".join(cmdline_lower.replace("\\", "/").split())
    root_text = str(ROOT).replace("\\", "/").lower().rstrip("/") + "/"
    launcher_like = (
        "launcher.pyw" in compact
        or "setup_wizard.pyw" in compact
        or "-m launcher.main" in compact
        or "-m launcher/main" in compact
        or "-m launcher.supervisor" in compact
        or "-m launcher/supervisor" in compact
    )
    if not launcher_like:
        return False
    if root_text in compact:
        return True
    cwd_text = str(cwd or "").replace("\\", "/").lower().rstrip("/")
    root_dir = root_text.rstrip("/")
    if cwd_text != root_dir:
        return False
    return bool(
        "-m launcher.main" in compact
        or "-m launcher/main" in compact
        or "-m launcher.supervisor" in compact
        or "-m launcher/supervisor" in compact
        or re.search(r"(?:^|\s)[\"']?(?:launcher|setup_wizard)\.pyw(?:[\"']?(?:\s|$))", compact)
    )


def _running_launchers_via_cim() -> list[str]:
    root = (
        str(ROOT).replace("\\", "/").lower().rstrip("/") + "/"
    ).replace("'", "''")
    script = (
        "$ErrorActionPreference='Stop'; "
        "$ProgressPreference='SilentlyContinue'; "
        f"$root='{root}'; "
        f"$current={os.getpid()}; "
        "$scanPid=$PID; "
        "$all=@(Get-CimInstance -ClassName Win32_Process "
        "-Property ProcessId,ParentProcessId,Name,CommandLine); "
        "$capturePid=[int](($all | Where-Object { "
        "$_.ProcessId -eq $scanPid } | Select-Object -First 1).ParentProcessId); "
        "if (-not ($all.ProcessId -contains $current) -or "
        "-not ($all.ProcessId -contains $scanPid) -or "
        "$capturePid -le 0 -or -not ($all.ProcessId -contains $capturePid)) { "
        "throw 'runtime process scan missing process-table anchor' }; "
        "$all | Where-Object { $_.ProcessId -gt 0 -and "
        "$_.ProcessId -ne $current -and $_.ProcessId -ne $scanPid -and "
        "$_.ProcessId -ne $capturePid } | "
        "ForEach-Object { "
        "$name=[string]$_.Name; $line=[string]$_.CommandLine; "
        "$nameLow=$name.ToLower(); "
        "$pythonLike=($nameLow -match '^python(?:w|[0-9.]*)?\\.exe$'); "
        "if (-not $name) { "
        "'runtime process scan unknown (pid ' + $_.ProcessId + ')' "
        "} elseif ($pythonLike -and [string]::IsNullOrWhiteSpace($line)) { "
        "'runtime process scan python unreadable (pid ' + $_.ProcessId + ')' "
        "} elseif ($pythonLike -and "
        "-not [string]::IsNullOrWhiteSpace($line)) { "
        "$norm=$line.ToLower().Replace('\\','/'); "
        "$launcherLike=($norm.Contains('launcher.pyw') -or "
        "$norm.Contains('setup_wizard.pyw') -or "
        "$norm.Contains('-m launcher.main') -or "
        "$norm.Contains('-m launcher.supervisor')); "
        "if ($launcherLike) { if ($norm.Contains($root)) { "
        "'launcher pid ' + $_.ProcessId } else { "
        "'runtime process scan unknown (pid ' + $_.ProcessId + ')' } } } }; "
        "'runtime process scan ok (count ' + $all.Count + ')'"
    )
    try:
        r = _run_cim_process_scan(script, footer="runtime process scan ok")
    except Exception as exc:
        raise RuntimeError("launcher scan unavailable") from exc
    if r.returncode != 0:
        raise RuntimeError(
            f"launcher scan failed (returncode {r.returncode})"
        )
    if (r.stderr or "").strip():
        raise RuntimeError("launcher scan unavailable")
    lines = [
        line.strip()
        for line in (r.stdout or "").splitlines()
        if line.strip()
    ]
    count = cim_inventory_count(lines, footer="runtime process scan ok")
    if count is None:
        raise RuntimeError("launcher scan returned malformed CIM output")
    out: list[str] = []
    seen: set[int] = set()
    current = os.getpid()
    missing = set()
    for text in lines[:-1]:
        if re.fullmatch(
            r"runtime process scan unknown \(pid [1-9][0-9]*\)",
            text,
        ):
            raise RuntimeError("launcher scan returned incomplete CIM output")
        gap = re.fullmatch(r"runtime process scan python unreadable \(pid ([1-9][0-9]*)\)", text)
        if gap:
            pid = int(gap.group(1))
            if pid == current or pid > 0xFFFFFFFF or pid in seen or pid in missing:
                raise RuntimeError("launcher scan returned malformed CIM output")
            missing.add(pid)
            continue
        match = re.fullmatch(r"launcher pid ([1-9][0-9]*)", text)
        if match is None:
            raise RuntimeError("launcher scan returned malformed CIM output")
        pid = int(match.group(1))
        if pid == current or pid > 0xFFFFFFFF or pid in missing:
            raise RuntimeError("launcher scan returned malformed CIM output")
        if pid not in seen:
            seen.add(pid)
            out.append(text)
    if missing:
        if len(seen) + len(missing) + 3 > count:
            raise RuntimeError("launcher scan returned malformed CIM output")
        raise IncompleteRuntimeProcessScan("launcher scan returned incomplete CIM output", confirmed=out)
    return out


DashboardTarget = tuple[int, str, float]


def _running_dashboard_processes() -> list[DashboardTarget]:
    from core.process_identity import dashboard_process_scope
    try:
        import psutil  # type: ignore
    except Exception:
        return _running_dashboard_processes_via_cim()
    current = os.getpid()
    out: list[DashboardTarget] = []
    scan_incomplete = False
    saw_current_pid = False
    try:
        processes = psutil.process_iter(
            ["pid", "name", "exe", "cmdline", "cwd", "create_time"]
        )
        for proc in processes:
            try:
                pid = int(proc.info.get("pid") or 0)
                if pid == current:
                    saw_current_pid = True
                    continue
                if pid < 0:
                    scan_incomplete = True
                    continue
                if pid == 0:
                    continue
                raw_name = proc.info.get("name")
                raw_exe = proc.info.get("exe")
                raw_cmdline = proc.info.get("cmdline")
                raw_cwd = proc.info.get("cwd")
                create_time = float(proc.info.get("create_time") or 0.0)
                name = str(raw_name or "").lower()
                exe_name = Path(str(raw_exe or "")).name.lower()
                cmd_exe_name = ""
                if isinstance(raw_cmdline, (list, tuple)) and raw_cmdline:
                    cmd_exe_name = Path(str(raw_cmdline[0])).name.lower()
                python_like = any(
                    re.fullmatch(r"python(?:w|[0-9.]*)?\.exe", value)
                    for value in (name, exe_name, cmd_exe_name)
                )
                if not isinstance(raw_cmdline, (list, tuple)):
                    if python_like or not (name or exe_name):
                        scan_incomplete = True
                    continue
                if not raw_cmdline and python_like:
                    scan_incomplete = True
                    continue
                scope = dashboard_process_scope(raw_cmdline, ROOT, raw_cwd)
            except Exception:
                scan_incomplete = True
                continue
            if not python_like:
                continue
            if scope == "unknown":
                scan_incomplete = True
                continue
            if scope != "root":
                continue
            if not create_time > 0.0:
                scan_incomplete = True
                continue
            out.append((pid, f"dashboard pid {pid}", create_time))
    except Exception:
        scan_incomplete = True
    if not saw_current_pid:
        scan_incomplete = True
    if scan_incomplete:
        # Only the final CIM identities can be returned as termination
        # targets. A contradictory positive instead blocks the operation.
        targets = _scan_preserving_confirmed(_running_dashboard_processes_via_cim, out, merge_complete=False)
        if {item[0] for item in out}.difference(item[0] for item in targets):
            raise RuntimeError("dashboard process scan returned conflicting process inventories")
        return targets
    return out


def _running_tool_processes() -> list[str]:
    """Return root-scoped launcher tool children, failing over if incomplete."""
    try:
        import psutil  # type: ignore
    except Exception:
        return _running_tool_processes_via_cim()
    current = os.getpid()
    root_cwd = os.path.normcase(str(ROOT.resolve(strict=False))).replace(
        "\\", "/"
    ).rstrip("/")
    out: list[str] = []
    scan_incomplete = False
    saw_current_pid = False
    try:
        processes = psutil.process_iter(["pid", "name", "exe", "cmdline", "cwd"])
        for proc in processes:
            try:
                pid = int(proc.info.get("pid") or 0)
                if pid == current:
                    saw_current_pid = True
                    continue
                if pid < 0:
                    scan_incomplete = True
                    continue
                if pid == 0:
                    continue
                raw_name = proc.info.get("name")
                raw_exe = proc.info.get("exe")
                raw_cmdline = proc.info.get("cmdline")
                raw_cwd = proc.info.get("cwd")
                name = str(raw_name or "").lower()
                exe_name = Path(str(raw_exe or "")).name.lower()
                cmd_exe_name = ""
                if isinstance(raw_cmdline, (list, tuple)) and raw_cmdline:
                    cmd_exe_name = Path(str(raw_cmdline[0])).name.lower()
                python_like = any(
                    re.fullmatch(r"python(?:w|[0-9.]*)?\.exe", value)
                    for value in (name, exe_name, cmd_exe_name)
                )
                if not isinstance(raw_cmdline, (list, tuple)):
                    if python_like or not (name or exe_name):
                        scan_incomplete = True
                    continue
                if not raw_cmdline and python_like:
                    scan_incomplete = True
                    continue
                if not python_like:
                    continue
                module = tool_module_from_argv(raw_cmdline)
                if module is None:
                    continue
                cwd_norm = ""
                if raw_cwd is not None:
                    cwd_norm = os.path.normcase(
                        str(Path(str(raw_cwd)).resolve(strict=False))
                    ).replace("\\", "/").rstrip("/")
                commandline = subprocess.list2cmdline(
                    [str(value) for value in raw_cmdline]
                )
            except Exception:
                scan_incomplete = True
                continue
            root_marked = commandline_has_tool_root_marker(commandline, ROOT)
            root_script = argv_has_root_tool_script(raw_cmdline, ROOT)
            absolute_script = argv_has_absolute_tool_script(raw_cmdline)
            if absolute_script and not root_script:
                continue
            if cwd_norm != root_cwd and not root_marked and not root_script:
                if raw_cwd is None:
                    scan_incomplete = True
                continue
            out.append(f"tool {module} pid {pid}")
    except Exception:
        scan_incomplete = True
    if not saw_current_pid:
        scan_incomplete = True
    if scan_incomplete:
        return _scan_preserving_confirmed(_running_tool_processes_via_cim, out)
    return out


def _running_tool_processes_via_cim() -> list[str]:
    """Scan Python command lines via CIM with strict root attribution."""
    script = (
        "$ErrorActionPreference='Stop'; "
        "$ProgressPreference='SilentlyContinue'; "
        f"$current={os.getpid()}; "
        "$scanPid=$PID; "
        "$all=@(Get-CimInstance -ClassName Win32_Process "
        "-Property ProcessId,ParentProcessId,Name,CommandLine); "
        "$capturePid=[int](($all | Where-Object { "
        "$_.ProcessId -eq $scanPid } | Select-Object -First 1).ParentProcessId); "
        "if (-not ($all.ProcessId -contains $current) -or "
        "-not ($all.ProcessId -contains $scanPid) -or "
        "$capturePid -le 0 -or -not ($all.ProcessId -contains $capturePid)) { "
        "throw 'runtime process scan missing process-table anchor' }; "
        "$all | Where-Object { $_.ProcessId -gt 0 -and "
        "$_.ProcessId -ne $current -and $_.ProcessId -ne $scanPid -and "
        "$_.ProcessId -ne $capturePid } | "
        "ForEach-Object { "
        "$name=[string]$_.Name; $line=[string]$_.CommandLine; "
        "$pythonLike=($name.ToLower() -match '^python(?:w|[0-9.]*)?\\.exe$'); "
        "if (-not $name) { "
        "'runtime process scan unknown (pid ' + $_.ProcessId + ')' "
        "} elseif ($pythonLike -and [string]::IsNullOrWhiteSpace($line)) { "
        "'runtime process scan python unreadable (pid ' + $_.ProcessId + ')' "
        "} elseif ($pythonLike) { "
        "$bytes=[Text.Encoding]::Unicode.GetBytes($line); "
        "$encoded=[Convert]::ToBase64String($bytes); "
        "'python pid ' + $_.ProcessId + ' cmd ' + $encoded "
        "} }; "
        "'runtime process scan ok (count ' + $all.Count + ')'"
    )
    try:
        result = _run_cim_process_scan(script, footer="runtime process scan ok")
    except Exception as exc:
        raise RuntimeError("tool process scan unavailable via CIM") from exc
    if result.returncode != 0:
        raise RuntimeError(
            "tool process scan unavailable via CIM "
            f"(returncode {result.returncode})"
        )
    if (result.stderr or "").strip():
        raise RuntimeError("tool process scan unavailable via CIM")
    lines = [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]
    count = cim_inventory_count(lines, footer="runtime process scan ok")
    if count is None:
        raise RuntimeError("tool process scan returned malformed CIM output")
    out: list[str] = []
    seen: set[int] = set()
    current = os.getpid()
    identities = {}
    for text in lines[:-1]:
        if re.fullmatch(r"runtime process scan unknown \(pid [1-9][0-9]*\)", text):
            raise RuntimeError("tool process scan returned incomplete CIM output")
        gap = re.fullmatch(r"runtime process scan python unreadable \(pid ([1-9][0-9]*)\)", text)
        if gap:
            pid = int(gap.group(1))
            if pid == current or pid > 0xFFFFFFFF or pid in identities:
                raise RuntimeError("tool process scan returned malformed CIM output")
            identities[pid] = None
            continue
        match = re.fullmatch(
            r"python pid ([1-9][0-9]*) cmd ([A-Za-z0-9+/]+={0,2})",
            text,
        )
        if match is None:
            raise RuntimeError("tool process scan returned malformed CIM output")
        pid = int(match.group(1))
        if (pid == current or pid > 0xFFFFFFFF
                or (pid in identities and identities[pid] != match.group(2))):
            raise RuntimeError("tool process scan returned malformed CIM output")
        identities[pid] = match.group(2)
        try:
            commandline = base64.b64decode(match.group(2), validate=True).decode(
                "utf-16-le"
            )
        except (ValueError, UnicodeError) as exc:
            raise RuntimeError("tool process scan returned malformed CIM output") from exc
        module = tool_module_from_commandline(commandline)
        if module is None:
            continue
        if (
            commandline_has_absolute_tool_script(commandline)
            and not commandline_has_root_tool_script(commandline, ROOT)
        ):
            continue
        if not (
            commandline_has_tool_root_marker(commandline, ROOT)
            or commandline_has_root_tool_script(commandline, ROOT)
        ):
            raise RuntimeError(
                f"tool process root scope unavailable for pid {pid}"
            )
        if pid not in seen:
            seen.add(pid)
            out.append(f"tool {module} pid {pid}")
    if None in identities.values():
        if len(identities) + 3 > count:
            raise RuntimeError("tool process scan returned malformed CIM output")
        raise IncompleteRuntimeProcessScan("tool process scan returned incomplete CIM output", confirmed=out)
    return out


def _running_dashboard_processes_via_cim() -> list[DashboardTarget]:
    from core.process_identity import dashboard_process_scope

    unreadable = set()
    rows = _cim_python_process_rows("dashboard", include_creation=True, unreadable=unreadable)
    out = []
    for pid, argv, created in rows:
        scope = dashboard_process_scope(argv, ROOT)
        if scope == "unknown":
            raise RuntimeError(f"dashboard process root scope unavailable for pid {pid}")
        if scope == "root":
            out.append((pid, f"dashboard pid {pid}", created))
    if unreadable:
        raise IncompleteRuntimeProcessScan("dashboard process scan returned incomplete CIM output", confirmed=out)
    return out


def _dashboard_target_is_current(target: DashboardTarget) -> bool:
    from core.process_identity import dashboard_process_scope

    pid, _label, expected_create_time = target
    try:
        import psutil  # type: ignore
    except Exception:
        current = _running_dashboard_processes_via_cim()
        return any(
            current_pid == pid
            and abs(current_create_time - expected_create_time) <= 1e-3
            for current_pid, _current_label, current_create_time in current
        )
    try:
        proc = psutil.Process(pid)
        create_time = float(proc.create_time())
        if not 0.0 < create_time < float("inf"):
            raise ValueError("invalid process creation time")
        if abs(create_time - expected_create_time) > 1e-3:
            return False
        cmdline = proc.cmdline()
        cwd = proc.cwd()
    except tuple(
        cls
        for cls in (
            getattr(psutil, "NoSuchProcess", None),
            getattr(psutil, "ZombieProcess", None),
        )
        if isinstance(cls, type)
    ):
        return False
    except Exception as exc:
        raise RuntimeError(
            f"dashboard identity could not be revalidated for pid {pid}"
        ) from exc
    if (not isinstance(cmdline, (list, tuple)) or not cmdline
            or not all(isinstance(arg, str) for arg in cmdline) or not cmdline[0].strip()):
        raise IncompleteRuntimeProcessScan("dashboard command line unreadable", confirmed=(target,))
    scope = dashboard_process_scope(cmdline, ROOT, cwd)
    if scope == "unknown":
        raise IncompleteRuntimeProcessScan("dashboard root no longer verifiable", confirmed=(target,))
    return scope == "root"


def _run_dashboard_taskkill(pid: int, *, force: bool) -> None:
    command = ["taskkill", "/PID", str(int(pid)), "/T"]
    if force:
        command.append("/F")
    try:
        subprocess.run(
            command,
            cwd=str(ROOT),
            text=True,
            capture_output=True,
            timeout=8,
            check=False,
            **_hidden_kwargs(),
        )
    except (OSError, subprocess.SubprocessError):
        return


def _terminate_dashboard_processes() -> list[str]:
    targets = _running_dashboard_processes()
    if not targets:
        return []
    pending = dict.fromkeys(targets)

    def still_current(target: DashboardTarget) -> bool:
        current = _scan_preserving_confirmed(
            lambda: _dashboard_target_is_current(target), pending, merge_complete=False,
        )
        if current:
            pending[target] = None
        else:
            pending.pop(target, None)
        return current

    stopped: list[str] = []
    for target in targets:
        pid, label, _create_time = target
        if not still_current(target):
            stopped.append(label)
            continue
        _run_dashboard_taskkill(pid, force=False)
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if not still_current(target):
                break
            time.sleep(0.05)
        if still_current(target):
            # PID, creation time and root scope must still match immediately
            # before the destructive force-kill boundary.
            if not still_current(target):
                stopped.append(label)
                continue
            _run_dashboard_taskkill(pid, force=True)
        stopped.append(label)
    remaining = _scan_preserving_confirmed(_running_dashboard_processes, pending, merge_complete=False)
    if remaining:
        labels = ", ".join(label for _pid, label, _created in remaining)
        raise RuntimeError(f"dashboard processes still running: {labels}")
    return stopped


def _path_is_reparse(path: Path) -> bool:
    try:
        if path.is_symlink() or path.is_junction():
            return True
        attributes = getattr(path.lstat(), "st_file_attributes", 0)
    except FileNotFoundError:
        return False
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(reparse_flag and attributes & reparse_flag)


def _root_bound_absolute(path: Path, root: Path, *, label: str) -> tuple[Path, Path]:
    root_absolute = Path(os.path.abspath(root))
    path_absolute = Path(os.path.abspath(path))
    try:
        path_absolute.relative_to(root_absolute)
    except ValueError as exc:
        raise RuntimeError(f"{label} escapes the application root: {path}") from exc
    return path_absolute, root_absolute


def _assert_real_directory(path: Path, *, label: str) -> None:
    try:
        info = path.lstat()
    except FileNotFoundError as exc:
        raise RuntimeError(f"{label} does not exist: {path}") from exc
    if _path_is_reparse(path) or not stat.S_ISDIR(info.st_mode):
        raise RuntimeError(f"{label} is a link, reparse point, or non-directory: {path}")


def _assert_existing_directory_chain(
    root_absolute: Path,
    directory: Path,
    *,
    label: str,
) -> None:
    _assert_real_directory(root_absolute, label="application root")
    relative = directory.relative_to(root_absolute)
    current = root_absolute
    for part in relative.parts:
        current = current / part
        try:
            current.lstat()
        except FileNotFoundError:
            break
        _assert_real_directory(current, label=label)


def _ensure_root_bound_directory(path: Path, root: Path, *, label: str) -> Path:
    path_absolute, root_absolute = _root_bound_absolute(path, root, label=label)
    _assert_existing_directory_chain(root_absolute, path_absolute, label=label)
    path_absolute.mkdir(parents=True, exist_ok=True)
    _assert_existing_directory_chain(root_absolute, path_absolute, label=label)
    _assert_real_directory(path_absolute, label=label)
    try:
        path_absolute.resolve(strict=True).relative_to(root_absolute.resolve(strict=True))
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"{label} resolves outside the application root") from exc
    return path_absolute


def _prepare_root_bound_file(path: Path, root: Path, *, label: str) -> Path:
    path_absolute, root_absolute = _root_bound_absolute(path, root, label=label)
    _ensure_root_bound_directory(path_absolute.parent, root_absolute, label=label)
    try:
        info = path_absolute.lstat()
    except FileNotFoundError:
        return path_absolute
    if _path_is_reparse(path_absolute) or not stat.S_ISREG(info.st_mode):
        raise RuntimeError(f"{label} is a link, reparse point, or non-file: {path}")
    return path_absolute


def _copy_file(src: Path, dst: Path) -> None:
    try:
        source_info = src.lstat()
    except FileNotFoundError:
        return
    except OSError as exc:
        raise RuntimeError(f"backup source is not safely inspectable: {src}") from exc
    if _path_is_reparse(src) or not stat.S_ISREG(source_info.st_mode):
        raise RuntimeError(f"backup source is a link, reparse point, or non-file: {src}")
    safe_dst = _prepare_root_bound_file(dst, ROOT, label="backup destination")
    shutil.copy2(src, safe_dst)
    _prepare_root_bound_file(safe_dst, ROOT, label="backup destination")


def _sha256_snapshot(path: Path) -> str:
    h = hashlib.sha256()
    byte_count = 0
    with path.open("rb") as fh:
        before = os.fstat(fh.fileno())
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            byte_count += len(chunk)
            h.update(chunk)
        after = os.fstat(fh.fileno())
    if (
        _file_snapshot_signature(before) != _file_snapshot_signature(after)
        or byte_count != before.st_size
    ):
        raise OSError(f"file changed during hash: {path}")
    return h.hexdigest()


def _sha256(path: Path) -> str:
    first = _sha256_snapshot(path)
    second = _sha256_snapshot(path)
    if first != second:
        raise OSError(f"file changed during hash: {path}")
    return first


def _backup_user_files() -> Path:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    safe_backup_root = _ensure_root_bound_directory(
        BACKUP_ROOT,
        ROOT,
        label="backup root",
    )
    backup = _ensure_root_bound_directory(
        safe_backup_root / f"update_{stamp}",
        ROOT,
        label="backup directory",
    )
    for rel in PROTECTED_FILES:
        _copy_file(ROOT / rel, backup / rel)
    _prune_old_backups()
    return backup


def _backup_has_rollback_workspace(backup: Path) -> bool:
    """Unknown or incomplete recovery evidence must never be auto-pruned."""
    try:
        return any(child.name.casefold().startswith("rollback_") for child in backup.iterdir())
    except Exception:
        return True


@dataclass
class _RollbackWorkspace:
    path: Path
    identity: tuple[int, int]
    discard: bool = False


@contextmanager
def _rollback_workspace(backup: Path):
    """Keep recovery data unless this transaction explicitly proves completion."""
    backup_absolute, backup_root = _root_bound_absolute(
        backup, BACKUP_ROOT, label="rollback backup")
    if backup_absolute == backup_root:
        raise RuntimeError("rollback workspace requires its own user backup directory")
    safe_backup = _ensure_root_bound_directory(backup, ROOT, label="rollback backup")
    path = safe_backup / f"rollback_{uuid.uuid4().hex}"
    path.mkdir(exist_ok=False)
    _assert_existing_directory_chain(Path(os.path.abspath(ROOT)), path, label="rollback workspace")
    info = path.lstat()
    workspace = _RollbackWorkspace(path, (info.st_dev, info.st_ino))
    try:
        yield workspace
    finally:
        retained = True
        cleanup_error = ""
        if workspace.discard:
            try:
                root_absolute = Path(os.path.abspath(ROOT))
                _assert_existing_directory_chain(root_absolute, path, label="rollback cleanup")
                _assert_real_directory(path, label="rollback cleanup")
                current = path.lstat()
                if (current.st_dev, current.st_ino) != workspace.identity:
                    raise RuntimeError("rollback workspace identity changed")
                # Never remove the user backup or another transaction's path.
                _validate_snapshot_source(io_path(path))
                current = path.lstat()
                if (current.st_dev, current.st_ino) != workspace.identity:
                    raise RuntimeError("rollback workspace identity changed")
                _rmtree(path)
                retained = path.exists() or path.is_symlink()
            except Exception as exc:
                cleanup_error = f" ({type(exc).__name__}: {exc})"
        if retained:
            try:
                _print(f"Rollback-Daten aufbewahrt in: {path}{cleanup_error}")
            except Exception:
                pass


def _prune_old_backups(keep: int | None = None) -> None:
    try:
        keep = BACKUP_KEEP if keep is None else int(keep)
        root_stat = BACKUP_ROOT.lstat()
        reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
        if (
            not stat.S_ISDIR(root_stat.st_mode)
            or stat.S_ISLNK(root_stat.st_mode)
            or (
                reparse_flag
                and getattr(root_stat, "st_file_attributes", 0) & reparse_flag
            )
        ):
            return
        root_resolved = BACKUP_ROOT.resolve(strict=True)
        candidates: list[tuple[float, Path]] = []
        for path in BACKUP_ROOT.glob("update_*"):
            path_stat = path.lstat()
            if (
                not stat.S_ISDIR(path_stat.st_mode)
                or stat.S_ISLNK(path_stat.st_mode)
                or (
                    reparse_flag
                    and getattr(path_stat, "st_file_attributes", 0)
                    & reparse_flag
                )
                or path.resolve(strict=True).parent != root_resolved
            ):
                continue
            if not _backup_has_rollback_workspace(path):
                candidates.append((float(path_stat.st_mtime), path))
        backups = [
            path
            for _modified, path in sorted(
                candidates,
                key=lambda item: item[0],
                reverse=True,
            )
        ]
        for old in backups[max(0, keep):]:
            if not _backup_has_rollback_workspace(old):
                _rmtree(old)
    except Exception:
        pass


def _stash_protected_files(backup: Path) -> dict[str, str]:
    hashes: dict[str, str] = {}
    for rel in PROTECTED_FILES:
        path = ROOT / rel
        if path.exists():
            expected_hash = _sha256(path)
            backup_path = backup / rel
            _copy_file(path, backup_path)
            if _sha256(backup_path) != expected_hash:
                raise RuntimeError(f"Protected file changed during backup: {rel}")
            hashes[rel] = expected_hash
    return hashes


def _verify_protected_files(expected_hashes: dict[str, str]) -> None:
    problems: list[str] = []
    for rel, expected in expected_hashes.items():
        path = ROOT / rel
        if not path.exists():
            problems.append(f"{rel}: fehlt")
        elif _sha256(path) != expected:
            problems.append(f"{rel}: Hash weicht ab")
    if problems:
        raise RuntimeError("User-Datei-Restore fehlgeschlagen: " + "; ".join(problems))


def _read_json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _restore_user_files(backup: Path) -> None:
    for rel in PROTECTED_FILES:
        src = backup / rel
        if src.exists():
            _copy_file(src, ROOT / rel)


def _managed_runtime_candidates() -> list[tuple[Path, Path]]:
    return [
        (ROOT / "python", ROOT / "python" / "python.exe"),
        (ROOT / ".venv", ROOT / ".venv" / "Scripts" / "python.exe"),
    ]


def _install_dependencies_if_present(
    *,
    force_active_runtime: bool = False,
    force_reinstall: bool = False,
    stage_root: Path | None = None,
) -> None:
    req = ROOT / "requirements.lock.txt"
    if not req.exists():
        raise RuntimeError(
            "requirements.lock.txt fehlt nach Update; "
            "Dependency-Update aus Sicherheitsgruenden abgebrochen."
        )
    if not force_active_runtime:
        _print(
            "Python-Abhaengigkeiten unveraendert; Installation wird "
            "uebersprungen."
        )
        return
    if _active_runtime_env_dir() is not None:
        raise RuntimeError(
            "Dependency-Update benoetigt einen externen Update-Python. "
            "Starte das Update ueber den Launcher, nicht direkt aus der "
            "aktiven gebuendelten Runtime."
        )
    if force_reinstall and _runtime_env_dir() is None:
        raise RuntimeError(
            "Recovery-Reinstall benoetigt eine vorhandene gebuendelte Python-Runtime."
        )
    runtime = _runtime_env_dir()
    if runtime is None or stage_root is None:
        raise RuntimeError("Dependency-Update benoetigt eine verwaltete Runtime und einen Update-Arbeitsbereich.")
    _assert_real_directory(runtime, label="installed Python runtime")
    stage_root.mkdir()
    candidate = stage_root / runtime.name
    lock_bytes = _read_bounded_file_bytes(req, REQUIREMENTS_LOCK_MAX_BYTES, "dependency lock")
    pinned_lock = stage_root / req.name
    proof = stage_root / "runtime-projection.json"
    with pinned_lock.open("xb") as stream:
        stream.write(lock_bytes)
    projected = run_bounded_capture(
        [
            sys.executable, "-I", "-S", "-B",
            str(ROOT / "tools" / "dependency_projection.py"),
            "--root", str(candidate), "--lock", str(pinned_lock),
            "--pip-bootstrap-helper", str(ROOT / "tools" / "install_locked_dependencies.py"),
            "--update-from", str(runtime),
            "--projection-proof", str(proof),
            *(["--venv"] if runtime.name == ".venv" else []),
        ],
        cwd=str(ROOT), timeout=900, wrapper_python=sys.executable, **_hidden_kwargs(),
    )
    if projected.returncode != 0:
        detail = (projected.stderr or projected.stdout or "dependency projection failed").strip()
        raise RuntimeError(f"Dependency-Projektion fehlgeschlagen.\n{detail[-1200:]}")

    # Check the complete, independently verified candidate before imports,
    # then require the smoke run to leave those files byte-for-byte intact.
    approved = _build_snapshot_manifest(candidate, exclude_completion_marker=False)
    expected = _read_bounded_json_file(proof, RUNTIME_SNAPSHOT_MANIFEST_MAX_BYTES,
                                       "dependency file projection", encoding="ascii")
    if expected != {row["path"]: row["sha256"] for row in approved["entries"] if row["type"] == "file"}:
        raise RuntimeError("Dependency-Staging weicht von der verifizierten Dateiprojektion ab.")
    staged_exe = candidate / ("Scripts/python.exe" if runtime.name == ".venv" else "python.exe")
    smoke = run_bounded_capture(
        [str(staged_exe), "-I", "-B", "-c", _ISOLATED_NATIVE_IMPORT_SMOKE],
        cwd=str(ROOT), timeout=60, wrapper_python=sys.executable, **_hidden_kwargs(),
    )
    if smoke.returncode != 0:
        detail = (smoke.stderr or smoke.stdout or "runtime import smoke failed").strip()
        raise RuntimeError(f"Dependency-Importpruefung fehlgeschlagen.\n{detail[-1200:]}")
    if _build_snapshot_manifest(candidate, exclude_completion_marker=False) != approved:
        raise RuntimeError("Dependency-Staging wurde waehrend der Importpruefung veraendert.")
    if _read_bounded_file_bytes(req, REQUIREMENTS_LOCK_MAX_BYTES, "dependency lock") != lock_bytes:
        raise RuntimeError("Dependency-Lock wurde waehrend der Projektion veraendert.")
    _complete_runtime_snapshot(candidate, approved)
    if not _restore_runtime_env(candidate):
        raise RuntimeError("Die verifizierte Dependency-Runtime konnte nicht aktiviert werden.")


def _runtime_env_dir() -> Path | None:
    """Return the mutable runtime environment managed by the installer."""
    exe = Path(sys.executable).resolve()
    for path, _python_exe in _managed_runtime_candidates():
        if path.exists() and path.is_dir():
            try:
                exe.relative_to(path.resolve())
                return path
            except ValueError:
                continue
    for path, python_exe in _managed_runtime_candidates():
        if path.exists() and path.is_dir() and python_exe.exists():
            return path
    return None


def _active_runtime_env_dir() -> Path | None:
    exe = Path(sys.executable).resolve()
    for path, _python_exe in _managed_runtime_candidates():
        if not path.exists() or not path.is_dir():
            continue
        try:
            exe.relative_to(path.resolve())
            return path
        except ValueError:
            continue
    return None


def _path_is_within(child: Path, parent: Path) -> bool:
    try:
        child.resolve().relative_to(parent.resolve())
        return True
    except Exception:
        return False


def _process_refs_path(value: Any, target: Path) -> bool:
    if not value:
        return False
    try:
        if _path_is_within(Path(str(value)), target):
            return True
    except Exception:
        pass
    target_text = target.resolve().as_posix().lower()
    text = str(value).strip().strip('"').replace("\\", "/").lower()
    return bool(
        re.search(
            rf"(^|[\s\"'=,:;()]){re.escape(target_text)}"
            rf"(?=$|[/\s\"',;()])",
            text,
        )
    )


def _runtime_env_in_use(path: Path) -> bool:
    """Return whether another process references the bundled runtime."""
    try:
        import psutil  # type: ignore
    except Exception:
        return _runtime_env_in_use_via_cim(path)
    current = os.getpid()
    scan_incomplete = False
    try:
        processes = psutil.process_iter(["pid", "exe", "cmdline", "cwd"])
        for proc in processes:
            try:
                pid = int(proc.info.get("pid") or 0)
                if pid == current:
                    continue
                exe = proc.info.get("exe")
                cwd = proc.info.get("cwd")
                cmdline = proc.info.get("cmdline") or []
            except Exception:
                scan_incomplete = True
                continue
            if _process_refs_path(exe, path) or _process_refs_path(cwd, path):
                return True
            if any(_process_refs_path(part, path) for part in cmdline):
                return True
    except Exception:
        scan_incomplete = True
    if scan_incomplete:
        return _runtime_env_in_use_via_cim(path)
    return False


def _runtime_env_in_use_via_cim(path: Path) -> bool:
    script = (
        "$ErrorActionPreference='Stop'; "
        "$ProgressPreference='SilentlyContinue'; "
        f"$current={os.getpid()}; "
        "$scanPid=$PID; "
        "$all=@(Get-CimInstance -ClassName Win32_Process "
        "-Property ProcessId,ParentProcessId,ExecutablePath,CommandLine); "
        "$capturePid=[int](($all | Where-Object { "
        "$_.ProcessId -eq $scanPid } | Select-Object -First 1).ParentProcessId); "
        "if (-not ($all.ProcessId -contains $current) -or "
        "-not ($all.ProcessId -contains $scanPid) -or "
        "$capturePid -le 0 -or -not ($all.ProcessId -contains $capturePid)) { "
        "throw 'runtime process scan missing process-table anchor' }; "
        "$items=@($all | Where-Object { $_.ProcessId -gt 0 -and "
        "$_.ProcessId -ne $current -and $_.ProcessId -ne $scanPid -and "
        "$_.ProcessId -ne $capturePid } | "
        "ForEach-Object { "
        "[pscustomobject]@{pid=[int64]$_.ProcessId; "
        "exe=$_.ExecutablePath; cmdline=$_.CommandLine} }); "
        "ConvertTo-Json -InputObject $items -Compress"
    )
    try:
        result = _run_cim_process_scan(script)
    except Exception as exc:
        raise RuntimeError("runtime process scan unavailable via CIM") from exc
    if result.returncode != 0:
        raise RuntimeError(
            "runtime process scan unavailable via CIM "
            f"(returncode {result.returncode})"
        )
    try:
        rows = json.loads(result.stdout or "")
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise RuntimeError("runtime process scan returned malformed CIM output") from exc
    if not isinstance(rows, list):
        raise RuntimeError("runtime process scan returned malformed CIM output")
    current = os.getpid()
    for row in rows:
        if not isinstance(row, dict):
            raise RuntimeError("runtime process scan returned malformed CIM output")
        pid = row.get("pid")
        exe = row.get("exe")
        cmdline = row.get("cmdline")
        if (
            isinstance(pid, bool)
            or not isinstance(pid, int)
            or pid < 0
            or pid > 0xFFFFFFFF
            or exe is not None and not isinstance(exe, str)
            or cmdline is not None and not isinstance(cmdline, str)
        ):
            raise RuntimeError("runtime process scan returned malformed CIM output")
        if pid == 0:
            continue
        if pid == current:
            continue
        if _process_refs_path(exe, path) or _process_refs_path(cmdline, path):
            return True
    return False


def _requirements_hash(path: Path) -> str:
    if not path.exists():
        return ""
    raw = _read_bounded_file_bytes(
        path,
        REQUIREMENTS_LOCK_MAX_BYTES,
        "requirements.lock.txt",
    )
    return _requirements_text_hash(raw.decode("utf-8-sig"))


def _requirements_text_hash(text: str) -> str:
    normalized = "\n".join((text or "").splitlines())
    encoded = normalized.encode("utf-8")
    if len(encoded) > REQUIREMENTS_LOCK_MAX_BYTES:
        raise RuntimeError(
            "requirements.lock.txt exceeds size limit "
            f"({REQUIREMENTS_LOCK_MAX_BYTES} bytes)"
        )
    return hashlib.sha256(encoded).hexdigest()


def _dependency_update_needed(new_hash: str) -> bool:
    current_hash = _requirements_hash(ROOT / "requirements.lock.txt")
    return bool(new_hash and current_hash != new_hash)


def _dependency_update_needed_from_path(path: Path) -> bool:
    return _dependency_update_needed(_requirements_hash(path))


def _dependency_update_needed_from_ref(git: str, ref: str) -> bool:
    object_ref = f"{ref}:requirements.lock.txt"
    size_result = _run([git, "cat-file", "-s", object_ref], check=False)
    if size_result.returncode != 0:
        raise RuntimeError(
            "requirements.lock.txt object is unavailable in update ref"
        )
    try:
        object_size = int((size_result.stdout or "").strip())
    except (TypeError, ValueError) as exc:
        raise RuntimeError("requirements.lock.txt object size is malformed") from exc
    if object_size < 0 or object_size > REQUIREMENTS_LOCK_MAX_BYTES:
        raise RuntimeError(
            "requirements.lock.txt exceeds size limit "
            f"({REQUIREMENTS_LOCK_MAX_BYTES} bytes)"
        )
    r = _run([git, "show", object_ref], check=False)
    if r.returncode != 0:
        raise RuntimeError(
            "requirements.lock.txt could not be read from update ref"
        )
    return _dependency_update_needed(_requirements_text_hash(r.stdout or ""))


def _runtime_snapshot_ignored(path: Path) -> bool:
    return path.name == "__pycache__" or path.suffix.lower() in {".pyc", ".pyo"}


def _runtime_snapshot_marker(snapshot: Path) -> Path:
    return snapshot.parent / (
        f".{snapshot.name}{RUNTIME_SNAPSHOT_COMPLETE_SUFFIX}"
    )


def _snapshot_runtime_env(dst: Path) -> Path | None:
    """Copy the mutable Python runtime so dependency updates can roll back."""
    env_dir = _runtime_env_dir()
    if env_dir is None:
        return None
    dst.mkdir(parents=True, exist_ok=True)
    if _snapshot_source_is_reparse_link(dst) or not dst.is_dir():
        raise RuntimeError(
            f"Runtime snapshot destination is not a regular directory: {dst}"
        )
    target = dst / env_dir.name
    marker = _runtime_snapshot_marker(target)
    if marker.exists() or marker.is_symlink():
        if _snapshot_source_is_reparse_link(marker) or marker.is_file():
            marker.unlink()
        else:
            raise RuntimeError(
                f"Runtime snapshot marker is not a regular file: {marker}"
            )
    if target.exists() or target.is_symlink():
        if _snapshot_source_is_reparse_link(target) or not target.is_dir():
            raise RuntimeError(
                f"Runtime snapshot target is not a regular directory: {target}"
            )
        _rmtree(target)
    _validate_snapshot_source(env_dir, ignore=_runtime_snapshot_ignored)
    _copy_snapshot_source(
        io_path(env_dir),
        io_path(target),
        ignore=_runtime_snapshot_ignored,
    )
    manifest = _build_snapshot_manifest(
        target,
        exclude_completion_marker=False,
    )
    _complete_runtime_snapshot(target, manifest)
    return target


def _complete_runtime_snapshot(target: Path, manifest: dict[str, Any]) -> None:
    marker = _runtime_snapshot_marker(target)
    marker_tmp = marker.with_name(marker.name + ".tmp")
    marker_tmp.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")),
        encoding="ascii",
    )
    os.replace(marker_tmp, marker)


def _restore_runtime_env(snapshot: Path | None) -> bool:
    if snapshot is None:
        return True
    if not snapshot.exists():
        _print("Runtime rollback skipped: runtime snapshot is missing.")
        return False
    marker = _runtime_snapshot_marker(snapshot)
    manifest = None
    try:
        complete = (
            not _snapshot_source_is_reparse_link(snapshot)
            and snapshot.is_dir()
            and not _snapshot_source_is_reparse_link(marker)
            and marker.is_file()
        )
        if complete:
            candidate = _read_bounded_json_file(
                marker,
                RUNTIME_SNAPSHOT_MANIFEST_MAX_BYTES,
                "runtime snapshot manifest",
                encoding="ascii",
            )
            if isinstance(candidate, dict):
                manifest = candidate
            else:
                complete = False
    except (OSError, UnicodeError, ValueError, RuntimeError):
        complete = False
    if not complete or manifest is None:
        _print("Runtime rollback skipped: no complete runtime snapshot exists.")
        return False
    actual_manifest = _build_snapshot_manifest(
        snapshot,
        exclude_completion_marker=False,
    )
    if actual_manifest != manifest:
        raise RuntimeError(
            "Runtime snapshot integrity manifest does not match snapshot content"
        )
    target = ROOT / snapshot.name
    try:
        Path(sys.executable).resolve().relative_to(target.resolve())
        _print(
            "Runtime rollback skipped: updater is running from this Python "
            "environment. Code/user rollback continues; rerun the updater "
            "after fixing dependencies."
        )
        return False
    except ValueError:
        pass
    if (target.exists() or target.is_symlink()) and (
        _snapshot_source_is_reparse_link(target) or not target.is_dir()
    ):
        raise RuntimeError(
            f"Runtime rollback target is not a regular directory: {target}"
        )
    if target.exists() and _runtime_env_in_use(target):
        _print(
            "Runtime rollback skipped: bundled Python runtime is still in "
            "use by another process. Code/user rollback continues; close all "
            "Obsidian processes and rerun the updater if dependencies need "
            "repair."
        )
        return False
    staging = target.with_name(f".{target.name}.rollback_tmp")
    backup = target.with_name(f".{target.name}.rollback_previous")

    def _remove_runtime_path(path: Path) -> None:
        if path.is_junction():
            path.rmdir()
        elif path.is_symlink() or path.is_file():
            path.unlink()
        elif path.exists():
            _rmtree(path)

    if staging.exists() or staging.is_symlink():
        _remove_runtime_path(staging)
    if backup.exists() or backup.is_symlink():
        raise RuntimeError(
            f"Runtime rollback previous-runtime backup still exists: {backup}"
        )
    staging.mkdir(parents=True)
    _copy_snapshot_manifest(snapshot, staging, manifest)
    _verify_snapshot_manifest_at_root(staging, manifest)
    if _build_snapshot_manifest(
        staging,
        exclude_completion_marker=False,
    ) != manifest:
        raise RuntimeError(
            "Runtime rollback staging tree does not match snapshot manifest"
        )
    if _build_snapshot_manifest(
        snapshot,
        exclude_completion_marker=False,
    ) != manifest:
        raise RuntimeError(
            "Runtime snapshot integrity manifest changed during rollback"
        )
    previous_runtime_moved = False
    if target.exists():
        os.replace(target, backup)
        previous_runtime_moved = True
    try:
        os.replace(staging, target)
    except Exception as install_error:
        if previous_runtime_moved:
            try:
                os.replace(backup, target)
            except Exception as rollback_error:
                raise RuntimeError(
                    "Runtime rollback install failed and the previous runtime "
                    f"could not be restored; preserved backup: {backup}"
                ) from rollback_error
        raise install_error
    try:
        _verify_snapshot_manifest_at_root(target, manifest)
        if _build_snapshot_manifest(
            target,
            exclude_completion_marker=False,
        ) != manifest:
            raise RuntimeError(
                "Restored runtime tree does not match snapshot manifest"
            )
    except Exception as verification_error:
        try:
            _remove_runtime_path(target)
            if previous_runtime_moved:
                os.replace(backup, target)
        except Exception as rollback_error:
            raise RuntimeError(
                "Restored runtime verification failed and the previous runtime "
                f"could not be restored; preserved backup: {backup}"
            ) from rollback_error
        raise verification_error
    if previous_runtime_moved:
        _remove_runtime_path(backup)
    return True


def _marker_payload(kind: str, owner: str | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "kind": kind,
        "started_at": datetime.now().isoformat(timespec="seconds"),
        "pid": os.getpid(),
    }
    if owner:
        payload["owner"] = owner
    return payload


def _read_update_marker_bytes() -> bytes:
    return _read_bounded_file_bytes(
        UPDATE_MARKER,
        UPDATE_MARKER_MAX_BYTES,
        "update marker",
    )


def _sync_update_marker_directory(path: Path) -> None:
    """Durably publish the marker directory entry on Windows and POSIX."""
    directory = path.resolve(strict=True)
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.LPVOID,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        create_file.restype = wintypes.HANDLE
        flush_file_buffers = kernel32.FlushFileBuffers
        flush_file_buffers.argtypes = [wintypes.HANDLE]
        flush_file_buffers.restype = wintypes.BOOL
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL

        handle = create_file(
            str(directory),
            0x40000000,  # GENERIC_WRITE
            0x00000007,  # FILE_SHARE_READ | WRITE | DELETE
            None,
            3,  # OPEN_EXISTING
            0x02000000,  # FILE_FLAG_BACKUP_SEMANTICS
            None,
        )
        invalid_handle = ctypes.c_void_p(-1).value
        if not handle or int(handle) == invalid_handle:
            raise ctypes.WinError(ctypes.get_last_error())
        primary_error: BaseException | None = None
        try:
            if not flush_file_buffers(handle):
                raise ctypes.WinError(ctypes.get_last_error())
        except BaseException as exc:
            primary_error = exc
            raise
        finally:
            close_error: BaseException | None = None
            try:
                if not close_handle(handle):
                    close_error = ctypes.WinError(ctypes.get_last_error())
            except BaseException as exc:
                close_error = exc
            if close_error is not None:
                if primary_error is None:
                    raise close_error
                try:
                    primary_error.add_note(
                        "close update marker directory after sync failure: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        return

    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    directory_fd = os.open(str(directory), flags)
    primary_error = None
    try:
        os.fsync(directory_fd)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            os.close(directory_fd)
        except BaseException as close_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "close update marker directory after sync failure: "
                    f"{type(close_error).__name__}: {close_error}"
                )
            except BaseException:
                pass


def _claim_update_marker(*, force: bool) -> _UpdateMarkerClaim:
    owner = uuid.uuid4().hex
    if update_marker_exists(UPDATE_MARKER.parent):
        if not force:
            raise RuntimeError(
                "Ein vorheriges Update wurde nicht sauber beendet (.update_in_progress vorhanden). "
                "Pruefe den Installationsordner oder installiere die aktuelle Version erneut. "
                "Nur fuer Support/Debugging den Updater manuell mit --force starten."
            )
        try:
            original = _read_update_marker_bytes()
        except (OSError, ValueError) as exc:
            raise RuntimeError("Vorhandener Update-Marker ist nicht sicher lesbar.") from exc
        def unique_marker_fields(pairs):
            value = {}
            for key, item in pairs:
                if key in value:
                    raise ValueError("ambiguous update marker")
                value[key] = item
            return value

        try:
            marker_text = original.decode("utf-8-sig")
        except UnicodeError as exc:
            raise RuntimeError("Vorhandener Update-Marker ist nicht eindeutig lesbar.") from exc
        # Keep support for the old plain-text marker, but never reinterpret a
        # damaged JSON barrier or a recognizable storage operation as that form.
        if "sqlite_offline_storage_operation_v1" in marker_text:
            raise RuntimeError(
                "SQLite-Speicher-Recovery ist offen; --force darf diese Barriere nicht uebernehmen."
            )
        try:
            previous_operation = json.loads(marker_text, object_pairs_hook=unique_marker_fields)
        except ValueError as exc:
            if marker_text.lstrip().startswith(("{", "[")):
                raise RuntimeError("Vorhandener JSON-Update-Marker ist nicht eindeutig lesbar.") from exc
            previous_operation = None
        if (type(previous_operation) is dict
                and previous_operation.get("kind") == "sqlite_offline_storage_operation_v1"):
            raise RuntimeError(
                "SQLite-Speicher-Recovery ist offen; --force darf diese Barriere nicht uebernehmen."
            )
        # A previous creator may have failed after file fsync but before the
        # directory barrier. Force recovery must heal that exact uncertainty
        # before it is allowed to mutate the product tree.
        _sync_update_marker_directory(UPDATE_MARKER.parent)
        return _UpdateMarkerClaim(owner=owner, created=False, original=original)

    UPDATE_MARKER.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(_marker_payload("preflight", owner)) + "\n"
    try:
        with UPDATE_MARKER.open("x", encoding="utf-8", newline="\n") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
    except FileExistsError as exc:
        raise RuntimeError("Ein anderer Updater hat die Update-Barriere uebernommen.") from exc
    except Exception:
        try:
            UPDATE_MARKER.unlink()
        except OSError:
            pass
        raise
    # Keep the marker if this barrier fails: its visible presence is the only
    # safe recovery state until an explicit force retry confirms durability.
    _sync_update_marker_directory(UPDATE_MARKER.parent)
    return _UpdateMarkerClaim(owner=owner, created=True)


def _read_update_marker() -> dict[str, Any] | None:
    try:
        data = _read_bounded_json_file(
            UPDATE_MARKER,
            UPDATE_MARKER_MAX_BYTES,
            "update marker",
            encoding="utf-8",
        )
    except (OSError, ValueError, TypeError):
        return None
    return data if isinstance(data, dict) else None


def _write_update_marker(kind: str, *, owner: str | None = None) -> None:
    _write_update_status("running", f"Update laeuft ({kind})")
    _atomic_write_text(
        UPDATE_MARKER,
        json.dumps(_marker_payload(kind, owner)) + "\n",
    )


def _clear_update_marker(
    *,
    expected_owner: str | None = None,
    expected_kind: str | None = None,
    expected_bytes: bytes | None = None,
) -> bool:
    if expected_bytes is not None:
        try:
            if _read_update_marker_bytes() != expected_bytes:
                return False
        except (OSError, ValueError):
            return False
    if expected_owner is not None or expected_kind is not None:
        data = _read_update_marker()
        if data is None:
            return False
        if expected_owner is not None and data.get("owner") != expected_owner:
            return False
        if expected_kind is not None and data.get("kind") != expected_kind:
            return False
    try:
        UPDATE_MARKER.unlink()
    except FileNotFoundError:
        return True
    _sync_update_marker_directory(UPDATE_MARKER.parent)
    return True


def _verify_updated_tree() -> None:
    missing = [rel for rel in REQUIRED_RELEASE_ITEMS if not (ROOT / rel).exists()]
    if missing:
        raise RuntimeError("Update unvollstaendig, Dateien fehlen: " + ", ".join(missing))
    _verify_deploy_manifest_hashes()
    compile_files = [rel for rel in SMOKE_FILES if rel.endswith(".py")]
    for rel in compile_files:
        path = ROOT / rel
        try:
            raw = _read_bounded_file_bytes(
                path,
                UPDATE_SMOKE_SOURCE_MAX_BYTES_BY_PATH.get(rel, UPDATE_SMOKE_SOURCE_MAX_BYTES),
                f"smoke source {rel}",
            )
            encoding, _lines = tokenize.detect_encoding(io.BytesIO(raw).readline)
            source = raw.decode(encoding)
            compile(source, str(path), "exec")
        except Exception as exc:
            raise RuntimeError(f"Update-Smoke fehlgeschlagen fuer {rel}: {exc}") from exc
    try:
        import bot_utils.pnl_view as pnl_view  # type: ignore

        required = [
            "futures_state_age_sec",
            "futures_unrealized_from_row",
            "is_futures_state_fresh",
            "is_state_file_fresh",
            "spot_unrealized_pnl",
            "state_file_age_sec",
        ]
        missing_attrs = [name for name in required if not hasattr(pnl_view, name)]
        if missing_attrs:
            raise AttributeError(", ".join(missing_attrs))
    except Exception as exc:
        raise RuntimeError(f"Update-Smoke fehlgeschlagen fuer bot_utils.pnl_view: {exc}") from exc


def _manifest_file_stat(root: Path, path: Path) -> os.stat_result | None:
    path, root = _root_bound_absolute(path, root, label="manifest file")
    _assert_existing_directory_chain(root, path.parent, label="manifest directory")
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if _path_is_reparse(path) or not stat.S_ISREG(info.st_mode):
        raise RuntimeError(f"manifest file is a link, reparse point, or non-file: {path}")
    return info


def _rewrite_manifest_file_from_index(rel: str) -> bool:
    path = ROOT / rel
    if _is_protected_file(path):
        return False
    try:
        if _manifest_file_stat(ROOT, path) is not None:
            path.unlink()
        path.parent.mkdir(parents=True, exist_ok=True)
        _manifest_file_stat(ROOT, path)
        result = _run([_git(), "checkout-index", "-f", "--", rel], check=False)
        return result.returncode == 0 and _manifest_file_stat(ROOT, path) is not None
    except Exception:
        return False


def _verify_deploy_manifest_hashes_at(
    root: Path,
    *,
    repair_from_index: bool = False,
    required_paths: tuple[str, ...] = (),
) -> None:
    manifest_path = root / "DEPLOY_MANIFEST.json"
    manifest_info = _manifest_file_stat(root, manifest_path)
    if manifest_info is None:
        raise RuntimeError("Update unvollstaendig, DEPLOY_MANIFEST.json fehlt")
    try:
        manifest = _read_bounded_json_file(
            manifest_path,
            DEPLOY_MANIFEST_JSON_MAX_BYTES,
            "deploy manifest",
            encoding="utf-8-sig",
        )
        current_info = _manifest_file_stat(root, manifest_path)
        if current_info is None or (
            _file_snapshot_signature(current_info) != _file_snapshot_signature(manifest_info)
        ):
            raise RuntimeError("deploy manifest changed during verification")
    except Exception as exc:
        raise RuntimeError(f"Update-Manifest konnte nicht gelesen werden: {exc}") from exc
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise RuntimeError("Update-Manifest ist leer oder ungueltig")

    problems: list[str] = []
    manifest_targets: dict[str, str] = {}

    def verify_file(path: Path, expected_bytes: int, expected_hash: str) -> str | None:
        before = _manifest_file_stat(root, path)
        if before is None:
            return "fehlt"
        if before.st_size != expected_bytes:
            return "Byte-Laenge weicht ab"
        actual_hash = _sha256(path)
        after = _manifest_file_stat(root, path)
        if after is None or _file_snapshot_signature(after) != _file_snapshot_signature(before):
            raise RuntimeError("file changed during manifest verification")
        if actual_hash != expected_hash:
            return "Hash weicht ab"
        return None

    for item in files:
        if not isinstance(item, dict):
            problems.append("<invalid item>")
            continue
        rel = _normalize_update_rel(item.get("path"))
        if rel is None or _is_forbidden_update_file(rel):
            problems.append(str(item.get("path") or "<empty>"))
            continue
        target_key = _windows_manifest_target_key(rel)
        previous = manifest_targets.get(target_key)
        if previous is not None:
            problems.append(
                f"{rel}: duplicate manifest target path ({previous})"
            )
            continue
        manifest_targets[target_key] = rel
        expected_hash = str(item.get("sha256") or "").strip().lower()
        expected_bytes = item.get("bytes")
        if not re.fullmatch(r"[0-9a-f]{64}", expected_hash):
            problems.append(f"{rel}: manifest hash fehlt/ungueltig")
            continue
        if (
            isinstance(expected_bytes, bool)
            or not isinstance(expected_bytes, int)
            or expected_bytes < 0
        ):
            problems.append(f"{rel}: manifest Byte-Laenge fehlt/ungueltig")
            continue
        path = root / rel
        try:
            problem = verify_file(path, expected_bytes, expected_hash)
            if (
                problem is not None
                and repair_from_index
                and root == ROOT
                and _rewrite_manifest_file_from_index(rel)
            ):
                problem = verify_file(path, expected_bytes, expected_hash)
            if problem is not None:
                problems.append(f"{rel}: {problem}")
        except Exception as exc:
            problems.append(f"{rel}: {exc}")
    if problems:
        raise RuntimeError(
            "Update-Manifest-Pruefung fehlgeschlagen: "
            + "; ".join(problems[:20])
        )
    file_count = manifest.get("file_count")
    if (
        isinstance(file_count, bool)
        or not isinstance(file_count, int)
        or file_count != len(files)
    ):
        raise RuntimeError(
            "Update-Manifest-Pruefung fehlgeschlagen: file_count stimmt nicht"
        )
    build = hashlib.sha256()
    for item in files:
        rel = _normalize_update_rel(item.get("path"))
        build.update(rel.encode("utf-8"))
        build.update(str(item.get("sha256")).strip().lower().encode("ascii"))
    expected_build_id = build.hexdigest()[:16]
    if manifest.get("build_id") != expected_build_id:
        raise RuntimeError(
            "Update-Manifest-Pruefung fehlgeschlagen: build_id stimmt nicht"
        )
    missing = [
        rel for rel in required_paths
        if manifest_targets.get(_windows_manifest_target_key(rel)) != rel
    ]
    if missing:
        raise RuntimeError(
            "Update-Manifest-Pruefung fehlgeschlagen: Update-Smoke-Dateien fehlen im Manifest: "
            + ", ".join(missing[:20])
        )


def _verify_deploy_manifest_hashes() -> None:
    _verify_deploy_manifest_hashes_at(ROOT, required_paths=tuple(SMOKE_FILES))


def _verify_runtime_presence_contract(root: Path) -> None:
    """Only an intact, root-bound installation can substitute Windows exclusion for unreadable argv."""
    from core import paths
    from launcher.tool_processes import KNOWN_TOOL_MODULES

    # In a release source without tests, selftest deliberately skips the guard.
    unguarded_selftest = root.name.endswith("_Release") and not (root / "tests").is_dir()
    if (root != ROOT or root != paths.PROJECT_ROOT or paths.LOGS_DIR != root / "logs"
            or paths.DB_PATH != root / "data/trading_bot.db" or unguarded_selftest):
        raise RuntimeError("Installation und Laufzeitpfade stimmen nicht überein.")
    # Runtime entry points hold a shared installation handle until exit.
    # Maintenance helpers serialize through the enclosing lifecycle lock.
    required = (
        "update_barrier.py", "launcher.pyw", "setup_wizard.pyw", "launcher/main.py",
        "launcher/supervisor.py", "launcher/tool_processes.py", "tools/dashboard.py",
        "bots/_bootstrap.py", "tools/reset_cross_risk_epoch.py",
        "tools/update_launcher.py", "tools/update_from_git.py",
        *(f"bots/main_bot_{name}.py" for name in ("aggressive", "balanced", "cross", "futures", "trendfut")),
        *(module.replace(".", "/") + ".py" for module in KNOWN_TOOL_MODULES),
    )
    _verify_deploy_manifest_hashes_at(root, required_paths=required)


@contextmanager
def verified_install_lease(root: Path):
    """Call under the lifecycle lock, before touching the installed payload."""
    with exclusive_install_presence(root):
        _verify_runtime_presence_contract(root)
        yield


def _verify_update_source_tree(source_root: Path) -> None:
    """Verify every source byte before bootstrap copies or runtime mutation."""
    _verify_deploy_manifest_hashes_at(source_root)


def _verify_before_dependency_install() -> None:
    """Establish complete installed-tree integrity before pip or import code."""
    _verify_deploy_manifest_hashes()


def _split_git_paths(stdout: str) -> list[str]:
    if "\0" in stdout:
        return [part.strip() for part in stdout.split("\0") if part.strip()]
    return [line.strip() for line in stdout.splitlines() if line.strip()]


def _tracked_files(cwd: Path) -> list[str]:
    r = _run(
        [_git(), "ls-files", "-z"],
        cwd=cwd,
        max_output_bytes=GIT_PATH_LIST_MAX_OUTPUT_BYTES,
    )
    return _split_git_paths(r.stdout or "")


def _verify_no_tracked_runtime_files(cwd: Path) -> None:
    bad = [
        rel for rel in _tracked_files(cwd)
        if rel.replace("\\", "/").lower().startswith(BLOCKED_TRACKED_PREFIXES)
        or rel.replace("\\", "/").lower() in PROTECTED_FILE_SET_LOWER
    ]
    if bad:
        raise RuntimeError(
            "Update-Repo enthaelt Runtime/User-Dateien, Update abgebrochen: "
            + ", ".join(bad[:20])
        )


def _tree_paths_for_ref(git: str, ref: str) -> list[str]:
    r = _run(
        [git, "ls-tree", "-r", "-z", "--name-only", ref],
        check=False,
        max_output_bytes=GIT_PATH_LIST_MAX_OUTPUT_BYTES,
    )
    if r.returncode != 0:
        raise RuntimeError(f"Update-Tree {ref} konnte nicht geprueft werden.")
    return [line.strip().replace("\\", "/") for line in _split_git_paths(r.stdout or "")]


def _manifest_paths_from_items(
    files: Any,
    exists: Any,
    missing_label: str,
) -> set[str]:
    if not isinstance(files, list) or not files:
        raise RuntimeError("Update-Manifest ist leer oder ungueltig")
    paths = {"DEPLOY_MANIFEST.json"}
    bad: list[str] = []
    manifest_targets = {_windows_manifest_target_key("DEPLOY_MANIFEST.json")}
    for item in files:
        if not isinstance(item, dict):
            continue
        rel_raw = str(item.get("path") or "").replace("\\", "/")
        rel = _normalize_update_rel(rel_raw)
        if not rel:
            bad.append(rel_raw or "<empty>")
            continue
        if _is_forbidden_update_file(rel):
            bad.append(rel)
            continue
        target_key = _windows_manifest_target_key(rel)
        if target_key in manifest_targets:
            bad.append(f"duplicate manifest target path: {rel}")
            continue
        manifest_targets.add(target_key)
        if not exists(rel):
            raise RuntimeError(f"{missing_label}: {rel}")
        paths.add(rel)
    if bad:
        raise RuntimeError(
            "Update-Manifest enthaelt nicht erlaubte Dateien: "
            + ", ".join(bad[:20])
        )
    return paths


def _ref_release_manifest_paths(git: str, ref: str, tree_paths: list[str]) -> set[str]:
    object_ref = f"{ref}:DEPLOY_MANIFEST.json"
    size_result = _run([git, "cat-file", "-s", object_ref], check=False)
    if size_result.returncode != 0:
        raise RuntimeError("Update-Repo enthaelt kein DEPLOY_MANIFEST.json")
    try:
        object_size = int((size_result.stdout or "").strip())
    except (TypeError, ValueError) as exc:
        raise RuntimeError("Update-Manifest object size is malformed") from exc
    if object_size < 0 or object_size > DEPLOY_MANIFEST_JSON_MAX_BYTES:
        raise RuntimeError(
            "deploy manifest exceeds size limit "
            f"({DEPLOY_MANIFEST_JSON_MAX_BYTES} bytes)"
        )
    r = _run([git, "show", object_ref], check=False)
    if r.returncode != 0:
        raise RuntimeError("Update-Repo enthaelt kein DEPLOY_MANIFEST.json")
    try:
        manifest = _loads_bounded_json_text(
            r.stdout or "",
            DEPLOY_MANIFEST_JSON_MAX_BYTES,
            "deploy manifest",
        )
    except Exception as exc:
        raise RuntimeError(f"Update-Manifest konnte nicht gelesen werden: {exc}") from exc
    tree_set = set(tree_paths)
    return _manifest_paths_from_items(
        manifest.get("files"),
        lambda rel: rel in tree_set,
        "Update-Manifest verweist auf fehlende Datei",
    )


def _verify_ref_has_no_runtime_files(git: str, ref: str) -> None:
    raw_tree_paths = _tree_paths_for_ref(git, ref)
    tree_paths: list[str] = []
    bad: list[str] = []
    for raw in raw_tree_paths:
        rel = _normalize_update_rel(raw)
        if rel is None or _is_forbidden_update_file(rel):
            bad.append(raw)
            continue
        tree_paths.append(rel)
    allowed_paths = _ref_release_manifest_paths(git, ref, tree_paths)
    if bad:
        raise RuntimeError(
            "Update-Repo enthaelt nicht erlaubte Dateien, Update abgebrochen: "
            + ", ".join(bad[:20])
        )
    extra = [rel for rel in tree_paths if rel not in allowed_paths]
    if extra:
        raise RuntimeError(
            "Update-Repo enthaelt Dateien ausserhalb des Release-Manifests, "
            "Update abgebrochen: "
            + ", ".join(extra[:20])
        )


def _tracked_protected_files() -> list[str]:
    r = _run([_git(), "ls-files", "-z", "--", *PROTECTED_FILES], check=False)
    if r.returncode != 0:
        raise RuntimeError(
            "Lokale Git-User-Dateien konnten nicht sicher ermittelt werden."
        )
    return _split_git_paths(r.stdout or "")


def _tracked_blocked_runtime_files() -> list[str]:
    bad = []
    tracked = _tracked_files(ROOT)
    for line in tracked:
        rel = line.strip().replace("\\", "/")
        if rel.lower().startswith(BLOCKED_TRACKED_PREFIXES):
            bad.append(rel)
    return bad


def _rel_posix(path: Path) -> str:
    try:
        return path.resolve().relative_to(ROOT.resolve()).as_posix()
    except ValueError:
        return ""


def _is_protected_local_config_rel(rel: str) -> bool:
    return _is_private_local_config_rel(rel)


def _is_protected_file(path: Path) -> bool:
    rel = _rel_posix(path)
    rel_key = rel.lower()
    protected_keys = {item.lower() for item in PROTECTED_FILE_SET}
    return (
        rel_key in protected_keys
        or _is_protected_local_config_rel(rel)
        or _is_rotated_log_rel(rel)
    )


def _dir_contains_protected_file(path: Path) -> bool:
    prefix = _rel_posix(path).rstrip("/")
    if not prefix:
        return False
    prefix_key = prefix.lower()
    protected_keys = {item.lower() for item in PROTECTED_FILE_SET}
    if any(rel.startswith(prefix_key + "/") for rel in protected_keys):
        return True
    try:
        return any(child.is_file() and _is_protected_file(child)
                   for child in path.rglob("*"))
    except OSError:
        return False


def _remove_path_preserving_protected(
    path: Path,
    errors: list[str] | None = None,
) -> None:
    if path.is_junction():
        try:
            path.rmdir()
        except OSError as exc:
            if errors is not None:
                errors.append(f"{_rel_posix(path) or path.name}: {exc}")
        return
    if not path.exists():
        return
    if path.is_file() or path.is_symlink():
        if _is_protected_file(path):
            return
        try:
            path.unlink()
        except OSError as exc:
            if errors is not None:
                errors.append(f"{_rel_posix(path) or path.name}: {exc}")
        return
    if not path.is_dir():
        return
    for child in list(path.iterdir()):
        _remove_path_preserving_protected(child, errors)
    if not _dir_contains_protected_file(path):
        try:
            path.rmdir()
        except OSError as exc:
            if errors is not None:
                errors.append(f"{_rel_posix(path) or path.name}: {exc}")


def _clean_nonprotected_code() -> None:
    errors: list[str] = []
    for name in CODE_DIRS:
        path = ROOT / name
        if path.exists():
            _remove_path_preserving_protected(path, errors)
    for path in ROOT.iterdir():
        if (path.name.lower() in PROTECTED_DIR_SET_LOWER or path.name == ".git"
                or path.name == UPDATE_MARKER.name):
            continue
        if path.is_dir():
            _remove_path_preserving_protected(path, errors)
            continue
        if path.is_file() and not _is_protected_file(path):
            try:
                path.unlink()
            except OSError as exc:
                errors.append(f"{_rel_posix(path) or path.name}: {exc}")
    if errors:
        raise RuntimeError(
            "Update cleanup failed; stale code may still be present: "
            + " | ".join(errors[:10])
        )


def _is_forbidden_update_file(rel: str) -> bool:
    rel_posix = _normalize_update_rel(rel)
    if rel_posix is None:
        return True
    rel_key = rel_posix.lower()
    protected_keys = {path.lower() for path in PROTECTED_FILE_SET}
    if (
        rel_key in protected_keys
        or _is_protected_local_config_rel(rel_posix)
        or _is_rotated_log_rel(rel_posix)
    ):
        return True
    if rel_key == "deploy_manifest.json":
        return False
    forbidden_prefixes = tuple(prefix.lower() for prefix in UPDATE_FORBIDDEN_PREFIXES)
    if any(rel_key.startswith(prefix) for prefix in forbidden_prefixes):
        return True
    name = rel_posix.rsplit("/", 1)[-1]
    name_key = name.lower()
    suffix = Path(name_key).suffix.lower()
    forbidden_names = {item.lower() for item in UPDATE_FORBIDDEN_NAMES}
    if name_key in forbidden_names or suffix in UPDATE_FORBIDDEN_SUFFIXES:
        return True
    stem = Path(name_key).stem.lower()
    if name_key.startswith(("id_rsa", "id_dsa", "id_ecdsa", "id_ed25519")):
        return True
    return any(marker in stem for marker in ("secret", "token", "private"))


def _release_manifest_paths(src_repo: Path) -> set[str]:
    manifest_path = src_repo / "DEPLOY_MANIFEST.json"
    if not manifest_path.exists():
        raise RuntimeError("Update-Repo enthaelt kein DEPLOY_MANIFEST.json")
    try:
        manifest = _read_bounded_json_file(
            manifest_path,
            DEPLOY_MANIFEST_JSON_MAX_BYTES,
            "deploy manifest",
            encoding="utf-8-sig",
        )
    except Exception as exc:
        raise RuntimeError(f"Update-Manifest konnte nicht gelesen werden: {exc}") from exc
    return _manifest_paths_from_items(
        manifest.get("files"),
        lambda rel: (src_repo / rel).is_file(),
        "Update-Manifest verweist auf fehlende Datei",
    )


def _repo_tree_file_paths(src_repo: Path) -> list[str]:
    paths: list[str] = []
    for path in src_repo.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(src_repo).as_posix()
        if rel.startswith(".git/"):
            continue
        paths.append(rel)
    return paths


def _verify_repo_tree_matches_manifest(src_repo: Path) -> None:
    raw_tree_paths = _repo_tree_file_paths(src_repo)
    tree_paths: list[str] = []
    bad: list[str] = []
    for raw in raw_tree_paths:
        rel = _normalize_update_rel(raw)
        if rel is None or _is_forbidden_update_file(rel):
            bad.append(raw)
            continue
        tree_paths.append(rel)
    allowed_paths = _release_manifest_paths(src_repo)
    if bad:
        raise RuntimeError(
            "Update-Repo enthaelt nicht erlaubte Dateien, Update abgebrochen: "
            + ", ".join(bad[:20])
        )
    extra = [rel for rel in tree_paths if rel not in allowed_paths]
    if extra:
        raise RuntimeError(
            "Update-Repo enthaelt Dateien ausserhalb des Release-Manifests, "
            "Update abgebrochen: "
            + ", ".join(extra[:20])
        )


def _copy_tracked_tree(src_repo: Path) -> None:
    _verify_repo_tree_matches_manifest(src_repo)
    _verify_update_source_tree(src_repo)
    allowed_paths = _release_manifest_paths(src_repo)
    for rel in sorted(allowed_paths):
        rel_posix = Path(rel).as_posix()
        if (
            rel_posix in PROTECTED_FILE_SET
            or _is_protected_local_config_rel(rel_posix)
            or _is_rotated_log_rel(rel_posix)
        ):
            continue
        src = src_repo / rel
        dst = ROOT / rel
        if src.is_file():
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
    src_git = src_repo / ".git"
    dst_git = ROOT / ".git"
    if dst_git.exists():
        _rmtree(dst_git)
    shutil.copytree(src_git, dst_git)


def _snapshot_source_is_reparse_link(path: Path) -> bool:
    try:
        if path.is_symlink() or path.is_junction():
            return True
        attributes = getattr(path.lstat(), "st_file_attributes", 0)
    except OSError as exc:
        raise RuntimeError(
            f"Snapshot source could not be inspected: {path}"
        ) from exc
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(reparse_flag and attributes & reparse_flag)


def _validate_snapshot_source(path: Path, *, ignore=None) -> None:
    if ignore is not None and ignore(path):
        return
    if _snapshot_source_is_reparse_link(path):
        raise RuntimeError(
            f"Snapshot source contains a junction, symlink, or reparse point: {path}"
        )
    try:
        if path.is_dir():
            for child in path.iterdir():
                _validate_snapshot_source(child, ignore=ignore)
        elif not path.is_file():
            raise RuntimeError(f"Snapshot source has unsupported type: {path}")
    except OSError as exc:
        raise RuntimeError(f"Snapshot source could not be read: {path}") from exc


def _copy_snapshot_source(
    path: Path,
    target: Path,
    *,
    merge_existing_dirs: bool = False,
    ignore=None,
) -> None:
    if ignore is not None and ignore(path):
        return
    # Recheck while copying so a link introduced after preflight is not
    # traversed into an external tree.
    if _snapshot_source_is_reparse_link(path):
        raise RuntimeError(
            f"Snapshot source became a junction, symlink, or reparse point: {path}"
        )
    if path.is_dir():
        target_exists = target.exists() or target.is_symlink()
        if target_exists:
            if not merge_existing_dirs:
                raise RuntimeError(f"Snapshot target already exists: {target}")
            if _snapshot_source_is_reparse_link(target) or not target.is_dir():
                raise RuntimeError(
                    f"Snapshot target is not a regular directory: {target}"
                )
        else:
            target.mkdir(parents=True)
        for child in path.iterdir():
            _copy_snapshot_source(
                child,
                target / child.name,
                merge_existing_dirs=merge_existing_dirs,
                ignore=ignore,
            )
        return
    if path.is_file():
        target_exists = target.exists() or target.is_symlink()
        if target_exists and _snapshot_source_is_reparse_link(target):
            raise RuntimeError(
                f"Snapshot target is a junction, symlink, or reparse point: "
                f"{target}"
            )
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
        return
    raise RuntimeError(f"Snapshot source has unsupported type: {path}")


def _snapshot_file_sha256(path: Path) -> str:
    try:
        return _sha256(path)
    except OSError as exc:
        raise RuntimeError(f"Snapshot file could not be read: {path}") from exc


def _build_snapshot_manifest(
    snapshot: Path,
    *,
    exclude_completion_marker: bool = True,
) -> dict[str, Any]:
    snapshot = io_path(snapshot)
    if _snapshot_source_is_reparse_link(snapshot) or not snapshot.is_dir():
        raise RuntimeError(f"Snapshot root is not a regular directory: {snapshot}")
    entries: list[dict[str, Any]] = []

    def _visit(directory: Path) -> None:
        try:
            children = sorted(directory.iterdir(), key=lambda item: item.name)
        except OSError as exc:
            raise RuntimeError(
                f"Snapshot directory could not be read: {directory}"
            ) from exc
        for child in children:
            if (
                exclude_completion_marker
                and directory == snapshot
                and child.name == SNAPSHOT_COMPLETE
            ):
                continue
            if _snapshot_source_is_reparse_link(child):
                raise RuntimeError(
                    "Snapshot source contains a junction, symlink, or reparse "
                    f"point: {child}"
                )
            relative = child.relative_to(snapshot).as_posix()
            if child.is_dir():
                entries.append({"path": relative, "type": "dir"})
                _visit(child)
            elif child.is_file():
                try:
                    size = child.stat().st_size
                except OSError as exc:
                    raise RuntimeError(
                        f"Snapshot file could not be inspected: {child}"
                    ) from exc
                entries.append(
                    {
                        "path": relative,
                        "type": "file",
                        "size": size,
                        "sha256": _snapshot_file_sha256(child),
                    }
                )
            else:
                raise RuntimeError(f"Snapshot source has unsupported type: {child}")

    _visit(snapshot)
    return {"version": 1, "entries": entries}


def _verify_snapshot_manifest_at_root(root: Path, manifest: dict[str, Any]) -> None:
    root = io_path(root)
    entries = manifest.get("entries")
    if manifest.get("version") != 1 or not isinstance(entries, list):
        raise RuntimeError("Snapshot manifest has an unsupported format")
    for entry in entries:
        if not isinstance(entry, dict):
            raise RuntimeError("Snapshot manifest contains an invalid entry")
        relative = entry.get("path")
        kind = entry.get("type")
        if (
            not isinstance(relative, str)
            or not relative
            or "\\" in relative
            or any(part in ("", ".", "..") for part in relative.split("/"))
        ):
            raise RuntimeError("Snapshot manifest contains an unsafe path")
        target = root.joinpath(*relative.split("/"))
        if not (target.exists() or target.is_symlink()):
            raise RuntimeError(f"Snapshot integrity check failed: missing {relative}")
        if _snapshot_source_is_reparse_link(target):
            raise RuntimeError(
                f"Snapshot integrity check failed: reparse target {relative}"
            )
        if kind == "dir":
            if not target.is_dir():
                raise RuntimeError(
                    f"Snapshot integrity check failed: expected directory {relative}"
                )
            continue
        if kind != "file" or not target.is_file():
            raise RuntimeError(
                f"Snapshot integrity check failed: expected file {relative}"
            )
        try:
            size = target.stat().st_size
        except OSError as exc:
            raise RuntimeError(
                f"Snapshot target could not be inspected: {relative}"
            ) from exc
        if size != entry.get("size") or _snapshot_file_sha256(target) != entry.get(
            "sha256"
        ):
            raise RuntimeError(
                f"Snapshot integrity check failed: content mismatch {relative}"
            )


def _copy_snapshot_manifest(
    snapshot: Path,
    target_root: Path,
    manifest: dict[str, Any],
) -> None:
    """Copy only manifest-bound entries; never enumerate mutable source dirs."""
    snapshot = io_path(snapshot)
    target_root = io_path(target_root)
    entries = manifest.get("entries")
    if not isinstance(entries, list):
        raise RuntimeError("Snapshot manifest has an unsupported format")
    for entry in entries:
        relative = entry["path"]
        source = snapshot.joinpath(*relative.split("/"))
        target = target_root.joinpath(*relative.split("/"))
        if not (source.exists() or source.is_symlink()):
            raise RuntimeError(f"Snapshot integrity check failed: missing {relative}")
        if _snapshot_source_is_reparse_link(source):
            raise RuntimeError(
                f"Snapshot integrity check failed: reparse source {relative}"
            )
        if entry["type"] == "dir":
            if not source.is_dir():
                raise RuntimeError(
                    f"Snapshot integrity check failed: expected directory {relative}"
                )
            if target.exists() or target.is_symlink():
                if _snapshot_source_is_reparse_link(target) or not target.is_dir():
                    raise RuntimeError(
                        f"Snapshot target is not a regular directory: {target}"
                    )
            else:
                target.mkdir(parents=True)
            continue
        if not source.is_file():
            raise RuntimeError(
                f"Snapshot integrity check failed: expected file {relative}"
            )
        try:
            source_size = source.stat().st_size
        except OSError as exc:
            raise RuntimeError(
                f"Snapshot source could not be inspected: {relative}"
            ) from exc
        if (
            source_size != entry["size"]
            or _snapshot_file_sha256(source) != entry["sha256"]
        ):
            raise RuntimeError(
                f"Snapshot integrity check failed: source changed {relative}"
            )
        if (target.exists() or target.is_symlink()) and _snapshot_source_is_reparse_link(
            target
        ):
            raise RuntimeError(
                f"Snapshot target is a junction, symlink, or reparse point: {target}"
            )
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)


def _verify_exact_git_metadata(root: Path, manifest: dict[str, Any]) -> None:
    entries = manifest.get("entries")
    if not isinstance(entries, list):
        raise RuntimeError("Snapshot manifest has an unsupported format")
    git_entries = [
        entry
        for entry in entries
        if isinstance(entry, dict)
        and (
            entry.get("path") == ".git"
            or str(entry.get("path", "")).startswith(".git/")
        )
    ]
    target = root / ".git"
    if not git_entries:
        if target.exists() or target.is_symlink():
            raise RuntimeError(
                "Snapshot Git metadata integrity check failed: unexpected .git"
            )
        return
    root_entries = [entry for entry in git_entries if entry.get("path") == ".git"]
    if len(root_entries) != 1:
        raise RuntimeError("Snapshot Git metadata manifest is inconsistent")
    if root_entries[0].get("type") == "file":
        if len(git_entries) != 1:
            raise RuntimeError("Snapshot Git metadata manifest is inconsistent")
        return
    if root_entries[0].get("type") != "dir":
        raise RuntimeError("Snapshot Git metadata manifest is inconsistent")
    expected = {
        "version": 1,
        "entries": [
            {**entry, "path": entry["path"][5:]}
            for entry in git_entries
            if entry.get("path") != ".git"
        ],
    }
    actual = _build_snapshot_manifest(
        target, exclude_completion_marker=False
    )
    if actual != expected:
        raise RuntimeError(
            "Snapshot Git metadata integrity check failed: tree mismatch"
        )


def _snapshot_current_app(dst: Path) -> None:
    dst.mkdir(parents=True, exist_ok=True)
    if _snapshot_source_is_reparse_link(dst) or not dst.is_dir():
        raise RuntimeError(f"Snapshot destination is not a regular directory: {dst}")
    if any(dst.iterdir()):
        raise RuntimeError(f"Snapshot destination is not empty: {dst}")
    items = [
        item for item in ROOT.iterdir()
        if (
            item.name.lower() not in PROTECTED_DIR_SET_LOWER
            and item.name != UPDATE_MARKER.name
        )
    ]
    for item in items:
        _validate_snapshot_source(item)
    for item in items:
        _copy_snapshot_source(item, dst / item.name)
    manifest = _build_snapshot_manifest(dst)
    marker = dst / SNAPSHOT_COMPLETE
    marker_tmp = dst / f"{SNAPSHOT_COMPLETE}.tmp"
    marker_tmp.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")),
        encoding="ascii",
    )
    os.replace(marker_tmp, marker)


def _restore_app_snapshot(snapshot: Path) -> bool:
    marker = snapshot / SNAPSHOT_COMPLETE
    manifest = None
    try:
        complete = (
            not _snapshot_source_is_reparse_link(snapshot)
            and snapshot.is_dir()
            and not _snapshot_source_is_reparse_link(marker)
            and marker.is_file()
        )
        if complete:
            candidate = _read_bounded_json_file(
                marker,
                APP_SNAPSHOT_MANIFEST_MAX_BYTES,
                "app snapshot manifest",
                encoding="ascii",
            )
            if isinstance(candidate, dict):
                manifest = candidate
            else:
                complete = False
    except (OSError, UnicodeError, ValueError, RuntimeError):
        complete = False
    if not complete or manifest is None:
        _print("Rollback skipped: no complete app snapshot exists.")
        return False
    actual_manifest = _build_snapshot_manifest(snapshot)
    if actual_manifest != manifest:
        raise RuntimeError("Snapshot integrity manifest does not match snapshot content")
    _clean_nonprotected_code()
    git_target = ROOT / ".git"
    if git_target.exists() or git_target.is_symlink():
        git_errors: list[str] = []
        _remove_path_preserving_protected(git_target, git_errors)
        if git_errors or git_target.exists() or git_target.is_symlink():
            detail = " | ".join(git_errors[:3]) or "target still exists"
            raise RuntimeError(
                f"Snapshot rollback could not replace Git metadata: {detail}"
            )
    if _build_snapshot_manifest(snapshot) != manifest:
        raise RuntimeError("Snapshot integrity manifest changed during rollback")
    _copy_snapshot_manifest(snapshot, ROOT, manifest)
    if _build_snapshot_manifest(snapshot) != manifest:
        raise RuntimeError("Snapshot integrity manifest changed during rollback")
    _verify_snapshot_manifest_at_root(ROOT, manifest)
    _verify_exact_git_metadata(ROOT, manifest)
    return True


def _is_shallow_repo(git: str) -> bool:
    result = _run([git, "rev-parse", "--is-shallow-repository"], check=False)
    if result.returncode != 0:
        raise RuntimeError(
            "Git shallow-repository probe failed "
            f"(returncode {result.returncode})"
        )
    value = (result.stdout or "").strip().lower()
    if value not in {"true", "false"}:
        raise RuntimeError("Git shallow-repository probe returned malformed output")
    return value == "true"


def _is_ancestor(git: str, ancestor: str, descendant: str) -> bool:
    result = _run(
        [git, "merge-base", "--is-ancestor", ancestor, descendant],
        check=False,
    )
    if result.returncode not in {0, 1}:
        raise RuntimeError(
            f"Git ancestry probe failed (returncode {result.returncode})"
        )
    return result.returncode == 0


def _configure_git_manifest_checkout(git: str, cwd: Path | None = None) -> None:
    """Keep working-tree bytes stable for DEPLOY_MANIFEST verification."""
    repo = cwd or ROOT
    _run([git, "config", "core.autocrlf", "false"], cwd=repo)
    _run([git, "config", "core.eol", "lf"], cwd=repo)


def _force_git_manifest_checkout(git: str, cwd: Path | None = None) -> None:
    """Rewrite tracked files from the index after changing line-ending config."""
    repo = cwd or ROOT
    _configure_git_manifest_checkout(git, repo)
    _run([git, "checkout-index", "-f", "-a"], cwd=repo)


@dataclass(frozen=True)
class _ManagedPayloadFile:
    path: str
    size: int
    sha256: str


def _managed_payload(root: Path, *, manifest_oid: str | None = None) -> dict[str, _ManagedPayloadFile]:
    manifest_path = root / "DEPLOY_MANIFEST.json"
    raw = _read_bounded_file_bytes(manifest_path, DEPLOY_MANIFEST_JSON_MAX_BYTES, "deploy manifest")
    _verify_deploy_manifest_hashes_at(root)
    digest = hashlib.sha256(raw).hexdigest()
    if _sha256(manifest_path) != digest:
        raise RuntimeError("Managed deploy manifest changed while preparing update")
    if manifest_oid is not None:
        _verify_manifest_blob(raw, manifest_oid)
    manifest = json.loads(raw.decode("utf-8-sig"))
    files = [_ManagedPayloadFile(_normalize_update_rel(item["path"]), item["bytes"], item["sha256"].lower())
             for item in manifest["files"]]
    files.append(_ManagedPayloadFile(manifest_path.name, len(raw), digest))
    return {_windows_manifest_target_key(item.path): item for item in files}


def _verify_manifest_blob(raw: bytes, manifest_oid: str) -> None:
    git_blob = f"blob {len(raw)}\0".encode("ascii") + raw
    blob_hash = hashlib.sha1 if len(manifest_oid) == 40 else hashlib.sha256
    if blob_hash(git_blob).hexdigest() != manifest_oid:
        raise RuntimeError("Managed deploy manifest differs from its pinned commit")


def _hold_payload_directories(stack: ExitStack, *parents: Path) -> None:
    from sqlite_storage_operation import _directory_lease

    directories = set()
    for parent in parents:
        parent, root = _root_bound_absolute(parent, ROOT, label="managed payload directory")
        directories.add(root)
        while parent != root:
            directories.add(parent)
            parent = parent.parent
    for directory in sorted(directories, key=lambda item: (len(item.parts), str(item).casefold())):
        before = directory.lstat()
        _assert_real_directory(directory, label="managed payload directory")
        owner = _directory_lease(directory)
        stack.callback(owner.close)
        held = os.fstat(owner.fileno())
        if (before.st_dev, before.st_ino) != (held.st_dev, held.st_ino):
            raise RuntimeError("managed payload directory changed during ownership acquisition")


def _move_owned_payload_file(source: Path, target: Path, expected: _ManagedPayloadFile) -> None:
    """Verify and rename the same opened object, with no destination overwrite."""
    from sqlite_snapshot import _windows_file_lease
    from sqlite_storage_operation import _rename_publication_stage

    _ensure_root_bound_directory(target.parent, ROOT, label="managed payload destination")
    with ExitStack() as stack:
        _hold_payload_directories(stack, source.parent, target.parent)
        observed = _manifest_file_stat(ROOT, source)
        if observed is None or observed.st_nlink != 1 or observed.st_size != expected.size:
            raise RuntimeError(f"Local payload changed: {expected.path}")
        owner = stack.enter_context(_windows_file_lease(source, access=0x80010080, share=1, creation=3))
        held = os.fstat(owner.fileno())
        if (held.st_dev, held.st_ino, held.st_nlink, held.st_size) != (
                observed.st_dev, observed.st_ino, 1, expected.size):
            raise RuntimeError(f"Local payload identity changed: {expected.path}")
        if hashlib.file_digest(owner, "sha256").hexdigest() != expected.sha256:
            raise RuntimeError(f"Local payload bytes changed: {expected.path}")
        _rename_publication_stage(owner, target)


@dataclass
class _PayloadChange:
    previous: _ManagedPayloadFile | None
    incoming: _ManagedPayloadFile | None
    saved: bool = False
    installed: bool = False


class _ManagedPayloadUpdate:
    def __init__(self, staged: Path, backup: Path, previous: dict[str, _ManagedPayloadFile],
                 *, manifest_oid: str | None = None):
        self.staged, self.backup = staged, backup
        incoming = _managed_payload(staged, manifest_oid=manifest_oid)
        self.changes = []
        for key in sorted(previous.keys() | incoming.keys()):
            old, new = previous.get(key), incoming.get(key)
            if old == new:
                continue
            if old is None and _manifest_file_stat(ROOT, ROOT / new.path) is not None:
                raise RuntimeError(f"Unmanaged local file blocks update: {new.path}")
            self.changes.append(_PayloadChange(old, new))
        plan = {"schema": 1, "files": [
            {"previous": vars(change.previous) if change.previous is not None else None,
             "incoming": vars(change.incoming) if change.incoming is not None else None}
            for change in self.changes]}
        from sqlite_storage_operation import _open_publication_stage
        encoded = json.dumps(plan, sort_keys=True, separators=(",", ":")).encode("utf-8")
        # The update marker is advanced only after this unique plan is durable.
        with _open_publication_stage(backup.parent / "managed-payload-plan.json") as journal:
            if journal.write(encoded) != len(encoded):
                raise OSError("managed payload plan write was incomplete")
            journal.flush()
            os.fsync(journal.fileno())
        _sync_directory(backup.parent)

    def apply(self) -> None:
        for change in self.changes:
            old, new = change.previous, change.incoming
            if old is not None:
                _move_owned_payload_file(ROOT / old.path, self.backup / old.path, old)
                change.saved = True
            if new is not None:
                _move_owned_payload_file(self.staged / new.path, ROOT / new.path, new)
                change.installed = True

    def rollback(self) -> None:
        failures = []
        for change in reversed(self.changes):
            old, new = change.previous, change.incoming
            try:
                if change.installed:
                    _move_owned_payload_file(ROOT / new.path, self.staged / new.path, new)
                    change.installed = False
                if change.saved:
                    _move_owned_payload_file(self.backup / old.path, ROOT / old.path, old)
                    change.saved = False
            except Exception:
                failures.append((old or new).path)
        if failures:
            raise RuntimeError("Local files protected; rollback pending for: " + ", ".join(failures[:10]))


def _stage_ref_payload(git: str, ref: str, staged: Path) -> Path:
    staged.mkdir()
    index = staged.parent / "incoming.git-index"
    _run([git, "read-tree", ref], cwd=ROOT, git_index=index)
    _run([git, "checkout-index", "-a", "--prefix=" + staged.as_posix() + "/"], cwd=ROOT, git_index=index)
    return index


def _payload_file_snapshot(path: Path, name: str) -> _ManagedPayloadFile:
    before = _manifest_file_stat(ROOT, path)
    if before is None:
        raise RuntimeError(f"Managed update file is missing: {name}")
    digest = _sha256(path)
    after = _manifest_file_stat(ROOT, path)
    if after is None or _file_snapshot_signature(before) != _file_snapshot_signature(after):
        raise RuntimeError(f"Managed update file changed while reading: {name}")
    return _ManagedPayloadFile(name, before.st_size, digest)


@contextmanager
def _locked_update_index(index: Path):
    from sqlite_snapshot import _owned_windows_delete_handle
    from sqlite_storage_operation import _open_publication_stage

    path = index.with_name(index.name + ".lock")
    with ExitStack() as stack:
        _hold_payload_directories(stack, path.parent)
        try:
            lock = _open_publication_stage(path)
        except OSError as exc:
            raise RuntimeError("Local Git index is busy; update aborted") from exc
        with lock:
            opened = os.fstat(lock.fileno())
            identity = opened.st_dev, opened.st_ino
            try:
                yield
            finally:
                lock.close()
                with _owned_windows_delete_handle(path, identity):
                    pass


def _stage_bootstrap_payload(source: Path, staged: Path) -> None:
    staged.mkdir()
    for item in _managed_payload(source).values():
        _copy_snapshot_source(source / item.path, staged / item.path)
    _copy_snapshot_source(source / ".git", staged / ".git")


def _move_bootstrap_git(source: Path, target: Path) -> None:
    """Preserve Git metadata as one opaque object, including local refs."""
    with ExitStack() as stack:
        _hold_payload_directories(stack, source.parent, target.parent)
        metadata = source.lstat()
        if _path_is_reparse(source) or not (stat.S_ISDIR(metadata.st_mode) or stat.S_ISREG(metadata.st_mode)):
            raise RuntimeError("Git metadata is not a regular directory or file")
        os.rename(source, target)


def _git_manifest_oid(git: str, commit: str, *, cwd: Path | None = None) -> str:
    result = _run([git, "rev-parse", "--verify", f"{commit}:DEPLOY_MANIFEST.json"], cwd=cwd or ROOT, check=False)
    oid = (result.stdout or "").strip()
    if result.returncode != 0 or not GIT_OBJECT_ID_RE.fullmatch(oid):
        raise RuntimeError("Installed or staged commit lacks its verified manifest")
    return oid


@dataclass(frozen=True)
class _InstalledBuild:
    commit: str
    manifest_oid: str


def _verify_installed_build(git: str, expected_commit: str, expected_manifest: str) -> _InstalledBuild:
    path = ROOT / "DEPLOY_MANIFEST.json"
    raw = _read_bounded_file_bytes(path, DEPLOY_MANIFEST_JSON_MAX_BYTES, "installed deploy manifest")
    _verify_manifest_blob(raw, expected_manifest)
    _verify_updated_tree()
    current = _run([git, "rev-parse", "HEAD"], cwd=ROOT)
    if (current.stdout or "").strip() != expected_commit:
        raise RuntimeError("Installed Git HEAD differs from the verified update commit")
    if _read_bounded_file_bytes(path, DEPLOY_MANIFEST_JSON_MAX_BYTES, "installed deploy manifest") != raw:
        raise RuntimeError("Installed deploy manifest changed during verification")
    return _InstalledBuild(expected_commit, expected_manifest)


def _verify_existing_repo_rollback(git: str, old_head: str) -> None:
    """Verify the restored commit and installed bytes without repairing the tree."""
    current = _run([git, "rev-parse", "HEAD"], check=False)
    if current.returncode != 0 or (current.stdout or "").strip() != old_head:
        raise RuntimeError("rollback did not restore the previous Git HEAD")

    _managed_payload(ROOT, manifest_oid=_git_manifest_oid(git, old_head))


@contextmanager
def _pinned_update_fetch(git: str, branch: str):
    """Fetch and hold this updater's one commit independently of FETCH_HEAD."""
    ref = "refs/obsidian-updates/" + uuid.uuid4().hex
    incoming_head = None
    _run([git, "fetch", "--no-write-fetch-head", "--no-tags", "--refmap=", "origin",
          f"refs/heads/{branch}:{ref}"], cwd=ROOT, timeout=300)
    try:
        value = _run([git, "rev-parse", "--verify", ref + "^{commit}"], cwd=ROOT)
        incoming_head = (value.stdout or "").strip()
        if GIT_OBJECT_ID_RE.fullmatch(incoming_head) is None:
            raise RuntimeError("Fetched commit identity is unavailable")
        yield incoming_head
    finally:
        if incoming_head and GIT_OBJECT_ID_RE.fullmatch(incoming_head):
            try:
                _run([git, "update-ref", "-d", ref, incoming_head], cwd=ROOT)
            except Exception:
                _print(f"Private update reference was retained: {ref}")


def _update_existing_repo(
    repo_url: str,
    branch: str,
    *,
    marker_owner: str | None = None,
    preserve_marker_on_rollback: bool | None = None,
) -> _InstalledBuild:
    git = _git()
    _configure_git_manifest_checkout(git)
    old_head = ""
    r = _run([git, "rev-parse", "HEAD"], check=False)
    if r.returncode == 0:
        old_head = (r.stdout or "").strip()
    if GIT_OBJECT_ID_RE.fullmatch(old_head) is None:
        raise RuntimeError("Aktueller Git-Stand konnte nicht ermittelt werden; Update abgebrochen.")
    _set_origin_url(git, repo_url)
    with _pinned_update_fetch(git, branch) as incoming_head:
        return _update_existing_pinned(git, repo_url, branch, old_head, incoming_head,
                                       marker_owner, preserve_marker_on_rollback)


def _update_existing_pinned(git, repo_url, branch, old_head, incoming_head,
                            marker_owner, preserve_marker_on_rollback) -> _InstalledBuild:
    _verify_ref_has_no_runtime_files(git, incoming_head)
    if _is_ancestor(git, incoming_head, old_head):
        installed = _verify_installed_build(git, old_head, _git_manifest_oid(git, old_head))
        _print("Lokaler Stand ist neuer oder identisch zum Remote und manifestgleich; kein Downgrade ausgefuehrt.")
        return installed
    if not _is_ancestor(git, old_head, incoming_head) and _is_shallow_repo(git):
        _print("Shallow Git history detected; deepening history before ancestry check.")
        _run([git, "fetch", "--no-write-fetch-head", "--no-tags", "--refmap=", "--deepen", "100", "origin", incoming_head],
             cwd=ROOT, timeout=300)
        _verify_ref_has_no_runtime_files(git, incoming_head)
        if _is_ancestor(git, incoming_head, old_head):
            installed = _verify_installed_build(git, old_head, _git_manifest_oid(git, old_head))
            _print(
                "Lokaler Stand ist neuer oder identisch zum Remote und "
                "manifestgleich; kein Downgrade ausgefuehrt."
            )
            return installed
    if not _is_ancestor(git, old_head, incoming_head):
        raise RuntimeError(
            "Lokaler Stand und Remote sind divergiert. Update abgebrochen, um keinen lokalen Fix zu verlieren."
        )
    dependency_update_needed = _dependency_update_needed_from_ref(git, incoming_head)

    tracked_protected = _tracked_protected_files()
    if tracked_protected:
        _print(
            "Protected user files are tracked in this install; using safe bootstrap update: "
            + ", ".join(tracked_protected)
        )
        return _bootstrap_from_private_repo(
            repo_url,
            branch,
            marker_owner=marker_owner,
            preserve_marker_on_rollback=preserve_marker_on_rollback,
            expected_commit=incoming_head,
        )
    tracked_runtime = _tracked_blocked_runtime_files()
    if tracked_runtime:
        _print(
            "Runtime data is tracked in this install; using safe bootstrap update: "
            + ", ".join(tracked_runtime[:20])
        )
        return _bootstrap_from_private_repo(
            repo_url,
            branch,
            marker_owner=marker_owner,
            preserve_marker_on_rollback=preserve_marker_on_rollback,
            expected_commit=incoming_head,
        )

    current_branch = _run([git, "symbolic-ref", "--quiet", "--short", "HEAD"], cwd=ROOT, check=False)
    if current_branch.returncode != 0 or (current_branch.stdout or "").strip() != branch:
        raise RuntimeError("Update requires the configured branch to be checked out")
    active_index = ROOT / ".git" / "index"
    with _locked_update_index(active_index):
        return _apply_existing_repo_payload(git, branch, old_head, incoming_head, active_index, dependency_update_needed,
                                            marker_owner, preserve_marker_on_rollback)


def _apply_existing_repo_payload(git, branch, old_head, incoming_head, active_index, dependency_update_needed,
                                 marker_owner, preserve_marker_on_rollback):
    previous_index = _payload_file_snapshot(active_index, ".git/index")
    staged_status = _run([git, "diff", "--cached", "--quiet", old_head, "--"], cwd=ROOT, check=False)
    if staged_status.returncode != 0:
        raise RuntimeError("Locally staged changes block update")
    previous = _managed_payload(ROOT, manifest_oid=_git_manifest_oid(git, old_head))
    incoming_manifest = _git_manifest_oid(git, incoming_head)

    backup = _backup_user_files()
    protected_hashes = _stash_protected_files(backup)
    with _rollback_workspace(backup) as recovery:
        staged = recovery.path / "incoming"
        staged_index = _stage_ref_payload(git, incoming_head, staged)
        incoming_index = _payload_file_snapshot(staged_index, ".git/index")
        prior_index = recovery.path / "previous.git-index"
        payload = _ManagedPayloadUpdate(staged, recovery.path / "previous", previous,
                                        manifest_oid=incoming_manifest)
        # Product-only updates never mutate the managed Python environment.
        # Snapshot its large tree only when the requirements delta can cause a
        # dependency installation and therefore needs runtime rollback.
        runtime_snapshot = (
            _snapshot_runtime_env(recovery.path / "runtime")
            if dependency_update_needed
            else None
        )
        marker_preexisting = (
            update_marker_exists(UPDATE_MARKER.parent)
            if preserve_marker_on_rollback is None
            else bool(preserve_marker_on_rollback)
        )
        _write_update_marker("existing", owner=marker_owner)
        clear_update_marker = False
        dependency_install_started = False
        index_saved = index_installed = ref_updated = False
        try:
            payload.apply()
            current = _run([git, "rev-parse", "HEAD"], cwd=ROOT)
            if (current.stdout or "").strip() != old_head:
                raise RuntimeError("Local Git HEAD changed during update")
            _move_owned_payload_file(active_index, prior_index, previous_index)
            index_saved = True
            _move_owned_payload_file(staged_index, active_index, incoming_index)
            index_installed = True
            _run([git, "update-ref", f"refs/heads/{branch}", incoming_head, old_head], cwd=ROOT)
            ref_updated = True
            _verify_no_tracked_runtime_files(ROOT)
            _verify_protected_files(protected_hashes)
            _verify_before_dependency_install()
            dependency_install_started = dependency_update_needed
            _install_dependencies_if_present(
                force_active_runtime=dependency_update_needed,
                stage_root=recovery.path / "runtime-next",
            )
            _verify_protected_files(protected_hashes)
            installed = _verify_installed_build(git, incoming_head, incoming_manifest)
            clear_update_marker = True
            recovery.discard = True
        except Exception:
            rollback_errors: list[str] = []
            if ref_updated:
                try:
                    _run([git, "update-ref", f"refs/heads/{branch}", old_head, incoming_head], cwd=ROOT)
                except Exception as restore_exc:
                    rollback_errors.append(f"git rollback failed: {restore_exc}")
            try:
                if index_installed:
                    _move_owned_payload_file(active_index, staged_index, incoming_index)
                if index_saved:
                    _move_owned_payload_file(prior_index, active_index, previous_index)
            except Exception as restore_exc:
                rollback_errors.append(f"git index rollback failed: {restore_exc}")
            try:
                payload.rollback()
            except Exception as restore_exc:
                rollback_errors.append(f"payload rollback failed: {restore_exc}")
            try:
                runtime_restored = _restore_runtime_env(runtime_snapshot)
                if dependency_install_started and runtime_snapshot is None:
                    runtime_restored = False
                if not runtime_restored:
                    rollback_errors.append("runtime rollback skipped")
            except Exception as restore_exc:
                rollback_errors.append(f"runtime rollback failed: {restore_exc}")
            try:
                _verify_protected_files(protected_hashes)
            except Exception as restore_exc:
                rollback_errors.append(f"user-file rollback failed: {restore_exc}")
            if not rollback_errors:
                try:
                    _verify_existing_repo_rollback(git, old_head)
                except Exception as restore_exc:
                    rollback_errors.append(f"application rollback verification failed: {type(restore_exc).__name__}")
            if rollback_errors:
                _print("Rollback-Warnung: " + " | ".join(rollback_errors))
            else:
                clear_update_marker = not marker_preexisting
                recovery.discard = True
            raise
        finally:
            if clear_update_marker:
                _clear_update_marker(expected_owner=marker_owner)
    _print(f"Update abgeschlossen. Lokale User-Dateien gesichert in: {backup}")
    return installed


def _bootstrap_from_private_repo(
    repo_url: str,
    branch: str,
    *,
    marker_owner: str | None = None,
    preserve_marker_on_rollback: bool | None = None,
    force_dependency_reinstall: bool = False,
    expected_commit: str | None = None,
) -> _InstalledBuild:
    git = _git()
    installed_manifest = ROOT / "DEPLOY_MANIFEST.json"
    has_manifest = _manifest_file_stat(ROOT, installed_manifest) is not None
    old_oid = (_git_manifest_oid(git, "HEAD") if has_manifest and is_valid_git_worktree(ROOT) else None)
    previous = _managed_payload(ROOT, manifest_oid=old_oid) if has_manifest else {}
    backup = _backup_user_files()
    protected_hashes = _stash_protected_files(backup)
    with _rollback_workspace(backup) as recovery, tempfile.TemporaryDirectory(prefix="obsidian_update_") as tmp:
        clone_dir = Path(tmp) / "repo"
        staged = recovery.path / "incoming"
        prior_git = recovery.path / "previous.git"
        # Keep displaced live metadata beside the workspace. The rollback_
        # prefix also keeps its containing backup out of automatic pruning.
        displaced_git = recovery.path.with_name(recovery.path.name + "_displaced-update.git")
        installed_git = ROOT / ".git"
        payload = None
        git_saved = git_installed = False
        runtime_snapshot = None
        marker_preexisting = (
            update_marker_exists(UPDATE_MARKER.parent)
            if preserve_marker_on_rollback is None
            else bool(preserve_marker_on_rollback)
        )
        marker_written = False
        clear_update_marker = False
        dependency_install_started = False
        try:
            _run([
                git, "-c", "core.autocrlf=false", "-c", "core.eol=lf",
                "clone", "--branch", branch, "--depth", "1", repo_url,
                str(clone_dir),
            ], cwd=ROOT, timeout=300)
            commit_result = _run([git, "rev-parse", "--verify", "HEAD^{commit}"], cwd=clone_dir)
            incoming_commit = (commit_result.stdout or "").strip()
            if (GIT_OBJECT_ID_RE.fullmatch(incoming_commit) is None
                    or expected_commit is not None and incoming_commit != expected_commit):
                raise RuntimeError("Bootstrap source commit differs from the approved update commit")
            _configure_git_manifest_checkout(git, clone_dir)
            _force_git_manifest_checkout(git, clone_dir)
            _verify_update_source_tree(clone_dir)
            _verify_no_tracked_runtime_files(clone_dir)
            _verify_repo_tree_matches_manifest(clone_dir)
            _stage_bootstrap_payload(clone_dir, staged)
            incoming_manifest = _git_manifest_oid(git, incoming_commit, cwd=clone_dir)
            payload = _ManagedPayloadUpdate(staged, recovery.path / "previous", previous,
                                            manifest_oid=incoming_manifest)
            dependency_update_needed = (
                force_dependency_reinstall
                or _dependency_update_needed_from_path(
                    clone_dir / "requirements.lock.txt"
                )
            )
            # Product-only bootstrap updates do not mutate the managed Python
            # environment. Avoid copying its large tree unless dependency
            # rollback can actually become necessary.
            runtime_snapshot = (
                _snapshot_runtime_env(recovery.path / "runtime")
                if dependency_update_needed
                else None
            )
            _write_update_marker("bootstrap", owner=marker_owner)
            marker_written = True
            payload.apply()
            if installed_git.exists() or installed_git.is_symlink():
                _move_bootstrap_git(installed_git, prior_git)
                git_saved = True
            _move_bootstrap_git(staged / ".git", installed_git)
            git_installed = True
            _verify_protected_files(protected_hashes)
            _verify_before_dependency_install()
            dependency_install_started = dependency_update_needed
            _install_dependencies_if_present(
                force_active_runtime=dependency_update_needed,
                force_reinstall=force_dependency_reinstall,
                stage_root=recovery.path / "runtime-next",
            )
            _verify_protected_files(protected_hashes)
            installed = _verify_installed_build(git, incoming_commit, incoming_manifest)
            clear_update_marker = True
            recovery.discard = not git_saved
        except Exception:
            rollback_errors: list[str] = []
            git_displaced = False
            try:
                if git_installed:
                    _move_bootstrap_git(installed_git, displaced_git)
                    git_displaced = True
                if git_saved:
                    _move_bootstrap_git(prior_git, installed_git)
            except Exception as restore_exc:
                rollback_errors.append(f"git rollback failed: {restore_exc}")
            try:
                if payload is not None:
                    payload.rollback()
            except Exception as restore_exc:
                rollback_errors.append(f"payload rollback failed: {restore_exc}")
            try:
                runtime_restored = _restore_runtime_env(runtime_snapshot)
                if dependency_install_started and runtime_snapshot is None:
                    runtime_restored = False
                if not runtime_restored:
                    rollback_errors.append("runtime rollback skipped")
            except Exception as restore_exc:
                rollback_errors.append(f"runtime rollback failed: {restore_exc}")
            try:
                _verify_protected_files(protected_hashes)
                if has_manifest and marker_written:
                    _verify_deploy_manifest_hashes_at(ROOT)
            except Exception as restore_exc:
                rollback_errors.append(f"user-file rollback failed: {restore_exc}")
            if rollback_errors:
                _print("Rollback-Warnung: " + " | ".join(rollback_errors))
            else:
                clear_update_marker = marker_written and not marker_preexisting
                recovery.discard = True
            if git_displaced:
                try:
                    _print(f"Displaced Git metadata preserved in: {displaced_git}")
                except OSError:
                    pass
            raise
        finally:
            if clear_update_marker:
                _clear_update_marker(expected_owner=marker_owner)
    _print(f"Update-Repo initialisiert. Lokale User-Dateien gesichert in: {backup}")
    return installed


def _sqlite_storage_selection(selection_path: str) -> list[dict]:
    """Read an explicit small selection without application/config initialization."""
    from trading.file_paths import checked_path, io_path

    path = checked_path(selection_path, label="private SQLite selection")
    info = io_path(path).stat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 65536:
        raise ValueError("SQLite selection is not one bounded regular file")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate SQLite selection field")
            result[key] = value
        return result

    with io_path(path).open("rb") as source:
        raw = source.read(65537)
    if len(raw) > 65536:
        raise ValueError("SQLite selection exceeds its byte bound")
    selection = json.loads(raw, object_pairs_hook=unique)
    if (type(selection) is not dict or set(selection) != {"schema_version", "targets"}
            or type(selection["schema_version"]) is not int or selection["schema_version"] != 1
            or type(selection["targets"]) is not list):
        raise ValueError("unsupported explicit SQLite selection")
    return selection["targets"]


def _plan_sqlite_storage(selection_path: str, *, quiet: bool) -> int:
    """Prepare only; never claim a marker, update, stop processes or change mode."""
    from sqlite_offline_migration import inspect_sqlite_targets
    from trading.file_paths import checked_path, io_path

    try:
        selection = _sqlite_storage_selection(selection_path)
        with update_lifecycle_lock(ROOT, fail_when_locked=True):
            if update_marker_exists(ROOT):
                raise RuntimeError("an update or storage recovery is still pending")
            plan = inspect_sqlite_targets(ROOT, selection)
            directory = checked_path(ROOT / "backups" / "sqlite_storage" / "plans",
                                     label="private SQLite plans")
            io_path(directory).mkdir(parents=True, exist_ok=True)
            checked_path(directory, label="private SQLite plans")
            target = directory / ("storage-plan-" + uuid.uuid4().hex + ".json")
            raw = (json.dumps(plan, sort_keys=True, separators=(",", ":"),
                              ensure_ascii=False, allow_nan=False) + "\n").encode("utf8")
            # A partial plan is never executable: the pinned decoder rejects it.
            # CREATE_NEW preserves every previously prepared operator plan.
            with io_path(target).open("xb") as output:
                output.write(raw)
                output.flush()
                os.fsync(output.fileno())
            if io_path(target).read_bytes() != raw:
                raise RuntimeError("private SQLite plan persistence is unconfirmed")
        if not quiet:
            _print("SQLite-Speicherplan: " + target.relative_to(ROOT).as_posix())
            _print("Plan-SHA256: " + plan["plan_sha256"] + "; Ziele: " + str(len(plan["targets"])))
        return 0
    except Exception as error:
        # Do not echo private path/schema/SQL values from a failed inspection.
        print("FEHLER: SQLite-Planung fehlgeschlagen (" + type(error).__name__ + ").", file=sys.stderr)
        return 1


def _require_sqlite_storage_quiescence(root: str | Path, deadline: float) -> None:
    """Fresh role scans for a storage engine that already holds the root lock.

    No process is stopped and no bool is interpreted as permission. Native DB
    ownership, source pins and the durable operation barrier remain separate
    mandatory gates in the storage engine.
    """
    from sqlite_safety import remaining_sqlite_timeout
    from trading.file_paths import checked_path

    remaining_sqlite_timeout(deadline)
    if checked_path(root, label="storage operation root") != checked_path(ROOT, label="updater root"):
        raise RuntimeError("SQLite-Speicheroperation gehoert nicht zu diesem Updaterroot.")
    for role, scan in (("bots", _running_bots), ("launchers", _running_launchers),
                       ("tools", _running_tool_processes), ("dashboards", _running_dashboard_processes)):
        remaining_sqlite_timeout(deadline)
        observed = scan()
        remaining_sqlite_timeout(deadline)
        if type(observed) is not list:
            raise RuntimeError("SQLite-Prozesssicht ist nicht bestaetigt: " + role)
        if observed:
            raise RuntimeError("SQLite-Speicheroperation blockiert durch aktive Rolle: " + role)


def _sqlite_storage_plan_bytes(plan_path: str) -> bytes:
    """Read one bounded private plan; the engine independently checks its pin."""
    from sqlite_offline_migration import MAX_PLAN_BYTES
    from trading.file_paths import checked_path, io_path

    path = checked_path(plan_path, label="private SQLite plan")
    before = io_path(path).stat()
    if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
            or not 0 < before.st_size <= MAX_PLAN_BYTES):
        raise ValueError("SQLite plan is not one bounded regular file")
    with io_path(path).open("rb") as source:
        opened = os.fstat(source.fileno())
        raw = source.read(MAX_PLAN_BYTES + 1)
        after = os.fstat(source.fileno())
    identity = lambda info: (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
    if (identity(before) != identity(opened) or identity(opened) != identity(after)
            or identity(after) != identity(io_path(checked_path(path, label="private SQLite plan")).stat())
            or len(raw) != after.st_size):
        raise ValueError("SQLite plan changed during its bounded read")
    return raw


def _execute_sqlite_storage(plan_path: str, *, expected_sha256: str,
                            operation_id: str | None, quiet: bool) -> int:
    """Separate offline route: no normal updater marker or Git path is entered."""
    from sqlite_offline_migration import decode_sqlite_storage_inspection
    from trading.file_paths import checked_path

    try:
        raw = _sqlite_storage_plan_bytes(plan_path)
        plan = decode_sqlite_storage_inspection(raw, expected_sha256=expected_sha256)
        if checked_path(plan["root"], label="SQLite plan root") != checked_path(ROOT, label="updater root"):
            raise RuntimeError("SQLite plan belongs to another application root")
        from sqlite_storage_operation import (
            execute_sqlite_storage_operation, resume_sqlite_storage_operation,
        )
        if operation_id is None:
            result = execute_sqlite_storage_operation(raw, expected_sha256=expected_sha256,
                quiescence_check=_require_sqlite_storage_quiescence)
        else:
            result = resume_sqlite_storage_operation(raw, expected_sha256=expected_sha256,
                operation_id=operation_id, quiescence_check=_require_sqlite_storage_quiescence)
        if not quiet:
            _print("SQLite-Speicheroperation: " + result["operation_id"] + "; " + result["state"])
        return 0
    except Exception as error:
        # Recovery evidence is owned by the engine and must survive this route.
        # Private source paths, SQL, process details and values are not echoed.
        print("FEHLER: SQLite-Speicheroperation fehlgeschlagen (" + type(error).__name__ + ").",
              file=sys.stderr)
        return 1


def _require_update_quiescence(leases: ExitStack, *, require_install_lease: bool) -> None:
    """A valid inventory with unreadable Python argv still needs positive exclusion."""
    incomplete = False

    def scan_role(scan):
        nonlocal incomplete
        try:
            return scan()
        except IncompleteRuntimeProcessScan as exc:
            # Inspect every role. A confirmed actor wins even when a different
            # pid is unreadable or just one inventory backend saw the actor.
            incomplete = True
            return exc.confirmed

    running = scan_role(_running_bots)
    if running:
        raise RuntimeError(
            "Update abgebrochen: Bots laufen noch. Stoppe zuerst alle Bots:\n  "
            + "\n  ".join(running)
        )
    launchers = scan_role(_running_launchers)
    if launchers:
        raise RuntimeError(
            "Update abgebrochen: Launcher ist noch geoeffnet. "
            "Schliesse alle Launcher-Fenster und starte das Update danach wieder ueber den Launcher:\n  "
            + "\n  ".join(launchers)
        )
    running_tools = scan_role(_running_tool_processes)
    if running_tools:
        raise RuntimeError(
            "Update abgebrochen: Analyse-Tools laufen noch. "
            "Beende zuerst alle Optimizer-, Backtester- oder Selftest-Laeufe:\n  "
            + "\n  ".join(running_tools)
        )
    if incomplete:
        # A partial inventory never grants authority to terminate a process.
        dashboards = scan_role(_running_dashboard_processes)
    else:
        try:
            stopped = _terminate_dashboard_processes()
        except IncompleteRuntimeProcessScan as exc:
            incomplete = True
            dashboards = exc.confirmed
        else:
            dashboards = ()
            if stopped:
                _print("Dashboard fuer Update beendet: " + ", ".join(stopped))
    if dashboards:
        raise RuntimeError("Update abgebrochen: Schließe zuerst das Dashboard.")
    if incomplete or require_install_lease:
        leases.enter_context(verified_install_lease(UPDATE_MARKER.parent))
    elif sys.platform == "win32":
        # Setup and Uninstall share this filesystem barrier even when the
        # runtime process inventory was complete.
        leases.enter_context(exclusive_install_presence(UPDATE_MARKER.parent, create_missing=True))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Update Obsidian from the official Git repository.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Nur einen verwaisten Update-Marker kontrolliert uebernehmen.",
    )
    parser.add_argument("--quiet", action="store_true", help="Weniger Ausgabe fuer Batch-Aufruf.")
    parser.add_argument("--require-install-lease", action="store_true", help=argparse.SUPPRESS)
    storage = parser.add_mutually_exclusive_group()
    storage.add_argument("--sqlite-storage-plan", metavar="SELECTION_JSON",
                         help="Nur einen privaten, lesenden SQLite-Speicherplan vorbereiten; kein Update.")
    storage.add_argument("--sqlite-storage-apply", metavar="PLAN_JSON",
                         help="Expliziten lokalen SQLite-Plan offline anwenden; kein Codeupdate oder Neustart.")
    storage.add_argument("--sqlite-storage-resume", metavar="PLAN_JSON",
                         help="Genau die angegebene unterbrochene SQLite-Speicheroperation fortsetzen.")
    parser.add_argument("--sqlite-storage-sha256", metavar="SHA256",
                        help="Erwarteter Plan-SHA256 fuer explizites Apply/Resume.")
    parser.add_argument("--sqlite-storage-operation-id", metavar="OPERATION_ID",
                        help="Urspruengliche Operations-ID fuer explizites Resume.")
    args = parser.parse_args(argv)
    storage_route = next((value for value in (args.sqlite_storage_plan, args.sqlite_storage_apply,
                          args.sqlite_storage_resume) if value is not None), None)
    if storage_route is not None:
        if not storage_route.strip():
            parser.error("Eine SQLite-Speicherroute verlangt eine explizite JSON-Datei")
        if args.require_install_lease:
            parser.error("Die Installationssperre des Updaters ist keine SQLite-Speicherroute.")
        if args.force:
            parser.error("--force ist mit SQLite-Speicheroperationen nicht kombinierbar")
        if args.sqlite_storage_plan is not None:
            if args.sqlite_storage_sha256 is not None or args.sqlite_storage_operation_id is not None:
                parser.error("Ein lesender SQLite-Speicherplan verwendet keine Apply-/Resume-Parameter")
            return _plan_sqlite_storage(args.sqlite_storage_plan, quiet=args.quiet)
        if (type(args.sqlite_storage_sha256) is not str
                or re.fullmatch(r"[0-9a-f]{64}", args.sqlite_storage_sha256) is None):
            parser.error("SQLite-Apply/Resume verlangt einen expliziten --sqlite-storage-sha256")
        if args.sqlite_storage_resume is not None:
            if (type(args.sqlite_storage_operation_id) is not str
                    or re.fullmatch(r"[0-9a-f]{32}", args.sqlite_storage_operation_id) is None):
                parser.error("SQLite-Resume verlangt die urspruengliche --sqlite-storage-operation-id")
        elif args.sqlite_storage_operation_id is not None:
            parser.error("Eine Operations-ID ist nur fuer SQLite-Resume zulaessig")
        return _execute_sqlite_storage(storage_route, expected_sha256=args.sqlite_storage_sha256,
            operation_id=args.sqlite_storage_operation_id, quiet=args.quiet)
    if args.sqlite_storage_sha256 is not None or args.sqlite_storage_operation_id is not None:
        parser.error("SQLite-Zusatzparameter verlangen eine explizite SQLite-Speicherroute")
    target_remote = ""
    target_branch = ""

    try:
        with update_lifecycle_lock(UPDATE_MARKER.parent), ExitStack() as leases:
            claim = _claim_update_marker(force=args.force)
            try:
                _require_update_quiescence(leases, require_install_lease=args.require_install_lease)

                repo_url, branch = _load_update_config()
                target_branch = branch
                target_remote = _remote_head(repo_url, branch)
                if not target_remote:
                    raise RuntimeError(
                        "Remote-Stand konnte nicht eindeutig ermittelt werden; "
                        "Update vor jeder Produktmutation abgebrochen."
                    )
                _print(f"Repo: {_redact_repo_url(repo_url)}")
                _print(f"Branch: {branch}")
                update_kwargs = {
                    "marker_owner": claim.owner,
                    "preserve_marker_on_rollback": not claim.created,
                }
                if not claim.created:
                    installed = _bootstrap_from_private_repo(
                        repo_url,
                        branch,
                        **update_kwargs,
                        force_dependency_reinstall=True,
                    )
                elif is_valid_git_worktree(ROOT):
                    installed = _update_existing_repo(repo_url, branch, **update_kwargs)
                else:
                    installed = _bootstrap_from_private_repo(repo_url, branch, **update_kwargs)
                if not claim.created and update_marker_exists(UPDATE_MARKER.parent):
                    try:
                        marker_unchanged = _read_update_marker_bytes() == claim.original
                    except (OSError, ValueError) as exc:
                        raise RuntimeError(
                            "Update-Recovery-Marker ist nach dem Update nicht sicher lesbar."
                        ) from exc
                    if marker_unchanged:
                        raise RuntimeError(
                            "Kein neuer Build wurde angewendet; der vorhandene Recovery-Marker "
                            "bleibt erhalten, weil Runtime-/Dependency-Recovery nicht bewiesen ist."
                        )
                    raise RuntimeError(
                        "Update-Recovery-Marker wurde nicht owner-sicher abgeschlossen."
                    )
                _write_sync_marker(repo_url, branch)
                _write_update_status(
                    "success", "Update abgeschlossen", returncode=0,
                    remote=installed.commit, installed_commit=installed.commit,
                    manifest_oid=installed.manifest_oid, branch=target_branch,
                )
                return 0
            finally:
                if claim.created:
                    _clear_update_marker(
                        expected_owner=claim.owner,
                        expected_kind="preflight",
                    )
    except Exception as exc:
        _write_update_status(
            "failed", str(exc), returncode=1,
            remote=target_remote or None, branch=target_branch or None,
        )
        print(f"FEHLER: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
