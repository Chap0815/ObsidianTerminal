"""Non-blocking update availability check for the launcher."""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from tools.ensure_git import find_git
from tools.update_from_git import (
    CONFIG_PATH,
    _load_update_config,
    _managed_payload,
    _redact_repo_url,
    _ssh_command,
    is_valid_git_worktree,
)
from update_barrier import UpdateInProgressError, update_marker_exists


ROOT = Path(__file__).resolve().parent.parent
UPDATE_STATUS_PATH = ROOT / "logs" / "update_status.json"
CONFIG_PATHS = [
    CONFIG_PATH,
]
_UPDATE_JSON_MAX_BYTES = 1024 * 1024
_RUNNING_STATUS_STALE_SECONDS = 3 * 60 * 60
_STATUS_MAX_FUTURE_SKEW_SECONDS = 5 * 60


def _running_status_activity_timestamp(data: dict, *, now: float) -> float | None:
    """Return the newest plausible phase timestamp, falling back safely."""
    for key in ("updated_at", "started_at"):
        try:
            value = datetime.fromisoformat(str(data.get(key) or "").strip()).timestamp()
        except (TypeError, ValueError, OverflowError, OSError):
            continue
        if 0.0 < value <= now + _STATUS_MAX_FUTURE_SKEW_SECONDS:
            return value
    return None


def _read_json(path: Path) -> dict:
    try:
        with open(path, "rb") as stream:
            raw = stream.read(_UPDATE_JSON_MAX_BYTES + 1)
        if len(raw) > _UPDATE_JSON_MAX_BYTES:
            raise ValueError("update JSON exceeds size limit")
        data = json.loads(raw.decode("utf-8-sig"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _parse_git_object_id(value: str) -> str:
    candidate = str(value or "").strip()
    if re.fullmatch(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", candidate):
        return candidate.lower()
    return ""


def _parse_ls_remote_output(value: str, expected_ref: str) -> str:
    lines = [line.strip() for line in str(value or "").splitlines() if line.strip()]
    if len(lines) != 1:
        return ""
    fields = lines[0].split()
    if len(fields) != 2 or fields[1] != expected_ref:
        return ""
    return _parse_git_object_id(fields[0])


def _repo_config() -> tuple[str, str]:
    return _load_update_config()


def _redact_text(text: str) -> str:
    out = str(text or "")
    for path in CONFIG_PATHS:
        data = _read_json(path)
        repo = str(data.get("repo_url") or "").strip()
        if repo:
            out = out.replace(repo, _redact_repo_url(repo))
    env_repo = os.getenv("OBSIDIAN_UPDATE_REPO_URL", "").strip()
    if env_repo:
        out = out.replace(env_repo, _redact_repo_url(env_repo))
    for url in set(re.findall(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s]+", out)):
        out = out.replace(url, _redact_repo_url(url.rstrip(".,;")))
    return out


def _safe_local_error_text(exc: BaseException) -> str:
    try:
        return _redact_text(str(exc))[:300]
    except Exception:
        return type(exc).__name__


def _local_unavailable(message: str) -> dict:
    return {
        "ok": False,
        "reason": "local_unavailable",
        "message": message,
        "last_update": _last_update_status(),
    }


def _find_git() -> str:
    return find_git()


def _run(cmd: list[str], *, timeout: int = 45) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["GIT_SSH_COMMAND"] = _ssh_command()
    env["GIT_TERMINAL_PROMPT"] = "0"
    kwargs = {}
    if sys.platform == "win32":
        startupinfo = subprocess.STARTUPINFO()
        startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        startupinfo.wShowWindow = subprocess.SW_HIDE
        kwargs = {
            "creationflags": subprocess.CREATE_NO_WINDOW,
            "startupinfo": startupinfo,
        }
    return subprocess.run(
        cmd, cwd=str(ROOT), text=True, capture_output=True, timeout=timeout, env=env, **kwargs
    )


def _last_update_status() -> dict:
    if not UPDATE_STATUS_PATH.exists():
        return {}
    data = _read_json(UPDATE_STATUS_PATH)
    if not isinstance(data, dict):
        return {}
    if data.get("status") == "running":
        now = time.time()
        activity_ts = _running_status_activity_timestamp(data, now=now)
        if (
            activity_ts is None
            or now - activity_ts > _RUNNING_STATUS_STALE_SECONDS
        ):
            data["status"] = "failed"
            data["message"] = (
                "Update-Status ist verwaist: Der Updateprozess besitzt keinen "
                "plausiblen frischen Aktivitaetszeitpunkt."
            )
            data["returncode"] = 1
    if "message" in data:
        data["message"] = _redact_text(str(data.get("message") or ""))
    allowed = {
        "status",
        "message",
        "started_at",
        "updated_at",
        "finished_at",
        "returncode",
        "remote",
        "installed_commit",
        "manifest_oid",
        "branch",
    }
    return {k: data.get(k) for k in allowed if k in data}


def _marker_state() -> str:
    try:
        return "present" if update_marker_exists(ROOT) else "absent"
    except UpdateInProgressError:
        return "unreadable"


def _installation_status(git: str, local_hash: str) -> dict:
    marker = _marker_state()
    if marker != "absent" or not local_hash:
        return {"marker": marker, "integrity": "unverified"}
    try:
        manifest = _run([git, "rev-parse", "--verify", f"{local_hash}:DEPLOY_MANIFEST.json"], timeout=15)
        manifest_oid = _parse_git_object_id(manifest.stdout) if manifest.returncode == 0 else ""
        if not manifest_oid:
            raise ValueError("Verified Git manifest is unavailable")
        _managed_payload(ROOT, manifest_oid=manifest_oid)
        current = _run([git, "rev-parse", "HEAD"], timeout=15)
        integrity = (
            "payload_verified"
            if current.returncode == 0 and _parse_git_object_id(current.stdout) == local_hash
            else "unverified"
        )
    except Exception:
        integrity = "failed"
    marker = _marker_state()
    return {"marker": marker, "integrity": integrity if marker == "absent" else "unverified"}


def _effective_last_update_status(*, local_hash: str, remote_hash: str, branch: str,
                                  installation: dict, last_update: dict) -> dict:
    if last_update.get("status") == "running":
        return last_update
    message = ""
    if installation["marker"] != "absent":
        message = "Update-Recovery erforderlich: Der lokale Update-Marker ist noch vorhanden oder nicht lesbar."
    elif local_hash and installation["integrity"] != "payload_verified":
        message = "Integritaet der installierten Update-Dateien konnte nicht bestaetigt werden."
    if message:
        previous = last_update.get("message") if last_update.get("status") == "failed" else ""
        return {**last_update, "status": "failed", "returncode": 1,
                "message": f"{message} {previous}" if previous else message}
    if last_update.get("status") in {"failed", "success"}:
        return last_update
    if local_hash and local_hash == remote_hash:
        return {
            "status": "current",
            "message": "Lokaler Stand ist aktuell.",
            "returncode": 0,
            "remote": remote_hash,
            "branch": branch,
        }
    return last_update


def _local_head(git: str) -> str:
    if not is_valid_git_worktree(ROOT, raise_on_error=True):
        return ""
    local = _run([git, "rev-parse", "HEAD"], timeout=15)
    return _parse_git_object_id(local.stdout) if local.returncode == 0 else ""


def _remote_failure(git: str, branch: str, reason: str, message: str) -> dict:
    try:
        local_hash = _local_head(git)
    except Exception:
        local_hash = ""
    installation = _installation_status(git, local_hash)
    return {
        "ok": False,
        "reason": reason,
        "message": message,
        "installation": installation,
        "last_update": _effective_last_update_status(
            local_hash=local_hash, remote_hash="", branch=branch,
            installation=installation, last_update=_last_update_status()),
    }


def check_update() -> dict:
    git = _find_git()
    if not git:
        return {
            "ok": False,
            "reason": "git_missing",
            "message": "Git nicht gefunden",
            "last_update": _last_update_status(),
        }
    try:
        repo, branch = _repo_config()
    except RuntimeError as exc:
        message = _redact_text(str(exc))
        reason = "repo_missing" if "Kein privates Update-Repo" in message else "repo_invalid"
        return {
            "ok": False,
            "reason": reason,
            "message": message,
            "last_update": _last_update_status(),
        }

    try:
        remote = _run([git, "ls-remote", repo, f"refs/heads/{branch}"])
    except subprocess.TimeoutExpired:
        return _remote_failure(git, branch, "remote_unreachable", "Update-Check Timeout beim Git-Remote.")
    except Exception as exc:
        return _remote_failure(git, branch, "remote_unreachable", _redact_text(str(exc))[:300])
    if remote.returncode != 0:
        detail = _redact_text(remote.stderr or remote.stdout or "Remote nicht erreichbar")
        return _remote_failure(git, branch, "remote_unreachable", detail.strip()[:300])
    remote_hash = _parse_ls_remote_output(
        remote.stdout,
        f"refs/heads/{branch}",
    )
    if not remote_hash:
        return _remote_failure(git, branch, "branch_missing", f"Branch {branch} nicht gefunden")

    local_ahead = False
    try:
        local_hash = _local_head(git)
        if local_hash and local_hash != remote_hash:
            ahead = _run([git, "merge-base", "--is-ancestor", remote_hash, "HEAD"], timeout=15)
            local_ahead = ahead.returncode == 0
    except subprocess.TimeoutExpired:
        return _local_unavailable(
            "Update-Check Timeout beim lokalen Git-Stand."
        )
    except Exception as exc:
        return _local_unavailable(_safe_local_error_text(exc))
    update_available = ((not local_hash) or local_hash != remote_hash) and not local_ahead
    installation = _installation_status(git, local_hash)
    return {
        "ok": True,
        "repo": _redact_repo_url(repo),
        "branch": branch,
        "remote": remote_hash,
        "local": local_hash,
        "update_available": update_available,
        "bootstrap_required": not bool(local_hash),
        "local_ahead": local_ahead,
        "installation": installation,
        "last_update": _effective_last_update_status(
            local_hash=local_hash, remote_hash=remote_hash, branch=branch,
            installation=installation, last_update=_last_update_status()),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    result = check_update()
    if args.json:
        print(json.dumps(result, ensure_ascii=False))
    else:
        if result.get("ok") and result.get("update_available"):
            print("Update verfuegbar")
        elif result.get("ok") and result["last_update"].get("status") in {"failed", "running"}:
            print(result["last_update"].get("message") or result["last_update"]["status"])
        elif result.get("ok"):
            print("Keine Updates")
        else:
            print(f"Update-Check nicht moeglich: {result.get('message')}")
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
