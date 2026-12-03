"""Strict DATA-only JSON line codec for a private research-control pipe.

This module validates message shape and framing only. It does not establish
sender identity, authority, lifecycle state, timing validity, or transport I/O.
"""

from __future__ import annotations

import json
import re
from typing import Any


MAX_FRAME_BYTES = 4096
_MAX_PID = (1 << 32) - 1
_MAX_DEADLINE_NS = (1 << 63) - 1
_ID_RE = re.compile(r"[0-9a-f]{32}\Z")

_FIELDS = {
    "gui_action": frozenset({"kind", "schema_version", "run_id", "request_id", "target_pid", "ordinal", "action"}),
    "serving_bootstrap_ready": frozenset({"kind", "schema_version", "run_id", "request_id", "runtime_pid"}),
    "serving_configure": frozenset({"kind", "schema_version", "run_id", "request_id", "runtime_pid", "config_sha256", "lab_sha256"}),
    "serving_configured": frozenset({"kind", "schema_version", "run_id", "request_id", "runtime_pid"}),
    "serving_run": frozenset({"kind", "schema_version", "run_id", "request_id", "runtime_pid"}),
    "serving_stop": frozenset({"kind", "schema_version", "run_id", "request_id", "runtime_pid", "mode"}),
    "ready": frozenset({"kind", "schema_version", "run_id", "runtime_pid", "allowed_modes"}),
    "request": frozenset({"kind", "schema_version", "run_id", "target_pid", "request_id", "mode", "deadline_ns"}),
    "cancel": frozenset({"kind", "schema_version", "run_id", "target_pid", "request_id"}),
    "stop_budget": frozenset({"kind", "schema_version", "run_id", "target_pid", "request_id", "deadline_ns"}),
    "result": frozenset({"kind", "schema_version", "run_id", "runtime_pid", "request_id", "state", "resources_closed"}),
}
_MODES = frozenset({"corpus", "fit"})
_RESULT_STATES = frozenset({"running", "cleanup_pending", "completed", "failed", "cancelled", "expired"})


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _validate_id(value: Any, field: str) -> None:
    _require(type(value) is str and _ID_RE.fullmatch(value) is not None,
             f"{field} must be 32 lowercase hexadecimal characters")


def _validate_pid(value: Any, field: str) -> None:
    _require(type(value) is int and 1 <= value <= _MAX_PID,
             f"{field} must be an integer in 1..2**32-1")


def _validate_deadline(value: Any) -> None:
    _require(type(value) is int and 1 <= value <= _MAX_DEADLINE_NS,
             "deadline_ns must be a positive integer no greater than 2**63-1")


def _validate_message(message: Any) -> dict[str, Any]:
    _require(type(message) is dict, "message must be a JSON object")
    kind = message.get("kind")
    _require(type(kind) is str and kind in _FIELDS, "unknown or invalid kind")
    _require(set(message) == _FIELDS[kind], "message fields do not match kind schema")
    version = message["schema_version"]
    _require(type(version) is int and version == 1, "schema_version must be integer 1")

    _validate_id(message["run_id"], "run_id")
    if kind == "gui_action":
        _validate_id(message["request_id"], "request_id")
        _validate_pid(message["target_pid"], "target_pid")
        ordinal, action = message['ordinal'], message['action']
        _require(type(ordinal) is int and ordinal in (1, 2), 'exact GUI action ordinal required')
        _require(type(action) is str and action == ('start', 'stop')[ordinal - 1],
                 'GUI action order must be START then STOP')
        return message
    if kind.startswith("serving_"):
        _validate_id(message["request_id"], "request_id")
        _validate_pid(message["runtime_pid"], "runtime_pid")
        if kind == "serving_stop":
            _require(type(message["mode"]) is str and message["mode"] in ("close", "preserve"),
                     "serving stop has one original shutdown mode")
        if kind == "serving_configure":
            for key in ("config_sha256", "lab_sha256"):
                value = message[key]
                _require(type(value) is str and len(value) == 64
                         and all(c in "0123456789abcdef" for c in value),
                         "serving publication requires an exact SHA256")
        return message
    if kind == "ready":
        _validate_pid(message["runtime_pid"], "runtime_pid")
        modes = message["allowed_modes"]
        _require(type(modes) is list and len(modes) <= 2,
                 "allowed_modes must be a JSON list with at most two entries")
        _require(all(type(mode) is str and mode in _MODES for mode in modes),
                 "allowed_modes entries must be corpus or fit")
        _require(len(set(modes)) == len(modes), "allowed_modes entries must be unique")
    elif kind in ("request", "cancel", "stop_budget"):
        _validate_pid(message["target_pid"], "target_pid")
        _validate_id(message["request_id"], "request_id")
        if kind == "request":
            _require(type(message["mode"]) is str and message["mode"] in _MODES,
                     "mode must be corpus or fit")
        if kind in ("request", "stop_budget"):
            _validate_deadline(message["deadline_ns"])
    else:  # result
        _validate_pid(message["runtime_pid"], "runtime_pid")
        _validate_id(message["request_id"], "request_id")
        state = message["state"]
        _require(type(state) is str and state in _RESULT_STATES, "invalid result state")
        closed = message["resources_closed"]
        _require(type(closed) is bool, "resources_closed must be a boolean")
        if state in {"completed", "failed", "cancelled", "expired"}:
            _require(closed is True, "terminal result requires resources_closed=true")
        else:  # running or cleanup_pending
            _require(closed is False, "nonterminal result requires resources_closed=false")
    return message


def encode_frame(message: dict[str, Any]) -> bytes:
    """Validate and encode one deterministic UTF-8 JSON line."""
    _validate_message(message)
    try:
        payload = json.dumps(
            message,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8", errors="strict") + b"\n"
    except (TypeError, UnicodeError, ValueError) as exc:
        raise ValueError("message cannot be encoded as strict JSON") from exc
    _require(len(payload) <= MAX_FRAME_BYTES, "frame exceeds 4096 bytes")
    return payload


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _reject_nonfinite(value: str) -> Any:
    raise ValueError(f"non-finite JSON number is forbidden: {value}")


def decode_frame(raw: bytes) -> dict[str, Any]:
    """Decode exactly one bounded LF-terminated UTF-8 JSON frame."""
    _require(type(raw) is bytes, "raw frame must be bytes")
    _require(1 <= len(raw) <= MAX_FRAME_BYTES, "frame length is outside 1..4096 bytes")
    _require(raw.endswith(b"\n"), "frame must end with exactly one LF")
    _require(b"\n" not in raw[:-1] and b"\r" not in raw,
             "embedded line breaks are forbidden")
    try:
        text = raw[:-1].decode("utf-8", errors="strict")
        value = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_nonfinite,
        )
    except (UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        raise ValueError("frame is not valid strict UTF-8 JSON") from exc
    return _validate_message(value)
