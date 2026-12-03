"""
config/telegram_config.py  Telegram credential loader.

Reads TELEGRAM_TOKEN / TELEGRAM_CHAT_ID from .env and strips surrounding
whitespace (a trailing space would otherwise make Telegram reject the token
with a confusing 401). Exposes validate_telegram_config() as a fail-fast
callers can run explicitly when they need a diagnostic.
"""
import os
from typing import Tuple, Optional

from dotenv import load_dotenv
from core.paths import ENV_FILE, _RESEARCH as _RESEARCH_RUNTIME

if _RESEARCH_RUNTIME is None:
    load_dotenv(str(ENV_FILE))


def _clean(v: Optional[str]) -> Optional[str]:
    """Strip whitespace; treat empty after strip as None."""
    if v is None:
        return None
    s = v.strip()
    return s if s else None


# A research child must not notify real recipients through the original host.
# Namespace installation precedes all config/core imports; do not read tokens here.
TELEGRAM_TOKEN: Optional[str] = None
TELEGRAM_CHAT_ID: Optional[str] = None
if _RESEARCH_RUNTIME is None:
    TELEGRAM_TOKEN = _clean(os.getenv("TELEGRAM_TOKEN"))
    TELEGRAM_CHAT_ID = _clean(os.getenv("TELEGRAM_CHAT_ID"))


def _mask_chat_id(cid: str) -> str:
    text = str(cid or "")
    if len(text) <= 4:
        return "***"
    return "***" + text[-4:]


def validate_telegram_config(raise_on_missing: bool = False
                                ) -> Tuple[bool, str]:
    """Explicit validator callers can run at startup.

    Returns (ok, message). When raise_on_missing is True and config is
    incomplete, raises ValueError with the diagnostic message.

    Usage::

        ok, msg = validate_telegram_config()
        if not ok:
            log_event(f"Telegram disabled: {msg}", "WARN")
    """
    missing = []
    if not TELEGRAM_TOKEN:
        missing.append("TELEGRAM_TOKEN")
    if not TELEGRAM_CHAT_ID:
        missing.append("TELEGRAM_CHAT_ID")

    if missing:
        msg = (f"Telegram config incomplete  missing: "
                f"{', '.join(missing)}. Notifications will be disabled.")
        if raise_on_missing:
            raise ValueError(msg)
        return False, msg

    # Cheap sanity checks: token has shape <int>:<alnum-base64>, chat_id
    # is decimal (positive for users, negative for group chats).
    token_str = TELEGRAM_TOKEN or ""
    if ":" not in token_str or len(token_str) < 20:
        return False, ("TELEGRAM_TOKEN does not look like a valid bot "
                        "token (expected '<digits>:<base64-like>')")
    # Multi-recipient: TELEGRAM_CHAT_ID may list several ids separated by
    # comma / semicolon / whitespace. Each id must be decimal (negative for
    # group chats). send_telegram() fans out to all of them.
    raw_ids = (TELEGRAM_CHAT_ID or "").replace(";", " ").replace(",", " ").split()
    if not raw_ids:
        return False, "TELEGRAM_CHAT_ID is empty"
    for cid in raw_ids:
        if not cid.lstrip("-").isdigit():
            return False, (f"TELEGRAM_CHAT_ID has a non-numeric id: {_mask_chat_id(cid)!r} "
                           f"(use comma-separated numeric ids, e.g. 111111111,222222222)")

    return True, "ok"


# Telegram is optional. Importing this module must be quiet; callers that want
# diagnostics should call validate_telegram_config() explicitly.
