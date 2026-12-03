"""Bounded response readers for untrusted external news payloads."""
from __future__ import annotations

import json
from collections.abc import Callable, Mapping

MAX_RSS_RESPONSE_BYTES = 2 * 1024 * 1024
_STREAM_CHUNK_BYTES = 64 * 1024


def _unique_external_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate external JSON key: {key}")
        result[key] = value
    return result


def _reject_external_json_constant(value: str):
    raise ValueError(f"non-standard external JSON constant: {value}")


def _close_response_quietly(response) -> None:
    try:
        closer = getattr(response, "close", None)
        if callable(closer):
            closer()
    except Exception:
        pass


def require_success(response) -> None:
    """Raise for an HTTP failure and always release a streamed response."""
    checker = getattr(response, "raise_for_status", None)
    if not callable(checker):
        _close_response_quietly(response)
        raise ValueError("response does not expose status validation")
    try:
        checker()
    except BaseException:
        _close_response_quietly(response)
        raise


def read_bounded_response(
    response,
    *,
    max_bytes: int = MAX_RSS_RESPONSE_BYTES,
    check_deadline: Callable[[], None] | None = None,
) -> bytes:
    """Bound decompressed size and optionally check a deadline between reads."""
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("response byte limit must be a positive integer")
    closer = getattr(response, "close", None)
    try:
        if check_deadline is not None:
            check_deadline()
        headers = getattr(response, "headers", None)
        if isinstance(headers, Mapping):
            raw_length = headers.get("Content-Length")
            if raw_length is not None:
                if type(raw_length) not in (int, str):
                    declared = None
                else:
                    try:
                        declared = int(raw_length)
                    except (TypeError, ValueError, OverflowError):
                        declared = None
                if declared is not None and declared > max_bytes:
                    raise ValueError("response exceeds byte limit")

        iterator = getattr(response, "iter_content", None)
        if callable(iterator):
            chunks: list[bytes] = []
            total = 0
            stream = iter(iterator(chunk_size=_STREAM_CHUNK_BYTES))
            try:
                while True:
                    if check_deadline is not None:
                        check_deadline()
                    try:
                        chunk = next(stream)
                    except StopIteration:
                        break
                    if check_deadline is not None:
                        check_deadline()
                    if type(chunk) not in (bytes, bytearray):
                        raise ValueError("response chunk must be bytes")
                    if not chunk:
                        continue
                    total += len(chunk)
                    if total > max_bytes:
                        raise ValueError("response exceeds byte limit")
                    chunks.append(bytes(chunk))
            finally:
                del stream
            return b"".join(chunks)

        content = getattr(response, "content", None)
        if type(content) not in (bytes, bytearray):
            raise ValueError("response content must be bytes")
        if len(content) > max_bytes:
            raise ValueError("response exceeds byte limit")
        return bytes(content)
    finally:
        if callable(closer):
            try:
                closer()
            except Exception:
                pass


def read_bounded_json_response(
    response,
    *,
    max_bytes: int = MAX_RSS_RESPONSE_BYTES,
    check_deadline: Callable[[], None] | None = None,
):
    """Decode bounded JSON; tiny test doubles may expose only ``json()``."""
    if callable(getattr(response, "iter_content", None)) or isinstance(
        getattr(response, "content", None), (bytes, bytearray)
    ):
        if check_deadline is None:
            payload = read_bounded_response(response, max_bytes=max_bytes)
        else:
            payload = read_bounded_response(response, max_bytes=max_bytes, check_deadline=check_deadline)
            check_deadline()
        return json.loads(
            payload,
            object_pairs_hook=_unique_external_json_object,
            parse_constant=_reject_external_json_constant,
        )
    try:
        if check_deadline is not None:
            check_deadline()
        decoder = getattr(response, "json", None)
        if not callable(decoder):
            raise ValueError("response does not expose JSON content")
        return decoder()
    finally:
        _close_response_quietly(response)
