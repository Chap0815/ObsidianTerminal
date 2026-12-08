"""DATA-only child session; transport identity and original closure are external.

The reader may accept messages and cancel; only its trusted controller calls
begin_quiesce immediately before the genuine original shutdown handler. Main
must check eligible_request AND original closed-resource evidence separately.
No snapshot, message or method result grants native capability or training.
"""
from __future__ import annotations

from dataclasses import dataclass
from threading import RLock
from time import monotonic_ns
from typing import Callable

from research_control_protocol import decode_frame, encode_frame

SECOND_NS = 1_000_000_000
MAX_REQUEST_HORIZON_NS = 900 * SECOND_NS
QUIESCE_BUDGET_NS = 75 * SECOND_NS


@dataclass(frozen=True)
class Request:
    request_id: str
    mode: str
    deadline_ns: int


@dataclass(frozen=True)
class Snapshot:
    run_id: str
    runtime_pid: int
    control_id: str | None
    run_started: bool
    request: Request | None
    cancelled: bool
    reason: str | None
    quiesce_started_ns: int | None
    quiesce_finished: bool
    stop_deadline_ns: int | None
    parent_stop_bound_ns: int | None


class ChildSession:
    """Control ID is correlation data, fixed by constructor or first acceptance.

    Without an expected ID, isolated EOF may retain None and has no wire nonce.
    Neither a fixed ID nor a result acknowledgement confers native authority.
    """
    def __init__(self, run_id: str, runtime_pid: int,
                 clock_ns: Callable[[], int] = monotonic_ns, *,
                 expected_request_id: str | None = None,
                 allowed_modes: tuple[str, ...] = ('corpus', 'fit')):
        if type(allowed_modes) is not tuple:
            raise ValueError('immutable research modes required')
        encode_frame(dict(kind="ready", schema_version=1, run_id=run_id,
                          runtime_pid=runtime_pid, allowed_modes=list(allowed_modes)))
        if expected_request_id is not None:
            encode_frame(dict(kind="cancel", schema_version=1, run_id=run_id,
                              target_pid=runtime_pid, request_id=expected_request_id))
        self._run_id, self._pid, self._clock = run_id, runtime_pid, clock_ns
        self._lock = RLock()
        self._request: Request | None = None
        self._run_started = False
        self._cancelled, self._reason = False, None
        self._started: int | None = None
        self._finished = False
        self._deadline: int | None = None
        self._parent_bound: int | None = None
        self._control_id = expected_request_id
        self._allowed_modes = allowed_modes

    def _cancel(self, reason: str) -> bool:
        if self._cancelled:
            return False
        self._cancelled, self._reason = True, reason
        return True

    def _expire(self, now: int) -> None:
        if self._request is not None and now >= self._request.deadline_ns:
            self._cancel("request_expired")
        bound = self._deadline if self._deadline is not None else self._parent_bound
        if not self._finished and bound is not None and now >= bound:
            self._cancel("stop_budget_expired")

    def cancel(self, reason: str) -> bool:
        """Permanent cancellation, including EOF, real signals and reader error."""
        if type(reason) is not str or not reason or len(reason) > 128:
            raise ValueError("reason must be a nonempty string of at most 128 characters")
        with self._lock:
            return self._cancel(reason)

    def accept(self, message: dict) -> bool:
        """Validate/copy DATA, then bind; false means ignored with no new action.

        Malformed/unsupported messages raise ValueError; reader policy must
        cancel on protocol/transport failure. Replays cannot restart research.
        """
        msg = decode_frame(encode_frame(message))
        if msg["kind"] not in {"request", "cancel", "stop_budget"}:
            raise ValueError("child accepts request, cancel or stop_budget only")
        with self._lock:
            if msg["run_id"] != self._run_id or msg["target_pid"] != self._pid:
                return False
            if self._control_id is not None and msg["request_id"] != self._control_id:
                return False
            kind = msg["kind"]
            if kind == "cancel":
                changed = self._cancel("parent_cancel")
                if changed:
                    self._control_id = msg["request_id"]
                return changed
            if kind == "stop_budget":
                bound = msg["deadline_ns"]
                if self._parent_bound is not None and bound >= self._parent_bound:
                    return False
                self._control_id, self._parent_bound = msg["request_id"], bound
                if self._deadline is not None:
                    self._deadline = min(self._deadline, bound)
                self._expire(self._clock())
                return True
            if msg["mode"] not in self._allowed_modes:
                return False
            now = self._clock()
            self._expire(now)
            if self._cancelled or self._request is not None:
                return False
            deadline = msg["deadline_ns"]
            if deadline <= now:
                self._cancel("request_expired")
                return False
            if deadline - now > MAX_REQUEST_HORIZON_NS:
                return False
            self._request = Request(msg["request_id"], msg["mode"], deadline)
            self._control_id = msg["request_id"]
            return True

    def begin_quiesce(self) -> Snapshot:
        """Trusted in-process anchor only; repeat calls never reset the budget."""
        with self._lock:
            now = self._clock()
            if self._started is None:
                self._started = now
                self._deadline = now + QUIESCE_BUDGET_NS
                if self._parent_bound is not None:
                    self._deadline = min(self._deadline, self._parent_bound)
            self._expire(now)
            return self._snapshot()

    def begin_run(self) -> bool:
        """Linearize the explicit parent start decision, DATA lifecycle only.

        No request is required; parent spawn/start authorization is external.
        Main releases this lock before calling its genuine owned actor's run.
        A later cancel remains accepted and requires genuine shutdown after
        readiness; this method does not promise instantaneous cancellation.
        """
        with self._lock:
            self._expire(self._clock())
            if self._cancelled or self._run_started:
                return False
            self._run_started = True
            return True

    def finish_quiesce(self) -> bool:
        """Record lifecycle completion; this method supplies no closure authority.

        Trusted Main calls only after separately proving original final-state
        completion and closed capture. No boolean/native attestation is accepted.
        False means no anchor, an expired deadline, or permanent cancellation.
        Finishing releases only the stop budget; request expiry/cancel still apply.
        """
        with self._lock:
            self._expire(self._clock())
            if self._started is None or self._cancelled:
                return False
            self._finished = True
            return True

    def eligible_request(self) -> Request | None:
        """Immutable request data only; Main rechecks before/during training."""
        with self._lock:
            self._expire(self._clock())
            return None if self._cancelled else self._request

    def _snapshot(self) -> Snapshot:
        return Snapshot(self._run_id, self._pid, self._control_id, self._run_started,
                        self._request, self._cancelled,
                        self._reason, self._started, self._finished,
                        self._deadline, self._parent_bound)

    def snapshot(self) -> Snapshot:
        with self._lock:
            self._expire(self._clock())
            return self._snapshot()
