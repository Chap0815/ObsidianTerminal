"""Deadline-aware admission for the pinned CPython 3.12 thread pool."""

from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import thread as _thread
from contextlib import ExitStack


NOT_ENQUEUED = object()
_STDLIB_SUBMIT = ThreadPoolExecutor.submit
_STDLIB_SHUTDOWN = ThreadPoolExecutor.shutdown


def submit_before_deadline(pool, deadline, clock, function, /, *args, wait_for_locks=True, queue_handoff=None):
    """Submit a real WorkItem, or report that no queue handoff was attempted."""
    submit = pool.submit
    if (deadline is None or type(pool) is not ThreadPoolExecutor
            or getattr(submit, "__func__", None) is not _STDLIB_SUBMIT):
        if queue_handoff is not None:
            queue_handoff[0] = True
        return submit(function, *args)

    # Keep the order and shutdown checks from CPython's original submit.
    with ExitStack() as held:
        for lock in (pool._shutdown_lock, _thread._global_shutdown_lock):
            remaining = deadline - clock()
            if remaining <= 0.0 or not lock.acquire(timeout=remaining if wait_for_locks else 0.0):
                return NOT_ENQUEUED
            held.callback(lock.release)
        if pool._broken:
            raise _thread.BrokenThreadPool(pool._broken)
        if pool._shutdown:
            raise RuntimeError("cannot schedule new futures after shutdown")
        if _thread._shutdown:
            raise RuntimeError("cannot schedule new futures after interpreter shutdown")

        future = Future()
        work = _thread._WorkItem(future, function, args, {})
        if clock() >= deadline:
            return NOT_ENQUEUED
        # Any exception after this point can leave worker ownership active.
        if queue_handoff is not None:
            queue_handoff[0] = True
        pool._work_queue.put(work)
        pool._adjust_thread_count()
        return future


def try_signal_executor_shutdown(pool) -> bool | None:
    """Start normal shutdown without canceling or joining native workers."""
    if (type(pool) is not ThreadPoolExecutor
            or getattr(pool.shutdown, "__func__", None) is not _STDLIB_SHUTDOWN):
        return None
    if not pool._shutdown_lock.acquire(blocking=False):
        return False
    try:
        pool._shutdown = True
        pool._work_queue.put(None)
        return True
    finally:
        pool._shutdown_lock.release()
