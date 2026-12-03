"""Release only the existing cash worker's resources after its loop exits."""
from __future__ import annotations


def close_cash_worker_resources(host, *, primary_error=None):
    """Attempt both cleanups; an escaping primary exception keeps its identity.

    Called only from the FUTREND LIVE reconcile-thread finally, never per batch.
    No booking, source, account or claim-release authority is supplied here.
    """
    errors = []
    try:
        from trading.futrend_cash_worker import close_worker_client
        close_worker_client(host)
    except BaseException as error:
        errors.append(('clone', error))
    try:
        from core.database import close_thread_local_conn
        if close_thread_local_conn() is not True:
            raise RuntimeError('cash worker database cleanup incomplete')
    except BaseException as error:
        errors.append(('database', error))
    if not errors:
        return
    if primary_error is not None:
        for phase, error in errors:
            BaseException.add_note(primary_error,
                'cash worker ' + phase + ' cleanup failed: ' + type(error).__name__)
        return
    raise BaseExceptionGroup('cash worker cleanup failed', [error for _, error in errors])