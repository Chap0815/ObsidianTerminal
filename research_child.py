"""Process-local research bootstrap; importing this module loads only stdlib.

Preparation is one-shot on a fresh Main thread, before application imports.
The caller owns the returned actor and must close it on that same thread.
"""
import os
import threading

_attempted = False
_actor = None
_owner = None

def prepare_research_child(*, runtime_root, registration_request_id, deadline,
        config_overrides=None, exchange_factory=None, pass_seconds=180., cleanup_seconds=60.,
        bot='TREND', cross_policy=None, futures_policy=None):
    global _attempted, _actor, _owner
    if _attempted or threading.current_thread() is not threading.main_thread():
        raise RuntimeError('one fresh original Main child preparation required')
    import research_runtime
    # Original API validates an empty local root, all ancestors, reparse points,
    # source disjointness, quiet Main and absence of application/backend imports.
    record = research_runtime.configure_isolated_research_runtime(runtime_root)
    _attempted = True
    _owner = (os.getpid(), threading.get_ident())
    os.chdir(record.runtime_root)
    import research_actor
    try:
        _actor = research_actor.provision_original_sim_actor(
            bot=bot, runtime_root=record.runtime_root, registration_request_id=registration_request_id,
            deadline=deadline, config_overrides=config_overrides, exchange_factory=exchange_factory,
            pass_seconds=pass_seconds, cleanup_seconds=cleanup_seconds, cross_policy=cross_policy,
            futures_policy=futures_policy)
    except BaseException as error:
        try:
            _actor = BaseException.__getattribute__(error, 'actor')
        except BaseException:
            pass  # Never replace the original/control exception during annotation.
        raise
    return _actor

def current_research_actor():
    if (threading.current_thread() is not threading.main_thread()
            or _owner != (os.getpid(), threading.get_ident()) or _actor is None):
        raise RuntimeError('current original Main child actor required')
    return _actor
