"""In-process proof of one completed original strict research training call.

This is a policy boundary for cooperating native callers, not a sandbox against
arbitrary hostile Python.  JSON facts remain data and never reconstruct handles.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from collections import OrderedDict
from dataclasses import dataclass
from hashlib import sha256
import ast
import importlib
import io
import json
import os
from pathlib import Path
import sys
import threading
import time
from types import CodeType, FunctionType, ModuleType, MappingProxyType, BuiltinFunctionType
from uuid import uuid4
from weakref import WeakKeyDictionary

# Original stdlib factory identities only; never qualification results.
_ORIGIN_PATH_FACTORY = Path
_ORIGIN_CANONICAL_PATH_TYPE = type(Path())
_ORIGIN_SOURCE_PATH_OPEN = Path.open
_ORIGIN_SOURCE_IO_OPEN = io.open
_ORIGIN_SOURCE_FSTAT = os.fstat
_ORIGIN_SOURCE_STAT_TYPE = os.stat_result
_ORIGIN_SOURCE_BUFFERED = io.BufferedReader
_ORIGIN_SOURCE_RAW = io.FileIO
_ORIGIN_SOURCE_PATH_CODE = Path.open.__code__
_ORIGIN_SOURCE_PATH_DEFAULTS = Path.open.__defaults__
_ORIGIN_SOURCE_PATH_KWDEFAULTS = Path.open.__kwdefaults__
_ORIGIN_SOURCE_TYPE = type
_ORIGIN_SOURCE_VARS = vars
_ORIGIN_SOURCE_LEN = len
_ORIGIN_SOURCE_MIN = min
_ORIGIN_SOURCE_DICT = dict
_ORIGIN_SOURCE_STR = str
_ORIGIN_SOURCE_IO_MODULE = io
_ORIGIN_SOURCE_OS_MODULE = os
_ORIGIN_SOURCE_GLOBALS = globals

_SEAL = object()
_PROCESS = uuid4().hex
_RUNS = WeakKeyDictionary()
_HANDLES = WeakKeyDictionary()
_ACTIVE_READER = ContextVar('native_training_qualification_reader', default=None)
# Compiled immutable code only. Never cache bindings, functions or qualification.
_ORIGIN_SOURCE_COMPILES = OrderedDict()
# Immutable source-root DATA only; never retain loaded functions or bindings.
_ORIGIN_CODE_INDEX = OrderedDict()
_ORIGIN_INDEX_MAX_NODES = 4096
_ORIGIN_INDEX_MAX_BYTES = 4 * 1024 * 1024
_ORIGIN_INDEX_MAX_NODES_TOTAL = 32768
# Optional code-traversal DATA only; source bytes and bindings stay fresh.
_ORIGIN_CODE_PREFIXES = OrderedDict()
_ORIGIN_SOURCE_COMPILES_LOCK = threading.RLock()
_ORIGINAL_QUOTE_SOURCE_DEADLINE = ContextVar('original_quote_source_deadline', default=None)
_MAX_LIVE = 128
_MAX_FACTS = 512 * 1024
_TRAINER = 'trading.original_futrend_training'
_ROLES = (
    (_TRAINER, 'train_original_futrend'),
    (_TRAINER, 'read_original_futrend_campaigns.__wrapped__'),
    (_TRAINER, '_native_target'), (_TRAINER, '_entry'),
    (_TRAINER, '_campaign'), (_TRAINER, '_cashflows'),
    *tuple((_TRAINER, name) for name in ('_number', '_same_number', '_utc', '_native_time',
        '_ms', '_plain', '_hash', '_scope', '_ready', '_trade_identity', '_graph_records', '_sources')),
    (_TRAINER, '_Index.__init__'), (_TRAINER, '_Index.read'),
    ('trading.original_raw_training', 'select_original_raw_training'),
    ('trading.original_raw_training', '_policy'),
    ('trading.original_native_profiles', 'validate_original_native_target'),
    ('core.original_service_port_reader', 'read_original_entry_feature'),
    ('core.original_service_port_reader', 'read_private_port_pair'),
    ('core.original_partial_effect_reader', 'read_original_partial_effect'),
    ('core.original_partial_effect_reader', 'read_original_recovered_partial_effect'),
    ('core.original_close_graph_reader', 'read_original_close_graph'),
    ('core.original_recovery_graph_reader', 'read_original_recovery_graph'),
    ('core.original_feature_observation_reader', 'read_original_feature_observation'),
    ('trading.funding_evidence', 'serialize_funding_evidence'),
    ('trading.funding_evidence', 'decode_funding_evidence'),
    ('trading.expectancy_training', 'expanding_walk_forward_fit'),
    *tuple(('trading.expectancy_training', name) for name in (
        'normalize_walk_forward_sizes', 'normalize_calibration_controls', 'normalize_feature_order',
        '_training_number', '_training_timestamp', '_label_ready_time', '_decision_cutoff_time',
        '_validate_rows', '_validate_grouped_identities', '_grouped_units', '_grouped_disjoint',
        '_split_grouped_fit_calibration', '_grouped_walk_forward_fit', '_fit_model', '_fit_platt',
        '_predict', '_calibration_metrics')),
    ('trading.profit_experiments', 'LinearExpectancyModel.__post_init__'),
    ('trading.native_model_consumer', 'native_artifact_template_from_report'),
    ('trading.original_futrend_artifact', 'build_original_futrend_artifact_candidate'),
    *tuple(('trading.original_futrend_partitioned_training', name) for name in (
        'read_partitioned_original_futrend_campaigns', '_observe_native_partition',
        '_native_budget', '_combine', '_groups', '_generation_ids')),
)


_NATIVE_CLOSED_PIT_ROLES=(
    (_TRAINER,'_cashflows_closed_finance_pit'),(_TRAINER,'_finance_sql_budget.__wrapped__'),
    (_TRAINER,'_campaign_physical_v1'),(_TRAINER,'_physical_pit_cashflows_v1'),
    (_TRAINER,'_physical_row_v1'),(_TRAINER,'_native_closed_capture_join_v1'),
    (_TRAINER,'_physical_cash_identities'),
    ('core.original_recovery_graph_reader','read_original_current_futrend_graph'),
    ('trading.original_native_profiles','_manifest_bytes'),
    (_TRAINER,'_Index.charge'),(_TRAINER,'_Index.check'),(_TRAINER,'_sources_for_policy'),
    *tuple(('core.futrend_training_finance_pit_v1',name) for name in (
        'read_actual_entry_training_pit_db','read_actual_entry_training_pit_v2_db','read_actual_trade_closed_generation_pit_db',
        'read_actual_original_r1_receipt_pit_db','read_actual_original_r1_revision_page_db',
        'read_actual_closed_revision_page_db')),
    *tuple(('core.futrend_entry_finance_seal_v1',name) for name in (
        'verify_schema_v1','read_actual_entry_finance_header_db','read_actual_entry_finance_event_page_db',
        'verify_schema_v2','read_actual_entry_finance_header_v2_db','read_actual_entry_finance_event_page_v2_db')),
    *tuple(('core.futrend_cash_day_v4',name) for name in ('prepare_actual_entry_audit_pit_v2_db',
        'entry_audit_prepared_v2_data','assert_actual_entry_audit_pit_v2_db','read_actual_entry_audit_event_page_v2_db')),
    ('core.futrend_cash_day_v4','prepare_actual_entry_audit_pit_db'),
    ('core.futrend_cash_day_v4','entry_audit_prepared_data'),
    ('core.futrend_cash_day_v4','assert_actual_entry_audit_pit_db'),
    ('core.futrend_cash_day_v4','read_actual_entry_audit_event_page_db'),
    ('core.futrend_day_inventory_sql_v1','read_actual_inventory_window_db'),
    ('core.native_cash_price_receipt_v4','read_actual_native_v4_receipt'),
    ('core.futrend_native_closed_allocation_v1','prepare_historical_native_closed_result_read_db'),
    ('core.futrend_native_terminal_v1','read_actual_native_terminal_anchor_db'),
    ('core.futrend_allocation_dag_sql_v1','_read_actual_replay_values_db'),
)


_SPOT_SIM_TRAINER='trading.original_spot_sim_training'
_SPOT_SIM_DOMAIN='original_spot_sim_same_actor_v1'
_SPOT_SIM_CLOSED_WORKER_DOMAIN='original_spot_sim_closed_worker_v1'
_SPOT_SIM_ROLES=(
    *tuple((_SPOT_SIM_TRAINER,name)for name in('train_original_spot_sim','_plain','_hash','_utc_ms','_policy_constants',
        '_sources','_static_feature_contracts','_training_domain','_closed_owner_basis','_selected_basis',
        'build_original_spot_sim_artifact_template','_native_completion_facts')),
    *tuple(('trading.original_raw_training',name)for name in('read_original_spot_sim_campaigns',
        'select_original_spot_raw_training','_project_original_spot_sim_campaign','original_spot_feature_domain')),
    ('trading.original_spot_cash_contract','original_spot_sim_training_target_domain'),
    ('core.original_feature_observation_reader','read_original_spot_preentry_features'),
    ('core.original_spot_cash_reader','read_original_spot_modeled_cost'),
    ('trading.original_raw_training','sample_native_fit_clock'),
    ('trading.original_raw_training','_interval'),
    ('trading.expectancy_contract_codec','decode_original_feature_observation'),
    *tuple(('trading.original_reader_profiles',name)for name in('resolve_spot_sim_reader_compatibility',
        'valid_reader_source_manifest','_compatibility_digest','_compatibility_path','_compatibility_sha')),
    ('trading.native_model_consumer','native_artifact_template_from_report'),
    ('trading.native_training_qualification','_plan_native_training'),
    ('tools.simulation_workspace','register_planned_trial'),
    ('tools.simulation_workspace','validate_trial_registry_options'),
    *tuple(role for role in _ROLES if role[0]in('trading.expectancy_training','trading.profit_experiments')))

_SPOT_SIM_CLOSED_WORKER_ROLES=(*_SPOT_SIM_ROLES,
    (_SPOT_SIM_TRAINER,'_closed_worker_owner_basis'),
    *tuple(('trading.original_trend_worker_capture',name)for name in(
        'TrendSimSourceClosedAudit.to_native','_closed_audit_facts','_sim_closed_source_bindings',
        'read_original_trend_sim_closed_source','_current_original_trend_sim_closed_read',
        '_inspect_original_trend_sim_closed_observation','inspect_original_trend_received_observation',
        'OriginalTrendSimClosedSourceRead.__init__','OriginalTrendSimClosedSourceRead.__enter__',
        'OriginalTrendSimClosedSourceRead._check','OriginalTrendSimClosedSourceRead.__exit__')),
    ('trading.native_finance_journal','_inspect_original_trend_sim_closed_roster'))


def _bytes(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


def _hash(value):
    return sha256(_bytes(value)).hexdigest()


def _digest(value):
    return type(value) is str and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def _resolve(module_name, path):
    module = importlib.import_module(module_name)
    if type(module) is not ModuleType or sys.modules.get(module_name) is not module:
        raise ValueError('native training module identity unavailable')
    value = module
    for name in path.split('.'):
        value = getattr(value, name)
    return module, value


@contextmanager
def original_quote_source_deadline(deadline_monotonic):
    if deadline_monotonic is None:
        yield
        return
    current = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    deadline = deadline_monotonic if current is None else min(current, deadline_monotonic)
    token = _ORIGINAL_QUOTE_SOURCE_DEADLINE.set(deadline)
    try:
        yield
    finally:
        _ORIGINAL_QUOTE_SOURCE_DEADLINE.reset(token)


class OriginalQuoteSourceDeadlineExpired(TimeoutError):
    """The bound market-source proof ran out of time."""


def _require_quote_source_time(deadline):
    if time.monotonic() >= deadline:
        raise OriginalQuoteSourceDeadlineExpired('original quote source proof deadline expired')


def _origin(module_name, path, compiled=None):
    """Match loaded Python code to its defining source without executing it."""
    from trading.loaded_code_identity import freeze_function
    deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    if deadline is not None:
        _require_quote_source_time(deadline)
    module, function = _resolve(module_name, path)
    qualname = path.removesuffix('.__wrapped__')
    if (type(function) is not FunctionType or function.__module__ != module_name
            or function.__qualname__ != qualname or function.__globals__ is not vars(module)):
        raise ValueError('native training function origin mismatch')
    source_path = Path(module.__file__).resolve(strict=True)
    code_filename = function.__code__.co_filename
    if not (Path is _ORIGIN_PATH_FACTORY
            and type(source_path) is _ORIGIN_CANONICAL_PATH_TYPE
            and type(code_filename) is str and code_filename == str(source_path)):
        if Path(code_filename).resolve(strict=True) != source_path:
            raise ValueError('native training code is outside its defining source')
    cache = {} if compiled is None else compiled
    # Read and hash actual bytes on EVERY call, including a caller-provided
    # PRE dictionary hit. mtime/size and previous loaded identity are not proof.
    if deadline is not None:
        _require_quote_source_time(deadline)
    with source_path.open('rb') as source_stream:
        read_limit = 2 * 1024 * 1024 + 1
        read_size = read_limit
        # Metadata is only an allocation hint for the exact ordinary disk reader.
        # Foreign dispatches retain the old single read, including its errors.
        if (type is _ORIGIN_SOURCE_TYPE and vars is _ORIGIN_SOURCE_VARS
                and len is _ORIGIN_SOURCE_LEN and min is _ORIGIN_SOURCE_MIN):
            namespace = _ORIGIN_SOURCE_GLOBALS()
            io_module, os_module = namespace.get('io'), namespace.get('os')
            if (Path is _ORIGIN_PATH_FACTORY
                    and type(source_path) is _ORIGIN_CANONICAL_PATH_TYPE
                    and Path.__dict__.get('open') is _ORIGIN_SOURCE_PATH_OPEN
                    and type(source_path).__dict__.get('open', _ORIGIN_SOURCE_PATH_OPEN) is _ORIGIN_SOURCE_PATH_OPEN
                    and _ORIGIN_SOURCE_PATH_OPEN.__code__ is _ORIGIN_SOURCE_PATH_CODE
                    and _ORIGIN_SOURCE_PATH_OPEN.__defaults__ is _ORIGIN_SOURCE_PATH_DEFAULTS
                    and _ORIGIN_SOURCE_PATH_OPEN.__kwdefaults__ is _ORIGIN_SOURCE_PATH_KWDEFAULTS
                    and io_module is _ORIGIN_SOURCE_IO_MODULE and type(io_module) is ModuleType
                    and os_module is _ORIGIN_SOURCE_OS_MODULE and type(os_module) is ModuleType
                    and _ORIGIN_SOURCE_PATH_OPEN.__globals__.get('io') is io_module
                    and io_module.__dict__.get('open') is _ORIGIN_SOURCE_IO_OPEN
                    and type(_ORIGIN_SOURCE_IO_OPEN) is BuiltinFunctionType
                    and os_module.__dict__.get('fstat') is _ORIGIN_SOURCE_FSTAT
                    and type(_ORIGIN_SOURCE_FSTAT) is BuiltinFunctionType
                    and type(source_stream) is _ORIGIN_SOURCE_BUFFERED
                    and type(source_stream.raw) is _ORIGIN_SOURCE_RAW):
                stream_state = vars(source_stream)
                raw_state = vars(source_stream.raw)
                if (type(stream_state) is _ORIGIN_SOURCE_DICT and not stream_state
                        and type(raw_state) is _ORIGIN_SOURCE_DICT and len(raw_state) <= 1):
                    # Iterating an exact dict fetches keys without hashing/equality.
                    raw_dispatch = True
                    for raw_key in raw_state:
                        raw_dispatch = type(raw_key) is _ORIGIN_SOURCE_STR and raw_key == 'name'
                    if raw_dispatch:
                        try:
                            metadata = _ORIGIN_SOURCE_FSTAT(source_stream.fileno())
                        except (OSError, ValueError):
                            pass  # A failed optional probe never replaces the old read.
                        else:
                            if (type(metadata) is _ORIGIN_SOURCE_STAT_TYPE
                                    and type(metadata.st_mode) is int
                                    and metadata.st_mode & 0o170000 == 0o100000
                                    and type(metadata.st_size) is int and metadata.st_size >= 0):
                                read_size = min(read_limit, metadata.st_size + 1)
        if deadline is not None:
            _require_quote_source_time(deadline)
        raw = source_stream.read(read_size)
        if read_size < read_limit and len(raw) == read_size:
            # A full first read has not proved EOF; include growth within budget.
            if deadline is not None:
                _require_quote_source_time(deadline)
            raw += source_stream.read(read_limit - len(raw))
    if len(raw) > 2 * 1024 * 1024:
        raise ValueError('native training source exceeds bounded profile budget')
    if (_origin_source_check is not _ORIGIN_SOURCE_CHECK
            or _origin_source_check.__code__ is not _ORIGIN_SOURCE_CHECK_CODE
            or _origin_source_check.__globals__ is not _ORIGIN_SOURCE_CHECK_GLOBALS
            or _origin_source_check.__defaults__ is not None
            or _origin_source_check.__kwdefaults__ is not None):
        raise ValueError('native training source checker changed')
    if deadline is None:
        return _origin_source_check(module_name, path, module, function, source_path, raw, cache, freeze_function)
    # The compile cache, occurrence index and FrozenFunction's prefix cache
    # share this RLock. Acquire it before any of them can wait indefinitely.
    from trading.original_persistence_receipts import receipt_admission_lock
    with receipt_admission_lock(_ORIGIN_SOURCE_COMPILES_LOCK, deadline) as acquired:
        if not acquired:
            raise OriginalQuoteSourceDeadlineExpired('original quote source proof deadline expired')
        result = _origin_source_check(module_name, path, module, function, source_path, raw, cache, freeze_function)
    _require_quote_source_time(deadline)
    return result


def _origin_source_compile(source_path, raw, cache):
    """Bounded immutable compile DATA for freshly read source bytes.

    The caller map is a consistency assertion, never compile authority.
    No function, default, Classcell or source-validity result is retained.
    """
    optimize = sys.flags.optimize
    source_key = (source_path, sha256(raw).hexdigest(), optimize)
    with _ORIGIN_SOURCE_COMPILES_LOCK:
        retained = _ORIGIN_SOURCE_COMPILES.get(source_key)
        if retained is None:
            source_code = compile(raw, str(source_path), 'exec', dont_inherit=True,
                                  optimize=optimize)
            if type(source_code) is not CodeType or source_code.co_filename != str(source_path):
                raise ValueError('native training compile returned invalid source code')
            _ORIGIN_SOURCE_COMPILES[source_key] = (len(raw), source_code)
            # Limits concern retained source-input bytes, not an asserted
            # exact interpreter heap size. No raw-source byte strings retained.
            while (len(_ORIGIN_SOURCE_COMPILES) > 64 or
                    sum(row[0] for row in _ORIGIN_SOURCE_COMPILES.values()) > 16 * 1024 * 1024):
                evicted_key, _ = _ORIGIN_SOURCE_COMPILES.popitem(last=False)
                _ORIGIN_CODE_INDEX.pop(evicted_key, None)
        else:
            size, source_code = retained
            if (type(size) is not int or size != len(raw) or type(source_code) is not CodeType
                    or source_code.co_filename != str(source_path)):
                raise ValueError('native source compile cache entry is invalid')
            _ORIGIN_SOURCE_COMPILES.move_to_end(source_key)
    # Preserve the existing Path->CodeType PRE-snapshot dictionary API. Its
    # entries must agree with code obtained from today's exact source bytes;
    # caller declarations can never become the compile authority.
    if source_path in cache and (type(cache[source_path]) is not CodeType or cache[source_path] != source_code):
        raise ValueError('native training source changed within compiled snapshot')
    cache[source_path] = source_code
    return source_key, source_code


def _origin_source_occurrences(source_key, source_root, qualname):
    """Original bounded occurrence DATA; caller/source qualification is separate."""
    def walk():
        matches = [source_root] if source_root.co_qualname == qualname else []
        pending = [(source_root, 0)]
        while pending:
            code, index = pending[-1]
            if index == len(code.co_consts):
                pending.pop()
                continue
            pending[-1] = (code, index + 1)
            value = code.co_consts[index]
            if type(value) is CodeType:
                if value.co_qualname == qualname:
                    matches.append(value)
                pending.append((value, 0))
        return matches
    matches = None
    with _ORIGIN_SOURCE_COMPILES_LOCK:
        # Explicit external cache clears cannot leave independent stale roots.
        for key in tuple(_ORIGIN_CODE_INDEX):
            indexed = _ORIGIN_CODE_INDEX[key]
            if type(indexed) is not tuple or len(indexed) != 4:
                raise ValueError('native source occurrence index is invalid')
            retained = _ORIGIN_SOURCE_COMPILES.get(key)
            if (retained is None or type(retained) is not tuple or len(retained) != 2
                    or retained[1] is not indexed[0]):
                _ORIGIN_CODE_INDEX.pop(key, None)
                continue
            if (type(indexed[0]) is not CodeType or type(indexed[1]) is not MappingProxyType
                    or type(indexed[2]) is not int or type(indexed[3]) is not int):
                raise ValueError('native source occurrence index is invalid')
        retained = _ORIGIN_SOURCE_COMPILES.get(source_key)
        if retained is not None and type(retained) is tuple and len(retained) == 2 and retained[1] is source_root:
            indexed = _ORIGIN_CODE_INDEX.get(source_key)
            if indexed is not None:
                _ORIGIN_CODE_INDEX.move_to_end(source_key)
                matches = list(indexed[1].get(qualname, ()))
            else:
                pending = [(source_root, 0)]
                groups = {source_root.co_qualname: [source_root]}
                count = 1
                charge = 256 + len(source_root.co_qualname.encode('utf-8')) + 32
                overflow = count > _ORIGIN_INDEX_MAX_NODES or charge > _ORIGIN_INDEX_MAX_BYTES
                while pending and not overflow:
                    code, index = pending[-1]
                    if index == len(code.co_consts):
                        pending.pop()
                        continue
                    pending[-1] = (code, index + 1)
                    value = code.co_consts[index]
                    if type(value) is CodeType:
                        count += 1
                        charge += 32 + len(value.co_qualname.encode('utf-8'))
                        if count > _ORIGIN_INDEX_MAX_NODES or charge > _ORIGIN_INDEX_MAX_BYTES:
                            overflow = True
                            break
                        groups.setdefault(value.co_qualname, []).append(value)
                        pending.append((value, 0))
                if not overflow:
                    immutable = MappingProxyType({name: tuple(items) for name, items in groups.items()})
                    _ORIGIN_CODE_INDEX[source_key] = (source_root, immutable, count, charge)
                    while (len(_ORIGIN_CODE_INDEX) > 64 or
                            sum(row[2] for row in _ORIGIN_CODE_INDEX.values()) > _ORIGIN_INDEX_MAX_NODES_TOTAL or
                            sum(row[3] for row in _ORIGIN_CODE_INDEX.values()) > _ORIGIN_INDEX_MAX_BYTES):
                        _ORIGIN_CODE_INDEX.popitem(last=False)
                    # Even if a total budget prevents retention, the completed
                    # immutable index gives this lookup the full occurrence set.
                    matches = list(immutable.get(qualname, ()))
    if matches is None:
        matches = walk()
    return matches


def _origin_source_check(module_name, path, module, function, source_path, raw, cache, freeze_function):
    """Check one freshly resolved function against the given bounded source bytes."""
    qualname = path.removesuffix('.__wrapped__')
    source_compile = _ORIGIN_SOURCE_COMPILE
    if (type(source_compile) is not FunctionType
            or _origin_source_compile is not source_compile
            or source_compile.__code__ is not _ORIGIN_SOURCE_COMPILE_CODE
            or source_compile.__globals__ is not _ORIGIN_SOURCE_COMPILE_GLOBALS
            or source_compile.__globals__ is not globals()
            or source_compile.__defaults__ is not None
            or source_compile.__kwdefaults__ is not None or source_compile.__closure__ is not None):
        raise ValueError('native training source compile helper changed')
    source_key, source_code = source_compile(source_path, raw, cache)
    deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    if deadline is not None:
        _require_quote_source_time(deadline)
    loaded_check = _ORIGIN_LOADED_CHECK
    if (type(loaded_check) is not FunctionType
            or _origin_loaded_check is not loaded_check
            or loaded_check.__code__ is not _ORIGIN_LOADED_CHECK_CODE
            or loaded_check.__globals__ is not _ORIGIN_LOADED_CHECK_GLOBALS
            or loaded_check.__globals__ is not globals()
            or loaded_check.__defaults__ is not None
            or loaded_check.__kwdefaults__ is not None or loaded_check.__closure__ is not None):
        raise ValueError('native training loaded checker changed')
    return loaded_check(module_name, path, module, function, source_path,
                         source_key, source_code, cache, freeze_function, qualname)


def _origin_loaded_check(module_name, path, module, function, source_path,
                         source_key, source_root, cache, freeze_function, qualname):
    """Private loaded-body check over caller-bound immutable compile DATA.

    This function does not prove disk freshness or issue source authority.
    Legacy binds DATA through its compile front; phase binds its genuine BEGIN.
    """
    # Index and fallback live in the already source-bound origin code; caller
    # PRE declarations never become source or occurrence authority.
    source_occurrences = _ORIGIN_SOURCE_OCCURRENCES
    if (type(source_occurrences) is not FunctionType
            or _origin_source_occurrences is not source_occurrences
            or source_occurrences.__code__ is not _ORIGIN_SOURCE_OCCURRENCES_CODE
            or source_occurrences.__globals__ is not _ORIGIN_SOURCE_OCCURRENCES_GLOBALS
            or source_occurrences.__globals__ is not globals()
            or source_occurrences.__defaults__ is not None
            or source_occurrences.__kwdefaults__ is not None or source_occurrences.__closure__ is not None):
        raise ValueError('native training source occurrence helper changed')
    matches = source_occurrences(source_key, source_root, qualname)
    deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    if deadline is not None:
        _require_quote_source_time(deadline)
    if len(matches) != 1 or matches[0].co_freevars:
        raise ValueError('native training source has no unique closed function body')
    source_function = FunctionType(matches[0], vars(module), function.__name__, function.__defaults__)
    source_function.__kwdefaults__ = function.__kwdefaults__
    prefixes = (_ORIGIN_CODE_PREFIXES, _ORIGIN_SOURCE_COMPILES_LOCK)
    frozen = freeze_function(function, _code_prefixes=prefixes)
    if frozen.manifest['code_sha256'] != freeze_function(source_function, _code_prefixes=prefixes).manifest['code_sha256']:
        raise ValueError('native training loaded body differs from original source')
    if path.endswith('.__wrapped__'):
        explicit_contextmanager=(module_name,path)in(
            ('core.symbol_locks','close_lock.__wrapped__'),
            ('trading.entry_model_pin','entry_model_decision_scope.__wrapped__'),
            ('core.original_spot_capture_service','OriginalSpotCaptureService.observe_operation.__wrapped__'),
            ('trading.original_spot_recovery_read_capture','original_spot_recovery_read_session.__wrapped__'))
        if explicit_contextmanager:
            _wrapper_module,wrapper=_resolve(module_name,qualname)
            # Two explicit original generators; no generic decorator/class allow.
            factory,_=_origin('contextlib','contextmanager',compiled=cache)
            decorator_codes=[code for code in factory.__code__.co_consts if type(code)is CodeType]
            wrapper_globals=factory.__globals__
        else:
            wrapper = getattr(module, qualname)
            decorator_codes = [code for code in module._pinned_read_scope.__code__.co_consts
                               if type(code) is CodeType]
            wrapper_globals=vars(module)
        if (type(wrapper) is not FunctionType or wrapper.__globals__ is not wrapper_globals
                or wrapper.__code__ not in decorator_codes or wrapper.__closure__ is None
                or len(wrapper.__closure__) != 1 or wrapper.__closure__[0].cell_contents is not function):
            raise ValueError('native original reader wrapper changed')
    return function, frozen


_ORIGIN_SOURCE_OCCURRENCES = _origin_source_occurrences
_ORIGIN_SOURCE_OCCURRENCES_CODE = _origin_source_occurrences.__code__
_ORIGIN_SOURCE_OCCURRENCES_GLOBALS = _origin_source_occurrences.__globals__
# Factory dispatch identities only, not source or loaded-binding validity.
_ORIGIN_OCCURRENCE_DISPATCH = (('CodeType',CodeType),('MappingProxyType',MappingProxyType),
    ('type',type),('len',len),('tuple',tuple),('list',list),('sum',sum))


_ORIGIN_SOURCE_COMPILE = _origin_source_compile
_ORIGIN_SOURCE_COMPILE_CODE = _origin_source_compile.__code__
_ORIGIN_SOURCE_COMPILE_GLOBALS = _origin_source_compile.__globals__
_ORIGIN_SOURCE_COMPILE_BUILTIN = compile

_ORIGIN_LOADED_CHECK = _origin_loaded_check
_ORIGIN_LOADED_CHECK_CODE = _origin_loaded_check.__code__
_ORIGIN_LOADED_CHECK_GLOBALS = _origin_loaded_check.__globals__

_ORIGIN_SOURCE_CHECK = _origin_source_check
_ORIGIN_SOURCE_CHECK_CODE = _origin_source_check.__code__
_ORIGIN_SOURCE_CHECK_GLOBALS = _origin_source_check.__globals__


class _Run:
    __slots__ = ('__weakref__',)


class NativeTrainingQualification:
    """Opaque identity token; construction, copying and serialization are denied."""
    __slots__ = ('__weakref__',)

    def __new__(cls, seal=None):
        if cls is not NativeTrainingQualification or seal is not _SEAL:
            raise TypeError('native training qualification is issued only by original execution')
        return super().__new__(cls)

    def __copy__(self):
        raise TypeError('native qualification cannot be copied')

    def __deepcopy__(self, memo):
        raise TypeError('native qualification cannot be copied')

    def __reduce_ex__(self, protocol):
        raise TypeError('native qualification cannot be serialized')


@dataclass(frozen=True, slots=True)
class NativeTrainingFacts:
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


def _state(run):
    if type(run) is not _Run or run not in _RUNS:
        raise ValueError('original native training run identity required')
    state = _RUNS[run]
    if (state['pid'], state['thread'], state['process']) != (os.getpid(), threading.get_ident(), _PROCESS):
        raise ValueError('native training run left its original process or thread')
    return state


def _caller(state, role):
    frame = sys._getframe(2)
    function = state['roles'][role][0]
    if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:
        raise ValueError('native qualification requires its actual original caller')


def _check_roles(state):
    cache = {}
    for role, (original, frozen) in state['roles'].items():
        current, _ = _origin(*role, compiled=cache)
        if current is not original or not frozen.matches(current):
            raise ValueError('native training role changed during execution')
    trainer = importlib.import_module(state.get('trainer',_TRAINER))
    constants=(trainer._policy_constants()if state.get('domain')in(_SPOT_SIM_DOMAIN,_SPOT_SIM_CLOSED_WORKER_DOMAIN) else _native_constants(trainer))
    if state['constants'] != constants:
        raise ValueError('native training cash/feature constants changed during execution')


def _native_constants(module):
    """Cash semantics must match source literals, not caller-mutable globals."""
    names = {'FEATURE_SCHEMA', 'FEATURE_ORDER', 'LABEL_BASIS', '_COSTS', '_ACCOUNTING', '_GRAPHS'}
    values = {}
    tree = ast.parse(Path(module.__file__).read_bytes())
    for node in tree.body:
        if type(node) is ast.Assign and len(node.targets) == 1 and type(node.targets[0]) is ast.Name:
            name = node.targets[0].id
            if name in names:
                expected = ast.literal_eval(node.value)
                actual = getattr(module, name)
                if type(actual) is not type(expected) or actual != expected:
                    raise ValueError('native training cash/feature literal differs from original source')
                values[name] = expected
    if set(values) != names:
        raise ValueError('native training cash/feature source literals unavailable')
    return values


def _begin_native_training(callback,*,domain=None,cost_policy=None):
    if not callable(callback) or len(_RUNS) >= _MAX_LIVE or len(_HANDLES) >= _MAX_LIVE:
        raise ValueError('native qualification callback or live budget unavailable')
    cache = {}
    if domain not in(None,_SPOT_SIM_DOMAIN,_SPOT_SIM_CLOSED_WORKER_DOMAIN):raise ValueError('closed original training domain required')
    trainer=_TRAINER if domain is None else _SPOT_SIM_TRAINER
    selected_roles=(_ROLES if domain is None else (_SPOT_SIM_CLOSED_WORKER_ROLES if domain==_SPOT_SIM_CLOSED_WORKER_DOMAIN else _SPOT_SIM_ROLES))
    if cost_policy=='native_closed_receipt_pit_v1':
        if domain is not None:raise ValueError('native closed PIT belongs to original FUTREND only')
        selected_roles=(*selected_roles,*_NATIVE_CLOSED_PIT_ROLES)
    roles = {role: _origin(*role, compiled=cache) for role in selected_roles}
    state = dict(pid=os.getpid(), thread=threading.get_ident(), process=_PROCESS,
        roles=roles, callback=callback, basis=None, fitted=None, consumed=False,
        domain=domain,trainer=trainer,cost_policy=cost_policy,
        constants=(_native_constants(importlib.import_module(_TRAINER))if domain is None else
            roles[(trainer,'_policy_constants')][0]()))
    _caller(state, (trainer,'train_original_futrend'if domain is None else'train_original_spot_sim'))
    run = _Run()
    _RUNS[run] = state
    return run


def _read_native_training(run, connections, **options):
    state = _state(run)
    if state.get('domain')in(_SPOT_SIM_DOMAIN,_SPOT_SIM_CLOSED_WORKER_DOMAIN):
        _caller(state,(_SPOT_SIM_TRAINER,'train_original_spot_sim'))
        if 'labels'in state:raise ValueError('one actual original SIM reader required')
        _check_roles(state)
        owners=options.pop('closed_owner_services')
        reader=state['roles'][('trading.original_raw_training','read_original_spot_sim_campaigns')][0]
        labels,corpus=reader(connections,**options)
        selected={label.entry_id for label in labels}
        subjects=tuple(subject for subject in options['subjects']if subject['entry_id']in selected)
        owner_fn=state['roles'][(_SPOT_SIM_TRAINER,'_closed_owner_basis')][0]
        owner_basis=owner_fn(owners,subjects,corpus['scope'])if labels else None
        if labels and ((state['domain']==_SPOT_SIM_CLOSED_WORKER_DOMAIN)!=(owner_basis.get('worker_closed_audit_qualified')is True)):
            raise ValueError('closed SIM training domain differs from actual source ownership')
        basis_fn=state['roles'][(_SPOT_SIM_TRAINER,'_selected_basis')][0]
        state['basis']=basis_fn(labels,corpus,owner_basis)if labels else None
        state.update(labels=labels,owner_services=owners,selected_subjects=subjects)
        from dataclasses import asdict
        state['labels_sha256']=_hash(importlib.import_module(_SPOT_SIM_TRAINER)._plain([asdict(row)for row in labels]))
        _check_roles(state)
        return labels,corpus
    _caller(state, (_TRAINER, 'train_original_futrend'))
    if state.get('cost_policy') is not None and options.get('cost_policy')!=state['cost_policy']:
        raise ValueError('actual native training cost policy changed')
    if state['basis'] is not None or options.get('raw_feature_mode') != 'original_typed_required_v1':
        raise ValueError('native qualification requires exactly one strict original reader')
    _check_roles(state)
    partitions = options.pop('source_partitions', None)
    job_limits = options.pop('job_limits', None)
    token = _ACTIVE_READER.set(run)
    try:
        if partitions is None:
            if job_limits is not None:
                raise ValueError('partition limits cannot change the original single reader')
            reader = importlib.import_module(_TRAINER).read_original_futrend_campaigns
            labels, corpus = reader(connections, **options)
        else:
            if connections is not None:
                raise ValueError('partition qualification requires explicit connections=None')
            from trading.original_futrend_partitioned_training import read_partitioned_original_futrend_campaigns
            state.update(partitioning=True, partition_bases=[])
            labels, corpus, workflow = read_partitioned_original_futrend_campaigns(partitions,
                job_limits=job_limits, **options)
            state['basis'] = _merge_partition_bases(state, corpus, workflow)
            state['partition_workflow'] = workflow
    finally:
        _ACTIVE_READER.reset(token)
        state['partitioning'] = False
    _check_roles(state)
    if state['basis'] is None or state['basis']['corpus_sha256'] != _hash(corpus):
        raise ValueError('original strict reader did not finish its native selected basis')
    state['labels'] = labels
    from dataclasses import asdict
    state['labels_sha256'] = _hash(importlib.import_module(_TRAINER)._plain([asdict(row) for row in labels]))
    return labels, corpus


def _merge_partition_bases(state, corpus, workflow):
    from copy import deepcopy
    bases = state['partition_bases']
    if (workflow['status'] != 'complete' or len(bases) != len(workflow['partitions'])
            or workflow['dataset_sha256'] != corpus['dataset_sha256']):
        raise ValueError('native partition qualification lacks a complete original reader set')
    selected = [basis for basis in bases if basis is not None]
    if not selected:
        raise ValueError('native partition qualification has no strict fitted basis')
    result = deepcopy(selected[0])
    raw = corpus['raw_training']
    if (raw['state'] != 'qualified' or raw['coverage']['unknown_rows'] != 0
            or sum(basis['qualified_rows'] for basis in selected) != raw['coverage']['known_rows']
            or any(basis['scope'] != corpus['scope'] or basis['cost_policy'] != corpus['label_cost_policy']
                or basis['raw_policy_sha256'] != raw['raw_policy_sha256']
                or basis['producer_policy'] != raw['producer_policy'] for basis in selected)):
        raise ValueError('native partition qualification changed its actual global cohort')
    writers = {_hash(writer): writer for basis in selected for writer in basis['native_writer_profiles']}
    result.update(corpus_sha256=_hash(corpus), dataset_sha256=corpus['dataset_sha256'],
        raw_basis_sha256=raw['raw_basis_sha256'], qualified_rows=corpus['qualified_labels'],
        cash_fragment_count=sum(basis['cash_fragment_count'] for basis in selected),
        native_writer_profiles=sorted(writers.values(), key=_hash))
    return result


def _native_partition_workflow(run):
    state = _state(run)
    _caller(state, (_TRAINER, 'train_original_futrend'))
    from copy import deepcopy
    return deepcopy(state.get('partition_workflow'))


def _observe_native_reader_basis(index, campaigns, metadata):
    run = _ACTIVE_READER.get()
    if run is None:
        return
    state = _state(run)
    _caller(state, (_TRAINER, 'read_original_futrend_campaigns.__wrapped__'))
    from trading.original_native_profiles import validate_original_native_target, _LEGACY_TARGETS
    trainer = importlib.import_module(_TRAINER)
    raw = metadata.get('raw_training')
    if state.get('partitioning') and not campaigns:
        if raw is None or raw['state'] != 'unready' or raw['coverage']['known_rows'] != 0:
            raise ValueError('native empty partition has inconsistent original raw qualification')
        state['partition_bases'].append(None)
        return
    if (state['basis'] is not None or metadata.get('schema_version') != 2 or not campaigns
            or raw is None or raw['state'] != 'qualified' or raw['coverage']['known_rows'] != len(campaigns)
            or raw['coverage']['unknown_rows'] != 0 or raw['producer_policy'] is None):
        raise ValueError('native strict qualification has no complete selected raw basis')
    writers, directions = {}, set()
    cash_ids = set()
    physical = (metadata['label_cost_policy'] == 'native_closed_receipt_pit_v1'
                and index.scope.get('scope_version') == 2)
    if physical:
        cash_identities = state['roles'][(_TRAINER, '_physical_cash_identities')][0]
    for campaign in campaigns:
        raw_record = index.rows[campaign['raw_training_row']['raw_record_ref']['record_id']]['record']
        directions.add(raw_record['observation']['caller_scope']['direction'])
        campaign_cash = set()
        for ref in campaign['evidence']:
            retained = index.rows[ref['record_id']]['record']
            if not physical and retained['kind'] in trainer._ACCOUNTING:
                trade = retained['facts']['trade']
                if trade['position_type'] != 'LONG' or trade['entry_id'] != campaign['entry_id']:
                    raise ValueError('native selected cash leaves its actual conditioning')
                campaign_cash.add((retained['scope']['mode'], retained['facts']['trade_id']))
            binding = retained.get('binding_evidence')
            manifests = [retained.get('target_loaded'),
                         binding.get('caller_loaded') if type(binding) is dict else None]
            for manifest in manifests:
                if type(manifest) is not dict:
                    continue
                role = manifest.get('callable_role', {})
                pair = role.get('module'), role.get('qualname')
                if pair in _LEGACY_TARGETS:
                    verified = validate_original_native_target(manifest, *pair).to_native()
                    writers[_hash(verified)] = verified
        if physical:
            campaign_cash = set(cash_identities(campaign, index.scope, index.cutoff))
            if cash_ids.intersection(campaign_cash):
                raise ValueError('native physical trade identity occurs in more than one campaign')
        if len(campaign_cash) != campaign['cashflow_count']:
            raise ValueError('native selected accounting identities do not cover all actual fragments')
        cash_ids.update(campaign_cash)
    if directions != {'LONG'} or not writers:
        raise ValueError('native training lacks its original writer/direction observations')
    reader_roles = [dict(module=role[0], qualname=role[1], loaded_sha256=frozen.sha256,
                         loaded_manifest=frozen.manifest) for role, (_, frozen) in state['roles'].items()]
    basis = dict(corpus_sha256=_hash(trainer._plain(metadata)),
        dataset_sha256=metadata['dataset_sha256'], scope=metadata['scope'],
        raw_policy_sha256=raw['raw_policy_sha256'], raw_basis_sha256=raw['raw_basis_sha256'],
        producer_policy=raw['producer_policy'], cost_policy=metadata['label_cost_policy'],
        label_basis=metadata['label_basis'], feature_schema=metadata['feature_schema'],
        allowed_directions=['LONG'], qualified_rows=len(campaigns), cash_fragment_count=len(cash_ids),
        native_writer_profiles=sorted(writers.values(), key=_hash), reader_roles=reader_roles)
    if state.get('partitioning'):
        state['partition_bases'].append(basis)
    else:
        state['basis'] = basis


def _plan_native_training(run,registry_root,trial_id,**fields):
    """Actual existing registry call in the same closed SIM state machine."""
    from trading.original_raw_training import sample_native_fit_clock
    state=_state(run)
    if state.get('domain')not in(_SPOT_SIM_DOMAIN,_SPOT_SIM_CLOSED_WORKER_DOMAIN):raise ValueError('closed original SIM planned transition required')
    _caller(state,(_SPOT_SIM_TRAINER,'train_original_spot_sim'))
    _check_roles(state)
    if (state['basis']is None or state['fitted']is not None or 'planned_trial'in state
            or fields['dataset']['sha256']!=state['basis']['dataset_sha256']
            or fields['dataset']['scope']!=state['basis']['scope']):
        raise ValueError('actual once-read SIM dataset must precede its original plan')
    original=state['roles'][('tools.simulation_workspace','register_planned_trial')][0]
    planned=original(registry_root,trial_id,**fields)
    if type(planned)is not dict or planned['status']!='PLANNED'or planned['registered_before_evaluation']is not True:
        raise ValueError('actual committed original PLANNED registration required')
    _check_roles(state)
    state.update(planned_trial=planned,planned_trial_sha256=_hash(planned),
        planned_controls=_bytes(fields['controls']),plan_return=sample_native_fit_clock())
    return planned


def _fit_native_training(run, labels, **controls):
    from dataclasses import asdict
    state = _state(run)
    trainer=state.get('trainer',_TRAINER)
    _caller(state,(trainer,'train_original_spot_sim'if state.get('domain')in(_SPOT_SIM_DOMAIN,_SPOT_SIM_CLOSED_WORKER_DOMAIN) else'train_original_futrend'))
    if (state.get('labels') is not labels or state['basis'] is None or state['fitted'] is not None
            or state['labels_sha256'] != _hash(importlib.import_module(trainer)._plain([asdict(row) for row in labels]))):
        raise ValueError('native fitter requires the original once-read selected labels')
    _check_roles(state)
    from trading.original_raw_training import sample_native_fit_clock
    fitter = state['roles'][('trading.expectancy_training', 'expanding_walk_forward_fit')][0]
    model_module = importlib.import_module('trading.profit_experiments')
    if fitter.__globals__['LinearExpectancyModel'] is not model_module.LinearExpectancyModel:
        raise ValueError('native fitter numeric constructor was replaced')
    start = sample_native_fit_clock()
    if state.get('domain')in(_SPOT_SIM_DOMAIN,_SPOT_SIM_CLOSED_WORKER_DOMAIN):
        if ('planned_trial'not in state or _hash(state['planned_trial'])!=state['planned_trial_sha256']
                or state['plan_return']['monotonic_after_ns']>start['monotonic_before_ns']):
            raise ValueError('original committed plan must actually precede SIM fit')
        actual=dict(feature_order=list(controls['feature_order']),min_train=controls['min_train'],
            test_size=controls['test_size'],purge_seconds=controls['purge'].total_seconds(),ridge=controls['ridge'],
            calibration_fraction=controls['calibration_fraction'],min_calibration=controls['min_calibration'],
            grouping_policy=controls['grouping_policy'],skip_unready_folds=controls['skip_unready_folds'],
            raw_feature_mode='original_typed_required_v1',raw_policy_sha256=state['basis']['raw_policy_sha256'],
            final_as_of=controls['final_as_of'].isoformat())
        if _bytes(actual)!=state['planned_controls']:raise ValueError('actual SIM fit controls differ from committed plan')
    fitted = fitter(labels, **controls)
    end = sample_native_fit_clock()
    _check_roles(state)
    if type(fitted.final_model) is not model_module.LinearExpectancyModel:
        raise ValueError('native fitter did not return its original numerical model')
    state.update(fitted=fitted, fit_start=start, fit_end=end)
    return fitted


def _complete_native_training(run, report, fitted):
    from dataclasses import asdict
    from trading.original_raw_training import _interval, sample_native_fit_clock
    state = _state(run)
    if state.get('domain')in(_SPOT_SIM_DOMAIN,_SPOT_SIM_CLOSED_WORKER_DOMAIN):
        _caller(state,(_SPOT_SIM_TRAINER,'train_original_spot_sim'))
        _check_roles(state)
        function=state['roles'][(_SPOT_SIM_TRAINER,'_native_completion_facts')][0]
        facts=function(state,report,fitted)
        _check_roles(state)
    else:
        _caller(state, (_TRAINER, 'train_original_futrend'))
        _check_roles(state)
        if state['consumed'] or fitted is not state['fitted'] or fitted is None:
            raise ValueError('native qualification requires the actual once-completed fitter')
        basis = state['basis']
        if (report['schema_version'] != 2 or report['state'] != 'fitted' or report['fit_requested'] is not True
                or report['experiment_sha256'] != _hash({k: v for k, v in report.items() if k != 'experiment_sha256'})
                or _hash(report['corpus']) != basis['corpus_sha256']
                or report['model'] != importlib.import_module(_TRAINER)._plain(asdict(fitted.final_model))
                or report['controls']['raw_feature_mode'] != 'original_typed_required_v1'
                or report['corpus']['dataset_sha256'] != basis['dataset_sha256']):
            raise ValueError('native fitted report contradicts its original execution')
        if report.get('partition_workflow') != state.get('partition_workflow'):
            raise ValueError('native report partition workflow differs from actual completed reads')
        template_function = state['roles'][('trading.native_model_consumer', 'native_artifact_template_from_report')][0]
        template_bytes = template_function(report)
        if type(template_bytes) is not bytes or len(template_bytes) > _MAX_FACTS:
            raise ValueError('native original artifact template byte budget unavailable')
        from trading.expectancy_contract_codec import decode_bound_expectancy_artifact
        artifact_template = decode_bound_expectancy_artifact(template_bytes).to_native()
        _check_roles(state)
        trainer = importlib.import_module(_TRAINER)
        current_sources=(trainer._sources_for_policy(basis['cost_policy'])
            if basis['cost_policy']=='native_closed_receipt_pit_v1' else trainer._sources())
        if (report['experiment_sha256'] != trainer._hash({k: v for k, v in report.items() if k != 'experiment_sha256'})
                or current_sources != report['sources']):
            raise ValueError('native original report or source closure changed during artifact assembly')
        role_hashes = {role[1]: frozen.sha256 for role, (_, frozen) in state['roles'].items()}
        cashflow_role=('_cashflows_closed_finance_pit' if basis['cost_policy']=='native_closed_receipt_pit_v1' else '_cashflows')
        profiles = dict(
            cashflow_assembly_policy=dict(kind='original_futrend_cashflow_assembly_policy_v1',
                label_basis=basis['label_basis'], functions={key: role_hashes[key] for key in ('_entry', '_campaign', cashflow_role)}),
            cost_policy=dict(kind='original_futrend_native_label_cost_policy_v1', cost_policy=basis['cost_policy'],
                verified_fragment_policy=list(importlib.import_module(_TRAINER)._COSTS[basis['cost_policy']]),
                cashflows_loaded_sha256=role_hashes[cashflow_role],
                evidence_serializer_loaded_sha256=role_hashes['serialize_funding_evidence']),
            direction_conditioning_policy=dict(kind='original_futrend_native_direction_conditioning_v1',
                allowed_directions=basis['allowed_directions'], cashflows_loaded_sha256=role_hashes[cashflow_role],
                raw_selector_loaded_sha256=role_hashes['select_original_raw_training']),
            writer_reader_profile=dict(kind='original_futrend_native_writer_reader_profile_v1',
                native_writer_profiles=basis['native_writer_profiles'], reader_roles=basis['reader_roles'],
                raw_source_bindings=basis['producer_policy']['source_bindings']))
        if basis['cost_policy']=='native_closed_receipt_pit_v1':
            profiles['cost_policy'].pop('evidence_serializer_loaded_sha256')
            profiles['cost_policy']['finance_reader_loaded_sha256']=role_hashes['read_actual_entry_training_pit_db']
            profiles['cost_policy']['entry_seal_reader_loaded_sha256']=role_hashes['read_actual_entry_finance_header_db']
            profiles['cost_policy']['finance_v2_reader_loaded_sha256']=role_hashes['read_actual_entry_training_pit_v2_db']
            profiles['cost_policy']['entry_seal_v2_reader_loaded_sha256']=role_hashes['read_actual_entry_finance_header_v2_db']
            profiles['cost_policy']['entry_event_v2_reader_loaded_sha256']=role_hashes['read_actual_entry_finance_event_page_v2_db']
        observed = sample_native_fit_clock()
        facts = dict(schema_version=1, kind='native_training_qualification_facts_v1',
            report_sha256=report['experiment_sha256'], dataset_sha256=basis['dataset_sha256'],
            numeric_payload_sha256=_hash(report['model']), raw_policy_sha256=basis['raw_policy_sha256'],
            artifact_template=artifact_template,
            partition_workflow=state.get('partition_workflow'),
            raw_basis_sha256=basis['raw_basis_sha256'], scope=basis['scope'], scope_sha256=_hash(basis['scope']),
            cost_policy=basis['cost_policy'], label_basis=basis['label_basis'], allowed_directions=['LONG'],
            qualified_rows=basis['qualified_rows'], cash_fragment_count=basis['cash_fragment_count'],
            profiles=profiles, profileFacts={key + '_sha256': _hash(value) for key, value in profiles.items()},
            fit_call_interval=_interval(state['fit_start'], state['fit_end']),
            report_observation_interval=_interval(observed, sample_native_fit_clock()),
            serving_authorized=False, account_truth_verified=False, source_authority_verified=False,
            runtime_model_changed=False)
    facts['qualification_facts_sha256'] = _hash(facts)
    raw = _bytes(facts)
    if len(raw) > _MAX_FACTS or len(_HANDLES) >= _MAX_LIVE:
        raise ValueError('native qualification bounded facts unavailable')
    state['consumed'] = True
    handle = NativeTrainingQualification(_SEAL)
    _HANDLES[handle] = (os.getpid(), threading.get_ident(), _PROCESS, NativeTrainingFacts(raw))
    state['callback'](handle)


def inspect_native_training_qualification(handle, *, report_sha256, dataset_sha256, numeric_payload_sha256):
    if type(handle) is not NativeTrainingQualification or handle not in _HANDLES:
        raise ValueError('original live native qualification identity required')
    row = _HANDLES[handle]
    pid, thread, process, facts = row
    if (pid, process) != (os.getpid(), _PROCESS):
        raise ValueError('native qualification left its actual process or thread')
    if thread != threading.get_ident():
        # The same issued handle/weak registry row remains Main-owned. A
        # native, roster-bound Scan may inspect it only in its current entry.
        role = ('trading.original_trend_worker_capture', '_inspect_original_trend_scan_model_qualification')
        receive, binding = _origin(*role)
        received = receive(handle, row)
        current, _ = _origin(*role)
        if current is not receive or not binding.matches(current) or received is not facts:
            raise ValueError('original Scan qualification recipient changed')
    native = facts.to_native()
    subjects = dict(report_sha256=report_sha256, dataset_sha256=dataset_sha256,
                    numeric_payload_sha256=numeric_payload_sha256)
    if any(not _digest(value) or native[key] != value for key, value in subjects.items()):
        raise ValueError('native qualification subject digest mismatch')
    return facts
