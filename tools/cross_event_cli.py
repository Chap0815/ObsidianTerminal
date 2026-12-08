"""Bounded offline CROSS event CLI; input declarations are not native authority."""
from __future__ import annotations

import hashlib
import platform
import sys
import time
from pathlib import Path

_SOURCE_FILES = (
    'update_barrier.py', 'tools/__init__.py', 'trading/__init__.py',
    'tools/cross_event_cli.py', 'tools/cross_event_replay.py', 'tools/xsec_momentum.py',
    'tools/backtester.py', 'tools/simulation_workspace.py', 'tools/cross_receipt_adapter.py',
    'core/original_cross_lifecycle_reader.py', 'trading/native_training_qualification.py',
    'trading/loaded_code_identity.py',
    'trading/cross_execution_policy.py', 'trading/strategy_event_contract.py',
    'trading/historical_futures_evidence.py',
    'trading/file_paths.py', 'trading/experiment_registry.py',
    'trading/experiment_registry_contract.py', 'sqlite_safety.py',
)
_MAX_SOURCE_BYTES = 2 * 1024 * 1024
_MAX_SOURCE_TOTAL = 32 * 1024 * 1024
_MAX_SECONDS = 45.0


def _stable_bytes(path, *, maximum_bytes):
    import os
    import stat
    from tools.simulation_workspace import _absolute_without_links, _same_file_object, _stat_identity
    path = _absolute_without_links(path, label='CROSS event input')
    with path.open('rb') as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= maximum_bytes:
            raise ValueError('CROSS event input must be a bounded regular file')
        raw = stream.read(maximum_bytes + 1)
        after = os.fstat(stream.fileno())
    current = _absolute_without_links(path, label='CROSS event input').stat()
    if (len(raw) != before.st_size or len(raw) > maximum_bytes
            or _stat_identity(before) != _stat_identity(after)
            or not _same_file_object(_stat_identity(after), _stat_identity(current))):
        raise ValueError('CROSS event input changed during read')
    return raw


def _source_hashes():
    root = Path(__file__).absolute().parents[1]
    result, total = {}, 0
    for relative in _SOURCE_FILES:
        raw = _stable_bytes(root / relative, maximum_bytes=_MAX_SOURCE_BYTES)
        total += len(raw)
        if total > _MAX_SOURCE_TOTAL:
            raise ValueError('CROSS source aggregate budget exceeded')
        result[relative] = hashlib.sha256(raw).hexdigest()
    return result


def _funding_factory_binding(module, cls, descriptor, *, compiled):
    """Check the classmethod's underlying function against its original source."""
    from types import FunctionType
    from trading.native_training_qualification import _origin
    source_check, _ = _origin('trading.native_training_qualification', '_origin_source_check', compiled=compiled)
    freeze, _ = _origin('trading.loaded_code_identity', 'freeze_function', compiled=compiled)
    if type(descriptor) is not classmethod:
        raise ValueError('CROSS funding factory descriptor changed')
    fn = descriptor.__func__
    if (type(fn) is not FunctionType or fn.__module__ != module.__name__
            or fn.__qualname__ != 'HistoricalFundingTimeline.from_settled_history'
            or fn.__globals__ is not vars(module) or fn.__defaults__ is not None
            or fn.__kwdefaults__ is not None or fn.__closure__ is not None
            or cls.__dict__.get('from_settled_history') is not descriptor):
        raise ValueError('CROSS funding factory binding changed')
    path = Path(module.__file__).resolve(strict=True)
    if path != (Path(__file__).absolute().parents[1] / 'trading/historical_futures_evidence.py').resolve(strict=True):
        raise ValueError('CROSS funding factory source differs')
    raw = _stable_bytes(path, maximum_bytes=_MAX_SOURCE_BYTES)
    _, binding = source_check(module.__name__, fn.__qualname__, module, fn, path, raw, compiled, freeze)
    return fn, binding


def _funding_type_bindings(module, *, compiled):
    """Bind the two plain frozen financial value types to source constructors."""
    from dataclasses import MISSING, fields
    from trading.native_training_qualification import _origin
    expected = {
        'FundingPeriod': (('symbol','settlement_time','rate','observed_time','event_id',
                           'mark_price','collection_cycle_hours'), (None,None)),
        'FundingCharge': (('cost_usdt','periods','rates'), ()),
    }
    if vars(module).get('object', object) is not object:
        raise ValueError('CROSS funding object constructor binding changed')
    result = {}
    for name,(names,defaults) in expected.items():
        cls=getattr(module,name)
        if (type(cls) is not type or cls.__module__ != module.__name__ or cls.__qualname__ != name
                or cls.__bases__ != (object,) or cls.__new__ is not object.__new__
                or cls.__getattribute__ is not object.__getattribute__
                or '__slots__' in cls.__dict__ or '__getattr__' in cls.__dict__
                or not cls.__dataclass_params__.frozen):
            raise ValueError('CROSS funding value type binding changed')
        rows=fields(cls)
        if tuple(row.name for row in rows) != names:
            raise ValueError('CROSS funding value fields changed')
        for index,row in enumerate(rows):
            tail=index-(len(names)-len(defaults))
            default=defaults[tail] if tail>=0 else MISSING
            if (row.default is not default or row.default_factory is not MISSING or not row.init
                    or (tail<0 and row.name in cls.__dict__)
                    or (tail>=0 and cls.__dict__.get(row.name,MISSING) is not default)):
                raise ValueError('CROSS funding value defaults or descriptors changed')
        fn,binding=_origin(module.__name__,name+'.__init__',compiled=compiled)
        expected_defaults=defaults or None
        if (cls.__dict__.get('__init__') is not fn
                or (fn.__defaults__ is not None if expected_defaults is None else
                    type(fn.__defaults__) is not tuple or len(fn.__defaults__) != len(defaults)
                    or any(value is not expected for value,expected in zip(fn.__defaults__,defaults)))
                or fn.__kwdefaults__ is not None or fn.__closure__ is not None):
            raise ValueError('CROSS funding value constructor changed')
        result[name]=(cls,fn,binding)
    return result


def _funding_timeline_type(module):
    cls=module.HistoricalFundingTimeline
    if (type(cls) is not type or cls.__module__ != module.__name__
            or cls.__qualname__ != 'HistoricalFundingTimeline' or cls.__bases__ != (object,)
            or cls.__new__ is not object.__new__ or cls.__getattribute__ is not object.__getattribute__
            or cls.__setattr__ is not object.__setattr__ or cls.__delattr__ is not object.__delattr__
            or '__getattr__' in cls.__dict__ or '__slots__' in cls.__dict__
            or any(not name.startswith('__') and (hasattr(type(value),'__set__')
                   or hasattr(type(value),'__delete__')) for name,value in cls.__dict__.items())):
        raise ValueError('CROSS funding timeline type changed')
    return cls


def _codec_bindings(*, compiled):
    from dataclasses import MISSING, fields
    import re
    from trading import strategy_event_contract as codec
    from trading.native_training_qualification import _origin
    roles=('_shape','_choice','_token','_hash','_integer','_number','_string_bytes',
        '_value_budget','canonical_json','_digest','_raw_budget','_pairs','_invalid_constant',
        '_parse_integer','_decode','_wrapper','_time','_symbol','_duplicate','_common_event',
        'ValidatedTrace.__init__','ValidatedTrace.to_dict','validate_trace','decode_trace')
    bindings={role:_origin('trading.strategy_event_contract',role,compiled=compiled) for role in roles}
    limits=dict(MAX_TRACE_BYTES=16*1024*1024,MAX_EVENTS=10000,MAX_SYMBOLS=32,MAX_SOURCES=64,
        MAX_JSON_DEPTH=16,MAX_JSON_NODES=200000,MAX_STRING_BYTES=4096,MAX_ID_CHARS=128,MAX_INTEGER=2**63-1)
    patterns=dict(_TOKEN=r'[A-Za-z0-9][A-Za-z0-9_.:@/\-]*\Z',_HASH=r'[0-9a-f]{64}\Z',
        _VENUE=r'[a-z][a-z0-9_\-]{0,31}\Z',_SYMBOL=r'[A-Z0-9]{1,24}/USDT(?::USDT)?\Z')
    if (any(type(getattr(codec,name)) is not int or getattr(codec,name)!=value for name,value in limits.items())
            or type(codec._BOTS) is not dict or codec._BOTS != {'TREND':'spot','SPOT':'spot',
                'FUTREND':'swap','FUTURES':'swap','CROSS':'swap'}
            or type(codec._KINDS) is not set or codec._KINDS != {'observation','decision','order','fill',
                'state_receipt','accounting_receipt','process','policy'}
            or any(type(getattr(codec,name)) is not re.Pattern or getattr(codec,name).pattern != pattern
                   or getattr(codec,name).flags != re.UNICODE for name,pattern in patterns.items())):
        raise ValueError('CROSS codec policy constants changed')
    cls=codec.ValidatedTrace
    if (type(cls) is not type or cls.__module__ != codec.__name__ or cls.__qualname__ != 'ValidatedTrace'
            or cls.__bases__ != (object,) or cls.__new__ is not object.__new__
            or cls.__getattribute__ is not object.__getattribute__ or '__getattr__' in cls.__dict__
            or '__slots__' in cls.__dict__ or not cls.__dataclass_params__.frozen
            or tuple(row.name for row in fields(cls)) != ('canonical_bytes','sha256')
            or any(row.default is not MISSING or row.default_factory is not MISSING or not row.init
                   or row.name in cls.__dict__ for row in fields(cls))
            or cls.__dict__.get('__init__') is not bindings['ValidatedTrace.__init__'][0]
            or cls.__dict__.get('to_dict') is not bindings['ValidatedTrace.to_dict'][0]
            or bindings['ValidatedTrace.__init__'][0].__defaults__ is not None
            or vars(codec).get('object',object) is not object):
        raise ValueError('CROSS validated-trace type changed')
    return codec,cls,bindings


def _model_types(engine_module, *, include_topup):
    from dataclasses import fields
    from fractions import Fraction

    if engine_module.Fraction is not Fraction:
        raise ValueError('CROSS quantity arithmetic changed')
    names=['_Attempt','_State','_Host','_CrossPorts','_Engine']
    if include_topup:names += ['_TopupPrepared','_TopupPorts']
    result={}
    for name in names:
        cls=getattr(engine_module,name)
        base=engine_module._CrossPorts if name=='_TopupPorts' else object
        if (type(cls) is not type or cls.__module__ != engine_module.__name__ or cls.__qualname__ != name
                or cls.__bases__ != (base,) or cls.__new__ is not object.__new__
                or cls.__getattribute__ is not object.__getattribute__
                or cls.__setattr__ is not object.__setattr__ or cls.__delattr__ is not object.__delattr__
                or '__getattr__' in cls.__dict__ or '__slots__' in cls.__dict__
                or any(not key.startswith('__') and (hasattr(type(value),'__set__')
                       or hasattr(type(value),'__delete__')) for key,value in cls.__dict__.items())):
            raise ValueError('CROSS modeled class binding changed')
        result[name]=cls
    attempt=result['_Attempt'];rows=fields(attempt)
    if (tuple(row.name for row in rows) != ('before_state','mutation_possible','preflight_veto','authority')
            or any(row.default is not value for row,value in zip(rows,(None,False,False,None)))
            or any(attempt.__dict__.get(row.name,object()) is not value
                   for row,value in zip(rows,(None,False,False,None)))
            or attempt.__dict__['__init__'].__defaults__ != (None,False,False,None)):
        raise ValueError('CROSS modeled attempt schema changed')
    if (result['_Host'].__dict__.get('BOT_NAME') != 'CROSS'
            or type(result['_Host'].__dict__.get('BOT_NAME')) is not str
            or type(engine_module.MAX_SECONDS) is not float or engine_module.MAX_SECONDS != 30.0
            or type(engine_module.MAX_REPORT_BYTES) is not int or engine_module.MAX_REPORT_BYTES != 12*1024*1024):
        raise ValueError('CROSS modeled policy constants changed')
    stopped=engine_module._ReplayStopped
    if (type(stopped) is not type or stopped.__module__ != engine_module.__name__
            or stopped.__qualname__ != '_ReplayStopped' or stopped.__bases__ != (BaseException,)):
        raise ValueError('CROSS modeled interruption type changed')
    result['_ReplayStopped']=stopped
    return result


def _match_frozen_apply_target(target, policy, events, *, universe=None):
    if len(events) != 1:
        raise ValueError('CROSS frozen apply target requires exactly one declared apply in its slot')
    event, = events
    facts = event['payload']['facts']
    symbols = facts.get('sym_map')
    if (any(facts.get(side) != target[side] for side in ('longs', 'shorts'))
            or type(facts.get('exposure_mult')) not in (int, float)
            or facts['exposure_mult'] != target['exposure_mult']
            or any(type(policy.get(key)) is not int or policy[key] != target[key]
                   for key in ('k_per_side', 'lookback_hours'))
            or type(symbols) is not dict
            or any(symbols.get(base) != full for base, full in target['symbol_map'].items())):
        raise ValueError('CROSS declared apply differs from frozen original target')
    if universe is not None:
        from trading.strategy_event_contract import canonical_json
        if (symbols != universe['symbol_map']
                or canonical_json(facts.get('prices')) != canonical_json(universe['prices'])):
            raise ValueError('CROSS declared apply differs from original universe operands')
    return event['event_id']


def build_event_report(path, *, registry_root=None, trial_id=None,
        local_slot_evidence_path=None, local_slot_evidence_sha256=None):
    from tools import cross_event_replay as engine_module
    from trading.native_training_qualification import _origin
    from tools.simulation_workspace import register_planned_trial, validate_trial_registry_options
    from trading.strategy_event_contract import MAX_TRACE_BYTES, canonical_json, decode_trace
    started = time.monotonic()
    def checkpoint():
        if not 0 <= time.monotonic() - started <= _MAX_SECONDS:
            raise ValueError('CROSS event evaluation exceeded time budget')
    if (local_slot_evidence_path is None) != (local_slot_evidence_sha256 is None):
        raise ValueError('CROSS slot evidence path and SHA-256 must be supplied together')
    validate_trial_registry_options(registry_root, trial_id)
    if registry_root is None:
        raise ValueError("event evaluation requires explicit registry_root and trial_id")
    trial = None if trial_id is None else trial_id + ':explicit'
    if trial is not None:
        validate_trial_registry_options(registry_root, trial)
    sources = _source_hashes()
    pre_compiled={}
    engine, engine_binding = _origin('tools.cross_event_replay', 'simulate_cross_events', compiled=pre_compiled)
    policy, policy_binding = _origin('trading.cross_execution_policy', 'run_cross_apply', compiled=pre_compiled)
    neutrality, neutrality_binding = _origin('trading.cross_execution_policy', 'run_cross_neutrality', compiled=pre_compiled)
    topup_names=('run_cross_topup','cross_topup_counts')
    topup_bindings={name:_origin('trading.cross_execution_policy',name,compiled=pre_compiled) for name in topup_names}
    projected,projected_binding=_origin('tools.cross_event_replay','_model_projected_book_allowed',compiled=pre_compiled)
    if engine_module._model_projected_book_allowed is not projected:
        raise ValueError('CROSS modeled projection alias changed')
    if (any(getattr(engine_module,name) is not fn for name,(fn,_binding) in topup_bindings.items())
            or engine_module._Host._topup_counts is not topup_bindings['cross_topup_counts'][0]):
        raise ValueError('CROSS topup policy alias changed')
    from trading import historical_futures_evidence as funding_module
    funding_types = _funding_type_bindings(funding_module,compiled=pre_compiled)
    funding_class = _funding_timeline_type(funding_module)
    funding_factory = funding_class.__dict__['from_settled_history']
    funding_factory_fn, funding_factory_binding = _funding_factory_binding(funding_module, funding_class, funding_factory,compiled=pre_compiled)
    funding_roles = ('HistoricalFundingTimeline.__init__', 'HistoricalFundingTimeline.periods',
                     'HistoricalFundingTimeline.charge', 'HistoricalFundingTimeline.has_complete_coverage',
                     '_settled_coverage_is_complete', '_finite', '_canonical_symbol',
                     '_as_utc_datetime', '_require_aware', '_utc', 'validate_funding_collection_cycle')
    funding_bindings = {name: _origin('trading.historical_futures_evidence', name,compiled=pre_compiled) for name in funding_roles}
    if (engine_module.simulate_cross_events is not engine or engine_module.run_cross_apply is not policy
            or engine_module.run_cross_neutrality is not neutrality
            or engine_module.HistoricalFundingTimeline is not funding_class):
        raise ValueError('CROSS replay engine or shared policy alias changed')
    codec,validated_type,codec_roles=_codec_bindings(compiled=pre_compiled)
    if (codec.decode_trace is not decode_trace or codec.canonical_json is not canonical_json
            or engine_module.canonical_json is not canonical_json
            or engine_module.validate_trace is not codec.validate_trace):
        raise ValueError('CROSS codec aliases changed')
    if MAX_TRACE_BYTES != codec.MAX_TRACE_BYTES:
        raise ValueError('CROSS codec byte budget changed')
    raw = _stable_bytes(path, maximum_bytes=MAX_TRACE_BYTES)
    validated = decode_trace(raw, expected_bot='CROSS')
    if type(validated) is not validated_type:raise ValueError('CROSS validated-trace type differs')
    trace = validated.to_dict()
    slot_evidence_raw = None
    slot_evidence = None
    matching_apply_event_id = None
    if local_slot_evidence_path is not None:
        from tools.cross_receipt_adapter import MAX_SLOT_EVIDENCE_BYTES
        slot_decoder, slot_binding = _origin('tools.cross_receipt_adapter', 'decode_cross_slot_evidence')
        slot_evidence_raw = _stable_bytes(local_slot_evidence_path, maximum_bytes=MAX_SLOT_EVIDENCE_BYTES)
        slot_evidence = slot_decoder(slot_evidence_raw, expected_sha256=local_slot_evidence_sha256,
            trace_sha256=validated.sha256, trace_scope=trace['scope'])
        slot = slot_evidence['join']['slot']
        applies = [event for event in trace['events']
                   if event['kind'] == 'decision' and event['payload']['decision_type'] == 'cross_apply'
                   and type(event['payload']['facts'].get('slot')) is int
                   and event['payload']['facts']['slot'] == slot]
        if not applies:
            raise ValueError('CROSS slot evidence has no matching declared apply slot')
        if 'apply_target' in slot_evidence:
            matching_apply_event_id = _match_frozen_apply_target(
                slot_evidence['apply_target'], trace['policy']['data'], applies,
                universe=slot_evidence.get('apply_universe'))

    def check_slot_evidence():
        if slot_evidence_raw is None:
            return
        current, post = _origin('tools.cross_receipt_adapter', 'decode_cross_slot_evidence')
        if (current is not slot_decoder or not slot_binding.matches(current) or post.sha256 != slot_binding.sha256
                or canonical_json(slot_evidence) != slot_evidence_raw
                or _stable_bytes(local_slot_evidence_path, maximum_bytes=MAX_SLOT_EVIDENCE_BYTES) != slot_evidence_raw):
            raise ValueError('CROSS slot evidence changed during evaluation')
    has_topup=any(event['kind']=='decision' and event['payload']['decision_type']=='cross_topup'
                  for event in trace['events'])
    has_funding=trace['execution_model']['data'].get('kind')=='cross_explicit_receipts_funding_v2'
    replay_finance_bindings={}
    if has_funding:
        from datetime import datetime, timezone
        if engine_module.datetime is not datetime or engine_module.timezone is not timezone:
            raise ValueError('CROSS funding time primitives changed')
        replay_finance_bindings['_declared_funding'] = _origin(
            'tools.cross_event_replay', '_declared_funding', compiled=pre_compiled)
    # Basic traces use these same loaded model roles even without funding or topup events.
    roles = ('_num','_quantity','_exact','_base','_Attempt.__init__','_State.__init__','_State.has','_State.get','_State.get_all',
            '_Host.__init__','_Host._leverage','_Host._equity','_Host._f','_Host._log_error',
            '_Host._close_leg','_Host._enforce_neutrality','_Host._neutrality_guard',
            '_Engine.__init__','_Engine.apply','_Engine.accept_next','_Engine.order','_Engine.fill',
            '_Engine.receipt','_Engine._maybe_release','_Engine._wait_port','_Engine._checkpoint',
            '_Engine.request_open','_Engine.request_close','_Engine.claim_check','_Engine.balance',
            '_Engine.pending_projection',
            '_Engine._active_generation_basis',
            '_CrossPorts._active_legs','_CrossPorts._neutrality_book_legs','_CrossPorts._entry_recovery_allows_live_open',
            '_CrossPorts._quality_openable_candidates','_CrossPorts._cross_rebalance_state_proof',
            '_CrossPorts._cross_known_marked_book','_CrossPorts._prepare_cross_live_entries',
            '_CrossPorts._cross_projected_book_allows_entries','_CrossPorts._open_leg_with_quality')
    if has_topup:
        roles += ('_Engine.topup','_TopupPrepared.__init__',
            '_TopupPorts._load_rebalance_state','_TopupPorts._cross_pending_operation',
            '_TopupPorts._cross_refresh_owner_snapshot','_TopupPorts._entry_recovery_allows_live_open',
            '_TopupPorts._rebalance_interval_sec','_TopupPorts._completed_cross_flat_slot',
            '_TopupPorts._cross_topup_generations_match','_TopupPorts._cross_opening_has_booked_identity',
            '_TopupPorts._cross_market_structure','_TopupPorts._safe_exchange_text',
            '_TopupPorts._prepare_cross_live_entries','_TopupPorts._cross_projected_book_allows_entries',
            '_TopupPorts._begin_cross_risk_apply','_TopupPorts._cross_prepare_open_phase',
            '_TopupPorts._cross_count_topup_attempt','_TopupPorts._open_leg_with_quality',
            '_TopupPorts._cross_ready_commit','_TopupPorts._finish_cross_risk_apply',
            '_Host._xsec_params','_Host._fetch_universe_prices')
    model_bindings = {role: _origin('tools.cross_event_replay', role, compiled=pre_compiled) for role in roles}
    model_types = _model_types(engine_module, include_topup=has_topup)
    if (has_topup and (type(engine_module._TopupPorts) is not type
                or engine_module._TopupPorts.__bases__ != (engine_module._CrossPorts,)
                or any(getattr(engine_module._TopupPorts,name) is not getattr(engine_module._CrossPorts,name)
                       for name in ('_active_legs','_neutrality_book_legs','_cross_rebalance_state_proof',
                                    '_cross_known_marked_book','_quality_openable_candidates')))):
        raise ValueError('CROSS modeled topup port inheritance changed')
    initial = validated.canonical_bytes
    dataset = dict(input_file_sha256=hashlib.sha256(raw).hexdigest(), canonical_trace_sha256=validated.sha256)
    if slot_evidence is not None:
        dataset['local_slot_evidence_sha256'] = local_slot_evidence_sha256
    controls = {key: trace[key] for key in ('scope','symbols','policy','execution_model',
                                             'initial_state','inputs','source_sha256','input_kind')}
    environment = dict(python_version=platform.python_version(), python_implementation=platform.python_implementation(),
                       python_cache_tag=sys.implementation.cache_tag)
    baseline = dict(policy='explicit_declared_receipts_no_variant', no_benchmark_performance_claim=True)
    split = dict(method='explicit_ordered_trace_exploratory_only',
                 historical_trace_provenance_verified=False, independent_holdout_verified=False)
    checkpoint()
    registration = None
    if registry_root is not None:
        registration = register_planned_trial(registry_root, trial, experiment_name='cross_explicit_event_replay',
            sources=sources, dataset=dataset, controls={**controls,'environment':environment},
            baseline=baseline, split_policy=split)
    if _stable_bytes(path, maximum_bytes=MAX_TRACE_BYTES) != raw or _source_hashes() != sources:
        raise ValueError('CROSS event inputs changed before evaluation')
    check_slot_evidence()
    checkpoint()
    result = engine(trace)
    recovery_replay = None
    if slot_evidence is not None and 'recovery_execution' in slot_evidence:
        role = '_replay_local_recovery'
        replay_recovery, recovery_binding = _origin('tools.cross_event_replay', role, compiled=pre_compiled)
        recovery_replay = replay_recovery(slot_evidence)
        current_recovery, post_recovery = _origin('tools.cross_event_replay', role)
        if (current_recovery is not replay_recovery or not recovery_binding.matches(current_recovery)
                or post_recovery.sha256 != recovery_binding.sha256):
            raise ValueError('CROSS local recovery replay changed during evaluation')
    checkpoint()
    post_compiled={}
    current_engine, current_engine_binding = _origin('tools.cross_event_replay', 'simulate_cross_events',compiled=post_compiled)
    current_policy, current_policy_binding = _origin('trading.cross_execution_policy', 'run_cross_apply',compiled=post_compiled)
    current_neutrality, current_neutrality_binding = _origin('trading.cross_execution_policy', 'run_cross_neutrality',compiled=post_compiled)
    current_codec,current_validated_type,current_codec_roles=_codec_bindings(compiled=post_compiled)
    if (current_codec is not codec or current_validated_type is not validated_type
            or codec.decode_trace is not decode_trace or codec.canonical_json is not canonical_json
            or engine_module.canonical_json is not canonical_json or engine_module.validate_trace is not codec.validate_trace):
        raise ValueError('CROSS codec aliases changed during evaluation')
    for role,(original,binding) in codec_roles.items():
        current,current_binding=current_codec_roles[role]
        if current is not original or not binding.matches(current) or current_binding.sha256 != binding.sha256:
            raise ValueError('CROSS codec changed during evaluation')
    for name,(original,binding) in topup_bindings.items():
        current,current_binding=_origin('trading.cross_execution_policy',name,compiled=post_compiled)
        if (current is not original or getattr(engine_module,name) is not current
                or not binding.matches(current) or current_binding.sha256 != binding.sha256):
            raise ValueError('CROSS topup policy changed during evaluation')
    for role,(original,binding) in replay_finance_bindings.items():
        current,current_binding=_origin('tools.cross_event_replay',role,compiled=post_compiled)
        if current is not original or not binding.matches(current) or current_binding.sha256 != binding.sha256:
            raise ValueError('CROSS funding replay helper changed during evaluation')
    if has_funding:
        from datetime import datetime, timezone
        if engine_module.datetime is not datetime or engine_module.timezone is not timezone:
            raise ValueError('CROSS funding time primitives changed during evaluation')
    for role,(original,binding) in model_bindings.items():
        current,current_binding=_origin('tools.cross_event_replay',role,compiled=post_compiled)
        if current is not original or not binding.matches(current) or current_binding.sha256 != binding.sha256:
            raise ValueError('CROSS modeled replay role changed during evaluation')
    current_model_types = _model_types(engine_module, include_topup=has_topup)
    if any(current_model_types[name] is not cls for name,cls in model_types.items()):
        raise ValueError('CROSS modeled classes changed during evaluation')
    if has_topup and (engine_module._TopupPorts.__bases__ != (engine_module._CrossPorts,)
            or any(getattr(engine_module._TopupPorts,name) is not getattr(engine_module._CrossPorts,name)
                   for name in ('_active_legs','_neutrality_book_legs','_cross_rebalance_state_proof',
                                '_cross_known_marked_book','_quality_openable_candidates'))):
        raise ValueError('CROSS modeled topup port inheritance changed during evaluation')
    current_projected,current_projected_binding=_origin('tools.cross_event_replay','_model_projected_book_allowed',compiled=post_compiled)
    if (current_projected is not projected or engine_module._model_projected_book_allowed is not projected
            or not projected_binding.matches(current_projected)
            or current_projected_binding.sha256 != projected_binding.sha256):
        raise ValueError('CROSS modeled projection changed during evaluation')
    if engine_module._Host._topup_counts is not topup_bindings['cross_topup_counts'][0]:
        raise ValueError('CROSS topup count alias changed during evaluation')
    current_types = _funding_type_bindings(funding_module,compiled=post_compiled)
    if _funding_timeline_type(funding_module) is not funding_class:
        raise ValueError('CROSS funding timeline type changed during evaluation')
    for name,(cls,fn,binding) in funding_types.items():
        current_cls,current_fn,current_binding=current_types[name]
        if (current_cls is not cls or current_fn is not fn or not binding.matches(current_fn)
                or current_binding.sha256 != binding.sha256):
            raise ValueError('CROSS funding value type changed during evaluation')
    current_factory, post_factory_binding = _funding_factory_binding(funding_module, funding_class, funding_factory,compiled=post_compiled)
    if (current_factory is not funding_factory_fn or not funding_factory_binding.matches(current_factory)
            or post_factory_binding.sha256 != funding_factory_binding.sha256):
        raise ValueError('CROSS funding factory changed during evaluation')
    for name, (original, binding) in funding_bindings.items():
        current, current_binding = _origin('trading.historical_futures_evidence', name,compiled=post_compiled)
        if current is not original or not binding.matches(current) or current_binding.sha256 != binding.sha256:
            raise ValueError('CROSS funding implementation changed during evaluation')
    if (current_engine is not engine or engine_module.simulate_cross_events is not engine
            or funding_module.HistoricalFundingTimeline is not funding_class
            or engine_module.HistoricalFundingTimeline is not funding_class
            or funding_class.__dict__['from_settled_history'] is not funding_factory
            or engine_module.run_cross_apply is not policy or engine_module.run_cross_neutrality is not neutrality
            or current_neutrality is not neutrality or not neutrality_binding.matches(current_neutrality)
            or current_neutrality_binding.sha256 != neutrality_binding.sha256
            or not engine_binding.matches(current_engine) or current_engine_binding.sha256 != engine_binding.sha256
            or current_policy is not policy or not policy_binding.matches(current_policy)
            or current_policy_binding.sha256 != policy_binding.sha256
            or canonical_json(trace) != initial or _stable_bytes(path, maximum_bytes=MAX_TRACE_BYTES) != raw
            or _source_hashes() != sources):
        raise ValueError('CROSS event inputs changed during evaluation')
    identity = dict(dataset=dataset, sources=sources, controls=controls, environment=environment,
                    baseline=baseline, split_policy=split)
    report = dict(schema_version=1, kind='cross_explicit_event_cli', verdict='NO_GO',
        promotion_eligible=False, observed_trace_provenance_verified=False,
        full_runtime_execution_verified=False, historical_account_truth=False,
        independent_oos_verified=False, comparison_policy=baseline['policy'], dataset=dataset,
        source_sha256=sources, environment=environment,
        experiment_identity_sha256=hashlib.sha256(canonical_json(identity)).hexdigest(), result=result)
    if registration is not None:
        report['trial_registration'] = [registration]
    if slot_evidence is not None:
        check_slot_evidence()
        report['local_slot_evidence'] = dict(data=slot_evidence, sha256=local_slot_evidence_sha256,
            classification='pinned_comparison_data', original_token_verified=False,
            first_historical_commit_ack=False, account_truth_verified=False)
        if matching_apply_event_id is not None:
            report['local_slot_evidence']['matching_apply_event_id'] = matching_apply_event_id
    if recovery_replay is not None:
        report['local_recovery_replay'] = recovery_replay
    canonical_json(report)
    checkpoint()
    return report


def event_main(arguments):
    import argparse
    import json
    from tools.simulation_workspace import (_absolute_without_links, _atomic_write,
        validate_trial_registry_options)
    from trading.strategy_event_contract import canonical_json
    class _BoundedParser(argparse.ArgumentParser):
        def error(self, message):
            raise ValueError('invalid arguments')
    parser = _BoundedParser(description='Offline CROSS declared event replay; research only')
    parser.add_argument('--event-input', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--local-slot-evidence', type=Path)
    parser.add_argument('--local-slot-sha256')
    parser.add_argument("--registry-root", type=Path, required=True,
        help="explicit existing offline project with an experiment registry")
    parser.add_argument("--trial-id", required=True,
        help="unique immutable planned evaluation id")
    try:
        args = parser.parse_args(arguments)
        validate_trial_registry_options(args.registry_root, args.trial_id)
        output = _absolute_without_links(args.output, label='CROSS event output')
        if output.exists(): raise ValueError('CROSS event output must be fresh')
        report = build_event_report(args.event_input, registry_root=args.registry_root, trial_id=args.trial_id,
            local_slot_evidence_path=args.local_slot_evidence,
            local_slot_evidence_sha256=args.local_slot_sha256)
        raw = canonical_json(report)
        _atomic_write(output, raw, existing='veto')
        print(json.dumps(dict(sha256=hashlib.sha256(raw).hexdigest(),
                              promotion_eligible=False), sort_keys=True))
        return 0
    except SystemExit as error:
        return int(error.code)
    except Exception:
        print('Invalid CROSS event replay')
        return 2
