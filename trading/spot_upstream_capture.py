"""Bounded public producer DATA for the existing original SPOT backend.

No authority registry, finance handle or foreign ContextVar is created here.
Only original source sites may attach these facts to the existing sealed
OriginalSpotObservation. A dictionary returned by this module is DATA.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
import inspect
import math
import os
import sys
import threading
import time
from types import MethodType
from uuid import uuid4

from trading.original_persistence_receipts import canonical, digest

_SCAN = ContextVar('original_spot_public_scan_data', default=None)
_MAIN_SCAN = ContextVar('original_spot_main_scan_data', default=None)
_MAX_GRAPH_BYTES = 1024 * 1024
_MAX_NODE_BYTES = 1024 * 1024
_MAX_NODES = 128


def _native(module, name):
    from trading.native_training_qualification import _origin
    return _origin(module, name)


def _site(frame, module, name, host=None):
    function, binding = _native(module, name)
    if (frame is None or frame.f_code is not function.__code__
            or frame.f_globals is not function.__globals__
            or host is not None and frame.f_locals.get('self') is not host):
        raise ValueError('actual original public producer site required')
    return function, binding


def _sample():
    from trading.original_spot_runtime_capture import _sample as original
    return dict(monotonic_ns=time.monotonic_ns(), clock=original())


def _interval(before):
    return dict(before=before, after=_sample())


def _data(value):
    def plain(item, depth=0):
        if depth > 16:
            raise ValueError('bounded original producer nesting required')
        if type(item) in (type(None), bool, int, str):
            return item
        if type(item) is float:
            return item if math.isfinite(item) else {'nonfinite':True}
        if type(item) in (list, tuple):
            if len(item) > 4096:
                raise ValueError('bounded original producer array required')
            return [plain(value, depth + 1) for value in item]
        if type(item) is dict:
            if len(item) > 64 or any(type(key) is not str for key in item):
                raise ValueError('bounded original producer object required')
            return {key:plain(value, depth + 1) for key, value in item.items()}
        from numbers import Real
        if isinstance(item, Real):
            number = float(item)
            return number if math.isfinite(number) else {'nonfinite':True}
        raise ValueError('only original bounded producer primitives allowed')
    result = plain(value)
    if len(canonical(result)) > _MAX_NODE_BYTES:
        raise ValueError('bounded original public node required')
    return result


def _loaded(function, binding):
    return dict(module=function.__module__, qualname=function.__qualname__,
        manifest_sha256=binding.sha256)


def _trace_base(exchange):
    """Metadata-only lookup; never create, fetch or resolve a router clone."""
    import ccxt
    from bot_utils.thread_exchange import ThreadLocalExchange
    if type(exchange) is ThreadLocalExchange:
        for name in ('_get_clone', '__getattr__'):
            function, binding = _native('bot_utils.thread_exchange', 'ThreadLocalExchange.' + name)
            if vars(ThreadLocalExchange).get(name) is not function:
                raise ValueError('original native router descriptor changed')
        base = inspect.getattr_static(exchange, '_base', None)
    else:
        base = exchange
    venue = inspect.getattr_static(base, 'id', None)
    if venue not in ('binance', 'mexc') or type(base) is not getattr(ccxt, venue, None):
        raise ValueError('closed pinned native public class required')
    return base, venue




@contextmanager
def scan_public_monitor(root):
    """One own tool for the complete scan/pass, including concurrent tasks.

    Only thread-specific DATA call records enter root['calls']. No tool ID,
    opaque finance handle or copied ContextVar is sent to another thread.
    """
    if root is None:
        yield
        return
    import ccxt
    owner = threading.get_ident()
    venue = root['scope']['venue']
    if venue not in ('binance', 'mexc') or ccxt.__version__ != '4.5.64':
        root['losses'].add('public_venue_profile_unavailable')
        yield
        return
    expected = getattr(ccxt, venue)
    specs = {}
    bindings = []
    for name in ('fetch_tickers', 'fetch_ticker', 'fetch_ohlcv'):
        actual = getattr(expected, name)
        function, binding = _native(actual.__module__, actual.__qualname__)
        if actual is not function:
            root['losses'].add('public_method_alias_changed')
            yield
            return
        specs[function.__code__] = (name, function.__globals__)
        bindings.append((name, function, binding))
    raw_fetch, raw_fetch_binding = _native('ccxt.base.exchange', 'Exchange.fetch')
    raw_parse_actual = getattr(expected, 'parse_ohlcv')
    raw_parse, raw_parse_binding = _native(raw_parse_actual.__module__, raw_parse_actual.__qualname__)
    if raw_parse_actual is not raw_parse:
        root['losses'].add('native_public_parser_source_changed')
        yield
        return
    specs[raw_fetch.__code__] = ('native_fetch', raw_fetch.__globals__)
    specs[raw_parse.__code__] = ('native_ohlcv_parse', raw_parse.__globals__)
    # Existing single tool observes the actual decoder branch; no SDK option
    # or transport result is changed, and no second monitor is acquired.
    for tag,module,name in (('native_json_decode','ccxt.base.exchange','Exchange.on_json_response'),
            ('native_json_loads','json','loads')):
        try:
            decoder_function,_decoder_binding=_native(module,name)
            specs[decoder_function.__code__]=(tag,decoder_function.__globals__)
            if tag=='native_json_loads':
                dispatch_function,dispatch_binding=_native(__name__,'_json_decoder_dispatch_sources')
                dispatch=dispatch_function()
                if not dispatch_binding.matches(dispatch_function):raise ValueError('original decoder source factory changed')
                for key,function_row in dispatch['functions'].items():
                    role={'ctor':'native_json_ctor','decode_value':'native_json_decode_value','raw_decode':'native_json_raw_decode'}[key]
                    specs[function_row[1]]=(role,function_row[2])

        except Exception:
            pass  # The original call still runs; its representation stays unknown.

    validator, validator_binding = _native('trading.ohlcv_validation', 'validate_recent_ohlcv')
    safe, safe_binding = _native('trading.screener', '_safe_get_indicators')
    specs[validator.__code__] = ('closed_index', validator.__globals__)
    mechanical_factory,mechanical_factory_binding=_native(__name__,'_spot_mechanical_explicit_body')
    mechanical_factory_row=(mechanical_factory,mechanical_factory.__code__,mechanical_factory.__globals__,mechanical_factory_binding)
    mechanical_observer,mechanical_observer_binding=_native(__name__,'_observe_spot_mechanical_call')
    mechanical_observer_row=(mechanical_observer,mechanical_observer.__code__,mechanical_observer.__globals__,mechanical_observer_binding)
    mechanical_body,mechanical_descriptor=mechanical_factory()
    specs[mechanical_body.__code__]=('spot_mechanical',mechanical_body.__globals__)
    for tag, module, name in (('spot_quality','trading.entry_quality','score_spot_entry'),
            ('spot_confidence','trading.mechanical_entry_signal','assess_spot_entry_signal')):
        try:
            policy, policy_binding = _native(module, name)
            specs[policy.__code__] = (tag, policy.__globals__)
        except Exception:
            root.setdefault('unsupported_computations', set()).add(tag)
    monitor = sys.monitoring
    tool = None
    active = [False]
    label = 'original-spot-public-scan-' + uuid4().hex
    events = (monitor.events.PY_START, monitor.events.PY_RETURN)
    def selected(code):
        if not active[0] or code not in specs:
            return None, None
        call = root['calls'].get(threading.get_ident()) or root.get('computation_calls', {}).get(threading.get_ident()) or root.get('mechanical_calls',{}).get(threading.get_ident())
        if (call is None or not call['active'] or specs[code][0] != call['method']
                and specs[code][0] != 'native_fetch'
                and not (specs[code][0]in('closed_index','native_ohlcv_parse')and call['method']=='fetch_ohlcv')
                and not (specs[code][0]in('native_json_decode','native_json_loads','native_json_ctor','native_json_decode_value','native_json_raw_decode')
                    and call['method']in('fetch_ohlcv','fetch_tickers','fetch_ticker'))):
            return None, None
        frame = sys._getframe(2)
        for _ in range(24):
            if frame is None:
                return None, None
            if frame.f_code is code and frame.f_globals is specs[code][1]:
                return call, frame
            frame = frame.f_back
        return None, None
    def started(code, offset):
        call, frame = selected(code)
        try:
            if call is None:
                return
            if specs[code][0] in ('native_json_decode','native_json_loads','native_json_ctor','native_json_decode_value','native_json_raw_decode'):
                try:
                    if call.get('decoder_heads') is None:return
                    function,code_before,namespace=call['decoder_heads']['functions']['event']
                    if function.__code__ is not code_before or function.__globals__ is not namespace:
                        call['decoder_invalid']=True;return
                    function(call,frame,specs[code][0],'start')
                except BaseException:call['decoder_invalid']=True
                return
            if specs[code][0]=='spot_mechanical':
                for name,row,key in (('_spot_mechanical_explicit_body',mechanical_factory_row,'factory_row'),
                        ('_observe_spot_mechanical_call',mechanical_observer_row,'observer_row')):
                    function,code_before,namespace,binding=row
                    if (call[key][0] is not function or function.__code__ is not code_before
                            or function.__globals__ is not namespace or namespace.get(name) is not function
                            or not binding.matches(function)):
                        raise ValueError('original mechanical role alias/code/defaults changed before callback')
                mechanical_observer_row[0](call,frame,'start')
                for name,row in (('_spot_mechanical_explicit_body',mechanical_factory_row),
                        ('_observe_spot_mechanical_call',mechanical_observer_row)):
                    function,code_before,namespace,binding=row
                    if (function.__code__ is not code_before or function.__globals__ is not namespace
                            or namespace.get(name) is not function or not binding.matches(function)):
                        raise ValueError('original mechanical role changed during callback')
                return
            if specs[code][0] in ('spot_quality', 'spot_confidence'):
                call['starts'] += 1
                if call['starts'] != 1:
                    call['invalid'] = True
                    return
                if specs[code][0] == 'spot_confidence':
                    call['row_id'] = id(frame.f_locals.get('row'))
                else:
                    names = ('confidence','rsi_15m','rsi_1h','rsi_4h','change_pct',
                        'btc_change_pct','regime','vol_surge','body_ratio','macd_hist',
                        'historical_winrate','spread_pct')
                    values = {}
                    for name in names:
                        value = frame.f_locals.get(name)
                        if type(value) not in (type(None),bool,int,float,str):
                            from numbers import Real
                            value = float(value) if isinstance(value,Real) else {'unsupported_type':True}
                        values[name] = value
                    call['actual_inputs'] = values
                    call['actual_sources']=_original_spot_quality_sources(root,frame.f_back)
                return
            if specs[code][0] == 'native_fetch':
                if id(frame.f_locals.get('self')) != call['receiver_id']:
                    return
                from urllib.parse import urlsplit, parse_qsl
                url = frame.f_locals.get('url')
                if type(url) is not str:
                    call['invalid'] = True
                    return
                parsed = urlsplit(url)
                wanted = ('/api/v3/ticker/24hr' if call['method'] in ('fetch_tickers','fetch_ticker') else '/api/v3/klines')
                if parsed.path != wanted:
                    return
                public = dict(parse_qsl(parsed.query, keep_blank_values=True))
                if (parsed.scheme != 'https' or set(public) - {'symbol','interval','limit','startTime','endTime','timeZone'}
                        or any(len(key) > 32 or len(value) > 256 for key, value in public.items())):
                    call['invalid'] = True
                    return
                call['raw_frames'][id(frame)] = dict(path=parsed.path, public_params=public)
                return
            if specs[code][0] == 'native_ohlcv_parse':
                if id(frame.f_locals.get('self')) != call['receiver_id']:
                    call['invalid'] = True
                    return
                call['parse_frames'][id(frame)] = frame.f_locals.get('ohlcv')
                return
            if specs[code][0] == 'closed_index':
                caller = frame.f_back
                if (caller is None or caller.f_code is not safe.__code__
                        or caller.f_globals is not safe.__globals__
                        or frame.f_locals.get('bars') is not call['result']
                        or frame.f_locals.get('timeframe') != call['arguments'].get('timeframe')):
                    call['invalid'] = True
                else:
                    call['selection_starts'] += 1
                return
            receiver = frame.f_locals.get('self')
            if type(receiver) is not expected or frame.f_locals.get('params') != {}:
                call['invalid'] = True
                return
            call['starts'] += 1
            if call['starts'] != 1:
                call['invalid'] = True
                return
            call['receiver_id'] = id(receiver)
            if call['method']in('fetch_ohlcv','fetch_tickers','fetch_ticker')and call.get('decoder_heads') is not None:
                try:call['decoder_pre']=call['decoder_heads']['functions']['snapshot'][0](receiver,call['decoder_heads'])
                except BaseException:call['decoder_invalid']=True

            call['arguments'] = {name:frame.f_locals.get(name)
                for name in ('symbol', 'timeframe', 'since', 'limit') if name in frame.f_locals}
        except Exception:
            if call is not None:
                call['invalid'] = True
        finally:
            del frame
    def returned(code, offset, result):
        call, frame = selected(code)
        try:
            if call is None:
                return
            if specs[code][0] in ('native_json_decode','native_json_loads','native_json_ctor','native_json_decode_value','native_json_raw_decode'):
                try:
                    if call.get('decoder_heads') is None:return
                    function,code_before,namespace=call['decoder_heads']['functions']['event']
                    if function.__code__ is not code_before or function.__globals__ is not namespace:
                        call['decoder_invalid']=True;return
                    function(call,frame,specs[code][0],'return',result)
                except BaseException:call['decoder_invalid']=True
                return
            if specs[code][0]=='spot_mechanical':
                for name,row,key in (('_spot_mechanical_explicit_body',mechanical_factory_row,'factory_row'),
                        ('_observe_spot_mechanical_call',mechanical_observer_row,'observer_row')):
                    function,code_before,namespace,binding=row
                    if (call[key][0] is not function or function.__code__ is not code_before
                            or function.__globals__ is not namespace or namespace.get(name) is not function
                            or not binding.matches(function)):
                        raise ValueError('original mechanical role alias/code/defaults changed before callback')
                mechanical_observer_row[0](call,frame,'return',result)
                for name,row in (('_spot_mechanical_explicit_body',mechanical_factory_row),
                        ('_observe_spot_mechanical_call',mechanical_observer_row)):
                    function,code_before,namespace,binding=row
                    if (function.__code__ is not code_before or function.__globals__ is not namespace
                            or namespace.get(name) is not function or not binding.matches(function)):
                        raise ValueError('original mechanical role changed during callback')
                return
            if specs[code][0] in ('spot_quality', 'spot_confidence'):
                call['returns'] += 1
                call['result_id'] = id(result)
                return
            if specs[code][0] == 'native_fetch':
                route = call['raw_frames'].pop(id(frame), None)
                if route is not None:
                    if len(call['raw_responses']) >= 8:
                        call['invalid'] = True
                    else:
                        call['raw_responses'].append(dict(route=route, value=result, fetch_id=id(frame),
                            monotonic_return_ns=time.monotonic_ns()))
                return
            if specs[code][0] == 'native_ohlcv_parse':
                raw = call['parse_frames'].pop(id(frame), None)
                if raw is None or len(call['parsed_rows']) >= 1000:
                    call['invalid'] = True
                else:
                    call['parsed_rows'].append(dict(raw=raw, parsed=result,
                        native_volume_index=frame.f_locals.get('volumeIndex')))
                return
            if specs[code][0] == 'closed_index':
                call['selection_returns'] += 1
                call['closed_selection'] = dict(index=result, now_ms=frame.f_locals.get('now'),
                    bucket_ms=frame.f_locals.get('bucket'),
                    validator=_loaded(validator, validator_binding),
                    monotonic_return_ns=time.monotonic_ns())
                return
            if id(frame.f_locals.get('self')) != call['receiver_id']:
                call['invalid'] = True
                return
            if call['method']in('fetch_ohlcv','fetch_tickers','fetch_ticker')and call.get('decoder_heads') is not None:
                try:call['decoder_post']=call['decoder_heads']['functions']['snapshot'][0](frame.f_locals['self'],call['decoder_heads'])
                except BaseException:call['decoder_invalid']=True
            call['returns'] += 1
            call['result'] = result
            if call['method']in('fetch_ohlcv','fetch_ticker'):
                market=frame.f_locals.get('market')
                call['native_market_id']=market.get('id') if type(market) is dict else None
        except Exception:
            if call is not None:
                call['invalid'] = True
        finally:
            del frame
    primary = None
    try:
        for candidate in range(6):
            if monitor.get_tool(candidate) is not None:
                continue
            try:
                monitor.use_tool_id(candidate, label)
                tool = candidate
                break
            except ValueError:
                continue
        if tool is None:
            root['losses'].add('own_public_monitor_unavailable')
            yield
            return
        monitor.register_callback(tool, events[0], started)
        monitor.register_callback(tool, events[1], returned)
        for code in specs:
            monitor.set_local_events(tool, code, events[0] | events[1])
        active[0] = True
        root['active'] = True
        yield
    except BaseException as error:
        primary = error
        raise
    finally:
        cleanup = []
        active[0] = root['active'] = False
        if tool is not None:
            owned = False
            for _ in range(2):
                try:
                    owned = monitor.get_tool(tool) == label
                    break
                except BaseException as error:
                    cleanup.append(error)
            if not owned:
                cleanup.append(ValueError('original public scan monitor owner unconfirmed'))
            else:
                complete = True
                for code in tuple(specs):
                    try:
                        monitor.set_local_events(tool, code, 0)
                    except BaseException as error:
                        complete = False
                        cleanup.append(error)
                for event in events:
                    try:
                        monitor.register_callback(tool, event, None)
                    except BaseException as error:
                        complete = False
                        cleanup.append(error)
                if complete:
                    try:
                        monitor.free_tool_id(tool)
                    except BaseException as error:
                        cleanup.append(error)
        try:
            for name, function, binding in bindings:
                if getattr(expected, name) is not function or not binding.matches(function):
                    root['losses'].add('public_source_changed')
        except Exception:
            root['losses'].add('public_source_changed')
        try:
            from trading import ohlcv_validation, screener
            if (ohlcv_validation.validate_recent_ohlcv is not validator
                    or screener._safe_get_indicators is not safe
                    or not validator_binding.matches(validator) or not safe_binding.matches(safe)
                    or not raw_fetch_binding.matches(raw_fetch) or not raw_parse_binding.matches(raw_parse)):
                root['losses'].add('public_validator_source_changed')
        except Exception:
            root['losses'].add('public_validator_source_changed')
        finally:
            specs.clear()
            # Timeout-running original tasks keep only their own inactive DATA
            # records; capture does not close them or their native clones.
            root['calls'].clear()
            root.get('computation_calls', {}).clear()
            root.get('mechanical_calls',{}).clear()
        if cleanup:
            root['losses'].add('public_monitor_cleanup_incomplete')
            if primary is not None:
                for error in cleanup:
                    primary.add_note('original public scan cleanup: ' + type(error).__name__)
            else:
                control = next((e for e in cleanup if not isinstance(e, Exception)), None)
                if control is not None:
                    raise control


@contextmanager
def observe_public_call(enabled, exchange, method):
    """Register one source-owned call DATA scope in the scan's single tool."""
    if enabled is None:
        yield None
        return
    root = enabled.get('root', enabled)
    call = None
    owner = threading.get_ident()
    try:
        if not root.get('active') or owner in root['calls']:
            raise ValueError('one actual public call per thread required')
        base, venue = _trace_base(exchange)
        mexc_spot_timeframes = None
        if venue == 'mexc' and method == 'fetch_ohlcv':
            mexc_spot_timeframes = inspect.getattr_static(base, 'options', {}).get('timeframes', {}).get('spot')
            if type(mexc_spot_timeframes) is not dict or any(
                    type(key) is not str or type(value) is not str for key, value in mexc_spot_timeframes.items()):
                raise ValueError('original MEXC spot timeframe options unavailable')
            mexc_spot_timeframes = dict(mexc_spot_timeframes)
        from trading.spot_cash_native_collect import _native_bindings
        before_origins,_,native_roles,_ = _native_bindings(base)
        raw_source=_native('ccxt.base.exchange','Exchange.fetch')
        validator_source=_native('trading.ohlcv_validation','validate_recent_ohlcv')
        public_names = ((method,'parse_ticker','parse_tickers') if method=='fetch_tickers' else
            (method,'parse_ticker') if method=='fetch_ticker' else (method,'parse_ohlcv','parse_ohlcvs'))
        profiles = []
        for name in public_names:
            actual = getattr(type(base), name)
            function, binding = _native(actual.__module__, actual.__qualname__)
            if actual is not function:
                raise ValueError('original public descriptor required')
            profiles.append((name, function, binding))
        call = dict(active=True, starts=0, returns=0, method=method,
            receiver_id=None, result=None, arguments=None, invalid=False, facts=None,
            selection_starts=0, selection_returns=0, closed_selection=None,
            raw_frames={}, raw_responses=[], parse_frames={}, parsed_rows=[],native_market_id=None)
        call.update(decoder_heads=None,decoder_pre=None,decoder_post=None,decoder_invalid=False,
            decoder_frames={},loads_frames={},dispatch_frames={},decoder_records=[])
        if method in('fetch_ohlcv','fetch_tickers','fetch_ticker'):
            try:
                functions={};decoder_profiles={}
                for key,name in (('decoder','on_json_response'),('parser','parse_json'),('fetch','fetch')):
                    function=native_roles[name]
                    functions[key]=(function,function.__code__,function.__globals__)
                    decoder_profiles[key]=dict(module=function.__module__,qualname=function.__qualname__,manifest_sha256=before_origins[name])
                for key,module,name in (('loads','json','loads'),('snapshot',__name__,'_json_decoder_snapshot'),
                        ('event',__name__,'_native_json_event'),('data',__name__,'_data'),
                        ('policy',__name__,'_native_json_policy'),('integer',__name__,'_native_json_integer'),
                        ('mode',__name__,'_native_json_mode'),('dispatch',__name__,'_json_decoder_dispatch_sources'),
                        ('scanner',__name__,'_native_json_scanner_current')):
                    function,binding=_native(module,name)
                    functions[key]=(function,function.__code__,function.__globals__)
                    decoder_profiles[key]=_loaded(function,binding)
                dispatch=functions['dispatch'][0]();functions.update(dispatch['functions'])
                decoder_profiles.update(dispatch['profiles'])
                decoder_profiles['decode_code']=dict(kind='original_json_decoder_decode_code_only_v1',code_sha256=dispatch['decode_code_sha256'],
                    native_whitespace_default_pattern=r'[ \t\n\r]*',native_whitespace_default_flags=120,defaults_qualified_by_codehash=False)
                call['decoder_heads']=dict(functions=functions,profiles=decoder_profiles,json_module=sys.modules['json'],dispatch=dispatch)
            except Exception:
                call['decoder_invalid']=True
        root['calls'][owner] = call
        before = _sample()
    except Exception:
        enabled['losses'].add('public_call_setup_unavailable')
        call = None
    primary = None
    try:
        yield call
    except BaseException as error:
        primary = error
        raise
    finally:
        if call is not None:
            call['active'] = False
            try:
                from trading.spot_cash_native_collect import _receiver
                receiver, lease, router = _receiver(exchange)
                if (call['invalid'] or call['starts'] != 1
                        or call['returns'] not in (0, 1) or id(receiver) != call['receiver_id']
                        or call['returns'] == 0 and not call['raw_responses']
                        or _native_bindings(base)[0] != before_origins):
                    raise ValueError('original public return identity unavailable')
                for module,name,(function,binding) in (('ccxt.base.exchange','Exchange.fetch',raw_source),
                        ('trading.ohlcv_validation','validate_recent_ohlcv',validator_source)):
                    current,_=_native(module,name)
                    if current is not function or not binding.matches(function):
                        raise ValueError('original native/selection source changed during call')
                options = inspect.getattr_static(receiver, 'options', None)
                if type(options) is not dict or options.get('defaultType') != 'spot':
                    raise ValueError('actual spot public policy required')
                receiver_origins = _native_bindings(receiver)[0]
                loaded = []
                for name, function, binding in profiles:
                    actual = getattr(receiver, name, None)
                    if (type(actual) is not MethodType or actual.__self__ is not receiver
                            or actual.__func__ is not function or not binding.matches(function)):
                        raise ValueError('actual native public source changed')
                    loaded.append(_loaded(function, binding))
                timeframe_code = None
                if method == 'fetch_ohlcv':
                    timeframes = receiver.timeframes
                    if venue == 'mexc':
                        # MEXC fetch_ohlcv takes its wire code from the spot
                        # options map. Its unified 1h is sent as 60m.
                        timeframes = options.get('timeframes', {}).get('spot')
                        if type(timeframes) is not dict or timeframes != mexc_spot_timeframes:
                            raise ValueError('original MEXC spot timeframe options changed')
                    timeframe_code = timeframes.get(call['arguments'].get('timeframe'))
                    if call['returns'] == 1:
                        if type(call['native_market_id']) is not str or not call['raw_responses']:
                            raise ValueError('actual native market route unavailable')
                        for raw in call['raw_responses']:
                            public = raw['route']['public_params']
                            if (public.get('symbol') != call['native_market_id']
                                    or public.get('interval') != timeframe_code
                                    or public.get('limit') != str(call['arguments'].get('limit'))):
                                raise ValueError('actual native request operands differ')
                if method=='fetch_ticker':
                    if type(call['native_market_id'])is not str or any(
                            raw['route']['public_params'].get('symbol')!=call['native_market_id']for raw in call['raw_responses']):
                        raise ValueError('actual single ticker request symbol differs')
                public_policy=dict(defaultType='spot',explicit_params={})
                if method in('fetch_ohlcv','fetch_tickers','fetch_ticker'):
                    try:
                        heads=call['decoder_heads'];factory=None if heads is None else heads['functions']['policy']
                        if factory is None:
                            public_policy['native_json_decoding']=dict(kind='original_ccxt_decoded_json_numeric_policy_v1',mode='unknown',wire_scalar_type_verified=False,wire_integer_token_verified=False)
                        else:
                            for function,code_before,namespace in heads['functions'].values():
                                if function.__code__ is not code_before or function.__globals__ is not namespace:
                                    call['decoder_invalid']=True
                            public_policy['native_json_decoding']=factory[0](call)
                    except Exception:
                        public_policy['native_json_decoding']=dict(kind='original_ccxt_decoded_json_numeric_policy_v1',mode='unknown',wire_scalar_type_verified=False,wire_integer_token_verified=False)
                call['facts'] = dict(method=method, venue=venue, loaded_prepost=loaded,
                    router_sources=router, base_sources=before_origins,
                    actual_receiver_sources=receiver_origins, interval=_interval(before),
                    arguments=_data(call['arguments']),
                    native_market_id=call['native_market_id'],
                    closed_selection=_data(call['closed_selection']),
                    raw_source_observed=bool(call['raw_responses']),
                    native_method_state='RETURNED' if call['returns'] == 1 else 'UNWOUND_AFTER_RAW_RETURN',
                    actual_public_routes=[dict(item['route'], monotonic_return_ns=item['monotonic_return_ns'])
                        for item in call['raw_responses']],
                    actual_timeframe_code=timeframe_code,
                    caller_exception_type=None if primary is None else type(primary).__name__,
                    effective_public_policy=public_policy,
                    source_authority_verified=False, account_truth_verified=False)
            except Exception:
                enabled['losses'].add('public_call_source_or_return_unavailable')
                call['facts'] = None
                call['invalid'] = True
            except BaseException as cleanup_control:
                enabled['losses'].add('public_call_control_unavailable')
                call['facts'] = None
                call['invalid'] = True
                if primary is None:
                    raise
                primary.add_note('Original public call observer cleanup: ' + type(cleanup_control).__name__)
            finally:
                if root['calls'].get(owner) is call:
                    root['calls'].pop(owner)
                call['receiver_id'] = None

def _new_root(host, scope):
    return dict(host_id=id(host), scope=deepcopy(scope), parent_thread_id=threading.get_ident(),
        scan_id=uuid4().hex, active=False, calls={}, tasks={}, lock=threading.RLock(),
        nodes=[], losses=set(), outer_sha256=None, selected={}, computations={})


@contextmanager
def _optional_monitor(root):
    manager = scan_public_monitor(root)
    entered = False
    try:
        manager.__enter__()
        entered = True
    except Exception:
        root['losses'].add('public_scan_monitor_setup_unavailable')
    primary = None
    try:
        yield root
    except BaseException as error:
        primary = error
        raise
    finally:
        if entered:
            try:
                manager.__exit__(None if primary is None else type(primary), primary,
                    None if primary is None else primary.__traceback__)
            except Exception:
                root['losses'].add('public_scan_monitor_cleanup_unavailable')
            except BaseException as error:
                if primary is None:
                    raise
                primary.add_note('original public scan monitor Control: ' + type(error).__name__)


@contextmanager
def original_spot_scan_data(host):
    """Capture-off performs no monitor allocation, source inspection or market I/O."""
    from trading.original_trend_worker_capture import _WORKER, DevSpotWorkerCaptureSettings
    worker = _WORKER.get()
    main=_MAIN_SCAN.get()
    if main is not None:
        frame=inspect.currentframe().f_back.f_back
        root=None
        try:
            _site(frame,'core.spot_bot_scan','ScanMixin._scan_tick',host)
            service=main['service'];service._host()
            if (threading.current_thread()is not threading.main_thread() or service.host is not host
                    or service.scope['bot']!='SPOT' or service.scope['mode']!='SIM'
                    or main['root']is not None or _SCAN.get()is not None or worker is not None):
                raise ValueError('actual original Main SPOT SIM scan required')
            root=_new_root(host,service.scope);root['main_scan_id']=main['scan_id'];main['root']=root
        finally:del frame
        token=_SCAN.set(root)
        try:
            with _optional_monitor(root):yield root
        finally:
            try:_finalize_original_upstream_scope(root)
            finally:
                _SCAN.reset(token);root['active']=False
                root['tasks'].clear();root['calls'].clear()
                root['host_id']=root['parent_thread_id']=None
                main['root']=None
        return
    if worker is None or type(worker.get('settings')) is not DevSpotWorkerCaptureSettings:
        yield None
        return
    frame = inspect.currentframe().f_back.f_back
    root = None
    try:
        _site(frame, 'core.spot_bot_scan', 'ScanMixin._scan_tick', host)
        if (worker.get('host') is not host or worker.get('role') != 'scan'
                or worker.get('thread') is not threading.current_thread()
                or worker.get('service') is None or _SCAN.get() is not None):
            raise ValueError('actual original SPOT worker scan required')
        native_worker, worker_binding = _native('trading.original_trend_worker_capture', '_worker')
        cursor = frame
        found = False
        for _ in range(32):
            if cursor is None:
                break
            if (cursor.f_code is native_worker.__code__ and cursor.f_globals is native_worker.__globals__
                    and cursor.f_locals.get('state') is worker):
                found = True
                break
            cursor = cursor.f_back
        del cursor
        if not found or not worker_binding.matches(native_worker):
            raise ValueError('actual original native worker frame required')
        root = _new_root(host, worker['service'].scope)
        worker['upstream_scope'] = root
    except Exception:
        pass
    finally:
        del frame
    if root is None:
        yield None
        return
    token = _SCAN.set(root)
    try:
        with _optional_monitor(root):
            yield root
    finally:
        try:
            _finalize_original_upstream_scope(root)
        finally:
            _SCAN.reset(token)
            if worker.get('upstream_scope') is root:
                worker.pop('upstream_scope')
            root['active'] = False
            # No original Pool/Thread/SDK resource is owned or closed here.
            root['tasks'].clear()
            root['calls'].clear()
            root['host_id'] = root['parent_thread_id'] = None


@contextmanager
def original_feature_pass_data(capture):
    from trading.original_spot_runtime_capture import _CURRENT
    invocation = _CURRENT.get()
    if (invocation is None or invocation.get('capture') is not capture
            or not capture._matches() or capture.scope['bot'] != 'TREND'):
        yield
        return
    root = _new_root(capture.host, capture.scope)
    token = _SCAN.set(root)
    invocation['upstream_scope'] = root
    try:
        with _optional_monitor(root):
            yield
    finally:
        try:
            _finalize_original_upstream_scope(root)
        finally:
            _SCAN.reset(token)
            if invocation.get('upstream_scope') is root:
                invocation.pop('upstream_scope')
            root['active'] = False
            root['calls'].clear()
            root['host_id'] = root['parent_thread_id'] = None


def screener_upstream_data():
    root = _SCAN.get()
    if root is None:
        return None
    frame = inspect.currentframe().f_back
    try:
        _, binding = _site(frame, 'trading.screener', '_get_top_momentum_coins_impl')
        from trading.original_trend_worker_capture import _WORKER
        worker = _WORKER.get()
        if ((worker is None or worker.get('upstream_scope') is not root)and not _original_main_scan_root(root)
                or root['scope']['bot'] != 'SPOT'
                or threading.get_ident() != root['parent_thread_id']):
            raise ValueError('original SPOT screener parent required')
        if root['outer_sha256'] is not None:
            raise ValueError('one original screener scan generation required')
        root['outer_sha256'] = binding.sha256
        return root
    except Exception:
        root['losses'].add('screener_parent_source_unavailable')
        return None
    finally:
        del frame


def _node(root, kind, symbol, inputs, outputs, interval, loaded, *, dependencies=(), reasons=()):
    issuers = {'spot_ticker':'record_spot_ticker_selection',
        'spot_indicators_15m':'record_spot_indicators',
        'spot_indicators_1h':'record_spot_indicators',
        'spot_indicators_4h':'record_spot_indicators',
        'spot_confidence':'finish_spot_computation', 'spot_quality':'finish_spot_computation',
        'spot_regime':'record_original_spot_regime_fetch','spot_setup_history':'record_original_spot_history_use',
        'trend_daily_source':None, 'trend_signal':'record_trend_signal',
        'trend_realized_vol':'record_trend_vol', 'trend_basket':'record_trend_basket',
        'trend_size':'record_trend_size'}
    frame = inspect.currentframe().f_back
    try:
        issuer = issuers.get(kind)
        if kind == 'trend_daily_source':
            branch=inputs.get('cache_hit')
            if type(branch) is not bool:
                raise ValueError('exact original daily source branch required')
            issuer='remember_daily_hit' if branch else 'remember_daily_return'
        if kind == 'spot_regime' and inputs.get('cache_hit') is True:
            issuer = '_record_original_spot_regime_cache_hit'
        if issuer is None:
            raise ValueError('closed original public node kind required')
        function, binding = _native(__name__, issuer)
        if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:
            raise ValueError('actual source-owned producer factory required')
        if kind == 'trend_daily_source' or issuer == '_record_original_spot_regime_cache_hit':
            loaded=dict(loaded,producer_issuer=_loaded(function,binding))
    finally:
        del frame
    value = dict(schema_version=1, kind=kind, node_id=uuid4().hex,
        symbol=symbol, inputs=_data(inputs), outputs=_data(outputs),
        interval=interval, loaded_prepost=loaded,
        dependencies=list(dependencies), reason_codes=sorted(set(reasons)),
        source_authority_verified=False, account_truth_verified=False)
    value['node_sha256'] = digest(value)
    with root['lock']:
        if len(canonical(value)) > _MAX_NODE_BYTES or len(root['nodes']) >= 256:
            raise ValueError('bounded original producer graph required')
        root['nodes'].append(value)
    if threading.get_ident() == root['parent_thread_id']:
        try:
            _publish_node(root, value)
        except Exception:
            root.setdefault('node_losses', {}).setdefault(value['node_id'], set()).add('public_producer_retention_unavailable')
    return value


def record_spot_tickers(root, trace, tickers):
    if root is None:
        return
    frame = inspect.currentframe().f_back
    try:
        function, binding = _site(frame, 'trading.screener', '_get_top_momentum_coins_impl')
        if (trace is None or trace.get('facts') is None or trace.get('result') is not tickers
                or type(tickers) is not dict or not binding.matches(function)):
            raise ValueError('exact original ticker return required')
        root['ticker_return'] = tickers  # same object through original selection
        root['ticker_call'] = deepcopy(trace['facts'])
        root['ticker_raw_trace'] = trace
    except Exception:
        root['losses'].add('ticker_source_or_return_unavailable')
    finally:
        del frame


def record_spot_ticker_selection(root, symbol, ticker, row):
    if root is None:
        return
    frame = inspect.currentframe().f_back
    try:
        function, binding = _site(frame, 'trading.screener', '_get_top_momentum_coins_impl')
        if (root.get('ticker_return', {}).get(symbol) is not ticker
                or frame.f_locals.get('ticker') is not ticker
                or frame.f_locals.get('entry') is not row):
            raise ValueError('actual original ticker selection required')
        info = ticker.get('info')
        if type(info) is not dict or not _original_raw_member(root['ticker_raw_trace'], info):
            raise ValueError('actual native ticker JSON return identity required')
        allowed = {'symbol','priceChange','priceChangePercent','weightedAvgPrice','prevClosePrice',
            'lastPrice','lastQty','bidPrice','bidQty','askPrice','askQty','openPrice','highPrice',
            'lowPrice','volume','quoteVolume','openTime','closeTime','firstId','lastId','count'}
        info = {key:value for key,value in info.items() if key in allowed}
        start,end=_spot_ticker_window(root['ticker_raw_trace'],ticker['info'])
        reasons = []
        native_pct=info.get('priceChangePercent')
        try:
            if type(native_pct) not in (int, float, str):
                raise ValueError('native ticker percentage unavailable')
            facts = root['ticker_call']
            venue = root['scope']['venue']
            if venue == 'mexc':
                from decimal import Decimal, InvalidOperation

                parser, parser_binding = _native('ccxt.mexc', 'mexc.parse_ticker')
                if (facts['venue'] != venue or facts['method'] != 'fetch_tickers'
                        or facts['native_method_state'] != 'RETURNED'
                        or facts['effective_public_policy']['defaultType'] != 'spot'
                        or _loaded(parser, parser_binding) not in facts['loaded_prepost']):
                    raise ValueError('original MEXC spot percentage parser unavailable')
                # The native MEXC spot API reports a ratio. CCXT converts it
                # to percentage points before emitting the unified ticker.
                try:
                    sign, digits, exponent = Decimal(str(native_pct)).as_tuple()
                    if type(exponent) is not int:
                        raise ValueError('finite native MEXC percentage ratio required')
                    expected_pct = float(Decimal((sign, digits, exponent + 2)))
                except InvalidOperation as error:
                    raise ValueError('native MEXC percentage ratio is invalid') from error
            else:
                expected_pct = float(native_pct)
            unified_pct = ticker.get('percentage')
            if (type(unified_pct) not in (int, float) or not math.isfinite(expected_pct)
                    or expected_pct != unified_pct or unified_pct != row['change_percent']):
                raise ValueError('native ticker percentage differs')
        except (ValueError,TypeError,OverflowError):
            reasons.append('native_ticker_percentage_unknown')
        if type(start) is not int or type(end) is not int or not 0 < start <= end:
            reasons.append('native_ticker_window_unknown')
        node = _node(root, 'spot_ticker', symbol,
            dict(percentage=ticker.get('percentage'), native_info=info,
                ticker_window_start_ms=start, ticker_window_end_ms=end,
                 native_ticker_window_fields=dict(openTime=info.get('openTime'),closeTime=info.get('closeTime'))),
            dict(change_pct=row['change_percent'], price=row['price'], volume=row['volume']),
            root['ticker_call']['interval'],
            dict(caller=_loaded(function, binding), native_call=root['ticker_call']), reasons=reasons)
        root['selected'].setdefault(symbol, {})['ticker'] = node
    except Exception:
        root.setdefault('symbol_losses', {}).setdefault(symbol, set()).add('ticker_selection_source_unavailable')
    finally:
        del frame


def record_spot_indicators(task, trace, bars, last_closed, result, math_pending):
    if task is None:
        return
    root = task['root']
    frame = inspect.currentframe().f_back
    try:
        function, binding = _site(frame, 'trading.screener', '_safe_get_indicators')
        if (threading.get_ident() != task['worker_thread_id']
                or frame.f_locals.get('_upstream') is not task
                or frame.f_locals.get('bars') is not bars
                or frame.f_locals.get('last_closed') != last_closed
                or trace is None or trace.get('facts') is None or trace.get('result') is not bars
                or type(result) is not dict):
            raise ValueError('actual original indicator operands required')
        from trading import screener
        policies = {}
        reasons = []
        valid_index = type(last_closed) is int and type(bars) is list and 0 <= last_closed < len(bars)
        selection = trace.get('closed_selection')
        if (valid_index and (trace.get('selection_starts') != 1 or trace.get('selection_returns') != 1
                or type(selection) is not dict or selection.get('index') != last_closed)):
            raise ValueError('actual original closed-index return required')
        if not valid_index or not result:
            reasons.append('original_ohlcv_or_indicator_validation_failed')
        if trace['facts'].get('native_method_state') != 'RETURNED':
            reasons.append('original_native_unified_return_unavailable')
        if math_pending is None:
            reasons.append('indicator_math_not_observed')
        else:
            if math_pending['caller'][0] is not function or not math_pending['caller'][1].matches(function):
                raise ValueError('original indicator caller changed')
            for alias, policy, frozen in math_pending['policies']:
                if vars(screener).get(alias) is not policy or not frozen.matches(policy):
                    raise ValueError('original indicator alias changed')
                policies[alias] = _loaded(policy, frozen)
        mechanical=None if math_pending is None else math_pending['mechanical']
        if mechanical is not None:
            for name,key in (('_spot_mechanical_explicit_body','factory_row'),('_observe_spot_mechanical_call','observer_row')):
                role_function,role_code,role_namespace,role_binding=mechanical[key]
                current,current_binding=_native(__name__,name)
                if(current is not role_function or role_function.__code__ is not role_code or role_function.__globals__ is not role_namespace
                        or role_namespace.get(name) is not role_function or not role_binding.matches(current)
                        or current_binding.sha256!=role_binding.sha256):
                    raise ValueError('original mechanical role source/alias changed after actual call')
            actual,descriptor=mechanical['factory_row'][0]()
            if(actual is not mechanical['function']or actual.__code__ is not mechanical['code']
                    or actual.__globals__ is not mechanical['namespace']or descriptor!=mechanical['descriptor']
                    or mechanical['invalid']or mechanical['starts']!=1 or mechanical['returns']!=1
                    or mechanical['result']is not result or mechanical['bars']is not bars
                    or mechanical['last_index']!=last_closed):
                raise ValueError('original mechanical explicit operands/body/call return required')
            policies['mechanical_body']=descriptor
            policies['mechanical_body_factory']=_loaded(mechanical['factory_row'][0],mechanical['factory_row'][3])
            policies['mechanical_call_observer']=_loaded(mechanical['observer_row'][0],mechanical['observer_row'][3])
            policies['mechanical_explicit_call']=dict(original_screener_caller=True,starts=1,returns=1,
                explicit_parameters=['bars','last_index','rsi_fn','macd_signal_fn','atr_fn','ema_fn'],
                callable_default_authority_verified=False)
        if not binding.matches(function):
            raise ValueError('original indicator source changed')
        paired_rows=_actual_native_rows(trace,bars) if type(bars) is list else []
        reasons.extend(_native_row_reasons(paired_rows,trace['facts']['effective_public_policy'].get('native_json_decoding'),decoder_heads=trace.get('decoder_heads')))
        node = _node(root, 'spot_indicators_' + frame.f_locals['timeframe'], frame.f_locals['symbol'],
            dict(timeframe=frame.f_locals['timeframe'], requested_limit=trace['facts']['arguments'].get('limit'),
                all_returned_rows=bars, native_unified_rows=paired_rows,
                native_unprojected_rows=[item['value'] for item in trace.get('raw_responses', ())]
                    if type(bars) is not list else [], last_closed=last_closed,
                actual_closed_selection=selection,
                recursive_prefix=bars[:last_closed + 1] if valid_index else None, selection_policy='original_validate_recent_ohlcv_index_v1'),
            result, trace['facts']['interval'],
            dict(caller=_loaded(function, binding), native_call=trace['facts'],
                math_policies=policies), reasons=reasons)
        task['nodes'].append(node)
    except Exception:
        task['losses'].add('indicator_source_or_window_unavailable')
    finally:
        if math_pending is not None:
            call=math_pending['mechanical'];call['active']=False
            calls=task['root'].get('mechanical_calls',{})
            if calls.get(threading.get_ident())is call:calls.pop(threading.get_ident())
        del frame


def consume_spot_indicators(root, rows, symbol, timeframe, result):
    if root is None:
        return
    try:
        if len(rows) != 1 or rows[0]['kind'] != 'spot_indicators_' + timeframe:
            raise ValueError('one actual original indicator return required')
        node = rows[0]
        if node['symbol'] != symbol or canonical(node['outputs']) != canonical(_data(result)):
            raise ValueError('original consumed indicator values differ')
        root['selected'].setdefault(symbol, {})[timeframe] = node
        _publish_node(root, node)
    except Exception:
        root.setdefault('symbol_losses', {}).setdefault(symbol, set()).add('indicator_recipient_value_unavailable')


def begin_spot_indicator_math(task):
    if task is None:
        return None
    frame = inspect.currentframe().f_back
    try:
        function, binding = _site(frame, 'trading.screener', '_safe_get_indicators')
        from trading import screener
        roles = {'_compute_indicators':('trading.screener', '_compute_indicators'),
            '_ta_rsi':('bot_utils.indicators', 'rsi'),
            '_ta_macd_signal':('bot_utils.indicators', 'macd_signal'),
            '_ta_atr':('bot_utils.indicators', 'atr'),
            '_ta_ema':('bot_utils.indicators', 'ema')}
        loaded = []
        for alias, role in roles.items():
            policy, frozen = _native(*role)
            if vars(screener).get(alias) is not policy:
                raise ValueError('actual original indicator alias required')
            loaded.append((alias, policy, frozen))
        factory,factory_binding=_native(__name__,'_spot_mechanical_explicit_body')
        observer,observer_binding=_native(__name__,'_observe_spot_mechanical_call')
        factory_row=(factory,factory.__code__,factory.__globals__,factory_binding)
        observer_row=(observer,observer.__code__,observer.__globals__,observer_binding)
        mechanical,descriptor=factory()
        call=dict(active=True,method='spot_mechanical',starts=0,returns=0,result=None,invalid=False,
            function=mechanical,code=mechanical.__code__,namespace=mechanical.__globals__,descriptor=descriptor,
            factory_row=factory_row,observer_row=observer_row,
            caller=(function,binding),compute=loaded[0][1:],policies=loaded[1:],
            bars=frame.f_locals.get('bars'),last_index=frame.f_locals.get('last_closed'))
        calls=task['root'].setdefault('mechanical_calls',{})
        if threading.get_ident()in calls:raise ValueError('one original mechanical call per thread required')
        calls[threading.get_ident()]=call
        return dict(caller=(function,binding),policies=loaded,before=_sample(),mechanical=call)
    except Exception:
        task['losses'].add('indicator_math_pre_source_unavailable')
        return None
    finally:
        del frame

def begin_trend_daily(host, symbol, need):
    root = _SCAN.get()
    if root is None or root['scope']['bot'] != 'TREND':
        return None
    frame = inspect.currentframe().f_back
    attempt = None
    try:
        if (root['host_id'] != id(host) or threading.get_ident() != root['parent_thread_id']
                or frame.f_locals.get('self') is not host
                or frame.f_locals.get('sym') != symbol or frame.f_locals.get('need') != need):
            raise ValueError('actual original daily owner/operands required')
        # This is capture metadata only. The original _dc_cache and its values,
        # TTL, original return and native calls are never touched here.
        root.setdefault('daily', {}).pop(symbol, None)
        attempt=dict(attempt_id=uuid4().hex,frame_id=id(frame),state='UNREADY',
            reason_code='trend_daily_attempt_not_recorded',node_ref=None)
        root.setdefault('daily_attempts', {})[symbol]=attempt
        function, binding = _site(frame, 'core.trend_bot', 'TrendBot._get_daily_closes', host)
        policy, policy_binding = _native('trading.safe_numeric', 'parse_ohlcv_closes')
        if frame.f_globals.get('parse_ohlcv_closes') is not policy:
            raise ValueError('actual original daily parser alias required')
        return dict(root=root, losses=set(), caller=(function, binding),attempt=attempt,
            parser=(policy, policy_binding), symbol=symbol, need=need, before=_sample())
    except Exception:
        if attempt is not None:
            attempt['reason_code']='trend_daily_pre_source_unavailable'
        return None
    finally:
        del frame


def _daily_site(pending, host):
    frame = inspect.currentframe().f_back.f_back
    try:
        function, binding = _site(frame, 'core.trend_bot', 'TrendBot._get_daily_closes', host)
        if (pending['root']['host_id'] != id(host) or pending['caller'][0] is not function
                or pending['root'].get('daily_attempts', {}).get(pending['symbol']) is not pending['attempt']
                or pending['attempt']['frame_id'] != id(frame)
                or not pending['caller'][1].matches(function)
                or frame.f_globals.get('parse_ohlcv_closes') is not pending['parser'][0]
                or not pending['parser'][1].matches(pending['parser'][0])):
            raise ValueError('actual original daily source changed')
        return function, binding
    finally:
        del frame


def remember_daily_return(pending, host, cache_entry, bars, closes, now_ms, trace):
    if pending is None:
        return
    root = pending['root']
    frame = inspect.currentframe().f_back
    try:
        function, binding = _daily_site(pending, host)
        if (trace is None or trace.get('facts') is None or trace.get('result') is not bars
                or frame.f_locals.get('closes') is not closes or type(closes) is not list
                or type(cache_entry) is not tuple or len(cache_entry) != 3
                or cache_entry[1] is not closes
                or host._dc_cache.get(pending['symbol']) is not cache_entry
                or frame.f_locals.get('current_time_ms') != now_ms):
            raise ValueError('actual original daily return/cache tuple required')
        interval_ms = 86_400_000
        selected = [row for row in bars if row[0] < now_ms // interval_ms * interval_ms]
        if len(selected) != len(closes) or any(float(row[4]) != value for row, value in zip(selected, closes)):
            raise ValueError('original parsed closes/raw row correspondence differs')
        paired_rows=_actual_native_rows(trace,bars)
        node = _node(root, 'trend_daily_source', pending['symbol'] + '/USDT',
            dict(timeframe='1d', interval_ms=interval_ms, need=pending['need'],
                requested_limit=trace['facts']['arguments'].get('limit'), all_returned_rows=bars,
                native_unified_rows=paired_rows,
                actual_selected_rows=selected, parser_now_ms=now_ms,
                cache_generation=uuid4().hex, cache_bucket=cache_entry[2], cache_hit=False,
                cache_created_monotonic=cache_entry[0], cache_ttl_seconds=host.DAILY_CACHE_TTL_SEC),
            dict(closes=closes), _interval(pending['before']),
            dict(caller=_loaded(function, binding), native_call=trace['facts'],
                parser=_loaded(*pending['parser'])), reasons=_native_row_reasons(paired_rows,trace['facts']['effective_public_policy'].get('native_json_decoding'),decoder_heads=trace.get('decoder_heads')))
        sources = getattr(host, '_original_upstream_daily_sources', None)
        if sources is None:
            sources = {}
            host._original_upstream_daily_sources = sources
        if type(sources) is not dict or len(sources) >= 128 and pending['symbol'] not in sources:
            raise ValueError('bounded original daily provenance sidecar required')
        sources[pending['symbol']] = dict(cache_entry=cache_entry, closes=closes,
            owner_thread=threading.get_ident(), process_id=os.getpid(), node=node,
            values_sha256=digest(closes), caller_sha256=binding.sha256,
            producer_ref=deepcopy(root.get('refs', {}).get(node['node_id'])))
        root.setdefault('daily', {})[pending['symbol']] = dict(node=node, closes=closes)
        pending['attempt'].update(state='RECORDED',reason_code=None,
            node_ref=dict(node_id=node['node_id'],node_sha256=node['node_sha256']))
    except Exception:
        _daily_attempt_failure(pending,'trend_daily_return_or_cache_unavailable')
    finally:
        del frame


def remember_daily_hit(pending, host, cache_entry):
    if pending is None:
        return
    root = pending['root']
    frame = inspect.currentframe().f_back
    try:
        function, binding = _daily_site(pending, host)
        symbol = pending['symbol']
        if (frame.f_locals.get('ent') is not cache_entry or type(cache_entry) is not tuple
                or len(cache_entry) != 3 or host._dc_cache.get(symbol) is not cache_entry):
            raise ValueError('actual original cache-hit tuple required')
        sources = getattr(host, '_original_upstream_daily_sources', {})
        prior = sources.get(symbol) if type(sources) is dict else None
        reasons = []
        if prior is None:
            reasons.append('daily_cache_provenance_absent')
        elif (prior['cache_entry'] is not cache_entry or prior['closes'] is not cache_entry[1]
                or prior['values_sha256'] != digest(cache_entry[1])):
            reasons.append('daily_cache_generation_or_values_changed')
        elif (prior['process_id'] != os.getpid() or prior['owner_thread'] != threading.get_ident()):
            reasons.append('daily_cache_foreign_recipient_unresolved')
        elif prior['caller_sha256'] != binding.sha256:
            reasons.append('daily_cache_source_epoch_changed')
        # An unavailable origin is kept as DATA, never reconstructed from a new
        # fetch or assigned an old observation/commit availability.
        source = None if reasons else prior['node']
        if source is not None:
            root.setdefault('external_nodes', {})[source['node_id']] = source
            if prior.get('producer_ref') is not None:
                root.setdefault('refs', {})[source['node_id']] = deepcopy(prior['producer_ref'])
        inputs = dict(timeframe='1d', need=pending['need'], cache_hit=True,
            cache_bucket=cache_entry[2], cache_created_monotonic=cache_entry[0],
            cache_use_age_seconds=frame.f_locals.get('cache_age'), cache_ttl_seconds=host.DAILY_CACHE_TTL_SEC, source_node_ref=None if source is None else
                dict(node_id=source['node_id'], node_sha256=source['node_sha256']),
            source_producer_ref=None if source is None else deepcopy(prior.get('producer_ref')),
            original_source_interval=None if source is None else source['interval'])
        node = _node(root, 'trend_daily_source', symbol + '/USDT', inputs,
            dict(closes=cache_entry[1]), _interval(pending['before']),
            dict(caller=_loaded(function, binding), parser=_loaded(*pending['parser'])),
            dependencies=() if source is None else (dict(node_id=source['node_id'], node_sha256=source['node_sha256']),),
            reasons=reasons)
        root.setdefault('daily', {})[symbol] = dict(node=node, closes=cache_entry[1])
        pending['attempt'].update(state='RECORDED',reason_code=None,
            node_ref=dict(node_id=node['node_id'],node_sha256=node['node_sha256']))
    except Exception:
        _daily_attempt_failure(pending,'trend_daily_hit_source_unavailable')
    finally:
        del frame


def begin_trend_computation(host, kind):
    root = _SCAN.get()
    if root is None or root['scope']['bot'] != 'TREND':
        return None
    frame = inspect.currentframe().f_back
    try:
        sites = {'signal':('TrendBot._evaluate', 'is_in_trend', 'trading.trend_signal'),
            'vol':('TrendBot._trend_buy_pass', 'realized_vol', 'trading.vol_target'),
            'basket':('TrendBot._trend_buy_pass', 'basket_median_vol', 'trading.vol_target'),
            'size':('TrendBot._trend_buy_pass', 'vol_target_multiplier', 'trading.vol_target')}
        role, alias, module = sites[kind]
        function, binding = _site(frame, 'core.trend_bot', role, host)
        policy, policy_binding = _native(module, alias)
        if (root['host_id'] != id(host) or threading.get_ident() != root['parent_thread_id']
                or frame.f_globals.get(alias) is not policy):
            raise ValueError('actual original trend computation alias required')
        return dict(root=root, kind=kind, caller=(function, binding), alias=alias,
            policy=(policy, policy_binding), frame_id=id(frame), before=_sample())
    except Exception:
        root.setdefault('computation_losses', {}).setdefault(kind, set()).add('trend_computation_pre_source_unavailable')
        return None
    finally:
        del frame


def _trend_after(pending, host, frame):
    if (pending['root']['host_id'] != id(host) or id(frame) != pending['frame_id']
            or frame.f_code is not pending['caller'][0].__code__
            or frame.f_globals is not pending['caller'][0].__globals__
            or not pending['caller'][1].matches(pending['caller'][0])
            or frame.f_globals.get(pending['alias']) is not pending['policy'][0]
            or not pending['policy'][1].matches(pending['policy'][0])):
        raise ValueError('actual original trend computation changed')
    return dict(caller=_loaded(*pending['caller']), policy=_loaded(*pending['policy']))


def record_trend_signal(pending, host, symbol, closes, params, held, result):
    if pending is None:
        return
    root = pending['root']
    frame = inspect.currentframe().f_back
    try:
        loaded = _trend_after(pending, host, frame)
        source = root.get('daily', {}).get(symbol)
        if (source is None or source['closes'] is not closes
                or frame.f_locals.get('closes') is not closes
                or frame.f_locals.get('_trend_result') is not result):
            raise ValueError('actual original signal source/return required')
        fields = ('sma_fast', 'sma_slow', 'cross_fast', 'cross_slow', 'vote_min', 'exit_vote')
        values = {name:getattr(params, name) for name in fields}
        need = max(values[name] for name in fields[:4]) + 1
        if len(closes) < need:
            raise ValueError('original signal full-history guard required')
        dependency = dict(node_id=source['node']['node_id'], node_sha256=source['node']['node_sha256'])
        node = _node(root, 'trend_signal', symbol + '/USDT',
            dict(trend_params=values, currently_held=held, bars_required=need,
                actual_signal_closes=closes[-(need - 1):], guard_closes=closes[-need:]),
            dict(in_trend=result[0], trend_votes=result[1], detail=result[2]),
            _interval(pending['before']), loaded, dependencies=(dependency,),
            reasons=source['node']['reason_codes'])
        root.setdefault('signals', {})[symbol] = node
    except Exception:
        root.setdefault('symbol_losses', {}).setdefault(symbol + '/USDT', set()).add('trend_signal_source_unavailable')
    finally:
        del frame


def record_trend_vol(pending, host, symbol, closes, lookback, result):
    if pending is None:
        return
    root = pending['root']
    frame = inspect.currentframe().f_back
    try:
        loaded = _trend_after(pending, host, frame)
        source = root.get('daily', {}).get(symbol)
        if (source is None or source['closes'] is not closes
                or frame.f_locals.get('_vol_closes') is not closes
                or frame.f_locals.get('_v') != result):
            raise ValueError('actual original volatility source/return required')
        reasons = list(source['node']['reason_codes'])
        if result is None:
            reasons.append('original_realized_vol_missing_or_degenerate')
        node = _node(root, 'trend_realized_vol', symbol + '/USDT',
            dict(lookback=lookback, selected_closes=closes[-(lookback + 1):],
                return_policy='simple_bar_return', std_policy='population_pstdev_ddof0'),
            dict(realized_vol=result), _interval(pending['before']), loaded,
            dependencies=(dict(node_id=source['node']['node_id'], node_sha256=source['node']['node_sha256']),),
            reasons=reasons)
        root.setdefault('vols', {})[symbol] = node
    except Exception:
        root.setdefault('vol_losses', {}).setdefault(symbol, set()).add('trend_vol_source_unavailable')
    finally:
        del frame


def record_trend_basket(pending, host, universe, actual_vols, median):
    if pending is None:
        return
    root = pending['root']
    frame = inspect.currentframe().f_back
    try:
        loaded = _trend_after(pending, host, frame)
        if frame.f_locals.get('vols') is not actual_vols or frame.f_locals.get('med') != median:
            raise ValueError('actual original volatility basket required')
        members = []
        dependencies = []
        reasons = []
        for symbol in universe:
            node = root.get('vols', {}).get(symbol)
            included = symbol in actual_vols
            members.append(dict(symbol=symbol, included=included,
                realized_vol=actual_vols.get(symbol), node_ref=None if node is None else
                    dict(node_id=node['node_id'], node_sha256=node['node_sha256'])))
            if node is None:
                reasons.append('basket_member_source_unavailable')
            else:
                dependencies.append(dict(node_id=node['node_id'], node_sha256=node['node_sha256']))
                reasons.extend(node['reason_codes'])
                if included and node['outputs']['realized_vol'] != actual_vols[symbol]:
                    raise ValueError('actual basket member value differs')
        root['basket'] = _node(root, 'trend_basket', None,
            dict(universe=list(universe), members=members,
                selection_policy='original_positive_usable_vols_only'),
            dict(basket_median_vol=median), _interval(pending['before']), loaded,
            dependencies=dependencies, reasons=reasons)
    except Exception:
        root.setdefault('computation_losses', {}).setdefault('basket', set()).add('trend_basket_source_unavailable')
    finally:
        del frame

def begin_spot_computation(host, kind):
    root = _SCAN.get()
    if root is None or root['scope']['bot'] != 'SPOT':
        return None
    frame = inspect.currentframe().f_back
    try:
        roles = {'confidence':('ScanMixin._assess_spot_entry_signal',
            'trading.mechanical_entry_signal', 'assess_spot_entry_signal'),
            'quality':('ScanMixin._score_spot_entry_quality',
            'trading.entry_quality', 'score_spot_entry')}
        caller, module, name = roles[kind]
        function, binding = _site(frame, 'core.spot_bot_scan', caller, host)
        policy, policy_binding = _native(module, name)
        if root['host_id'] != id(host) or threading.get_ident() != root['parent_thread_id']:
            raise ValueError('actual original SPOT computation owner required')
        row = frame.f_locals.get('r')
        keys = ('change_percent', 'rsi_15m', 'rsi_1h', 'rsi_4h',
            'vol_surge', 'macd_hist', 'body_ratio')
        inputs = {key:row.get(key) for key in keys}
        if kind == 'quality':
            if frame.f_locals.get('score_spot_entry') is not policy:
                raise ValueError('actual original spot quality alias required')
            regime = frame.f_locals.get('regime') or {}
            inputs.update(confidence=frame.f_locals.get('confidence'),
                btc_change_pct=regime.get('btc_24h'), regime=regime.get('regime'),
                historical_winrate=(getattr(host, '_spot_entry_quality_history', {})
                    .get(str(frame.f_locals.get('sym')).upper(), {}).get('winrate')))
        elif frame.f_locals.get('assess_spot_entry_signal') is not policy:
            raise ValueError('actual original confidence alias required')
        slot = _original_spot_source_slot(root) if kind == 'quality' else None
        if slot is not None:
            from trading.original_spot_runtime_capture import _CURRENT
            invocation=_CURRENT.get();entry=slot.get('entry_source')
            if invocation is None or entry is None or entry['host']is not host:
                raise ValueError('actual SPOT entry quality generation required')
            slot['quality_source']=dict(frame_id=id(frame),function=function,binding=binding,
                entry=entry,invocation_id=invocation['identity'])
        call = dict(active=True, method='spot_' + kind, starts=0, returns=0,
            result_id=None, row_id=None, actual_inputs=None, invalid=False)
        calls = root.setdefault('computation_calls', {})
        if threading.get_ident() in calls or not root['active']:
            raise ValueError('one source-owned computation per thread required')
        calls[threading.get_ident()] = call
        return dict(root=root, kind=kind, caller=(function, binding), call=call,
            policy=(policy, policy_binding), before=_sample(), frame_id=id(frame),
            inputs=inputs, row_id=id(row))
    except Exception:
        _entry_loss(root,'spot_computation_pre_source_unavailable')
        return None
    finally:
        del frame


def finish_spot_computation(pending, host, result):
    if pending is None:
        return
    root = pending['root']
    frame = inspect.currentframe().f_back
    try:
        if (root['host_id'] != id(host) or id(frame) != pending['frame_id']
                or frame.f_code is not pending['caller'][0].__code__
                or frame.f_globals is not pending['caller'][0].__globals__
                or not pending['caller'][1].matches(pending['caller'][0])
                or not pending['policy'][1].matches(pending['policy'][0])):
            raise ValueError('actual original SPOT computation changed')
        call = pending['call']
        if (call['invalid'] or call['starts'] != 1 or call['returns'] != 1
                or call['result_id'] != id(result)):
            raise ValueError('actual original pure policy call/return required')
        if pending['kind'] == 'confidence':
            if call['row_id'] != pending['row_id']:
                raise ValueError('actual confidence row identity differs')
        else:
            actual = dict(call['actual_inputs'])
            actual['change_percent'] = actual.pop('change_pct')
            pending['inputs'] = actual
        from trading.original_spot_runtime_capture import _CURRENT
        invocation = _CURRENT.get()
        if invocation is None or invocation['capture'].host is not host:
            raise ValueError('actual original entry invocation required')
        # The symbol is present in the original _try_open_trade ancestor; the
        # confidence method itself receives the unchanged screener row.
        row = frame.f_locals.get('r')
        raw_symbol = row.get('symbol')
        symbol = raw_symbol if type(raw_symbol) is str and '/' in raw_symbol else (
            str(frame.f_locals.get('sym')) + '/USDT')
        selected = root['selected'].get(symbol, {})
        dependencies = []
        reasons = []
        for name in ('ticker', '15m', '1h', '4h'):
            node = selected.get(name)
            if node is None:
                reasons.append('spot_market_dependency_unavailable')
            else:
                dependencies.append(dict(node_id=node['node_id'], node_sha256=node['node_sha256']))
                reasons.extend(node['reason_codes'])
        for name, timeframe in (('rsi_15m','15m'), ('rsi_1h','1h'), ('rsi_4h','4h')):
            node = selected.get(timeframe)
            if node is not None and pending['inputs'][name] != node['outputs'].get('rsi'):
                raise ValueError('original RSI producer/consumer value differs')
        ticker = selected.get('ticker')
        if ticker is not None and pending['inputs']['change_percent'] != ticker['outputs']['change_pct']:
            raise ValueError('original ticker producer/consumer value differs')
        if pending['kind'] == 'confidence':
            if result not in ('LOW','MEDIUM','HIGH') or frame.f_locals.get('_confidence_result') != result:
                raise ValueError('actual original confidence return required')
            output = dict(confidence=result, projected_scalar={'LOW':0.,'MEDIUM':.5,'HIGH':1.}[result])
        else:
            if frame.f_locals.get('quality') is not result:
                raise ValueError('actual original quality return required')
            output = dict(score=float(result.score), score_error='score_error' in result.reasons)
            actual_sources=call.get('actual_sources')
            post_sources=_original_spot_quality_sources(root,frame)
            if(actual_sources is None or post_sources is None or any(
                    left is not right for left,right in zip(actual_sources,post_sources,strict=True))):
                reasons.extend(('spot_btc_regime_source_unresolved','spot_historical_winrate_source_unresolved'))
            else:
                regime,history=actual_sources
                if(regime['outputs']['btc_change_pct']!=pending['inputs'].get('btc_change_pct')
                        or regime['outputs']['regime']!=pending['inputs'].get('regime')
                        or history['outputs']['winrate']!=pending['inputs'].get('historical_winrate')):
                    raise ValueError('actual quality operands differ from their original generations')
                dependencies.extend(dict(node_id=node['node_id'],node_sha256=node['node_sha256'])for node in actual_sources)
            if output['score_error']:
                reasons.append('original_quality_policy_fallback')
        inputs = dict(pending['inputs'], runtime_invocation_id=invocation['identity'])
        node = _node(root, 'spot_' + pending['kind'], symbol, inputs, output,
            _interval(pending['before']),
            dict(caller=_loaded(*pending['caller']), policy=_loaded(*pending['policy'])),
            dependencies=dependencies, reasons=reasons)
        root['computations'][(invocation['identity'], pending['kind'])] = node
    except Exception:
        _entry_loss(root,'spot_computation_source_or_value_unavailable')
    finally:
        call = pending.get('call')
        if call is not None:
            call['active'] = False
            if root.get('computation_calls', {}).get(threading.get_ident()) is call:
                root['computation_calls'].pop(threading.get_ident())
        del frame


def record_trend_size(pending, host, symbol, vt_on, coin_vol, median, raw_multiplier):
    if pending is None:
        return
    root = pending['root']
    frame = inspect.currentframe().f_back
    try:
        loaded = _trend_after(pending, host, frame)
        if (frame.f_locals.get('raw_size_multiplier') != raw_multiplier
                or frame.f_locals.get('vt_on') is not vt_on):
            raise ValueError('actual original size policy return required')
        basket = root.get('basket')
        coin = root.get('vols', {}).get(symbol)
        dependencies = []
        reasons = []
        if not vt_on:
            reasons.append('trend_vol_target_disabled_raw_vol_unavailable')
        for node in (basket, coin):
            if node is not None:
                dependencies.append(dict(node_id=node['node_id'], node_sha256=node['node_sha256']))
                reasons.extend(node['reason_codes'])
            elif vt_on:
                reasons.append('trend_size_vol_dependency_unavailable')
        if coin is not None and coin['outputs']['realized_vol'] != coin_vol:
            raise ValueError('original size/coin-vol value differs')
        if basket is not None and basket['outputs']['basket_median_vol'] != median:
            raise ValueError('original size/basket median value differs')
        node = _node(root, 'trend_size', symbol + '/USDT',
            dict(vol_target_enabled=vt_on, coin_vol=coin_vol, basket_median_vol=median,
                lo=.33, hi=1., branch='original_multiplier' if vt_on else 'disabled_constant'),
            dict(size_multiplier=raw_multiplier), _interval(pending['before']), loaded,
            dependencies=dependencies, reasons=reasons)
        root.setdefault('sizes', {})[symbol] = node
    except Exception:
        root.setdefault('symbol_losses', {}).setdefault(symbol + '/USDT', set()).add('trend_size_source_or_value_unavailable')
    finally:
        del frame


def _static_policy(bot, nodes):
    """Real source/parameter policy; timestamps/values/EntryIDs are not cohort keys."""
    policies = []
    for node in nodes:
        inputs = node['inputs']
        if node['kind'] == 'spot_regime' and inputs.get('cache_hit') is True:
            # The dependency retains the original regime policy in the cohort.
            continue
        static = {}
        for name in ('timeframe','interval_ms','requested_limit','selection_policy',
                'trend_params','currently_held','lookback','return_policy','std_policy',
                'universe','selection_policy','vol_target_enabled','lo','hi','branch','cache_ttl_seconds'):
            if name in inputs:
                static[name] = deepcopy(inputs[name])
        if node['kind']=='spot_setup_history':static['min_sample']=inputs['min_sample']
        loaded = deepcopy(node['loaded_prepost'])
        transfer = loaded.get('recipient_transfer')
        if type(transfer) is dict:
            loaded['recipient_transfer'] = {key:value for key,value in transfer.items()
                if key in ('kind','outer_sha256','work_item_sha256','submit_sha256','future_result_sha256')}
        for call_key in ('native_call','native_ticker_call','native_daily_call'):
            native=loaded.get(call_key)
            if type(native)is dict:
                loaded[call_key]={key:native[key]for key in
                    ('method','venue','loaded_prepost','router_sources','effective_public_policy')if key in native}
                stable=native.get('base_sources',{})
                loaded[call_key]['source_closure']={key:value for key,value in stable.items()
                    if key.startswith('source.')or key in('fetch','fetch2','request','sign','handle_errors',
                        'calculate_rate_limiter_cost','parse_json','on_json_response','on_rest_response','throttle','fetch_time')}
        policies.append(dict(kind=node['kind'], loaded_prepost=loaded, static_inputs=static))
    unique = {digest(item):item for item in policies}
    return dict(schema_version=1, kind='original_spot_upstream_policy_v1', bot=bot,
        producers=[unique[key] for key in sorted(unique)],
        unknown_policy='local_missing_or_fallback_is_not_known_zero',
        confidence_policy='LOW_0_MEDIUM_05_HIGH_1_preserve_raw_enum',
        closed_window_policy='actual_original_return_and_selected_prefix_v1')


def build_feature_graph(host, feature):
    root = _SCAN.get()
    if root is None or root['host_id'] != id(host):
        return None
    from trading.original_spot_runtime_capture import _CURRENT
    invocation = _CURRENT.get()
    if (invocation is None or invocation['capture'].host is not host
            or feature['invocation_id'] != invocation['identity']):
        return None
    bot = feature['scope']['bot']
    symbol = feature['symbol']
    base = symbol.removesuffix('/USDT')
    reasons = set(root['losses']) | root.get('symbol_losses', {}).get(symbol, set())
    reasons.update(root.get('entry_losses', {}).get(invocation['identity'], set()))
    mapping = {}
    if bot == 'SPOT':
        selected = root['selected'].get(symbol, {})
        confidence = root['computations'].get((invocation['identity'], 'confidence'))
        quality = root['computations'].get((invocation['identity'], 'quality'))
        mapping = dict(score=quality, confidence=confidence, change_pct=selected.get('ticker'),
            rsi_15m=selected.get('15m'), rsi_1h=selected.get('1h'), rsi_4h=selected.get('4h'))
        if confidence is None:
            reasons.add('optional_llm_or_confidence_source_unresolved')
    else:
        daily_attempt=root.get('daily_attempts', {}).get(base)
        if daily_attempt is not None and daily_attempt['state'] != 'RECORDED':
            reasons.add(daily_attempt['reason_code'])
        mapping = dict(trend_votes=root.get('signals', {}).get(base),
            realized_vol=root.get('vols', {}).get(base), size_multiplier=root.get('sizes', {}).get(base))
    all_nodes = {node['node_id']:node for node in root['nodes']}
    all_nodes.update(root.get('external_nodes', {}))
    selected_nodes = {}
    dependencies = {}
    def visit(node):
        if node['node_id'] in selected_nodes:
            return
        selected_nodes[node['node_id']] = node
        reasons.update(node['reason_codes'])
        reasons.update(root.get('node_losses', {}).get(node['node_id'], set()))
        for point in node['interval'].values():
            if point['clock'].get('status') != 'known':
                reasons.add('producer_clock_unknown')
        for parent in node['dependencies']:
            value = all_nodes.get(parent['node_id'])
            if value is None or value['node_sha256'] != parent['node_sha256']:
                reasons.add('original_upstream_dependency_unavailable')
            else:
                visit(value)
    fields = {item['name']:item for item in feature['features']}
    for name in feature['feature_order']:
        node = mapping.get(name)
        dependencies[name] = []
        if node is None:
            reasons.add('required_feature_producer_unavailable')
            continue
        visit(node)
        dependencies[name].append(dict(node_id=node['node_id'], node_sha256=node['node_sha256']))
        output_key = {'change_pct':'change_pct', 'rsi_15m':'rsi','rsi_1h':'rsi','rsi_4h':'rsi',
            'confidence':'projected_scalar'}.get(name, name)
        if node['outputs'].get(output_key) != fields[name]['derived_scalar']:
            reasons.add('original_feature_producer_scalar_mismatch')
    nodes = [deepcopy(selected_nodes[key]) for key in sorted(selected_nodes)]
    refs = []
    for node in nodes:
        reference = root.get('refs', {}).get(node['node_id'])
        if reference is None:
            reasons.add('original_public_producer_receipt_unavailable')
        else:
            refs.append(deepcopy(reference))
    policy = _static_policy(bot, nodes)
    graph = dict(schema_version=1, kind='original_spot_upstream_graph_v1', bot=bot, scan_id=root['scan_id'],
        feature_schema=feature['feature_schema'], feature_order=feature['feature_order'],
        nodes=[public_node_link(node) for node in nodes], producer_refs=refs, feature_dependencies=dependencies,
        policy=policy, policy_sha256=digest(policy), complete=not reasons,
        reason_codes=sorted(reasons))
    graph['graph_sha256'] = digest(graph)
    validate_upstream_graph(graph)
    return graph

def _entry_loss(root, code):
    from trading.original_spot_runtime_capture import _CURRENT
    invocation = _CURRENT.get()
    if invocation is not None and root['host_id'] == id(invocation['capture'].host):
        root.setdefault('entry_losses', {}).setdefault(invocation['identity'], set()).add(code)


def discard_original_feature_computation(capture):
    """Metadata only; own failed entry cannot leave the next entry busy."""
    root = _SCAN.get()
    if root is None or root['host_id'] != id(capture.host):
        return
    call = root.get('computation_calls', {}).pop(threading.get_ident(), None)
    if call is not None:
        call['active'] = False

def _publish_node(root, node):
    if threading.get_ident() != root['parent_thread_id']:
        return None
    if root.get('refs', {}).get(node['node_id']) is not None:
        return root['refs'][node['node_id']]
    if not any(item is node for item in root['nodes']):
        raise ValueError('actual source-issued public node required')
    from trading.original_spot_runtime_capture import publish_original_spot_public_producer
    reference = publish_original_spot_public_producer(_current_host(root), root, node)
    if reference is not None:
        root.setdefault('refs', {})[node['node_id']] = reference
    return reference


def _current_service(host):
    """Only original issuer-thread state; nothing is copied to a Pool task."""
    from trading.original_trend_worker_capture import _WORKER
    worker = _WORKER.get()
    root = _SCAN.get()
    service = None if (worker is None or worker.get('host') is not host
        or worker.get('upstream_scope') is not root) else worker.get('service')
    if service is None and _original_main_scan_root(root):
        service=_MAIN_SCAN.get()['service']
    if service is None:
        from trading.original_spot_runtime_capture import _CURRENT
        invocation = _CURRENT.get()
        if (invocation is not None and invocation['capture'].host is host
                and invocation.get('upstream_scope') is root):
            service = getattr(invocation['capture'], '_upstream_service_owner', None)
    if service is None:
        return None
    from trading.original_spot_runtime_capture import _CURRENT
    current = _CURRENT.get()
    if current is not None and current['capture'].host is host:
        capture = current['capture']
        operation = service._operation
        from trading.native_finance_capture import _ACTIVE as finance_active
        from trading.original_spot_entry_capture import _ACTIVE as entry_active
        if (not capture._matches() or capture._upstream_service_owner is not service
                or operation is None or operation.feature_capture is not capture
                or finance_active.get() is not operation.finance_session
                or entry_active.get() is not operation.entry_session):
            return None
    from core.original_spot_capture_service import OriginalSpotCaptureService
    if type(service) is not OriginalSpotCaptureService or service.host is not host:
        return None
    service._host()
    return service


def validate_public_node(value):
    from trading.native_finance_receipt_contract import _shape, _hex, _text
    fields = ('schema_version', 'kind', 'node_id', 'symbol', 'inputs', 'outputs',
        'interval', 'loaded_prepost', 'dependencies', 'reason_codes',
        'source_authority_verified', 'account_truth_verified', 'node_sha256')
    _shape(value, fields)
    kinds = ('spot_ticker', 'spot_indicators_15m', 'spot_indicators_1h', 'spot_indicators_4h',
        'spot_confidence', 'spot_quality', 'spot_regime', 'spot_setup_history', 'trend_daily_source', 'trend_signal',
        'trend_realized_vol', 'trend_basket', 'trend_size')
    if type(value['schema_version']) is not int or value['schema_version'] != 1 or value['kind'] not in kinds:
        raise ValueError('closed original public producer kind required')
    _hex(value['node_id'], 32)
    _hex(value['node_sha256'])
    _text(value['symbol'], 64, nullable=True)
    if value['source_authority_verified'] is not False or value['account_truth_verified'] is not False:
        raise ValueError('public producer DATA cannot grant authority')
    for name in ('inputs', 'outputs', 'loaded_prepost'):
        if type(value[name]) is not dict:
            raise ValueError('closed producer object required')
    if type(value['dependencies']) is not list or len(value['dependencies']) > 128:
        raise ValueError('bounded actual producer dependencies required')
    for item in value['dependencies']:
        _shape(item, ('node_id', 'node_sha256'))
        _hex(item['node_id'], 32)
        _hex(item['node_sha256'])
    if type(value['reason_codes']) is not list or len(value['reason_codes']) > 64:
        raise ValueError('bounded producer reason codes required')
    for code in value['reason_codes']:
        _text(code, 128)
        if not code or any(not (c.isascii() and (c.islower() or c.isdigit() or c == '_')) for c in code):
            raise ValueError('primitive predefined producer reason required')
    _public_interval(value['interval'])
    _data(value['inputs']);_data(value['outputs']);_data(value['loaded_prepost'])
    _dependencies(value['dependencies'])
    _reason_codes(value['reason_codes'])
    if digest({key:item for key,item in value.items() if key != 'node_sha256'}) != value['node_sha256']:
        raise ValueError('original public producer digest differs')
    if len(canonical(value)) > _MAX_NODE_BYTES:
        raise ValueError('bounded original public producer required')
    return value


def _public_interval(value):
    from trading.native_finance_receipt_contract import _shape, _integer, _clock
    _shape(value, ('before', 'after'))
    for point in value.values():
        _shape(point, ('monotonic_ns', 'clock'))
        _integer(point['monotonic_ns'])
        _clock(point['clock'])
    if value['before']['monotonic_ns'] > value['after']['monotonic_ns']:
        raise ValueError('reversed original producer interval')
    return value


def validate_upstream_graph(value):
    from trading.native_finance_receipt_contract import _shape, _hex
    _shape(value, ('schema_version', 'kind', 'bot', 'scan_id', 'feature_schema', 'feature_order',
        'nodes', 'producer_refs', 'feature_dependencies', 'policy', 'policy_sha256',
        'complete', 'reason_codes', 'graph_sha256'))
    if (type(value['schema_version']) is not int or value['schema_version'] != 1
            or value['kind'] != 'original_spot_upstream_graph_v1'
            or type(value['complete']) is not bool):
        raise ValueError('closed original upstream graph required')
    _hex(value['scan_id'],32)
    from trading.original_spot_runtime_capture import _DOMAINS
    domain = _DOMAINS.get(value['bot'])
    if domain is None or value['feature_schema'] != domain[0] or value['feature_order'] != list(domain[1]):
        raise ValueError('closed original upstream feature domain required')
    if type(value['nodes']) is not list or len(value['nodes']) > _MAX_NODES:
        raise ValueError('bounded selected upstream graph required')
    for node in value['nodes']:
        _shape(node, ('schema_version','kind','producer_kind','node_id','node_sha256','symbol',
            'interval','dependencies','input_descriptor','reason_codes'))
        if node['schema_version'] != 1 or node['kind'] != 'original_spot_upstream_node_link_v1':
            raise ValueError('closed original producer link required')
        _hex(node['node_id'],32);_hex(node['node_sha256'])
        _public_interval(node['interval'])
    if len({node['node_id'] for node in value['nodes']}) != len(value['nodes']):
        raise ValueError('duplicate original upstream node')
    if type(value['producer_refs']) is not list or len(value['producer_refs']) > _MAX_NODES:
        raise ValueError('bounded actual upstream receipts required')
    for ref in value['producer_refs']:
        _shape(ref, ('node_id', 'node_sha256', 'record_id', 'observation_id', 'observation_sha256'))
        for name in ('node_id', 'record_id', 'observation_id'):
            _hex(ref[name], 32)
        for name in ('node_sha256', 'observation_sha256'):
            _hex(ref[name])
    if type(value['feature_dependencies']) is not dict or set(value['feature_dependencies']) != set(domain[1]):
        raise ValueError('exact original feature dependency order required')
    _hex(value['policy_sha256'])
    _hex(value['graph_sha256'])
    if digest(value['policy']) != value['policy_sha256']:
        raise ValueError('original upstream policy digest differs')
    if digest({key:item for key,item in value.items() if key != 'graph_sha256'}) != value['graph_sha256']:
        raise ValueError('original upstream graph digest differs')
    if value['complete'] and (value['reason_codes'] or any(node['reason_codes'] for node in value['nodes'])):
        raise ValueError('incomplete original upstream graph cannot claim complete')
    _closed_graph_links(value)
    if len(canonical(value)) > _MAX_GRAPH_BYTES:
        raise ValueError('bounded original upstream graph required')
    return value


_PUBLIC_KINDS = frozenset(('spot_ticker','spot_indicators_15m','spot_indicators_1h',
    'spot_indicators_4h','spot_confidence','spot_quality','spot_regime','spot_setup_history','trend_daily_source',
    'trend_signal','trend_realized_vol','trend_basket','trend_size'))


def _reason_codes(values):
    if type(values) is not list or len(values) > 64 or len(set(values)) != len(values):
        raise ValueError('bounded unique original reason codes required')
    for value in values:
        if (type(value) is not str or not 0 < len(value) <= 128
                or any(not(c.isascii() and (c.islower() or c.isdigit() or c == '_')) for c in value)):
            raise ValueError('primitive original producer reason required')


def _dependencies(values):
    from trading.native_finance_receipt_contract import _shape,_hex
    if type(values) is not list or len(values) > _MAX_NODES:
        raise ValueError('bounded producer dependency references required')
    ids=set()
    for value in values:
        _shape(value,('node_id','node_sha256'));_hex(value['node_id'],32);_hex(value['node_sha256'])
        if value['node_id'] in ids:
            raise ValueError('duplicate original dependency reference')
        ids.add(value['node_id'])


def _closed_graph_links(value):
    from trading.native_finance_receipt_contract import _shape,_text
    prefix='spot_' if value['bot']=='SPOT' else 'trend_'
    by_id={node['node_id']:node for node in value['nodes']}
    _reason_codes(value['reason_codes'])
    for node in value['nodes']:
        if type(node['schema_version']) is not int or node['producer_kind'] not in _PUBLIC_KINDS or not node['producer_kind'].startswith(prefix):
            raise ValueError('closed same-domain upstream node required')
        _text(node['symbol'],64,nullable=True)
        if type(node['input_descriptor']) is not dict:
            raise ValueError('closed DATA source descriptor required')
        _data(node['input_descriptor']);_dependencies(node['dependencies']);_reason_codes(node['reason_codes'])
        for parent in node['dependencies']:
            actual=by_id.get(parent['node_id'])
            if actual is None:
                if 'original_upstream_dependency_unavailable' not in value['reason_codes']:
                    raise ValueError('missing graph dependency must remain unknown')
            elif actual['node_sha256']!=parent['node_sha256']:
                raise ValueError('graph dependency digest differs')
    visited=set();visiting=set()
    def visit(node_id):
        if node_id in visiting:raise ValueError('cyclic original upstream dependency')
        if node_id in visited:return
        visiting.add(node_id)
        for dep in by_id[node_id]['dependencies']:
            if dep['node_id'] in by_id:visit(dep['node_id'])
        visiting.remove(node_id);visited.add(node_id)
    for node_id in by_id:visit(node_id)
    receipts={}
    for ref in value['producer_refs']:
        node=by_id.get(ref['node_id'])
        if ref['node_id'] in receipts or node is None or node['node_sha256']!=ref['node_sha256']:
            raise ValueError('exact unique original producer reference required')
        receipts[ref['node_id']]=ref
    expected={'score':'spot_quality','confidence':'spot_confidence','change_pct':'spot_ticker',
        'rsi_15m':'spot_indicators_15m','rsi_1h':'spot_indicators_1h','rsi_4h':'spot_indicators_4h',
        'trend_votes':'trend_signal','realized_vol':'trend_realized_vol','size_multiplier':'trend_size'}
    symbols=set()
    for name,deps in value['feature_dependencies'].items():
        _dependencies(deps)
        if len(deps)>1:raise ValueError('one actual direct feature producer required')
        for dep in deps:
            node=by_id.get(dep['node_id'])
            if node is None or node['node_sha256']!=dep['node_sha256'] or node['producer_kind']!=expected[name] or node['symbol'] is None:
                raise ValueError('actual feature producer kind/reference differs')
            symbols.add(node['symbol'])
    if len(symbols)>1:raise ValueError('feature vector symbols differ')
    policy=value['policy']
    _shape(policy,('schema_version','kind','bot','producers','unknown_policy','confidence_policy','closed_window_policy'))
    if type(policy['schema_version']) is not int or policy['schema_version']!=1 or policy['kind']!='original_spot_upstream_policy_v1' or policy['bot']!=value['bot']:
        raise ValueError('closed same-domain source cohort required')
    if type(policy['producers']) is not list or len(policy['producers'])>_MAX_NODES:
        raise ValueError('bounded static producer policy required')
    for producer in policy['producers']:
        _shape(producer,('kind','loaded_prepost','static_inputs'))
        if producer['kind'] not in _PUBLIC_KINDS or not producer['kind'].startswith(prefix):
            raise ValueError('source policy producer domain differs')
        _data(producer)
    if value['complete']:
        if (not by_id or set(receipts)!=set(by_id) or any(not deps for deps in value['feature_dependencies'].values())
                or any(point['clock'].get('status')!='known' for node in by_id.values() for point in node['interval'].values())):
            raise ValueError('complete graph requires all local sources/references and clocks')

def _original_raw_member(trace, value):
    stack = [item['value'] for item in trace.get('raw_responses', ())]
    seen = 0
    while stack and seen < 50_000:
        item = stack.pop()
        seen += 1
        if item is value:
            return True
        if type(item) is list:
            stack.extend(item)
        elif type(item) is dict:
            stack.extend(item.values())
    return False


def _actual_native_rows(trace, bars):
    if type(bars) is not list or len(bars) > 1000:
        raise ValueError('bounded actual unified OHLCV list required')
    pairs = trace.get('parsed_rows', ())
    selected = []
    for bar in bars:
        matches = [pair for pair in pairs if pair['parsed'] is bar]
        if len(matches) != 1 or not _original_raw_member(trace, matches[0]['raw']):
            raise ValueError('exact original native/unified row identity required')
        selected.append(dict(native=matches[0]['raw'], unified=bar,
            native_volume_index=matches[0]['native_volume_index']))
    return _data(selected)



def _native_json_integer(value, mode):
    """Temporary lossless SDK-input validation; never rewrite native DATA."""
    if mode not in ('quoted_numeric_strings','native_json_integers'):
        return None
    if type(value) is int:
        return value if 0 <= value < 2**63 else None
    if mode != 'quoted_numeric_strings' or type(value) is not str:
        return None
    if (not 1 <= len(value) <= 19 or not value.isascii()
            or any(char < '0' or char > '9' for char in value)
            or len(value) > 1 and value[0] == '0'):
        return None
    integer = int(value)
    return integer if integer < 2**63 else None



def _json_decoder_dispatch_sources():
    """One closed stdlib class; surrogates compare CODE only, never defaults."""
    from trading.native_training_qualification import _origin
    from trading.loaded_code_identity import freeze_function
    from pathlib import Path
    from types import CodeType, FunctionType
    compiled={}
    ctor,ctor_binding=_origin('json.decoder','JSONDecoder.__init__',compiled=compiled)
    raw,raw_binding=_origin('json.decoder','JSONDecoder.raw_decode',compiled=compiled)
    namespace=ctor.__globals__;cls=namespace.get('JSONDecoder');module=sys.modules.get('json')
    if(type(cls)is not type or cls.__module__!='json.decoder' or cls.__qualname__!='JSONDecoder'
            or cls.__bases__!=(object,)or vars(cls).get('__init__')is not ctor
            or vars(cls).get('raw_decode')is not raw or vars(module).get('JSONDecoder')is not cls
            or inspect.getattr_static(cls,'__new__')is not object.__new__
            or inspect.getattr_static(cls,'__getattribute__')is not object.__getattribute__):
        raise ValueError('original closed JSONDecoder class required')
    decode=vars(cls).get('decode')
    if(type(decode)is not FunctionType or decode.__module__!='json.decoder'
            or decode.__qualname__!='JSONDecoder.decode' or decode.__globals__ is not namespace
            or decode.__kwdefaults__ is not None):
        raise ValueError('original JSONDecoder decode role required')
    pending=list(compiled.values());matches=[]
    while pending:
        code=pending.pop()
        if code.co_qualname=='JSONDecoder.decode':matches.append(code)
        pending.extend(value for value in code.co_consts if type(value)is CodeType)
    if len(matches)!=1:raise ValueError('one original decode source body required')
    # Neither surrogate is invoked. Unsupported native regex defaults are
    # omitted ONLY for codehash comparison and checked separately below.
    actual_code=freeze_function(FunctionType(decode.__code__,namespace,'decode')).manifest['code_sha256']
    source_code=freeze_function(FunctionType(matches[0],namespace,'decode')).manifest['code_sha256']
    whitespace=namespace.get('WHITESPACE');defaults=decode.__defaults__
    if(actual_code!=source_code or type(defaults)is not tuple or len(defaults)!=1
            or type(whitespace).__module__!='re' or type(whitespace).__name__!='Pattern'
            or whitespace.pattern!=r'[ \t\n\r]*'or whitespace.flags!=120
            or getattr(defaults[0],'__self__',None)is not whitespace
            or getattr(defaults[0],'__name__',None)!='match'):
        raise ValueError('original decode code and native whitespace default required')
    scanner=namespace.get('scanner');native=sys.modules.get('_json')
    factory=None if native is None else vars(native).get('make_scanner')
    if (scanner is not sys.modules.get('json.scanner') or type(factory)is not type
            or factory.__module__!='_json' or factory.__name__!='Scanner'
            or vars(scanner).get('make_scanner')is not factory or vars(scanner).get('c_make_scanner')is not factory):
        raise ValueError('original native scanner factory required')
    default_decoder=vars(module).get('_default_decoder')
    default_scan=vars(default_decoder).get('scan_once')if type(default_decoder)is cls else None
    if type(default_scan)is not factory:raise ValueError('original default native scanner required')
    return dict(cls=cls,default_decoder=default_decoder,whitespace=whitespace,
        scanner_module=scanner,native_scanner_module=native,scanner_factory=factory,
        scanner_new=inspect.getattr_static(factory,'__new__'),scanner_call=inspect.getattr_static(factory,'__call__'),
        decoder_new=inspect.getattr_static(cls,'__new__'),decoder_getattribute=inspect.getattr_static(cls,'__getattribute__'),
        default_scan_once=default_scan,
        whitespace_match=defaults[0],decode_defaults=defaults,decode_code_sha256=actual_code,
        functions=dict(ctor=(ctor,ctor.__code__,ctor.__globals__),
            decode_value=(decode,decode.__code__,decode.__globals__),
            raw_decode=(raw,raw.__code__,raw.__globals__)),
        profiles=dict(ctor=_loaded(ctor,ctor_binding),raw_decode=_loaded(raw,raw_binding)))



def _native_json_scanner_current(dispatch, instance, expected=None):
    """Native callable identity/type only; neither C-code nor wire provenance."""
    cls=dispatch['cls'];factory=dispatch['scanner_factory'];scanner=dispatch['scanner_module']
    native=dispatch['native_scanner_module']
    if (type(cls)is not type or cls.__module__!='json.decoder' or cls.__qualname__!='JSONDecoder'
            or cls.__bases__!=(object,)or type(instance)is not cls or sys.modules.get('json.scanner')is not scanner
            or sys.modules.get('_json')is not native or vars(native).get('make_scanner')is not factory
            or vars(scanner).get('make_scanner')is not factory or vars(scanner).get('c_make_scanner')is not factory
            or dispatch['functions']['ctor'][2].get('scanner')is not scanner
            or inspect.getattr_static(factory,'__new__')is not dispatch['scanner_new']
            or inspect.getattr_static(factory,'__call__')is not dispatch['scanner_call']
            or inspect.getattr_static(cls,'__new__')is not dispatch['decoder_new']or dispatch['decoder_new']is not object.__new__
            or inspect.getattr_static(cls,'__getattribute__')is not dispatch['decoder_getattribute']
            or dispatch['decoder_getattribute']is not object.__getattribute__):
        return False
    actual=vars(instance).get('scan_once')
    return type(actual)is factory and(expected is None or actual is expected)

def _json_decoder_snapshot(receiver, heads):
    """Own native receiver and already bound actual Python roles, no I/O."""
    valid = True
    for function, code, namespace in heads['functions'].values():
        valid = valid and function.__code__ is code and function.__globals__ is namespace
    decoder, _, namespace = heads['functions']['decoder']
    parser = heads['functions']['parser'][0]
    loads, _, loads_globals = heads['functions']['loads']
    module = heads['json_module']
    actual = getattr(receiver, 'on_json_response', None)
    parse = getattr(receiver, 'parse_json', None)
    valid = valid and (type(actual) is MethodType and actual.__self__ is receiver
        and actual.__func__ is decoder and type(parse) is MethodType
        and parse.__self__ is receiver and parse.__func__ is parser
        and sys.modules.get('json') is module and namespace.get('json') is module
        and vars(module) is loads_globals and vars(module).get('loads') is loads)
    builtins = namespace.get('__builtins__')
    native_str = type('')
    str_alias = (builtins.get('str') if type(builtins) is dict
        else getattr(builtins, 'str', None))
    valid = valid and namespace.get('str', str_alias) is native_str
    dispatch=heads['dispatch'];cls=dispatch['cls'];decode=heads['functions']['decode_value'][0]
    valid=valid and (vars(module).get('JSONDecoder')is cls and dispatch['functions']['ctor'][2].get('JSONDecoder')is cls
        and vars(cls).get('__init__')is heads['functions']['ctor'][0]
        and vars(cls).get('decode')is decode and vars(cls).get('raw_decode')is heads['functions']['raw_decode'][0]
        and decode.__defaults__ is dispatch['decode_defaults']and decode.__defaults__[0]is dispatch['whitespace_match']
        and decode.__globals__.get('WHITESPACE')is dispatch['whitespace']
        and dispatch['whitespace'].pattern==r'[ \t\n\r]*'and dispatch['whitespace'].flags==120
        and heads['functions']['scanner'][0](dispatch,dispatch['default_decoder'],dispatch['default_scan_once']))

    quote = inspect.getattr_static(receiver, 'quoteJsonNumbers', None)
    orjson_none = namespace.get('orjson', object()) is None
    valid = valid and type(quote) is bool and orjson_none
    mode = ('quoted_numeric_strings' if quote is True else 'native_json_integers') if valid else 'unknown'
    return dict(valid=bool(valid), mode=mode,
        quote_json_numbers=quote if type(quote) is bool else None,
        orjson_is_none=orjson_none)


def _native_json_event(call, frame, tag, event, result=None):
    """Actual loads -> decoder -> parse_json -> fetch join in the existing own tool."""
    heads = call['decoder_heads']; functions = heads['functions']
    snapshot = functions['snapshot'][0]; data = functions['data'][0]
    receiver = None
    if tag in ('native_json_ctor','native_json_decode_value','native_json_raw_decode'):
        parent=frame.f_back
        if parent is None:return
        record=(call['dispatch_frames'].get(id(parent))if tag=='native_json_raw_decode'
            else call['loads_frames'].get(id(parent)))
        if record is None:return
        instance=frame.f_locals.get('self');dispatch=heads['dispatch']
        if type(instance)is not dispatch['cls']:
            record['invalid']=True;return
        decoder_receiver=record['receiver']
        if snapshot(decoder_receiver,heads)!=record['pre']:record['invalid']=True
        if tag=='native_json_ctor':
            if event=='start':
                record['ctor_calls']+=1;record['created_instance']=instance
                if (parent.f_code is not functions['loads'][1]or parent.f_globals is not functions['loads'][2]
                        or parent.f_locals.get('cls')is not dispatch['cls']
                        or frame.f_locals.get('parse_int')is not type('')
                        or frame.f_locals.get('parse_float')is not type('')
                        or frame.f_locals.get('strict')is not True
                        or any(frame.f_locals.get(key)is not None for key in('object_hook','object_pairs_hook','parse_constant'))):
                    record['invalid']=True
            else:
                record['ctor_returns']+=1
                if (result is not None or instance is not record.get('created_instance')
                        or not functions['scanner'][0](dispatch,instance)):record['invalid']=True
                record['scan_once']=vars(instance).get('scan_once')
        elif tag=='native_json_decode_value':
            if event=='start':
                record['decode_calls']+=1;record['decode_instance']=instance
                quoted=record['pre']['mode']=='quoted_numeric_strings'
                if not quoted:record['scan_once']=dispatch['default_scan_once']
                if not functions['scanner'][0](dispatch,instance,record.get('scan_once')):record['invalid']=True
                if (parent.f_code is not functions['loads'][1]or parent.f_globals is not functions['loads'][2]
                        or frame.f_locals.get('s')is not record['input']
                        or frame.f_locals.get('_w')is not dispatch['whitespace_match']
                        or quoted and(instance is not record.get('created_instance')or record['ctor_calls']!=record['ctor_returns']or record['ctor_calls']!=1)
                        or not quoted and(instance is not dispatch['default_decoder']or record['ctor_calls']!=0)
                        or instance.parse_int is not(type('')if quoted else type(0))
                        or instance.parse_float is not(type('')if quoted else type(1.))
                        or instance.object_hook is not None or instance.object_pairs_hook is not None or instance.strict is not True):
                    record['invalid']=True
                call['dispatch_frames'][id(frame)]=record
            else:
                own=call['dispatch_frames'].pop(id(frame),None);record['decode_returns']+=1
                if (own is not record or result is not record.get('raw_value')
                        or not functions['scanner'][0](dispatch,instance,record.get('scan_once'))):record['invalid']=True
                record['decode_value']=result
        elif event=='start':
            record['raw_calls']+=1
            if not functions['scanner'][0](dispatch,instance,record.get('scan_once')):record['invalid']=True
            if (parent.f_code is not functions['decode_value'][1]or parent.f_globals is not functions['decode_value'][2]
                    or instance is not record.get('decode_instance')or frame.f_locals.get('s')is not record['input']
                    or type(frame.f_locals.get('idx'))is not int or frame.f_locals['idx']<0):record['invalid']=True
        else:
            record['raw_returns']+=1
            if not functions['scanner'][0](dispatch,instance,record.get('scan_once')):record['invalid']=True
            if type(result)is not tuple or len(result)!=2 or type(result[1])is not int:record['invalid']=True
            else:record['raw_value']=result[0]
        return
    if tag == 'native_json_decode':
        parser = frame.f_back; fetch = None if parser is None else parser.f_back
        if (parser is None or fetch is None or parser.f_code is not functions['parser'][1]
                or parser.f_globals is not functions['parser'][2]
                or fetch.f_code is not functions['fetch'][1] or fetch.f_globals is not functions['fetch'][2]
                or id(fetch) not in call['raw_frames']):
            return
        receiver = frame.f_locals.get('self')
        if (id(receiver) != call['receiver_id'] or parser.f_locals.get('self') is not receiver
                or fetch.f_locals.get('self') is not receiver):
            call['decoder_invalid'] = True; return
        if event == 'start':
            if len(call['decoder_frames']) >= 8:
                call['decoder_invalid'] = True; return
            call['decoder_frames'][id(frame)] = dict(fetch_id=id(fetch), pre=snapshot(receiver,heads),
                loads_calls=0, loads_returns=0, invalid=False, value=None, snapshot=None,receiver=receiver,
                ctor_calls=0,ctor_returns=0,decode_calls=0,decode_returns=0,raw_calls=0,raw_returns=0)
        else:
            record = call['decoder_frames'].pop(id(frame),None)
            if record is None:
                call['decoder_invalid'] = True; return
            record['post'] = snapshot(receiver,heads)
            record['decoder_join'] = (record['loads_calls'] == record['loads_returns'] == 1
                and record['value'] is result and data(result) == record['snapshot'])
            if len(call['decoder_records']) >= 8:
                call['decoder_invalid'] = True;return
            call['decoder_records'].append(record)
        return
    decoder = frame.f_back
    if (decoder is None or decoder.f_code is not functions['decoder'][1]
            or decoder.f_globals is not functions['decoder'][2]):
        return
    record = call['decoder_frames'].get(id(decoder))
    if record is None:return
    receiver = decoder.f_locals.get('self')
    if id(receiver) != call['receiver_id']:
        record['invalid'] = True; return
    actual = snapshot(receiver,heads)
    if event == 'start':
        record['loads_calls'] += 1;record['at_loads'] = actual;record['input']=frame.f_locals.get('s')
        mode = actual['mode']; wanted = type('') if mode == 'quoted_numeric_strings' else None
        if (not actual['valid'] or actual != record['pre']
                or frame.f_locals.get('s') is not decoder.f_locals.get('response_body')
                or frame.f_locals.get('parse_int') is not wanted
                or frame.f_locals.get('parse_float') is not wanted
                or any(frame.f_locals.get(key) is not None for key in
                    ('cls','object_hook','parse_constant','object_pairs_hook'))
                or frame.f_locals.get('kw') != {}):
            record['invalid'] = True
        if len(call['loads_frames']) >= 8:
            record['invalid'] = True;return
        call['loads_frames'][id(frame)] = record
    else:
        own = call['loads_frames'].pop(id(frame),None)
        if own is not record:
            record['invalid'] = True;return
        record['loads_returns'] += 1
        if(actual != record.get('at_loads')or result is not record.get('decode_value')
                or record['decode_calls']!=record['decode_returns']or record['decode_calls']!=1
                or record['raw_calls']!=record['raw_returns']or record['raw_calls']!=1):record['invalid'] = True
        record['value'] = result;record['snapshot'] = data(result)


def _native_json_policy(call):
    """Serialize DATA evidence only, never a caller-supplied allow-string flag."""
    heads=call.get('decoder_heads');records=call.get('decoder_records',())
    before=call.get('decoder_pre');after=call.get('decoder_post')
    valid=(heads is not None and not call.get('decoder_invalid') and type(before) is dict
        and before == after and before.get('valid') is True and not call.get('decoder_frames')
        and not call.get('loads_frames')and not call.get('dispatch_frames') and 0 < len(records) == len(call['raw_responses']) <= 8)
    mode=before.get('mode') if type(before) is dict else 'unknown'
    if valid:
        data=heads['functions']['data'][0]
        for record in records:
            valid=valid and (not record['invalid'] and record.get('decoder_join') is True
                and record['pre'] == record.get('post') == record.get('at_loads') == before
                and record['loads_calls'] == record['loads_returns'] == 1)
        for raw in call['raw_responses']:
            matches=[record for record in records if record['fetch_id'] == raw['fetch_id']
                and record['value'] is raw['value']]
            valid=valid and len(matches) == 1 and data(raw['value']) == matches[0]['snapshot']
    return dict(kind='original_ccxt_decoded_json_numeric_policy_v1',
        mode=mode if valid else 'unknown', actual_decoder_calls=len(records),
        actual_json_loads_calls=sum(record['loads_calls'] for record in records),
        original_receiver_code_globals_alias_prepost=bool(valid),
        original_decode_loads_fetch_return_snapshot_join=bool(valid),
        quote_json_numbers=None if before is None else before['quote_json_numbers'],
        orjson_is_none=False if before is None else before['orjson_is_none'],
        loaded_prepost={} if heads is None else heads['profiles'],
        input_scope='original_SDK_decoded_inputs_only',
        wire_scalar_type_verified=False, wire_integer_token_verified=False)


def _native_json_mode(policy):
    if (type(policy) is not dict or policy.get('kind') != 'original_ccxt_decoded_json_numeric_policy_v1'
            or policy.get('original_receiver_code_globals_alias_prepost') is not True
            or policy.get('original_decode_loads_fetch_return_snapshot_join') is not True
            or policy.get('orjson_is_none') is not True
            or policy.get('wire_scalar_type_verified') is not False
            or policy.get('wire_integer_token_verified') is not False
            or policy.get('input_scope') != 'original_SDK_decoded_inputs_only'
            or type(policy.get('actual_decoder_calls')) is not int
            or not 1 <= policy['actual_decoder_calls'] <= 8
            or type(policy.get('actual_json_loads_calls')) is not int
            or policy['actual_json_loads_calls'] != policy['actual_decoder_calls']):
        return 'unknown'
    mode=policy.get('mode');quote=policy.get('quote_json_numbers')
    if mode == 'quoted_numeric_strings' and quote is True:return mode
    if mode == 'native_json_integers' and quote is False:return mode
    return 'unknown'


def _native_row_reasons(rows, policy=None, *, decoder_heads=None):
    """Native JSON remains raw; SDK coercion cannot certify invalid raw fields."""
    reasons=set();validators={}
    try:
        for key,name in(('mode','_native_json_mode'),('integer','_native_json_integer')):
            if decoder_heads is None:
                function,binding=_native(__name__,name)
                validators[key]=(function,function.__code__,function.__globals__)
            else:validators[key]=decoder_heads['functions'][key]
        def current():
            return all(function.__code__ is code and function.__globals__ is namespace
                and namespace.get(name)is function for (key,name),(function,code,namespace)in
                zip((('mode','_native_json_mode'),('integer','_native_json_integer')),validators.values(),strict=True))
        if not current():return ['native_json_decoder_policy_unknown']
    except(Exception):
        return ['native_json_decoder_policy_unknown']
    mode=validators['mode'][0](policy)
    if mode == 'unknown':reasons.add('native_json_decoder_policy_unknown')
    for item in rows:
        raw=item['native']
        if type(raw) is not list or len(raw)<7:
            reasons.add('native_ohlcv_close_time_unknown')
            continue
        opened=validators['integer'][0](raw[0],mode);closed=validators['integer'][0](raw[6],mode)
        unified=item['unified']
        if (opened is None or closed is None or closed < opened
                or type(unified) is not list or not unified or type(unified[0]) is not int
                or unified[0] != opened):
            reasons.add('native_ohlcv_time_type_or_order_unknown')
        for field in raw[1:6]:
            try:
                if type(field) not in (int,float,str) or type(field) is bool or not math.isfinite(float(field)):
                    raise ValueError('invalid native number')
            except (ValueError,TypeError,OverflowError):
                reasons.add('native_ohlcv_numeric_type_or_value_unknown')
    if not current():reasons.add('native_json_decoder_policy_unknown')
    return sorted(reasons)

def bind_original_pool_node_data(root, node, transfer):
    """Amend unsealed DATA only after the exact actual Future return join."""
    frame = inspect.currentframe().f_back
    try:
        function, binding = _native('trading.original_trend_worker_capture', 'consume_original_spot_pool_data')
        if (frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
                or frame.f_locals.get('roster') is not root or _SCAN.get() is not root
                or threading.get_ident() != root['parent_thread_id']
                or root.get('refs', {}).get(node['node_id']) is not None
                or not any(item is node for item in root['nodes'])):
            raise ValueError('actual original unsealed public transfer required')
        validate_public_node(node)
        node['loaded_prepost']['recipient_transfer'] = _data(transfer)
        node['node_sha256'] = digest({key:item for key,item in node.items() if key != 'node_sha256'})
        validate_public_node(node)
    finally:
        del frame


def public_node_link(node):
    """Pure bounded descriptor; original body lives in its own real receipt."""
    validate_public_node(node)
    keys = ('timeframe','interval_ms','requested_limit','last_closed','actual_closed_selection',
        'ticker_window_start_ms','ticker_window_end_ms','parser_now_ms','cache_hit',
        'cache_generation','cache_bucket','cache_created_monotonic','cache_use_age_seconds',
        'cache_expires_monotonic','cache_observed_monotonic_ns',
        'cache_ttl_seconds','source_node_ref','source_producer_ref','original_source_interval',
        'need','trend_params','currently_held','bars_required','lookback','return_policy',
        'std_policy','universe','members','selection_policy','vol_target_enabled','lo','hi',
        'branch','runtime_invocation_id')
    return dict(schema_version=1, kind='original_spot_upstream_node_link_v1',
        producer_kind=node['kind'], node_id=node['node_id'], node_sha256=node['node_sha256'],
        symbol=node['symbol'], interval=deepcopy(node['interval']),
        dependencies=deepcopy(node['dependencies']),
        input_descriptor={key:deepcopy(node['inputs'][key]) for key in keys if key in node['inputs']},
        reason_codes=list(node['reason_codes']))

def _current_host(root):
    if _SCAN.get() is not root or threading.get_ident() != root['parent_thread_id']:
        return None
    from trading.original_trend_worker_capture import _WORKER
    worker = _WORKER.get()
    if worker is not None and worker.get('upstream_scope') is root:
        host = worker.get('host')
        return host if id(host) == root['host_id'] else None
    if _original_main_scan_root(root):return _MAIN_SCAN.get()['host']
    from trading.original_spot_runtime_capture import _CURRENT
    invocation = _CURRENT.get()
    if invocation is not None and invocation.get('upstream_scope') is root:
        host = invocation['capture'].host
        return host if id(host) == root['host_id'] else None
    return None


def public_value_sha256(value):
    """Pure public DATA digest with explicit nonfinite tags, never authority."""
    return digest(_data(value))


def _daily_attempt_failure(pending,code):
    pending['losses'].add(code)
    root=pending['root'];symbol=pending['symbol'];attempt=pending['attempt']
    if root.get('daily_attempts', {}).get(symbol) is attempt:
        root.get('daily', {}).pop(symbol,None)
        attempt.update(state='UNREADY',reason_code=code,node_ref=None)


_LATE_GLOBAL_SCOPE_FAILURES=frozenset((
    'public_venue_profile_unavailable','public_method_alias_changed',
    'native_public_parser_source_changed','own_public_monitor_unavailable',
    'public_source_changed','public_validator_source_changed',
    'public_monitor_cleanup_incomplete','public_scan_monitor_setup_unavailable',
    'public_scan_monitor_cleanup_unavailable','public_call_control_unavailable'))


def _finalize_original_upstream_scope(root):
    """Quarantine later scope failures; never rewrite earlier facts or ACKs.

    Pre-entry M2 consumes its already closed source calls/writer/PREPOST proof.
    It cannot wait for this enclosing pass (its own call would deadlock).
    Full offline/native acceptance additionally checks the genuine own service
    health and original worker ClosedAudit, including these later failures.
    """
    if root.get('late_failures_reported'):
        return
    codes=root['losses'].intersection(_LATE_GLOBAL_SCOPE_FAILURES)
    if not codes:
        return
    root['late_failures_reported']=True
    primary=sys.exception()
    from trading.original_spot_runtime_capture import _CURRENT
    from trading.original_trend_worker_capture import _WORKER
    host=_current_host(root)
    invocation=_CURRENT.get()
    capture=None if invocation is None else invocation.get('capture')
    errors=[]
    # All mutations are negative health evidence in this source-own actor.
    # No host, service, opaque observation or monitoring handle enters root.
    try:
        if capture is not None and capture.host is host and capture._matches():
            capture.counts['failures']+=1
    except BaseException as error:
        errors.append(error)
    worker=_WORKER.get()
    try:
        if worker is not None:
            if (host is None or worker.get('host') is not host
                    or worker.get('thread') is not threading.current_thread()
                    or worker.get('upstream_scope') is not root
                    and (invocation is None or invocation.get('upstream_scope') is not root)):
                raise ValueError('own original upstream worker scope required')
            native,source=_native('trading.original_trend_worker_capture','_worker')
            frame=inspect.currentframe();found=False
            try:
                for _ in range(40):
                    if frame is None:break
                    if (frame.f_code is native.__code__ and frame.f_globals is native.__globals__
                            and frame.f_locals.get('state') is worker):
                        found=True;break
                    frame=frame.f_back
            finally:del frame
            if not found or not source.matches(native):
                raise ValueError('actual original worker source frame required')
            failure,failure_source=_native('trading.original_trend_worker_capture','_failure')
            failure(worker,ValueError('original_upstream_global_scope_unavailable'))
    except BaseException as error:
        errors.append(error)
    try:
        service=None if host is None else _current_service(host)
        if service is not None:
            service._host()
            service._failures+=1
    except BaseException as error:
        errors.append(error)
    if errors:
        root['losses'].add('upstream_failure_health_reporting_unavailable')
        for error in errors:
            if primary is not None:
                primary.add_note('Original upstream health reporting: ' + type(error).__name__)
        if primary is None:
            control=next((error for error in errors if not isinstance(error,Exception)),None)
            if control is not None:raise control


def _original_main_scan_root(root):
    slot=_MAIN_SCAN.get()
    return bool(type(root)is dict and slot is not None and root.get('main_scan_id')==slot['scan_id']
        and slot.get('root')is root and threading.current_thread()is threading.main_thread()
        and slot['service'].host is slot['host'] and root['host_id']==id(slot['host'])
        and root['parent_thread_id']==threading.get_ident()and slot['service'].scope==root['scope']
        and root['scope']['bot']=='SPOT'and root['scope']['mode']=='SIM')


def _original_spot_source_slot(root):
    if root is None or not root['active'] or _SCAN.get() is not root:
        return None
    if _original_main_scan_root(root):
        return _MAIN_SCAN.get()
    from trading.original_trend_worker_capture import _WORKER, DevSpotWorkerCaptureSettings

    worker = _WORKER.get()
    if (worker is None or worker.get('upstream_scope') is not root or worker['role'] != 'scan'
            or worker['thread'] is not threading.current_thread()
            or root['parent_thread_id'] != threading.get_ident()
            or root['host_id'] != id(worker['host']) or worker['host'].simulation is not True
            or type(worker['settings']) is not DevSpotWorkerCaptureSettings
            or worker['settings'].closed_source_audit is not True
            or worker['service'].scope != root['scope']
            or root['scope']['bot'] != 'SPOT' or root['scope']['mode'] != 'SIM'):
        return None
    return root.setdefault('worker_source_slot', {})


@contextmanager
def original_spot_main_scan_data(service,*,deadline):
    frame=inspect.currentframe().f_back.f_back
    try:
        _site(frame,'core.original_spot_capture_service','OriginalSpotCaptureService.invoke_scan',service)
        from core.original_spot_capture_service import OriginalSpotCaptureService
        if type(service)is not OriginalSpotCaptureService:raise ValueError('original Main service identity required')
        for name in ('_host','invoke_entry'):
            function,binding=_native('core.original_spot_capture_service','OriginalSpotCaptureService.'+name)
            method=getattr(service,name)
            if getattr(method,'__self__',None)is not service or getattr(method,'__func__',None)is not function:
                raise ValueError('original Main service primitive required')
        service._host()
        if (_MAIN_SCAN.get()is not None or _SCAN.get()is not None
                or threading.current_thread()is not threading.main_thread()
                or service.scope['bot']!='SPOT'or service.scope['mode']!='SIM'
                or type(deadline)not in(int,float)or not math.isfinite(deadline)or deadline<=time.monotonic()):
            raise ValueError('fresh original Main SPOT SIM scan DATA scope required')
    finally:del frame
    slot=dict(service=service,host=service.host,scan_id=uuid4().hex,root=None,deadline=deadline,operations=[])
    token=_MAIN_SCAN.set(slot)
    try:yield slot
    finally:_MAIN_SCAN.reset(token)


def invoke_original_spot_scan_entry(host,function,args):
    root=_SCAN.get()
    if not _original_main_scan_root(root):
        raise ValueError('actual Main SPOT scan recipient required')
    frame=inspect.currentframe().f_back
    try:
        _site(frame,'core.spot_bot_scan','ScanMixin._scan_tick',host)
        entry,binding=_native('core.spot_bot_scan','ScanMixin._try_open_trade')
        if (host is not _MAIN_SCAN.get()['host']or getattr(function,'__self__',None)is not host
                or getattr(function,'__func__',None)is not entry or type(args)is not tuple or len(args)!=3
                or args[0]is not frame.f_locals.get('r')or args[1]is not frame.f_locals.get('regime')
                or args[2]!=frame.f_locals.get('balance')or len(_MAIN_SCAN.get()['operations'])>=64):
            raise ValueError('actual original Main SPOT scan entry operands required')
        slot=_MAIN_SCAN.get();service=slot['service']
        with _original_spot_entry_source(slot, root, host, args, entry, binding):
            result,operation=service.invoke_entry(function,args=args,deadline=slot['deadline'])
            slot['operations'].append(operation)
            if not binding.matches(entry):raise ValueError('original Main SPOT entry changed')
            return result
    finally:del frame


@contextmanager
def _original_spot_entry_source(slot, root, host, args, entry, binding):
    matches = [row for row in root.get('original_regime_consumptions', ())
               if row['result'] is args[1] and row['raw'] == canonical(args[1])]
    if slot.get('entry_source') is not None:
        raise ValueError('one SPOT entry consumer generation required')
    source = dict(host=host, row=args[0], regime=args[1],
                  regime_source=matches[0] if len(matches) == 1 else None,
                  entry_function=entry, entry_binding=binding, history_request=None)
    slot['entry_source'] = source
    try:
        yield
    finally:
        slot.pop('quality_source', None)
        if slot.get('entry_source') is source:
            slot.pop('entry_source')


def prepare_original_spot_worker_entry_source(state, host, function, args, scan_frame):
    """Bind the consumed scan operands before entering the captured operation."""
    root = _SCAN.get()
    slot = _original_spot_source_slot(root)
    if slot is None:
        return None
    frame = inspect.currentframe().f_back
    try:
        _site(frame, 'trading.original_trend_worker_capture', '_invoke_spot')
        _site(scan_frame, 'core.spot_bot_scan', 'ScanMixin._scan_tick', host)
        entry, binding = _native('core.spot_bot_scan', 'ScanMixin._try_open_trade')
        if (frame.f_locals.get('state') is not state or frame.f_locals.get('function') is not function
                or state.get('upstream_scope') is not root or _current_host(root) is not host
                or getattr(function, '__self__', None) is not host
                or getattr(function, '__func__', None) is not entry or type(args) is not tuple or len(args) != 3
                or args[0] is not scan_frame.f_locals.get('r') or args[1] is not scan_frame.f_locals.get('regime')
                or args[2] != scan_frame.f_locals.get('balance')):
            raise ValueError('actual original SPOT worker scan entry operands required')
        return _original_spot_entry_source(slot, root, host, args, entry, binding)
    finally:
        del frame


def _original_spot_source_heads(roles):
    heads={role:_native(*role)for role in roles}
    for role,(function,binding)in heads.items():
        if function.__globals__.get(role[1])is not function or not binding.matches(function):
            raise ValueError('original source alias required')
    return heads


def _original_spot_source_post(heads):
    for role,(function,binding)in heads.items():
        current,post=_native(*role)
        if current is not function or not binding.matches(current):
            raise ValueError('original producer source changed')
    return {role[1]:_loaded(fn,binding)for role,(fn,binding)in heads.items()}


def begin_original_spot_regime(exchange):
    root=_SCAN.get()
    slot = _original_spot_source_slot(root)
    if slot is None:return None
    frame=inspect.currentframe().f_back
    try:
        _site(frame,'trading.market_filters','get_market_regime')
        service=_current_service(_current_host(root))
        if service is None or exchange is not service.host.ex:raise ValueError('actual original SPOT regime owner required')
        roles=tuple(('trading.market_filters',name)for name in('get_market_regime','get_fear_greed',
            '_closed_daily_bars','_cached_for_exchange','_cached','_cached_locked','_btc_symbol_for','_normalized_fear_greed'))
        heads=_original_spot_source_heads(roles)
        worker_service = service if slot is root.get('worker_source_slot') else None
        return dict(root=root,slot=slot,exchange=exchange,before=_sample(),heads=heads,worker_service=worker_service)
    except Exception:
        root['losses'].add('spot_regime_source_setup_unavailable');return None
    finally:del frame


@contextmanager
def observe_original_spot_regime_call(pending,exchange,method):
    if pending is None:yield None;return
    root=pending['root']
    with observe_public_call(root,exchange,method)as trace:yield trace


def record_original_spot_regime_fetch(pending,result):
    if pending is None:return
    root=pending['root'];frame=inspect.currentframe().f_back
    try:
        from types import CodeType
        parent=pending['heads'][('trading.market_filters','get_market_regime')][0]
        fetch=next(code for code in parent.__code__.co_consts if type(code)is CodeType and code.co_name=='fetch')
        local=frame.f_locals
        if(frame.f_code is not fetch or frame.f_globals is not parent.__globals__
                or local.get('original_spot_regime')is not pending or local.get('result')is not result
                or local.get('exchange')is not pending['exchange']or local.get('symbol')!='BTC/USDT'
                or type(result)is not dict or result.get('regime')not in('BULL','BEAR','NEUTRAL')):
            raise ValueError('actual original SPOT BTC regime production required')
        ticker=local['ticker_24h'];bars=local['bars'];closed=local['closed_bars']
        traces=(local['spot_ticker_trace'],local['spot_daily_trace'])
        for trace,value,method in zip(traces,(ticker,bars),('fetch_ticker','fetch_ohlcv'),strict=True):
            if(trace is None or trace.get('result')is not value or trace.get('facts')is None
                    or trace['facts']['method']!=method or trace['facts']['arguments'].get('symbol')!='BTC/USDT'
                    or trace['facts']['native_method_state']!='RETURNED' or not trace['facts']['raw_source_observed']):
                raise ValueError('actual original SPOT regime public operands required')
        info=ticker.get('info')
        if(type(info)is not dict or not _original_raw_member(traces[0],info)
                or len(closed)<8 or any(not any(row is actual for actual in bars)for row in closed)):
            raise ValueError('actual original SPOT ticker/closed daily provenance required')
        paired_rows=_actual_native_rows(traces[1],bars)
        raw_reasons=_native_row_reasons(paired_rows,traces[1]['facts']['effective_public_policy'].get('native_json_decoding'),
            decoder_heads=traces[1].get('decoder_heads'))
        if raw_reasons:raise ValueError('original SPOT regime candle representation unavailable')
        profiles=_original_spot_source_post(pending['heads'])
        fg_use=pending['slot'].get('fg_use')
        if fg_use is None or fg_use['value']!=local['fg']:
            raise ValueError('same scan original F&G read/cache generation required')
        if _original_spot_fg_cache(fg_use['cache'])is not fg_use['entry'] or canonical(_fg_entry_data(fg_use['entry']))!=fg_use['entry_bytes']:
            raise ValueError('original F&G cache generation changed')
        node=_node(root,'spot_regime','BTC/USDT',
            dict(ticker_percentage=ticker.get('percentage'),native_ticker_info={k:info.get(k)for k in('symbol','priceChangePercent','openTime','closeTime')},
                original_closed_daily_rows=closed[-8:],native_unified_daily_rows=paired_rows,fear_greed=local['fg'],
                original_fear_greed_read=fg_use['facts']),
            dict(regime=result['regime'],btc_change_pct=result['btc_24h'],btc_7d=result['btc_7d'],fear_greed=result['fear_greed']),
            _interval(pending['before']),dict(policy=profiles,native_ticker_call=traces[0]['facts'],native_daily_call=traces[1]['facts']))
        fresh=root.setdefault('original_regime_productions',[])
        if len(fresh)>=16:raise ValueError('bounded original SPOT regime generations required')
        fresh.append(dict(result=result,raw=canonical(result),node=node))
        _publish_node(root,node)
    except Exception:root['losses'].add('spot_regime_original_production_unavailable')
    finally:del frame


def _original_spot_regime_cache(exchange, result):
    from trading import market_filters

    cache = market_filters._lru
    entry = _original_spot_cache_entry(cache, f'regime@exchange:{id(exchange)}')
    if type(entry) is not dict or set(entry) != {'value', 'stale', 'expires', 'stale_until'}:
        raise ValueError('fresh original regime cache generation required')
    value = entry['value']
    expires = entry['expires']
    stale_until = entry['stale_until']
    ttl = market_filters.CACHE_TTL
    if (type(value) is not market_filters._ExchangeCachedValue or entry['stale'] is not value
            or value.exchange is not exchange or value.value is not result
            or any(type(item) not in (int, float) or not math.isfinite(item)
                   for item in (expires, stale_until, ttl))
            or not 0 < ttl or not time.monotonic() < expires <= stale_until):
        raise ValueError('original regime cache payload or expiry changed')
    return cache, entry, value, expires, stale_until, ttl


def _record_original_spot_regime_cache_hit(pending, result, prior, uses):
    root = pending['root']
    cache, entry, value, expires, stale_until, ttl = _original_spot_regime_cache(pending['exchange'], result)
    origin = prior['production']
    old_cache, old_entry, old_value, old_expires, old_stale_until, old_ttl = prior['cache']
    if (cache is not old_cache or entry is not old_entry or value is not old_value
            or (expires, stale_until, ttl) != (old_expires, old_stale_until, old_ttl)
            or origin['result'] is not result or origin['raw'] != canonical(result)
            or prior['owner_thread'] != threading.get_ident() or prior['pid'] != os.getpid()):
        raise ValueError('original regime cache lineage changed')
    if any(row['result'] is result and row['raw'] == origin['raw'] for row in uses):
        return
    source = origin['node']
    reference = prior['reference']
    observed = time.monotonic_ns()
    created = expires - ttl
    if not source['interval']['after']['monotonic_ns'] <= round(created * 1e9) <= observed < round(expires * 1e9):
        raise ValueError('original regime cache use outside its witnessed lifetime')
    source_link = dict(node_id=source['node_id'], node_sha256=source['node_sha256'])
    root.setdefault('external_nodes', {})[source['node_id']] = source
    root.setdefault('refs', {})[source['node_id']] = deepcopy(reference)
    node = _node(root, 'spot_regime', 'BTC/USDT',
                 dict(cache_hit=True, cache_created_monotonic=created, cache_ttl_seconds=ttl,
                      cache_expires_monotonic=expires, cache_observed_monotonic_ns=observed,
                      source_node_ref=source_link, source_producer_ref=deepcopy(reference)),
                 source['outputs'], _interval(pending['before']),
                 dict(policy=_original_spot_source_post(pending['heads'])), dependencies=(source_link,))
    uses.append(dict(result=result, raw=origin['raw'], node=node))


def consume_original_spot_regime(pending,result):
    if pending is None:return
    root=pending['root'];frame=inspect.currentframe().f_back
    try:
        _site(frame,'trading.market_filters','get_market_regime')
        if frame.f_locals.get('original_spot_regime')is not pending or frame.f_locals.get('result')is not result:
            raise ValueError('actual original SPOT regime consumption required')
        _original_spot_source_post(pending['heads'])
        matches=[row for row in root.get('original_regime_productions',())if row['result']is result and row['raw']==canonical(result)]
        uses=root.setdefault('original_regime_consumptions',[])
        service = pending['worker_service']
        if len(matches) == 1:
            production = matches[0]
            reference = root.get('refs', {}).get(production['node']['node_id'])
            if service is not None and reference is not None:
                try:
                    cache = _original_spot_regime_cache(pending['exchange'], result)
                except ValueError:
                    service._spot_regime_cache_lineage = None
                else:
                    service._spot_regime_cache_lineage = dict(cache=cache, production=production,
                        reference=deepcopy(reference), owner_thread=threading.get_ident(), pid=os.getpid())
            if not any(row is production for row in uses):
                uses.append(production)
        elif not matches and service is not None and getattr(service, '_spot_regime_cache_lineage', None) is not None:
            _record_original_spot_regime_cache_hit(pending, result, service._spot_regime_cache_lineage, uses)
        else:
            raise ValueError('same scan original SPOT regime production or witnessed worker cache required')
    except Exception:root['losses'].add('spot_regime_original_consumption_unavailable')
    finally:del frame


def begin_original_spot_history_read():
    root=_SCAN.get()
    slot = _original_spot_source_slot(root)
    if slot is None:return None
    frame=inspect.currentframe().f_back
    try:
        _site(frame,'core.database','get_historical_winrate_for_setup')
        roles=tuple(('core.database',name)for name in('get_historical_winrate_for_setup','_complete_trade_positions','get_connection','_validated_metric_bot_db'))
        request=slot.get('entry_source',{}).get('history_request')
        caller=frame.f_back
        if(request is None or caller is None or id(caller)!=request['consumer_frame_id']):
            raise ValueError('actual original history consumer request required')
        return dict(root=root,before=_sample(),heads=_original_spot_source_heads(roles),request=request)
    except Exception:root['losses'].add('spot_history_original_read_setup_unavailable');return None
    finally:del frame


def publish_original_spot_history_read(pending,result):
    if pending is None:return
    root=pending['root'];frame=inspect.currentframe().f_back
    try:
        import sqlite3
        _site(frame,'core.database','get_historical_winrate_for_setup')
        local=frame.f_locals;positions=local.get('positions')
        if(local.get('original_history_read')is not pending or local.get('result')is not result
                or type(local.get('original_history_connection'))is not sqlite3.Connection
                or type(positions)is not list or len(positions)>4096 or local.get('n')!=len(positions)
                or local.get('validated_bot')!=('SPOT (SIM)'if root['scope']['mode']=='SIM'else'SPOT')
                or type(result)is not dict or result.get('trade_count')!=len(positions)):
            raise ValueError('successful original same-domain SPOT history read required')
        profiles=_original_spot_source_post(pending['heads'])
        facts=dict(bot=local['validated_bot'],rsi_1h_bucket=local['rsi_1h_bucket'],change_pct_bucket=local['change_pct_bucket'],
            min_sample=local['min_sample'],direction=local['validated_direction'],position_count=len(positions),
            original_positions_sha256=digest(_data(positions)),read_succeeded=True)
        rows=root.setdefault('original_history_reads',[])
        if len(rows)>=64:raise ValueError('bounded original SPOT history reads required')
        rows.append(dict(result=result,raw=canonical(result),request=pending['request'],facts=facts,profiles=profiles,interval=_interval(pending['before'])))
    except Exception:root['losses'].add('spot_history_original_read_unavailable')
    finally:del frame


def record_original_spot_history_use(host,symbol,result):
    root=_SCAN.get()
    slot = _original_spot_source_slot(root)
    if slot is None:return
    frame=inspect.currentframe().f_back
    try:
        function,binding=_site(frame,'core.spot_bot_scan','ScanMixin._remember_spot_setup_history',host)
        from trading.original_spot_runtime_capture import _CURRENT
        invocation=_CURRENT.get();entry=slot.get('entry_source')
        request=None if entry is None else entry.get('history_request')
        full=str(symbol).upper()+'/USDT';uses=root.setdefault('original_history_uses',{})
        uses.pop(full,None)
        caller=frame.f_back
        if(invocation is None or request is None or request['invocation_id']!=invocation['identity']
                or caller is None or id(caller)!=request['consumer_frame_id']
                or caller.f_locals.get('hist')is not result or request['symbol']!=full):
            raise ValueError('actual original history query/consumer generation required')
        rows=[row for row in root.get('original_history_reads',())if row['request']is request
            and row['result']is result and row['raw']==canonical(result)]
        cache=getattr(host,'_spot_entry_quality_history',{})
        cached=cache.get(str(symbol).upper())
        if(len(rows)!=1 or root['host_id']!=id(host)or type(cached)is not dict or canonical(cached)!=canonical(result)):
            raise ValueError('actual original history result consumed by same SPOT owner required')
        row=rows[0]
        node=_node(root,'spot_setup_history',full,row['facts'],dict(result),row['interval'],
            dict(policy=row['profiles'],consumer=_loaded(function,binding)))
        uses[full]=dict(node=node,request=request,cached=cached,raw=canonical(cached))
        _publish_node(root,node)
    except Exception:root['losses'].add('spot_history_original_consumption_unavailable')
    finally:del frame


def _original_spot_cache_entry(cache, key):
    data,lock=_original_spot_fg_storage(cache)
    with lock:value=data.get(key)
    after=_original_spot_fg_storage(cache)
    if after[0]is not data or after[1]is not lock:
        raise ValueError('original F&G storage changed during read')
    return value


def _original_spot_fg_cache(cache):
    return _original_spot_cache_entry(cache, 'fear_greed')


def _fg_entry_data(entry):
    if (type(entry)is not dict or set(entry)!={'value','stale','expires','stale_until'}
            or type(entry['value'])is not int or not 0<=entry['value']<=100
            or entry['stale']!=entry['value']or any(type(entry[k])not in(int,float)
                or not math.isfinite(entry[k])for k in('expires','stale_until'))):
        raise ValueError('bounded original F&G cache generation required')
    return dict(entry)


def begin_original_spot_fear_greed():
    root=_SCAN.get()
    slot = _original_spot_source_slot(root)
    if slot is None:return None
    frame=inspect.currentframe().f_back
    try:
        _site(frame,'trading.market_filters','get_fear_greed')
        from trading import market_filters
        cache=market_filters._lru
        _original_spot_fg_cache(cache)
        roles=tuple(('trading.market_filters',n)for n in('get_fear_greed','_cached','_cached_locked','_cache_key_lock'))
        return dict(root=root,slot=slot,cache=cache,frame_id=id(frame),heads=_original_spot_source_heads(roles))
    except Exception:root['losses'].add('spot_fg_original_source_setup_unavailable');return None
    finally:del frame


def begin_original_spot_fg_read():
    root=_SCAN.get()
    slot = _original_spot_source_slot(root)
    if slot is None:return None
    frame=inspect.currentframe().f_back;cursor=None
    try:
        _site(frame,'core.database','get_cached_fear_greed')
        fg,fg_binding=_native('trading.market_filters','get_fear_greed')
        cursor=frame.f_back;outer=None
        for _ in range(32):
            if cursor is None:break
            if cursor.f_code is fg.__code__ and cursor.f_globals is fg.__globals__:outer=id(cursor);break
            cursor=cursor.f_back
        if outer is None or not fg_binding.matches(fg):raise ValueError('actual original F&G producer read required')
        heads=_original_spot_source_heads(tuple(('core.database',n)for n in('get_cached_fear_greed','get_connection','_utcnow')))
        return dict(root=root,slot=slot,frame_id=outer,heads=heads,before=_sample())
    except Exception:root['losses'].add('spot_fg_original_read_setup_unavailable');return None
    finally:del frame,cursor


def publish_original_spot_fg_read(pending,value):
    if pending is None:return
    root=pending['root'];frame=inspect.currentframe().f_back
    try:
        import sqlite3
        _site(frame,'core.database','get_cached_fear_greed')
        local=frame.f_locals
        if(local.get('original_spot_fg_read')is not pending or local.get('value')is not value
                or type(value)is not int or not 0<=value<=100 or local.get('max_age_sec')!=290
                or type(local.get('original_spot_fg_connection'))is not sqlite3.Connection
                or not 0<=local['age']<=290):raise ValueError('actual successful fresh original F&G DB read required')
        profiles=_original_spot_source_post(pending['heads'])
        rows=pending['slot'].setdefault('fg_reads',[])
        if len(rows)>=32:raise ValueError('bounded original F&G reads required')
        rows.append(dict(frame_id=pending['frame_id'],value=value,facts=dict(value=value,
            timestamp=str(local['row']['timestamp']),max_age_sec=290,read_succeeded=True,
            interval=_interval(pending['before']),loaded_prepost=profiles,native_external_feed_verified=False)))
    except Exception:root['losses'].add('spot_fg_original_read_unavailable')
    finally:del frame


def consume_original_spot_fear_greed(pending,value):
    if pending is None:return
    root=pending['root'];frame=inspect.currentframe().f_back
    try:
        _site(frame,'trading.market_filters','get_fear_greed')
        if id(frame)!=pending['frame_id']or frame.f_locals.get('original_spot_fg')is not pending:
            raise ValueError('actual original F&G return required')
        _original_spot_source_post(pending['heads'])
        entry=_original_spot_fg_cache(pending['cache']);entry_bytes=canonical(_fg_entry_data(entry))
        if entry['value']is not value or entry['expires']<=time.monotonic():
            raise ValueError('actual current original F&G cache value required')
        slot=pending['slot'];matches=[r for r in slot.get('fg_reads',())if r['frame_id']==id(frame)and r['value']==value]
        service = _current_service(_current_host(root)) if slot is root.get('worker_source_slot') else None
        if len(matches)==1:
            slot['fg_use']=dict(value=value,cache=pending['cache'],entry=entry,entry_bytes=entry_bytes,facts=matches[0]['facts'])
            if service is not None:
                service._spot_fg_cache_lineage = slot['fg_use']
        else:
            old=slot.get('fg_use')
            if old is None and service is not None:
                old = getattr(service, '_spot_fg_cache_lineage', None)
            if(old is None or old['cache']is not pending['cache']or old['entry']is not entry
                    or old['entry_bytes']!=entry_bytes or old['value']!=value):
                raise ValueError('original F&G cache generation has no matching read')
            slot['fg_use'] = old
    except Exception:root['losses'].add('spot_fg_original_consumption_unavailable')
    finally:del frame


def _original_spot_fg_storage(cache):
    from _thread import LockType
    from collections import OrderedDict
    from types import GetSetDescriptorType
    from trading import market_filters
    cls=type(cache)
    if(type(cls)is not type or cls is not market_filters._LRUCache or market_filters._lru is not cache
            or type.__getattribute__(cls,'__bases__')!=(object,)
            or type.__getattribute__(cls,'__mro__')!=(cls,object)):
        raise ValueError('original F&G cache class/basis required')
    declared=type.__getattribute__(cls,'__dict__')
    if(type.__getattribute__(cls,'__getattribute__')is not object.__getattribute__
            or '__getattr__'in declared or '_d'in declared or '_lock'in declared):
        raise ValueError('original F&G attribute dispatch/storage required')
    descriptor=declared.get('__dict__')
    if(type(descriptor)is not GetSetDescriptorType or descriptor.__objclass__ is not cls
            or descriptor.__name__!='__dict__'):
        raise ValueError('original F&G instance storage descriptor required')
    stored=descriptor.__get__(cache,cls)
    if type(stored)is not dict:raise ValueError('original F&G instance storage required')
    data=stored.get('_d');lock=stored.get('_lock')
    if type(data)is not OrderedDict or type(lock)is not LockType:
        raise ValueError('original F&G storage types required')
    for name in ('get','set'):
        function,binding=_native('trading.market_filters','_LRUCache.'+name)
        if type.__getattribute__(cls,name)is not function or not binding.matches(function):
            raise ValueError('original F&G cache source required')
    return data,lock


def begin_original_spot_history_consumer(host,symbol):
    root=_SCAN.get()
    slot = _original_spot_source_slot(root)
    if slot is None:return
    frame=inspect.currentframe().f_back
    try:
        _site(frame,'core.spot_bot_scan','ScanMixin._quality_filters',host)
        from trading.original_spot_runtime_capture import _CURRENT
        invocation=_CURRENT.get();entry=slot.get('entry_source')
        full=str(symbol).upper()+'/USDT'
        root.setdefault('original_history_uses',{}).pop(full,None)
        if(invocation is None or entry is None or entry['host']is not host
                or frame.f_locals.get('sym')!=symbol):
            raise ValueError('actual original entry history request required')
        entry['history_request']=dict(invocation_id=invocation['identity'],symbol=full,
            consumer_frame_id=id(frame),request_id=uuid4().hex)
    except Exception:
        if slot.get('entry_source')is not None:slot['entry_source']['history_request']=None
        root['losses'].add('spot_history_original_consumer_unavailable')
    finally:del frame


def _original_spot_quality_sources(root,frame):
    slot = _original_spot_source_slot(root)
    if slot is None:return None
    from trading.original_spot_runtime_capture import _CURRENT
    proof=slot.get('quality_source');entry=slot.get('entry_source');invocation=_CURRENT.get()
    if(proof is None or entry is None or proof['entry']is not entry or invocation is None
            or proof['invocation_id']!=invocation['identity']or id(frame)!=proof['frame_id']
            or frame.f_code is not proof['function'].__code__ or frame.f_globals is not proof['function'].__globals__
            or not proof['binding'].matches(proof['function'])):
        raise ValueError('actual original quality consumer frame required')
    local=frame.f_locals;parent=frame.f_back
    function=entry['entry_function']
    if(parent is None or parent.f_code is not function.__code__ or parent.f_globals is not function.__globals__
            or parent.f_locals.get('self')is not entry['host']or parent.f_locals.get('r')is not entry['row']
            or local.get('self')is not entry['host']or local.get('r')is not entry['row']
            or parent.f_locals.get('regime')is not entry['regime']or local.get('regime')is not entry['regime']
            or not entry['entry_binding'].matches(function)):
        raise ValueError('actual original entry operands consumed by quality required')
    regime=entry['regime_source'];full=str(local.get('sym')).upper()+'/USDT'
    history=root.get('original_history_uses',{}).get(full);request=entry.get('history_request')
    if(regime is None or regime['result']is not local['regime']or regime['raw']!=canonical(local['regime'])
            or history is None or history['request']is not request
            or request['invocation_id']!=invocation['identity']or history['cached']is not local.get('hist')
            or getattr(entry['host'],'_spot_entry_quality_history',{}).get(str(local['sym']).upper())is not history['cached']
            or history['raw']!=canonical(history['cached'])):
        raise ValueError('actual original regime/history generations consumed by quality required')
    return regime['node'],history['node']


def _spot_ticker_window(trace,info):
    """Own native return/decoder DATA only; no OHLCV policy or integer coercion."""
    if(type(trace)is not dict or type(info)is not dict or not _original_raw_member(trace,info)):
        return None,None
    facts=trace.get('facts')
    if(type(facts)is not dict or facts.get('method')not in('fetch_tickers','fetch_ticker')
            or facts.get('native_method_state')!='RETURNED'):
        return None,None
    mode=_native_json_mode(facts.get('effective_public_policy',{}).get('native_json_decoding'))
    start=_native_json_integer(info.get('openTime'),mode)
    end=_native_json_integer(info.get('closeTime'),mode)
    return(start,end)if start is not None and end is not None and 0<start<=end else(None,None)


def _spot_mechanical_explicit_body():
    """One body-only role, never a FrozenFunction/default qualification."""
    self_function,self_binding=_native(__name__,'_spot_mechanical_explicit_body')
    own=inspect.currentframe();primary=None
    try:
        if(own.f_code is not self_function.__code__ or own.f_globals is not self_function.__globals__
                or own.f_globals.get('_spot_mechanical_explicit_body') is not self_function):
            raise ValueError('actual original mechanical body factory required')
        from types import CodeType,FunctionType
        from trading.native_training_qualification import _origin
        from trading.loaded_code_identity import freeze_function
        from pathlib import Path
        compiled={}
        anchor,binding=_origin('trading.mechanical_entry_features','closed_daily_bars_at',compiled=compiled)
        namespace=anchor.__globals__;function=namespace.get('compute_mechanical_entry_features')
        if(type(function)is not FunctionType or function.__module__!='trading.mechanical_entry_features'
                or function.__qualname__!='compute_mechanical_entry_features' or function.__globals__ is not namespace
                or function.__closure__ or Path(function.__code__.co_filename).resolve(strict=True)!=Path(anchor.__code__.co_filename).resolve(strict=True)):
            raise ValueError('one original closed mechanical body required')
        pending=list(compiled.values());matches=[]
        while pending:
            code=pending.pop()
            if code.co_qualname=='compute_mechanical_entry_features':matches.append(code)
            pending.extend(v for v in code.co_consts if type(v)is CodeType)
        if len(matches)!=1:raise ValueError('one mechanical source body required')
        # Neither surrogate executes; only code_sha256 leaves this comparison.
        actual=freeze_function(FunctionType(function.__code__,namespace,function.__name__)).manifest['code_sha256']
        source=freeze_function(FunctionType(matches[0],namespace,function.__name__)).manifest['code_sha256']
        if actual!=source or not binding.matches(anchor):raise ValueError('original mechanical body/source changed')
        return function,dict(kind='original_spot_mechanical_explicit_operands_body_v1',code_sha256=actual,
            source_anchor_manifest_sha256=binding.sha256,explicit_parameters=['bars','last_index','rsi_fn','macd_signal_fn','atr_fn','ema_fn'],
            callable_default_authority_verified=False)
    except BaseException as error:primary=error;raise
    finally:
        del own
        try:
            current,current_binding=_native(__name__,'_spot_mechanical_explicit_body')
            if(current is not self_function or self_function.__globals__.get('_spot_mechanical_explicit_body') is not self_function
                    or not self_binding.matches(current) or current_binding.sha256!=self_binding.sha256):
                raise ValueError('original mechanical body factory source/alias changed')
        except BaseException as cleanup:
            if primary is None:raise
            primary.add_note('Mechanical factory POST: '+type(cleanup).__name__)


def _observe_spot_mechanical_call(call,frame,event,result=None):
    """DATA check at the real call/return, including all explicitly passed operands."""
    function=call['function'];compute,compute_binding=call['compute'];caller=frame.f_back
    if(frame.f_code is not call['code']or frame.f_globals is not call['namespace']
            or function.__code__ is not call['code']or function.__globals__ is not call['namespace']
            or caller is None or caller.f_code is not compute.__code__ or caller.f_globals is not compute.__globals__
            or not compute_binding.matches(compute)or frame.f_locals.get('bars')is not call['bars']
            or caller.f_locals.get('bars')is not call['bars']
            or frame.f_locals.get('last_index')!=call['last_index']or caller.f_locals.get('last_index')!=call['last_index']):
        raise ValueError('actual original mechanical caller/bars/index required')
    outer=caller.f_back;safe,safe_binding=call['caller']
    if(outer is None or outer.f_code is not safe.__code__ or outer.f_globals is not safe.__globals__
            or outer.f_locals.get('bars')is not call['bars']or outer.f_locals.get('last_closed')!=call['last_index']
            or not safe_binding.matches(safe)):
        raise ValueError('actual original validated indicator call required')
    for(alias,policy,binding),parameter in zip(call['policies'],('rsi_fn','macd_signal_fn','atr_fn','ema_fn'),strict=True):
        if(caller.f_globals.get(alias)is not policy or frame.f_locals.get(parameter)is not policy or not binding.matches(policy)):
            raise ValueError('actual explicitly passed original TA operand required')
    if event=='start':
        call['starts']+=1
        if call['starts']!=1:raise ValueError('one actual mechanical start required')
    elif event=='return':
        call['returns']+=1;call['result']=result
        if call['starts']!=call['returns']or call['returns']!=1:raise ValueError('one actual mechanical return required')
    else:raise ValueError('actual mechanical event required')
