"""Narrow FUTREND LIVE worker-client isolation; no accounting authority.

Use only on the existing reconcile thread. Collectors receive binding.client,
never the ThreadLocalExchange proxy. The binding retains object identities for
additional drift checks; original source/caller/leaf guards remain mandatory.
"""

from dataclasses import dataclass
import math
import threading
from types import MethodType


class WorkerClientUnavailable(RuntimeError):
    """Leave durable cash work pending; never substitute a numerical zero."""


@dataclass(frozen=True)
class _WorkerClientBinding:
    client: object
    wrapper: object
    session: object
    base_session: object
    symbol_full: str
    settings: tuple


def _finite(value, *, positive=False):
    try:
        valid = (type(value) in (int, float) and math.isfinite(value)
                 and (not positive or value > 0))
    except (ValueError, TypeError, OverflowError):
        valid = False
    if not valid:
        raise WorkerClientUnavailable("cash worker numeric policy unavailable")
    return value


def _policy_data(value, depth=0):
    """Compare plain configuration without formatting keys/credentials in errors."""
    if depth > 32:
        raise WorkerClientUnavailable("cash worker policy nesting unavailable")
    kind = type(value)
    if kind in (str, bool, type(None)):
        return kind.__name__, value
    if kind in (int, float):
        return kind.__name__, _finite(value)
    if kind in (list, tuple):
        return kind.__name__, tuple(_policy_data(item, depth + 1) for item in value)
    if kind is dict and all(type(key) is str for key in value):
        return "dict", tuple((key, _policy_data(value[key], depth + 1)) for key in sorted(value))
    raise WorkerClientUnavailable("cash worker policy shape unavailable")


def _settings(client):
    # _build_clone forces rate limiting on, copies timeout/options, but does not
    # copy custom rateLimit/tokenBucket policy. Differences must defer, not repair.
    if client.enableRateLimit is not True:
        raise WorkerClientUnavailable("cash worker rate limiter unavailable")
    rate = _finite(client.rateLimit, positive=True)
    timeout = _finite(client.timeout, positive=True)
    bucket = client.tokenBucket
    policy_keys = ("capacity", "cost", "delay", "refillRate", "algorithm", "windowSize", "rateLimit")
    if type(bucket) is not dict or any(key not in bucket for key in policy_keys):
        raise WorkerClientUnavailable("cash worker token policy unavailable")
    for key in ("capacity", "cost", "refillRate", "rateLimit"):
        _finite(bucket[key], positive=True)
    for key in ("delay", "windowSize"):
        if _finite(bucket[key]) < 0:
            raise WorkerClientUnavailable("cash worker token policy unavailable")
    if bucket["rateLimit"] != rate:
        raise WorkerClientUnavailable("cash worker rate policy is inconsistent")
    if (client.rateLimiterAlgorithm not in ("leakyBucket", "rollingWindow")
            or _finite(client.rollingWindowSize) < 0):
        raise WorkerClientUnavailable("cash worker limiter algorithm unavailable")
    options = client.options
    if type(options) is not dict:
        raise WorkerClientUnavailable("cash worker options unavailable")
    # Only this documented per-client clock state is excluded. Original clock
    # source provenance is still checked by its own source/transport contracts.
    # config.exchange_config.resync_time_difference and CCXT load_time_difference
    # update timeDifference independently for each client; it is not routing policy.
    _finite(options.get("timeDifference", 0))
    immutable_options = {key: value for key, value in options.items() if key != "timeDifference"}
    return _policy_data((rate, timeout, client.rateLimiterAlgorithm,
                         client.rollingWindowSize,
                         {key: bucket[key] for key in policy_keys}, immutable_options))


def _warm_market(client, symbol_full):
    from trading.native_training_qualification import _origin

    if type(symbol_full) is not str:
        raise WorkerClientUnavailable("cash worker symbol unavailable")
    # Native market performs a direct dictionary lookup for this exact symbol.
    # Native load_markets(reload=False) returns immediately with BOTH populated
    # indexes. Do not invoke load_markets, reconstruct indexes, or allow a patched
    # resolver to make collector market() secretly perform network I/O.
    compiled = {}
    for name in ("market", "load_markets"):
        bound = getattr(client, name, None)
        try:
            original, _ = _origin("ccxt.base.exchange", "Exchange." + name, compiled)
        except Exception as error:
            raise WorkerClientUnavailable("cash worker market source unavailable") from error
        if (type(bound) is not MethodType or bound.__self__ is not client
                or bound.__func__ is not original):
            raise WorkerClientUnavailable("cash worker market resolver unavailable")
    market = client.markets.get(symbol_full) if type(client.markets) is dict else None
    if (type(market) is not dict
            or market.get("symbol") != symbol_full or market.get("swap") is not True
            or market.get("contract") is not True or market.get("linear") is not True
            or market.get("inverse") is not False or market.get("quote") != "USDT"
            or market.get("settle") != "USDT" or type(market.get("id")) is not str
            or not market["id"] or type(client.markets_by_id) is not dict
            or type(client.symbols) is not list or symbol_full not in client.symbols
            or type(client.ids) is not list or market["id"] not in client.ids):
        raise WorkerClientUnavailable("cash worker warm market indexes unavailable")
    fields = ("id", "symbol", "base", "quote", "settle", "swap", "contract", "linear", "inverse")
    signature = _policy_data({key: market.get(key) for key in fields})
    indexed = client.markets_by_id.get(market["id"])
    if (type(indexed) is not list or sum(type(row) is dict and
            _policy_data({key: row.get(key) for key in fields}) == signature for row in indexed) != 1):
        raise WorkerClientUnavailable("cash worker reverse market index is inconsistent")
    if type(client.currencies) is not dict or type(client.currencies_by_id) is not dict:
        raise WorkerClientUnavailable("cash worker warm currencies unavailable")
    for code in (market.get("base"), market["quote"], market["settle"]):
        if type(code) is not str:
            raise WorkerClientUnavailable("cash worker currency code unavailable")
        currency = client.currencies.get(code)
        if (type(currency) is not dict or currency.get("code") != code
                or type(currency.get("id")) is not str
                or type(client.currencies_by_id.get(currency["id"])) is not dict
                or client.currencies_by_id[currency["id"]].get("code") != code):
            raise WorkerClientUnavailable("cash worker currency index is inconsistent")
    return signature


def _worker_wrapper(host):
    from bot_utils.thread_exchange import ThreadLocalExchange

    if (getattr(host, "BOT_NAME", None) != "FUTREND"
            or getattr(host, "simulation", None) is not False
            or getattr(host, "_reconcile_thread", None) is not threading.current_thread()
            or host._shutdown_event.is_set() or type(host.ex) is not ThreadLocalExchange):
        raise WorkerClientUnavailable("cash worker owner or lifecycle unavailable")
    return host.ex


def _require_decimal_json_policy(client):
    """Reject known numeric-mode drift; this creates no native/source authority.

    CCXT 4.5.64 preserves JSON number tokens as strings only in its original
    quoteJsonNumbers + stdlib branch. Keep the isolated client's mode; never
    mutate shared SDK globals, the base client, or request routing to repair it.
    This is a parser-selection guard, not a raw-body or transitive decoder proof.
    """
    import json
    from importlib import import_module
    import builtins
    from pathlib import Path
    from types import BuiltinFunctionType, CodeType, FunctionType, ModuleType
    from trading.native_training_qualification import _origin

    def python_owner(function, namespace, module_name, name, qualname):
        # MethodType can hold a foreign callable with convincing attributes.
        # Native FunctionType and its defining globals must be established first.
        if type(function) is not FunctionType or function.__globals__ is not namespace:
            return False
        for field, expected in (("__module__", module_name), ("__name__", name), ("__qualname__", qualname)):
            value = getattr(function, field)
            if type(value) is not str or value != expected:
                return False
        return True

    if getattr(client, "quoteJsonNumbers", None) is not True:
        raise WorkerClientUnavailable("cash worker decimal JSON mode unavailable")
    try:
        exchange = import_module("ccxt.base.exchange")
        if (type(exchange) is not ModuleType or exchange.__dict__.get("orjson", False) is not None
                or exchange.__dict__.get("json") is not json
                or exchange.__dict__.get("str", str) is not str):
            raise WorkerClientUnavailable("cash worker decimal JSON backend unavailable")
        # Compare native CodeType objects from two freshly read whole buffers.
        # The additional legacy origin check below is not the body proof.
        comparisons = 0

        def same_code(actual, expected, depth=0):
            nonlocal comparisons
            comparisons += 1
            if depth > 64 or comparisons > 100000 or type(actual) is not type(expected):
                return False
            if type(expected) is CodeType:
                # CodeType.replace accepts some str subclasses. Check every
                # metadata container/atom BEFORE equality can call foreign code.
                fields = (("co_argcount", int), ("co_posonlyargcount", int),
                          ("co_kwonlyargcount", int), ("co_nlocals", int),
                          ("co_stacksize", int), ("co_flags", int), ("co_firstlineno", int),
                          ("co_filename", str), ("co_name", str), ("co_qualname", str),
                          ("co_code", bytes), ("co_linetable", bytes), ("co_exceptiontable", bytes))
                for name, kind in fields:
                    left, right = getattr(actual, name), getattr(expected, name)
                    if type(left) is not kind or type(right) is not kind:
                        return False
                for name in ("co_names", "co_varnames", "co_freevars", "co_cellvars"):
                    left, right = getattr(actual, name), getattr(expected, name)
                    if (type(left) is not tuple or type(right) is not tuple or len(left) != len(right)
                            or any(type(x) is not str for x in left)
                            or any(type(x) is not str for x in right)):
                        return False
                if not same_code(actual.co_consts, expected.co_consts, depth + 1):
                    return False
                return (all(getattr(actual, name) == getattr(expected, name) for name, _ in fields)
                        and all(getattr(actual, name) == getattr(expected, name)
                                for name in ("co_names", "co_varnames", "co_freevars", "co_cellvars"))
                        and actual == expected)
            if type(expected) is tuple:
                return len(actual) == len(expected) and all(same_code(a, b, depth + 1) for a, b in zip(actual, expected))
            atoms = (type(None), bool, int, float, complex, str, bytes)
            if type(expected) is frozenset:
                return (len(actual) == len(expected)
                        and all(type(x) in atoms for x in actual)
                        and all(type(x) in atoms for x in expected)
                        and {(type(x), x) for x in actual} == {(type(x), x) for x in expected})
            return type(expected) in atoms and actual == expected

        def fresh_functions(module, class_name=None):
            if type(module) is not ModuleType:
                raise WorkerClientUnavailable("cash worker JSON source module unavailable")
            compiler = vars(builtins).get("compile")
            if (type(compiler) is not BuiltinFunctionType or compiler.__module__ != "builtins"
                    or compiler.__name__ != "compile" or compiler.__self__ is not builtins):
                raise WorkerClientUnavailable("cash worker native JSON compiler unavailable")
            path = Path(module.__file__).resolve(strict=True)
            if path.suffix.lower() != ".py" or path.stat().st_size > 2097152:
                raise WorkerClientUnavailable("cash worker JSON source size unavailable")
            with path.open("rb") as stream:
                source = stream.read(2097153)
            if len(source) > 2097152:
                raise WorkerClientUnavailable("cash worker JSON source exceeds budget")
            owner = compiler(source, str(path), "exec", dont_inherit=True, optimize=0)
            if type(owner) is not CodeType:
                raise WorkerClientUnavailable("cash worker native JSON source compile unavailable")
            if class_name is not None:
                classes = [c for c in owner.co_consts if type(c) is CodeType and c.co_name == class_name]
                if len(classes) != 1:
                    raise WorkerClientUnavailable("cash worker unique JSON class source unavailable")
                owner = classes[0]
            functions = {}
            for child in owner.co_consts:
                if type(child) is CodeType:
                    functions.setdefault(child.co_name, []).append(child)
            return functions

        sdk_functions = fresh_functions(exchange, "Exchange")
        json_functions = fresh_functions(json)
        parsers = []
        for name in ("parse_json", "on_json_response"):
            bound = getattr(client, name, None)
            if (type(bound) is not MethodType or bound.__self__ is not client
                    or not python_owner(bound.__func__, vars(exchange), "ccxt.base.exchange", name, "Exchange." + name)
                    or bound.__func__.__defaults__ is not None
                    or bound.__func__.__kwdefaults__ is not None):
                raise WorkerClientUnavailable("cash worker JSON parser method unavailable")
            expected = sdk_functions.get(name, [])
            if len(expected) != 1 or not same_code(bound.__func__.__code__, expected[0]):
                raise WorkerClientUnavailable("cash worker JSON parser body differs from fresh native source")
            parsers.append((name, bound.__func__, bound.__func__.__code__))
        loads = json.loads
        if not python_owner(loads, vars(json), "json", "loads", "loads"):
            raise WorkerClientUnavailable("cash worker JSON decoder defining owner unavailable")
        defaults = loads.__kwdefaults__
        if (loads.__defaults__ is not None
                or type(defaults) is not dict
                or any(type(key) is not str for key in defaults)
                or set(defaults) != {"cls", "object_hook", "parse_float", "parse_int", "parse_constant", "object_pairs_hook"}
                or any(value is not None for value in defaults.values())):
            raise WorkerClientUnavailable("cash worker JSON decoder defaults unavailable")
        expected = json_functions.get("loads", [])
        if len(expected) != 1 or not same_code(loads.__code__, expected[0]):
            raise WorkerClientUnavailable("cash worker JSON decoder body differs from fresh native source")
        # All three native comparisons finish before invoking any generic
        # freezer. Its callback cannot make altered target code a body proof.
        loads_code = loads.__code__
        compiled = {}
        for name, function, code in parsers:
            original, binding = _origin("ccxt.base.exchange", "Exchange." + name, compiled)
            if function is not original or not binding.matches(original):
                raise WorkerClientUnavailable("cash worker JSON parser source changed")
        original, binding = _origin("json", "loads", compiled)
        if loads is not original or not binding.matches(original):
            raise WorkerClientUnavailable("cash worker JSON decoder source changed")
        for name, function, code in parsers:
            bound = getattr(client, name, None)
            if (type(bound) is not MethodType or bound.__self__ is not client
                    or bound.__func__ is not function
                    or not python_owner(function, vars(exchange), "ccxt.base.exchange", name, "Exchange." + name)
                    or function.__code__ is not code
                    or function.__defaults__ is not None or function.__kwdefaults__ is not None):
                raise WorkerClientUnavailable("cash worker JSON parser changed during validation")
        if (json.loads is not loads or not python_owner(loads, vars(json), "json", "loads", "loads")
                or loads.__code__ is not loads_code
                or loads.__defaults__ is not None or loads.__kwdefaults__ is not defaults
                or any(type(key) is not str for key in defaults)
                or set(defaults) != {"cls", "object_hook", "parse_float", "parse_int", "parse_constant", "object_pairs_hook"}
                or any(value is not None for value in defaults.values())
                or client.quoteJsonNumbers is not True or exchange.__dict__.get("orjson", False) is not None
                or exchange.__dict__.get("json") is not json or exchange.__dict__.get("str", str) is not str):
            raise WorkerClientUnavailable("cash worker JSON mode changed during validation")
    except WorkerClientUnavailable:
        raise
    except Exception as error:
        raise WorkerClientUnavailable("cash worker decimal JSON source unavailable") from error


def acquire_worker_client(host, symbol_full):
    from bot_utils.thread_exchange import ThreadLocalExchange

    wrapper = _worker_wrapper(host)
    _warm_market(wrapper.base, symbol_full)
    settings = _settings(wrapper.base)
    try:
        client = ThreadLocalExchange._get_clone(wrapper)
    except Exception as error:
        raise WorkerClientUnavailable("cash worker clone unavailable") from error
    from trading.funding_wire_transport_v2 import configure_private_clone
    configure_private_clone(client, wrapper.base)
    binding = _WorkerClientBinding(client, wrapper, client.session,
                                   wrapper.base.session, symbol_full, settings)
    require_current_worker_request(host, binding)
    return binding


def require_current_worker_request(host, binding):
    """Run before EVERY collector leaf, alongside original budget/source checks.

    This check cannot create source authority. No SQL transaction or close/state/
    budget lock may be held at the subsequent SDK boundary. A request already in
    flight remains subject to the original SDK timeout; it is not cancellable.
    """
    from trading.original_close_capture import _position_request_target

    wrapper = _worker_wrapper(host)
    if type(binding) is not _WorkerClientBinding or wrapper is not binding.wrapper:
        raise WorkerClientUnavailable("cash worker wrapper identity changed")
    client, base = binding.client, wrapper.base
    if (client is base or client.id != "mexc" or base.id != "mexc"
            or client.session is None or client.session is not binding.session
            or base.session is not binding.base_session or client.session is base.session
            or type(client.session) is not type(base.session)
            or not _position_request_target(host, client.request)):
        raise WorkerClientUnavailable("cash worker native client/session binding unavailable")
    _require_decimal_json_policy(client)
    from trading.funding_wire_transport_v2 import require_private_clone
    require_private_clone(client)
    if (_warm_market(base, binding.symbol_full) != _warm_market(client, binding.symbol_full)
            or _settings(base) != binding.settings or _settings(client) != binding.settings):
        raise WorkerClientUnavailable("cash worker inherited policy or market changed")


def close_worker_client(host):
    """Existing reconcile-loop finally only; close thread-local DB separately."""
    from bot_utils.thread_exchange import ThreadLocalExchange

    if (getattr(host, "_reconcile_thread", None) is not threading.current_thread()
            or type(host.ex) is not ThreadLocalExchange):
        raise WorkerClientUnavailable("cash worker cleanup has another owner")
    if not ThreadLocalExchange.close_current_thread_clone(host.ex):
        raise WorkerClientUnavailable("cash worker clone cleanup incomplete")
