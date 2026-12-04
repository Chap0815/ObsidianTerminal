"""
news_sources.py  Free crypto news aggregator.

Pulls per-symbol + general market headlines from CryptoPanic, Reddit, an RSS
feed set, and CoinGecko / Fear&Greed sources. Concurrent fetches via two
thread pools (outer sources on _NEWS_POOL, RSS sub-fetches on _RSS_POOL  kept
separate so nesting can't exhaust one pool), TTL + LRU caching, and freshness
prefixes ([BREAKING]/[FRESH]). Empty result lists are NOT cached so the next
call retries.
"""
import atexit
import math
import time
import os
import re
import calendar
import threading
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from contextvars import ContextVar

import requests
from urllib3.util import Timeout
from config.native_http_policy import HTTPClient
import feedparser
from dotenv import load_dotenv
from news.http_limits import (
    read_bounded_json_response,
    read_bounded_response,
    require_success,
)
from news.news_brain_core import (
    _freshness_prefix as _freshness_prefix,
    cryptopanic_age_minutes,
    headline_with_time,
)
from news.rss_parser import parse_rss_bytes
from shared_limits import read_loopback_proxy_port
from bot_utils.runtime_threads import thread_definitely_never_started

# Load .env from PROJECT_ROOT explicitly.
from core.paths import ENV_FILE
load_dotenv(str(ENV_FILE))

CRYPTOPANIC_TOKEN = os.getenv("CRYPTOPANIC_TOKEN", "")

# Empty string  the `if CMC_API_KEY:` guard skips the CMC Fear&Greed source
# and falls back to Coinybubble.
CMC_API_KEY = os.getenv("CMC_API_KEY", "").strip()

_USE_PROXY  = os.getenv("USE_PROXY", "false").lower() == "true"
_PROXY_PORT = read_loopback_proxy_port()
_HTTP_PROXIES = (
    {"http":  f"http://127.0.0.1:{_PROXY_PORT}",
     "https": f"http://127.0.0.1:{_PROXY_PORT}"}
    if _USE_PROXY else None
)

# (connect, read) timeout tuple
REQUEST_CONNECT_TIMEOUT = 5
REQUEST_READ_TIMEOUT    = 12
REQUEST_TIMEOUT         = (REQUEST_CONNECT_TIMEOUT, REQUEST_READ_TIMEOUT)
CACHE_TTL = 300
MAX_HEADLINE_CHARS = 500
_MAX_SOURCE_HEADLINES = 100

# as_completed timeout must be GREATER than per-request worst case.
_ASCOMPLETED_BUFFER_SEC = REQUEST_CONNECT_TIMEOUT + REQUEST_READ_TIMEOUT + 4
_NEWS_DEADLINE = ContextVar("news_scan_deadline", default=None)


_SESSION = HTTPClient(headers={"User-Agent": "ObsidianBot/1.0"}, proxies=_HTTP_PROXIES)


def _remaining_news_time(limit: float) -> float:
    deadline = _NEWS_DEADLINE.get()
    if deadline is None:
        return limit
    return max(0.0, min(limit, deadline - time.monotonic()))


def _check_news_deadline() -> None:
    if _remaining_news_time(1.0) <= 0:
        raise TimeoutError("news scan deadline expired")


@contextmanager
def _news_lock(lock):
    if _NEWS_DEADLINE.get() is None:
        with lock:
            yield True
        return
    remaining = _remaining_news_time(threading.TIMEOUT_MAX)
    acquired = remaining > 0 and lock.acquire(timeout=remaining)
    try:
        yield acquired and _remaining_news_time(1.0) > 0
    finally:
        if acquired:
            lock.release()


def _http_get(url, **kwargs):
    """Shared session GET. Default timeout splits connect/read."""
    kwargs.setdefault("timeout", REQUEST_TIMEOUT)
    kwargs.setdefault("stream", True)
    if _NEWS_DEADLINE.get() is not None:
        connect, read = kwargs["timeout"]
        remaining = _remaining_news_time(connect + read)
        if remaining <= 0:
            raise TimeoutError("news scan deadline expired")
        kwargs["timeout"] = Timeout(total=remaining, connect=min(connect, remaining), read=min(read, remaining))
    response = _SESSION.get(url, **kwargs)
    require_success(response)
    return response


def _read_news_json(response):
    if _NEWS_DEADLINE.get() is None:
        return read_bounded_json_response(response)
    return read_bounded_json_response(response, check_deadline=_check_news_deadline)


# Two independent pools so nesting can't exhaust one:
#  _NEWS_POOL  outer-level fetches (one task per source)
#  _RSS_POOL  RSS sub-fetches (one task per feed)
# The rss outer task runs on _NEWS_POOL and submits its feed sub-tasks to
# _RSS_POOL, so the two never compete for the same workers.
_NEWS_MAX_OUTSTANDING = 16
_RSS_MAX_OUTSTANDING = 8
_NEWS_POOL = ThreadPoolExecutor(max_workers=_NEWS_MAX_OUTSTANDING, thread_name_prefix="news")
_RSS_POOL  = ThreadPoolExecutor(max_workers=_RSS_MAX_OUTSTANDING, thread_name_prefix="news-rss")
_NEWS_SHUTDOWN_LOCK = threading.Lock()
_NEWS_SESSION_CLOSED = False
_NEWS_TERMINAL = False
_NEWS_SHUTDOWN_GENERATION = None
_NEWS_ACTIVE_TASKS = []


def _complete_news_task(token) -> None:
    with _NEWS_SHUTDOWN_LOCK:
        if token["admission_confirmed"].is_set():
            _NEWS_ACTIVE_TASKS[:] = [
                active for active in _NEWS_ACTIVE_TASKS if active is not token
            ]


def _run_owned_news_task(token, fn, args):
    token["thread"] = threading.current_thread()
    token["started"].set()
    deadline_token = _NEWS_DEADLINE.set(token.get("deadline"))
    try:
        if _remaining_news_time(1.0) <= 0:
            return []
        return fn(*args)
    finally:
        _NEWS_DEADLINE.reset(deadline_token)
        token["done"].set()
        _complete_news_task(token)


def _complete_cancelled_news_task(token, future) -> None:
    try:
        cancelled = future.cancelled()
    except BaseException:
        return
    if cancelled and not token["started"].is_set():
        token["done"].set()
        _complete_news_task(token)


def _prune_ambiguous_news_tasks_locked() -> None:
    retained = []
    for token in _NEWS_ACTIVE_TASKS:
        if token["admission_confirmed"].is_set():
            if not token["done"].is_set():
                retained.append(token)
            continue
        if not token["done"].is_set():
            retained.append(token)
            continue
        thread = token.get("thread")
        if thread is None:
            # Submit raised before returning a Future and no callable ever
            # started. Acceptance is unknowable, so retain ownership.
            retained.append(token)
            continue
        try:
            if thread.is_alive():
                retained.append(token)
        except BaseException:
            retained.append(token)
    _NEWS_ACTIVE_TASKS[:] = retained


def _news_shutdown_attempt() -> bool:
    global _NEWS_SESSION_CLOSED
    shutdown_ok = True
    for pool in (_NEWS_POOL, _RSS_POOL):
        try:
            pool.shutdown(wait=False, cancel_futures=True)
        except TypeError:
            try:
                pool.shutdown(wait=False)
            except Exception:
                shutdown_ok = False
        except Exception:
            shutdown_ok = False

    # shutdown(wait=False) is only a stop request. Do not close the shared
    # Session while an accepted request can still be using it.
    workers_alive = False
    for pool in (_NEWS_POOL, _RSS_POOL):
        try:
            workers_alive = workers_alive or any(
                thread.is_alive() for thread in tuple(pool._threads)
            )
        except Exception:
            shutdown_ok = False
    with _NEWS_SHUTDOWN_LOCK:
        _prune_ambiguous_news_tasks_locked()
        tasks_active = bool(_NEWS_ACTIVE_TASKS)
    if workers_alive or tasks_active or not shutdown_ok:
        return False

    if not _NEWS_SESSION_CLOSED:
        try:
            _SESSION.close()
        except Exception:
            return False
        _NEWS_SESSION_CLOSED = True
    return True


def _news_shutdown_generation_unresolved(generation) -> bool:
    if generation is None:
        return False
    if not generation["done"].is_set():
        return True
    thread = generation.get("thread")
    if thread is None:
        return False
    try:
        return bool(thread.is_alive())
    except BaseException:
        return True


def shutdown_news_resources(timeout: float = 1.0) -> bool:
    """Terminally close news resources within one end-to-end deadline."""
    global _NEWS_SHUTDOWN_GENERATION, _NEWS_TERMINAL
    if type(timeout) not in (int, float):
        return False
    try:
        requested_timeout = float(timeout)
    except (TypeError, ValueError, OverflowError):
        return False
    if not math.isfinite(requested_timeout):
        return False
    budget = min(max(0.0, requested_timeout), threading.TIMEOUT_MAX)
    deadline = time.monotonic() + budget

    lock_timeout = min(
        max(0.0, deadline - time.monotonic()),
        threading.TIMEOUT_MAX,
    )
    if not _NEWS_SHUTDOWN_LOCK.acquire(timeout=lock_timeout):
        return False
    candidate = None
    generation = None
    try:
        _NEWS_TERMINAL = True
        existing = _NEWS_SHUTDOWN_GENERATION
        if _news_shutdown_generation_unresolved(existing):
            generation = existing
        elif existing is not None and existing.get("result") is True:
            generation = existing
        else:
            generation = {
                "thread": None,
                "done": threading.Event(),
                "result": False,
            }

            def run_shutdown_generation() -> None:
                try:
                    generation["result"] = _news_shutdown_attempt()
                except BaseException:
                    generation["result"] = False
                finally:
                    generation["done"].set()

            try:
                candidate = threading.Thread(
                    target=run_shutdown_generation,
                    name="news-resource-shutdown",
                    daemon=True,
                )
            except BaseException as exc:
                generation["done"].set()
                if not isinstance(exc, Exception):
                    raise
                return False
            generation["thread"] = candidate
            _NEWS_SHUTDOWN_GENERATION = generation
    finally:
        _NEWS_SHUTDOWN_LOCK.release()

    if candidate is not None:
        try:
            candidate.start()
        except BaseException as exc:
            if (
                isinstance(exc, Exception)
                and thread_definitely_never_started(candidate)
            ):
                generation["done"].set()
            if not isinstance(exc, Exception):
                raise
            return False

    thread = generation.get("thread")
    if thread is not None and thread is not threading.current_thread():
        try:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        except (RuntimeError, AttributeError):
            return False

    lock_timeout = min(
        max(0.0, deadline - time.monotonic()),
        threading.TIMEOUT_MAX,
    )
    if not _NEWS_SHUTDOWN_LOCK.acquire(timeout=lock_timeout):
        return False
    try:
        return (
            _NEWS_SHUTDOWN_GENERATION is generation
            and generation["done"].is_set()
            and generation.get("result") is True
            and not _news_shutdown_generation_unresolved(generation)
        )
    finally:
        _NEWS_SHUTDOWN_LOCK.release()


def _submit_news_work(pool, fn, *args):
    """Serialize task admission against terminal resource shutdown."""
    with _news_lock(_NEWS_SHUTDOWN_LOCK) as acquired:
        if not acquired or _NEWS_TERMINAL:
            return None
        if pool is _NEWS_POOL:
            limit = _NEWS_MAX_OUTSTANDING
        elif pool is _RSS_POOL:
            limit = _RSS_MAX_OUTSTANDING
        else:
            return None
        # A timed-out collector does not prove its queued/running work ended.
        # Keep uncertain owners charged until the original finalizer retires them.
        outstanding = 0
        for active in _NEWS_ACTIVE_TASKS:
            owner = active.get("pool")
            if owner is pool or (owner is not _NEWS_POOL and owner is not _RSS_POOL):
                outstanding += 1
        if outstanding >= limit:
            return None
        token = {
            "pool": pool,
            "deadline": _NEWS_DEADLINE.get(),
            "started": threading.Event(),
            "done": threading.Event(),
            "admission_confirmed": threading.Event(),
            "thread": None,
        }
        _NEWS_ACTIVE_TASKS.append(token)
        # Keep the token sticky when submit raises: ThreadPoolExecutor can
        # enqueue/start work before propagating a worker-start failure. The
        # callable finalizer remains the only authoritative completion signal.
        future = pool.submit(_run_owned_news_task, token, fn, args)
        token["admission_confirmed"].set()
        if token["done"].is_set():
            _NEWS_ACTIVE_TASKS[:] = [
                active for active in _NEWS_ACTIVE_TASKS if active is not token
            ]
    try:
        future.add_done_callback(
            lambda completed: _complete_cancelled_news_task(token, completed)
        )
    except BaseException:
        # The callable finalizer still owns executed work. If callback
        # registration itself is ambiguous, retaining the token is fail-closed
        # for a task cancelled before execution.
        pass
    return future


@atexit.register
def _shutdown_news_pools():
    """Best-effort fallback for callers outside the managed bot lifecycle."""
    try:
        shutdown_news_resources(timeout=1.0)
    except Exception:
        pass


_news_cache: "OrderedDict[str, dict]" = OrderedDict()
_general_cache       = {"value": None, "expires": 0}
_general_inflight    = threading.Event()
_general_inflight.set()
_cache_lock          = threading.Lock()
_CACHE_MAX_KEYS      = 500


def _cache_get(symbol: str):
    """OrderedDict + move_to_end so hot keys stay at the back."""
    with _news_lock(_cache_lock) as acquired:
        if not acquired:
            return None
        now = time.monotonic()
        entry = _news_cache.get(symbol)
        if entry and entry["expires"] > now:
            _news_cache.move_to_end(symbol)
            return entry["value"]
        if entry:
            _news_cache.pop(symbol, None)
    return None


def _cache_set(symbol: str, value: list):
    """O(1) eviction via OrderedDict.popitem(last=False)."""
    with _news_lock(_cache_lock) as acquired:
        if not acquired:
            return
        now = time.monotonic()
        if symbol in _news_cache:
            del _news_cache[symbol]
        _news_cache[symbol] = {"value": value, "expires": now + CACHE_TTL}
        while len(_news_cache) > _CACHE_MAX_KEYS:
            _news_cache.popitem(last=False)


#  Symbol matching
COIN_ALIASES = {
    "BTC":  ["bitcoin",     "btc"],
    "ETH":  ["ethereum",    "ether",      "eth"],
    "BNB":  ["binance coin","bnb"],
    "SOL":  ["solana",      "sol"],
    "XRP":  ["ripple",      "xrp"],
    "ADA":  ["cardano",     "ada"],
    "DOGE": ["dogecoin",    "doge"],
    "AVAX": ["avalanche",   "avax"],
    "DOT":  ["polkadot",    "dot"],
    "MATIC":["polygon",     "matic"],
    "LINK": ["chainlink",   "link"],
    "TON":  ["toncoin",     "ton"],
    "TRX":  ["tron",        "trx"],
    "SHIB": ["shiba inu",   "shib"],
    "LTC":  ["litecoin",    "ltc"],
    "BCH":  ["bitcoin cash","bch"],
    "ATOM": ["cosmos",      "atom"],
    "UNI":  ["uniswap",     "uni"],
    "NEAR": ["near protocol","near"],
    "APT":  ["aptos",       "apt"],
    "ARB":  ["arbitrum",    "arb"],
    "OP":   ["optimism",    "op"],
    "INJ":  ["injective",   "inj"],
    "SUI":  ["sui network", "sui"],
    "SEI":  ["sei network", "sei"],
    "TIA":  ["celestia",    "tia"],
    "RNDR": ["render",      "rndr"],
    "FET":  ["fetch.ai",    "fetch ai", "fet"],
    "AAVE": ["aave"],
    "PEPE": ["pepe"],
    "WIF":  ["dogwifhat",   "wif"],
    "BONK": ["bonk"],
    "ONE":  ["harmony one", "harmony"],
}
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{1,15}$")

# Bounded LRU cache for compiled patterns
_PATTERNS_MAX = 500
_compiled_patterns: "OrderedDict[str, list]" = OrderedDict()
_compiled_patterns_lock = threading.Lock()


def _normalised_symbol(value) -> str | None:
    if type(value) is not str or not value:
        return None
    normalized = str.upper(value)
    return normalized if _SYMBOL_RE.fullmatch(normalized) else None


def _validated_max_items(value) -> int:
    if type(value) is not int:
        raise ValueError("max_items must be an integer")
    if not 1 <= value <= 50:
        raise ValueError("max_items must be between 1 and 50")
    return value


def _patterns_for(symbol: str) -> list:
    """Compile + cache symbol regex patterns (double-checked locking)."""
    sym_up = _normalised_symbol(symbol)
    if sym_up is None:
        return []

    # First check (no compile yet).
    with _compiled_patterns_lock:
        cached = _compiled_patterns.get(sym_up)
        if cached is not None:
            _compiled_patterns.move_to_end(sym_up)
            return cached

    # Slow path: compile OUTSIDE the lock.
    aliases = COIN_ALIASES.get(sym_up)
    terms = aliases if aliases else [sym_up.lower()]
    patterns = [
        re.compile(rf"\b{re.escape(t)}\b", re.IGNORECASE) for t in terms
    ]

    # Re-check under lock.
    with _compiled_patterns_lock:
        existing = _compiled_patterns.get(sym_up)
        if existing is not None:
            _compiled_patterns.move_to_end(sym_up)
            return existing
        _compiled_patterns[sym_up] = patterns
        while len(_compiled_patterns) > _PATTERNS_MAX:
            _compiled_patterns.popitem(last=False)
    return patterns


def _symbol_matches(symbol: str, text: str) -> bool:
    if type(text) is not str or not text:
        return False
    for pat in _patterns_for(symbol):
        if pat.search(text):
            return True
    return False


def _utc_age_minutes_from_struct_time(pp) -> float | None:
    if type(pp) is not time.struct_time:
        return None
    try:
        epoch_utc = calendar.timegm(pp)
        return (time.time() - epoch_utc) / 60.0
    except (TypeError, ValueError, OverflowError):
        return None


def _dedupe_key(headline: str) -> str:
    if type(headline) is not str or not headline:
        return ""
    h = re.sub(r"^\[(BREAKING|FRESH|TIME UNKNOWN)\]\s*", "", headline)
    h = re.sub(r"[^a-z0-9\s]", "", h.lower())
    h = re.sub(r"\s+", " ", h).strip()
    return h[:120]


def _clean_headlines(value) -> list[str]:
    if type(value) is not list:
        return []
    cleaned = []
    for item in value[:_MAX_SOURCE_HEADLINES]:
        if type(item) is not str:
            continue
        headline = str.strip(item)
        if headline:
            cleaned.append(headline[:MAX_HEADLINE_CHARS])
    return cleaned


def _dedupe(headlines: list) -> list:
    selected = {}
    for h in _clean_headlines(headlines):
        key = _dedupe_key(h)
        if not key:
            continue
        previous = selected.get(key)
        if previous is None or (previous.startswith("[TIME UNKNOWN] ") and not h.startswith("[TIME UNKNOWN] ")):
            selected[key] = h
    return list(selected.values())


def _safe_fetch(name: str, fn, *args, **kwargs) -> list:
    try:
        result = fn(*args, **kwargs)
        return _clean_headlines(result)
    except requests.exceptions.Timeout:
        return []
    except Exception:
        return []


# Sanitise a URL for safe logging  strips the entire query string so any
# embedded credential (auth_token, api_key, etc.) is removed.
def _sanitised_url(url: str) -> str:
    if type(url) is not str or not url:
        return ""
    try:
        idx = str.index(url, "?")
        return url[:idx] + "?[REDACTED]"
    except ValueError:
        return url


def _gather_futures(futs_map: dict, timeout: float) -> list:
    """Collect results from a futurelabel map. Returns a flat list of items."""
    if type(futs_map) is not dict or type(timeout) not in (int, float):
        return []
    timeout = _remaining_news_time(timeout)
    if timeout <= 0:
        return []
    out: list = []
    completed: set = set()
    try:
        for fut in as_completed(futs_map, timeout=timeout):
            completed.add(fut)
            try:
                items = fut.result(timeout=0)
                out.extend(_clean_headlines(items))
            except Exception:
                continue
    except Exception:
        for fut in futs_map:
            if fut in completed:
                continue
            if fut.done():
                try:
                    items = fut.result(timeout=0)
                    out.extend(_clean_headlines(items))
                except Exception:
                    continue
    return out


#  Source impls

def _fetch_cryptopanic(symbol: str) -> list:
    """Catch HTTPError/RequestException and re-raise without the query string
    so the auth_token can't leak through the exception's URL (which would
    otherwise read ``... for url: https://...?auth_token=SECRET``)."""
    from datetime import datetime as _dt, timezone as _tz
    sym_up = _normalised_symbol(symbol)
    if sym_up is None:
        return []
    if CRYPTOPANIC_TOKEN:
        url    = "https://cryptopanic.com/api/developer/v2/posts/"
        params = {"auth_token": CRYPTOPANIC_TOKEN, "currencies": sym_up,
                  "public": "true", "kind": "news"}
    else:
        url    = "https://cryptopanic.com/api/free/v1/posts/"
        params = {"currencies": sym_up, "public": "true"}

    try:
        r = _http_get(url, params=params)
        require_success(r)
    except requests.exceptions.HTTPError as exc:
        # Re-raise with sanitised URL.
        try:
            status = exc.response.status_code if exc.response is not None else "x"
        except Exception:
            status = "x"
        raise requests.exceptions.HTTPError(
            f"{status} Client/Server Error for url: {_sanitised_url(url)}"
        ) from None
    except requests.exceptions.RequestException as exc:
        # Connection / timeout / SSL  also sanitise to avoid leaking
        # the URL with credentials.
        raise type(exc)(
            f"{type(exc).__name__} for url: {_sanitised_url(url)}"
        ) from None

    try:
        data = _read_news_json(r)
    except (TypeError, ValueError):
        return []
    if type(data) is not dict:
        return []
    now_utc = _dt.now(_tz.utc)
    out = []
    results = data.get("results")
    if type(results) is not list:
        return []
    for p in results[:25]:
        if type(p) is not dict:
            continue
        title = p.get("title")
        if type(title) is not str:
            continue
        title = str.strip(title)
        if not title:
            continue
        headline = headline_with_time(title, cryptopanic_age_minutes(p, now_utc))
        if headline is None:
            continue
        out.append(headline)
        if len(out) >= 6:
            break
    return out


def _fetch_reddit(symbol: str) -> list:
    url = "https://www.reddit.com/r/cryptocurrency/hot.json?limit=50"
    r = _http_get(url)
    require_success(r)
    data = _read_news_json(r)
    if type(data) is not dict:
        return []
    listing = data.get("data")
    if type(listing) is not dict:
        return []
    posts = listing.get("children")
    if type(posts) is not list:
        return []
    found = []
    now_ts = time.time()
    for p in posts:
        if type(p) is not dict:
            continue
        pd = p.get("data")
        if type(pd) is not dict:
            continue
        title = pd.get("title")
        if type(title) is not str:
            continue
        title = str.strip(title)
        if not title:
            continue
        if _symbol_matches(symbol, title):
            created = pd.get("created_utc")
            age_min = None
            if type(created) in (int, float, str):
                try:
                    epoch = float(created)
                    if math.isfinite(epoch) and epoch > 0:
                        age_min = (now_ts - epoch) / 60.0
                except (TypeError, ValueError, OverflowError):
                    pass
            headline = headline_with_time(title, age_min)
            if headline is not None:
                found.append(headline)
    return found[:5]


_RSS_FEEDS = [
    "https://cointelegraph.com/rss",
    "https://www.coindesk.com/arc/outboundfeeds/rss/",
    "https://cryptoslate.com/feed/",
    "https://beincrypto.com/feed/",
    "https://decrypt.co/feed",
    "https://www.newsbtc.com/feed/",
    "https://bitcoinmagazine.com/.rss/full/",
    "https://www.theblock.co/rss.xml",
]


def _fetch_one_rss(url: str, symbol: str) -> list:
    try:
        r = _http_get(
            url,
            timeout=(REQUEST_CONNECT_TIMEOUT, REQUEST_READ_TIMEOUT),
            stream=True,
        )
        require_success(r)
        read_options = {} if _NEWS_DEADLINE.get() is None else {"check_deadline": _check_news_deadline}
        feed = parse_rss_bytes(read_bounded_response(r, **read_options))
    except Exception:
        return []
    entries = getattr(feed, "entries", None)
    if type(entries) is not list:
        return []
    found = []
    for entry in entries[:25]:
        if type(entry) not in (dict, feedparser.FeedParserDict):
            continue
        title = entry.get("title")
        if type(title) is not str:
            continue
        title = str.strip(title)
        if not title:
            continue
        if not _symbol_matches(symbol, title):
            continue
        pp = entry.get("published_parsed")
        if type(pp) is not time.struct_time:
            pp = entry.get("updated_parsed")
        headline = headline_with_time(title, _utc_age_minutes_from_struct_time(pp))
        if headline is not None:
            found.append(headline)
    return found


def _fetch_rss_feeds(symbol: str) -> list:
    # Submit to the dedicated RSS pool so the outer _NEWS_POOL isn't blocked
    # by the per-feed sub-tasks.
    futures = {}
    for url in _RSS_FEEDS:
        future = _submit_news_work(_RSS_POOL, _fetch_one_rss, url, symbol)
        if future is not None:
            futures[future] = url
    all_found = _gather_futures(futures, _ASCOMPLETED_BUFFER_SEC)
    return _dedupe(all_found)[:8]


def _fetch_coingecko_trending() -> list:
    url = "https://api.coingecko.com/api/v3/search/trending"
    r = _http_get(url)
    require_success(r)
    data = _read_news_json(r)
    if type(data) is not dict:
        return []
    coins = data.get("coins")
    if type(coins) is not list:
        return []
    out = []
    for coin in coins[:25]:
        if type(coin) is not dict:
            continue
        item = coin.get("item")
        if type(item) is not dict:
            continue
        name = item.get("name")
        symbol = item.get("symbol")
        if type(name) is not str or type(symbol) is not str:
            continue
        name = " ".join(str.split(name))[:100]
        symbol = str.upper("".join(str.split(symbol)))[:20]
        if not name or not symbol:
            continue
        rank_value = item.get("market_cap_rank")
        rank = (
            rank_value
            if type(rank_value) is int and rank_value > 0
            else "?"
        )
        out.append(
            f"TRENDING #{len(out) + 1}: {name} ({symbol})  "
            f"Market Cap Rank #{rank}"
        )
        if len(out) >= 7:
            break
    return out


def _fetch_coingecko_global_status() -> list:
    url = "https://api.coingecko.com/api/v3/global"
    r = _http_get(url)
    require_success(r)
    payload = _read_news_json(r)
    if type(payload) is not dict:
        return []
    data = payload.get("data")
    if type(data) is not dict:
        return []
    percentages = data.get("market_cap_percentage")
    if type(percentages) is not dict:
        return []
    btc_dom = percentages.get("btc")
    mcap_change = data.get("market_cap_change_percentage_24h_usd")
    if (
        type(btc_dom) not in (int, float)
        or not math.isfinite(btc_dom)
        or not 0.0 <= btc_dom <= 100.0
        or type(mcap_change) not in (int, float)
        or not math.isfinite(mcap_change)
        or not -100.0 <= mcap_change <= 1000.0
    ):
        return []
    return [
        f"GLOBAL: BTC-Dominanz {btc_dom:.1f}%, "
        f"Total-MCap {mcap_change:+.2f}% in 24h"
    ]


def _fear_greed_value(value) -> int | None:
    if type(value) not in (int, float, str):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(parsed) or not parsed.is_integer():
        return None
    result = int(parsed)
    return result if 0 <= result <= 100 else None


def _fear_greed_label(value: int) -> str:
    if type(value) is not int:
        return ""
    if value <= 25:
        return "Extreme Fear"
    if value <= 45:
        return "Fear"
    if value <= 55:
        return "Neutral"
    if value <= 75:
        return "Greed"
    return "Extreme Greed"


def _fetch_fear_greed_history() -> list:
    # 1. CoinMarketCap API (Primary)
    if CMC_API_KEY:
        try:
            headers = {"X-CMC_PRO_API_KEY": CMC_API_KEY}
            # limit=2 fetches today and yesterday for comparison.
            r = _http_get("https://pro-api.coinmarketcap.com/v3/fear-and-greed/historical?limit=2", headers=headers)
            require_success(r)
            payload = _read_news_json(r)
            data = payload.get("data") if type(payload) is dict else None

            if type(data) is list and data and type(data[0]) is dict:
                today = data[0]
                value = _fear_greed_value(today.get("value"))
                if value is None:
                    raise ValueError("invalid current Fear & Greed value")
                label = _fear_greed_label(value)
                if len(data) >= 2:
                    yest = data[1]
                    previous = (
                        _fear_greed_value(yest.get("value"))
                        if type(yest) is dict
                        else None
                    )
                    if previous is not None:
                        change = value - previous
                        return [
                            f"FEAR&GREED: {value} ({label}) "
                            f" {change:+d} vs. yesterday"
                        ]
                return [f"FEAR&GREED: {value} ({label})"]
        except Exception:
            pass

    # 2. Coinybubble (Fallback)
    try:
        r = _http_get("https://api.coinybubble.com/v1/latest")
        require_success(r)
        d = _read_news_json(r)
        if type(d) is not dict:
            return []
        val = _fear_greed_value(d.get("actual_value"))
        if val is None:
            return []
        previous = _fear_greed_value(d.get("previous_value"))
        label = _fear_greed_label(val)
        if previous is not None:
            change = val - previous
            return [f"FEAR&GREED: {val} ({label})  {change:+d} vs. previous"]
        return [f"FEAR&GREED: {val} ({label})"]
    except Exception:
        return []


#  Public API

def fetch_general_market_news() -> list:
    """Fetch general market headlines (single-flight: only one thread fetches
    at a time, the rest wait for the shared cached result)."""
    with _news_lock(_cache_lock) as acquired:
        if not acquired:
            return []
        now = time.monotonic()
        if _general_cache["expires"] > now and _general_cache["value"]:
            return list(_general_cache["value"])
        i_will_fetch = _general_inflight.is_set()
        if i_will_fetch:
            _general_inflight.clear()

    if not i_will_fetch:
        remaining = _remaining_news_time(_ASCOMPLETED_BUFFER_SEC + 1.0)
        if remaining <= 0:
            return []
        _general_inflight.wait(timeout=remaining)
        with _news_lock(_cache_lock) as acquired:
            if not acquired:
                return []
            if _general_cache["expires"] > time.monotonic() and _general_cache["value"]:
                return list(_general_cache["value"])
            if _general_inflight.is_set():
                _general_inflight.clear()
                i_will_fetch = True
            else:
                return []

    try:
        sources = [
            ("coingecko_trending", _fetch_coingecko_trending),
            ("coingecko_global",   _fetch_coingecko_global_status),
            ("fear_greed",         _fetch_fear_greed_history),
        ]
        futs = {}
        for name, fn in sources:
            future = _submit_news_work(_NEWS_POOL, _safe_fetch, name, fn)
            if future is not None:
                futs[future] = name
        results = _gather_futures(futs, _ASCOMPLETED_BUFFER_SEC)

        if results:
            with _news_lock(_cache_lock) as acquired:
                if acquired:
                    _general_cache["value"]   = results
                    _general_cache["expires"] = now + CACHE_TTL
        return results
    finally:
        _general_inflight.set()


def fetch_symbol_news(symbol: str, max_items: int = 8) -> list:
    max_items = _validated_max_items(max_items)
    sym_up = _normalised_symbol(symbol)
    if sym_up is None or _remaining_news_time(1.0) <= 0:
        return []
    cached = _cache_get(sym_up)
    if cached is not None:
        return cached[:max_items]

    sources = [
        ("cryptopanic", lambda: _fetch_cryptopanic(sym_up)),
        ("reddit",      lambda: _fetch_reddit(sym_up)),
        ("rss",         lambda: _fetch_rss_feeds(sym_up)),
    ]
    futs = {}
    for name, fn in sources:
        future = _submit_news_work(_NEWS_POOL, _safe_fetch, name, fn)
        if future is not None:
            futs[future] = name
    all_headlines = _gather_futures(futs, _ASCOMPLETED_BUFFER_SEC + 4)

    unique = _dedupe(all_headlines)
    if unique:
        _cache_set(sym_up, unique)
    return unique[:max_items]


def get_combined_news_text(symbol: str, include_general: bool = True,
                            max_items: int = 6, *, deadline_monotonic: float | None = None) -> str:
    """Use one absolute budget for symbol, general, and nested RSS waits."""
    if deadline_monotonic is not None:
        if type(deadline_monotonic) not in (int, float):
            return ""
        try:
            deadline_monotonic = float(deadline_monotonic)
        except (TypeError, ValueError, OverflowError):
            return ""
        if not math.isfinite(deadline_monotonic):
            return ""
    token = _NEWS_DEADLINE.set(deadline_monotonic)
    try:
        return _collect_combined_news_text(symbol, include_general, max_items)
    finally:
        _NEWS_DEADLINE.reset(token)


def _collect_combined_news_text(symbol: str, include_general: bool, max_items: int) -> str:
    max_items = _validated_max_items(max_items)
    sym_up = _normalised_symbol(symbol)
    if sym_up is None:
        return "Keine spezifischen News fuer dieses Symbol verfuegbar."
    headlines = fetch_symbol_news(sym_up, max_items=max_items)
    if include_general and _remaining_news_time(1.0) > 0:
        general = fetch_general_market_news()
        if general:
            headlines = general[:2] + headlines
    if _remaining_news_time(1.0) <= 0:
        return ""
    if not headlines:
        return "Keine spezifischen News fuer dieses Symbol verfuegbar."
    return " | ".join(headlines[:max_items + 2])
