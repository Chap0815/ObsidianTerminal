"""
news_brain_futures.py  News-Sentiment analysis for the FUTURES bot.

Three possible outputs: LONG, SHORT, WAIT. Shares the news/parse infrastructure
with news_brain_core; BEARISH_KEYWORDS come from news_keywords so all bots react
to the same vocabulary.
"""

from __future__ import annotations

import math
import time

from trading.market_filters import get_fear_greed, fg_label
from news.llm_utils import (
    llm_available,
    get_model_name,
    futures_bull_bear_challenge,
    generate_with_timeout,
)
from news.news_brain_core import (
    get_latest_news as get_latest_news,
    load_prompt_template,
    render_prompt,
    parse_confidence as _parse_conf,
    parse_last_result,
    parse_llm_json_object,
    is_valid_symbol,
)
from news.news_keywords import BEARISH_KEYWORDS, find_keyword_matches
from core.logger import log_event

_BOT_NAME = "FUTURES"
SUPPORTS_SCAN_DEADLINE = True
SUPPORTS_NEWS_SCAN_DEADLINE = True
SUPPORTS_CHALLENGE_SCAN_DEADLINE = True

# Prompts live in PROJECT_ROOT/prompts/.
from core.paths import (  # noqa: E402 - path bootstrap precedes project imports
    PROMPT_FUTURES as _PROMPT_FILE,
    PROMPT_FUTURES_DEFAULT as _DEFAULT_FILE,
)

_PROMPT_FILE = str(_PROMPT_FILE)
_DEFAULT_FILE = str(_DEFAULT_FILE)

_FALLBACK_PROMPT = (
    "Futures trader at {leverage}x leverage. Symbol: {symbol}, "
    "price {price:.6f}, 24h {change:+.2f}%.\n"
    "RSI: {rsi_15m:.1f}/{rsi_1h:.1f}/{rsi_4h:.1f}. "
    "Funding: {funding_rate:+.4f}%. News: {news}.\n"
    "End with: RESULT: LONG, RESULT: SHORT, or RESULT: WAIT."
)


def _finite_float(value) -> float | None:
    if type(value) not in (int, float, str):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _finite_metric(value, default: float = 0.0) -> float | None:
    if value is None or (type(value) is str and not str.strip(value)):
        return default
    return _finite_float(value)


def _invalid_market_data_result() -> str:
    return "[Input Validation] Invalid numeric market data.\nRESULT: WAIT"


def _futures_keyword_fallback(symbol, news, change, rsi_1h):
    """Keyword fallback for futures  picks LONG / SHORT / WAIT.

    Uses the shared BEARISH_KEYWORDS vocabulary so a hack event triggers the
    same response across all bots."""
    news_lower = str.lower(news) if type(news) is str else ""
    change = _finite_float(change)
    rsi_1h = _finite_float(rsi_1h)
    if (
        change is None
        or rsi_1h is None
        or not 0.0 <= rsi_1h <= 100.0
    ):
        return "[Keyword Fallback] Invalid indicators.\nRESULT: WAIT"
    found_bearish = find_keyword_matches(news_lower, BEARISH_KEYWORDS)

    if found_bearish:
        return (
            f"[Keyword Fallback] Bearish news detected: "
            f"{', '.join(found_bearish[:3])}.\n"
            f"RESULT: SHORT"
        )

    if change > 20 and rsi_1h > 75:
        return (
            "[Keyword Fallback] Large pump + overbought RSI  "
            "exhaustion risk.\nRESULT: WAIT"
        )
    if change > 5 and rsi_1h < 65:
        return "[Keyword Fallback] Healthy momentum + room in RSI.\nRESULT: LONG"
    return "[Keyword Fallback] Mixed signals.\nRESULT: WAIT"


def _scan_deadline_elapsed(deadline_monotonic: float | None) -> bool:
    return deadline_monotonic is not None and time.monotonic() >= deadline_monotonic


def analyze_sentiment(
    symbol,
    change,
    rsi_15m,
    rsi_1h,
    rsi_4h,
    news,
    *,
    price: float = 0.0,
    funding_rate: float = 0.0,
    leverage: int = 3,
    market_regime: dict = None,
    open_interest_usdt=None,
    oi_change=None,
    screener_direction: str = "",
    deadline_monotonic: float | None = None,
    **_ignored_kwargs,
):
    """Six positionals (symbol, change, rsi_15m, rsi_1h, rsi_4h, news) matching
    news_brain_spot.analyze_sentiment; everything else is keyword-only.

    ``screener_direction`` (LONG/SHORT from the technical scan: MACD + price
    momentum) is prepended to the prompt as a context line so the LLM treats
    the scan's directional bias as an additional data point when scoring both
    sides. The optional monotonic scan deadline gates dispatch and discards
    late model results.
    """
    if _scan_deadline_elapsed(deadline_monotonic):
        return "RESULT: WAIT"
    if not is_valid_symbol(symbol):
        return _invalid_market_data_result()
    if market_regime is None:
        market_regime = {"regime": "NEUTRAL", "btc_24h": 0.0, "btc_7d": 0.0}
    if type(market_regime) is not dict:
        return _invalid_market_data_result()

    metrics = tuple(
        _finite_metric(value)
        for value in (
            price,
            change,
            rsi_15m,
            rsi_1h,
            rsi_4h,
            funding_rate,
            oi_change,
            market_regime.get("btc_24h"),
            market_regime.get("btc_7d"),
            open_interest_usdt,
        )
    )
    if any(value is None for value in metrics):
        return _invalid_market_data_result()
    (
        price_value,
        change_value,
        rsi_15m_value,
        rsi_1h_value,
        rsi_4h_value,
        funding_rate_value,
        oi_change_pct,
        btc_24h,
        btc_7d,
        open_interest_value,
    ) = metrics
    if (
        price_value < 0.0
        or open_interest_value < 0.0
        or change_value < -100.0
        or btc_24h < -100.0
        or btc_7d < -100.0
    ):
        return _invalid_market_data_result()
    if any(
        not 0.0 <= rsi <= 100.0
        for rsi in (rsi_15m_value, rsi_1h_value, rsi_4h_value)
    ):
        return _invalid_market_data_result()
    if type(leverage) is not int or leverage <= 0:
        return _invalid_market_data_result()
    leverage_value = leverage
    available = llm_available()
    if _scan_deadline_elapsed(deadline_monotonic):
        return "RESULT: WAIT"
    if not available:
        return _futures_keyword_fallback(
            symbol, news, change_value, rsi_1h_value
        )
    fg = _finite_float(get_fear_greed())
    if fg is None or not 0.0 <= fg <= 100.0:
        return _invalid_market_data_result()
    regime_value = market_regime.get("regime", "NEUTRAL")
    if type(regime_value) is not str:
        regime_value = "NEUTRAL"
    fg_label_value = fg_label(fg)

    template = load_prompt_template(
        _PROMPT_FILE, _DEFAULT_FILE, fallback=_FALLBACK_PROMPT
    )

    try:
        from trading.risk_manager import get_reflection_context

        reflection = get_reflection_context(_BOT_NAME)
    except Exception:
        reflection = ""
    if type(reflection) is not str:
        reflection = ""

    if type(screener_direction) is str and screener_direction in ("LONG", "SHORT"):
        opposite = "SHORT" if screener_direction == "LONG" else "LONG"
        _hint = (
            "MACD > 0, bullish momentum"
            if screener_direction == "LONG"
            else "MACD < 0, bearish momentum"
        )
        screener_context = (
            f"The technical screener found {symbol} as a {screener_direction} "
            f"candidate ({_hint}, volume surge confirmed). Weight the "
            f"{screener_direction} side, but go {opposite} if data is stronger."
        )
    else:
        screener_context = "No directional bias from screener."

    fill_data = {
        "symbol": symbol,
        "price": price_value,
        "change": f"{change_value:+.2f}",
        "rsi_15m": f"{rsi_15m_value:.1f}",
        "rsi_1h": f"{rsi_1h_value:.1f}",
        "rsi_4h": f"{rsi_4h_value:.1f}",
        "funding_rate": funding_rate_value,
        "oi_change": oi_change_pct,
        "news": news if type(news) is str and news else "No news available.",
        "regime": regime_value,
        "btc_24h": btc_24h,
        "screener_context": screener_context,
        # Legacy keys for old prompts that still have these placeholders
        "leverage": leverage_value,
        "btc_7d": btc_7d,
        "fg": fg,
        "fg_label": fg_label_value,
        "open_interest_usdt": open_interest_value,
        "liq_long_pct": 0.0,
        "liq_short_pct": 0.0,
    }

    prompt = render_prompt(template, fill_data)
    if reflection:
        prompt = reflection + "\n" + prompt

    deadline_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    try:
        model = get_model_name()
        if _scan_deadline_elapsed(deadline_monotonic):
            return "RESULT: WAIT"
        response = generate_with_timeout(model, prompt, use_json_format=True, **deadline_options)
        if _scan_deadline_elapsed(deadline_monotonic):
            return "RESULT: WAIT"
        if type(response) is not dict:
            return _futures_keyword_fallback(
                symbol, news, change_value, rsi_1h_value
            )
        full_text = response.get("response")
        if type(full_text) is not str or not full_text:
            return _futures_keyword_fallback(
                symbol, news, change_value, rsi_1h_value
            )

        # New prompt returns clean JSON  parse directly.
        # The old prompt returned free-text with "RESULT: LONG" at end.
        # We handle both so user-edited prompts using the old format still work.
        import json as _json

        _jtext = full_text.strip()
        if _jtext.startswith("```"):
            _jtext = _jtext.split("```")[1].strip()
            if _jtext.startswith("json"):
                _jtext = _jtext[4:].lstrip()
        try:
            try:
                parsed = parse_llm_json_object(_jtext)
            except (_json.JSONDecodeError, ValueError):
                direction, confidence = parse_direction_and_confidence(full_text)
                parsed = {"direction": direction, "confidence": confidence, "rationale": full_text}
                full_text = _json.dumps(parsed)
            direction = str(parsed.get("direction", "WAIT")).upper()
            if direction not in ("LONG", "SHORT", "WAIT"):
                direction = "WAIT"
            confidence = str(parsed.get("confidence", "LOW")).upper()
            rationale = parsed.get("rationale", "")
            steelman = parsed.get("steelman", "")
            if steelman:
                log_event(f"[{symbol}] Steelman: {steelman}", "INFO")

            #  Bull/Bear challenge (adversarial risk check)
            # Runs only when a real direction is present; a STRONG verdict from
            # the skeptical risk-manager downgrades the trade to WAIT. Costs a
            # 2nd LLM call per candidate.
            if direction in ("LONG", "SHORT"):
                if _scan_deadline_elapsed(deadline_monotonic):
                    return "RESULT: WAIT"
                try:
                    verdict = futures_bull_bear_challenge(
                        symbol,
                        direction,
                        steelman or rationale or full_text,
                        context_brief=f"conf={confidence}, 24h={change}%",
                        **deadline_options,
                    )
                except Exception as _bb_exc:
                    if _scan_deadline_elapsed(deadline_monotonic):
                        return "RESULT: WAIT"
                    from news.llm_utils import challenge_failure_verdict

                    verdict = challenge_failure_verdict()
                    log_event(
                        f"[{symbol}] Bull/Bear skipped "
                        f"({type(_bb_exc).__name__}: {_bb_exc})",
                        "WARN",
                    )
                if _scan_deadline_elapsed(deadline_monotonic):
                    return "RESULT: WAIT"
                if verdict == "OVERRIDE_WAIT":
                    parsed["direction"] = "WAIT"
                    current_rationale = parsed.get("rationale")
                    if not isinstance(current_rationale, str):
                        current_rationale = ""
                    parsed["rationale"] = (
                        (current_rationale + " | ") if current_rationale else ""
                    ) + "Bull/Bear override: risks outweigh setup"
                    log_event(
                        f"[{symbol}] LLM decision: WAIT (Bull/Bear override)", "INFO"
                    )
                    try:
                        from core.logger import log_struct

                        log_struct(
                            "llm_veto",
                            symbol=symbol,
                            original=direction,
                            confidence=confidence,
                            decision="WAIT",
                            reason="bull_bear_override",
                        )
                    except Exception:
                        pass
                    return _json.dumps(parsed)

            # Return a JSON string that parse_direction_and_confidence can read
            log_event(
                f"[{symbol}] LLM decision: {direction} (conf={confidence})  "
                f"{str(rationale or '')[:140]}",
                "INFO",
            )
            return full_text
        except Exception:
            return _json.dumps({"direction": "WAIT", "confidence": "LOW", "rationale": "Decision validation or risk challenge failed"})

    except Exception as exc:
        if _scan_deadline_elapsed(deadline_monotonic):
            return "RESULT: WAIT"
        # Log the exact reason so the user can diagnose keyword-fallback
        # incidents. Common causes:
        #  LLM timeout (model cold-loading, takes 15-30s)
        #  Ollama daemon down or model not loaded
        #  Connection error / Ollama crash
        try:
            log_event(
                f"[{symbol}] LLM unavailable; keyword fallback used "
                f"({type(exc).__name__}: {str(exc)[:120]})",
                "INFO",
            )
        except Exception:
            pass
        return _futures_keyword_fallback(symbol, news, change_value, rsi_1h_value)


def parse_direction(llm_response: str) -> str:
    direction, _ = parse_direction_and_confidence(llm_response)
    return direction


def parse_direction_and_confidence(llm_response: str):
    """Returns (direction, confidence). direction  {LONG, SHORT, WAIT}.

    Handles two prompt formats:
    1. New simple JSON: {"direction": "LONG", "confidence": "HIGH", ...}
    2. Old free-text:   ends with "RESULT: LONG"
    """
    if type(llm_response) is not str or not llm_response:
        return ("WAIT", "LOW")

    # Try new JSON format first
    import json as _json

    _text = llm_response.strip()
    # Strip markdown code fences if present
    if _text.startswith("```"):
        _text = _text.split("```")[1]
        if _text.startswith("json"):
            _text = _text[4:]
        _text = _text.strip()
    try:
        parsed = parse_llm_json_object(_text)
        direction = str(parsed.get("direction", "WAIT")).upper()
        confidence = str(parsed.get("confidence", "LOW")).upper()
        if direction not in ("LONG", "SHORT", "WAIT"):
            direction = "WAIT"
        if confidence not in ("HIGH", "MEDIUM", "LOW"):
            confidence = "LOW"
        return (direction, confidence)
    except (_json.JSONDecodeError, ValueError, AttributeError):
        pass

    # Fall back to old free-text format
    direction = parse_last_result(llm_response)
    if direction not in ("LONG", "SHORT", "WAIT"):
        direction = "WAIT"
    confidence = _parse_conf(llm_response)
    return (direction, confidence)
