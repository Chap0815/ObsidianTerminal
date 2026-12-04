"""
news_brain_spot.py  News-Sentiment analysis for the SPOT bot.

Thin adapter around news_brain_core + llm_utils  shares all infrastructure
with news_brain_futures.py.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone

from news.llm_utils import (
    llm_available,
    keyword_fallback,
    get_model_name,
    bull_bear_challenge,
    challenge_failure_verdict,
    generate_with_timeout,
)
from news.news_brain_core import (
    get_latest_news as get_latest_news,
    load_prompt_template,
    render_prompt,
    parse_last_result,
    parse_confidence as _parse_conf,
    parse_llm_json_object,
    is_valid_symbol,
)

_BOT_NAME = "SPOT"

# Prompts live in PROJECT_ROOT/prompts/.
from core.paths import (  # noqa: E402 - path bootstrap precedes project imports
    PROMPT_SPOT as _PROMPT_FILE,
    PROMPT_SPOT_DEFAULT as _DEFAULT_FILE,
)
from core.logger import log_event  # noqa: E402 - path bootstrap precedes project imports

_PROMPT_FILE = str(_PROMPT_FILE)
_DEFAULT_FILE = str(_DEFAULT_FILE)

_FALLBACK_PROMPT = (
    "Aggressive momentum trader. Symbol: {symbol}, 24h: {change}%, "
    "RSI: {rsi_15m:.1f}/{rsi_1h:.1f}/{rsi_4h:.1f}.\n"
    "News: {news}. Market: {regime}.\n"
    "Default to BUY unless clear danger. End with: RESULT: BUY or RESULT: WAIT."
)


def _finite_metric(value) -> float | None:
    if value is None:
        return 0.0
    if type(value) not in (int, float, str):
        return None
    if type(value) is str and not value:
        return 0.0
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _invalid_market_data_result() -> str:
    return "RESULT: WAIT"


def _optional_nonnegative_metric(value) -> float | str:
    if value is None or (type(value) is str and not value.strip()):
        return "unknown"
    parsed = _finite_metric(value)
    return parsed if parsed is not None and parsed >= 0 else "unknown"


def analyze_sentiment(
    symbol, change, rsi_15m, rsi_1h, rsi_4h, news, market_regime: dict = None,
    *, vol_24h_usdt=None, vol_ratio=None, current_position=None,
):
    if not is_valid_symbol(symbol):
        return _invalid_market_data_result()

    if market_regime is None:
        market_regime = {"regime": "NEUTRAL", "btc_24h": 0.0, "btc_7d": 0.0}
    if type(market_regime) is not dict:
        return _invalid_market_data_result()

    metrics = tuple(
        _finite_metric(value)
        for value in (
            change,
            rsi_15m,
            rsi_1h,
            rsi_4h,
            market_regime.get("btc_24h"),
            market_regime.get("btc_7d"),
        )
    )
    if any(value is None for value in metrics):
        return _invalid_market_data_result()
    change_value, rsi_15m_value, rsi_1h_value, rsi_4h_value, btc_24h, btc_7d = metrics
    if any(value < -100.0 for value in (change_value, btc_24h, btc_7d)):
        return _invalid_market_data_result()
    if any(
        not 0.0 <= rsi <= 100.0
        for rsi in (rsi_15m_value, rsi_1h_value, rsi_4h_value)
    ):
        return _invalid_market_data_result()
    if not llm_available():
        return keyword_fallback(symbol, news, strategy="SPOT")
    regime_value = market_regime.get("regime", "NEUTRAL")
    if type(regime_value) is not str:
        regime_value = "NEUTRAL"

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

    from trading.market_filters import get_fear_greed, fg_label as describe_fg

    fg = get_fear_greed()
    fg_known = type(fg) in (int, float) and math.isfinite(fg) and 0 <= fg <= 100
    fg_label = describe_fg(fg) if fg_known else "unknown"
    fill_data = {
        "symbol": symbol,
        "change": change_value,
        "rsi_15m": rsi_15m_value,
        "rsi_1h": rsi_1h_value,
        "rsi_4h": rsi_4h_value,
        "news": news if type(news) is str else "",
        "regime": regime_value,
        "btc_24h": btc_24h,
        "btc_7d": btc_7d,
        "fg": fg if fg_known else "unknown",
        "fg_label": fg_label,
        # Fields required by user's detailed spot.txt prompt
        "as_of": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "vol_24h_usdt": _optional_nonnegative_metric(vol_24h_usdt),
        "vol_ratio": _optional_nonnegative_metric(vol_ratio),
        "current_position": _optional_nonnegative_metric(current_position),
    }

    prompt = render_prompt(template, fill_data)
    if reflection:
        prompt = reflection + "\n" + prompt

    try:
        response = generate_with_timeout(get_model_name(), prompt, use_json_format=True)
        if type(response) is not dict:
            return keyword_fallback(symbol, news, strategy="SPOT")
        full_text = response.get("response")
        if type(full_text) is not str or not full_text:
            return keyword_fallback(symbol, news, strategy="SPOT")

        import json as _json

        _text = full_text.strip()
        if _text.startswith("```"):
            _text = _text.split("```")[1].strip()
            if _text.startswith("json"):
                _text = _text[4:].lstrip()
        try:
            try:
                parsed = parse_llm_json_object(_text)
            except (_json.JSONDecodeError, ValueError):
                direction, confidence = parse_direction_and_confidence(full_text)
                parsed = {"direction": direction, "confidence": confidence, "rationale": full_text}
                full_text = _json.dumps(parsed)
            steelman = parsed.get("steelman", "")
            if steelman:
                log_event(f"[{symbol}] Steelman: {steelman}", "INFO")

            #  Bull/Bear challenge (adversarial risk check)
            _dir = str(parsed.get("direction", "WAIT")).upper()
            if _dir == "BUY":
                _conf = str(parsed.get("confidence", "LOW")).upper()
                try:
                    verdict = bull_bear_challenge(
                        symbol,
                        steelman or parsed.get("rationale", "") or full_text,
                        context_brief=f"conf={_conf}, 24h={change}%",
                        confidence=_conf,  # PERF: skip if LOW
                    )
                except Exception as _bb_exc:
                    verdict = challenge_failure_verdict()
                    log_event(
                        f"[{symbol}] Bull/Bear skipped ({type(_bb_exc).__name__})",
                        "WARN",
                    )
                if verdict == "OVERRIDE_WAIT":
                    parsed["direction"] = "WAIT"
                    _r = parsed.get("rationale", "")
                    if not isinstance(_r, str):
                        _r = ""
                    parsed["rationale"] = (
                        (_r + " | ") if _r else ""
                    ) + "Bull/Bear override: risks outweigh setup"
                    log_event(
                        f"[{symbol}] LLM decision: WAIT (Bull/Bear override)", "INFO"
                    )
                    return _json.dumps(parsed)

            log_event(
                f"[{symbol}] LLM decision: {_dir} "
                f"(conf={str(parsed.get('confidence', 'LOW')).upper()})  "
                f"{str(parsed.get('rationale', '') or '')[:140]}",
                "INFO",
            )
            return full_text
        except Exception:
            return _json.dumps({"direction": "WAIT", "confidence": "LOW", "rationale": "Decision validation or risk challenge failed"})

    except Exception as exc:
        try:
            log_event(
                f"[{symbol}] LLM unavailable; keyword fallback used "
                f"({type(exc).__name__}: {str(exc)[:120]})",
                "INFO",
            )
        except Exception:
            pass
        return keyword_fallback(symbol, news, strategy="SPOT")


def parse_confidence(llm_response: str) -> str:
    """Parse confidence from new JSON or old free-text format."""
    if type(llm_response) is not str or not llm_response:
        return "LOW"
    try:
        parsed = parse_llm_json_object(llm_response.strip())
        c = str(parsed.get("confidence", "LOW")).upper()
        return c if c in ("HIGH", "MEDIUM", "LOW") else "LOW"
    except Exception:
        return _parse_conf(llm_response)


def parse_direction_and_confidence(llm_response: str):
    """Returns (direction, confidence). Handles JSON and old free-text.
    Spot bots return BUY/WAIT.
    """
    if type(llm_response) is not str or not llm_response:
        return ("WAIT", "LOW")
    _text = llm_response.strip()
    if _text.startswith("```"):
        _text = _text.split("```")[1].strip()
        if _text.startswith("json"):
            _text = _text[4:].lstrip()
    try:
        parsed = parse_llm_json_object(_text)
        raw_dir = str(parsed.get("direction", "WAIT")).upper()
        direction = raw_dir if raw_dir in ("BUY", "WAIT") else "WAIT"
        conf = str(parsed.get("confidence", "LOW")).upper()
        confidence = conf if conf in ("HIGH", "MEDIUM", "LOW") else "LOW"
        return (direction, confidence)
    except Exception:
        direction = parse_last_result(llm_response)
        if direction not in ("BUY", "WAIT"):
            direction = "WAIT"
        return (direction, _parse_conf(llm_response))
