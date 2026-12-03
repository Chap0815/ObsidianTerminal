"""Build original trade arguments from immutable physical fragment operands.

Pure DATA preparation: no network, state mutation, SQL, funding fallback or
receipt authority. Funding must come from the complete original cash plan.
"""
import math


def _original_finite_default(value):
    """The original full-close optional numeric conversion, with default 0."""
    if isinstance(value, bool):
        return 0.0
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    return parsed if math.isfinite(parsed) else 0.0


def _require_representable_original_math(entry, close, margin, leverage, side):
    """Reject overflow before original defensive helpers could return neutral 0."""
    if margin <= 0:
        raise ValueError('physical fragment has no representable positive margin')
    fraction = ((close - entry) if side == 'LONG' else (entry - close)) / entry
    notional = margin * leverage
    pnl = notional * fraction
    if not all(math.isfinite(x) for x in (fraction, notional, pnl,
            (pnl / margin) * 100, fraction * 100)):
        raise ValueError('original trade arithmetic exceeds finite numeric range')


def build_futrend_fragment_trade_arguments(row, *, consumer_id, funding_cost_decimal,
        bot_name, mode_is_sim, symbol, runtime_scope):
    """Return original save_trade_db keywords, before evidence/SQL normalization.

    Intent kind retains the original partial/full reporting and rounding path.
    Exact observed residual alone determines physical flatness. A terminal full
    intent with a partial fill consumes only its persisted margin reduction;
    the final fragment consumes the remaining margin. Future row telemetry is
    never substituted for the frozen reporting snapshot. Explicit recovery
    reports retain unknown historical features and report actual fill movement;
    they do not claim to reconstruct an unavailable original trigger.
    """
    from trading.futures_physical_close_pending import FIELD, REPORT_ROW_FIELDS, validate_physical_pending
    from trading.futrend_cash_batch_plan import decimal_text
    from trading.futures_math import calc_unrealized_pnl, price_move_pct
    from trading.fee_math import safe_proportional_fee

    carrier = validate_physical_pending(row[FIELD], row=row, bot_name=bot_name,
        mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)
    matches = [f for f in carrier['fragments'] if f['consumer_id'] == consumer_id]
    if len(matches) != 1:
        raise ValueError('exact original physical fragment required')
    fragment = matches[0]
    if fragment['price_basis'] == 'unknown' or fragment['fee_basis'] != 'observed':
        raise ValueError('actual execution price and observed fee required')
    funding = float(decimal_text(funding_cost_decimal))
    if not math.isfinite(funding):
        raise ValueError('actual funding cost is not representable by original trade math')
    basis, report = fragment['accounting_basis'], fragment['reporting_snapshot']
    recovery_report = fragment['reporting_origin'] == 'recovery'
    if recovery_report:
        reason = ('Partial Take-Profit [recovery]' if fragment['kind'] == 'partial'
            else 'Trend recovery (original reason unknown)')
        if (any(report[key] is not None for key in REPORT_ROW_FIELDS)
                or report['trigger_move_pct'] is not None or report['liquidation_price'] is not None
                or report['reason'] != reason):
            raise ValueError('recovery report must retain unknown original trigger metadata')
    entry, close = basis['entry_price'], fragment['execution_price']
    closed, original = fragment['closed_contracts'], basis['original_contracts']
    leverage, side = basis['leverage'], carrier['position_type']
    # Frozen by the physical stage from the actual original preimage, retaining
    # missing-key fallback versus explicit None. Partial None must defer.
    initial_entry_fee = basis['entry_fee_operand']
    if type(initial_entry_fee) not in (int, float) or not math.isfinite(initial_entry_fee):
        raise ValueError('original entry-fee operand is unavailable')
    close_fee = fragment['execution_fee_usdt']
    partial = fragment['kind'] == 'partial'
    if partial:
        # Same multiplication/division order as the original partial policy.
        notional_partial = closed * basis['contract_size'] * entry
        margin = notional_partial / max(leverage, 1)
        _require_representable_original_math(entry, close, margin, leverage, side)
        pnl, _ = calc_unrealized_pnl(entry, close, margin, leverage, side)
        entry_fee = safe_proportional_fee(initial_entry_fee, closed, original,
            partial_sold=False)
        profit = round(pnl - entry_fee - close_fee - funding, 2)
        move = price_move_pct(entry, close, side) if recovery_report else report['trigger_move_pct']
        if type(move) not in (int, float) or not math.isfinite(move):
            raise ValueError('original partial trigger move is unavailable')
    else:
        margin = basis['pre_fragment_margin']
        if fragment['observed_remaining_contracts'] > 0:
            # Exactly the actual stage's residual-margin equation. This new
            # partial-fill case must never book the entire pre-close margin.
            remaining_margin = margin * (fragment['observed_remaining_contracts']
                / basis['pre_fragment_contracts'])
            margin -= remaining_margin
        _require_representable_original_math(entry, close, margin, leverage, side)
        pnl, _ = calc_unrealized_pnl(entry, close, margin, leverage, side)
        entry_fee = safe_proportional_fee(initial_entry_fee, closed, original,
            partial_sold=report['partial_sold'])
        profit = round(pnl - entry_fee - close_fee - funding, 4)
        move = price_move_pct(entry, close, side)
    fees = entry_fee + close_fee
    if not all(math.isfinite(x) for x in (margin, pnl, entry_fee, profit, move, fees)):
        raise ValueError('original physical operands cannot produce a finite real trade')

    result = dict(bot_name=bot_name, mode_is_sim=mode_is_sim, symbol=symbol,
        buy_price=entry, sell_price=close, buy_time=carrier['buy_time'],
        sell_time=fragment['observed_close_time'], profit_pct=move,
        profit_usdt=profit, invested_usdt=margin, reason=report['reason'],
        is_futures=True, position_type=side, leverage=leverage,
        funding_paid=funding, is_partial=partial, fees_usdt=fees,
        exchange_order_id=fragment['order_id'], entry_id=carrier['entry_id'])
    for key in ('entry_quality_score', 'entry_quality_label', 'entry_quality_reasons'):
        result[key] = report[key]
    if partial:
        for key in ('rsi_15m', 'rsi_1h', 'rsi_4h', 'change_pct', 'btc_trend', 'fear_greed'):
            result[key] = report[key]
        result['liquidation_price'] = report['liquidation_price']
    elif recovery_report:
        # Actual fill movement is not an observed historical MFE/MAE series.
        result.update(mfe_pct=None, mae_pct=None, giveback_pct=None)
    else:
        # Original full-close extrema include the actual fill movement.
        result['mfe_pct'] = max(0.0, move, _original_finite_default(report['max_profit_pct']))
        result['mae_pct'] = min(0.0, move, _original_finite_default(report['min_profit_pct']))
        result['giveback_pct'] = max(0.0, result['mfe_pct'] - move)
    return result
