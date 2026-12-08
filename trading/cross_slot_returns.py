"""CROSS crash-filter marks owned by a committed rebalance slot."""

import math

_MAX_SLOT_LEGS = 128


def _positive(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ValueError("positive CROSS slot mark/weight required")
    return float(value)


def _opening(value):
    from core.database import _trade_timestamp_db

    if type(value) is not str or len(value) != 19:
        raise ValueError("canonical CROSS slot opening required")
    return _trade_timestamp_db(value, "CROSS slot opening")[0]


def extend_slot_basis(active, plan, *, previous, new_slot):
    """Freeze actual membership and allocation weights for the upcoming slot."""
    if not new_slot and previous is None:
        return None
    basis = {} if new_slot else dict(previous)
    planned = {
        (leg["base"], leg["entry_id"], leg["side"]): leg
        for leg in (plan["retained"] + plan["entries"] if new_slot else plan["entries"])
    }
    for base, row in active.items():
        identity, side = row.get("entry_id"), row.get("position_type")
        try:
            opened_at = _opening(row.get("buy_time"))
            if type(identity) is not str or not identity:
                return None
            if identity in basis:
                if not _matches_leg(basis[identity], base, side, opened_at):
                    return None
                continue
            leg = planned.get((base, identity, side))
            if leg is None or ("buy_time" in leg and leg["buy_time"] != opened_at):
                return None
            if new_slot:
                mark = _positive(plan["signal_prices"][base][-1])
            else:
                # An intraperiod entry starts contributing from its execution.
                mark = _positive(row.get("buy"))
            weight = _positive(_positive(row.get("invested_usdt")) * _positive(row.get("leverage")))
        except (KeyError, IndexError, OverflowError, ValueError):
            return None
        basis[identity] = [base, side, mark, weight, opened_at]
    return basis if len(basis) <= _MAX_SLOT_LEGS else None


def validate_slot_basis(basis):
    if type(basis) is not dict or len(basis) > _MAX_SLOT_LEGS:
        raise ValueError("invalid CROSS committed slot basis")
    for identity, leg in basis.items():
        if (type(identity) is not str or not 1 <= len(identity) <= 64
                or type(leg) is not list or len(leg) != 5
                or type(leg[0]) is not str or not 1 <= len(leg[0]) <= 64
                or leg[1] not in ("LONG", "SHORT")):
            raise ValueError("invalid CROSS committed slot generation")
        _positive(leg[2])
        _positive(leg[3])
        _opening(leg[4])
    return basis


def _matches_leg(leg, base, side, opened_at):
    return leg[:2] == [base, side] and leg[4] == opened_at


def matches_slot_generations(basis, active):
    if basis is None:
        return False
    for base, row in active.items():
        identity = row.get("entry_id")
        if (type(identity) is not str or identity not in basis
                or not _matches_leg(basis[identity], base, row.get("position_type"), row.get("buy_time"))):
            return False
    return True


def slot_return(basis, active, closed_legs, prices):
    if not matches_slot_generations(basis, active):
        return None
    ending = {}
    for base, row in active.items():
        identity = row["entry_id"]
        try:
            # Older held legs may be excluded by the current universe scan.
            # Preserve the existing monitor mark for those legs.
            series = prices.get(base)
            ending[identity] = _positive(series[-1] if series else row.get("last_price"))
        except (OverflowError, ValueError):
            return None
    for closed in closed_legs:
        if closed.entry_id is None:
            if any(leg[:2] == [closed.base, closed.side] for leg in basis.values()):
                return None
            continue
        if closed.entry_id not in basis:
            continue
        if closed.entry_id in ending or not _matches_leg(
            basis[closed.entry_id], closed.base, closed.side, closed.buy_time,
        ):
            return None
        try:
            ending[closed.entry_id] = _positive(closed.price)
        except (OverflowError, ValueError):
            return None
    if not basis or ending.keys() != basis.keys():
        return None
    scale = max(leg[3] for leg in basis.values())
    try:
        moves = []
        weights = []
        for identity, (_, side, opening, weight, _opened_at) in basis.items():
            normalized = weight / scale
            move = ending[identity] / opening - 1.0
            weights.append(normalized)
            moves.append((move if side == "LONG" else -move) * normalized)
        value = math.fsum(moves) / math.fsum(weights)
    except (OverflowError, ValueError, ZeroDivisionError):
        return None
    return value if math.isfinite(value) else None
