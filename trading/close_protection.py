"""Shared quote-dependent checks before a futures protection close."""

UNPRICED_PROTECTION_REASON = "Liq protection (unverified entry basis)"


def matches_unpriced_protection_snapshot(current, observed) -> bool:
    """Check quote-dependent fields after the caller's generation check."""
    return (
        isinstance(current, dict)
        and current.get("buy_time") == observed.get("buy_time")
        and current.get("position_type") == observed.get("position_type")
        and current.get("entry_price_unverified") is True
        and not current.get("verified_flat_pending_accounting")
    )
