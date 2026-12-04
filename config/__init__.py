"""Shared configuration helpers."""


def resolve_ccxt_exchange(ccxt_module, exchange_name: str):
    """Select the CCXT class without reading credentials or creating a client."""
    return getattr(ccxt_module, {"gateio": "gate"}.get(exchange_name, exchange_name))
