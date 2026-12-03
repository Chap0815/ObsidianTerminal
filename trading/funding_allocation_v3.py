"""Stable public ABI; the sole algorithm owner is immutable funding_allocation_v3_r1.

Future math changes add a separate r2 owner/profile; retained r1 stays readable.
No active module/global substitution and no duplicate algorithm implementation.
"""
from trading.funding_allocation_v3_r1 import (
    MAX_DEALS, MAX_CONSUMERS, MAX_BYTES, MAX_FRONTIER, CHARGE, OPEN, AUTHORITY_FIELDS,
    authority_flags, shape, token, native_id, refs, decimal_fraction, rational,
    pack, resolve_allocation_v3,
)
