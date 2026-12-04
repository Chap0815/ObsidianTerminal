"""Durable launcher request bound to one CROSS runtime identity."""

from dataclasses import dataclass
import json
import math
import re


REQUEST_PARAM = "FORCE_REBALANCE_SCOPED"
ACK_PARAM = "FORCE_REBALANCE_SCOPED_APPLIED"


def read_scoped_requests() -> tuple[str, str]:
    """Read current request and ACK from one SQLite snapshot across processes."""
    from core.database import get_connection

    rows = get_connection().execute(
        "SELECT param_name, CASE WHEN length(CAST(param_value AS BLOB)) <= 256 "
        "THEN param_value END FROM main.bot_params "
        "WHERE bot_name='CROSS' AND param_name IN (?, ?)",
        (REQUEST_PARAM, ACK_PARAM),
    ).fetchall()
    values = {name: value for name, value in rows if type(value) is str}
    return values.get(REQUEST_PARAM, ""), values.get(ACK_PARAM, "")


@dataclass(frozen=True)
class CrossRebalanceRequest:
    pid: int
    run_id: str
    simulation: bool
    token: float

    def __post_init__(self):
        if (
            type(self.pid) is not int or not 0 < self.pid <= 0xFFFFFFFF
            or type(self.run_id) is not str or re.fullmatch(r"[0-9a-f]{32}", self.run_id) is None
            or type(self.simulation) is not bool
            or type(self.token) is not float or not math.isfinite(self.token) or self.token <= 0
        ):
            raise ValueError("invalid CROSS rebalance runtime or token")

    def matches(self, pid, run_id, simulation) -> bool:
        return (
            type(pid) is int and pid == self.pid
            and run_id == self.run_id and simulation is self.simulation
        )

    def encode(self) -> str:
        return json.dumps(vars(self), sort_keys=True, separators=(",", ":"), allow_nan=False)

    @classmethod
    def decode(cls, raw):
        if type(raw) is not str or not 1 <= len(raw) <= 256:
            return None
        try:
            request = cls(**json.loads(raw))
            return request if request.encode() == raw else None
        except (TypeError, ValueError, RecursionError):
            return None
