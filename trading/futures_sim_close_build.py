"""Loaded-code provenance for the original FUTURES SIM close and first booking."""

from hashlib import sha256
from contextlib import closing
import json
import math
import re
import sys
import time

from trading.futures_sim_entry_build import _EntryBuild, _bind_manifest_roles


_ORIGINS = {False: "full_close", True: "partial_close"}
_DIRECT_BOOKING_ROLES = ("full_close", "launcher_close")
_QUOTE_ROLES = frozenset(("exit_monitor", "partial_dispatch", "ticker_get"))
_MAX_PROOF_BYTES = 4096
_ORIGIN_DB_BUDGET_S = .05
_launcher_build = None


def _runtime_targets(owner):
    from bot_utils.ticker_cache import TickerCache
    from core import database
    from trading import futures_partial_exit_policy

    return (
        ("full_close", owner, "_execute_full_close"),
        ("partial_close", futures_partial_exit_policy, "execute_futures_partial_tp"),
        ("full_recovery", owner, "_record_offline_close"),
        ("partial_recovery", owner, "_retry_pending_partial_accounting"),
        ("trade_commit", database, "save_trade_db"),
        ("exit_monitor", owner, "_check_position_exits"),
        ("partial_dispatch", owner, "_execute_partial_tp"),
        ("ticker_get", TickerCache, "get"),
    )


def _launcher_targets():
    from core import database
    from launcher.core import positions

    return (("launcher_close", positions, "_direct_close_remaining_futures"),
            ("trade_commit", database, "save_trade_db"))


def bind_futures_sim_close_build(owner, root, build_info):
    if owner.BOT_NAME != "FUTURES" or owner.simulation is not True:
        return None
    targets = _runtime_targets(owner)
    pin = _bind_manifest_roles(root, build_info, targets)
    if pin is None:
        base_targets = tuple(target for target in targets if target[0] not in _QUOTE_ROLES)
        pin = _bind_manifest_roles(root, build_info, base_targets)
    return pin


def bind_launcher_futures_sim_booking_build(root, build_info):
    global _launcher_build
    _launcher_build = _bind_manifest_roles(root, build_info, _launcher_targets())


def _digest(value):
    return sha256(_canonical(value).encode("utf-8")).hexdigest()


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _fragment_identity(row):
    identity = {}
    for name in ("entry_id", "symbol", "buy_time", "sell_time", "position_type", "reason"):
        value = row[name]
        if type(value) is not str or not value or len(value) > 256:
            raise ValueError("invalid FUTURES SIM close identity")
        identity[name] = value
    identity["is_partial"] = bool(row.get("is_partial", False))
    identity["exchange_order_id"] = row.get("exchange_order_id")
    identity["funding_evidence_json"] = row["funding_evidence_json"]
    for name in ("buy_price", "sell_price", "profit_pct", "profit_usdt", "invested_usdt",
                 "leverage", "liquidation_price", "fees_usdt", "funding_paid"):
        value = row[name]
        if value is None and name == "liquidation_price":
            identity[name] = None
        elif type(value) in (int, float) and math.isfinite(value):
            identity[name] = float(value) or 0.0
        else:
            raise ValueError("invalid FUTURES SIM close financial identity")
    return _digest(identity)


def _matched_role(pin, frame, name):
    if type(pin) is not _EntryBuild:
        return None
    return next((role for role in pin.roles
                 if role.name == name and role.matches_frame(frame) and role.is_current()), None)


def _bot_pin(owner):
    if getattr(owner, "BOT_NAME", None) == "FUTURES" and getattr(owner, "simulation", None) is True:
        return getattr(owner, "_futures_sim_close_build", None)
    return None


def _exit_ticker_role(owner, pin):
    from bot_utils.ticker_cache import TickerCache

    if type(pin) is not _EntryBuild or type(owner.ticker_cache) is not TickerCache:
        return None
    return next((item for item in pin.roles if item.name == "ticker_get" and item.is_current()
                 and getattr(owner.ticker_cache.get, "__func__", None) is item.function), None)


def supports_futures_sim_exit_quote(owner):
    return owner.ex.id == "mexc" and _exit_ticker_role(owner, _bot_pin(owner)) is not None


def capture_futures_sim_exit_quote(owner, row, fill_price, *, is_partial):
    """Accept the current monitor's original ticker at its simulated fill."""
    try:
        from trading.futures_sim_exit_quote import make_futures_sim_exit_quote
        from trading.original_runtime_capture import invoke_original

        pin = _bot_pin(owner)
        origin = sys._getframe(1)
        path = _ORIGINS[is_partial]
        role = _matched_role(pin, origin, path)
        if (role is None or origin.f_locals.get("self") is not owner or origin.f_locals.get("d") is not row
                or _exit_ticker_role(owner, pin) is None or owner.ex.id != "mexc"):
            return None
        frame = origin.f_back
        if is_partial:
            if (frame.f_code is not invoke_original.__code__ or frame.f_globals is not invoke_original.__globals__
                    or frame.f_locals.get("host") is not owner or frame.f_locals.get("function") is not role.function
                    or frame.f_locals.get("kind") != "private_partial_tp"):
                return None
            frame = frame.f_back
            if _matched_role(pin, frame, "partial_dispatch") is None:
                return None
            frame = frame.f_back
        if _matched_role(pin, frame, "exit_monitor") is None or frame.f_locals.get("self") is not owner:
            return None
        observed = frame.f_locals
        entry_id = row.get("entry_id")
        if (not entry_id or observed.get("d", {}).get("entry_id") != entry_id
                or observed.get("sym") != origin.f_locals.get("sym") or observed.get("curr") != fill_price):
            return None
        return make_futures_sim_exit_quote(observed["symbol_full"], observed.get("ticker"),
                                           observed.get("exit_quote_timing"), fill_price)
    except (AttributeError, KeyError, RuntimeError, TypeError, ValueError, OverflowError):
        return None


def publish_futures_sim_close_origin(owner, trade, *, is_partial):
    """Publish a receipt only at the original close after its WAL acknowledgement."""
    from core.database import DB_PATH
    from sqlite_safety import commit_sqlite_before_deadline, execute_sqlite_before_deadline, open_sqlite_rw
    from trading.funding_evidence import serialize_funding_evidence

    try:
        pin = _bot_pin(owner)
        frame = sys._getframe(1)
        path = _ORIGINS[is_partial]
        role = _matched_role(pin, frame, path)
        payload_name, ack_name = (("partial_trade", "state_persisted") if is_partial
                                  else ("trade_row", "pending_persisted"))
        if (role is None or frame.f_locals.get("self") is not owner
                or frame.f_locals.get(payload_name) is not trade or frame.f_locals.get(ack_name) is not True
                or frame.f_locals.get("d", {}).get("entry_id") != trade.get("entry_id")):
            return
        funding_json = serialize_funding_evidence(
            trade.get("funding_evidence"), bot_name="FUTURES", mode_is_sim=True, is_futures=True,
            is_partial=is_partial, **{key: trade[key] for key in (
                "symbol", "entry_id", "buy_time", "sell_time", "exchange_order_id", "funding_paid",
            )},
        )
        fragment_digest = _fragment_identity({**trade, "funding_evidence_json": funding_json})
        quote = frame.f_locals.get("exit_quote")
        proof = dict(path=path, process_build=pin.describe((role,)), fragment_sha256=fragment_digest)
        if quote is not None:
            from trading.futures_sim_exit_quote import project_futures_sim_exit_quote

            try:
                project_futures_sim_exit_quote(quote, trade)
            except (KeyError, TypeError, ValueError, OverflowError):
                pass
            else:
                quote_roles = {"exit_monitor", "ticker_get"}
                if is_partial:
                    quote_roles.add("partial_dispatch")
                proof["process_build"] = pin.describe((role, *(item for item in pin.roles if item.name in quote_roles)))
                proof["exit_quote"] = quote
        receipt = _canonical(proof)
        deadline = time.monotonic() + _ORIGIN_DB_BUDGET_S
        with closing(open_sqlite_rw(DB_PATH, timeout=_ORIGIN_DB_BUDGET_S, deadline=deadline)) as conn:
            execute_sqlite_before_deadline(
                conn, deadline,
                "INSERT INTO sim_trade_close_origin (fragment_sha256, proof, proof_sha256) VALUES (?,?,?) "
                "ON CONFLICT(fragment_sha256) DO NOTHING",
                (fragment_digest, receipt, sha256(receipt.encode("utf-8")).hexdigest()),
            ).close()
            commit_sqlite_before_deadline(conn, deadline)
    except (AttributeError, KeyError, RuntimeError, TypeError, ValueError, OverflowError):
        return


def capture_futures_sim_booking_build():
    """Describe the loaded booking process at the original accounting INSERT."""
    try:
        commit = sys._getframe(1)
        frame = commit.f_back
        paths = _DIRECT_BOOKING_ROLES
        wrapper = cleanup = None
        from trading.original_recovery_capture import observe_native_recovery_call
        from trading.original_service_port_capture import invoke_original_port

        if (frame.f_code is observe_native_recovery_call.__code__
                and frame.f_globals is observe_native_recovery_call.__globals__
                and frame.f_locals.get("role") == "service.save_trade_db"):
            wrapper, frame = frame, frame.f_back
            paths = ("full_recovery", "partial_recovery")
        elif (frame.f_code is invoke_original_port.__code__
                and frame.f_globals is invoke_original_port.__globals__
                and frame.f_locals.get("service") == "service.save_partial_trade"):
            wrapper, frame = frame, frame.f_back
            paths = ("partial_close",)
        elif frame.f_code.co_name == "_cleanup_futures_state_then_claim":
            cleanup, frame = frame, frame.f_back
            paths = ("launcher_close",)
        pin = _bot_pin(frame.f_locals.get("self"))
        if (pin is None and frame.f_locals.get("bot_name") == "FUTURES"
                and frame.f_locals.get("sim_only") is True):
            pin = _launcher_build
        commit_role = _matched_role(pin, commit, "trade_commit")
        if commit_role is not None and (wrapper is None or wrapper.f_locals.get("function") is commit_role.function):
            for path in paths:
                caller = _matched_role(pin, frame, path)
                if caller is not None and (cleanup is None
                        or any(cleanup.f_code is code for code in caller.code.co_consts)):
                    return dict(path=path, process_build=pin.describe((caller, commit_role)))
    except (AttributeError, RuntimeError, TypeError, ValueError):
        pass
    return None


def capture_cross_sim_booking_build():
    """Bind the actual CROSS first insert, including a launcher retry after a restart."""
    from trading.original_recovery_capture import observe_native_recovery_call
    from trading.original_service_port_capture import invoke_original_port

    commit = sys._getframe(1)
    caller = commit.f_back
    partial = commit.f_locals.get("is_partial") is True
    wrapper = None
    partial_path = None
    if partial:
        if (caller.f_code is invoke_original_port.__code__ and caller.f_globals is invoke_original_port.__globals__
                and caller.f_locals.get("service") == "service.save_partial_trade"):
            partial_path = "cross_partial_close"
        elif (caller.f_code is observe_native_recovery_call.__code__
                and caller.f_globals is observe_native_recovery_call.__globals__
                and caller.f_locals.get("role") == "service.save_trade_db"):
            partial_path = "cross_partial_recovery"
        if partial_path is not None:
            wrapper, caller = caller, caller.f_back
    owner = caller.f_locals.get("self")
    if (getattr(owner, "BOT_NAME", None) == "CROSS" and owner.simulation is True):
        if partial:
            if partial_path is None or (partial_path == "cross_partial_close" and wrapper.f_locals.get("host") is not owner):
                return None
            pin, path = getattr(owner, "_cross_sim_partial_exit_build", None), partial_path
        else:
            pin, path = getattr(owner, "_cross_sim_booking_build", None), "cross_close"
    elif partial_path is None and caller.f_locals.get("bot_name") == "CROSS" and caller.f_locals.get("sim_only") is True:
        if partial:
            pending = caller.f_locals.get("retry_item")
            if (type(pending) is not dict or pending.get("is_partial") is not True
                    or not pending.get("entry_id") or pending["entry_id"] != commit.f_locals.get("entry_id")
                    or pending.get("symbol") != commit.f_locals.get("symbol")):
                return None
        pin, path = _launcher_build, "launcher_close"
    else:
        return None
    writer = _matched_role(pin, commit, "trade_commit")
    site = _matched_role(pin, caller, path)
    if (writer and site and (path in ("launcher_close", "cross_partial_close") or site.container is owner)
            and (wrapper is None or wrapper.f_locals.get("function") is writer.function)):
        return dict(path=path, process_build=pin.describe((site, writer)))
    return None


def _valid_cross_booking(booking, *, is_partial):
    paths = ("cross_partial_close", "cross_partial_recovery", "launcher_close") if is_partial else ("cross_close", "launcher_close")
    return (type(booking) is dict and set(booking) == {"path", "process_build"}
            and booking["path"] in paths
            and _valid_process_build(booking["process_build"], (booking["path"], "trade_commit")))


def stage_cross_sim_booking(connection, trade_id, facts_digest, booking, *, is_partial=False):
    if not _valid_cross_booking(booking, is_partial=is_partial):
        return
    raw = _canonical(dict(schema_version=1, facts_sha256=facts_digest, booking=booking))
    connection.execute("INSERT INTO sim_trade_fragment_build (trade_id, proof, proof_sha256) VALUES (?,?,?)",
                       (trade_id, raw, sha256(raw.encode("utf-8")).hexdigest()))


def read_cross_sim_booking(connection, fragment, *, is_partial=False):
    value = _read_receipt(connection,
        "SELECT CASE WHEN length(CAST(proof AS BLOB))<=? THEN proof END, proof_sha256 "
        "FROM main.sim_trade_fragment_build WHERE trade_id=?", fragment["trade_id"])
    if value is None:
        return None
    if (type(value) is not dict or set(value) != {"schema_version", "facts_sha256", "booking"}
            or type(value["schema_version"]) is not int or value["schema_version"] != 1
            or value["facts_sha256"] != fragment["facts_sha256"]
            or not _valid_cross_booking(value["booking"], is_partial=is_partial)):
        raise ValueError("invalid CROSS booking build")
    return value["booking"]["process_build"]


def _valid_process_build(value, roles):
    if type(value) is not dict or set(value) != {"deploy_build_id", "deploy_manifest_sha256", "loaded_roles"}:
        return False
    digests = value["loaded_roles"]
    return (type(value["deploy_build_id"]) is str and re.fullmatch(r"[0-9a-f]{16}", value["deploy_build_id"])
            and type(digests) is dict and set(digests) == set(roles)
            and all(type(digest) is str and re.fullmatch(r"[0-9a-f]{64}", digest)
                    for digest in (value["deploy_manifest_sha256"], *digests.values())))


def _valid_origin(value, trade):
    from trading.futures_sim_exit_quote import project_futures_sim_exit_quote

    required = {"path", "process_build", "fragment_sha256"}
    if type(value) is not dict or set(value) not in (required, required | {"exit_quote"}):
        return False
    path = _ORIGINS[bool(trade["is_partial"])]
    roles = {path}
    if "exit_quote" in value:
        project_futures_sim_exit_quote(value["exit_quote"], trade)
        roles.update(("exit_monitor", "ticker_get"))
        if trade["is_partial"]:
            roles.add("partial_dispatch")
    return (value["path"] == path and _valid_process_build(value["process_build"], roles)
            and value["fragment_sha256"] == _fragment_identity(trade))


def _valid_booking(value, trade):
    if type(value) is not dict or set(value) != {"path", "process_build"}:
        return False
    paths = (("partial_close", "partial_recovery") if trade["is_partial"] else ("full_close", "full_recovery"))
    path = value["path"]
    return path in (*paths, "launcher_close") and _valid_process_build(value["process_build"], (path, "trade_commit"))


def _read_receipt(connection, sql, key):
    row = connection.execute(sql, (_MAX_PROOF_BYTES, key)).fetchone()
    if row is None:
        return None
    proof, digest = row
    if type(proof) is not str or sha256(proof.encode("utf-8")).hexdigest() != digest:
        raise ValueError("FUTURES SIM receipt digest conflict")
    return json.loads(proof)


def stage_futures_sim_close_build(connection, facts, facts_digest, booking):
    """Stage a forward-only receipt in the original trade transaction."""
    trade = facts["trade"]
    fragment_digest = _fragment_identity(trade)
    origin = _read_receipt(connection, "SELECT CASE WHEN length(CAST(proof AS BLOB))<=? THEN proof END, "
                           "proof_sha256 FROM sim_trade_close_origin WHERE fragment_sha256=?", fragment_digest)
    if origin is not None and not _valid_origin(origin, trade):
        raise ValueError("FUTURES SIM origin receipt conflicts with booked fragment")
    booking = booking if _valid_booking(booking, trade) else None
    if origin is None and booking is None:
        return
    record = _canonical(dict(schema_version=1, facts_sha256=facts_digest, booking=booking, origin=origin))
    connection.execute("INSERT INTO sim_trade_fragment_build (trade_id, proof, proof_sha256) VALUES (?,?,?)",
                       (facts["trade_id"], record, sha256(record.encode("utf-8")).hexdigest()))


def read_futures_sim_close_build(connection, facts, facts_digest):
    try:
        value = _read_receipt(connection,
            "SELECT CASE WHEN length(CAST(proof AS BLOB))<=? THEN proof END, proof_sha256 "
            "FROM sim_trade_fragment_build WHERE trade_id=?", facts["trade_id"])
        if value is None:
            return None
        trade = facts["trade"]
        if (type(value) is not dict or set(value) != {"schema_version", "facts_sha256", "booking", "origin"}
                or type(value["schema_version"]) is not int or value["schema_version"] != 1
                or value["facts_sha256"] != facts_digest or (value["booking"] is None and value["origin"] is None)
                or (value["booking"] is not None and not _valid_booking(value["booking"], trade))
                or (value["origin"] is not None and not _valid_origin(value["origin"], trade))):
            raise ValueError("invalid FUTURES SIM close build")
        return value
    except (KeyError, TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise ValueError("invalid_futures_sim_close_build") from exc
