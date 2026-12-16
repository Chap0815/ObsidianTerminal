"""CROSS recovery input and generation fences; no simulated fills or ACKs."""
from contextlib import closing, nullcontext
from dataclasses import asdict
from threading import get_ident
from datetime import datetime
import json
import math

from trading import cross_rebalance_journal as journal


class EntryIdentityConflict(journal.RecoveryConflict):
    """The frozen opening ID is already present in the ledger or a mirror."""


def _has_booked_entry_id(connection, entry_id):
    return connection.execute(
        'SELECT 1 FROM main.trades WHERE entry_id=? LIMIT 1', (entry_id,),
    ).fetchone() is not None


def unfunded_cross_opening_time(row):
    if not isinstance(row, dict) or any(
        type(row.get(key)) not in (float, int) or row[key] != 0.0
        for key in ('funding_paid', 'fees_paid', 'initial_entry_fee')
    ):
        return None
    opened = row.get('buy_time')
    return opened if type(opened) is str and opened else None


def unsubmitted_open_claim(connection, base, entry_id, client_order_id, side):
    from core.database import _literal_symbol_match_params, _strict_claim_extra_object
    from core.futures_bot_reconcile import _matches_unsubmitted_provisional_row

    rows = connection.execute(
        """SELECT * FROM main.bot_open_positions WHERE bot_name='CROSS'
             AND (symbol=? OR symbol LIKE ? ESCAPE '!' OR symbol LIKE ? ESCAPE '!')
             AND state NOT IN ('CLOSED', 'FLAT')""", _literal_symbol_match_params(base),
    ).fetchall()
    if len(rows) != 1 or rows[0]['symbol'] != base or rows[0]['state'] != 'OPEN':
        return None
    claim = dict(rows[0])
    extra = _strict_claim_extra_object(claim['extra_json'])
    if extra is None or unfunded_cross_opening_time({**extra, 'buy_time': claim['buy_time']}) is None:
        return None
    if not _matches_unsubmitted_provisional_row(
        {**extra, 'position_type': claim['position_type']}, entry_id, client_order_id, side,
    ):
        return None
    return claim


def release_booked_unsubmitted_claim(connection, base, symbol, side, entry_id, client_order_id, expected_claim):
    from core.database import (
        CROSS_BOOKED_ENTRY_NO_SUBMIT, _assert_no_physical_claim_delete_db,
        _portfolio_reservation_matches_intent_db,
    )

    if expected_claim is None or connection.in_transaction:
        return False
    with connection:
        connection.execute('BEGIN IMMEDIATE')
        if unsubmitted_open_claim(connection, base, entry_id, client_order_id, side) != expected_claim:
            return False
        intent = connection.execute(
            """SELECT 1 FROM main.order_intents WHERE intent_id=? AND bot_name='CROSS' AND mode='LIVE'
                 AND symbol=? AND direction=? AND client_order_id=? AND status='FINALIZED'
                 AND filled_amount=0 AND filled_notional=0 AND fee_usdt=0 AND exchange_order_id IS NULL
                 AND fallback_client_order_id IS NULL AND fallback_exchange_order_id IS NULL
                 AND fallback_filled_amount=0 AND fallback_filled_notional=0 AND fallback_fee_usdt=0
                 AND fallback_notional_complete=0
                 AND NOT EXISTS (SELECT 1 FROM main.order_intent_recovery_state r
                                  WHERE r.intent_id=order_intents.intent_id)
                 AND last_error LIKE 'entry order not submitted:%'""", (entry_id, symbol, side, client_order_id),
        ).fetchone()
        reservation = connection.execute('SELECT * FROM main.portfolio_reservations WHERE intent_id=?', (entry_id,)).fetchone()
        if (intent is None or not _has_booked_entry_id(connection, entry_id) or reservation is None
                or not _portfolio_reservation_matches_intent_db(
                    reservation, intent_id=entry_id, bot_name='CROSS', mode='LIVE', symbol=symbol,
                    allowed_statuses=frozenset(('RELEASED',)),
                )):
            return False
        if connection.execute(
            "SELECT 1 FROM main.futures_state WHERE bot_name='CROSS' AND (symbol IN (?, ?) OR entry_id=?) LIMIT 1",
            (base, symbol, entry_id),
        ).fetchone() is not None:
            return False
        _assert_no_physical_claim_delete_db(connection, 'CROSS', base, aliases=True)
        removed = connection.execute(
            "DELETE FROM main.bot_open_positions WHERE bot_name='CROSS' AND symbol=?", (base,),
        )
        if removed.rowcount != 1:
            return False
        # A restart must be able to discard the old JSON even if it was not
        # rewritten after this commit. This is local proof of no submission.
        marker = connection.execute('UPDATE main.order_intents SET last_error=? WHERE intent_id=?',
                                    (CROSS_BOOKED_ENTRY_NO_SUBMIT + expected_claim['buy_time'], entry_id))
        if marker.rowcount != 1:
            raise journal.RecoveryConflict('CROSS no-submit receipt could not be recorded')
        return True


def _mirrors_hold_entry_ids(connection, entry_ids):
    """Either durable position mirror can reserve an ID before state reload."""
    if not entry_ids:
        return False
    placeholders = ','.join('?' for _ in entry_ids)
    return connection.execute(f'''
        SELECT 1 FROM main.futures_state WHERE entry_id IN ({placeholders})
        UNION ALL
        SELECT 1 FROM main.bot_open_positions AS position
        CROSS JOIN json_each(CASE WHEN json_valid(position.extra_json) THEN position.extra_json ELSE '{{}}' END) AS field
        WHERE UPPER(TRIM(COALESCE(position.state, ''))) NOT IN ('CLOSED', 'FLAT')
          AND field.key = 'entry_id' AND field.type = 'text' AND field.value IN ({placeholders})
        LIMIT 1
    ''', (*entry_ids, *entry_ids)).fetchone() is not None


def make_plan(host, *, operation_id, kind, target_payload, book, params, sym_map,
              prices, planned=None):
    from core.cross_bot import CrossBot
    from core.database import get_connection
    from trading.entry_lifecycle import new_entry_id
    from trading.execution_quality import make_client_order_id
    state_rows = host.state.get_all()
    rows = CrossBot._active_legs(host, state_rows)
    connection = get_connection()
    target = {base: side for bases, side in ((book.longs,'LONG'),(book.shorts,'SHORT'))
              for base in bases}
    closes = [];retained=[]
    for base, row in rows.items():
        side = row.get('position_type','LONG')
        if target.get(base) != side and kind == 'rebalance':
            identity = row.get('entry_id')
            if type(identity) is not str or not identity:
                raise journal.RecoveryConflict('exact close generation required before mutation')
            closes.append(dict(base=base, entry_id=identity, side=side,
                amount=row.get('amount'), margin=row.get('invested_usdt'),
                buy_time=row.get('buy_time')))
        else:
            retained.append(dict(base=base,entry_id=row.get('entry_id'),side=side,
                amount=row.get('amount'),margin=row.get('invested_usdt'),buy_time=row.get('buy_time')))

    candidates = (list(planned) if planned is not None else
                  [(base,side) for base,side in target.items()
                   if base not in rows or rows[base].get('position_type','LONG') != side])
    reserved_ids = {row.get('entry_id') for row in state_rows.values() if isinstance(row, dict)}
    mode = 'SIM' if host.simulation else 'LIVE'
    entries = []
    for base, side in candidates:
        for _ in range(4):
            # Reserve an identity without starting an entry watchdog.
            entry_id = new_entry_id()
            if entry_id in reserved_ids or _has_booked_entry_id(connection, entry_id):
                continue
            if _mirrors_hold_entry_ids(connection, (entry_id,)):
                continue
            if connection.execute(
                'SELECT 1 FROM main.order_intents WHERE intent_id=? LIMIT 1', (entry_id,),
            ).fetchone() is None:
                break
        else:
            raise journal.RecoveryConflict(f'unused CROSS {mode} entry generation unavailable')
        reserved_ids.add(entry_id)
        entries.append(dict(base=base, symbol=sym_map.get(base), side=side,
            entry_id=entry_id, client_order_id=make_client_order_id(entry_id,'entry',host.BUY_PREFIX)))
    before_state=CrossBot._cross_rebalance_state_proof(host)
    if type(before_state) is not str:
        raise journal.RecoveryConflict('known original CROSS before state required')
    value = dict(version=2,operation_id=operation_id,kind=kind,
        before_state_sha256=journal._digest(before_state),
        before_claims_sha256=journal.claims_digest(connection),
        target_sha256=journal._digest(target_payload),book=asdict(book),params=asdict(params),
        symbol_map={base:sym_map.get(base) for base in target},
        # This snapshot is historical signal DATA only. Recovery supplies a new
        # original universe/quote snapshot and never treats these as live quotes.
        signal_prices={base:list(prices.get(base,())) for base in target},
        closes=closes,retained=retained,entries=entries)
    journal._plain(value,limit=journal._MAX_PLAN)
    return value


def planned_entry(host, authority, base, full, side):
    owner = journal.current_owner(host)
    if authority.owner is not host or authority.owner_nonce != owner.nonce:
        raise journal.RecoveryConflict('live admitted CROSS entry authority required')
    from core.database import get_connection
    connection = get_connection()
    row = journal.read_operation(connection,authority.operation_id)
    if (row is None or row['owner_nonce'] != owner.nonce or row['revision'] != authority.revision
            or row['phase'] not in ('OPEN_READY','APPLYING')
            or row['target_risk'] != authority.target_payload):
        raise journal.RecoveryConflict('current CROSS entry operation differs')
    matches = [leg for leg in row['plan']['entries'] if leg['base']==base]
    if len(matches)!=1 or matches[0]['symbol']!=full or matches[0]['side']!=side:
        raise journal.RecoveryConflict('entry outside frozen CROSS plan')
    leg = matches[0]
    # Existing intents are recovered by the original startup entry barrier,
    # never submitted again under a newly generated identity.
    intent = connection.execute('SELECT status FROM order_intents WHERE intent_id=?',
        (leg['entry_id'],)).fetchone()
    current = host.state.get(base)
    if intent is not None or current is not None:
        raise journal.RecoveryConflict('planned CROSS generation requires original entry recovery')
    if _has_booked_entry_id(connection, leg['entry_id']):
        mode = 'SIM' if host.simulation else 'LIVE'
        raise EntryIdentityConflict(f'planned CROSS {mode} generation already has trade history')
    if _mirrors_hold_entry_ids(connection, (leg['entry_id'],)):
        raise EntryIdentityConflict('planned CROSS generation is already in the position mirror')
    return dict(leg)


def opening_has_booked_identity(host, authority, planned):
    """Check the selected legs together before starting sequential opens."""
    from core.database import get_connection

    owner = journal.current_owner(host)
    connection = get_connection()
    row = journal._row(connection, owner, authority.operation_id, authority.revision)
    candidates = set(planned)
    return entries_have_booked_identity(
        connection, (leg for leg in row['plan']['entries'] if (leg['base'], leg['side']) in candidates),
    )


def unopened_has_entry_conflict(host, authority, current):
    """Veto a known ID conflict before a rotation sells its existing basket."""
    from core.database import get_connection

    owner = journal.current_owner(host)
    connection = get_connection()
    row = journal._row(connection, owner, authority.operation_id, authority.revision)
    plan = row['plan']
    before_closes = row['phase'] == 'CLOSES' and any(leg['base'] in current for leg in plan['closes'])
    return plan_has_unopened_entry_conflict(connection, plan, current, before_closes=before_closes)


def plan_has_unopened_entry_conflict(connection, plan, current, *, before_closes=False):
    opened = {(base, leg.get('position_type'), leg.get('entry_id')) for base, leg in current.items()}
    unopened = [
        leg for leg in plan['entries']
        if (leg['base'], leg['side'], leg['entry_id']) not in opened
    ]
    return _mirrors_hold_entry_ids(connection, tuple(leg['entry_id'] for leg in unopened)) or (
        before_closes and entries_have_booked_identity(connection, unopened)
    )


def entries_have_booked_identity(connection, entries):
    identities = tuple(leg['entry_id'] for leg in entries)
    if not identities:
        return False
    placeholders = ','.join('?' for _ in identities)
    return connection.execute(
        f'SELECT 1 FROM main.trades WHERE entry_id IN ({placeholders}) LIMIT 1', identities,
    ).fetchone() is not None


def _terminal_plan_entry(connection, host, leg, intent, *, close_reasons=('Cross neutrality-guard',)):
    from core.database import _base_symbol, _is_futures_ptype

    if (tuple(intent[:6]) != (1, 1, 1, 1, 1, 1) or not all(type(value) in (int, float)
                and math.isfinite(value) and value > 0 for value in intent[6:8])
            or not intent[8] or not intent[9]):
        return False
    entry_id = leg['entry_id']
    trades = connection.execute(
        """SELECT CASE WHEN typeof(symbol)='text' AND length(CAST(symbol AS BLOB))<=64 THEN symbol END,
                  CASE WHEN typeof(position_type)='text' AND length(CAST(position_type AS BLOB))<=16 THEN position_type END,
                  CASE WHEN typeof(is_partial)='integer' THEN is_partial END,
                  CASE WHEN typeof(is_futures)='integer' THEN is_futures END,
                  CASE WHEN typeof(is_sim)='integer' THEN is_sim END,
                  CASE WHEN typeof(reason)='text' AND length(CAST(reason AS BLOB))<=64 THEN reason END,
                  CASE WHEN typeof(buy_time)='text' AND length(CAST(buy_time AS BLOB))<=32 THEN buy_time END,
                  CASE WHEN typeof(sell_time)='text' AND length(CAST(sell_time AS BLOB))<=32 THEN sell_time END,
                  CASE WHEN typeof(invested_usdt) IN ('real','integer') THEN invested_usdt END,
                  CASE WHEN typeof(leverage) IN ('real','integer') THEN leverage END,
                  CASE WHEN typeof(exchange_order_id)='text'
                         AND length(CAST(exchange_order_id AS BLOB)) BETWEEN 1 AND 128 THEN exchange_order_id END
           FROM main.trades WHERE entry_id=? AND bot_name=? LIMIT 2""",
        (entry_id, host.BOT_NAME),
    ).fetchmany(2)
    if len(trades) != 1:
        return False
    symbol, side, partial, futures, sim, reason, bought, sold, margin, leverage, close_id = trades[0]
    if symbol is None or bought is None or sold is None:
        return False
    try:
        bought_at = datetime.strptime(bought, '%Y-%m-%d %H:%M:%S')
        sold_at = datetime.strptime(sold, '%Y-%m-%d %H:%M:%S')
    except ValueError:
        return False
    if (_base_symbol(symbol) != leg['base'] or (side, partial, futures, sim) != (leg['side'], 0, 1, 0)
            or reason is None or (close_reasons is not None and reason not in close_reasons)
            or bought_at > sold_at
            or not all(type(value) in (int, float) and math.isfinite(value) and value > 0
                       for value in (margin, leverage))
            or not math.isclose(margin * leverage, intent[7], rel_tol=1e-9)
            or not close_id or close_id == intent[8]):
        return False
    if connection.execute(
        'SELECT 1 FROM main.futures_state WHERE entry_id=? OR (bot_name=? AND symbol IN (?,?)) LIMIT 1',
        (entry_id, host.BOT_NAME, leg['base'], leg['symbol']),
    ).fetchone() or connection.execute(
        "SELECT 1 FROM main.portfolio_reservations WHERE intent_id=? "
        "AND status NOT IN ('CONSUMED','RELEASED') LIMIT 1", (entry_id,),
    ).fetchone():
        return False
    journal.claims_digest(connection)
    claims = connection.execute(
        "SELECT symbol,position_type FROM main.bot_open_positions "
        "WHERE UPPER(TRIM(state)) NOT IN ('CLOSED','FLAT') LIMIT 257"
    ).fetchmany(257)
    return len(claims) <= 256 and not any(
        _base_symbol(base) == leg['base'] and _is_futures_ptype(position_type)
        for base, position_type in claims
    )


def _closed_entry_trade(connection, host, leg, attempt, scope, *, standalone=False):
    from core.database import _portfolio_reservation_matches_intent_db, _unique_json_object_db
    from trading.cross_close_evidence import validate_close_evidence

    entry_id = leg["entry_id"]
    intent = connection.execute(
        """SELECT bot_name='CROSS', mode='LIVE', symbol=?, direction=?, client_order_id=?,
                  status='RECOVERY_REQUIRED',
                  CASE WHEN typeof(filled_amount) IN ('real','integer') THEN filled_amount END,
                  CASE WHEN typeof(filled_notional) IN ('real','integer') THEN filled_notional END,
                  CASE WHEN typeof(exchange_order_id)='text'
                         AND length(CAST(exchange_order_id AS BLOB)) BETWEEN 1 AND 128 THEN exchange_order_id END,
                  fallback_client_order_id IS NULL AND fallback_exchange_order_id IS NULL,
                  CASE WHEN typeof(target_amount) IN ('real','integer') THEN target_amount END,
                  CASE WHEN typeof(fee_usdt) IN ('real','integer') THEN fee_usdt END
             FROM main.order_intents WHERE intent_id=?""",
        (leg["symbol"], leg["side"], leg["client_order_id"], entry_id),
    ).fetchone()
    if (intent is None or attempt["client_order_id"] != leg["client_order_id"]
            or tuple(intent[6:9]) != (attempt["filled_amount"], attempt["filled_notional"], attempt["exchange_order_id"])
            or tuple(intent[10:]) != (attempt["target_amount"], attempt["fee_usdt"])
            or not _terminal_plan_entry(connection, host, leg, intent,
                                        close_reasons=None if standalone else ('Cross neutrality-guard',))):
        return False
    recovery = connection.execute(
        "SELECT attempt_count, evidence_state='found', budget_denied FROM main.order_intent_recovery_state "
        "WHERE intent_id=? AND bot_name='CROSS'", (entry_id,),
    ).fetchone()
    if recovery is None or tuple(recovery) != (attempt["attempt_count"], 1, 0):
        return False
    reservation = connection.execute(
        """SELECT reservation_id, intent_id, bot_name, symbol, mode, status, notional_usdt, created_at, expires_at
             FROM main.portfolio_reservations
            WHERE intent_id=? AND reservation_id=? AND bot_name='CROSS' AND mode='LIVE'
              AND status='RELEASED' AND symbol=?
              AND typeof(notional_usdt) IN ('real','integer')
              AND length(CAST(created_at AS BLOB))<=32 AND length(CAST(expires_at AS BLOB))<=32""",
        (entry_id, f"res:{entry_id}", leg["base"]),
    ).fetchone()
    if reservation is None or not _portfolio_reservation_matches_intent_db(
            reservation, intent_id=entry_id, bot_name="CROSS", mode="LIVE",
            symbol=leg["symbol"], allowed_statuses=frozenset(("RELEASED",))):
        return False
    trade = connection.execute(
        """SELECT buy_time, exchange_order_id,
                  CASE WHEN length(CAST(cross_terminal_close_json AS BLOB)) <= 8192
                       THEN cross_terminal_close_json END
             FROM main.trades WHERE entry_id=? AND bot_name='CROSS' LIMIT 1""", (entry_id,),
    ).fetchone()
    if trade is None or trade[2] is None:
        return False
    try:
        close = validate_close_evidence(
            json.loads(trade[2], object_pairs_hook=_unique_json_object_db),
            symbol=leg["base"], entry_id=entry_id, buy_time=trade[0], position_side=leg["side"],
            exchange_order_id=trade[1], contracts=attempt["filled_amount"], scope=scope,
        )
    except (TypeError, ValueError, OverflowError):
        return False
    return close["market"] == leg["symbol"] and close["close_cid"] != leg["client_order_id"]


def _standalone_closed_entry_legs(connection, attempts):
    from core.database import _base_symbol

    legs = []
    for entry_id, attempt in attempts.items():
        if attempt["filled_amount"] != attempt["target_amount"]:
            continue
        row = connection.execute(
            """SELECT symbol,direction FROM main.order_intents
               WHERE intent_id=? AND bot_name='CROSS' AND mode='LIVE'
                 AND status='RECOVERY_REQUIRED' AND typeof(symbol)='text'
                 AND length(CAST(symbol AS BLOB)) BETWEEN 1 AND 64
                 AND direction IN ('LONG','SHORT')""", (entry_id,),
        ).fetchone()
        if row is not None:
            legs.append(dict(base=_base_symbol(row[0]), symbol=row[0], side=row[1], entry_id=entry_id,
                             client_order_id=attempt["client_order_id"]))
    return legs


def finalize_closed_entries(host, operation_id, generation, close_generation, attempts):
    """Resolve booked terminal entries within the current CROSS account scope."""
    from bot_utils.trade_state import TradeState
    from core import database
    from core.symbol_locks import close_lock

    owner = journal.current_owner(host)
    state = host.state
    snapshot = getattr(host, "_entry_recovery_position_snapshot", None)
    if (type(state) is not TradeState or type(snapshot) is not dict or snapshot.get("complete") is not True
            or snapshot.get("cross_thread") != get_ident()
            or type(snapshot.get("open_bases")) is not frozenset
            or type(snapshot.get("ambiguous_bases")) is not frozenset):
        return
    standalone = operation_id is None
    try:
        connection = database.get_connection()
        journal._connection(connection)
        risk_raw = journal._raw_risk(connection)
        if standalone:
            risk = journal._risk(risk_raw)["risk"]
            if risk["scope"] != owner.scope or risk["pending"] is not None:
                return
            operation = None
            legs = _standalone_closed_entry_legs(connection, attempts)
        else:
            operation = journal.read_operation(connection, operation_id)
            if (operation is None or operation["scope"] != owner.scope or operation["phase"] != "APPLYING"
                    or operation["plan"]["kind"] != "rebalance" or operation["open_budget_json"] is None
                    or journal._progress(operation["progress_json"])["unknown_seen"]
                    or risk_raw != operation["pending_risk"]):
                return
            budget = json.loads(operation["open_budget_json"])
            legs = [leg for leg in operation["plan"]["entries"]
                    if {"base": leg["base"], "side": leg["side"]} in budget["legs"]]
    except Exception as exc:
        host._log_error("CROSS closed entry plan recovery", exc)
        return

    def same_snapshot():
        owner.check(host)
        return (host.state is state and getattr(host, "_entry_recovery_position_snapshot", None) is snapshot
                and owner.close_mutation_generation == close_generation
                and getattr(host, "_entry_recovery_generation", 0) == generation)

    def locally_flat(base):
        return not any(database._base_symbol(symbol) == base for symbol in state._trades)

    def same_risk_context():
        if journal._raw_risk(connection) != risk_raw:
            return False
        if not standalone:
            return journal.read_operation(connection, operation_id) == operation
        active_phases = ','.join('?' for _ in journal._ACTIVE)
        return connection.execute(
            "SELECT 1 FROM main.cross_rebalance_operations WHERE scope=? "
            f"AND phase IN ({active_phases}) LIMIT 1", (owner.scope, *journal._ACTIVE),
        ).fetchone() is None

    for leg in legs:
        base = leg["base"]
        attempt = attempts.get(leg["entry_id"])
        if (attempt is None or base in snapshot["open_bases"] or base in snapshot["ambiguous_bases"]
                or leg["symbol"] != f"{base}/USDT:USDT"):
            continue
        try:
            # Read-only filter saves a scoped account read on legacy/mismatched
            # evidence. Every predicate is checked again in the write transaction.
            connection.execute("BEGIN")
            try:
                qualified = same_risk_context() and _closed_entry_trade(
                    connection, host, leg, attempt, owner.scope, standalone=standalone)
            finally:
                connection.rollback()
            if not qualified:
                continue
            with close_lock(base, bot_name="CROSS") as acquired:
                if not acquired or not same_snapshot():
                    continue
                with state._lock:
                    if not locally_flat(base):
                        continue
                if host._still_open_on_exchange(base) is not False:
                    continue
                # The kernel and symbol locks fence the original CROSS actors.
                # Serialize the entry-generation check against recovery signals.
                with getattr(host, "_entry_recovery_lock", None) or nullcontext():
                    if not same_snapshot():
                        continue
                    previous_sync = database._enable_full_sync_for_venue_boundary(connection)
                    try:
                        connection.execute("BEGIN IMMEDIATE")
                        mirror_params = database._literal_symbol_match_params(base)
                        if (same_snapshot() and same_risk_context()
                                and _closed_entry_trade(connection, host, leg, attempt, owner.scope,
                                                        standalone=standalone)
                                and not connection.execute(
                                    "SELECT 1 FROM main.futures_state "
                                    "WHERE symbol=? OR symbol LIKE ? ESCAPE '!' OR symbol LIKE ? ESCAPE '!' LIMIT 1",
                                    mirror_params,
                                ).fetchone()):
                            # Never wait for a RAM owner while holding SQLite's
                            # writer lock. State stays fixed through commit.
                            if not state._lock.acquire(blocking=False):
                                continue
                            try:
                                if not same_snapshot() or not locally_flat(base):
                                    continue
                                updated = connection.execute(
                                    """UPDATE main.order_intents SET status='FINALIZED', last_error=?, updated_at=?
                                        WHERE intent_id=? AND bot_name='CROSS' AND status='RECOVERY_REQUIRED'""",
                                    ("automatic recovery: terminal entry closed and booked",
                                     database._utcnow_str(), leg["entry_id"]),
                                )
                                if updated.rowcount != 1:
                                    raise journal.RecoveryConflict("CROSS closed entry intent changed")
                                connection.commit()
                            finally:
                                state._lock.release()
                    except BaseException as exc:
                        if connection.in_transaction:
                            database._rollback_transaction_preserving(connection, exc, "CROSS closed entry")
                        raise
                    finally:
                        try:
                            if connection.in_transaction:
                                connection.rollback()
                        finally:
                            database._restore_sync_after_venue_boundary(connection, previous_sync)
        except Exception as exc:
            host._log_error("CROSS closed entry finalization", exc)


def prune_consumed_rebalance_entries(host, authority, planned, book):
    """Prune a flat interrupted apply without changing the surviving ranking."""
    from core.database import get_connection

    owner = journal.current_owner(host)
    connection = get_connection()
    if connection.in_transaction:
        return planned
    connection.execute('BEGIN')
    try:
        consumed = _consumed_rebalance_entries(connection, host, owner, authority, planned)
    finally:
        connection.rollback()
    if not consumed:
        return planned
    longs = {base for base, side in planned if side == 'LONG' and (base, side) not in consumed}
    shorts = {base for base, side in planned if side == 'SHORT' and (base, side) not in consumed}
    # Mirror the original neutrality ranking for projected new legs only.
    if len(longs) > len(shorts):
        excess = [base for base in reversed(book.longs) if base in longs][:len(longs) - len(shorts)]
        consumed.update((base, 'LONG') for base in excess)
    elif len(shorts) > len(longs):
        excess = [base for base in book.shorts if base in shorts][:len(shorts) - len(longs)]
        consumed.update((base, 'SHORT') for base in excess)
    return [choice for choice in planned if choice not in consumed]


def _consumed_rebalance_entries(connection, host, owner, authority, planned):
    row = journal._row(connection, owner, authority.operation_id, authority.revision)
    if (row['phase'] != 'APPLYING' or row['plan']['kind'] != 'rebalance'
            or row['open_budget_json'] is None or host.state.get_all()
            or journal._progress(row['progress_json'])['unknown_seen']
            or not owner.snapshot_verified or owner.snapshot_operation_id != row['operation_id']
            or owner.snapshot_close_generation != owner.close_mutation_generation
            or owner.snapshot_generation != getattr(host, '_entry_recovery_generation', None)
            or host._cross_risk_snapshot_ok is not True):
        return None
    entries = {(leg['base'], leg['side']): leg for leg in row['plan']['entries']}
    consumed = set()
    for choice in planned:
        leg = entries.get(choice)
        if leg is None:
            return None
        intent = _terminal_entry_evidence(connection, host, leg)
        if intent is not None:
            if not _terminal_plan_entry(connection, host, leg, intent):
                return None
            consumed.add(choice)
    return consumed


def _terminal_entry_evidence(connection, host, leg):
    return connection.execute(
        """SELECT bot_name=?, mode='LIVE', symbol=?, direction=?, client_order_id=?, status='FINALIZED',
                  CASE WHEN typeof(filled_amount) IN ('real','integer') THEN filled_amount END,
                  CASE WHEN typeof(filled_notional) IN ('real','integer') THEN filled_notional END,
                  CASE WHEN typeof(exchange_order_id)='text'
                         AND length(CAST(exchange_order_id AS BLOB)) BETWEEN 1 AND 128 THEN exchange_order_id END,
                  fallback_client_order_id IS NULL AND fallback_exchange_order_id IS NULL
           FROM main.order_intents WHERE intent_id=?""",
        (host.BOT_NAME, leg['symbol'], leg['side'], leg['client_order_id'], leg['entry_id']),
    ).fetchone()


def matches_mexc_opening_rejection(intent, leg):
    from trading.entry_executor import is_persisted_mexc_cross_opening_rejection

    return (is_persisted_mexc_cross_opening_rejection(intent)
            and (intent['intent_id'], intent['client_order_id'], intent['symbol'], intent['direction'])
            == (leg['entry_id'], leg['client_order_id'], leg['symbol'], leg['side']))


def has_resolved_zero_fill_candidate(connection, row):
    from core.database import _ZERO_FILL_RESOLUTION_REASON

    plan = row['plan']
    if (row['phase'] != 'APPLYING' or plan['kind'] != 'rebalance'
            or plan['closes'] or plan['retained']):
        return False
    return any(connection.execute(
        'SELECT 1 FROM main.order_intents WHERE intent_id=? AND last_error=?',
        (leg['entry_id'], _ZERO_FILL_RESOLUTION_REASON),
    ).fetchone() is not None for leg in plan['entries'])


def resolved_zero_fill_open_orders_clear(exchange, entries):
    """Reject a live order for any frozen CID using a complete current MEXC page."""
    from bot_utils.api_budget import record_api_error, try_consume_api_call
    from bot_utils.futures_order import _explicit_client_order_ids, _mexc_entry_recovery_page

    native = getattr(exchange, 'contractPrivateGetOrderListOpenOrders', None)
    if not callable(native):
        return False
    frozen_cids = {leg['client_order_id'] for leg in entries}
    endpoint = 'order_recovery_fetch_open_orders'
    for leg in entries:
        reservation = try_consume_api_call(endpoint, critical=True, return_reservation=True)
        if not reservation:
            return False
        try:
            orders, _, complete = _mexc_entry_recovery_page(
                native, leg['symbol'], 100, page=1, previous_header=None, seen_ids=set(),
                since_ms=None, until_ms=None, states=None, trades=False,
            )
        except Exception:
            record_api_error(endpoint, reservation)
            return False
        if not complete:
            return False
        for order in orders:
            ids = _explicit_client_order_ids(order)
            # Conflicting venue attribution still proves that a frozen CID
            # appears open somewhere within the basket's checked markets.
            if len(ids) != 1 or not frozen_cids.isdisjoint(ids):
                return False
    return True


def _resolved_zero_fill_matches(connection, intent, leg):
    from core.database import (
        _ORDER_ZERO_FILL_QUORUM_INTERVAL_SECONDS, _ZERO_FILL_RESOLUTION_REASON,
        _complete_negative_order_sources_db, _order_recovery_sources_db,
        _portfolio_reservation_matches_intent_db, _trade_timestamp_db,
        _zero_fill_intent_eligibility_db,
    )

    identity = leg['entry_id']
    if (intent['status'] != 'FINALIZED' or intent['last_error'] != _ZERO_FILL_RESOLUTION_REASON
            or (intent['bot_name'], intent['mode'], intent['intent_id'], intent['client_order_id'],
                intent['symbol'], intent['direction'])
            != ('CROSS', 'LIVE', identity, leg['client_order_id'], leg['symbol'], leg['side'])):
        return False
    quorum = connection.execute(
        """SELECT q.first_observed_at, q.last_observed_at, q.qualified_at, q.resolved_at,
                  q.source_status_json
             FROM main.order_intent_zero_fill_quorum q
             JOIN main.order_intent_recovery_state r USING (intent_id, bot_name)
            WHERE q.intent_id=? AND q.bot_name='CROSS' AND q.observation_count=2
              AND r.evidence_state='empty' AND r.budget_denied=0
              AND r.attempt_count=q.last_attempt_count AND r.attempt_count>=2
              AND length(CAST(q.source_status_json AS BLOB))<=512""", (identity,),
    ).fetchone()
    if quorum is None:
        return False
    try:
        first, last, qualified, resolved = (
            _trade_timestamp_db(value, 'CROSS zero-fill receipt time')[1] for value in quorum[:4]
        )
        sources, _ = _order_recovery_sources_db(json.loads(quorum[4], object_pairs_hook=journal._unique))
        # Check the same no-order/no-fill operands used by the original
        # finalizer, against the recorded time when it certified absence.
        _zero_fill_intent_eligibility_db({**intent, 'status': 'RECOVERY_REQUIRED'}, now_dt=resolved)
    except (TypeError, ValueError, OverflowError):
        return False
    if (not first <= last <= qualified <= resolved or intent['updated_at'] != quorum[3]
            or (last - first).total_seconds() < _ORDER_ZERO_FILL_QUORUM_INTERVAL_SECONDS
            or not _complete_negative_order_sources_db(sources)):
        return False
    reservation = connection.execute(
        """SELECT reservation_id, intent_id, bot_name, symbol, mode, status,
                  notional_usdt, created_at, expires_at
             FROM main.portfolio_reservations WHERE intent_id=?""", (identity,),
    ).fetchone()
    return reservation is not None and _portfolio_reservation_matches_intent_db(
        reservation, intent_id=identity, bot_name='CROSS', mode='LIVE',
        symbol=leg['symbol'], allowed_statuses=frozenset(('RELEASED',)),
    )


def opening_restriction_supersession_proof(connection, host, row, rows, *, resolved_zero_fill=False):
    """Classify every planned opening before allowing a new basket generation."""
    from core.database import _base_symbol, _is_futures_ptype, _strict_claim_extra_object

    plan = row['plan']
    if resolved_zero_fill and (plan['kind'] != 'rebalance' or plan['closes'] or plan['retained'] or rows):
        return None
    retained = {leg['base']: leg for leg in plan['retained']}
    missing_retained = [leg for base, leg in retained.items() if base not in rows]
    if rows.keys() - retained.keys():
        return None
    if not _closed_generations_complete(connection, host, row, rows, plan['closes']):
        return None
    if not _closed_generations_complete(connection, host, row, rows, missing_retained,
                                         reason='Cross neutrality-guard'):
        return None

    snapshot = getattr(host, '_entry_recovery_position_snapshot', None)
    if (not isinstance(snapshot, dict) or snapshot.get('complete') is not True
            or snapshot.get('cross_thread') != get_ident()):
        return None
    open_bases, ambiguous = snapshot.get('open_bases'), snapshot.get('ambiguous_bases')
    absent = {leg['base'] for leg in (*plan['entries'], *plan['closes'], *missing_retained)}
    if (not isinstance(open_bases, frozenset) or not isinstance(ambiguous, frozenset)
            or absent & (open_bases | ambiguous) or rows.keys() - open_bases or rows.keys() & ambiguous):
        return None

    claims_sha = journal.claims_digest(connection)
    claims = connection.execute(
        "SELECT symbol,position_type,bot_name,extra_json FROM main.bot_open_positions "
        "WHERE UPPER(TRIM(state)) NOT IN ('CLOSED','FLAT') LIMIT 257"
    ).fetchmany(257)
    held = set()
    for symbol, side, bot, extra in claims:
        if not _is_futures_ptype(side):
            continue
        base = _base_symbol(symbol)
        if base in absent or bot == host.BOT_NAME and base not in rows:
            return None
        if base in rows:
            metadata = _strict_claim_extra_object(extra)
            if (base in held or bot != host.BOT_NAME or side != retained[base]['side']
                    or metadata is None or metadata.get('entry_id') != retained[base]['entry_id']):
                return None
            held.add(base)
    if held != rows.keys():
        return None

    no_fill_ids = 'resolved_entry_ids' if resolved_zero_fill else 'rejected_entry_ids'
    proof = {no_fill_ids: [], 'unsent_entry_ids': [], 'closed_entry_ids': []}
    closed_trade_ids = {}
    for leg in plan['entries']:
        identity, cid = leg['entry_id'], leg['client_order_id']
        intents = connection.execute(
            'SELECT * FROM main.order_intents WHERE intent_id=? OR client_order_id=? OR fallback_client_order_id=? LIMIT 2',
            (identity, cid, cid),
        ).fetchmany(2)
        if len(intents) > 1:
            return None
        intent = dict(intents[0]) if intents else None
        if intent is not None and intent['intent_id'] != identity:
            return None
        if (not resolved_zero_fill and intent is not None and _terminal_plan_entry(
                connection, host, leg, _terminal_entry_evidence(connection, host, leg),
                close_reasons=('Cross neutrality', 'Cross neutrality-guard', 'Cross disaster-stop'),
        )):
            proof['closed_entry_ids'].append(identity)
            trade_id, = connection.execute(
                'SELECT id FROM main.trades WHERE bot_name=? AND entry_id=?', (host.BOT_NAME, identity),
            ).fetchone()
            closed_trade_ids[identity] = trade_id
            continue
        if intent is not None:
            no_fill = (_resolved_zero_fill_matches(connection, intent, leg) if resolved_zero_fill
                       else intent['status'] == 'FINALIZED' and matches_mexc_opening_rejection(intent, leg))
            if not no_fill:
                return None
        if (_has_booked_entry_id(connection, identity)
                or connection.execute(
                    'SELECT 1 FROM main.futures_state WHERE entry_id=? OR (bot_name=? AND symbol IN (?,?)) LIMIT 1',
                    (identity, host.BOT_NAME, leg['base'], leg['symbol']),
                ).fetchone() is not None
                or connection.execute(
                    "SELECT 1 FROM main.portfolio_reservations WHERE intent_id=? AND status IS NOT 'RELEASED' LIMIT 1",
                    (identity,),
                ).fetchone() is not None
                or resolved_zero_fill and intent is None and connection.execute(
                    'SELECT 1 FROM main.portfolio_reservations WHERE intent_id=? LIMIT 1', (identity,),
                ).fetchone() is not None):
            return None
        proof[no_fill_ids if intent is not None else 'unsent_entry_ids'].append(identity)
    if not proof[no_fill_ids]:
        return None
    return {**{kind: sorted(ids) for kind, ids in proof.items()},
            'closed_trade_ids': closed_trade_ids, 'claims_sha256': claims_sha}


def frozen_inputs(row):
    from trading.xsec_signal import TargetBook, XSecParams
    plan = row['plan']
    fields = {'version','operation_id','kind','target_sha256',
            'book','params','symbol_map','signal_prices','closes','entries',
            'before_state_sha256','before_claims_sha256','retained'}
    if type(plan) is not dict or type(plan.get('version')) is not int or plan['version'] not in (1, 2, 3):
        raise journal.RecoveryConflict('closed original CROSS recovery plan required')
    if plan['version'] == 3:
        fields.add('sim_retention')
    if set(plan) != fields:
        raise journal.RecoveryConflict('closed original CROSS recovery plan required')
    if (plan['operation_id']!=row['operation_id'] or plan['target_sha256']!=journal._digest(row['target_risk'])
            or plan['kind'] not in ('rebalance','topup')):
        raise journal.RecoveryConflict('original CROSS recovery plan binding differs')
    book,params=plan['book'],plan['params']
    if (type(book) is not dict or set(book)!={'longs','shorts','exposure_mult'}
            or type(params) is not dict or set(params)!={'lookback_hours','k_per_side','crash_filter','crash_window'}
            or type(plan['version']) is not int or type(params['crash_filter']) is not bool
            or any(type(params[key]) is not int or params[key]<0 for key in ('lookback_hours','k_per_side','crash_window'))):
        raise journal.RecoveryConflict('closed original CROSS signal inputs required')
    if (type(book['exposure_mult']) not in (int,float) or not math.isfinite(book['exposure_mult'])
            or not 0<=book['exposure_mult']<=1 or any(type(book[key]) is not list or len(book[key])>128 for key in ('longs','shorts'))):
        raise journal.RecoveryConflict('bounded original CROSS target required')
    symbols=book['longs']+book['shorts']
    if any(type(base) is not str or not 1<=len(base)<=64 for base in symbols) or len(set(symbols))!=len(symbols):
        raise journal.RecoveryConflict('unique original CROSS target symbols required')
    if (type(plan['closes']) is not list or type(plan['retained']) is not list or type(plan['entries']) is not list
            or max(len(plan[key]) for key in ('closes','retained','entries'))>256):
        raise journal.RecoveryConflict('bounded original CROSS generation lists required')
    if (type(plan['symbol_map']) is not dict or set(plan['symbol_map'])!=set(symbols)
            or any(type(full) is not str or not 1<=len(full)<=64 for full in plan['symbol_map'].values())
            or type(plan['signal_prices']) is not dict or set(plan['signal_prices'])!=set(symbols)
            or any(type(values) is not list or len(values)>1024
                or any(type(value) not in (int,float) or not math.isfinite(value) for value in values)
                for values in plan['signal_prices'].values())):
        raise journal.RecoveryConflict('bounded original CROSS historical inputs required')
    identities=set();bases=set()
    for leg in plan['entries']:
        if (type(leg) is not dict or set(leg)!={'base','symbol','side','entry_id','client_order_id'}
                or leg['base'] not in symbols or leg['side'] not in ('LONG','SHORT')
                or type(leg['entry_id']) is not str or len(leg['entry_id'])!=32
                or any(char not in '0123456789abcdef' for char in leg['entry_id'])
                or type(leg['client_order_id']) is not str or not 1<=len(leg['client_order_id'])<=32
                or leg['base'] in bases or leg['entry_id'] in identities):
            raise journal.RecoveryConflict('unique frozen CROSS entry generation/client required')
        if (type(leg['symbol']) is not str or len(leg['symbol'])>64
                or leg['side']!=('LONG' if leg['base'] in book['longs'] else 'SHORT')
                or plan['symbol_map'].get(leg['base'])!=leg['symbol']):
            raise journal.RecoveryConflict('frozen original CROSS symbol/side differs')
        bases.add(leg['base']);identities.add(leg['entry_id'])
    if len({leg['client_order_id'] for leg in plan['entries']})!=len(plan['entries']):
        raise journal.RecoveryConflict('unique frozen original CROSS client identities required')
    generations=set()
    for key in ('closes','retained'):
        for leg in plan[key]:
            if (type(leg) is not dict or set(leg)!={'base','entry_id','side','amount','margin','buy_time'}
                    or type(leg['base']) is not str or not 1<=len(leg['base'])<=64
                    or leg['base'] in generations or type(leg['entry_id']) is not str
                    or not 1<=len(leg['entry_id'])<=64 or leg['side'] not in ('LONG','SHORT')
                    or any(type(leg[field]) not in (int,float) or not math.isfinite(leg[field])
                        or leg[field]<0 for field in ('amount','margin'))
                    or type(leg['buy_time']) is not str or not 1<=len(leg['buy_time'])<=64):
                raise journal.RecoveryConflict('closed original CROSS existing generation required')
            if leg['entry_id'] in identities:
                raise journal.RecoveryConflict('new CROSS generation must differ from old/retained identity')
            generations.add(leg['base'])
    if plan['version'] == 3:
        from trading.cross_sim_boundary_marks import validate_boundary_marks
        from trading.cross_sim_slot_ranking import frozen_research_rank

        target = journal._risk(row['target_risk'])
        if not target['risk']['scope'].startswith('SIM:'):
            raise journal.RecoveryConflict('CROSS retention plan requires SIM scope')
        try:
            frozen_research_rank(plan)
            validate_boundary_marks(plan, target['slot'])
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError) as exc:
            raise journal.RecoveryConflict('invalid frozen CROSS retention evidence') from exc
    return TargetBook(**book),XSecParams(**params)


def close_generations_complete(host, row):
    """Require original accounting and cleanup, separately from venue flatness.

    The startup reconcile owns authenticated snapshot/ownership validation.
    Existing close helpers remain responsible for CID lookup, cumulative fill
    WAL, fresh physical flatness, accounting and exact generation removal.
    """
    from core.database import get_connection
    owner=journal.current_owner(host)
    if (getattr(host,'_cross_risk_snapshot_ok',False) is not True
            or owner.snapshot_verified is not True or owner.snapshot_operation_id!=row['operation_id']
            or owner.snapshot_close_generation!=owner.close_mutation_generation
            or owner.snapshot_generation!=getattr(host,'_entry_recovery_generation',None)):
        return False
    return _closed_generations_complete(get_connection(), host, row, host.state.get_all(),
                                       row['plan']['closes'])


def _close_bookings_complete(connection, metric_bot, mode_is_sim, leg, reason):
    from core.database import _base_symbol, _trade_timestamp_db

    opened = leg['buy_time']
    try:
        opened_at, _ = _trade_timestamp_db(opened, 'buy_time')
    except ValueError:
        return False
    if opened_at != opened:
        return False
    # Prior partials can share the entry ID with the eventual terminal booking.
    # Inspect every booking with that ID without materializing its history.
    rows = connection.execute(
        "SELECT CASE WHEN typeof(is_partial)='integer' THEN is_partial END,"
        "CASE WHEN typeof(invested_usdt) IN ('integer','real') THEN invested_usdt END,"
        "CASE WHEN typeof(symbol)='text' AND length(CAST(symbol AS BLOB))<=64 THEN symbol END,"
        "CASE WHEN typeof(is_futures)='integer' THEN is_futures END,"
        "CASE WHEN typeof(is_sim)='integer' THEN is_sim END,"
        "CASE WHEN typeof(position_type)='text' AND length(CAST(position_type AS BLOB))<=16 THEN position_type END,"
        "CASE WHEN typeof(buy_time)='text' AND length(CAST(buy_time AS BLOB))<=32 THEN buy_time END,"
        "CASE WHEN typeof(sell_time)='text' AND length(CAST(sell_time AS BLOB))<=32 THEN sell_time END,"
        "CASE WHEN typeof(reason)='text' AND length(CAST(reason AS BLOB))<=64 THEN reason END "
        'FROM main.trades WHERE bot_name=? AND entry_id=? ORDER BY id', (metric_bot, leg['entry_id']),
    )
    terminal_time = latest_partial_time = None
    with closing(rows):
        for partial, margin, symbol, futures, sim, side, bought, sold, booked_reason in rows:
            # AUTOINCREMENT order distinguishes an earlier partial from a
            # late booking even when both rows share a wall-clock second.
            if (terminal_time is not None or partial not in (0, 1) or futures != 1 or sim != int(mode_is_sim)
                    or not isinstance(symbol, str) or _base_symbol(symbol) != leg['base']
                    or side != leg['side'] or bought != opened
                    or not isinstance(sold, str) or sold < opened):
                return False
            try:
                sold_at, _ = _trade_timestamp_db(sold, 'sell_time')
            except ValueError:
                return False
            if sold_at != sold:
                return False
            if partial == 0:
                # The frozen margin already describes the remaining position.
                if margin != leg['margin'] or reason is not None and booked_reason != reason:
                    return False
                terminal_time = sold
            else:
                if type(margin) not in (int, float) or not math.isfinite(margin) or margin < 0:
                    return False
                if latest_partial_time is None or sold > latest_partial_time:
                    latest_partial_time = sold
    return terminal_time is not None and (latest_partial_time is None or latest_partial_time <= terminal_time)


def _closed_generations_complete(connection, host, row, rows, legs, *, reason=None):
    from core.database import (_base_symbol,_is_futures_ptype,
        _metric_bot_for_mode,_strict_claim_extra_object)

    retained={leg['base']:leg for leg in row['plan'].get('retained',[])}
    allowed={base:{leg['entry_id']} for base,leg in retained.items()}
    for leg in row['plan']['entries']:allowed.setdefault(leg['base'],set()).add(leg['entry_id'])
    for base,current in rows.items():
        if base not in allowed or current.get('entry_id') not in allowed[base]:return False
        kept=retained.get(base)
        if kept is not None and current.get('entry_id')==kept['entry_id'] and (
                current.get('buy_time')!=kept['buy_time'] or current.get('position_type')!=kept['side']):
            return False
    metric_bot=_metric_bot_for_mode(host.BOT_NAME,host.simulation)
    for leg in legs:
        base, identity = leg['base'],leg['entry_id']
        current=rows.get(base);replacement=None
        if current is not None:
            # A successfully opened side-flip is a NEW frozen generation,
            # never proof that the old close was incomplete or vice versa.
            matches=[candidate for candidate in row['plan']['entries'] if candidate['base']==base]
            if (len(matches)!=1 or current.get('entry_id')!=matches[0]['entry_id']
                    or current.get('position_type')!=matches[0]['side']
                    or matches[0]['entry_id']==identity):return False
            replacement=matches[0]
        if not _close_bookings_complete(connection, metric_bot, host.simulation, leg, reason):
            return False
        if connection.execute('SELECT 1 FROM main.futures_state WHERE bot_name=? AND entry_id=? LIMIT 1',
                (metric_bot,identity)).fetchone() is not None:
            return False
        # Original normalization and wallet-class semantics, INCLUDING own
        # claims. The canonical registry stores base keys, not CCXT symbols.
        claims=connection.execute("SELECT CASE WHEN typeof(symbol)='text' AND length(CAST(symbol AS BLOB))<=64 THEN symbol END,"
            "CASE WHEN typeof(position_type)='text' AND length(CAST(position_type AS BLOB))<=16 THEN position_type END,"
            "CASE WHEN typeof(state)='text' AND length(CAST(state AS BLOB))<=32 THEN state END,"
            "CASE WHEN typeof(bot_name)='text' AND length(CAST(bot_name AS BLOB))<=32 THEN bot_name END,"
            "CASE WHEN typeof(extra_json)='text' AND length(CAST(extra_json AS BLOB))<=16384 THEN extra_json END,extra_json IS NULL "
            "FROM main.bot_open_positions WHERE NOT (typeof(state)='text' AND length(CAST(state AS BLOB))<=32 "
            "AND UPPER(TRIM(state)) IN ('CLOSED','FLAT')) LIMIT 257").fetchmany(257)
        if len(claims)>256:return False
        replacement_claims=0
        for symbol,position_type,state,bot_name,extra,extra_is_null in claims:
            if (any(type(value) is not str for value in (symbol,position_type,state,bot_name))
                    or extra is None and extra_is_null!=1):return False
            if _base_symbol(symbol)!=base or not _is_futures_ptype(position_type):continue
            metadata=_strict_claim_extra_object(extra)
            if (replacement is None or bot_name!=host.BOT_NAME
                    or position_type!=replacement['side'] or metadata is None
                    or metadata.get('entry_id')!=replacement['entry_id']):return False
            replacement_claims+=1
        if replacement is not None and not host.simulation and replacement_claims!=1:return False
    return True


def topup_supersession_proof(connection, host, row, rows):
    """Prove a completed protective trim and the missing, unsubmitted top-up legs."""
    from core.cross_bot import CrossBot
    from core.database import (_base_symbol, _is_futures_ptype, _metric_bot_for_mode,
        _strict_claim_extra_object)

    plan = row['plan']
    retained = {leg['base']: leg for leg in plan['retained']}
    entries = {leg['base']: leg for leg in plan['entries']}
    removed = [leg for base, leg in retained.items() if base not in rows]
    unsent = [leg for base, leg in entries.items() if base not in rows]
    if (retained.keys() & entries.keys()
            or not removed or not unsent or not (rows.keys() & entries.keys())
            or rows.keys() - retained.keys() - entries.keys()):
        return None
    for base, current in rows.items():
        leg = retained.get(base) or entries[base]
        if current.get('entry_id') != leg['entry_id'] or current.get('position_type') != leg['side']:
            return None

    marked = CrossBot._cross_known_marked_book(host, rows)
    if not marked:
        return None
    longs = [cost for side, cost in marked.values() if side == 'LONG']
    shorts = [cost for side, cost in marked.values() if side == 'SHORT']
    if len(longs) != len(shorts):
        return None
    gross = math.fsum(cost for _, cost in marked.values())
    net = math.fsum(cost if side == 'LONG' else -cost for side, cost in marked.values())
    tolerance = max(0.0, host._f('CROSS_NEUTRALITY_TOL_PCT', 15.0)) / 100.0
    if not math.isfinite(tolerance) or abs(net) / gross > tolerance:
        return None
    if not _closed_generations_complete(connection, host, row, rows, removed,
                                         reason='Cross neutrality-guard'):
        return None

    metric_bot = _metric_bot_for_mode(host.BOT_NAME, host.simulation)
    for leg in unsent:
        identity, cid = leg['entry_id'], leg['client_order_id']
        if connection.execute(
            'SELECT 1 FROM main.order_intents WHERE intent_id=? OR client_order_id=? '
            'OR fallback_client_order_id=? LIMIT 1', (identity, cid, cid)
        ).fetchone() is not None:
            return None
        if _has_booked_entry_id(connection, identity):
            return None
        if connection.execute(
            "SELECT 1 FROM main.portfolio_reservations WHERE intent_id=? "
            "AND status IS NOT 'RELEASED' LIMIT 1", (identity,)
        ).fetchone() is not None:
            return None
        if connection.execute(
            'SELECT 1 FROM main.futures_state WHERE entry_id=? OR (bot_name IN (?,?) '
            'AND symbol IN (?,?)) LIMIT 1',
            (identity, host.BOT_NAME, metric_bot, leg['base'], leg['symbol'])
        ).fetchone() is not None:
            return None

    # The original claim digest validates the bounded active registry. Reject
    # a claim on any missing candidate, including one for another generation.
    claims_sha = journal.claims_digest(connection)
    missing = {leg['base'] for leg in unsent}
    claims = connection.execute(
        "SELECT symbol,position_type,bot_name,extra_json FROM main.bot_open_positions "
        "WHERE UPPER(TRIM(state)) NOT IN ('CLOSED','FLAT') LIMIT 257"
    ).fetchmany(257)
    held_claims = set()
    for symbol, side, bot_name, extra in claims:
        if not _is_futures_ptype(side):
            continue
        base = _base_symbol(symbol)
        if base in missing:
            return None
        if not host.simulation and base in rows:
            current = rows[base]
            metadata = _strict_claim_extra_object(extra)
            if (base in held_claims or bot_name != host.BOT_NAME
                    or side != current['position_type'] or metadata is None
                    or metadata.get('entry_id') != current['entry_id']):
                return None
            held_claims.add(base)
    if not host.simulation and held_claims != rows.keys():
        return None
    return dict(closed_entry_ids=sorted(leg['entry_id'] for leg in removed),
                unsent_entry_ids=sorted(leg['entry_id'] for leg in unsent),
                claims_sha256=claims_sha)


def open_budget(host, authority, *, planned, notional, gross_cap):
    """Freeze ceilings after actual closes; do not persist a live quote token."""
    from core.database import get_connection
    owner=journal.current_owner(host); connection=get_connection()
    row=journal._row(connection,owner,authority.operation_id,authority.revision)
    if row is None or not close_generations_complete(host,row):
        return False
    if type(notional) not in (int,float) or not math.isfinite(notional) or notional<0:
        return False
    budget=dict(notional_ceiling=notional,gross_ceiling=gross_cap,
        legs=[dict(base=base,side=side) for base,side in planned])
    reserved=[(leg['base'],leg['side']) for leg in row['plan']['entries']]
    candidate=[(leg['base'],leg['side']) for leg in budget['legs']]
    positions={leg:index for index,leg in enumerate(reserved)}
    if (len(set(candidate))!=len(candidate) or any(leg not in positions for leg in candidate)
            or [positions[leg] for leg in candidate]!=sorted(positions[leg] for leg in candidate)):
        return False
    selected = set(candidate)
    if _mirrors_hold_entry_ids(connection, tuple(
            leg['entry_id'] for leg in row['plan']['entries'] if (leg['base'], leg['side']) in selected)):
        return False
    if row['open_budget_json'] is None:
        committed=journal.seal_open_budget(connection,owner,operation_id=authority.operation_id,
            revision=authority.revision,budget=budget)
        authority.revision=committed.revision
    else:
        old=json.loads(row['open_budget_json'])
        # Fresh guards may reduce a budget. A restart never raises the original
        # sealed notional/gross ceilings or changes its candidate side/ranking.
        previous=[(leg['base'],leg['side']) for leg in old['legs']]
        current=[(leg['base'],leg['side']) for leg in budget['legs']]
        positions={leg:index for index,leg in enumerate(previous)}
        if (len(positions)!=len(previous) or len(set(current))!=len(current)
                or any(leg not in positions for leg in current)
                or [positions[leg] for leg in current]!=sorted(positions[leg] for leg in current)
                or notional>old['notional_ceiling'] or gross_cap>old['gross_ceiling']):
            return False
    return True


def plan_close_admitted(host,base,row):
    """Current physical lookup before a NEW remaining reduce-only intent.

    A previously persisted CID is recovered with its original full amount and
    cumulative baseline; an empty lookup never authorizes a new submission.
    """
    owner=journal._ACTIVE_OWNER.get()
    if owner is None:return True  # Original independent monitor/exit path.
    owner.check(host)
    if owner.authority is None:return True  # Original emergency pre-plan protection.
    authority=owner.authority
    from core.database import get_connection
    operation=journal._row(get_connection(),owner,authority.operation_id,authority.revision)
    known=[leg for leg in operation['plan']['closes'] if leg['base']==base and leg['entry_id']==row.get('entry_id')]
    known+= [leg for leg in operation['plan'].get('retained',[]) if leg['base']==base and leg['entry_id']==row.get('entry_id')]
    known+= [leg for leg in operation['plan']['entries'] if leg['base']==base and leg['entry_id']==row.get('entry_id')]
    if len(known)!=1 or row.get('position_type')!=known[0]['side']:return False
    if 'buy_time' in known[0]:
        # The frozen plan owns this opening, even if its ID is reused later.
        frozen_buy_time = known[0]['buy_time']
        if type(frozen_buy_time) is not str or not frozen_buy_time or row.get('buy_time') != frozen_buy_time:
            return False
    if row.get('accounting_already_booked') or row.get('verified_flat_pending_accounting'):
        return True  # Original accounting/cleanup has its own generation checks.
    if host.simulation is True:
        # The exact paper generation has no corresponding private venue position.
        if row.get('accounting_pending') is True:
            return row.get('accounting_pending_mode_is_sim') is True
        from core.cross_bot import CrossBot
        if (not CrossBot._is_active_leg(row) or row.get('unpriced_external_partials')
                or row.get('accounting_pending_partials')):
            return False
        if any(row.get(field) is not None for field in (
            'pending_close_filled_amount', 'pending_close_notional_sum', 'pending_close_price',
            'pending_close_fee', 'pending_close_order_id', 'full_exit_client_order_id',
            'partial_exit_client_order_id', 'emergency_exit_client_order_id',
        )):
            return False
        amount = row.get('amount')
        # Planned new entries have no frozen size. Their exact ID and side were
        # checked above, so the original same-plan neutrality rollback may close them.
        frozen_amount = known[0].get('amount', amount)
        return (
            type(amount) in (int, float) and math.isfinite(amount) and amount > 0.0
            and type(frozen_amount) in (int, float) and math.isfinite(frozen_amount)
            and frozen_amount > 0.0 and amount <= frozen_amount + max(1e-12, frozen_amount * 1e-9)
        )
    from bot_utils.futures_order import fetch_open_position,_position_contracts_abs
    from bot_utils.close_fragments import pending_close_values
    full=base+'/USDT:USDT';side=row.get('position_type')
    position,unavailable=fetch_open_position(host.ex,full,expected_position_side=side,
        _api_endpoint_prefix='cross_plan_close_positions:',_api_critical=True)
    if unavailable:return False
    amount=0.0 if position is None else _position_contracts_abs(position)
    if amount is None or not math.isfinite(amount) or amount<0:return False
    original=row.get('amount')
    if type(original) not in (int,float) or not math.isfinite(original) or original<=0:return False
    if row.get('full_exit_client_order_id'):
        return amount<=original+max(1e-12,original*1e-9)
    filled,_price,_fee,_oid=pending_close_values(row)
    remaining=original-filled
    return remaining>0 and abs(amount-remaining)<=max(1e-12,remaining*1e-9)
