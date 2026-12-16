"""Shared original CROSS apply flow with explicit runtime/replay services.

This code neither creates authority nor supplies fills, ACKs, slot commits,
account state or source proof. Runtime and offline adapters supply their ports.
"""
from __future__ import annotations

import json
import math
import sys
import time
from typing import Dict


def cross_topup_counts(held_l, held_s, k, n_cand_l, n_cand_s):
    cap_l = max(0, k - held_l)
    cap_s = max(0, k - held_s)
    cand_l = max(0, n_cand_l)
    cand_s = max(0, n_cand_s)
    catch_l = min(max(0, held_s - held_l), cap_l, cand_l)
    catch_s = min(max(0, held_l - held_s), cap_s, cand_s)
    pairs = max(0, min(cap_l - catch_l, cap_s - catch_s,
                       cand_l - catch_l, cand_s - catch_s))
    return catch_l + pairs, catch_s + pairs


def _marked_cross_book_is_neutral(host, cross_type):
    legs = cross_type._neutrality_book_legs(host, host.state.get_all())
    if legs is None:
        return False
    marked = cross_type._cross_known_marked_book(host, legs)
    if marked is None:
        return False
    if not marked:
        return True
    gross = math.fsum(cost for _side, cost in marked.values())
    net = math.fsum(cost if side == "LONG" else -cost for side, cost in marked.values())
    tolerance = max(0.0, host._f("CROSS_NEUTRALITY_TOL_PCT", 15.0)) / 100.0
    return abs(net) / gross <= tolerance


def _finish_booked_sim_topup(host, cross_type, authority, log_event):
    log_event(f"[{host.BOT_NAME}] frozen SIM top-up contains a booked generation", "WAIT")
    try:
        if not _marked_cross_book_is_neutral(host, cross_type):
            host._neutrality_guard(force=True)
            return False
        return (cross_type._cross_ready_commit(host, authority)
                and cross_type._finish_cross_risk_apply(host, authority))
    finally:
        authority.active = False


def run_cross_apply(host, book, params, sym_map, prices, attempt, *, services) -> bool:
    """Apply one target-book attempt; return false while it remains incomplete."""
    self = host
    CrossBot = services.cross_type
    _CrossApplyAttempt = services.attempt_type
    log_event = services.log_event
    if services.observe_apply is not None:
        services.observe_apply(host, book, params, sym_map, prices, attempt, services)

    current = CrossBot._active_legs(self)             # {base: active state-dict}
    if type(attempt) is _CrossApplyAttempt and attempt.authority is not None:
        from trading.cross_rebalance_recovery import unopened_has_entry_conflict

        if unopened_has_entry_conflict(self, attempt.authority, current):
            attempt.preflight_veto = True
            log_event(f"[{self.BOT_NAME}] frozen opening conflicts with a persisted entry ID", "WAIT")
            return False
    target: Dict[str, str] = {}
    for b in book.longs:
        target[b] = "LONG"
    for b in book.shorts:
        target[b] = "SHORT"

    # CLOSE first (frees margin - critical for cross margin): held coins that
    # left the book OR flipped side.
    for base in list(current.keys()):
        if self._shutdown_event.is_set():
            return False
        held_side = current[base].get("position_type", "LONG")
        if base not in target or target[base] != held_side:
            if type(attempt) is _CrossApplyAttempt:
                attempt.mutation_possible = True
            self._close_leg(base, current[base], reason="rebalance-out")

    # _close_leg deliberately has no optimistic success return: lock loss,
    # exchange uncertainty, or recoverable accounting state can leave the
    # active row in place. Never size/open or consume the slot until every
    # target-out or side-flipped leg is verifiably absent from active state.
    remaining = CrossBot._active_legs(self)
    unresolved = [
        base for base, leg in remaining.items()
        if target.get(base) != leg.get("position_type", "LONG")
    ]
    if unresolved:
        log_event(
            f"[{self.BOT_NAME}] rebalance close incomplete for "
            f"{sorted(unresolved)} - slot remains due",
            "WARN",
        )
        return False

    # OPEN new legs (size from equity x leverage x crash-mult).
    after_closes=getattr(CrossBot,'_cross_after_closes',None)
    if after_closes is not None and type(attempt) is _CrossApplyAttempt:
        if not after_closes(self,attempt.authority):return False
    if book.is_flat:
        return True
    if not CrossBot._entry_recovery_allows_live_open(self):
        log_event(
            f"[{self.BOT_NAME}] rebalance opens deferred - entry "
            "recovery unresolved; slot remains due",
            "WAIT",
        )
        return False
    lev = self._leverage()
    equity = self._equity()
    if not self.simulation and equity <= 0:
        log_event(
            f"[{self.BOT_NAME}] free balance unavailable - slot remains due",
            "WARN",
        )
        return False
    # Gross-exposure CAP: never deploy more than MAX_GROSS_EXPOSURE_PCT% of
    # equity, regardless of leverage (hard backstop against a mis-set lever).
    cap_pct = self._f("MAX_GROSS_EXPOSURE_PCT", 100.0)
    exposure_mult = book.exposure_mult
    budget_number = getattr(services, 'budget_number', None)
    if budget_number is not None:
        equity, lev, exposure_mult, cap_pct = map(budget_number, (equity, lev, exposure_mult, cap_pct))
    gross = equity * lev * max(0, min(1, exposure_mult))
    gross = min(gross, equity * max(0, cap_pct) / 100)
    gross_cap=getattr(CrossBot,'_cross_apply_gross_cap',None)
    if gross_cap is not None and type(attempt) is _CrossApplyAttempt:
        gross=gross_cap(self,attempt.authority,gross)
    notional = (gross / 2) / params.k_per_side if params.k_per_side > 0 else 0.0
    if notional <= 0:
        log_event(f"[{self.BOT_NAME}] computed leg notional 0 - nothing opened", "WARN")
        return True
    # Pre-balance against claimability BEFORE opening: another bot may have
    # claimed target coins since the universe scan. Open only as many longs
    # as shorts that are actually free, so we never open an orphan leg that
    # neutrality would immediately close again (open-then-close churn).
    is_claimed_by_other = services.load_claim_check()
    held_l = [b for b in book.longs if self.state.has(b)]
    held_s = [b for b in book.shorts if self.state.has(b)]
    new_l = [b for b in book.longs
             if not self.state.has(b) and sym_map.get(b)
             and prices.get(b, [0])[-1] > 0
             and not is_claimed_by_other(sym_map[b], self.BOT_NAME, is_futures=True)]
    new_s = [b for b in book.shorts
             if not self.state.has(b) and sym_map.get(b)
             and prices.get(b, [0])[-1] > 0
             and not is_claimed_by_other(sym_map[b], self.BOT_NAME, is_futures=True)]
    final = min(len(held_l) + len(new_l), len(held_s) + len(new_s))
    claimable_final = final
    new_l = CrossBot._quality_openable_candidates(
        self, new_l, "LONG", book, prices, final, params.lookback_hours)
    new_s = CrossBot._quality_openable_candidates(
        self, new_s, "SHORT", book, prices, final, params.lookback_hours)
    final = min(len(held_l) + len(new_l), len(held_s) + len(new_s))
    if final < claimable_final and final < max(len(held_l), len(held_s)):
        # A planning veto is not an instruction to close retained legs.
        # Leave the incomplete slot due; the independent risk guard stays active.
        log_event(
            f"[{self.BOT_NAME}] quality-eligible counterpart capacity "
            "cannot balance retained legs - no new orders, slot remains due",
            "WAIT",
        )
        return False
    # Cap new legs to what FREE balance can actually margin (shared cross
    # account). Reduce BOTH sides equally so the book stays dollar-neutral
    # instead of opening legs the exchange would reject for InsufficientBalance.
    planned_new_l = max(0, final - len(held_l))
    planned_new_s = max(0, final - len(held_s))
    free_cap_limited = False
    if not self.simulation and (planned_new_l + planned_new_s) > 0:
        margin_per_leg = notional / max(lev, 1.0)
        free = None
        try:
            safe_fetch_balance_usdt = services.load_balance_reader()
            free = safe_fetch_balance_usdt(self.ex, error_logger=self._log_error)
        except Exception:
            free = None
        if free is None or free <= 0 or margin_per_leg <= 0:
            log_event(
                f"[{self.BOT_NAME}] free balance unavailable - "
                f"skip opening new balanced pairs fail-closed; slot remains due",
                "WARN",
            )
            return False
        else:
            cap_n = final
            while cap_n > 0:
                new_needed = (max(0, cap_n - len(held_l))
                              + max(0, cap_n - len(held_s)))
                if new_needed * margin_per_leg <= free * 0.95:
                    break
                cap_n -= 1
            if cap_n < final:
                log_event(f"[{self.BOT_NAME}] free balance {free:.1f} USDT caps "
                          f"new legs to {cap_n}/side (margin {margin_per_leg:.1f}/leg) "
                          f"- opening fewer balanced pairs", "WAIT")
                free_cap_limited = True
                final = cap_n
    to_open = ([(b, "LONG") for b in new_l[:max(0, final - len(held_l))]]
               + [(b, "SHORT") for b in new_s[:max(0, final - len(held_s))]])
    before_prepare = CrossBot._cross_rebalance_state_proof(self)
    marked_book = {}
    if to_open:
        marked_book = CrossBot._cross_known_marked_book(self, CrossBot._active_legs(self))
        if before_prepare is None or marked_book is None:
            if type(attempt) is _CrossApplyAttempt:
                attempt.preflight_veto = True
            log_event(
                f"[{self.BOT_NAME}] retained marked exposure unknown "
                "- no new legs opened", "WAIT",
            )
            return False
        sum_cost = getattr(services, 'sum_budget_cost', math.fsum)
        retained_gross = sum_cost(cost for _side, cost in marked_book.values())
        remaining_gross = max(0.0, gross - retained_gross)
        notional = min(notional, remaining_gross / len(to_open))
        if notional <= 0:
            log_event(f"[{self.BOT_NAME}] gross cap reached by retained "
                      f"legs ({retained_gross:.1f}/{gross:.1f}) - "
                      f"no new legs opened", "WAIT")
            to_open = []
    notional_cap=getattr(CrossBot,'_cross_apply_notional_cap',None)
    if notional_cap is not None and type(attempt) is _CrossApplyAttempt:
        notional=notional_cap(self,attempt.authority,notional)
    if not to_open:
        log_event(f"[{self.BOT_NAME}] no balanced book openable this cycle "
                  f"(coins claimed by other bots / illiquid) - staying as-is",
                  "WAIT")
        if free_cap_limited:
            capped = CrossBot._active_legs(self)
            capped_l = sum(
                1 for leg in capped.values()
                if leg.get("position_type") == "LONG"
            )
            capped_s = sum(
                1 for leg in capped.values()
                if leg.get("position_type") == "SHORT"
            )
            invalid_sides = sorted(
                base for base, leg in capped.items()
                if leg.get("position_type") not in {"LONG", "SHORT"}
            )
            if invalid_sides or capped_l != capped_s:
                log_event(
                    f"[{self.BOT_NAME}] capacity-limited book remains "
                    f"imbalanced ({capped_l}L/{capped_s}S, "
                    f"invalid={invalid_sides}) - slot remains due",
                    "WARN",
                )
                return False
            return True
    original_openings = to_open
    if (self.simulation is False and not marked_book and type(attempt) is _CrossApplyAttempt
            and attempt.authority is not None):
        from trading.cross_rebalance_recovery import prune_consumed_rebalance_entries
        to_open = prune_consumed_rebalance_entries(self, attempt.authority, to_open, book)
    if (type(attempt) is _CrossApplyAttempt and attempt.authority is not None
            and CrossBot._cross_opening_has_booked_identity(self, attempt.authority, to_open)):
        log_event(f"[{self.BOT_NAME}] frozen opening contains a booked generation", "WAIT")
        if self.simulation:
            self._enforce_neutrality(book)
            return _marked_cross_book_is_neutral(self, CrossBot)
        attempt.preflight_veto = True
        return False
    prepared_entries = CrossBot._prepare_cross_live_entries(
        self, to_open, notional, book, prices, sym_map, final, params.lookback_hours,
    )
    if prepared_entries is None:
        if type(attempt) is _CrossApplyAttempt:
            attempt.preflight_veto = True
        return False
    if (before_prepare != CrossBot._cross_rebalance_state_proof(self)
            or to_open and not CrossBot._cross_projected_book_allows_entries(
                self, marked_book, to_open, prepared_entries, notional, gross,
            )):
        if type(attempt) is _CrossApplyAttempt:
            attempt.preflight_veto = True
        return False
    if to_open != original_openings and prune_consumed_rebalance_entries(
            self, attempt.authority, original_openings, book) != to_open:
        attempt.preflight_veto = True
        return False
    open_phase=getattr(CrossBot,'_cross_prepare_open_phase',None)
    if open_phase is not None and type(attempt) is _CrossApplyAttempt:
        if not open_phase(self,attempt.authority,to_open,notional,gross):
            attempt.preflight_veto=True
            return False
    # All entries have already passed the complete, unchanged preflight.
    # Preserve ranking within each side while reducing projected net exposure
    # between sequential fills. These are quote-cost projections, not fills.
    queues = {side: [leg for leg in to_open if leg[1] == side]
              for side in ("LONG", "SHORT")}
    planned_cost = {base: (notional if self.simulation
                           else prepared_entries[base].actual_cost)
                    for base, _side in to_open}
    projected_net = math.fsum(cost if side == "LONG" else -cost
                              for side, cost in marked_book.values())
    ordered_openings = []
    while queues["LONG"] or queues["SHORT"]:
        heads = [queue[0] for queue in queues.values() if queue]
        base, side = min(heads, key=lambda leg: abs(projected_net
            + (planned_cost[leg[0]] if leg[1] == "LONG" else -planned_cost[leg[0]])))
        ordered_openings.append((base, side))
        queues[side].pop(0)
        projected_net = math.fsum((projected_net,
            planned_cost[base] if side == "LONG" else -planned_cost[base]))
    to_open = ordered_openings
    authority = attempt.authority if type(attempt) is _CrossApplyAttempt else None
    for base, side in to_open:
        if self._shutdown_event.is_set():
            return False
        if type(attempt) is _CrossApplyAttempt:
            attempt.mutation_possible = True
        CrossBot._open_leg_with_quality(
            self, base, sym_map[base], side, notional, prices[base][-1],
            lev, book, prices, final, params.lookback_hours,
            authority=authority,
            **({"prepared_entry": prepared_entries[base]} if base in prepared_entries else {}))
        if getattr(authority, "entry_identity_conflict", False):
            self._enforce_neutrality(book)
            return False
        if CrossBot._cross_account_opening_restricted(self):
            self._enforce_neutrality(book)
            return False
        if not CrossBot._entry_recovery_allows_live_open(self):
            log_event(
                f"[{self.BOT_NAME}] rebalance interrupted - entry "
                "outcome requires reconciliation",
                "WAIT",
            )
            self._enforce_neutrality(book)
            return False

    # Backstop: a leg can still fail mid-open (min-size / claim race) and
    # leave the book net-directional - trim the excess to stay neutral.
    self._enforce_neutrality(book)
    settled = CrossBot._neutrality_book_legs(self, self.state.get_all())
    if settled is None or any(row.get("full_exit_client_order_id") for row in settled.values()):
        return False
    settled_l = sum(
        1 for leg in settled.values()
        if leg.get("position_type") == "LONG"
    )
    settled_s = sum(
        1 for leg in settled.values()
        if leg.get("position_type") == "SHORT"
    )
    invalid_sides = sorted(
        base for base, leg in settled.items()
        if leg.get("position_type") not in {"LONG", "SHORT"}
    )
    if invalid_sides or settled_l != settled_s:
        log_event(
            f"[{self.BOT_NAME}] rebalance neutrality incomplete "
            f"({settled_l}L/{settled_s}S, invalid={invalid_sides}) - "
            f"slot remains due",
            "WARN",
        )
        return False
    return True


def run_cross_neutrality(host, book, *, services) -> None:
    """Ensure equal LONG and SHORT count (= equal notional -> dollar-neutral).
    If a leg failed to open, close the WEAKEST-conviction excess on the
    heavier side rather than run net-directional until the next rebalance."""
    self = host
    CrossBot = services.cross_type
    log_event = services.log_event
    if not CrossBot._entry_recovery_allows_live_open(self):
        return
    rows = self.state.get_all()
    cur = CrossBot._neutrality_book_legs(self, rows)
    if cur is None or any(row.get("full_exit_client_order_id") for row in cur.values()):
        return
    open_l = [b for b, d in cur.items() if d.get("position_type") == "LONG"]
    open_s = [b for b, d in cur.items() if d.get("position_type") == "SHORT"]
    nl, ns = len(open_l), len(open_s)
    if nl == ns or nl + ns != len(cur):
        return
    if nl > ns:
        # book.longs ranked strongest-first -> weakest conviction at the end
        excess = [b for b in reversed(book.longs) if b in open_l][:nl - ns]
    else:
        # book.shorts ranked: weakest performer last -> weakest conviction first
        excess = [b for b in book.shorts if b in open_s][:ns - nl]
    if excess:
        log_event(f"[{self.BOT_NAME}] neutrality: book imbalanced "
                  f"({nl}L/{ns}S) - closing {len(excess)} excess leg(s) "
                  f"{excess}", "WARN")
        for b in excess:
            if not self.state.has(b):
                return
            if self._close_leg(b, cur[b], reason="neutrality", neutrality_rows=rows) is False:
                return
            if self.state.has(b):
                return
            rows.pop(b)


def run_cross_topup(host, *, services) -> bool:
    self = host
    CrossBot = services.cross_type
    owner_scope = services.owner_scope()
    with owner_scope(self):
        """Fill missing legs toward K/side from the CURRENT signal - closes a
        one-sided gap first, then adds balanced pairs. Only opens new, claimable
        legs; never closes held/adopted ones (no churn). Works on a
        restart-adopted book (no cached book needed). Returns True only for a
        completed attempt or an intentional risk/shutdown/no-op skip."""
        log_event = services.logger()
        is_claimed_by_other = services.claim_check()
        is_bot_paused = services.paused_check()
        resume_row=None
        if not CrossBot._load_rebalance_state(self):
            resume_row=CrossBot._cross_pending_operation(self)
            if resume_row is None or resume_row['plan']['kind']!='topup':return False
        if CrossBot._cross_restore_opening_restriction(self, resume_row):
            if resume_row is not None:
                CrossBot._cross_retire_restricted_apply(self, resume_row)
            return False
        if self.safe_mode is not None and self.safe_mode.is_active():
            log_event(f"[{self.BOT_NAME}] SAFE_MODE - top-up skipped "
                      f"({self.safe_mode.reason()})", "WAIT")
            return True
        if not CrossBot._cross_refresh_owner_snapshot(self,None if resume_row is None else resume_row['operation_id']):return False
        if getattr(self, "_cross_risk_snapshot_ok", True) is not True:
            log_event(
                f"[{self.BOT_NAME}] top-up skipped - account risk snapshot "
                "is unavailable",
                "WAIT",
            )
            return False
        if not CrossBot._entry_recovery_allows_live_open(self):
            log_event(
                f"[{self.BOT_NAME}] top-up deferred - entry recovery "
                "unresolved",
                "WAIT",
            )
            return False
        try:
            paused, why = is_bot_paused(
                self.BOT_NAME, exchange=self.ex, simulation=self.simulation)
        except Exception as exc:
            log_event(f"[{self.BOT_NAME}] top-up skipped - risk gate "
                      f"unavailable ({type(exc).__name__})", "WARN")
            return False
        if paused:
            log_event(f"[{self.BOT_NAME}] paused: {why}", "WAIT")
            return True
        get_connection = services.connection()
        if self.simulation and resume_row is not None:
            from trading.cross_rebalance_recovery import entries_have_booked_identity

            if self._shutdown_event.is_set():
                return True
            unopened = (leg for leg in resume_row['plan']['entries'] if not self.state.has(leg['base']))
            if entries_have_booked_identity(get_connection(), unopened):
                authority = CrossBot._cross_claim_operation(self, resume_row)
                if authority is None:
                    return False
                return _finish_booked_sim_topup(self, CrossBot, authority, log_event)
        if resume_row is None:params=self._xsec_params()
        else:
            frozen_inputs = services.frozen_inputs()
            book,params=frozen_inputs(resume_row)
        k = int(params.k_per_side)
        prices, sym_map = self._fetch_universe_prices(params.lookback_hours)
        if self._shutdown_event.is_set():
            return True
        if not prices:
            log_event(f"[{self.BOT_NAME}] top-up: no universe data - skipped", "WARN")
            return False
        current_slot = int(services.rebalance_now_sec()) // CrossBot._rebalance_interval_sec(self)
        if resume_row is None and current_slot != self._last_rebalance_slot:return False
        if resume_row is not None:current_slot=json.loads(resume_row['target_risk'])['slot']
        journal = services.journal()
        owner=journal.current_owner(self)
        if resume_row is None and not CrossBot._cross_topup_generations_match(
                self, journal, get_connection(), owner.scope):
            log_event(f"[{self.BOT_NAME}] top-up deferred - slot return basis unknown", "WAIT")
            return False
        self._topup_attempts=journal.topup_attempts(get_connection(),owner.scope,current_slot)
        if resume_row is None and self._topup_attempts>=self._topup_max:return True
        before_prepare = None
        cur = None
        records_slot_evidence = getattr(CrossBot, "_uses_research_slot_evidence", None)
        research_slot = records_slot_evidence is not None and records_slot_evidence(self)
        if resume_row is None:
            selection = {"retain_sim_ranking": True} if self.simulation else {}
            if research_slot:
                before_prepare = CrossBot._cross_rebalance_state_proof(self)
                if before_prepare is None:
                    return False
                cur = CrossBot._active_legs(self)
                selection = CrossBot._sim_selection_options(self, cur)
            book = services.compute_target_book(
                prices, self._recent_rebalance_returns, params,
                completed_crash_flat_slot=CrossBot._completed_cross_flat_slot(self, current_slot),
                **selection,
            )
        self._cross_regime_snapshot = CrossBot._cross_market_structure(
            book,
            prices,
            getattr(self, "_cross_quote_volumes", {}),
            getattr(self, "_cross_funding_pct", {}),
        )
        if getattr(book, "is_flat", False):
            return True
        if cur is None:
            before_prepare = CrossBot._cross_rebalance_state_proof(self)
            if before_prepare is None:
                return False
            cur = CrossBot._active_legs(self)
        active_sides = {
            base: CrossBot._safe_exchange_text(
                row.get("position_type"),
            ).upper()
            for base, row in cur.items()
        }
        invalid_sides = sorted(
            base for base, side in active_sides.items()
            if side not in {"LONG", "SHORT"}
        )
        if invalid_sides:
            log_event(
                f"[{self.BOT_NAME}] top-up invalid active-leg sides "
                f"{invalid_sides} - no new legs opened",
                "ERROR",
            )
            return False
        held_l = sum(1 for side in active_sides.values() if side == "LONG")
        held_s = sum(1 for side in active_sides.values() if side == "SHORT")

        def _cand(side_list):
            return [b for b in side_list
                    if not self.state.has(b) and sym_map.get(b)
                    and prices.get(b, [0])[-1] > 0
                    and not is_claimed_by_other(sym_map[b], self.BOT_NAME, is_futures=True)]
        if resume_row is None:
            cand_l=_cand(book.longs);cand_s=_cand(book.shorts)
        else:
            if any(sym_map.get(base)!=full for base,full in resume_row['plan']['symbol_map'].items()):return False
            candidates=resume_row['plan']['entries']
            cand_l=_cand([leg['base'] for leg in candidates if leg['side']=='LONG'])
            cand_s=_cand([leg['base'] for leg in candidates if leg['side']=='SHORT'])
        cand_l = CrossBot._quality_openable_candidates(
            self, cand_l, "LONG", book, prices, k, params.lookback_hours)
        cand_s = CrossBot._quality_openable_candidates(
            self, cand_s, "SHORT", book, prices, k, params.lookback_hours)
        add_l, add_s = self._topup_counts(held_l, held_s, k,
                                          len(cand_l), len(cand_s))
        if add_l<=0 and add_s<=0:
            if resume_row is None:return True
            if (resume_row['phase'] == 'APPLYING'
                    and any(leg['base'] not in cur for leg in resume_row['plan']['retained'])):
                superseded = journal.supersede_topup(
                    get_connection(), owner, operation_id=resume_row['operation_id'],
                    expected_revision=resume_row['revision'], state_proof=before_prepare,
                )
                if superseded is not None:
                    CrossBot._install_cross_risk_payload(self, resume_row['before_risk'])
                    return True
            connection = get_connection()
            mode = "SIM" if self.simulation else "LIVE"
            # A missing state row needs the terminal intent for this frozen leg.
            for leg in resume_row['plan']['entries']:
                current = self.state.get(leg['base'])
                if current is not None:
                    if current.get('entry_id') != leg['entry_id']:
                        return False
                    continue
                finalized = connection.execute(
                    """SELECT 1 FROM main.order_intents
                       WHERE intent_id=? AND bot_name=? AND mode=? AND symbol=?
                         AND direction=? AND client_order_id=? AND status='FINALIZED'""",
                    (leg['entry_id'], self.BOT_NAME, mode, leg['symbol'], leg['side'],
                     leg['client_order_id']),
                ).fetchone()
                if finalized is None:
                    return False
            authority=CrossBot._cross_claim_operation(self,resume_row)
            try:
                return (CrossBot._cross_ready_commit(self,authority)
                    and CrossBot._finish_cross_risk_apply(self,authority))
            finally:authority.active=False
        marked_book = CrossBot._cross_known_marked_book(self, cur)
        if marked_book is None:
            log_event(
                f"[{self.BOT_NAME}] top-up marked exposure unknown "
                "- no new legs opened", "WAIT",
            )
            return False
        lev = self._leverage()
        equity = self._equity()
        cap_pct = self._f("MAX_GROSS_EXPOSURE_PCT", 100.0)
        exposure_mult = book.exposure_mult
        budget_number = getattr(services, 'budget_number', None)
        if budget_number is not None:
            equity, lev, exposure_mult, cap_pct = map(budget_number, (equity, lev, exposure_mult, cap_pct))
        gross = equity * lev * max(0, min(1, exposure_mult))
        gross = min(gross, equity * max(0, cap_pct) / 100)
        notional = (gross / 2) / k if k > 0 else 0.0
        if notional <= 0:
            return False
        sum_cost = getattr(services, 'sum_budget_cost', math.fsum)
        retained_gross = sum_cost(cost for _side, cost in marked_book.values())
        new_count = add_l + add_s
        if new_count > 0:
            remaining_gross = max(0.0, gross - retained_gross)
            notional = min(notional, remaining_gross / new_count)
            if notional <= 0:
                log_event(f"[{self.BOT_NAME}] top-up skipped: retained gross "
                          f"{retained_gross:.1f} already reaches cap "
                          f"{gross:.1f}", "WAIT")
                return True
        if resume_row is not None and resume_row['open_budget_json'] is not None:
            budget=json.loads(resume_row['open_budget_json'])
            gross=min(gross,budget['gross_ceiling']);notional=min(notional,budget['notional_ceiling'])
        planned = ([(base, "LONG") for base in cand_l[:add_l]]
                   + [(base, "SHORT") for base in cand_s[:add_s]])
        if not self.simulation and resume_row is not None:
            from trading.cross_rebalance_recovery import entries_have_booked_identity

            selected = set(planned)
            entries = (leg for leg in resume_row['plan']['entries']
                       if (leg['base'], leg['side']) in selected)
            if entries_have_booked_identity(get_connection(), entries):
                log_event(f"[{self.BOT_NAME}] frozen top-up contains a booked generation", "WAIT")
                return False
        prepared_entries = CrossBot._prepare_cross_live_entries(
            self, planned, notional, book, prices, sym_map, k, params.lookback_hours,
        )
        if prepared_entries is None:
            return False
        if before_prepare != CrossBot._cross_rebalance_state_proof(self):
            return False
        if not CrossBot._cross_projected_book_allows_entries(
            self, marked_book, planned, prepared_entries, notional, gross,
        ):
            return False
        target_payload = services.encode_rebalance_state(
            self._last_rebalance_slot, self._recent_rebalance_returns,
            self._cross_crash_flat, getattr(self, "_force_token_applied", None),
            risk_evidence=self._cross_risk_evidence,risk_schema=3,
        )
        if resume_row is None:
            selection_proof = ({"selection_state_proof": before_prepare}
                               if research_slot else {})
            authority = CrossBot._begin_cross_risk_apply(
                self, "topup", current_slot, target_payload, self._cross_risk_evidence["cursor"],
                book=book,params=params,sym_map=sym_map,prices=prices,planned=planned,
                **selection_proof,
            )
        else:
            authority=CrossBot._cross_claim_operation(self,resume_row)
        if authority is None:
            return False
        if CrossBot._cross_opening_has_booked_identity(self, authority, planned):
            if self.simulation:
                return _finish_booked_sim_topup(self, CrossBot, authority, log_event)
            log_event(f"[{self.BOT_NAME}] frozen top-up contains a booked generation", "WAIT")
            authority.active = False
            return False
        if not CrossBot._cross_prepare_open_phase(self,authority,planned,notional,gross):return False
        topup_ticket = None
        topup_capture_attached = getattr(self, '_original_cross_topup_scan_capture', None) is not None
        if topup_capture_attached:
            try:
                begin_original_cross_topup = services.begin_capture()
                topup_ticket = begin_original_cross_topup(self, authority, current_slot, planned)
            except Exception:
                pass  # Optional source capture cannot change the original trading call.
        attempt_no = self._topup_attempts + 1
        log_event(f"[{self.BOT_NAME}] top-up {attempt_no}/{self._topup_max}: "
                  f"book {held_l}L/{held_s}S -> adding {add_l}L/{add_s}S", "SCAN")
        self._rebalance_in_progress = True
        operation_raised = False
        attempt_started = False
        operation_completed = False
        try:
            for b in cand_l[:add_l]:
                if self._shutdown_event.is_set():
                    return True
                if not attempt_started:
                    CrossBot._cross_count_topup_attempt(self,authority)
                    attempt_started=True
                CrossBot._open_leg_with_quality(
                    self, b, sym_map[b], "LONG", notional, prices[b][-1],
                    lev, book, prices, k, params.lookback_hours,
                    authority=authority,
                    **({"prepared_entry": prepared_entries[b]} if b in prepared_entries else {}))
                if (getattr(authority, "entry_identity_conflict", False)
                        or CrossBot._cross_account_opening_restricted(self)
                        or not CrossBot._entry_recovery_allows_live_open(self)):
                    return False
            for b in cand_s[:add_s]:
                if self._shutdown_event.is_set():
                    return True
                if not attempt_started:
                    CrossBot._cross_count_topup_attempt(self,authority)
                    attempt_started=True
                CrossBot._open_leg_with_quality(
                    self, b, sym_map[b], "SHORT", notional, prices[b][-1],
                    lev, book, prices, k, params.lookback_hours,
                    authority=authority,
                    **({"prepared_entry": prepared_entries[b]} if b in prepared_entries else {}))
                if (getattr(authority, "entry_identity_conflict", False)
                        or CrossBot._cross_account_opening_restricted(self)
                        or not CrossBot._entry_recovery_allows_live_open(self)):
                    return False
            operation_completed = True
        except BaseException:
            operation_raised = True
            raise
        finally:
            self._rebalance_in_progress = False
            authority.active = False
            entry_identity_conflict = getattr(authority, "entry_identity_conflict", False)
            if operation_raised or entry_identity_conflict:
                # A failed apply cannot earn a settle window, even when state
                # inspection itself fails or happens to report equal counts.
                self._neutrality_settle_until = 0.0
                self._last_neutrality_check = 0.0
            try:
                cur = CrossBot._active_legs(self)
                settled_sides = {
                    base: CrossBot._safe_exchange_text(
                        row.get("position_type"),
                    ).upper()
                    for base, row in cur.items()
                }
                long_n = sum(
                    1 for side in settled_sides.values() if side == "LONG"
                )
                short_n = sum(
                    1 for side in settled_sides.values() if side == "SHORT"
                )
                invalid_sides = sorted(
                    base for base, side in settled_sides.items()
                    if side not in {"LONG", "SHORT"}
                )
                if long_n == short_n and not (invalid_sides or operation_raised or entry_identity_conflict):
                    self._neutrality_settle_until = time.monotonic() + 120.0
                elif long_n != short_n or invalid_sides:
                    self._neutrality_settle_until = 0.0
                    self._last_neutrality_check = 0.0
                    self._neutrality_guard(force=True)
            except Exception as recovery_error:
                if not operation_raised:
                    raise
                try:
                    log_event(
                        f"[{self.BOT_NAME}] top-up neutrality recovery failed "
                        f"({type(recovery_error).__name__})",
                        "ERROR",
                    )
                except Exception:
                    pass
                try:
                    self._log_error(
                        "cross top-up neutrality recovery",
                        recovery_error,
                    )
                except Exception:
                    pass
            if topup_capture_attached:
                primary_error = sys.exception()
                try:
                    finish_original_cross_topup = services.finish_capture()
                    finish_original_cross_topup(
                        self, topup_ticket, legs_returned=operation_completed,
                        interrupted=operation_raised)
                except BaseException as capture_error:
                    if primary_error is not None:
                        if capture_error is not primary_error:
                            primary_error.add_note(
                                'CROSS topup capture cleanup: ' + type(capture_error).__name__)
                    elif not isinstance(capture_error, Exception):
                        raise
        if not operation_completed:
            return False
        authority.active = True
        try:
            return (CrossBot._cross_ready_commit(self,authority)
                and CrossBot._finish_cross_risk_apply(self, authority))
        finally:
            authority.active = False

