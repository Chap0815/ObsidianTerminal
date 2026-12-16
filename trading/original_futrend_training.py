"""Fit one explicit FUTREND scope from retained original native evidence.

This is an offline consumer. A retained campaign chain is not an authenticated
account history, a complete capture namespace, or permission to activate a model.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from contextvars import ContextVar
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import hashlib
import importlib
import json
import math
from pathlib import Path
import time
from functools import wraps

FEATURE_SCHEMA = "original_futrend_preentry_v1"
FEATURE_ORDER = ("score", "spread_bps", "funding_rate_pct", "trend_votes", "realized_vol")
LABEL_BASIS = "native_net_cashflows_over_final_filled_entry_margin_v1"
MAX_RECORDS = 100_000
MAX_BYTES = 256 * 1024 * 1024
MAX_SECONDS = 120.
MAX_REPORT_BYTES = 16 * 1024 * 1024
_COSTS = {
    "native_closed_receipt_pit_v1": ("actual_native_r1", "actual_entry_finance_seal", "witnessed_as_of_v1"),
    "private_position_payments_v2": ("observed_position_cash_allocation", "private_position_payments", "position_cumulative_cash_delta_at_observation_v2"),
    "private_account_payments_v1": ("verified_account_payment", "private_account_payments", "account_payment_sum_v1"),
    "public_settlements_v1": ("estimated_public_model", "public_settlements", "settlement_mark_quantity_v1"),
    "public_current_rate_schedule_v1": ("estimated_public_model", "public_current_rate_schedule", "entry_notional_current_rate_schedule_v1"),
}
_FLAGS = dict(research_only=True, promotion_eligible=False, runtime_model_changed=False,
    account_truth_verified=False, source_authority_verified=False,
    original_first_ack_verified=False, retained_namespace_completeness_verified=False,
    full_private_io_coverage_verified=False, startup_continuity_verified=False,
    statistical_independence_verified=False)
_ACCOUNTING = {"accounting_insert_commit_ack", "accounting_existing_trade_read_ack"}
_GRAPHS = {"original_close_graph_event_v1", "original_recovery_graph_event_v1"}
# Exact pre-sidecar manifests retained for the reviewed direct MEXC SIM partial.
_MEXC_SIM_PARTIAL_TARGETS = {
    ("core.database", "save_trade_db"):
        "253b648005f13a7671341038b586fcc38d3a2485bf0e6f180579b1eff8a4da7d",
    ("trading.futures_partial_exit_policy", "execute_futures_partial_tp"):
        "c47657cd17661cc446233bb03f43f3e44b443f5224e63f6bdadd62bb09df0abd",
}
_READ_SCOPE = object()
_ACTIVE_INDEX = ContextVar('original_futrend_private_read_index', default=None)


def _pinned_read_scope(function):
    """Cache only inside one synchronous public read of caller-pinned snapshots.

    The caller must not reuse its handles concurrently or change their snapshot
    during this read. No user provider or callback is invoked by the cache.
    """
    @wraps(function)
    def wrapped(*args, **kwargs):
        token = _ACTIVE_INDEX.set(_READ_SCOPE)
        try:
            return function(*args, **kwargs)
        finally:
            _ACTIVE_INDEX.reset(token)
    return wrapped


class _Unready(Exception):
    """A missing local campaign boundary, not permission to discard a day."""


def _number(value, *, positive=False):
    if type(value) not in (int, float):
        raise ValueError("original training requires finite native numbers")
    try:
        result = float(value)
    except OverflowError as error:
        raise ValueError("original training numeric overflow") from error
    if not math.isfinite(result) or positive and result <= 0:
        raise ValueError("original training requires finite positive quantities")
    return result


def _same_number(left, right):
    return math.isclose(_number(left), _number(right), rel_tol=1e-9, abs_tol=0.)


def _utc(value):
    if type(value) is str:
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("original training requires an explicit UTC as-of")
    return value.astimezone(timezone.utc)


def _native_time(value):
    # The native journal contract defines these frozen strings as UTC.
    if type(value) is not str or len(value) != 19:
        raise ValueError("original journal time is not canonical UTC")
    result = datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    if result.strftime("%Y-%m-%d %H:%M:%S") != value:
        raise ValueError("original journal time is not canonical UTC")
    return result


def _ms(value):
    return datetime.fromtimestamp(value / 1000, timezone.utc)


def _plain(value):
    if type(value) is datetime:
        return _utc(value).isoformat().replace("+00:00", "Z")
    if type(value) is dict:
        return {key: _plain(item) for key, item in value.items()}
    if type(value) in (list, tuple):
        return [_plain(item) for item in value]
    if value is None or type(value) in (str, bool, int):
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise ValueError("unsupported original training report value")


def _hash(value):
    return hashlib.sha256(json.dumps(_plain(value), sort_keys=True, separators=(",", ":"),
        ensure_ascii=False, allow_nan=False).encode("utf-8")).hexdigest()


def _scope(value):
    from trading.original_persistence_receipts import _token
    if type(value) is dict and 'scope_version' in value:
        from trading import original_persistence_receipts as owner
        from trading.native_training_qualification import _origin
        validator, proof = _origin(owner.__name__, 'validate_credential_capture_scope')
        if validator is not owner.validate_credential_capture_scope or not proof.matches(validator):
            raise ValueError('original training credential scope validator differs')
        validated = validator(value)
        if validator is not owner.validate_credential_capture_scope or not proof.matches(validator):
            raise ValueError('original training credential scope validator changed')
        return dict(validated)
    if (type(value) is not dict or set(value) != {"bot", "mode", "venue", "market_type", "account_scope"}
            or value["bot"] != "FUTREND" or value["mode"] not in ("LIVE", "SIM")
            or value["market_type"] != "swap"):
        raise ValueError("original training requires one explicit FUTREND mode/venue/account scope")
    _token(value["venue"])
    _token(value["account_scope"], nullable=True)
    if value["venue"] != value["venue"].lower():
        raise ValueError("original training venue must retain its canonical native scope")
    return dict(value)


def _bound(row):
    record, witness = row["record"], row["witness"]
    observed = record.get("original_ack_upper_ms", record.get("observation", {}).get("upper_ms"))
    stored = witness["available_by_ms"] if witness is not None else None
    return max(observed, stored) if observed is not None and stored is not None else None


class _Index:
    """Bounded full enumeration of the supplied pinned segments, not a roster grant."""
    def __init__(self, connections, scope, cutoff):
        from core.original_receipt_store import _FACTS
        from core.original_service_port_reader import _read_one
        self.connections = tuple(connections) if type(connections) in (list, tuple) else (connections,)
        if (not 1 <= len(self.connections) <= 128
                or len({id(conn) for conn in self.connections}) != len(self.connections)
                or any(not conn.in_transaction or conn.execute("PRAGMA read_uncommitted").fetchone()[0]
                       for conn in self.connections)):
            raise ValueError("original training requires independently pinned isolated segments")
        self.scope, self.cutoff = scope, cutoff
        self.deadline, self.bytes, self.lookups = time.monotonic() + MAX_SECONDS, 0, 0
        self.rows, self.requests, self.completions = {}, [], {}
        self.by_generation = defaultdict(list)
        self.pair_cache = {}
        self._cache_ready, self._validated_bytes = False, {}
        from trading.original_futrend_partitioned_training import _native_budget
        _native_budget(self, 'start')
        for conn in self.connections:
            cursor = conn.execute(f"SELECT record_id FROM main.{_FACTS} ORDER BY record_id LIMIT ?", (MAX_RECORDS + 1,))
            for (identity,) in cursor:
                self.check()
                if len(self.rows) >= MAX_RECORDS or identity in self.rows:
                    raise ValueError("original training record limit or duplicate retained identity")
                charged_before = self.bytes
                row = _read_one(conn, identity, self)
                self._validated_bytes[identity] = self.bytes - charged_before
                self.rows[identity] = row
                _native_budget(self, 'record')
                record = row["record"]
                if record["scope"] != scope:
                    continue
                generation = record.get("generation", record.get("request", {}).get("state_generation"))
                if generation is not None:
                    self.by_generation[generation].append(record)
                if record.get("phase") == "request":
                    self.requests.append(record)
                elif record.get("phase") == "completion":
                    request_id = record["request_event_id"]
                    if request_id in self.completions:
                        raise ValueError("original request has multiple retained completions")
                    self.completions[request_id] = record
        self.fingerprint = _hash([{ "record_id": identity, "sha256": row["record_sha256"],
            "witness_sha256": _hash(row["witness"]) if row["witness"] is not None else None}
            for identity, row in sorted(self.rows.items())])
        self._cache_ready = True
        if _ACTIVE_INDEX.get() is _READ_SCOPE:
            _ACTIVE_INDEX.set(self)

    def check(self):
        if time.monotonic() >= self.deadline:
            raise ValueError("original training evidence time budget exceeded")

    def lookup(self):
        self.check()
        self.lookups += 1
        from trading.original_futrend_partitioned_training import _native_budget
        _native_budget(self, 'lookup')
        if self.lookups > MAX_RECORDS:
            raise ValueError("original training evidence lookup budget exceeded")

    def charge(self, size):
        self.check()
        self.bytes += size
        from trading.original_futrend_partitioned_training import _native_budget
        _native_budget(self, 'charge', size)
        if self.bytes > MAX_BYTES:
            raise ValueError("original training evidence byte budget exceeded")

    def read(self, request, reader=None, *, graph_family=None):
        from core.original_service_port_reader import read_private_port_pair
        self.check()
        if reader is None:
            reader = read_private_port_pair
        key = (reader.__module__, reader.__name__, request["record_id"])
        if graph_family is not None:
            key += (graph_family,)
        if key not in self.pair_cache:
            end = self.completions.get(request["record_id"])
            options = {} if graph_family is None else dict(family=graph_family)
            self.pair_cache[key] = reader(self.connections, request["record_id"],
                None if end is None else end["record_id"], expected_scope=self.scope,
                expected_invocation_id=request["invocation_id"], cutoff_ms=self.cutoff, _budget=self, **options)
        return self.pair_cache[key]

    def at_cutoff(self, request):
        bound = _bound(self.rows[request["record_id"]])
        return bound is not None and bound <= self.cutoff

    def leaves(self, pair):
        result = []
        for declaration in pair["leaf_records"]:
            row = self.rows.get(declaration["record_id"])
            if row is None or declaration["queued"] is not True:
                raise _Unready("missing_native_ack")
            if row["record_sha256"] != declaration["record_sha256"]:
                raise ValueError("native ACK differs from its original declaration")
            result.append(row)
        return result


def _ready(pair, *, availability="linked_evidence_available_by_ms"):
    if pair is None or pair["state"] != "RECORDED":
        raise _Unready("incomplete_native_pair")
    bound = pair[availability]
    if bound is None:
        raise _Unready("unknown_native_availability")
    return bound


def _native_target(manifest, module, qualname):
    """Read known research bodies without executing historical producer code."""
    from trading.original_native_profiles import validate_original_native_target
    try:
        return validate_original_native_target(manifest, module, qualname)
    except ValueError as error:
        raise _Unready("native_source_version_mismatch") from error


def _validate_direct_partial_target(manifest, role, scope, policy):
    """Check a loaded role in an already linked direct partial-effect chain."""
    from trading.original_native_profiles import _manifest_bytes

    expected = _MEXC_SIM_PARTIAL_TARGETS.get(role)
    if (expected is not None and policy == "public_current_rate_schedule_v1"
            and scope == {"bot": "FUTREND", "mode": "SIM", "venue": "mexc",
                          "market_type": "swap", "account_scope": None}):
        try:
            raw = _manifest_bytes(manifest, *role)
        except ValueError as error:
            raise _Unready("native_source_version_mismatch") from error
        if hashlib.sha256(raw).hexdigest() == expected:
            return
    _native_target(manifest, *role)


def _entry(index, feature):
    request = feature["request"]
    operands = request["request"]["kwargs"]
    generation, symbol = feature["entry_id"], operands["symbol"]
    _native_target(request["target_loaded"], "trading.expectancy_telemetry", "emit_expectancy_candidate")
    if feature["decision_state"] != "known":
        raise _Unready("unknown_predecision_interval")
    lower, upper = feature["decision_lower_ms"], feature["decision_upper_ms"]
    if _ms(lower).date() != _ms(upper).date():
        raise _Unready("ambiguous_predecision_utc_day")
    _ready(feature["pair"])
    available = feature["available_by_ms"]
    if (available is None or feature["available_at_cutoff"] is not True
            or available < upper or lower > upper):
        raise _Unready("unknown_predecision_availability")
    if available > index.cutoff or upper > index.cutoff:
        raise _Unready("feature_not_available_at_as_of")
    try:
        vector = {key: _number(operands["features"][key]) for key in FEATURE_ORDER}
    except ValueError as error:
        raise _Unready("missing_original_feature") from error
    finals = [item for item in index.by_generation[generation]
        if item.get("phase") == "request" and item["request"]["service"] == "service.promote_position_generation"
        and item["request"]["kwargs"].get("finalize_entry") is True
        and index.at_cutoff(item)]
    if len(finals) != 1:
        raise _Unready("missing_or_ambiguous_final_entry")
    final = finals[0]
    if (final["invocation_id"] != request["invocation_id"]
            or final["invocation_sha256"] != request["invocation_sha256"]
            or final["request"]["ordinal"] <= request["request"]["ordinal"]):
        raise ValueError("final entry is not after its original feature request in the same invocation")
    _native_target(final["target_loaded"], "bot_utils.trade_state", "promote_position_generation")
    pair = index.read(final)
    available = max(available, _ready(pair))
    if pair["completion"]["outcome"] != {"status": "returned", "response": {"type": "value", "value": True}}:
        raise _Unready("final_entry_not_promoted")
    leaves = index.leaves(pair)
    states = [item for item in leaves if item["record"]["kind"] == "state_file_write_ack"]
    if len(states) != 1:
        raise _Unready("final_entry_requires_one_durable_state_ack")
    leaf = states[0]["record"]
    invocation = leaf["binding_evidence"]["invocation"]
    if invocation["caller_kind"] != "private_entry":
        raise ValueError("final entry ACK is not a native entry invocation")
    _native_target(leaf["binding_evidence"]["caller_loaded"], "trading.futrend_entry_policy", "run_futrend_open_position")
    row = leaf["facts"]["snapshot"].get(symbol)
    fields = final["request"]["args"][2]
    if (type(row) is not dict or row.get("entry_id") != generation
            or any(row.get(key) != fields.get(key) for key in ("entry_id", "amount", "original_amount", "invested_usdt", "buy", "leverage", "entry_contract_size"))):
        raise ValueError("final entry durable snapshot differs from actual filled operands")
    if (row.get("provisional") is not False or row.get("entry_price_unverified") is not False
            or row.get("position_type") != "LONG" or row.get("accounting_pending_partials")
            or row.get("partial_sold") or row.get("unpriced_external_partials")):
        raise _Unready("unverified_or_already_fragmented_entry")
    quantity = _number(row.get("amount"), positive=True)
    margin = _number(row.get("invested_usdt"), positive=True)
    contract = _number(row.get("entry_contract_size"), positive=True)
    entry_price, leverage = _number(row.get("buy"), positive=True), _number(row.get("leverage"), positive=True)
    if (not _same_number(row.get("original_amount"), quantity)
            or not _same_number(margin, quantity * contract * entry_price / max(leverage, 1.))):
        raise _Unready("final_entry_quantity_margin_mismatch")
    references = [request["record_id"], feature["completion"]["record_id"], final["record_id"],
        pair["completion"]["record_id"], leaf["record_id"]]
    if index.scope["mode"] == "LIVE":
        admissions = [item for item in index.by_generation[generation] if item.get("phase") == "request"
            and item["request"]["service"] == "service.evaluate_entry_admission"
            and item["invocation_id"] == request["invocation_id"]
            and index.at_cutoff(item)]
        if len(admissions) != 1:
            raise _Unready("missing_or_ambiguous_live_admission")
        admission = admissions[0]
        args = admission["request"]["kwargs"]
        if (args["features"] != operands["features"] or args["intent_id"] != generation
                or not request["request"]["ordinal"] < admission["request"]["ordinal"] < final["request"]["ordinal"]):
            raise ValueError("native LIVE admission differs from its original feature decision")
        _native_target(admission["target_loaded"], "trading.entry_admission", "evaluate_entry_admission")
        admission_pair = index.read(admission)
        available = max(available, _ready(admission_pair))
        outcome = admission_pair["completion"]["outcome"]
        if (outcome["status"] != "returned"
                or outcome["response"]["fields"]["allowed"] != {"type": "value", "value": True}):
            raise _Unready("live_admission_not_allowed")
        references.extend((admission["record_id"], admission_pair["completion"]["record_id"]))
        if (not row.get("futures_entry_order_id")
                or not _same_number(row.get("futures_entry_observed_amount"), quantity)):
            raise _Unready("missing_final_live_fill_identity")
    if available > index.cutoff:
        raise _Unready("entry_not_available_at_as_of")
    return dict(row=row, symbol=symbol, generation=generation, features=vector,
        lower=lower, upper=upper, available=available, references=references,
        quantity=quantity, margin=margin, contract=contract)


def _trade_identity(record):
    facts = record["facts"]
    return (record["scope"]["venue"], record["scope"]["account_scope"],
        record["scope"]["mode"], facts["trade_id"])


def _cashflows(records, entry, policy):
    """Read acknowledgements never mint a second trade or subtract costs twice."""
    from trading.funding_evidence import decode_funding_evidence, serialize_funding_evidence
    unique, references = {}, []
    for record in records:
        if record["kind"] not in _ACCOUNTING:
            continue
        trade = record["facts"]["trade"]
        if (trade["entry_id"] != entry["generation"] or trade["symbol"] != entry["symbol"]
                or trade["position_type"] != "LONG" or not _same_number(trade["buy_price"], entry["row"]["buy"])
                or trade["buy_time"] != entry["row"]["buy_time"]
                or not _same_number(trade["leverage"], entry["row"]["leverage"])):
            raise ValueError("native accounting belongs to a different entry basis")
        if (type(trade["is_sim"]) is not int or trade["is_sim"] != int(record["scope"]["mode"] == "SIM")
                or trade["bot_name"] != ("FUTREND (SIM)" if trade["is_sim"] else "FUTREND")):
            raise ValueError("native accounting leaves its declared bot or mode")
        key = _trade_identity(record)
        if key in unique:
            if unique[key] != trade:
                raise ValueError("native trade identity aliases different cashflows")
        else:
            unique[key] = trade
        references.append(record["record_id"])
    result = []
    for trade in unique.values():
        evidence = decode_funding_evidence(trade["funding_evidence_json"])
        if evidence is None or evidence["status"] == "unknown":
            raise _Unready("unknown_fragment_funding")
        if (evidence["status"], evidence["source"], evidence["model_basis"]) != _COSTS[policy]:
            raise _Unready("different_label_cost_policy")
        serialize_funding_evidence(evidence, bot_name=trade["bot_name"], mode_is_sim=bool(trade["is_sim"]),
            symbol=trade["symbol"], entry_id=trade["entry_id"], buy_time=trade["buy_time"],
            sell_time=trade["sell_time"], is_futures=True, is_partial=bool(trade["is_partial"]),
            exchange_order_id=trade["exchange_order_id"], funding_paid=trade["funding_paid"])
        quantity = _number(evidence["allocation"]["fragment_base_quantity"], positive=True) / entry["contract"]
        cash_observed_upper = None
        if policy == "private_position_payments_v2":
            from trading.original_position_identity import normalize_entry_position_identity
            retained_identity = entry["row"].get("entry_position_identity_v1")
            if retained_identity is None:
                raise _Unready("unknown_private_cash_entry_identity")
            identity = normalize_entry_position_identity(retained_identity,
                entry_id=entry["generation"], symbol=entry["symbol"] + "/USDT:USDT",
                contract_size=entry["contract"])
            position = evidence["position"]
            if (identity["identity_sha256"] != position["entry_identity_sha256"]
                    or identity["position_id"] != position["position_id"]
                    or identity["order_id"] != position["entry_order_id"]
                    or identity["submission_lower_ms"] is None
                    or not _same_number(position["original_contracts"], entry["quantity"])
                    or position["contract_size"] != entry["contract"]):
                raise _Unready("private_cash_entry_identity_mismatch")
            cash_observed_upper = position["observation_upper_ms"]
        margin = _number(trade["invested_usdt"], positive=True)
        if not _same_number(margin, quantity * entry["contract"] * entry["row"]["buy"] / max(entry["row"]["leverage"], 1.)):
            raise _Unready("fragment_quantity_margin_mismatch")
        result.append(dict(trade=trade, quantity=quantity, margin=margin,
            closed=_native_time(trade["sell_time"]), net=_number(trade["profit_usdt"]),
            cash_observed_upper_ms=cash_observed_upper))
    if policy == "private_position_payments_v2":
        from hashlib import sha256
        prior = []
        for item in sorted(result, key=lambda item: item["trade"]["id"]):
            trade = item["trade"]
            evidence = decode_funding_evidence(trade["funding_evidence_json"])
            if evidence["position"]["prior_bookings"] != prior:
                raise _Unready("private_cash_prior_sql_chain_mismatch")
            encoded = serialize_funding_evidence(evidence, bot_name=trade["bot_name"],
                mode_is_sim=False, symbol=trade["symbol"], entry_id=trade["entry_id"],
                buy_time=trade["buy_time"], sell_time=trade["sell_time"], is_futures=True,
                is_partial=bool(trade["is_partial"]), exchange_order_id=trade["exchange_order_id"],
                funding_paid=trade["funding_paid"])
            prior.append(dict(trade_id=trade["id"], order_id=trade["exchange_order_id"],
                closed_contracts=item["quantity"], cost_usdt_decimal=evidence["position"]["fragment_cost_decimal"],
                evidence_sha256=sha256(encoded.encode("utf-8")).hexdigest()))
    result.sort(key=lambda item: (item["closed"], item["trade"]["id"]))
    return result, references




@contextmanager
def _finance_sql_budget(index):
    """Charge each actual original-connection SQLite row to the native budget."""
    import sqlite3
    from core import database as finance_db, futrend_cash_publication_sql_v1 as publication
    from trading.native_training_qualification import _origin
    charge,charge_proof=_origin(__name__,'_Index.charge')
    if _Index.charge is not charge or not charge_proof.matches(charge):
        raise ValueError('actual original training byte budget owner required')
    if type(index) is not _Index:
        raise ValueError('actual original training Index required')
    connection=index.finance_connection
    if (type(connection) is not sqlite3.Connection or connection.in_transaction
            or getattr(finance_db._conn_local,'conn',None) is not connection or connection.row_factory is not sqlite3.Row
            or getattr(index, '_finance_row_factory', None) is not None):
        raise ValueError('actual idle original finance row owner required')
    original=connection.row_factory;charge_code=charge.__code__
    def actual_sql_row(cursor, values):
        size=0
        for value in values:
            if value is None:continue
            if type(value) is bytes:size+=len(value)
            elif type(value) is str:size+=len(value.encode('utf-8'))
            elif type(value) is int or type(value) is float:size+=8
            else:raise ValueError('actual finance SQLite value type differs')
        if _Index.charge is not charge or charge.__code__ is not charge_code:
            raise ValueError('actual original training byte budget changed')
        charge(index,size)
        return original(cursor,values)
    primary=None
    index._finance_row_factory=actual_sql_row
    try:
        connection.row_factory=actual_sql_row
        if finance_db.get_connection() is not connection:
            raise ValueError('actual original finance thread handle changed')
        yield
        # A source helper cannot turn a swallowed budget exception into success.
        charge(index,0)
    except BaseException as error:
        primary=error
        raise
    finally:
        try:
            changed=connection.row_factory is not actual_sql_row
            connection.row_factory=original
            if getattr(index, '_finance_row_factory', None) is not actual_sql_row:
                changed=True
            else:
                del index._finance_row_factory
            if changed:raise ValueError('actual finance SQLite row owner changed')
            if not publication._native_source_post_cleanup_clear(connection):
                raise RuntimeError('actual finance cleanup unconfirmed; budget source POST skipped')
            if _Index.charge is not charge or not charge_proof.matches(charge):
                raise ValueError('actual original training byte budget source changed')
        except BaseException as failure:
            if primary is None:raise
            try:BaseException.add_note(primary,'Finance row budget cleanup: '+type(failure).__name__)
            except BaseException:pass
        finally:
            if getattr(index, '_finance_row_factory', None) is actual_sql_row:
                del index._finance_row_factory

def _cashflows_closed_finance_pit(index, records, entry, *, include_collector_readback_v1=False):
    """Bind captured actual trades to an independently witnessed finance PIT."""
    from core import futrend_training_finance_pit_v1 as finance_owner
    from trading.funding_money_bridge_v3 import TRADE_FIELDS
    from trading.futrend_cash_batch_plan import digest
    from trading.funding_allocation_v3_r1 import rational
    from trading.native_training_qualification import _origin
    reader, proof = _origin(finance_owner.__name__, 'read_actual_entry_training_pit_db')
    if reader is not finance_owner.read_actual_entry_training_pit_db or not proof.matches(reader):
        raise ValueError('actual standalone entry finance PIT reader required')
    scope = {key:index.scope[key] for key in ('bot','mode','venue','account_scope')}
    if scope['mode'] != 'LIVE' or scope['account_scope'] is None:
        raise _Unready('actual_live_capture_scope_missing')
    if type(include_collector_readback_v1) is not bool:
        raise ValueError('explicit current physical collector selection required')
    options = dict(include_collector_readback_v1=True) if include_collector_readback_v1 else {}
    with _finance_sql_budget(index):
        finance=reader(index.finance_connection,runtime_scope=scope,entry_id=entry['generation'],
            as_of_ms=index.cutoff,budget_index=index,**options)
    if not proof.matches(reader) or finance_owner.read_actual_entry_training_pit_db is not reader:
        raise ValueError('actual entry finance PIT reader changed')
    if finance is None or finance.get('entry_inventory_complete') is not True:
        raise _Unready('actual_entry_finance_pit_coverage_unavailable')
    if include_collector_readback_v1:
        return _physical_pit_cashflows_v1(index, finance, entry)
    unique, references = {}, []
    for record in records:
        if record['kind'] not in _ACCOUNTING:continue
        trade=record['facts']['trade'];trade_id=record['facts']['trade_id']
        if (type(trade_id) is not int or trade_id<=0 or trade.get('id')!=trade_id
                or trade.get('entry_id')!=entry['generation'] or trade.get('symbol')!=entry['symbol']
                or trade.get('position_type')!='LONG' or trade.get('bot_name')!='FUTREND'
                or trade.get('is_sim')!=0 or type(trade.get('is_sim')) is not int
                or not _same_number(trade.get('buy_price'),entry['row']['buy'])
                or trade.get('buy_time')!=entry['row']['buy_time']
                or not _same_number(trade.get('leverage'),entry['row']['leverage'])):
            raise ValueError('actual captured LIVE accounting subject differs')
        if trade_id in unique and unique[trade_id]!=trade:
            raise ValueError('actual captured trade identity aliases different cashflows')
        unique[trade_id]=trade;references.append(record['record_id'])
    members=finance['members']
    if len(members)!=len(unique):raise _Unready('actual_sealed_trade_inventory_differs')
    result=[];seen=set()
    for member in members:
        trade_id=member['trade_id'];trade=unique.get(trade_id)
        if trade is None or trade_id in seen:raise _Unready('actual_sealed_trade_inventory_differs')
        seen.add(trade_id)
        if any(key not in trade for key in TRADE_FIELDS):raise _Unready('actual_captured_trade_payload_incomplete')
        if digest({key:trade[key] for key in TRADE_FIELDS})!=member['original_payload_sha256']:
            raise ValueError('actual captured trade and native receipt payload differ')
        if (trade['is_partial']!=int(member['kind']=='partial')
                or float(trade['invested_usdt']).hex()!=member['invested_usdt_hex']
                or trade['leverage']!=member['leverage']):
            raise ValueError('actual captured trade and sealed fragment differ')
        quantity=float(rational(member['quantity_exact']))
        margin=_number(trade['invested_usdt'],positive=True)
        if (not math.isfinite(quantity) or quantity<=0
                or not _same_number(margin,quantity*entry['contract']*entry['row']['buy']/max(entry['row']['leverage'],1.))):
            raise _Unready('actual_sealed_fragment_quantity_margin_mismatch')
        net=float(rational(finance['trade_net_exact'][str(trade_id)]))
        if not math.isfinite(net):raise ValueError('actual finite PIT trade amount required')
        result.append(dict(trade=trade,quantity=quantity,margin=margin,
            closed=_native_time(trade['sell_time']),net=net,cash_observed_upper_ms=finance['available_by_ms']))
    result.sort(key=lambda item:(item['closed'],item['trade']['id']))
    return result,references,dict(kind='actual_entry_finance_pit_source_v1',
        seal_sha256=finance['seal_sha256'],run_sha256=finance['run_sha256'],
        available_by_ms=finance['available_by_ms'])

def _graph_records(index, graph):
    records = []
    for pair in graph["pairs"]:
        for leaf in pair["leaf_records"]:
            row = index.rows.get(leaf["record_id"])
            if row is None or row["record_sha256"] != leaf["record_sha256"]:
                raise _Unready("missing_graph_native_ack")
            records.append(row["record"])
    return records


def _physical_row_v1(row, entry, scope):
    """Original finite carrier and entry identity validation, with source PRE/POST."""
    from trading import futures_physical_close_pending as owner
    from trading import original_position_identity as identity_owner
    from trading.native_training_qualification import _origin
    validator, proof = _origin(owner.__name__, 'validate_physical_pending')
    identity_validator, identity_proof = _origin(identity_owner.__name__, 'normalize_entry_position_identity')
    if (owner.validate_physical_pending is not validator or not proof.matches(validator)
            or identity_owner.normalize_entry_position_identity is not identity_validator
            or not identity_proof.matches(identity_validator)):
        raise ValueError('actual physical carrier/entry identity owner differs')
    if type(row) is not dict or row.get('entry_id') != entry['generation']:
        raise ValueError('actual physical row belongs to another entry')
    identity = identity_validator(row.get('entry_position_identity_v1'),
        entry_id=entry['generation'], symbol=entry['symbol']+'/USDT:USDT')
    initial_identity = identity_validator(entry['row'].get('entry_position_identity_v1'),
        entry_id=entry['generation'], symbol=entry['symbol']+'/USDT:USDT')
    if identity != initial_identity:
        raise ValueError('actual physical position identity differs from original filled entry')
    carrier = validator(row.get(owner.FIELD), row=row, bot_name='FUTREND', mode_is_sim=False,
        symbol=entry['symbol'], runtime_scope=scope)
    if (carrier is None or carrier['entry_id'] != entry['generation']
            or not _same_number(carrier['original_contracts'],entry['quantity'])
            or not _same_number(carrier['contract_size'],entry['contract'])):
        raise ValueError('actual physical original filled quantity/contract differs')
    if (owner.validate_physical_pending is not validator or not proof.matches(validator)
            or identity_owner.normalize_entry_position_identity is not identity_validator
            or not identity_proof.matches(identity_validator)):
        raise ValueError('actual physical carrier/entry identity owner changed')
    return carrier, identity


def _physical_pit_cashflows_v1(index, finance, entry):
    """Consume original PIT/V4 readback DATA; never mint legacy accounting ACKs."""
    from trading.futrend_cash_batch_plan import TRADE_FIELDS, digest, physical_set_sha256
    from trading.funding_allocation_v3_r1 import rational
    data = finance.get('collector_readback_v1')
    fields = {'schema_version','kind','scope','entry_id','position_id','trade_receipts',
        'native_terminal_anchor','producer_row','physical_trade_keys','publication_sha256','cash_event_receipts',
        'physical_set_sha256','completion_root','checkpoint_sha256','totals_root',
        'account_truth_verified','financial_authority'}
    scope = {key:index.scope[key] for key in ('bot','mode','venue','account_scope')}
    if (type(data) is not dict or set(data) != fields or type(data['schema_version']) is not int
            or data['schema_version'] != 1 or data['kind'] != 'actual_entry_training_collector_readback_v1'
            or data['scope'] != scope or data['entry_id'] != entry['generation']
            or data['account_truth_verified'] is not False or data['financial_authority'] is not False):
        raise _Unready('actual_physical_collector_readback_unavailable')
    event_receipts = data['cash_event_receipts']
    if type(event_receipts) is not list:
        raise ValueError('actual original cash event receipt inventory required')
    for event in event_receipts:
        index.check()
        if type(event) is not dict or event.get('evidence_kind') not in (
                'original_claim_r1_v4','native_closed_applied_v1'):
            raise ValueError('actual original cash event receipt family differs')
        # NativeClosed receipt DATA alone is not a captured caller chain.
        # _campaign_physical_v1 must additionally join its separate original
        # NativeLate root before constructing any campaign/label.
    carrier, identity = _physical_row_v1(data['producer_row'], entry, scope)
    anchor = data['native_terminal_anchor']
    if (type(anchor) is not dict or anchor.get('kind') != 'actual_native_terminal_anchor_v1'
            or anchor.get('entry_id') != entry['generation'] or anchor.get('entry_identity') != identity
            or anchor.get('position_id') != data['position_id'] or data['position_id'] != identity['position_id']
            or anchor.get('scope_sha256') != digest(scope) or anchor.get('symbol') != entry['symbol']
            or carrier['remaining_contracts'] != 0 or not carrier['fragments']
            or physical_set_sha256(carrier) != data['physical_set_sha256']
            or any(anchor.get(key) != data[key] for key in ('physical_set_sha256','publication_sha256',
                'completion_root','checkpoint_sha256','totals_root'))):
        raise ValueError('actual physical collector terminal anchor/producer differs')
    members, receipts, keys = finance['members'], data['trade_receipts'], data['physical_trade_keys']
    if (type(members) is not list or type(receipts) is not list or type(keys) is not list
            or not 1 <= len(members) <= 128 or len(members) != len(receipts)
            or len(members) != len(keys) or len(members) != len(carrier['fragments'])):
        raise _Unready('actual_physical_accounting_inventory_incomplete')
    cashflows, receipt_refs, seen, consumers = [], [], set(), set()
    for member, receipt, key, fragment in zip(members, receipts, keys, carrier['fragments']):
        index.check()
        if type(receipt) is not dict:
            raise ValueError('actual original V4 receipt result required')
        readback = receipt.get('trade37_readback_v1')
        readback_fields = {'schema_version','kind','trade_id','payload','binding','receipt_sha256',
            'account_truth_verified','financial_authority'}
        if (type(readback) is not dict or set(readback) != readback_fields
                or type(readback['schema_version']) is not int or readback['schema_version'] != 1
                or readback['kind'] != 'actual_native_v4_trade37_readback_v1'
                or readback['account_truth_verified'] is not False or readback['financial_authority'] is not False):
            raise _Unready('actual_original_trade37_readback_unavailable')
        trade_id, payload, binding = readback['trade_id'], readback['payload'], readback['binding']
        if (type(trade_id) is not int or trade_id <= 0 or trade_id in seen
                or type(payload) is not dict or set(payload) != set(TRADE_FIELDS)
                or type(binding) is not dict):
            raise ValueError('actual physical accounting identity/payload differs')
        consumer = fragment['consumer_id']; payload_sha = digest(payload)
        if consumer in consumers:
            raise ValueError('actual physical accounting consumer repeats')
        if (key != dict(consumer_id=consumer,trade_key=dict(trade_id=trade_id,payload_sha256=payload_sha))
                or member['trade_id'] != trade_id or member['consumer_id'] != consumer
                or member['kind'] != fragment['kind'] or member['original_payload_sha256'] != payload_sha
                or member['native_close_order_id'] != fragment['order_id']
                or receipt['entry_id'] != entry['generation'] or receipt['consumer_id'] != consumer
                or receipt['scope_sha256'] != digest(scope)
                or readback['receipt_sha256'] != receipt['source_refs']['receipt_sha256']
                or receipt['source_refs']['payload_sha256'] != payload_sha
                or binding.get('payload_sha256') != payload_sha or binding.get('entry_id') != entry['generation']
                or binding.get('consumer_id') != consumer or binding.get('position_id') != identity['position_id']
                or binding.get('scope_sha256') != digest(scope)
                or binding.get('publication_sha256') != receipt['source_refs']['publication_sha256']):
            raise ValueError('actual physical completion/receipt/accounting binding differs')
        if (payload['entry_id'] != entry['generation'] or payload['symbol'] != entry['symbol']
                or payload['position_type'] != 'LONG' or payload['bot_name'] != 'FUTREND'
                or type(payload['is_sim']) is not int or payload['is_sim'] != 0
                or type(payload['is_futures']) is not int or payload['is_futures'] != 1
                or type(payload['is_partial']) is not int or payload['is_partial'] != int(fragment['kind']=='partial')
                or payload['exchange_order_id'] != fragment['order_id']
                or payload['buy_time'] != entry['row']['buy_time']
                or not _same_number(payload['buy_price'],entry['row']['buy'])
                or not _same_number(payload['leverage'],entry['row']['leverage'])):
            raise ValueError('actual physical accounting original entry subject differs')
        quantity = float(rational(member['quantity_exact'])); margin = _number(payload['invested_usdt'],positive=True)
        if (not _same_number(quantity,fragment['closed_contracts'])
                or not _same_number(quantity*entry['contract'],float(rational(member['base_quantity_exact'])))
                or not _same_number(entry['contract'],float(rational(member['contract_size_exact'])))
                or float(payload['invested_usdt']).hex() != member['invested_usdt_hex']
                or payload['leverage'] != member['leverage']
                or not _same_number(margin,quantity*entry['contract']*entry['row']['buy']/max(entry['row']['leverage'],1.))):
            raise _Unready('actual_physical_quantity_margin_mismatch')
        observed = receipt.get('available_by_ms')
        if (type(observed) is not int or observed <= 0 or observed > index.cutoff
                or type(finance['available_by_ms']) is not int or finance['available_by_ms'] < observed):
            raise _Unready('actual_physical_trade_receipt_not_available')
        net = float(rational(finance['trade_net_exact'][str(trade_id)]))
        if not math.isfinite(net):
            raise ValueError('actual finite physical PIT net amount required')
        closed = _native_time(payload['sell_time'])
        if payload['sell_time'] != fragment['observed_close_time']:
            raise ValueError('actual physical cashflow time differs from execution')
        cashflows.append(dict(trade=dict(id=trade_id,**payload),quantity=quantity,margin=margin,
            closed=closed,net=net,cash_observed_upper_ms=finance['available_by_ms']))
        receipt_refs.append(dict(trade_id=trade_id,consumer_id=consumer,**receipt['source_refs'],
            available_by_ms=observed))
        seen.add(trade_id);consumers.add(consumer)
    if (set(finance['trade_net_exact']) != {str(value) for value in seen}
            or not _same_number(math.fsum(item['quantity'] for item in cashflows),entry['quantity'])
            or not _same_number(math.fsum(item['margin'] for item in cashflows),entry['margin'])
            or anchor['final_native_fill_ms'] != carrier['fragments'][-1]['native_fill_ms']
            or anchor['final_close_time'] != carrier['fragments'][-1]['observed_close_time']):
        raise _Unready('actual_physical_terminal_quantity_margin_incomplete')
    evidence = dict(kind='actual_entry_finance_pit_source_v1',seal_sha256=finance['seal_sha256'],
        run_sha256=finance['run_sha256'],available_by_ms=finance['available_by_ms'],
        collector_version=1,trade_receipts=receipt_refs,physical_readback=data)
    return cashflows, [], evidence


def _physical_cash_identities(campaign, scope, cutoff):
    """Index the already joined original V4 readbacks, without a legacy ACK."""
    evidence = campaign.get('finance_evidence')
    if (scope.get('scope_version') != 2 or scope['mode'] != 'LIVE'
            or type(campaign.get('physical_collector_version')) is not int
            or campaign['physical_collector_version'] != 1
            or type(evidence) is not dict or evidence.get('kind') != 'actual_entry_finance_pit_source_v1'
            or type(evidence.get('collector_version')) is not int or evidence['collector_version'] != 1):
        raise ValueError('native physical cash requires the original V4 collector')
    upper = evidence.get('available_by_ms')
    refs = evidence.get('trade_receipts')
    if (type(upper) is not int or not 0 < upper <= cutoff
            or _ms(upper) > campaign['label_available_time']
            or type(refs) is not list or type(campaign['cashflow_count']) is not int
            or not 1 <= len(refs) == campaign['cashflow_count'] <= 128):
        raise ValueError('native physical trade receipt inventory or cutoff differs')
    hashes = ('publication_sha256', 'batch_sha256', 'payload_sha256', 'receipt_sha256')
    fields = {'trade_id', 'consumer_id', 'available_by_ms', *hashes}
    identities, consumers = {}, set()
    for receipt in refs:
        if type(receipt) is not dict or set(receipt) != fields:
            raise ValueError('native physical trade receipt reference shape differs')
        trade_id, consumer, observed = receipt['trade_id'], receipt['consumer_id'], receipt['available_by_ms']
        if (type(trade_id) is not int or trade_id <= 0
                or type(consumer) is not str or not 1 <= len(consumer) <= 512
                or type(observed) is not int or not 0 < observed <= upper
                or any(type(receipt[key]) is not str or len(receipt[key]) != 64
                       or receipt[key].strip('0123456789abcdef') for key in hashes)):
            raise ValueError('native physical trade receipt reference differs')
        identity = (scope['venue'], scope['account_scope'], scope['mode'], trade_id)
        if identity in identities or consumer in consumers:
            raise ValueError('native physical trade or consumer identity repeats')
        identities[identity] = receipt['payload_sha256']
        consumers.add(consumer)
    return identities


def _native_closed_capture_join_v1(index, data, entry, native_calls):
    """Join original NativeLate calls to actual witnessed Applied generations.

    Root status is caller evidence, never a minted SQL/Witness ACK or source
    grant. Original PIT still owns every generation/result/receipt validation.
    """
    from trading.futrend_cash_batch_plan import digest
    from trading.native_training_qualification import _origin
    events = [value for value in data['cash_event_receipts']
        if value['evidence_kind']=='native_closed_applied_v1']
    if not events:
        return 0, []
    held = []
    for module_name, name in (
            ('trading.futrend_native_terminal_late_maintenance','_advance_futrend_native_closed_cash_anchor'),
            ('core.futrend_native_closed_allocation_v1','advance_actual_native_closed_allocation_db'),
            ('core.futrend_native_closed_baseline_v1','apply_actual_native_closed_result')):
        owner = importlib.import_module(module_name)
        function, proof = _origin(module_name,name)
        if getattr(owner,name) is not function or not proof.matches(function):
            raise ValueError('actual original NativeLate/Applied owner differs')
        held.append((owner,name,function,proof))
    scope = {key:index.scope[key] for key in ('bot','mode','venue','account_scope')}
    anchor = data['native_terminal_anchor'];available = 0;references = []
    for event in events:
        index.check()
        saved, receipt = event['witnessed_event'], event['receipt']
        reference = saved['event']
        if (type(reference) is not dict or type(receipt) is not dict
                or receipt.get('kind')!='actual_futrend_trade_closed_pit_v1'
                or receipt.get('status')!='observed_component'
                or type(reference.get('closed_result_id')) is not int or reference['closed_result_id']<=0
                or type(reference.get('closed_generation')) is not int or reference['closed_generation']<=0
                or type(receipt.get('closed_generation')) is not int
                or type(reference.get('closed_anchor_id')) is not int
                or type(receipt.get('anchor_id')) is not int
                or type(reference.get('applied_projection_sha256')) is not str
                or len(reference['applied_projection_sha256'])!=64
                or type(event['event_id']) is not str
                or reference.get('entry_id')!=entry['generation'] or receipt.get('entry_id')!=entry['generation']
                or reference.get('scope')!=scope or receipt.get('scope_sha256')!=digest(scope)
                or reference.get('position_id')!=data['position_id']
                or reference.get('closed_anchor_id')!=anchor['anchor_id']
                or receipt.get('anchor_id')!=anchor['anchor_id']
                or saved.get('event_id')!=event['event_id'] or receipt.get('event_id')!=event['event_id']
                or receipt.get('closed_generation')!=reference['closed_generation']
                or receipt.get('closed_projection_sha256')!=reference.get('applied_projection_sha256')
                or receipt.get('terminal_completion_root')!=data['completion_root']
                or receipt.get('as_of_ms')!=index.cutoff or receipt.get('financial_authority') is not False
                or receipt.get('training_label_eligible') is not False):
            raise ValueError('actual NativeLate capture/PIT generation subject differs')
        bounds = (saved['available_by_ms'],receipt['available_by_ms'])
        if any(type(value) is not int or value<=0 or value>index.cutoff for value in bounds):
            raise _Unready('actual_native_closed_generation_capture_not_available')
        matches = [(bound,refs) for observed_anchor,result_id,bound,refs in native_calls
            if observed_anchor==anchor and result_id==reference['closed_result_id']]
        if not matches:
            # In particular coverage-complete/resume without an actually
            # captured result_id may not borrow a legacy family11 status.
            raise _Unready('actual_native_closed_generation_capture_unavailable')
        bound, refs = min(matches,key=lambda value:(value[0],tuple(value[1])))
        if type(bound) is not int or bound<=0 or bound>index.cutoff:
            raise _Unready('actual_native_closed_generation_capture_not_available')
        available=max(available,bound,*bounds);references.extend(refs)
    if any(getattr(owner,name) is not function or not proof.matches(function)
            for owner,name,function,proof in held):
        raise ValueError('actual original NativeLate/Applied owner changed')
    return available, references


def _campaign_physical_v1(index, entry):
    """Join actual current physical, worker, native accounting and cleanup evidence."""
    from core.original_close_graph_reader import read_original_close_graph
    from core.original_recovery_graph_reader import read_original_current_futrend_graph
    from trading.original_close_graph_contract import document_parts, document_plain_value
    from trading.futrend_cash_batch_plan import PHYSICAL_FRAGMENT_FIELDS, physical_set_sha256, digest
    from trading.native_training_qualification import _origin
    held_cash_sources = []
    for module_name, function_name in (
            ('trading.futrend_cash_maintenance','_advance_futrend_cash_entry'),
            ('trading.futrend_cash_commit_recovery','resolve_futrend_held_cash_commit'),
            ('trading.futures_physical_close_pending','mark_booked')):
        owner = importlib.import_module(module_name)
        function, proof = _origin(module_name,function_name)
        if getattr(owner,function_name) is not function or not proof.matches(function):
            raise ValueError('actual original held-WAL/BOOKED source differs')
        held_cash_sources.append((owner,function_name,function,proof))
    original_mark_booked = held_cash_sources[2][2]
    families = {
        'original_close_graph_event_v1': (None,'trading.futrend_close_policy','run_futrend_close_position'),
        'original_futrend_physical_partial_graph_event_v1': ('physical_partial','trading.futures_partial_exit_policy','execute_futures_partial_tp'),
        'original_futrend_physical_partial_recovery_graph_event_v1': ('physical_partial_recovery','trading.futrend_close_policy','recover_futrend_pending_partial_exit'),
        'original_futrend_physical_offline_graph_event_v1': ('physical_offline','trading.futrend_close_policy','reconcile_futrend_physical_offline'),
        'original_futrend_cash_maintenance_graph_event_v1': ('cash_worker','trading.futrend_cash_maintenance','_advance_futrend_cash_entry'),
        'original_futrend_current_cash_stream_graph_event_v1': ('current_cash_stream_worker',
            'trading.futrend_cash_maintenance','_advance_futrend_cash_entry'),
        'original_futrend_closed_cash_maintenance_graph_event_v1': ('closed_cash_worker','trading.futrend_closed_cash_maintenance','_advance_futrend_closed_cash_anchor'),
        'original_futrend_native_closed_cash_maintenance_graph_event_v1': ('native_closed_cash_worker',
            'trading.futrend_native_terminal_late_maintenance','_advance_futrend_native_closed_cash_anchor'),
    }
    scope = {key:index.scope[key] for key in ('bot','mode','venue','account_scope')}
    checkpoints, cleanups, booked_calls, native_closed_calls = {}, [], [], []
    for start in index.by_generation[entry['generation']]:
        index.check()
        if (start.get('phase') != 'request' or start.get('graph_role') != 'root'
                or start.get('kind') not in families or not index.at_cutoff(start)):
            continue
        family, module, name = families[start['kind']]
        graph = (index.read(start,read_original_close_graph) if family is None else
            index.read(start,read_original_current_futrend_graph,graph_family=family))
        if graph is None or graph['state'] != 'RECORDED':
            continue
        bound = _ready(graph)
        if bound > index.cutoff:
            continue
        if family in (None, 'physical_partial'):
            _native_target(start['target_loaded'], module, name)
        else:
            # These current graph roles have no historical compatibility entry.
            from trading.original_native_profiles import _manifest_bytes
            try:
                owner = importlib.import_module(module)
                target, binding = _origin(module, name)
                retained = _manifest_bytes(start['target_loaded'], module, name)
                current = _manifest_bytes(binding.manifest, module, name)
                if retained != current or not binding.matches(target) or getattr(owner, name) is not target:
                    raise ValueError('current physical graph source differs')
            except (ValueError, ImportError, AttributeError, OSError, TypeError) as error:
                raise _Unready('native_source_version_mismatch') from error
        graph_refs = [start['record_id'],graph['root']['completion']['record_id']]
        graph_refs.extend(item['record_id'] for item in graph['records'])
        leaves = _graph_records(index,graph)
        graph_refs.extend(item['record_id'] for item in leaves)
        if family in ('cash_worker','current_cash_stream_worker'):
            row = start['close_invocation']['caller_facts']['row']
            if row.get('entry_id') != entry['generation']:
                raise ValueError('actual cash worker generation differs')
            carrier, identity = _physical_row_v1(row,entry,scope)
            root_end = graph['root']['completion']
            if root_end['outcome']['status'] == 'returned':
                _, _, _, returned = document_parts(root_end['document_after'],after=True)
                returned = document_plain_value(root_end['document_after'],returned)
                if type(returned) is dict and returned.get('status') == 'economic_record_booked':
                    direct_states = [item['record'] for item in graph['root']['leaf_records']
                        if item['record'] is not None and item['record']['kind']=='state_file_write_ack'
                        and item['record']['generation']==entry['generation']]
                    booked_calls.append((row,direct_states,bound,graph_refs))
            removed = [item for item in leaves if item['kind']=='state_file_write_ack'
                and item['generation']==entry['generation'] and entry['symbol'] not in item['facts']['snapshot']]
            if (removed and carrier['remaining_contracts']==0 and carrier['batch'] is None
                    and row.get('verified_flat_pending_accounting') is True
                    and carrier['fragments'] and all(f['cash_state']=='BOOKED' for f in carrier['fragments'])):
                cleanups.append((bound,start['record_id'],carrier,identity,graph_refs))
        if family == 'native_closed_cash_worker':
            end = graph['root']['completion']
            if end['outcome']['status'] == 'returned':
                _, _, _, returned = document_parts(end['document_after'],after=True)
                returned = document_plain_value(end['document_after'],returned)
                if (type(returned) is dict and returned.get('status')=='closed_native_event_advanced'
                        and type(returned.get('result_id')) is int and returned['result_id']>0
                        and returned.get('retained_legacy') is False):
                    native_closed_calls.append((start['close_invocation']['caller_facts']['anchor'],
                        returned['result_id'],bound,graph_refs))
        for pair in graph['pairs']:
            index.check()
            event, end = pair['request'],pair['completion']
            if (event['request']['service'] != 'state.physical_checkpoint' or end is None
                    or end['outcome']['status'] != 'returned'):
                continue
            if document_parts(end['document_after'],after=True)[3] is not True:
                continue
            _, args, kwargs, _ = document_parts(event['document_before'])
            values = document_plain_value(event['document_before'],args)
            options = document_plain_value(event['document_before'],kwargs)
            before, patch = options['expected_row'],values[1]
            after = dict(before,**patch)
            carrier, identity = _physical_row_v1(after,entry,scope)
            state_acks = [item['record'] for item in pair['leaf_records']
                if item['record'] is not None and item['record']['kind']=='state_file_write_ack'
                and item['record']['generation']==entry['generation']
                and item['record']['facts']['snapshot'].get(entry['symbol'])==after]
            if not state_acks:
                continue
            fragment = carrier['fragments'][-1]
            immutable = {key:fragment[key] for key in PHYSICAL_FRAGMENT_FIELDS}
            prior = checkpoints.get(fragment['consumer_id'])
            if prior is not None and prior[0] != immutable:
                raise ValueError('actual physical consumer aliases changed execution facts')
            if prior is None or bound < prior[1]:
                checkpoints[fragment['consumer_id']] = (immutable,bound,graph_refs,identity)
    complete = []
    for bound, root_id, carrier, identity, references in cleanups:
        index.check()
        refs = list(references); available = max(entry['available'],bound)
        for fragment in carrier['fragments']:
            saved = checkpoints.get(fragment['consumer_id'])
            if saved is None:
                break
            if (saved[0] != {key:fragment[key] for key in PHYSICAL_FRAGMENT_FIELDS} or saved[3] != identity):
                raise ValueError('actual terminal cleanup differs from durable physical checkpoint')
            available=max(available,saved[1]);refs.extend(saved[2])
        else:
            complete.append((available,root_id,carrier,identity,refs))
    if not complete:
        raise _Unready('actual_physical_accounting_or_cleanup_chain_incomplete')
    available, _, carrier, identity, references = min(complete,key=lambda row:row[:2])
    cashflows, _, finance_evidence = _cashflows_closed_finance_pit(index,[],entry,
        include_collector_readback_v1=True)
    data = finance_evidence.pop('physical_readback')
    if (physical_set_sha256(carrier) != data['physical_set_sha256']
            or data['native_terminal_anchor']['entry_identity'] != identity
            or [f['trade_key'] for f in carrier['fragments']] != [row['trade_key'] for row in data['physical_trade_keys']]):
        raise ValueError('actual BOOKED cleanup and native terminal accounting differ')
    # A BOOKED root input alone is insufficient. Join each V4/WAL binding to
    # the original worker's actual successful return and direct durable State
    # postimage. The original resolve body returns this status only after a
    # fresh retained financial read AND the independent SQL claim mirror check.
    # There are no separate captured Absence/Write ACKs on Publication23.
    for receipt, fragment in zip(data['trade_receipts'],carrier['fragments']):
        index.check()
        binding = receipt['trade37_readback_v1']['binding']
        matches = []
        for initial, state_acks, booked_bound, booked_refs in booked_calls:
            index.check()
            # An already-held WAL may enter this invocation, or the same
            # original invocation may first durably prepare it and then book.
            before_rows = [(initial,None)] + [(ack['facts']['snapshot'].get(entry['symbol']),ack)
                for ack in state_acks]
            for before, preparation_ack in before_rows:
                if type(before) is not dict:
                    continue
                held = before.get('futures_physical_close_pending_v1')
                batch = None if type(held) is not dict else held.get('batch')
                ready = None if type(batch) is not dict else batch.get('commit_ready')
                if (type(ready) is not dict or ready.get('kind')!='trade'
                        or ready.get('consumer_id')!=fragment['consumer_id']
                        or digest(ready)!=binding.get('wal_sha256')
                        or ready.get('payload_sha256')!=binding.get('payload_sha256')
                        or batch.get('batch_sha256')!=binding.get('batch_sha256')):
                    continue
                _physical_row_v1(before,entry,scope)
                prepared_fragments = [item for item in held['fragments']
                    if item['consumer_id']==fragment['consumer_id'] and item['cash_state']=='PREPARED'
                    and item['trade_key'] is None]
                if len(prepared_fragments) != 1:
                    continue
                if any(getattr(owner,name) is not function or not proof.matches(function)
                        for owner,name,function,proof in held_cash_sources):
                    raise ValueError('actual original held-WAL/BOOKED source changed before transition')
                patch = original_mark_booked(before,expected_revision=held['revision'],
                    consumer_id=fragment['consumer_id'],trade_key=fragment['trade_key'],
                    batch_sha256=batch['batch_sha256'],bot_name='FUTREND',mode_is_sim=False,
                    symbol=entry['symbol'],runtime_scope=scope)
                if not held_cash_sources[2][3].matches(original_mark_booked):
                    raise ValueError('actual original BOOKED transition changed')
                after = dict(before,**patch)
                for ack in state_acks:
                    if (ack['facts']['snapshot'].get(entry['symbol'])==after
                            and (preparation_ack is None or (
                                ack['producer_id']==preparation_ack['producer_id']
                                and ack['facts']['revision']>preparation_ack['facts']['revision']))):
                        matches.append((booked_bound,booked_refs))
        if not matches:
            raise _Unready('actual_original_wal_booked_transition_unavailable')
        booked_bound, booked_refs = min(matches,key=lambda value:(value[0],tuple(value[1])))
        available=max(available,booked_bound);references.extend(booked_refs)
    if any(getattr(owner,name) is not function or not proof.matches(function)
            for owner,name,function,proof in held_cash_sources):
        raise ValueError('actual original held-WAL/BOOKED source changed after collector join')
    native_available, native_references = _native_closed_capture_join_v1(index,data,entry,native_closed_calls)
    available=max(available,finance_evidence['available_by_ms'],native_available)
    references.extend(native_references)
    if available > index.cutoff:
        raise _Unready('campaign_not_available_at_as_of')
    if any(item['closed'] > _native_time(data['native_terminal_anchor']['final_close_time'])
            for item in cashflows):
        raise ValueError('native physical cashflow follows terminal flatness')
    if any(item['closed'] < _native_time(entry['row']['buy_time']) for item in cashflows):
        raise ValueError('native physical cashflow precedes its filled entry')
    references=sorted(set(entry['references']+references))
    evidence=[dict(record_id=value,sha256=index.rows[value]['record_sha256'],
        witness_sha256=_hash(index.rows[value]['witness'])) for value in references]
    net=math.fsum(item['net'] for item in cashflows)
    result=dict(entry_id=entry['generation'],symbol=entry['symbol'],features=entry['features'],
        candidate_time=_ms(entry['upper']),decision_lower_time=_ms(entry['lower']),
        label_closed_time=_native_time(data['native_terminal_anchor']['final_close_time']),
        label_available_time=_ms(available),net_return_bps=10000.*net/entry['margin'],net_cashflows_usdt=net,
        final_filled_entry_margin=entry['margin'],final_filled_entry_quantity=entry['quantity'],
        cashflow_count=len(cashflows),partial_cashflow_count=sum(item['trade']['is_partial'] for item in cashflows),
        physical_collector_version=1,nonterminal_cashflow_count=len(cashflows)-1,evidence=evidence,
        finance_evidence=finance_evidence)
    return dict(result,campaign_sha256=_hash(result))


def _campaign(index, entry, policy):
    """Close the real filled quantity and margin; a terminal return is insufficient."""
    from core.original_close_graph_reader import read_original_close_graph
    from core.original_recovery_graph_reader import read_original_recovery_graph
    from core.original_partial_effect_reader import read_original_partial_effect, read_original_recovered_partial_effect

    if index.scope.get('scope_version') == 2 and policy == 'native_closed_receipt_pit_v1':
        return _campaign_physical_v1(index, entry)
    generation = entry["generation"]
    records, references = [], list(entry["references"])
    available = entry["available"]
    partials, terminal_rows, removals, terminal_graphs = [], [], [], []
    terminal_identities = {}
    requests = index.by_generation[generation]
    for start in requests:
        if start.get("phase") != "request":
            continue
        if not index.at_cutoff(start):
            continue
        service = start["request"]["service"]
        if start["kind"] in _GRAPHS and start["graph_role"] == "root":
            reader = (read_original_close_graph if start["kind"] == "original_close_graph_event_v1"
                      else read_original_recovery_graph)
            graph = index.read(start, reader)
            if graph is None or graph["state"] != "RECORDED":
                continue
            bound = graph["linked_evidence_available_by_ms"]
            if bound is None or bound > index.cutoff:
                continue
            target = (("trading.futrend_close_policy", "run_futrend_close_position")
                      if start["kind"] == "original_close_graph_event_v1" else
                      ("trading.futrend_flow_helpers", "handle_futrend_exit_recovery_gate"))
            _native_target(start["target_loaded"], *target)
            leaves = _graph_records(index, graph)
            terminal = [item for item in leaves if item["kind"] in _ACCOUNTING
                        and item["facts"]["trade"]["is_partial"] == 0]
            if terminal:
                row = start["close_invocation"]["caller_facts"]["row"]
                if row.get("entry_id") != generation:
                    raise ValueError("terminal graph leaves its original campaign")
                for leaf in terminal:
                    identity, trade = _trade_identity(leaf), leaf["facts"]["trade"]
                    if identity in terminal_identities and terminal_identities[identity] != trade:
                        raise ValueError("terminal identity aliases a changed native cashflow")
                    terminal_identities[identity] = trade
                removed = [item for item in leaves if item["kind"] == "state_file_write_ack"
                           and entry["symbol"] not in item["facts"]["snapshot"]]
                if removed:
                    terminal_graphs.append((bound, start["record_id"], start, graph, leaves, row, removed))
        elif service == "service.persist_partial_accounting_wal":
            siblings = sorted((item for item in requests if item.get("phase") == "request"
                and item["invocation_id"] == start["invocation_id"]
                and index.at_cutoff(item)
                and item["request"]["ordinal"] > start["request"]["ordinal"]),
                key=lambda item: item["request"]["ordinal"])
            accounting = [item for item in siblings if item["request"]["service"] == "service.save_partial_trade"]
            clear = [item for item in siblings if item["request"]["service"] == "state.clear_partial_accounting"]
            if len(accounting) > 1 or len(clear) > 1:
                raise _Unready('ambiguous_partial_effect_chain')
            chain = None
            if len(accounting) == len(clear) == 1:
                ends = [index.completions.get(item["record_id"]) for item in (start, accounting[0], clear[0])]
                chain = read_original_partial_effect(index.connections, start["record_id"],
                    None if ends[0] is None else ends[0]["record_id"],
                    accounting_request_event_id=accounting[0]["record_id"],
                    accounting_completion_event_id=None if ends[1] is None else ends[1]["record_id"],
                    clear_request_event_id=clear[0]["record_id"],
                    clear_completion_event_id=None if ends[2] is None else ends[2]["record_id"],
                    expected_scope=index.scope, expected_invocation_id=start["invocation_id"],
                    cutoff_ms=index.cutoff, _budget=index)
            recovered = chain is None or chain['state'] != 'RECORDED'
            if recovered:
                choices = []
                wal_end = index.completions.get(start['record_id'])
                for candidate in requests:
                    if (candidate.get('phase') != 'request' or candidate['kind'] != 'original_recovery_graph_event_v1'
                            or candidate['graph_role'] != 'root' or not index.at_cutoff(candidate)):
                        continue
                    end = index.completions.get(candidate['record_id'])
                    found = read_original_recovered_partial_effect(index.connections, start['record_id'],
                        None if wal_end is None else wal_end['record_id'],
                        recovery_request_event_id=candidate['record_id'],
                        recovery_completion_event_id=None if end is None else end['record_id'],
                        expected_scope=index.scope, expected_invocation_id=start['invocation_id'],
                        expected_recovery_invocation_id=candidate['invocation_id'], cutoff_ms=index.cutoff, _budget=index)
                    if found['state'] == 'RECORDED' and found['available_at_cutoff']:
                        choices.append((found['available_by_ms'], candidate['record_id'], found))
                if not choices:
                    raise _Unready('incomplete_partial_effect_chain')
                chain = min(choices, key=lambda item: item[:2])[2]
                accounting = [chain['pairs'][1]['request']]
                clear = [chain['pairs'][2]['request']]
            bound = _ready(chain, availability="available_by_ms")
            if bound > index.cutoff:
                raise _Unready("partial_not_available_at_as_of")
            available = max(available, bound)
            partials.append((start, accounting[0], clear[0], chain))
            _native_target(start["target_loaded"],
                "core.futures_bot_exits", "_persist_futures_partial_accounting_wal")
            writer = ("core.database", "save_trade_db")
            if recovered:
                _native_target(accounting[0]["target_loaded"], *writer)
            else:
                _validate_direct_partial_target(accounting[0]["target_loaded"], writer, index.scope, policy)
            _native_target(clear[0]["target_loaded"], "bot_utils.trade_state", "update_many_if_current")
            for i, state_record in enumerate(chain["state_records"]):
                caller = state_record["binding_evidence"]["caller_loaded"]
                if not recovered:
                    _validate_direct_partial_target(caller,
                        ("trading.futures_partial_exit_policy", "execute_futures_partial_tp"), index.scope, policy)
                else:
                    _native_target(caller, *(("trading.futrend_flow_helpers", "handle_futrend_exit_recovery_gate")
                        if i == 1 else ("trading.futures_partial_exit_policy", "execute_futures_partial_tp")))
            if recovered:
                graph = chain['recovery_graph']
                records.extend(chain['leaf_records'])
                references.extend((start['record_id'], chain['pairs'][0]['completion']['record_id'],
                    graph['root']['request']['record_id'], graph['root']['completion']['record_id']))
                references.extend(item['record_id'] for item in graph['records'])
                references.extend(item['record_id'] for item in _graph_records(index, graph))
            else:
                for item in (start, accounting[0], clear[0]):
                    pair = index.read(item)
                    records.extend(row["record"] for row in index.leaves(pair))
                    references.extend((item["record_id"], pair["completion"]["record_id"]))
    if len(terminal_identities) > 1:
        raise _Unready("ambiguous_native_terminal_cashflow")
    if terminal_graphs:
        # The first fully retained terminal chain is fixed by evidence time,
        # never its PnL. Later duplicate reads cannot postpone an earlier label.
        bound, _, start, graph, leaves, row, removed = min(terminal_graphs, key=lambda item: item[:2])
        available = max(available, bound)
        records.extend(leaves)
        terminal_rows.append(row)
        removals.extend(removed)
        references.extend([start["record_id"], graph["root"]["completion"]["record_id"]])
        references.extend(item["record_id"] for item in graph["records"])
        references.extend(item["record_id"] for item in leaves)
    finance_evidence = None
    if policy == 'native_closed_receipt_pit_v1':
        cashflows, cash_refs, finance_evidence = _cashflows_closed_finance_pit(index, records, entry)
    else:
        cashflows, cash_refs = _cashflows(records, entry, policy)
    available = max([available] + [item["cash_observed_upper_ms"] for item in cashflows
                                  if item["cash_observed_upper_ms"] is not None])
    references.extend(cash_refs)
    finals = [item for item in cashflows if item["trade"]["is_partial"] == 0]
    if len(finals) != 1 or not removals or not terminal_rows:
        raise _Unready("missing_terminal_accounting_or_cleanup")
    if any(item["closed"] > finals[0]["closed"] for item in cashflows):
        raise ValueError("partial cashflow occurs after terminal close")
    partial_cash = {item["trade"]["id"]: item for item in cashflows if item["trade"]["is_partial"] == 1}
    if len(partials) != len(partial_cash):
        raise _Unready("partial_accounting_without_original_effect_chain")
    remaining_quantity, remaining_margin = entry["quantity"], entry["margin"]
    # Each original preimage, rather than an ACK timestamp, determines its place
    # in the quantity ledger. This also rejects duplicate partial effects.
    remaining = list(partials)
    while remaining:
        matching = [item for item in remaining if
            _same_number(item[0]["request"]["args"][2]["amount"], remaining_quantity)
            and _same_number(item[0]["request"]["args"][2]["invested_usdt"], remaining_margin)]
        if len(matching) != 1:
            raise _Unready("partial_quantity_timeline_not_closed")
        item = matching[0]
        remaining.remove(item)
        before, after = item[0]["request"]["args"][2:]
        next_quantity = _number(after["amount"], positive=True)
        next_margin = _number(after["invested_usdt"], positive=True)
        if next_quantity >= remaining_quantity or next_margin >= remaining_margin:
            raise ValueError("native partial does not shrink the actual entry")
        difference_q, difference_m = remaining_quantity - next_quantity, remaining_margin - next_margin
        trade_args = item[3]['partial_trade']
        candidates = [row for row in partial_cash.values()
            if row["trade"]["exchange_order_id"] == trade_args["exchange_order_id"]
            and row["trade"]["sell_time"] == trade_args["sell_time"]
            and _same_number(row["margin"], difference_m) and _same_number(row["quantity"], difference_q)]
        if len(candidates) != 1:
            raise _Unready("partial_cashflow_quantity_mismatch")
        partial_cash.pop(candidates[0]["trade"]["id"])
        remaining_quantity, remaining_margin = next_quantity, next_margin
    if (partial_cash or not _same_number(finals[0]["quantity"], remaining_quantity)
            or not _same_number(finals[0]["margin"], remaining_margin)
            or any(not _same_number(row["amount"], remaining_quantity)
                   or not _same_number(row["invested_usdt"], remaining_margin) for row in terminal_rows)
            or not _same_number(math.fsum(item["quantity"] for item in cashflows), entry["quantity"])
            or not _same_number(math.fsum(item["margin"] for item in cashflows), entry["margin"])):
        raise _Unready("terminal_quantity_margin_mismatch")
    if any(item["closed"] < _native_time(entry["row"]["buy_time"]) for item in cashflows):
        raise ValueError("native cashflow precedes its filled entry")
    closed = finals[0]["closed"]
    available = max(available, int(closed.timestamp() * 1000))
    if available > index.cutoff:
        raise _Unready("campaign_not_available_at_as_of")
    references = sorted(set(references))
    evidence = [{"record_id": identity, "sha256": index.rows[identity]["record_sha256"],
                 "witness_sha256": _hash(index.rows[identity]["witness"])} for identity in references]
    net = math.fsum(item["net"] for item in cashflows)
    result = {"entry_id": generation, "symbol": entry["symbol"], "features": entry["features"],
        "candidate_time": _ms(entry["upper"]), "decision_lower_time": _ms(entry["lower"]),
        "label_closed_time": closed, "label_available_time": _ms(available),
        "net_return_bps": 10000. * net / entry["margin"], "net_cashflows_usdt": net,
        "final_filled_entry_margin": entry["margin"], "final_filled_entry_quantity": entry["quantity"],
        "cashflow_count": len(cashflows), "partial_cashflow_count": len(cashflows) - 1,
        "evidence": evidence}
    if finance_evidence is not None:
        result['finance_evidence'] = finance_evidence
    return {**result, "campaign_sha256": _hash(result)}


@_pinned_read_scope
def read_original_futrend_campaigns(connections, *, scope, as_of, cost_policy,
        raw_feature_mode='legacy', raw_policy_sha256=None, finance_connection=None):
    """Return strictly one native scope/cost cohort from caller-pinned evidence."""
    from core.original_service_port_reader import read_original_entry_feature
    from trading.expectancy_training import GroupedCandidateLabel
    from trading.original_service_port_contract import ENTRY_FEATURE_KIND
    from trading.original_raw_training import validate_raw_training_options
    validate_raw_training_options(raw_feature_mode, raw_policy_sha256)
    scope, as_of = _scope(scope), _utc(as_of)
    if type(cost_policy) is not str or cost_policy not in _COSTS:
        raise ValueError("explicit original label cost policy required")
    if (scope["mode"] == "LIVE") != (cost_policy in ("private_account_payments_v1", "private_position_payments_v2", "native_closed_receipt_pit_v1")):
        raise ValueError("original label cost policy is incompatible with its native mode")
    cutoff = int(as_of.timestamp() * 1000)
    index = _Index(connections, scope, cutoff)
    if cost_policy == 'native_closed_receipt_pit_v1':
        from core import database as finance_db
        if (finance_connection is None or finance_connection in index.connections
                or finance_connection.in_transaction
                or getattr(finance_db._conn_local,'conn',None) is not finance_connection):
            raise ValueError('actual separate idle original finance thread connection required')
    elif finance_connection is not None:
        raise ValueError('finance connection requires native closed PIT cost policy')
    index.finance_connection = finance_connection
    index.cost_policy = cost_policy
    index.as_of = as_of
    features = defaultdict(list)
    for request in index.requests:
        if request["kind"] == ENTRY_FEATURE_KIND:
            features[request["request"]["state_generation"]].append(request)
    campaigns, excluded = [], Counter()
    for generation, starts in sorted(features.items()):
        index.check()
        try:
            if len(starts) != 1:
                raise _Unready("ambiguous_original_feature_generation")
            feature = index.read(starts[0], read_original_entry_feature)
            if feature is None:
                raise _Unready("missing_original_feature")
            campaigns.append(_campaign(index, _entry(index, feature), cost_policy))
        except _Unready as error:
            excluded[str(error)] += 1
    campaigns.sort(key=lambda row: (row["candidate_time"], row["entry_id"]))
    cash_campaigns = campaigns
    raw_training = None
    if raw_feature_mode != 'legacy':
        from trading.original_raw_training import select_original_raw_training
        campaigns, raw_training = select_original_raw_training(index, campaigns, features,
            raw_policy_sha256=raw_policy_sha256)
    labels = [GroupedCandidateLabel(candidate_time=row["candidate_time"],
        label_closed_time=row["label_closed_time"], features=row["features"],
        net_return_bps=row["net_return_bps"], label_available_time=row["label_available_time"],
        decision_lower_time=row["decision_lower_time"], entry_id=row["entry_id"],
        cluster_id="utc-day:" + row["candidate_time"].date().isoformat()) for row in campaigns]
    metadata = {"kind": "original_futrend_campaign_corpus", "schema_version": 1,
        "scope": scope, "as_of": as_of, "feature_schema": FEATURE_SCHEMA,
        "feature_order": list(FEATURE_ORDER), "label_basis": LABEL_BASIS,
        "label_cost_policy": cost_policy, "campaigns": campaigns, "qualified_labels": len(labels),
        "excluded_campaigns": dict(sorted(excluded.items())),
        "inventory_counts_are_current_read_diagnostics": True,
        "historical_as_of_reconstructible": False, **_FLAGS}
    # Only qualified original facts contribute; foreign scope, late evidence and
    # not-yet-qualified campaigns cannot change an earlier qualified dataset.
    metadata["dataset_sha256"] = _hash({"scope": scope, "as_of": as_of,
        "feature_schema": FEATURE_SCHEMA, "label_basis": LABEL_BASIS,
        "cost_policy": cost_policy, "campaigns": campaigns})
    if raw_training is not None:
        metadata.update(schema_version=2, raw_training=raw_training)
        metadata['dataset_sha256'] = _hash(dict(scope=scope, as_of=as_of,
            feature_schema=FEATURE_SCHEMA, label_basis=LABEL_BASIS, cost_policy=cost_policy,
            campaigns=campaigns, raw_feature_mode=raw_feature_mode,
            raw_basis_sha256=raw_training['raw_basis_sha256']))
    if raw_training is not None:
        from trading.native_training_qualification import _observe_native_reader_basis
        _observe_native_reader_basis(index, campaigns, metadata)
    from trading.original_futrend_partitioned_training import _observe_native_partition
    _observe_native_partition(index, cash_campaigns, campaigns, metadata)
    return labels, _plain(metadata)


_SOURCES = (
    "trading/original_reader_profiles.py",
    "core/original_receipt_handoff.py", "bot_utils/funding_schedule.py",
    "core/original_capture_service.py", "core/original_receipt_segments.py",
    "trading/original_futrend_partitioned_training.py",
    "trading/native_training_qualification.py", "trading/native_model_consumer.py",
    "trading/native_original_model_read.py",
    "trading/native_entry_feature_source.py", "trading/native_entry_namespace.py",
    "trading/original_futrend_artifact.py", "trading/original_raw_artifact_contract.py",
    "trading/original_raw_training.py",
    "trading/original_native_profiles.py", "trading/original_feature_observation.py",
    "trading/original_feature_record_contract.py", "core/original_feature_observation_reader.py",
    "trading/expectancy_contract_codec.py", "trading/entry_quality.py",
    "trading/trend_signal.py", "trading/vol_target.py",
    "config/native_tls_policy.py", "config/native_async_tls_policy.py", "config/exchange_config.py",
    "bot_utils/thread_exchange.py", "trading/l2_stream.py",
    "config/native_http_policy.py", "news/news_sources.py", "news/news_brain_core.py", "trading/market_filters.py", "core/logger.py", "news/llm_utils.py", "launcher/core/metrics_service.py", "launcher/ui/app.py", "trading/ws_feed.py",
    "trading/original_futrend_training.py", "tools/original_futrend_train.py",
    "trading/expectancy_training.py", "trading/expectancy_runtime.py",
    "trading/entry_model_pin.py", "trading/entry_model_pin_store.py",
    "trading/expectancy_artifact_store.py",
    "trading/profit_experiments.py", "trading/file_paths.py",
    "trading/funding_evidence.py", "trading/loaded_code_identity.py",
    "trading/original_position_identity.py", "trading/position_funding.py",
    "trading/position_activity.py", "trading/position_cash_evidence.py",
    "trading/position_cash_runtime.py", "bot_utils/futures_funding.py",
    "bot_utils/futures_order.py", "bot_utils/api_budget.py", "core/clock.py",
    "trading/original_persistence_receipts.py", "trading/original_service_port_contract.py",
    "trading/original_service_dto.py", "trading/original_entry_port_contract.py",
    "trading/futrend_io_contract.py", "trading/original_runtime_capture.py",
    "trading/strategy_event_contract.py", "trading/sim_trade_fragment_availability.py",
    "trading/expectancy_telemetry.py", "trading/entry_admission.py", "bot_utils/trade_state.py",
    "trading/original_retry_port_contract.py", "trading/original_fetch_port_contract.py",
    "trading/original_retry_callback_identity.py", "trading/original_close_capture.py",
    "trading/original_partial_effect_contract.py", "trading/original_document_graph.py",
    "trading/original_close_graph_contract.py", "trading/original_recovery_graph_contract.py",
    "core/original_receipt_store.py", "core/original_service_port_reader.py",
    "core/original_partial_effect_reader.py", "core/original_close_graph_reader.py",
    "core/original_recovery_graph_reader.py", "core/original_retry_reader.py",
    "trading/futrend_execution_policy.py", "trading/futrend_entry_policy.py",
    "trading/futures_partial_exit_policy.py",
    "trading/futrend_close_policy.py", "trading/close_protection.py", "trading/futrend_flow_helpers.py",
    "core/futures_bot_exits.py", "core/futures_bot_reconcile.py", "core/database.py",
    "trading/futures_math.py", "trading/fee_math.py", "trading/safe_numeric.py",
    "trading/experiment_registry.py", "trading/experiment_registry_contract.py",
    "tools/simulation_workspace.py", "sqlite_safety.py", "requirements.lock.txt",
    "trading/futures_reduce_fill_ledger.py", "bot_utils/state_persist.py",
    "trading/futrend_original_order_coverage.py",
    "trading/runtime_observability.py",
    # Original FUTREND owner-session, claim journal and receipt backend closure.
    'trading/original_futrend_owner_capture.py',
    'trading/original_service_port_capture.py',
    'trading/native_finance_capture.py',
    'trading/native_owner_write_capture.py',
    'trading/native_finance_journal.py',
    'trading/native_owner_write_journal.py',
    'trading/native_finance_receipt_producer.py',
    'trading/native_finance_receipt_contract.py',
    'trading/native_owner_write_receipt_contract.py',
    'core/original_futrend_admin_reader.py',
    'trading/original_futrend_admin_capture.py',
    'trading/original_futrend_admin_receipt_contract.py',
    'trading/original_futrend_mexc_admin_descriptor.py',
    'trading/original_futures_public_capture.py',
    'trading/spot_cash_native_collect.py',
    'trading/spot_cash_native_profiles.py',
    'trading/spot_cash_evidence.py',
    # Actual FUTREND fetch caller, receiver, receipt, reader and graph checker.
    'core/original_futrend_entry_fetch_reader.py',
    'trading/original_futrend_entry_fetch_capture.py',
    'trading/original_futrend_entry_fetch_receipt_contract.py',
    'trading/original_futrend_mexc_fetch_descriptor.py',
    'trading/original_cross_runtime_capture.py',
    'trading/original_cross_receipt_contract.py',
    "shared_limits.py",
)


def _sources():
    from trading.file_paths import checked_path, io_path
    root, result = Path(__file__).resolve().parents[1], {}
    for name in _SOURCES:
        path = checked_path(root / name, label="original training source")
        with open(io_path(path), "rb") as stream:
            raw = stream.read(2 * 1024 * 1024 + 1)
        if not raw or len(raw) > 2 * 1024 * 1024:
            raise ValueError("original training source budget exceeded")
        result[name] = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    return result


def _sources_for_policy(cost_policy):
    result = _sources()
    if cost_policy == 'native_closed_receipt_pit_v1':
        from trading.file_paths import checked_path, io_path
        root = Path(__file__).resolve().parents[1]
        for name in ('core/futrend_entry_finance_seal_v1.py','core/futrend_training_finance_pit_v1.py',
                'core/futrend_cash_day_v4.py','core/futrend_day_inventory_sql_v1.py','core/futrend_day_schema26.py',
                'core/futrend_cash_publication_sql_v1.py','core/native_cash_price_receipt_v4.py',
                'core/futrend_native_closed_allocation_v1.py','core/futrend_native_closed_baseline_v1.py',
                'core/futrend_native_terminal_v1.py','core/futrend_allocation_dag_sql_v1.py',
                'core/futrend_allocation_native_batches_v2.py','core/funding_settlement_cash_sql_v2.py',
                'trading/futrend_native_closed_settlement_v1.py','trading/funding_allocation_v3_r1.py',
                'trading/futrend_cash_batch_plan.py','trading/allocation_replay_basis_v1.py',
                'trading/funding_money_bridge_v3.py','trading/funding_settlement_projection_v2.py',
                'core/database.py','core/clock.py','sqlite_safety.py','core/futrend_allocation_sql_v3.py',
                'core/futrend_funding_source_stage_v1.py','core/futures_bot_reconcile.py',
                'trading/funding_settlement_cash_v2.py','trading/allocation_domain_equivalence_v1.py',
                'trading/native_training_qualification.py','trading/original_position_identity.py',
                'trading/original_persistence_receipts.py','core/futrend_allocation_prefix_epoch_v1.py',
                'core/futrend_trade_receipt_sql_v1.py','trading/funding_evidence.py',
                'trading/funding_wire_cash_source_v1.py','trading/futrend_cash_allocation_plan_v3.py',
                'trading/futrend_cash_commit_recovery.py','trading/futrend_cash_worker.py',
                'trading/futrend_day_inventory_source_v1.py','trading/futures_physical_close_pending.py',
                'trading/futures_reduce_fill_ledger.py','trading/native_cash_price_evidence_v4.py',
                'trading/position_activity_v2.py','trading/position_cash_batch_evidence.py',
                'trading/sim_trade_fragment_availability.py','bot_utils/trade_state.py',
                'core/futrend_cash_orphan_sql.py','core/futrend_publication_recovery_snapshot_v2.py',
                'core/symbol_locks.py','trading/futrend_cash_event_schema.py',
                'trading/futrend_cash_state_lifecycle.py','trading/futrend_cash_trade_operands.py',
                'trading/research_experiment_suite.py','tools/profit_research.py',
                'tools/original_futrend_train.py','trading/original_futrend_artifact.py',
                'trading/expectancy_contract_codec.py','trading/native_model_consumer.py',
                'trading/futrend_cash_maintenance.py','trading/futrend_closed_cash_maintenance.py',
                'trading/futrend_cash_sources.py','trading/original_cash_worker_capture.py',
                'trading/original_closed_cash_worker_capture.py','trading/original_closed_cash_history_capture.py',
                'trading/original_cash_persistence_capture.py','trading/original_closed_cash_persistence_capture.py',
                'trading/futrend_native_terminal_late_maintenance.py','trading/futrend_native_closed_source.py'):
            path = checked_path(root / name, label='entry finance training source')
            with open(io_path(path), 'rb') as stream:
                raw = stream.read(2 * 1024 * 1024 + 1)
            if not raw or len(raw) > 2 * 1024 * 1024:
                raise ValueError('entry finance training source budget exceeded')
            result[name] = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
    return result


def train_original_futrend(connections, *, scope, as_of, cost_policy, fit=False,
        min_train=1000, test_size=200, purge_seconds=691200, ridge=1.,
        calibration_fraction=.20, min_calibration=30, registry_root=None, trial_id=None,
        raw_feature_mode='legacy', raw_policy_sha256=None, fit_observation_callback=None,
        native_training_qualification_callback=None, source_partitions=None, job_limits=None, finance_connection=None):
    """Fit the existing grouped estimator after an actual immutable trial plan."""
    from trading.expectancy_training import (GROUPED_UTC_DAY_POLICY, expanding_walk_forward_fit,
        normalize_walk_forward_sizes, normalize_calibration_controls)
    from tools.simulation_workspace import register_planned_trial, validate_trial_registry_options
    from trading.original_raw_training import validate_raw_training_options
    validate_raw_training_options(raw_feature_mode, raw_policy_sha256)
    if cost_policy != 'native_closed_receipt_pit_v1' and finance_connection is not None:
        raise ValueError('finance connection requires native closed PIT cost policy')
    if source_partitions is not None and connections is not None:
        raise ValueError('native source partitions require connections=None explicitly')
    if source_partitions is None and job_limits is not None:
        raise ValueError('partition job limits require explicit native source partitions')
    if native_training_qualification_callback is not None:
        if (not callable(native_training_qualification_callback) or fit is not True
                or raw_feature_mode != 'original_typed_required_v1'):
            raise ValueError('native training qualification requires an explicit strict original fit callback')
    if fit_observation_callback is not None and not callable(fit_observation_callback):
        raise ValueError('native fit observation callback must be callable')
    if type(fit) is not bool:
        raise ValueError("fit must be boolean")
    min_train, test_size = normalize_walk_forward_sizes(min_train, test_size)
    calibration_fraction, min_calibration = normalize_calibration_controls(calibration_fraction, min_calibration)
    purge_seconds, ridge = _number(purge_seconds), _number(ridge)
    if purge_seconds < 0 or ridge < 0:
        raise ValueError("training purge and ridge must be nonnegative")
    try:
        purge = timedelta(seconds=purge_seconds)
    except OverflowError as exc:
        raise ValueError("training purge exceeds timedelta range") from exc
    validate_trial_registry_options(registry_root, trial_id)
    if fit and registry_root is None:
        raise ValueError("original fit requires an explicit registry root and trial id")
    sources = _sources_for_policy(cost_policy)
    if fit and native_training_qualification_callback is not None:
        from trading.original_futrend_artifact import resolve_strict_reader_compatibility
        if resolve_strict_reader_compatibility(sources, scope=_scope(scope), cost_policy=cost_policy) is None:
            raise ValueError('native original fit has no accepted strict reader source profile')
    qualification = None
    partition_workflow = None
    if native_training_qualification_callback is not None:
        from trading.native_training_qualification import _begin_native_training, _read_native_training
        qualification = _begin_native_training(native_training_qualification_callback, cost_policy=cost_policy)
        labels, corpus = _read_native_training(qualification, connections, scope=scope, as_of=as_of,
            cost_policy=cost_policy, raw_feature_mode=raw_feature_mode, raw_policy_sha256=raw_policy_sha256,
            source_partitions=source_partitions, job_limits=job_limits, finance_connection=finance_connection)
        from trading.native_training_qualification import _native_partition_workflow
        partition_workflow = _native_partition_workflow(qualification)
    elif source_partitions is not None:
        from trading.original_futrend_partitioned_training import read_partitioned_original_futrend_campaigns
        labels, corpus, partition_workflow = read_partitioned_original_futrend_campaigns(source_partitions,
            scope=scope, as_of=as_of, cost_policy=cost_policy, raw_feature_mode=raw_feature_mode,
            raw_policy_sha256=raw_policy_sha256, job_limits=job_limits, finance_connection=finance_connection)
    else:
        labels, corpus = read_original_futrend_campaigns(connections, scope=scope, as_of=as_of,
            cost_policy=cost_policy, raw_feature_mode=raw_feature_mode, raw_policy_sha256=raw_policy_sha256,
            finance_connection=finance_connection)
    controls = {"feature_order": list(FEATURE_ORDER), "min_train": min_train, "test_size": test_size,
        "purge_seconds": purge_seconds, "ridge": ridge, "calibration_fraction": calibration_fraction,
        "min_calibration": min_calibration, "grouping_policy": GROUPED_UTC_DAY_POLICY,
        "skip_unready_folds": True, "final_as_of": _utc(as_of).isoformat()}
    report = {"kind": "original_futrend_research_training", "schema_version": 1,
        "corpus": corpus, "controls": controls, "sources": sources, "fit_requested": fit,
        "state": "corpus_only", "model": None, "trial_registration": None,
        "dependency_lock_is_environment_verification": False, **_FLAGS}
    if partition_workflow is not None:
        report['partition_workflow'] = partition_workflow
    if raw_feature_mode != 'legacy':
        controls.update(raw_feature_mode=raw_feature_mode,
            raw_policy_sha256=corpus['raw_training']['raw_policy_sha256'],
            requested_raw_policy_sha256=raw_policy_sha256)
        report.update(schema_version=2, raw_training=corpus['raw_training'])
    observed_fit = None
    if fit:
        if len(labels) < min_train + test_size:
            raise ValueError("insufficient labeled candidates for walk-forward")
        dataset = {"sha256": corpus["dataset_sha256"], "scope": corpus["scope"],
                   "label_basis": LABEL_BASIS, "cost_policy": cost_policy}
        if raw_feature_mode != 'legacy':
            dataset.update(raw_feature_mode=raw_feature_mode,
                raw_policy_sha256=corpus['raw_training']['raw_policy_sha256'],
                raw_basis_sha256=corpus['raw_training']['raw_basis_sha256'])
        trial = register_planned_trial(registry_root, trial_id, experiment_name="original_futrend_grouped_training",
            sources=sources, dataset=dataset, controls=controls,
            baseline={"basis": "fixed_estimator_controls", "controls": controls,
                      "prior_performance_verified": False},
            split_policy={"method": "whole_utc_day_grouped_availability_purged",
                "outer_purge_seconds": purge_seconds,
                "inner_purge": "whole_cluster_max_label_ready_before_min_decision_lower",
                "independent_holdout_verified": False})
        if fit_observation_callback is not None:
            from trading.loaded_code_identity import freeze_function
            from trading.original_raw_training import sample_native_fit_clock
            from types import FunctionType
            import trading.expectancy_training as native_training
            if (type(expanding_walk_forward_fit) is not FunctionType
                    or expanding_walk_forward_fit.__module__ != 'trading.expectancy_training'
                    or expanding_walk_forward_fit.__qualname__ != 'expanding_walk_forward_fit'
                    or expanding_walk_forward_fit.__globals__ is not vars(native_training)):
                raise ValueError('native fit observation requires the original loaded grouped fitter')
            fitter_binding = freeze_function(expanding_walk_forward_fit)
            fit_start = sample_native_fit_clock()
        fitter = expanding_walk_forward_fit
        fitter_args = (labels,)
        if qualification is not None:
            from trading.native_training_qualification import _fit_native_training
            fitter, fitter_args = _fit_native_training, (qualification, labels)
        result = fitter(*fitter_args, feature_order=FEATURE_ORDER,
            min_train=min_train, test_size=test_size, purge=purge,
            ridge=ridge, calibration_fraction=calibration_fraction, min_calibration=min_calibration,
            final_as_of=_utc(as_of), skip_unready_folds=True, grouping_policy=GROUPED_UTC_DAY_POLICY)
        if fit_observation_callback is not None:
            observed_fit = (fitter_binding, fit_start, sample_native_fit_clock())
        report.update(state="fitted", model=asdict(result.final_model), trial_registration=trial,
            grouping_policy=result.grouping_policy, grouping_audit=result.grouping_audit,
            final_grouping=result.final_grouping, folds=[asdict(item) for item in result.folds],
            skipped_unready_folds=[asdict(item) for item in result.skipped_unready_folds],
            predictions=[asdict(item) for item in result.predictions], calibration=asdict(result.calibration))
    if _sources_for_policy(cost_policy) != sources:
        raise ValueError("original training source changed during evaluation")
    report = _plain(report)
    report["experiment_sha256"] = _hash(report)
    if len(json.dumps(report, ensure_ascii=False, allow_nan=False).encode("utf-8")) > MAX_REPORT_BYTES:
        raise ValueError("original training report byte budget exceeded")
    if observed_fit is not None:
        from trading.original_raw_training import emit_native_fit_observation
        emit_native_fit_observation(report, fit_observation_callback, fitter=expanding_walk_forward_fit,
            fitter_binding=observed_fit[0], fit_start=observed_fit[1], fit_end=observed_fit[2])
    if qualification is not None:
        from trading.native_training_qualification import _complete_native_training
        _complete_native_training(qualification, report, result)
    return report
