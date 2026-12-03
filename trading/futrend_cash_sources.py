"""Collect complete private cash facts on the existing FUTREND reconcile worker.

The caller obtains an actual SQL/state snapshot first and revalidates it after
network I/O. Returned DATA grants no account, SQL, receipt or source authority.
No funding result is synthesized when a source is unavailable.
"""
from copy import deepcopy
import threading
from types import MethodType


class CashSourceUnavailable(ValueError):
    pass


def _require_idle_thread_database():
    """Inspect existing owned connections; never create one at the SDK boundary."""
    from core import database

    for name in ('_conn_local', '_tight_conn_local', '_retired_conn_local',
                 '_retired_tight_conn_local'):
        local = getattr(database, name, None)
        if type(local) is not threading.local:
            raise CashSourceUnavailable('cash worker database ownership unavailable')
        connection = getattr(local, 'conn', None)
        if connection is not None and connection.in_transaction is not False:
            raise CashSourceUnavailable('cash worker SDK boundary has an active transaction')


def _validated_cash_source_subject(host, snapshot):
    """Validate distinct OPEN and closed-anchor DATA, without inventing claims."""
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futures_physical_close_pending import FIELD, validate_physical_pending
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.position_cash_runtime import _number, _same
    from trading.futrend_cash_batch_plan import (POLICY, canonical, digest, hash_text,
        physical_set_sha256, validate_plan)

    if (type(snapshot) is not dict or type(snapshot.get('schema')) is not int
            or snapshot['schema'] not in (1,2,3,4) or snapshot.get('scope') != runtime_scope(host)):
        raise CashSourceUnavailable('actual cash source snapshot scope/schema differs')
    scope = snapshot['scope']
    identity = normalize_entry_position_identity(snapshot['entry_identity'])
    for key in ('bookings_sha256', 'events_sha256'):
        hash_text(snapshot[key])
    terminal_snapshot=(snapshot['schema']==3 and snapshot.get('kind')=='original_futrend_terminal_cash_sql_snapshot_v3')
    native_closed_snapshot=(snapshot['schema']==4 and snapshot.get('kind')=='actual_futrend_native_closed_cash_source_snapshot_v1')
    sequence_snapshot=(snapshot['schema']==2 and snapshot.get('kind')=='original_futrend_cash_sql_snapshot_v2') or terminal_snapshot or native_closed_snapshot
    if snapshot['schema'] in (2,3,4) and not sequence_snapshot:
        raise CashSourceUnavailable('explicit original versioned sequence snapshot required')
    if sequence_snapshot:
        from core import database
        from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
        from trading import futrend_cash_allocation_plan_v3 as sequence_owner
        from trading.native_training_qualification import _origin
        sequence_validator,sequence_binding=_origin('trading.futrend_cash_allocation_plan_v3',
            'validate_legacy_snapshot_sequence_data')
        if vars(sequence_owner).get('validate_legacy_snapshot_sequence_data')is not sequence_validator:
            raise CashSourceUnavailable('actual original sequence validator required')
        lookup=_ActualPrefixSequenceNodeLookup(database.get_connection())
        sequence_validator(snapshot,lookup)
        if not sequence_binding.matches(sequence_validator):
            raise CashSourceUnavailable('actual original sequence validator changed')
    if (digest(snapshot['bookings']) != snapshot['bookings_sha256']
            or not sequence_snapshot and digest(snapshot['events']) != snapshot['events_sha256']):
        raise CashSourceUnavailable('actual cash source prefixes differ')
    if snapshot.get('kind') == 'actual_futrend_closed_cash_source_snapshot_v1':
        expected = {'schema', 'kind', 'scope', 'anchor', 'entry_identity', 'closing_plan',
            'retained_payments', 'bookings', 'events', 'bookings_sha256', 'events_sha256'}
        if set(snapshot) != expected:
            raise CashSourceUnavailable('closed-anchor source snapshot shape differs')
        from core.database import _validate_futrend_closed_cash_anchor_payload_db
        record = snapshot['anchor']
        if (type(record) is not dict or type(record.get('anchor_id')) is not int
                or record['anchor_id'] <= 0):
            raise CashSourceUnavailable('actual closed-anchor record key missing')
        anchor = _validate_futrend_closed_cash_anchor_payload_db(
            {key: value for key, value in record.items() if key != 'anchor_id'})
        closing = validate_plan(snapshot['closing_plan'])
        header = closing['header']
        if (anchor['scope_sha256'] != digest(scope)
                or digest(closing) != anchor['closing_plan_sha256']
                or header['remaining_contracts'] != 0 or header['policy_id'] != POLICY
                or canonical(header['scope']) != canonical(scope)
                or canonical(identity) != canonical(anchor['entry_identity'])
                or canonical(identity) != canonical(closing['source_facts']['entry_identity'])
                or anchor['bookings_sha256'] != snapshot['bookings_sha256']):
            raise CashSourceUnavailable('closed generation differs from actual immutable anchor')
        for key in ('entry_id', 'symbol', 'position_id', 'position_type',
                'entry_identity_sha256', 'physical_set_sha256', 'source_policy_sha256'):
            if canonical(anchor[key]) != canonical(header[key]):
                raise CashSourceUnavailable('closed anchor differs from its actual closing header')
        if anchor['terminal_physical_revision'] != header['physical_revision']:
            raise CashSourceUnavailable('closed anchor physical revision differs')
        fragments, remaining = closing['fragments'], 0
        binding_data = dict(kind='original_futrend_closed_cash_source_facts_v1',
            anchor_id=record['anchor_id'], anchor_payload_sha256=anchor['anchor_payload_sha256'],
            closing_plan_sha256=anchor['closing_plan_sha256'],
            snapshot_bookings_sha256=snapshot['bookings_sha256'],
            snapshot_events_sha256=snapshot['events_sha256'])
    elif native_closed_snapshot:
        expected={'schema','kind','scope','anchor','entry_identity','producer_row','bookings','bookings_sha256',
            'events_sha256','event_sequence','prefix_epoch','schema_cookie'}
        if set(snapshot)!=expected:
            raise CashSourceUnavailable('actual native closed source snapshot shape differs')
        from core.futrend_native_terminal_v1 import validate_native_terminal_anchor_data
        record=snapshot['anchor']
        if type(record) is not dict or type(record.get('anchor_id')) is not int or record['anchor_id']<=0:
            raise CashSourceUnavailable('actual native terminal anchor SQL identity required')
        anchor=validate_native_terminal_anchor_data({key:value for key,value in record.items() if key!='anchor_id'})
        row=snapshot['producer_row']
        if type(row) is not dict or type(row.get(FIELD)) is not dict:
            raise CashSourceUnavailable('actual closed publication physical producer missing')
        carrier=validate_physical_pending(row[FIELD],row=row,bot_name=host.BOT_NAME,
            mode_is_sim=host.simulation,symbol=anchor['symbol'],runtime_scope=scope)
        if (anchor['scope_sha256']!=digest(scope) or canonical(identity)!=canonical(anchor['entry_identity'])
                or carrier['entry_id']!=anchor['entry_id'] or carrier['remaining_contracts']!=0
                or carrier['physical_revision']!=anchor['terminal_physical_revision']
                or physical_set_sha256(carrier)!=anchor['physical_set_sha256']
                or snapshot['bookings_sha256']!=anchor['bookings_sha256']):
            raise CashSourceUnavailable('actual native closed physical/source identity differs')
        fragments,remaining=carrier['fragments'],0
        binding_data=dict(kind='original_futrend_native_closed_cash_source_facts_v1',
            anchor_id=record['anchor_id'],anchor_payload_sha256=anchor['anchor_payload_sha256'],
            publication_sha256=anchor['publication_sha256'],snapshot_bookings_sha256=snapshot['bookings_sha256'],
            snapshot_events_sha256=snapshot['events_sha256'])
    elif snapshot.get('kind') in ('original_futrend_cash_sql_snapshot_v1','original_futrend_cash_sql_snapshot_v2','original_futrend_terminal_cash_sql_snapshot_v3'):
        expected = {'schema', 'kind', 'scope', 'entry_identity', 'claim', 'row', 'carrier',
            'claim_sha256', 'carrier_sha256', 'bookings', 'events', 'bookings_sha256', 'events_sha256'}
        if sequence_snapshot:
            expected=(expected-{'events'})|{'event_sequence','prefix_epoch','schema_cookie'}
        if set(snapshot) != expected:
            raise CashSourceUnavailable('open cash source snapshot shape differs')
        row = snapshot['row']
        carrier = validate_physical_pending(snapshot['carrier'], row=row,
            bot_name=host.BOT_NAME, mode_is_sim=host.simulation,
            symbol=identity['symbol'].removesuffix('/USDT:USDT'), runtime_scope=scope)
        if (canonical(row.get(FIELD)) != canonical(carrier) or not carrier['fragments']
                or row.get('entry_id') != identity['entry_id']
                or carrier['position_type'] != identity['position_side']
                or digest(carrier) != snapshot['carrier_sha256']
                or not _same(_number(identity['filled_contracts'], positive=True),
                             _number(carrier['original_contracts'], positive=True))
                or not _same(_number(identity['contract_size'], positive=True),
                             _number(carrier['contract_size'], positive=True))):
            raise CashSourceUnavailable('actual open physical identity differs')
        hash_text(snapshot['claim_sha256']); hash_text(snapshot['carrier_sha256'])
        if digest(snapshot['claim']) != snapshot['claim_sha256']:
            raise CashSourceUnavailable('actual source claim digest differs')
        actual_identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=row['entry_id'], symbol=identity['symbol'], contract_size=carrier['contract_size'])
        if (canonical(actual_identity) != canonical(identity)
                or any(f['cash_policy'] != POLICY for f in carrier['fragments'])
                or carrier['batch'] is not None and carrier['batch']['commit_ready'] is not None):
            raise CashSourceUnavailable('cash source policy differs or a retained WAL remains')
        fragments, remaining = carrier['fragments'], carrier['remaining_contracts']
        if terminal_snapshot and (remaining != 0 or carrier['batch'] is not None
                or row.get('verified_flat_pending_accounting') is not True):
            raise CashSourceUnavailable('actual terminal physical source subject differs')
        binding_data = dict(kind=('original_futrend_terminal_cash_source_facts_v1' if terminal_snapshot
                                  else 'original_futrend_cash_source_facts_v1'),
            physical_revision=carrier['physical_revision'], physical_set_sha256=physical_set_sha256(carrier),
            snapshot_claim_sha256=snapshot['claim_sha256'],
            snapshot_bookings_sha256=snapshot['bookings_sha256'],
            snapshot_events_sha256=snapshot['events_sha256'])
    else:
        raise CashSourceUnavailable('unsupported explicit cash source subject')
    orders = [dict(order_id=f['order_id'], filled_contracts=f['cumulative_filled_contracts'], client_order_id=f['client_id'])
        for f in fragments]
    return scope, identity, orders, remaining, binding_data


def collect_futrend_cash_sources(host, *, snapshot, wire_capture=False, native_stream=False):
    """Return complete/actual-activity-only facts, or None; never book or mutate.

    Only complete facts may enter cash planning. Activity-only facts may enrich
    matching physical execution evidence, subject to a fresh state/claim CAS.
    Calls belong outside close/state/registry locks. The actual maintenance
    frame and every new helper/leaf edge require their original source closure.
    """
    from trading.futrend_cash_worker import acquire_worker_client, require_current_worker_request
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.position_cash_runtime import (_clock_sample, _monotonic_ns,
        MAX_REQUESTS, MAX_BYTES, MAX_SECONDS,
        SETTLEMENT_BATCH_BOUND_MS, MIN_CLOSE_OBSERVATION_AGE_MS)
    from trading.position_funding import collect_position_funding, _raw, LEAF_ROLE as FUNDING_LEAF
    from trading.position_funding import read_position_funding_stream_page
    from trading.position_funding import PATH as FUNDING_PATH, API as FUNDING_API, METHOD as FUNDING_METHOD
    from trading.mexc_account_uid_source_v2 import collect_native_account_uid, LEAF_ROLE as UID_LEAF
    from trading.position_activity_v2 import collect_position_activity_v2 as collect_position_activity, LEAF_ROLE as ACTIVITY_LEAF
    from trading.futrend_cash_batch_plan import canonical
    from trading.original_close_capture import (invoke_native_close_leaf,
        observe_native_close_call)
    from bot_utils.api_budget import try_consume_api_call, record_api_error
    from core.clock import availability_time_interval_ms

    if type(wire_capture) is not bool or type(native_stream) is not bool or native_stream and not wire_capture:
        raise ValueError('explicit wire observation mode required')
    native_stage = None
    close_stage = None
    try:
        scope, identity, close_orders, remaining, source_binding = _validated_cash_source_subject(host, snapshot)
        binding = acquire_worker_client(host, identity['symbol'])
        from trading.native_training_qualification import _origin
        request_function, request_binding = _origin('ccxt.base.exchange', 'Exchange.request')

        def exchange_interval():
            return invoke_native_close_leaf('clock.availability_time_interval_ms',
                availability_time_interval_ms, (), {})

        first = _clock_sample(exchange_interval)
        requests, response_bytes = 0, 0
        wire_pages, wire_errors, wire_bytes = [], [], 0
        wire_uid_pages = []
        wire_current_page = wire_current_page_witness = None
        last_monotonic = first[3]

        def check():
            nonlocal last_monotonic
            now = _monotonic_ns()
            if (host._shutdown_event.is_set() or type(now) is not int
                    or now < last_monotonic
                    or now - first[2] > MAX_SECONDS * 1_000_000_000):
                raise CashSourceUnavailable('cash source collection stopped or exceeded its budget')
            last_monotonic = now

        def consume(endpoint, **kwargs):
            nonlocal requests
            check()
            if (type(endpoint) is not str
                    or endpoint not in ('position_activity_read', 'fetch_funding_history', 'fetch_account_uid')
                    or set(kwargs) != {'return_reservation'}
                    or kwargs['return_reservation'] is not True):
                raise CashSourceUnavailable('cash source admission operands differ')
            if requests >= MAX_REQUESTS:
                return False
            requests += 1
            # Original admission commits its own transaction before SDK use.
            return observe_native_close_call('service.try_consume_api_call',
                try_consume_api_call, (endpoint,), kwargs)

        def record_error(endpoint, reservation):
            if endpoint not in ('position_activity_read', 'fetch_funding_history', 'fetch_account_uid'):
                raise CashSourceUnavailable('cash source error attribution endpoint differs')
            return observe_native_close_call('service.record_api_error',
                record_api_error, (endpoint, reservation), {})

        def leaf(role, target, args, kwargs):
            nonlocal response_bytes, wire_bytes, wire_current_page, wire_current_page_witness
            check()
            require_current_worker_request(host, binding)
            _require_idle_thread_database()
            if (role not in (ACTIVITY_LEAF, FUNDING_LEAF, UID_LEAF)
                    or type(target) is not MethodType or target.__self__ is not binding.client
                    or target.__func__ is not binding.client.request.__func__
                    or target.__func__ is not request_function or not request_binding.matches(request_function)):
                raise CashSourceUnavailable('cash source native request receiver differs')
            phase = cleanup = None
            if wire_capture and role in (FUNDING_LEAF, UID_LEAF):
                try:
                    from trading import funding_wire_cash_source_v1 as wire_owner
                    from trading import allocation_domain_equivalence_v1 as domain_owner
                    domain_owner._direct_owner_witness(wire_owner)
                    phase = wire_owner.funding_wire_read_phase(host, binding, role, target, args, kwargs,
                        remaining_bytes=MAX_BYTES - wire_bytes)
                    cleanup = next(phase)
                except Exception as error:
                    wire_errors.append(type(error).__name__)
                    if phase is not None:
                        phase.close()
                    phase = None
                    raise CashSourceUnavailable('private original wire PRE unavailable') from None
            try:
                # Original native call/role/frame stays here, never replaced.
                # UID has its dedicated private wire/frame witness. Keep its
                # raw scalar out of the general captured service DTO graph.
                response = (target(*args, **kwargs) if role == UID_LEAF or native_stream and role == FUNDING_LEAF
                            else invoke_native_close_leaf(role, target, args, kwargs))
                if phase is not None:
                    try:
                        phase.send(response)
                    except StopIteration as done:
                        wire_current_page_witness = done.value
                        wire_current_page = wire_owner.decode_actual_wire_page_data(done.value,host,binding)
                        if role == UID_LEAF:
                            wire_uid_pages.append(wire_current_page)
                        elif not native_stream:
                            wire_pages.append(wire_current_page)
                        wire_bytes += wire_current_page['http_text_bytes']
                    except Exception as error:
                        wire_errors.append(type(error).__name__)
                        if native_stream:
                            raise CashSourceUnavailable('actual native stream wire POST unavailable') from None
            finally:
                try:
                    if phase is not None:
                        phase.close()
                finally:
                    if cleanup is not None:
                        getter, setter, previous, ident, thread = cleanup
                        if ident() == thread:
                            setter(previous)
            response_bytes += len(_raw(response, MAX_BYTES - response_bytes))
            check()
            require_current_worker_request(host, binding)
            _require_idle_thread_database()
            if target.__func__ is not request_function or not request_binding.matches(request_function):
                raise CashSourceUnavailable('cash source native request body changed during I/O')
            return response

        check()
        if native_stream:
            from core import futrend_funding_source_stage_v1 as stage_owner
            stage_names = ('start_or_resume_actual_source_stage_db','read_actual_source_stage_cursor_db',
                'append_actual_source_page_db','finish_actual_source_stage_db','close_actual_source_stage')
            stage_functions = {}
            stage_bindings = {}
            for name in stage_names:
                fn,held = _origin('core.futrend_funding_source_stage_v1',name)
                if vars(stage_owner).get(name) is not fn or not held.matches(fn):
                    raise CashSourceUnavailable('original native stream stage owner unavailable')
                stage_functions[name],stage_bindings[name] = fn,held
            start_stage = stage_functions['start_or_resume_actual_source_stage_db']
            read_cursor = stage_functions['read_actual_source_stage_cursor_db']
            append_page = stage_functions['append_actual_source_page_db']
            finish_stage = stage_functions['finish_actual_source_stage_db']
            close_stage = stage_functions['close_actual_source_stage']
            native_header=dict(venue=binding.client.id,market_type='swap',symbol=identity['symbol'],
                native_symbol=identity['native_symbol'],position_id=identity['position_id'],
                position_type=identity['position_side'],path=FUNDING_PATH,api=list(FUNDING_API),method=FUNDING_METHOD,
                query_window='inclusive_native_query_window_v1',filter_basis='native_request_position_id_filter_v1')
            native_stage = start_stage(host,snapshot=snapshot,binding=binding,scope=scope,
                identity=identity,window=dict(since_ms=max(1,identity['submission_lower_ms']-SETTLEMENT_BATCH_BOUND_MS),
                    until_ms=first[0]-SETTLEMENT_BATCH_BOUND_MS,page_size=50))
        if wire_capture:
            collect_native_account_uid(binding.client, consume_call=consume,
                record_error=record_error, invoke_leaf=leaf)
        if native_stream:
            uid_before = dict(wire_current_page)
            uid_before_witness = wire_current_page_witness
        activity = collect_position_activity(binding.client, identity,
            until_ms=first[1], discovery_until_ms=first[1], expected_remaining_contracts=remaining,
            own_close_orders=close_orders, consume_call=consume,
            record_error=record_error, invoke_leaf=leaf,
            max_pages=10, page_size=50, max_requests=MAX_REQUESTS,
            max_bytes=MAX_BYTES, max_seconds=30.)
        check()
        if activity is None and not wire_capture:
            return None
        funding_since = max(1, identity['submission_lower_ms'] - SETTLEMENT_BATCH_BOUND_MS)
        funding_until = first[0] - SETTLEMENT_BATCH_BOUND_MS
        last_fill = None if activity is None else activity.get('last_close_fill_ms')
        funding = None
        # Native PID cash does not require a close-fragment allocation. This
        # versioned wire branch may heal the funding observation even when
        # Activity/DealTime/fragment membership is still unresolved. The default
        # allocation collector retains its original activity/close-age gate.
        if native_stream:
            while requests < MAX_REQUESTS-2 and response_bytes < MAX_BYTES-65536:
                check()
                if _monotonic_ns()-first[2] > (MAX_SECONDS-5)*1_000_000_000:
                    break
                for name,fn in stage_functions.items():
                    if vars(stage_owner).get(name) is not fn or not stage_bindings[name].matches(fn):
                        raise CashSourceUnavailable('original native stream stage owner changed')
                cursor = read_cursor(native_stage)
                if (type(cursor)is not dict or set(cursor)!={'page_num','purpose','page_size','since_ms','until_ms'}
                        or cursor['purpose'] not in ('page','recheck','complete')):
                    raise CashSourceUnavailable('actual native stream cursor shape differs')
                if cursor['purpose']=='complete':
                    break
                funding_since,funding_until=cursor['since_ms'],cursor['until_ms']
                page_clock_before=_clock_sample(exchange_interval)
                wire_current_page=wire_current_page_witness=None
                sdk_page=read_position_funding_stream_page(binding.client,identity['symbol'],
                    position_id=identity['position_id'],position_type=identity['position_side'],
                    since_ms=funding_since,until_ms=funding_until,page_num=cursor['page_num'],
                    page_size=cursor['page_size'],consume_call=consume,record_error=record_error,
                    invoke_leaf=leaf,max_bytes=MAX_BYTES-response_bytes)
                page_clock_after=_clock_sample(exchange_interval)
                if wire_current_page_witness is None or wire_current_page is None:
                    raise CashSourceUnavailable('actual native stream wire POST missing')
                page_observation=dict(schema=1,kind='actual_source20_funding_page_observation_v1',
                    purpose=cursor['purpose'],request_params=dict(sdk_page['native_params']),
                    wire_page=wire_current_page,sdk_page=sdk_page,uid_observation=uid_before,
                    clock_before=page_clock_before,clock_after=page_clock_after,
                    phase_witness=wire_current_page_witness,uid_phase_witness=uid_before_witness)
                append_page(native_stage,page_observation=page_observation)
                for name,fn in stage_functions.items():
                    if vars(stage_owner).get(name) is not fn or not stage_bindings[name].matches(fn):
                        raise CashSourceUnavailable('original native stream stage owner changed during append')
                wire_current_page=wire_current_page_witness=page_observation=sdk_page=None
            # This turn can end with a pending durable cursor. Only the stage
            # owner can seal a complete NativeID index after its exact reread.
        elif ((wire_capture or (type(last_fill) is int and first[0] >= last_fill + MIN_CLOSE_OBSERVATION_AGE_MS))
                and funding_since <= funding_until):
            funding = collect_position_funding(binding.client, identity['symbol'],
                position_id=identity['position_id'], position_type=identity['position_side'],
                since_ms=funding_since, until_ms=funding_until,
                consume_call=consume, record_error=record_error, invoke_leaf=leaf,
                max_pages=10, page_size=50, max_bytes=MAX_BYTES, max_seconds=MAX_SECONDS,
                retain_allocation_operands=True)
        check()
        if wire_capture:
            collect_native_account_uid(binding.client, consume_call=consume,
                record_error=record_error, invoke_leaf=leaf)
        second = _clock_sample(exchange_interval)
        check()
        elapsed_lower = (second[2] - first[3]) // 1_000_000
        elapsed_upper = (second[3] - first[2] + 999_999) // 1_000_000
        if (second[2] < first[3] or second[0] < first[0] or second[1] < first[1]
                or second[1] < first[0] + elapsed_lower
                or second[0] > first[1] + elapsed_upper or runtime_scope(host) != scope):
            return None
        require_current_worker_request(host, binding)
        _require_idle_thread_database()
        if native_stream:
            if (wire_current_page.get('kind')!='original_mexc_uid_wire_observation_v2'
                    or wire_current_page.get('native_account_uid_sha256')!=uid_before['native_account_uid_sha256']
                    or wire_current_page.get('credential_scope_sha256')!=scope['account_scope']):
                raise CashSourceUnavailable('native UID changed across the actual stream turn')
            for name,fn in stage_functions.items():
                if vars(stage_owner).get(name) is not fn or not stage_bindings[name].matches(fn):
                    raise CashSourceUnavailable('original native stream stage owner changed before finish')
            final_uid_observation=dict(observation=dict(wire_current_page),
                phase_witness=wire_current_page_witness,uid_before=uid_before,
                uid_before_witness=uid_before_witness,clock_before=first,clock_after=second)
            funding=finish_stage(native_stage,final_uid_observation=final_uid_observation)
            for name,fn in stage_functions.items():
                if vars(stage_owner).get(name) is not fn or not stage_bindings[name].matches(fn):
                    raise CashSourceUnavailable('original native stream stage owner changed during finish')
        result = dict(source_binding, schema=1,
            status=('complete' if funding is not None and activity is not None else
                'funding_only' if funding is not None else 'activity_only' if activity is not None else 'unavailable'),
            entry_id=identity['entry_id'], entry_identity_sha256=identity['identity_sha256'],
            scope=scope, observation_lower_ms=first[0], observation_upper_ms=second[1],
            activity=activity, funding=funding)
        if wire_capture and not native_stream:
            from trading.funding_wire_cash_source_v1 import finish_funding_wire_collection_data
            try:
                wire = finish_funding_wire_collection_data(host, binding, wire_pages, wire_errors,
                    funding, scope, identity, first, second, wire_uid_pages)
            except Exception:
                wire = dict(schema=1, kind='original_funding_wire_collection_v1', status='unavailable',
                    reason='original_complete_wire_binding_unavailable', events=None, source_available_by_ms=None)
            # Separate versioned observation, never relabel decoded FundingDTO.
            result = dict(result, schema=2, funding_wire=wire)
        elif native_stream:
            result=dict(result,schema=3,status='native_funding_stream_step',native_funding_sequence=funding,
                native_account_uid_sha256=uid_before['native_account_uid_sha256'])
        canonical(result, MAX_BYTES)
        return deepcopy(result)
    except Exception:
        return None
    finally:
        if native_stage is not None and close_stage is not None:
            close_stage(native_stage)


def collect_futrend_cash_sources_with_wire(host, *, snapshot):
    """Versioned original worker path; no native money/source/ACK authority."""
    return collect_futrend_cash_sources(host, snapshot=snapshot, wire_capture=True)


def collect_futrend_cash_sources_stream(host, *, snapshot):
    """Actual resumable Source20 pages through the dedicated SQL stage owner."""
    return collect_futrend_cash_sources(host,snapshot=snapshot,wire_capture=True,native_stream=True)
