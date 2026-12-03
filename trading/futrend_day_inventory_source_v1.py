"""Original worker account-inventory observations, never bot cash authority.

All reads use the existing isolated clone, original request/sign/native TLS
frames and an individual durable budget reservation. The account routes omit
symbol/PID filters intentionally. The two order-detail roles bind literal
native order IDs or actual issuer client IDs; they create no PID/UID grant.
"""
import hashlib
import sys
from types import MethodType

UID_ROLE = 'exchange.request_day_inventory_uid_v1'
OPEN_ROLE = 'exchange.request_day_inventory_open_v1'
HISTORY_ROLE = 'exchange.request_day_inventory_history_v1'
FUNDING_ROLE = 'exchange.request_day_inventory_funding_v1'
ORDER_ID_ROLE = 'exchange.request_day_inventory_order_id_v1'
ORDER_CLIENT_ROLE = 'exchange.request_day_inventory_order_client_v1'
ROUTES = ((UID_ROLE, 'uid'), (OPEN_ROLE, 'position/open_positions'),
          (HISTORY_ROLE, 'position/list/history_positions'),
          (FUNDING_ROLE, 'position/funding_records'),
          (ORDER_ID_ROLE, 'order/get/{order_id}'),
          (ORDER_CLIENT_ROLE, 'order/external/{symbol}/{external_oid}'))
MAX_WINDOW_MS = 86400000
MAX_PAGE_SIZE = 100


def validate_inventory_request_data(role, target, args, kwargs, client):
    """A closed additional role, with no optional PID/symbol/routing controls."""
    expected = {'exchange.request_day_inventory_uid_v1': 'uid',
        'exchange.request_day_inventory_open_v1': 'position/open_positions',
        'exchange.request_day_inventory_history_v1': 'position/list/history_positions',
        'exchange.request_day_inventory_funding_v1': 'position/funding_records',
        'exchange.request_day_inventory_order_id_v1': 'order/get/{order_id}',
        'exchange.request_day_inventory_order_client_v1': 'order/external/{symbol}/{external_oid}'}
    if (dict(ROUTES) != expected or type(role) is not str or role not in expected
            or type(target) is not MethodType or target.__self__ is not client
            or target.__func__ is not client.request.__func__ or type(args) is not tuple
            or len(args) != 4 or type(args[3]) is not dict or type(kwargs) is not dict):
        raise ValueError('actual closed inventory request receiver/role required')
    uid = role == 'exchange.request_day_inventory_uid_v1'
    if (args[:3] != (expected[role], ['spot' if uid else 'contract', 'private'], 'GET')
            or kwargs != {'config': {'cost': 1 if uid else 2}}
            or type(kwargs.get('config')) is not dict
            or type(kwargs['config'].get('cost')) is not int):
        raise ValueError('actual original inventory API/method/cost required')
    params = args[3]
    fields = {'maxRetriesOnFailure'}
    if role in ('exchange.request_day_inventory_history_v1', 'exchange.request_day_inventory_funding_v1'):
        fields |= {'page_num', 'page_size'}
    if role == 'exchange.request_day_inventory_funding_v1':
        fields |= {'start_time','end_time'}
    if role == 'exchange.request_day_inventory_order_id_v1':fields |= {'order_id'}
    if role == 'exchange.request_day_inventory_order_client_v1':fields |= {'symbol','external_oid'}
    if (set(params) != fields or any(type(key) is not str for key in params)
            or type(params['maxRetriesOnFailure']) is not int or params['maxRetriesOnFailure'] != 0):
        raise ValueError('inventory query must be complete and unfiltered')
    if role in (ORDER_ID_ROLE, ORDER_CLIENT_ROLE):
        inventory_contract_route_data(role, params)
    elif len(fields) > 1:
        if (any(type(params[key]) is not int or not 0 < params[key] < 2**63 for key in fields-{'maxRetriesOnFailure'})
                or not 1 <= params['page_size'] <= 100
                or role == 'exchange.request_day_inventory_funding_v1'
                    and not 0 <= params['end_time'] - params['start_time'] < 86400000):
            raise ValueError('actual bounded inventory window/page required')
    return tuple(sorted(params.items()))


def _order_path_component(value, *, native_id=False):
    """A literal path operand, never a caller URL or encoded routing control."""
    import re
    if (type(value) is not str or value in ('.','..') or not 1 <= len(value) <= (20 if native_id else 128)
            or re.fullmatch('[A-Za-z0-9_~.\u002d]+',value) is None
            or native_id and (not value.isascii() or not value.isdigit() or value[0]=='0')):
        raise ValueError('actual bounded literal native order path operand required')
    return value


def inventory_contract_route_data(role, params):
    """Pinned MEXC sign() substitutes path operands and omits them from query."""
    if type(params) is not dict or type(params.get('maxRetriesOnFailure')) is not int or params['maxRetriesOnFailure']!=0:
        raise ValueError('actual single-RPC inventory params required')
    if role == ORDER_ID_ROLE:
        if set(params)!={'order_id','maxRetriesOnFailure'}:raise ValueError('closed order-ID params required')
        return 'order/get/'+_order_path_component(params['order_id'],native_id=True), {}
    if role == ORDER_CLIENT_ROLE:
        if set(params)!={'symbol','external_oid','maxRetriesOnFailure'}:raise ValueError('closed external-order params required')
        return 'order/external/'+_order_path_component(params['symbol'])+'/'+_order_path_component(params['external_oid']), {}
    routes={OPEN_ROLE:'position/open_positions',HISTORY_ROLE:'position/list/history_positions',FUNDING_ROLE:'position/funding_records'}
    if role not in routes:raise ValueError('actual private contract inventory role required')
    return routes[role], {key:str(value) for key,value in params.items() if key!='maxRetriesOnFailure'}


def validate_inventory_subject_data(scope, identity, role, params):
    from trading.futrend_cash_batch_plan import digest, hash_text, shape
    shape(scope, ('bot', 'mode', 'venue', 'account_scope'))
    hash_text(scope['account_scope'])
    if (scope['bot'], scope['mode'], scope['venue']) != ('FUTREND', 'LIVE', 'mexc'):
        raise ValueError('actual FUTREND account inventory scope required')
    shape(identity, ('schema', 'kind', 'operation_id', 'scope_sha256', 'since_ms', 'until_ms'))
    if (type(identity['schema']) is not int or identity['schema'] != 1
            or identity['kind'] != 'actual_day_inventory_window_v1'
            or identity['scope_sha256'] != digest(scope)):
        raise ValueError('actual durable inventory window subject required')
    hash_text(identity['operation_id'])
    if (any(type(identity[key]) is not int or not 0 < identity[key] < 2**63
            for key in ('since_ms', 'until_ms'))
            or not 0 <= identity['until_ms'] - identity['since_ms'] < 86400000):
        raise ValueError('actual inventory window bounds required')
    if role == FUNDING_ROLE:
        if (params['start_time'], params['end_time']) != (identity['since_ms'], identity['until_ms']):
            raise ValueError('actual inventory request left its durable window')


def _text(value, maximum=128):
    if (type(value) is not str or not 1 <= len(value) <= maximum or not value.isascii()
            or any(ord(c) < 33 or ord(c) > 126 for c in value)):
        raise ValueError('bounded native inventory text required')
    return value


def _inventory_order_member_data(row, scalars, raw_hashes, role, params):
    """Native order observation DATA only; cancellation is never Flatness."""
    from trading import funding_wire_cash_source_v1 as wire
    from trading.funding_allocation_v3_r1 import pack
    from trading.futrend_cash_batch_plan import digest,hash_text
    if type(row) is not dict:raise ValueError('actual single native order object required')
    order_id=_order_path_component(str(wire._integer(row.get('orderId'),True)),native_id=True)
    symbol=_order_path_component(_text(row.get('symbol')))
    raw_client_id=row.get('externalOid')
    client_id=None if raw_client_id in (None,'') else _text(raw_client_id,maximum=256)
    if (role==ORDER_ID_ROLE and order_id!=params['order_id']
            or role==ORDER_CLIENT_ROLE and (symbol,client_id)!=(params['symbol'],params['external_oid'])):
        raise ValueError('actual native order detail does not match the reserved request')
    if row.get('state') in ('1','5'):
        # Successful original wire observation, deliberately no fill/side,
        # terminal-zero, ownership or financial interpretation of this state.
        state=wire._integer(row['state'],True)
        created=None if row.get('createTime') is None else wire._integer(row['createTime'],True)
        updated=None if row.get('updateTime') is None else wire._integer(row['updateTime'],True)
        if created is not None and updated is not None and updated<created:
            raise ValueError('actual unresolved native order lifetime differs')
        native_pid=row.get('positionId')
        pid=(None if native_pid is None or wire._integer(native_pid)==0
             else _order_path_component(str(wire._integer(native_pid,True)),native_id=True))
        raw_sha=raw_hashes.get(('data',));hash_text(raw_sha)
        item=dict(kind='native_order_inventory_unresolved_v1',order_id=order_id,native_symbol=symbol,
            native_position_id=pid,external_client_order_id=client_id,state=state,
            created_ms=created,updated_ms=updated,native_row_sha256=raw_sha)
        item['semantic_sha256']=digest({key:value for key,value in item.items() if key!='native_row_sha256'})
        return item
    side=wire._integer(row.get('side'),True);state=wire._integer(row.get('state'),True)
    requested=wire._decimal_fraction(row.get('vol'));filled=wire._decimal_fraction(row.get('dealVol'))
    created=wire._integer(row.get('createTime'),True);updated=wire._integer(row.get('updateTime'),True)
    if (side not in (1,2,3,4) or state not in (2,3,4) or requested<=0 or not 0<=filled<=requested
            or state==3 and filled!=requested or updated<created or max(created,updated)>=2**63):
        raise ValueError('actual native order state/quantity/lifetime differs')
    native_pid=row.get('positionId')
    if native_pid is None or wire._integer(native_pid)==0:
        if filled!=0:raise ValueError('positive native order fill lacks a positive native PID')
        pid=None
    else:pid=_order_path_component(str(wire._integer(native_pid,True)),native_id=True)
    requested_lexeme=scalars.get(('data','vol'));filled_lexeme=scalars.get(('data','dealVol'))
    if (requested_lexeme is None or filled_lexeme is None
            or any(value[0] not in ('json_string','json_number') for value in (requested_lexeme,filled_lexeme))):
        raise ValueError('actual native order quantity lexemes unavailable')
    raw_sha=raw_hashes.get(('data',));hash_text(raw_sha)
    item=dict(kind='native_order_inventory_row_v1',order_id=order_id,native_position_id=pid,
        native_symbol=symbol,external_client_order_id=client_id,side=side,state=state,
        requested_contracts_exact=pack(requested),filled_contracts_exact=pack(filled),created_ms=created,updated_ms=updated,
        zero_fill_terminal_v1=state==4 and filled==0,requested_json_kind=requested_lexeme[0],requested_json_token=requested_lexeme[1],
        filled_json_kind=filled_lexeme[0],filled_json_token=filled_lexeme[1],native_row_sha256=raw_sha)
    item['semantic_sha256']=digest({key:value for key,value in item.items() if key!='native_row_sha256'})
    return item


def inventory_wire_page_data(text, response, scope, role, params, remaining_bytes):
    """Lossless HTTP/SDK comparison and closed semantic DATA projections.

    A global funding row without a native positionId stays unassigned. No
    symbol/time/quantity heuristic supplies a PID or observing-bot allocation.
    History arrays retain the explicit native_array_short_page_v1 contract.
    Their observed end does not manufacture a totalCount, server snapshot or
    historical retention guarantee. OPEN is the documented unpaged response.
    """
    from trading import funding_wire_cash_source_v1 as wire
    from trading.position_funding import _raw
    from trading.futrend_cash_batch_plan import canonical, digest
    from trading.funding_allocation_v3_r1 import pack
    if role == UID_ROLE:
        return wire._wire_uid_data(text, response, scope, remaining_bytes)
    if role not in (OPEN_ROLE, HISTORY_ROLE, FUNDING_ROLE, ORDER_ID_ROLE, ORDER_CLIENT_ROLE):
        raise ValueError('closed inventory response role required')
    parsed, scalars, raw_hashes, body_sha = wire._strict_http_json_data(text, remaining_bytes)
    if (_raw(parsed, wire.MAX_BODY) != _raw(response, wire.MAX_BODY)
            or type(parsed) is not dict or parsed.get('success') is not True
            or wire._integer(parsed.get('code')) != 0):
        raise ValueError('actual successful inventory HTTP/SDK response differs')
    data = parsed.get('data')
    if role in (ORDER_ID_ROLE,ORDER_CLIENT_ROLE):
        projected=[_inventory_order_member_data(data,scalars,raw_hashes,role,params)]
        meta=dict(kind='native_single_order_object_v1',current_page=1,page_size=None,total_count=1,total_pages=1)
        result=dict(schema=1,kind='actual_account_inventory_wire_page_v1',role=role,
            credential_scope_sha256=scope['account_scope'],request_sha256=digest(params),metadata=meta,rows=projected,
            http_text_sha256=body_sha,http_text_bytes=len(text.encode('utf8')),
            sdk_response_sha256=hashlib.sha256(_raw(response,wire.MAX_BODY)).hexdigest(),
            server_snapshot_atomicity_verified=False,historical_retention_verified=False,
            financial_authority=False,original_commit_ack_verified=False)
        canonical(result,wire.MAX_BODY)
        return result
    if role == OPEN_ROLE:
        if type(data) is not list:
            raise ValueError('original unpaged OPEN account array required')
        meta = dict(kind='documented_unpaged_open_array_v1', current_page=1,
                    page_size=None, total_count=len(data), total_pages=1)
        rows = data
    elif role == HISTORY_ROLE and type(data) is list:
        # This exact shape is returned by the pinned CCXT 4.5.64 endpoint and
        # already has a closed protocol in the original activity collector.
        # A second complete pass must reproduce every page and native PID.
        if len(data)>params['page_size']:
            raise ValueError('actual history array exceeds requested page size')
        meta = dict(kind='native_array_short_page_v1', current_page=params['page_num'],
                    page_size=params['page_size'], total_count=None, total_pages=None,
                    observed_terminal=len(data)<params['page_size'])
        rows = data
    else:
        if type(data) is not dict or type(data.get('resultList')) is not list:
            raise ValueError('actual inventory pagination counts unavailable')
        page = wire._integer(data.get('currentPage'), True)
        size = wire._integer(data.get('pageSize'), True)
        count = wire._integer(data.get('totalCount'))
        pages = wire._integer(data.get('totalPage'))
        wanted_pages = (count + size - 1) // size
        rows = data['resultList']
        if (page != params['page_num'] or size != params['page_size'] or size > 100
                or pages not in ((0, 1) if count == 0 else (wanted_pages,))
                or page > max(1, pages)
                or len(rows) != max(0, min(size, count - (page - 1) * size))):
            raise ValueError('actual inventory pagination count/page conflicts')
        meta = dict(kind='original_inventory_counted_pages_v1', current_page=page,
                    page_size=size, total_count=count, total_pages=pages)
    if role==HISTORY_ROLE:
        # The documentation does not specify whether time filters refer to
        # createTime or updateTime. The supported request therefore omits both,
        # instead of accidentally excluding a pre-baseline PID closed later.
        meta['time_filter_kind']='unfiltered_retained_history'
    projected = []
    seen = set()
    for index, row in enumerate(rows):
        if type(row) is not dict:
            raise ValueError('native inventory row object required')
        symbol = _text(row.get('symbol'))
        side = wire._integer(row.get('positionType'), True)
        if side not in (1, 2):
            raise ValueError('actual native long/short position type required')
        if role == FUNDING_ROLE:
            event = str(wire._integer(row.get('id'), True))
            settle = wire._integer(row.get('settleTime'), True)
            if not params['start_time'] <= settle <= params['end_time']:
                raise ValueError('native account funding row outside actual requested window')
            funding = wire._decimal_fraction(row.get('funding'))
            scalar = scalars.get((index, 'funding'))
            if scalar is None:
                raise ValueError('native funding scalar lexeme unavailable')
            pid = None if 'positionId' not in row else str(wire._integer(row['positionId'], True))
            item = dict(kind='unallocated_native_account_funding_row_v1', event_id=event,
                native_symbol=symbol, position_type=side, native_position_id=pid,
                settle_time_ms=settle, native_funding_exact=pack(funding), signed_cost_exact=pack(-funding),
                funding_json_kind=scalar[0], funding_json_token=scalar[1])
            key = event
        else:
            pid = str(wire._integer(row.get('positionId'), True))
            state = wire._integer(row.get('state'), True)
            hold, closed = wire._decimal_fraction(row.get('holdVol')), wire._decimal_fraction(row.get('closeVol'))
            created = wire._integer(row.get('createTime'), True)
            updated = wire._integer(row.get('updateTime'), True)
            if (state not in (1, 2, 3) or hold < 0 or closed < 0 or updated < created
                    or role == OPEN_ROLE and state not in (1, 2)):
                raise ValueError('native position inventory lifetime/quantity conflicts')
            item = dict(kind='native_position_inventory_row_v1', position_id=pid,
                native_symbol=symbol, position_type=side, state=state,
                hold_contracts_exact=pack(hold), close_contracts_exact=pack(closed),
                created_ms=created, updated_ms=updated,
                position_drop=row.get('positionDrop'))
            if item['position_drop'] is not None and type(item['position_drop']) is not bool:
                raise ValueError('native airdrop indicator type differs')
            key = pid
        if key in seen:
            raise ValueError('actual inventory page repeats native identity')
        seen.add(key)
        item['native_row_sha256'] = digest(row)
        item['semantic_sha256'] = digest({k:v for k,v in item.items() if k!='native_row_sha256'})
        projected.append(item)
    result = dict(schema=1, kind='actual_account_inventory_wire_page_v1', role=role,
        credential_scope_sha256=scope['account_scope'], request_sha256=digest(params),
        metadata=meta, rows=projected, http_text_sha256=body_sha,
        http_text_bytes=len(text.encode('utf8')), sdk_response_sha256=hashlib.sha256(_raw(response, wire.MAX_BODY)).hexdigest(),
        server_snapshot_atomicity_verified=False, historical_retention_verified=False,
        financial_authority=False, original_commit_ack_verified=False)
    canonical(result, wire.MAX_BODY)
    return result


def collect_actual_day_inventory_page(host, *, cursor):
    """One original reserved SDK call and durable observation per worker turn."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_worker import require_current_worker_request
    from trading.futrend_cash_sources import _require_idle_thread_database
    from trading.native_training_qualification import _origin
    from trading import funding_wire_cash_source_v1 as wire_owner
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.position_funding import _allowed
    from bot_utils.api_budget import try_consume_api_call, record_api_error
    from core.clock import availability_time_interval_ms
    dependencies=(
        ('trading.futrend_cash_worker','require_current_worker_request',require_current_worker_request),
        ('trading.futrend_cash_sources','_require_idle_thread_database',_require_idle_thread_database),
        ('trading.futures_reduce_fill_ledger','runtime_scope',runtime_scope),
        ('trading.position_funding','_allowed',_allowed),
        ('bot_utils.api_budget','try_consume_api_call',try_consume_api_call),
        ('bot_utils.api_budget','record_api_error',record_api_error),
        ('core.clock','availability_time_interval_ms',availability_time_interval_ms),
        ('core.futrend_day_inventory_sql_v1','read_prepared_inventory_cursor_data',inventory.read_prepared_inventory_cursor_data),
        ('core.futrend_day_inventory_sql_v1','append_actual_inventory_observation_db',inventory.append_actual_inventory_observation_db),
        ('core.futrend_day_inventory_sql_v1','validate_inventory_clock_data',inventory.validate_inventory_clock_data))
    proofs=[]
    for module,name,actual in dependencies:
        function,proof=_origin(module,name)
        if function is not actual or not proof.matches(function):
            raise ValueError('actual inventory request/clock/budget owner differs')
        proofs.append((function,proof))
    prepared = inventory.read_prepared_inventory_cursor_data(cursor, host)
    scope, identity, binding = prepared['scope'], prepared['identity'], prepared['binding']
    if runtime_scope(host) != scope:
        raise ValueError('actual inventory worker scope changed')
    request, request_proof = _origin('ccxt.base.exchange', 'Exchange.request')
    role, params = prepared['role'], prepared['params']
    order_role=role in (ORDER_ID_ROLE,ORDER_CLIENT_ROLE)
    unavailable_order=None
    if order_role:
        unavailable_order,unavailable_proof=_origin('core.futrend_day_inventory_sql_v1','record_unavailable_inventory_order_db')
        if unavailable_order is not inventory.record_unavailable_inventory_order_db or not unavailable_proof.matches(unavailable_order):
            raise ValueError('actual unavailable native-order observation owner differs')
        proofs.append((unavailable_order,unavailable_proof))
    uid = role == UID_ROLE
    args = (dict(ROUTES)[role], ['spot' if uid else 'contract', 'private'], 'GET', params)
    kwargs = {'config': {'cost': 1 if uid else 2}}

    def leaf(role, target, args, kwargs):
        require_current_worker_request(host, binding)
        _require_idle_thread_database()
        validate_inventory_request_data(role, target, args, kwargs, binding.client)
        if target.__func__ is not request or not request_proof.matches(request):
            raise ValueError('actual inventory SDK request owner changed')
        if host._shutdown_event.is_set():
            return None
        for function,proof in proofs:
            if not proof.matches(function):raise ValueError('actual inventory pre-RPC source changed')
        reservation = try_consume_api_call('futrend_day_inventory_read', critical=False, return_reservation=True)
        if not _allowed(reservation):
            return None
        before = availability_time_interval_ms()
        inventory.validate_inventory_clock_data(before)
        phase = cleanup = witness = None
        primary = request_error = None
        rpc_started=False;wire_observation_ready=False;cleanup_confirmed=False
        try:
            phase = wire_owner.funding_wire_read_phase(host, binding, role, target, args, kwargs,
                remaining_bytes=wire_owner.MAX_BODY)
            cleanup = next(phase)
            rpc_started=True  # Original SDK invocation; no network attempt is asserted.
            try:
                response = target(*args, **kwargs)
            except Exception as request_failure:
                request_error=request_failure
                raise
            try:
                phase.send(response)
            except StopIteration as done:
                witness = done.value
            if witness is None:
                raise ValueError('actual inventory wire phase did not finish')
            wire_data = wire_owner.decode_actual_wire_page_data(witness, host, binding)
            wire_observation_ready=True
            after = availability_time_interval_ms()
            inventory.validate_inventory_clock_data(after)
            require_current_worker_request(host, binding)
            _require_idle_thread_database()
            if not request_proof.matches(request) or runtime_scope(host) != scope:
                raise ValueError('actual inventory source/credential changed after request')
            for function,proof in proofs:
                if not proof.matches(function):raise ValueError('actual inventory post-RPC source changed')
            return inventory.append_actual_inventory_observation_db(cursor, witness, wire_data,
                clock_before=before, clock_after=after)
        except BaseException as error:
            primary = error
            try:record_api_error('futrend_day_inventory_read', reservation)
            except BaseException as failure:
                try:BaseException.add_note(error, 'Inventory error attribution: '+type(failure).__name__)
                except BaseException:pass
            if not (order_role and request_error is error and rpc_started
                    and not wire_observation_ready and isinstance(error,Exception)):
                raise
        finally:
            failures = []
            try:
                if phase is not None:phase.close()
            except BaseException as failure:failures.append(failure)
            try:
                if cleanup is not None:
                    getter, setter, previous, ident, thread = cleanup
                    if ident() != thread:raise ValueError('actual inventory cleanup thread changed')
                    setter(previous)
            except BaseException as failure:failures.append(failure)
            # The genuine wire token holds the actual leaf/collector frames.
            # It is consumed above, never stored as an inventory authority bit.
            witness=None;phase=None;cleanup=None
            cleanup_confirmed=not failures
            if failures:
                if primary is None:raise failures[0]
                for failure in failures:
                    try:BaseException.add_note(primary, 'Inventory phase cleanup: '+type(failure).__name__)
                    except BaseException:pass

        # Only the exception escaping the actual Original-SDK request call can
        # become Unknown DATA. It proves no network attempt. Later phase.send,
        # decode, guard, clock and SQL failures remain their original errors.
        if primary is not None:
            if (request_error is not primary or not rpc_started or wire_observation_ready
                    or not cleanup_confirmed):raise primary
            try:
                require_current_worker_request(host,binding)
                _require_idle_thread_database()
                if runtime_scope(host)!=scope or not request_proof.matches(request):
                    raise ValueError('actual unavailable order credential/source changed')
                for function,proof in proofs:
                    if not proof.matches(function):raise ValueError('actual unavailable order source owner changed')
                return unavailable_order(cursor,error_type=type(primary).__name__)
            except BaseException as failure:
                try:BaseException.add_note(primary,'Unavailable order observation: '+type(failure).__name__)
                except BaseException:pass
                raise primary

    return leaf(role, binding.client.request, args, kwargs)
