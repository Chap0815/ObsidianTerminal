"""Read qualified FUTREND economic DAY and operator pause on one SQL snapshot."""
from datetime import datetime, timezone
import math
import sqlite3
import hashlib
import json


def read_actual_coverage_lag_policy_db(conn,scope):
    """Read an explicit original bot_params value on the actual risk snapshot.

    Nothing creates a setting, infers a polling-derived TTL or treats a cached
    default as an operator decision. Existing set_param remains the sole writer.
    """
    from trading.futrend_cash_batch_plan import canonical
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual coverage-policy SQL snapshot required')
    name='futrend_day_coverage_lag_policy_v1'
    size=conn.execute('SELECT typeof(param_value),length(CAST(param_value AS BLOB)) FROM main.bot_params '
        'WHERE bot_name=? AND param_name=?',('FUTREND',name)).fetchone()
    if size is None:return None
    if size[0]!='text' or not 0<size[1]<=4096:
        raise ValueError('actual explicit coverage policy exceeds closed bounds')
    row=conn.execute('SELECT id,param_value,updated_at FROM main.bot_params WHERE bot_name=? AND param_name=?',
        ('FUTREND',name)).fetchone()
    policy=json.loads(row[1])
    if (type(policy) is not dict or set(policy)!={'schema','kind','scope','max_coverage_lag_ms'}
            or type(policy['schema']) is not int or policy['schema']!=1
            or policy['kind']!='explicit_futrend_day_coverage_lag_policy_v1'
            or policy['scope']!=scope or type(policy['max_coverage_lag_ms']) is not int
            or not 0<policy['max_coverage_lag_ms']<2**63
            or type(row[0]) is not int or row[0]<=0 or type(row[2]) is not str or not row[2]):
        raise ValueError('actual scope-bound coverage lag policy differs')
    body=canonical(policy,4096)
    return dict(schema=1,kind='actual_original_bot_param_coverage_policy_v1',policy=policy,
        source=dict(table='main.bot_params',row_id=row[0],bot_name='FUTREND',param_name=name,
                    value_sha256=hashlib.sha256(row[1].encode('utf8')).hexdigest(),updated_at=row[2]),
        policy_sha256=hashlib.sha256(body).hexdigest())


def qualify_coverage_lag_data(actual,policy,clock):
    """Positive eligibility from real economic cutoff, PIT and explicit TTL."""
    reasons=list(actual['pending_reasons'])
    if policy is None:reasons.append('explicit_coverage_lag_policy_missing')
    if clock is None:reasons.append('actual_risk_clock_unavailable')
    snapshot=actual['snapshot']
    if (type(snapshot) is not dict or snapshot.get('kind')!='actual_futrend_day_coverage_snapshot_v1'
            or type(snapshot.get('schema')) is not int or snapshot['schema']!=1):
        raise ValueError('actual versioned DAY economic coverage snapshot required')
    cutoff=snapshot['covered_until_ms'];lag=None
    if actual['qualified']:
        if type(cutoff) is not int or cutoff<=0 or type(actual['available_by_ms']) is not int:
            raise ValueError('actual economic coverage/PIT timestamp required')
        if clock is not None:
            if actual['available_by_ms']>clock[0]:reasons.append('day_not_available_at_risk_snapshot')
            if cutoff>clock[0]:reasons.append('economic_coverage_cutoff_after_risk_snapshot')
            lag=max(0,clock[1]-cutoff)
            if policy is not None and lag>policy['policy']['max_coverage_lag_ms']:
                reasons.append('economic_coverage_lag_exceeds_explicit_policy')
    return dict(schema=1,kind='actual_futrend_coverage_lag_decision_v1',
        eligible=actual['qualified'] and policy is not None and clock is not None and not reasons,
        economic_qualified=actual['qualified'],covered_until_ms=cutoff,
        available_by_ms=actual['available_by_ms'],observed_clock=None if clock is None else list(clock),
        maximum_coverage_lag_ms=None if policy is None else policy['policy']['max_coverage_lag_ms'],
        actual_coverage_lag_ms=lag,policy_source=policy,pending_reasons=sorted(set(reasons)))


def read_actual_futrend_risk_day(host, *, _no_send_admission=None):
    from core import database
    from core.futrend_cash_day_v4 import read_actual_futrend_day_v4
    from core.clock import availability_time_interval_ms
    from core import futrend_cash_publication_sql_v1 as publication
    from trading.native_training_qualification import _origin
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.funding_allocation_v3_r1 import rational
    if (getattr(host, 'BOT_NAME', None) != 'FUTREND'
            or getattr(host, 'simulation', None) is not False):
        raise ValueError('actual FUTREND LIVE host required')
    scope = runtime_scope(host)
    if scope['venue'] != 'mexc' or scope['mode'] != 'LIVE' or scope['bot'] != 'FUTREND':
        raise ValueError('actual FUTREND LIVE MEXC scope required')
    day = database.get_local_today_str()
    conn = database.get_connection()
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('idle original risk connection required')
    bindings=tuple(_origin(module,name) for module,name in (
        ('core.futrend_cash_day_v4','read_actual_futrend_day_v4'),
        ('core.clock','availability_time_interval_ms'),
        (__name__,'read_actual_coverage_lag_policy_db'),(__name__,'qualify_coverage_lag_data'),
        ('core.database','local_day_utc_bounds'),
        ('core.database','_retire_failed_native_publication_connection_db'),
        ('core.database','_close_failed_connection_init')))
    bounds_reader = bindings[4][0]
    if (bindings[0][0] is not read_actual_futrend_day_v4 or bindings[1][0] is not availability_time_interval_ms
            or bounds_reader is not database.local_day_utc_bounds):
        raise ValueError('actual risk DAY/clock/calendar source differs')
    for function,proof in bindings:
        if not proof.matches(function):raise ValueError('actual risk source PRE changed')
    policy_reader=bindings[2][0];policy_decider=bindings[3][0]
    retirement=tuple((function,function.__code__,function.__globals__,function.__name__) for function,proof in bindings[5:])
    temporary=publication._verify_temporary_sql_profile_db(conn)
    clock=availability_time_interval_ms()
    if clock is not None:
        if (type(clock) not in (tuple,list) or len(clock)!=2
                or any(type(v) is not int for v in clock) or not 0<clock[0]<=clock[1]<2**63):
            raise ValueError('actual risk clock interval differs')
        start_ms, end_ms = (
            int(datetime.fromisoformat(bound).replace(tzinfo=timezone.utc).timestamp()) * 1000
            for bound in bounds_reader(day)
        )
        if not start_ms <= clock[0] <= clock[1] < end_ms:
            raise ValueError('risk clock outside selected local economic day')
    primary=None;cleanup_clear=True
    try:
        conn.execute('BEGIN')
        # This first real read fixes the same SQLite snapshot used by DAY.
        current = conn.execute('SELECT is_paused FROM main.daily_pnl WHERE bot_name=? AND trade_date=?',
                               ('FUTREND', day)).fetchone()
        if current is not None and (type(current[0]) is not int or current[0] not in (0, 1)):
            raise ValueError('actual operator pause differs')
        paused = current is not None and current[0] == 1
        future = conn.execute('SELECT 1 FROM main.daily_pnl WHERE bot_name=? AND trade_date>? '
                              'AND is_paused=1 LIMIT 1', ('FUTREND', day)).fetchone()
        policy=policy_reader(conn,scope)
        actual = read_actual_futrend_day_v4(scope, day, connection=conn,as_of_ms=None if clock is None else clock[0],require_current=True,
            **({'_no_send_admission': _no_send_admission} if _no_send_admission is not None else {}))
        fields = {'schema','kind','scope','day','qualified','profit_exact','profit_usdt',
                  'trade_count','available_by_ms','snapshot','pending_reasons','source_refs',
                  'position_count','positions_qualified','position_pending_reasons'}
        if (type(actual) is not dict or set(actual) != fields
                or type(actual['schema']) is not int or actual['schema'] != 4
                or actual['kind'] != 'actual_futrend_day_v4'
                or actual['scope'] != scope or actual['day'] != day
                or type(actual['qualified']) is not bool):
            raise ValueError('closed actual DAY result required')
        if (type(actual['positions_qualified']) is not bool or type(actual['position_pending_reasons']) is not list
                or actual['positions_qualified'] and (type(actual['position_count']) is not int
                    or actual['position_count']<0 or actual['position_pending_reasons'])
                or not actual['positions_qualified'] and (actual['position_count'] is not None
                    or not actual['position_pending_reasons'])):
            raise ValueError('closed separate scoped position count required')
        if actual['qualified']:
            value = actual['profit_usdt']
            if (type(value) is not float or not math.isfinite(value)
                    or float(rational(actual['profit_exact'])).hex() != value.hex()
                    or type(actual['trade_count']) is not int or actual['trade_count'] < 0
                    or type(actual['available_by_ms']) is not int or actual['available_by_ms'] <= 0
                    or actual['pending_reasons'] != []):
                raise ValueError('qualified actual DAY amount differs')
        elif any(actual[key] is not None for key in ('profit_exact','profit_usdt','trade_count')):
            raise ValueError('unknown DAY cannot contain amounts')
        if database.get_local_today_str() != day:
            raise ValueError('local calendar changed during risk read')
        if conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary:
            raise ValueError('actual risk temporary schema changed')
        conn.commit()
        decision=policy_decider(actual,policy,clock)
        return dict(schema=2,kind='actual_futrend_risk_day_snapshot_v2',qualified=decision['eligible'],
                    total_profit=actual['profit_usdt'] if decision['eligible'] else None,
                    trade_count=actual['trade_count'] if decision['eligible'] else None,
                    is_paused=int(paused or future is not None),coverage_lag=decision,
                    available_by_ms=actual['available_by_ms'], pending_reasons=decision['pending_reasons'])
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            publication._add_native_cleanup_note(error,'Actual risk rollback failure: '+type(failure).__name__)
            try:
                if any(getattr(database,name,None) is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
                        or fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                        for fn,code,namespace,name in retirement):
                    raise ValueError('actual risk failed-connection owner changed')
                cleanup_clear=retirement[0][0](conn,error) is True
            except BaseException as cleanup:
                cleanup_clear=False
                publication._add_native_cleanup_note(error,'Actual risk retirement failure: '+type(cleanup).__name__)
        raise
    finally:
        try:
            if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('actual risk cleanup unconfirmed; source POST skipped')
            for function,proof in bindings:
                if not proof.matches(function):raise ValueError('actual risk policy/DAY source changed')
        except BaseException as failure:
            if primary is None:raise
            publication._add_native_cleanup_note(primary,'Actual risk cleanup failure: '+type(failure).__name__)


def _decode_coverage_lag_setup(value):
    """Closed configuration DATA, not a DAY, native UID or account grant."""
    if type(value) is not str or not 0 < len(value) <= 1024:
        raise ValueError('explicit bounded policy setup text required')
    def unique(items):
        result = {}
        for key, item in items:
            if key in result:
                raise ValueError('duplicate policy setup key')
            result[key] = item
        return result
    data = json.loads(value, object_pairs_hook=unique)
    if (type(data) is not dict or set(data) != {'schema', 'kind', 'scope', 'max_coverage_lag_ms', 'decision_id'}
            or type(data['schema']) is not int or data['schema'] != 2
            or type(data['kind']) is not str or data['kind'] != 'explicit_futrend_day_coverage_lag_setup_v2'
            or type(data['decision_id']) is not str or len(data['decision_id']) != 32
            or any(c not in '0123456789abcdef' for c in data['decision_id'])
            or type(data['max_coverage_lag_ms']) is not int
            or not 0 < data['max_coverage_lag_ms'] < 2**63):
        raise ValueError('explicit policy setup shape differs')
    scope = data['scope']
    if (type(scope) is not dict or set(scope) != {'bot', 'mode', 'venue', 'account_scope'}
            or any(type(scope[name]) is not str for name in scope)
            or scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE'
            or not 0 < len(scope['venue']) <= 32 or scope['venue'] != scope['venue'].strip()
            or any(ord(c) < 32 or ord(c) == 127 for c in scope['venue'])
            or len(scope['account_scope']) != 64
            or any(c not in '0123456789abcdef' for c in scope['account_scope'])):
        raise ValueError('explicit policy setup credential domain differs')
    return data


def prepare_explicit_coverage_lag_setup(seconds_text, scope):
    """Serialize only an entered whole-second choice and its selected domain."""
    if (type(seconds_text) is not str or not 1 <= len(seconds_text) <= 16
            or any(c not in '0123456789' for c in seconds_text)
            or seconds_text.startswith('0')):
        raise ValueError('positive whole seconds required')
    import uuid
    # A new explicit operator action, not a native UID or financial ACK.
    data = dict(schema=2, kind='explicit_futrend_day_coverage_lag_setup_v2',
        decision_id=uuid.uuid4().hex, scope=scope, max_coverage_lag_ms=int(seconds_text)*1000)
    value = json.dumps(data, sort_keys=True, separators=(',', ':'), allow_nan=False)
    _decode_coverage_lag_setup(value)
    return value


def apply_explicit_coverage_lag_setup(host):
    """Apply only explicit startup DATA after connection, without auto-rebinding.

    A consumed operator decision never reapplies after later policy changes.
    A new deliberate action has a fresh ID, even for the same chosen value.
    Matching policy is not rewritten; only consumption metadata is committed.
    Missing setup does no SQL I/O; risk eligibility remains the original reader's job.
    """
    if host.BOT_NAME != 'FUTREND' or host.simulation is not False:
        return 'not_applicable'
    if type(host.cfg) is not dict:
        raise ValueError('original startup configuration required')
    value = host.cfg.get('DAY_COVERAGE_POLICY_SETUP')
    if value is None:
        return 'no_setup_decision'
    from core import database
    from core import futrend_cash_publication_sql_v1 as publication
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.native_training_qualification import _origin
    specs = ((__name__, '_decode_coverage_lag_setup', _decode_coverage_lag_setup),
        ('trading.futures_reduce_fill_ledger', 'runtime_scope', runtime_scope),
        ('core.database', 'get_connection', database.get_connection),
        ('core.database', 'set_param', database.set_param),
        ('core.database', '_utcnow_str', database._utcnow_str),
        (__name__, 'read_actual_coverage_lag_policy_db', read_actual_coverage_lag_policy_db),
        ('core.database', '_retire_failed_native_publication_connection_db',
            database._retire_failed_native_publication_connection_db),
        ('core.database', '_close_failed_connection_init', database._close_failed_connection_init))
    held = []
    for module, name, actual in specs:
        original, proof = _origin(module, name)
        if actual is not original or not proof.matches(original):
            raise ValueError('original policy setup source differs')
        held.append((module, name, original, proof))
    retirement = tuple((original, original.__code__, original.__globals__, name)
                       for _, name, original, _ in held[-2:])
    def current():
        import sys
        for module, name, original, proof in held:
            if getattr(sys.modules[module], name) is not original or not proof.matches(original):
                raise ValueError('original policy setup source changed')
        if host.BOT_NAME != 'FUTREND' or host.simulation is not False or runtime_scope(host) != scope:
            raise ValueError('connected policy setup domain changed')
    decision = _decode_coverage_lag_setup(value)
    scope = runtime_scope(host)
    if scope != decision['scope']:
        return 'setup_scope_mismatch'
    policy = dict(schema=1, kind='explicit_futrend_day_coverage_lag_policy_v1',
        scope=scope, max_coverage_lag_ms=decision['max_coverage_lag_ms'])
    encoded = json.dumps(policy, sort_keys=True, separators=(',', ':'), allow_nan=False)
    decision_raw = json.dumps(decision, sort_keys=True, separators=(',', ':'), allow_nan=False)
    marker_key = 'futrend_cov_setup_consumed_' + decision['decision_id']
    marker = json.dumps(dict(schema=1, kind='consumed_coverage_lag_setup_v1',
        decision_sha256=hashlib.sha256(decision_raw.encode('utf8')).hexdigest()),
        sort_keys=True, separators=(',', ':'), allow_nan=False)
    conn = database.get_connection()
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('idle policy setup connection required')
    try:
        conn.execute('BEGIN IMMEDIATE')
        current()
        size = conn.execute('SELECT typeof(param_value),length(CAST(param_value AS BLOB)) '
            'FROM main.bot_params WHERE bot_name=? AND param_name=?', ('FUTREND', marker_key)).fetchone()
        if size is not None:
            if size[0] != 'text' or not 0 < size[1] <= 512:
                raise ValueError('operator setup consumption metadata differs')
            stored = conn.execute('SELECT param_value FROM main.bot_params '
                'WHERE bot_name=? AND param_name=?', ('FUTREND', marker_key)).fetchone()
            if stored is None or type(stored[0]) is not str or stored[0] != marker:
                raise ValueError('operator setup decision identity differs')
            current(); conn.commit(); current()
            return 'setup_already_consumed'
        try:
            old = read_actual_coverage_lag_policy_db(conn, scope)
        except (ValueError, TypeError):
            # Explicit approval can repair a malformed/different-domain record.
            # A missing or mismatching approval never reaches this transaction.
            old = None
        current()
        # Stage operator metadata BEFORE the original policy setter's commit.
        # One SQLite transaction commits both, or rolls both back. The marker
        # contains no policy value, native UID, read witness or financial ACK.
        conn.execute('INSERT INTO main.bot_params '
            '(bot_name,param_name,param_value,updated_at,reason) VALUES(?,?,?,?,?)',
            ('FUTREND', marker_key, marker, database._utcnow_str(),
             'Consumed explicit GUI coverage policy setup'))
        if old is not None and old['policy'] == policy:
            current(); conn.commit(); current()
            return 'policy_unchanged'
        current()
        database.set_param('FUTREND', 'futrend_day_coverage_lag_policy_v1', encoded,
            'Explicit GUI coverage-lag decision for connected credential domain')
        if conn.in_transaction:
            raise ValueError('policy setup commit unconfirmed')
        current()
        return 'policy_saved'
    except BaseException as primary:
        try:
            if conn.in_transaction:
                conn.rollback()
        except BaseException as failure:
            publication._add_native_cleanup_note(
                primary, 'Actual policy setup rollback failure: ' + type(failure).__name__,
            )
            try:
                if any(getattr(database, name, None) is not fn or fn.__code__ is not code
                        or fn.__globals__ is not namespace or fn.__defaults__ is not None
                        or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                        for fn, code, namespace, name in retirement):
                    raise ValueError('actual policy setup failed-connection owner changed')
                retirement[0][0](conn, primary)
            except BaseException as cleanup:
                publication._add_native_cleanup_note(
                    primary, 'Actual policy setup retirement failure: ' + type(cleanup).__name__,
                )
        raise
