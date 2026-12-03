"""Original PREPARED episode provenance; no PID, UID, coverage or ACK grant."""
from copy import deepcopy
import sqlite3
import hashlib
import json
import sys
import threading
from types import CodeType, FunctionType, ModuleType

TABLE = 'futrend_episode_intents_v1'


def schema_statements_v1():
    """Additive schema objects for the genuine administrative migration owner."""
    return (
        "CREATE TABLE futrend_episode_intents_v1 (intent_id TEXT PRIMARY KEY NOT NULL REFERENCES order_intents(intent_id), scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64), scope_body BLOB NOT NULL CHECK(typeof(scope_body)='blob' AND length(scope_body)<=4096), symbol TEXT NOT NULL, client_order_id TEXT NOT NULL, created_at TEXT NOT NULL)",
        'CREATE INDEX idx_futrend_episode_intent_scope_v1 ON futrend_episode_intents_v1(scope_sha256,intent_id)',
        "CREATE TRIGGER futrend_episode_intents_v1_no_update BEFORE UPDATE ON futrend_episode_intents_v1 BEGIN SELECT RAISE(ABORT,'immutable original episode intent'); END",
        "CREATE TRIGGER futrend_episode_intents_v1_no_delete BEFORE DELETE ON futrend_episode_intents_v1 BEGIN SELECT RAISE(ABORT,'immutable original episode intent'); END",
        "CREATE TRIGGER futrend_episode_intents_v1_no_replace BEFORE INSERT ON futrend_episode_intents_v1 WHEN EXISTS(SELECT 1 FROM futrend_episode_intents_v1 WHERE intent_id=NEW.intent_id) BEGIN SELECT RAISE(ABORT,'original episode intent replacement prohibited'); END",
    )


def _scope_bytes(scope):
    if (type(scope) is not dict or set(scope) != {'bot','mode','venue','account_scope'}
            or any(type(scope[k]) is not str for k in scope)
            or (scope['bot'],scope['mode'],scope['venue']) != ('FUTREND','LIVE','mexc')):
        raise ValueError('actual FUTREND LIVE MEXC scope required')
    account=scope['account_scope']
    if len(account)!=64 or any(c not in '0123456789abcdef' for c in account):
        raise ValueError('actual bounded lowercase scope hash required')
    return json.dumps(scope,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode('utf8')


def _text(value,maximum):
    if (type(value) is not str or not 1<=len(value)<=maximum or value!=value.strip()
            or any(ord(c)<32 or ord(c)==127 for c in value)):
        raise ValueError('bounded original entry token required')
    return value


def _schema_inventory(conn,additional_objects=0):
    if type(additional_objects) is not int or additional_objects not in (0,3):
        raise ValueError('closed exact episode DAY object count required')
    names=('futrend_episode_intents_v1','idx_futrend_episode_intent_scope_v1',
        'futrend_episode_intents_v1_no_update','futrend_episode_intents_v1_no_delete',
        'futrend_episode_intents_v1_no_replace')
    return tuple(tuple(row) for row in conn.execute(
        "SELECT type,name,tbl_name,CASE WHEN sql IS NULL OR length(CAST(sql AS BLOB))<=65536 THEN sql END "
        "FROM main.sqlite_master WHERE tbl_name=? OR name IN (?,?,?,?,?) ORDER BY type,name LIMIT ?",
        (TABLE,)+names+(len(_expected_schema_inventory())+additional_objects+1,)).fetchall())


def _expected_schema_inventory():
    ddl=schema_statements_v1()
    return tuple(sorted((
        ('table',TABLE,TABLE,ddl[0]),
        ('index','sqlite_autoindex_futrend_episode_intents_v1_1',TABLE,None),
        ('index','idx_futrend_episode_intent_scope_v1',TABLE,ddl[1]),
        ('trigger','futrend_episode_intents_v1_no_update',TABLE,ddl[2]),
        ('trigger','futrend_episode_intents_v1_no_delete',TABLE,ddl[3]),
        ('trigger','futrend_episode_intents_v1_no_replace',TABLE,ddl[4]))))


def verify_episode_schema_v1(conn):
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0] != 1):
        raise ValueError('exact original episode schema snapshot required')
    from core import futrend_cash_day_v4 as day
    from trading.native_training_qualification import _origin
    reader,proof=_origin('core.futrend_cash_day_v4','verified_day_schema_extensions_db')
    if reader is not day.verified_day_schema_extensions_db or not proof.matches(reader):
        raise ValueError('actual episode DAY extension owner differs')
    cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
        conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    extensions=reader(conn,TABLE)
    expected={('trigger','futrend_day_dirty_'+TABLE+'_'+operation+'_v1',TABLE)
        for operation in ('insert','update','delete')}
    if (type(extensions) is not tuple or extensions and
            (len(extensions)!=3 or any(type(row) is not tuple or len(row)!=4 or type(row[3]) is not str for row in extensions)
             or {row[:3] for row in extensions}!=expected)):
        raise ValueError('actual exact episode DAY trigger identities differ')
    if _schema_inventory(conn,additional_objects=len(extensions))!=tuple(sorted(_expected_schema_inventory()+extensions)):
        raise ValueError('exact original episode schema unavailable or differs')
    shadow=conn.execute("SELECT 1 FROM temp.sqlite_master WHERE name COLLATE NOCASE IN (?,?) "
        "OR (type='trigger' AND tbl_name COLLATE NOCASE IN (?,?)) LIMIT 1",
        ('order_intents','futrend_episode_intents_v1')*2).fetchone()
    if shadow is not None:
        raise ValueError('original FUTREND episode rejects shadowed TEMP owner objects')
    if (reader is not day.verified_day_schema_extensions_db or not proof.matches(reader)
            or cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
                conn.execute('PRAGMA temp.schema_version').fetchone()[0])):
        raise ValueError('actual episode DAY schema/source changed')
    return True


def ensure_episode_schema_v1(conn):
    """Original init migration transaction only; reject partial/foreign objects."""
    from core import database
    frame=sys._getframe(1)
    if (frame.f_code is not database._run_migrations.__code__
            or frame.f_globals is not database._run_migrations.__globals__
            or frame.f_locals.get('conn') is not conn or type(conn) is not sqlite3.Connection
            or not conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual original administrative migration frame required')
    # This bounded query decides presence only. The single complete verifier
    # below owns the exact original inventory plus qualified DAY side objects.
    actual=_schema_inventory(conn)
    if not actual:
        from core import futrend_cash_day_v4 as day
        from trading.native_training_qualification import _origin
        reader,proof=_origin('core.futrend_cash_day_v4','verified_day_schema_extensions_db')
        if reader is not day.verified_day_schema_extensions_db or not proof.matches(reader):
            raise ValueError('actual episode creation DAY owner differs')
        cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
        # A recorded or partial DAY installation cannot recreate a lost episode
        # owner. Its original verifier must establish genuine pre-DAY absence.
        if reader(conn,TABLE)!=():
            raise ValueError('missing original episode owner under actual DAY schema')
        if (reader is not day.verified_day_schema_extensions_db or not proof.matches(reader)
                or cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
                    conn.execute('PRAGMA temp.schema_version').fetchone()[0])):
            raise ValueError('actual episode creation DAY schema/source changed')
        for statement in schema_statements_v1(): conn.execute(statement)
    return verify_episode_schema_v1(conn)


class _EpisodePreparation:
    __slots__ = ('thread','host','exchange','scope','scope_raw','scope_sha','entry','symbol','client',
                 'controller','controller_code','controller_globals','controller_frame','turn_owner','owners',
                 'owner_identities','cookie','wrapper_namespace','base','base_namespace','venue_ref','key_ref',
                 'base_property','base_property_getter','base_property_code','journal_class','journal_function')

    def __setattr__(self, name, value):
        raise AttributeError('episode preparation is immutable')


def _pin_value(value):
    kind=type(value)
    if kind in (type(None),bool,int,float,str):
        if kind is str and len(value)>256: raise ValueError('unsupported long original default')
        return kind,value
    if kind is CodeType: return kind,value
    if kind is FunctionType and value.__defaults__ is None and value.__kwdefaults__ is None and value.__closure__ is None:
        return kind,value,value.__code__,value.__globals__
    raise ValueError('unsupported original callable default/closure')


def _same_value(value,pin):
    if type(value) is not pin[0]: return False
    if pin[0] in (type(None),bool,int,float,str): return value==pin[1]
    if pin[0] is CodeType: return value is pin[1]
    return (value is pin[1] and value.__code__ is pin[2] and value.__globals__ is pin[3]
            and value.__defaults__ is None and value.__kwdefaults__ is None and value.__closure__ is None)


def _pin_function(module,name,fn):
    actual=sys.modules.get(module)
    if actual is None or type(fn) is not FunctionType: raise ValueError('actual callable owner required')
    # Nested methods are resolved from the actual class dictionary.
    owner=actual
    parts=name.split('.')
    for part in parts: owner=getattr(owner,part,None)
    if owner is not fn: raise ValueError('actual callable namespace differs')
    defaults,kw,closure=fn.__defaults__,fn.__kwdefaults__,fn.__closure__
    if (defaults is not None and (type(defaults) is not tuple or len(defaults)>8)
            or kw is not None and (type(kw) is not dict or len(kw)>8 or any(type(k) is not str or len(k)>64 for k in kw))
            or closure is not None and (type(closure) is not tuple or len(closure)>8)):
        raise ValueError('unsupported original callable profile')
    return (module,name,actual,fn,fn.__code__,fn.__globals__,defaults,kw,closure,
        () if defaults is None else tuple(_pin_value(v) for v in defaults),
        () if kw is None else tuple((k,_pin_value(v)) for k,v in kw.items()),
        () if closure is None else tuple((c,_pin_value(c.cell_contents)) for c in closure))


def _matches_function(item):
    module,name,actual,fn,code,namespace,defaults,kw,closure,positional,keywords,cells=item
    if sys.modules.get(module) is not actual: return False
    owner=actual
    for part in name.split('.'): owner=getattr(owner,part,None)
    if (owner is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
            or fn.__defaults__ is not defaults or fn.__kwdefaults__ is not kw or fn.__closure__ is not closure): return False
    return ((defaults is None or len(defaults)==len(positional) and all(_same_value(v,p) for v,p in zip(defaults,positional)))
        and (kw is None or len(kw)==len(keywords) and all(k in kw and _same_value(kw[k],p) for k,p in keywords))
        and (closure is None or len(closure)==len(cells) and all(c is old and _same_value(c.cell_contents,p)
            for c,(old,p) in zip(closure,cells))))


def release_actual_episode_intent(prepared):
    if type(prepared) is not _EpisodePreparation or prepared.thread is not threading.current_thread():
        raise ValueError('actual episode owner thread required')
    for key in ('controller_frame','turn_owner','key_ref','scope','scope_raw','host','exchange','base','base_namespace','wrapper_namespace'):
        object.__setattr__(prepared,key,None)


def prepare_actual_episode_intent(host, *, entry_id, symbol, client_order_id, episode_turn_owner):
    """Bind the actual FUTREND controller and its scope before any DB transaction."""
    from core import database, futrend_episode_intent_v1 as episode_owner
    from bot_utils.thread_exchange import ThreadLocalExchange
    from trading import entry_executor, futrend_entry_policy
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.native_training_qualification import _origin
    paths = (('trading.futrend_entry_policy','_run_futrend_open_position'),
             ('trading.entry_executor','execute_entry_order'),
             ('core.database','create_order_intent'),
             ('trading.futures_reduce_fill_ledger','runtime_scope'),
             ('core.futrend_episode_intent_v1','verify_episode_schema_v1'),
             ('core.futrend_episode_intent_v1','prepare_actual_episode_intent'),
             ('core.futrend_episode_intent_v1','preflight_actual_episode_intent'),
             ('core.futrend_episode_intent_v1','insert_actual_episode_intent_db'),
             ('core.futrend_episode_intent_v1','_active'),
             ('core.futrend_episode_intent_v1','schema_statements_v1'),
             ('core.futrend_episode_intent_v1','_schema_inventory'),
             ('core.futrend_episode_intent_v1','_expected_schema_inventory'),
             ('core.futrend_episode_intent_v1','_scope_bytes'),
             ('core.futrend_episode_intent_v1','_text'),
             ('core.futrend_episode_intent_v1','_pin_value'),
             ('core.futrend_episode_intent_v1','_same_value'),
             ('core.futrend_episode_intent_v1','_pin_function'),
             ('core.futrend_episode_intent_v1','_matches_function'),
             ('core.futrend_episode_intent_v1','release_actual_episode_intent'),
             ('trading.entry_executor','_DatabaseJournal.create'),
             ('bot_utils.thread_exchange','ThreadLocalExchange.__init__'),
             ('bot_utils.thread_exchange','ThreadLocalExchange.__getattr__'))
    owners = tuple((module, name, *_origin(module,name)) for module,name in paths)
    controller = owners[0][2]; frame = sys._getframe(1)
    if (controller is not futrend_entry_policy._run_futrend_open_position
            or owners[1][2] is not entry_executor.execute_entry_order
            or owners[2][2] is not database.create_order_intent
            or owners[3][2] is not runtime_scope or owners[4][2] is not episode_owner.verify_episode_schema_v1
            or frame.f_code is not controller.__code__ or frame.f_globals is not controller.__globals__
            or frame.f_locals.get('host') is not host
            or frame.f_locals.get('execute_entry_order') is not owners[1][2]
            or frame.f_locals.get('entry_id') != entry_id
            or frame.f_locals.get('full') != symbol or frame.f_locals.get('_cid') != client_order_id
            or frame.f_locals.get('episode_turn_owner') is not episode_turn_owner or episode_turn_owner is None
            or type(host.ex) is not ThreadLocalExchange
            or getattr(host,'BOT_NAME',None) != 'FUTREND' or getattr(host,'simulation',None) is not False):
        raise ValueError('actual original FUTREND entry controller required')
    _text(entry_id,64); _text(symbol,128); _text(client_order_id,32)
    wrapper=host.ex; wrapper_namespace=vars(wrapper)
    base_property=ThreadLocalExchange.__dict__.get('base')
    if type(base_property) is not property or type(base_property.fget) is not FunctionType:
        raise ValueError('actual original exchange base metadata property required')
    base=wrapper.base; base_namespace=vars(base)
    venue_ref=base_namespace.get('id'); key_ref=base_namespace.get('apiKey')
    if (wrapper_namespace.get('_base') is not base or type(venue_ref) is not str
            or venue_ref != 'mexc' or type(key_ref) is not str or not key_ref):
        raise ValueError('actual original exchange metadata operands required')
    scope = runtime_scope(host)
    if (type(scope) is not dict or set(scope) != {'bot','mode','venue','account_scope'}
            or (scope['bot'],scope['mode'],scope['venue']) != ('FUTREND','LIVE','mexc')):
        raise ValueError('actual FUTREND LIVE MEXC runtime scope required')
    scope_raw=_scope_bytes(scope)
    if any(not proof.matches(fn) for _,_,fn,proof in owners):
        raise ValueError('actual episode owners changed during preparation')
    if (wrapper_namespace.get('_base') is not base or vars(base) is not base_namespace
            or base_namespace.get('id') is not venue_ref or base_namespace.get('apiKey') is not key_ref):
        raise ValueError('actual exchange scope operands changed during preparation')
    journal_class=entry_executor._DatabaseJournal
    journal_function=next(fn for module,name,fn,_proof in owners
        if (module,name)==('trading.entry_executor','_DatabaseJournal.create'))
    if journal_class.create is not journal_function:
        raise ValueError('actual original order journal source differs')
    prepared = _EpisodePreparation()
    fields = dict(thread=threading.current_thread(),host=host,exchange=host.ex,
        scope=deepcopy(scope),scope_raw=scope_raw,scope_sha=hashlib.sha256(scope_raw).hexdigest(),
        entry=entry_id,symbol=symbol,client=client_order_id,controller=controller,
        controller_code=controller.__code__,controller_globals=controller.__globals__,
        controller_frame=frame,turn_owner=episode_turn_owner,owners=owners,cookie=None,
        wrapper_namespace=wrapper_namespace,base=base,base_namespace=base_namespace,
        venue_ref=venue_ref,key_ref=key_ref,base_property=base_property,
        base_property_getter=base_property.fget,base_property_code=base_property.fget.__code__,
        journal_class=journal_class,journal_function=journal_function,
        owner_identities=tuple(_pin_function(module,name,fn) for module,name,fn,_proof in owners))
    for key,value in fields.items(): object.__setattr__(prepared,key,value)
    return prepared


def _active(prepared):
    if (type(prepared) is not _EpisodePreparation or prepared.controller_frame is None
            or prepared.thread is not threading.current_thread()
            or getattr(prepared.host,'ex',None) is not prepared.exchange
            or getattr(prepared.host,'BOT_NAME',None) != 'FUTREND'
            or getattr(prepared.host,'simulation',None) is not False):
        return False
    frame=sys._getframe(1)
    for _ in range(32):
        if frame is None: return False
        if (frame is prepared.controller_frame and frame.f_code is prepared.controller_code
                and frame.f_globals is prepared.controller_globals
                and frame.f_locals.get('host') is prepared.host
                and frame.f_locals.get('episode_prepare') is prepared
                and frame.f_locals.get('episode_turn_owner') is prepared.turn_owner):
            return True
        frame=frame.f_back
    return False


def preflight_actual_episode_intent(prepared, conn):
    """Verify original sources and exact own schema outside the writer TX."""
    from core import database, futrend_episode_intent_v1 as episode_owner
    from trading.futures_reduce_fill_ledger import runtime_scope
    if (not _active(prepared) or type(conn) is not sqlite3.Connection or conn.in_transaction
            or database.get_connection() is not conn or runtime_scope is not prepared.owners[3][2]
            or runtime_scope(prepared.host) != prepared.scope
            or any(not proof.matches(fn) for _,_,fn,proof in prepared.owners)):
        raise ValueError('actual episode preflight owner differs')
    verify=prepared.owners[4][2]
    if episode_owner.verify_episode_schema_v1 is not verify:
        raise ValueError('actual episode schema owner changed')
    try:
        conn.execute('BEGIN')
        if verify(conn) is not True: raise ValueError('actual episode schema not qualified')
        cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
        conn.commit()
    except BaseException:
        if conn.in_transaction: conn.rollback()
        raise
    if not _active(prepared) or any(not proof.matches(fn) for _,_,fn,proof in prepared.owners):
        raise ValueError('actual episode preflight owners changed')
    object.__setattr__(prepared,'cookie',cookie)


def insert_actual_episode_intent_db(conn, prepared, *, intent_id, symbol, client_order_id, created_at):
    """Only original PREPARED writer may insert the paired episode in its TX."""
    from core import database
    parent=sys._getframe(1); outer=parent.f_back
    journal=outer.f_back if outer is not None else None
    executor=journal.f_back if journal is not None else None
    owner=prepared.owners[2][2] if type(prepared) is _EpisodePreparation else None
    if (not _active(prepared) or outer is None or owner is not database.create_order_intent
            or outer.f_code is not owner.__code__ or outer.f_globals is not owner.__globals__
            or journal is None or journal.f_code is not prepared.journal_function.__code__
            or journal.f_globals is not prepared.journal_function.__globals__
            or type(journal.f_locals.get('fields')) is not dict
            or journal.f_locals['fields'].get('episode_prepare') is not prepared
            or executor is None or executor.f_code is not prepared.owners[1][2].__code__
            or executor.f_globals is not prepared.owners[1][2].__globals__
            or executor.f_locals.get('episode_prepare') is not prepared
            or type(executor.f_locals.get('journal')) is not prepared.journal_class
            or vars(sys.modules['trading.entry_executor']).get('_DatabaseJournal') is not prepared.journal_class
            or parent.f_code.co_name != '_insert' or parent.f_globals is not owner.__globals__
            or outer.f_locals.get('episode_prepare') is not prepared or outer.f_locals.get('conn') is not conn
            or type(conn) is not sqlite3.Connection or not conn.in_transaction
            or prepared.cookie is None or conn.execute('PRAGMA main.schema_version').fetchone()[0] != prepared.cookie
            or (intent_id,symbol,client_order_id)!=(prepared.entry,prepared.symbol,prepared.client)):
        raise ValueError('actual original active PREPARED transaction required')
    from bot_utils.thread_exchange import ThreadLocalExchange
    if (any(not _matches_function(item) for item in prepared.owner_identities)
            or type(prepared.exchange) is not ThreadLocalExchange
            or ThreadLocalExchange.__dict__.get('base') is not prepared.base_property
            or prepared.base_property.fget is not prepared.base_property_getter
            or prepared.base_property_getter.__code__ is not prepared.base_property_code
            or vars(prepared.exchange) is not prepared.wrapper_namespace
            or prepared.wrapper_namespace.get('_base') is not prepared.base
            or vars(prepared.base) is not prepared.base_namespace
            or prepared.base_namespace.get('id') is not prepared.venue_ref
            or prepared.base_namespace.get('apiKey') is not prepared.key_ref):
        raise ValueError('actual episode source/scope identity changed before commit')
    if (outer.f_locals.get('now') != created_at or outer.f_locals.get('validated_bot') != 'FUTREND'
            or outer.f_locals.get('normalized_mode') != 'LIVE'):
        raise ValueError('actual prepared intent projection differs')
    conn.execute('INSERT INTO main.futrend_episode_intents_v1 VALUES (?,?,?,?,?,?)',
        (intent_id,prepared.scope_sha,prepared.scope_raw,symbol,client_order_id,created_at))


# Invocation-local evidence for the financial DAY epoch only. This is neither
# a persisted permission nor an acknowledgement of an exchange submission.
from contextvars import ContextVar as _NoSendContextVar
_NO_SEND_ACTIVE = _NoSendContextVar('futrend_actual_no_order_send', default=None)
_NO_SEND_STATES = {}
_NO_SEND_TICKETS = {}


class _NoSendIdentity:
    __slots__ = ()

    def __reduce_ex__(self, protocol):
        raise TypeError('no-order-send identity cannot be serialized')


class _NoSendScope:
    def __init__(self, data):
        self.data = data
        self.reset = None
        self.token = None

    def __enter__(self):
        data = self.data
        try:
            if data is not None and _NO_SEND_ACTIVE.get() is None:
                from core import futrend_cash_day_v4 as day
                baseline = day.prepare_actual_no_send_baseline(data['host'], data['base'], entry_id=data['entry'])
                if baseline is not None:
                    data.update(baseline=baseline, epoch=baseline['epoch'], phase='baseline',
                        valid=True, consumed=False, pending=None, guarded=None,
                        rows=baseline['rows'])
                    self.token = _NoSendIdentity()
                    _NO_SEND_STATES[self.token] = data
        except Exception:
            self.token = None
        self.reset = _NO_SEND_ACTIVE.set(self.token)
        return self.token

    def __exit__(self, kind, value, traceback):
        data = _NO_SEND_STATES.pop(self.token, None)
        if data is not None:
            data['valid'] = False
            pending = data.get('pending')
            _NO_SEND_TICKETS.pop(pending, None)
            data.clear()
        if self.reset is not None:
            _NO_SEND_ACTIVE.reset(self.reset)
        self.data = None
        return False


def prepare_actual_no_send_scope(host, *, entry_id, symbol, client_order_id, guard):
    """Source PRE before Claim/State locks; failures leave the ordinary path."""
    from types import MethodType
    from core import database, futures_bot_scan
    from trading import futrend_entry_policy, entry_executor
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.native_training_qualification import _origin
    frame = sys._getframe(1)
    data = None
    try:
        if (_NO_SEND_ACTIVE.get() is not None or type(guard) is not MethodType
                or guard.__self__ is not host
                or guard.__func__ is not futures_bot_scan.FuturesScanMixin._entry_pre_submit_allowed
                or frame.f_code is not futrend_entry_policy._run_futrend_open_position.__code__
                or frame.f_globals is not vars(futrend_entry_policy)
                or frame.f_locals.get('host') is not host
                or frame.f_locals.get('entry_id') != entry_id
                or frame.f_locals.get('full') != symbol
                or frame.f_locals.get('_cid') != client_order_id
                or frame.f_locals.get('no_send_guard') is not guard
                or host.BOT_NAME != 'FUTREND' or host.simulation is not False):
            return _NoSendScope(None)
        scope = runtime_scope(host)
        if scope.get('venue') != 'mexc':
            return _NoSendScope(None)
        specs = [
            ('trading.futrend_entry_policy', '_run_futrend_open_position'),
            ('trading.futrend_entry_policy', 'record_futrend_open'),
            ('trading.entry_executor', 'execute_entry_order'),
            ('trading.entry_executor', '_DatabaseJournal.create'),
            ('trading.entry_executor', '_DatabaseJournal.transition'),
            ('trading.entry_executor', '_DatabaseJournal.get'),
            ('trading.entry_executor', '_DatabaseJournal.record_tca'),
            ('trading.entry_executor', '_DatabaseJournal.schedule_markouts'),
            ('trading.entry_executor', '_DatabaseJournal.record_fallback_evidence'),
            ('core.database', 'record_execution_tca'),
            ('core.futures_bot_scan', 'FuturesScanMixin._entry_pre_submit_allowed'),
            ('trading.risk_manager', 'is_bot_paused'),
            ('trading.futrend_risk_day_v4', 'read_actual_futrend_risk_day'),
            ('trading.futures_reduce_fill_ledger', 'runtime_scope'),
            ('bot_utils.trade_state', 'TradeState._registry_upsert'),
            ('bot_utils.trade_state', 'TradeState.__init__'),
            ('bot_utils.trade_state', '_normalize_position_row'),
            ('bot_utils.trade_state', 'promote_position_generation'),
            ('core.database', 'get_connection'),
            ('core.database', 'get_local_today_str'), ('core.database', '_utcnow_str'),
            ('core.database', '_try_claim'), ('core.database', 'upsert_open_position'),
            ('core.database', 'create_order_intent'), ('core.database', 'transition_order_intent'),
            ('core.database', '_observe_no_send_db'),
            ('core.futrend_cash_day_v4', 'prepare_actual_no_send_baseline'),
            ('core.futrend_cash_day_v4', 'read_actual_futrend_day_v4'),
            ('core.futrend_cash_day_v4', '_read_no_send_subject_rows_db'),
            ('core.futrend_cash_day_v4', '_read_no_send_reclaim_pins_db'),
        ]
        specs.extend((__name__, name) for name, fn in tuple(globals().items())
            if type(fn) is FunctionType and fn.__module__ == __name__ and 'no_send' in name)
        specs.extend((__name__, '_NoSendScope.' + name) for name in ('__init__','__enter__','__exit__'))
        pins = []
        for module, name in specs:
            fn, proof = _origin(module, name)
            if not proof.matches(fn):
                raise ValueError('actual no-send source PRE changed')
            pins.append((module, name, fn, proof))
        journal_class=vars(entry_executor).get('_DatabaseJournal')
        if type(journal_class) is not type:
            raise ValueError('actual original no-send journal metaclass differs')
        journal_methods={'create','transition','get','record_tca','schedule_markouts','record_fallback_evidence'}
        journal_namespace=vars(journal_class)
        # Exact own namespace excludes __init__/__new__/descriptors before
        # reading bases; direct object inheritance proves the default ctor.
        if (set(journal_namespace)!=journal_methods|{'__module__','__dict__','__weakref__','__doc__'}
                or any(type(journal_namespace[name]) is not staticmethod for name in journal_methods)
                or journal_class.__bases__!=(object,)):
            raise ValueError('actual original no-send journal class/constructor differs')
        data = dict(host=host, exchange=host.ex, position_state=host.state, scope=scope, entry=entry_id,
            symbol=symbol, base=frame.f_locals['base'], client=client_order_id,
            amount=frame.f_locals['contracts'], guard=guard, controller=frame,
            thread=threading.current_thread(), pins=tuple(pins),
            context=_NO_SEND_ACTIVE, connection=database.get_connection(),
            executor=entry_executor.execute_entry_order,
            journal_class=journal_class, journal_shape=tuple(journal_namespace.items()))
    except Exception:
        data = None
    finally:
        del frame
    return _NoSendScope(data)


def _no_send_invalidate(data):
    if data is not None:
        data['valid'] = False
        data['guarded'] = None


def _no_send_state(token):
    data = _NO_SEND_STATES.get(token)
    if (data is None or not data.get('valid') or data.get('consumed')
            or data['thread'] is not threading.current_thread()
            or data['context'] is not _NO_SEND_ACTIVE or _NO_SEND_ACTIVE.get() is not token
            or data['host'].ex is not data['exchange']
            or data['host'].state is not data['position_state']
            or data['host'].BOT_NAME != 'FUTREND' or data['host'].simulation is not False
            or any(not _no_send_matches(pin) for pin in data['pins'])
            or not _no_send_journal_shape_matches(data)):
        _no_send_invalidate(data)
        return None
    frame = sys._getframe(1)
    try:
        while frame is not None:
            if frame is data['controller']:
                if (frame.f_locals.get('host') is data['host']
                        and frame.f_locals.get('no_send_admission') is token
                        and frame.f_locals.get('no_send_guard') is data['guard']
                        and frame.f_locals.get('entry_id') == data['entry']
                        and frame.f_locals.get('_cid') == data['client']):
                    return data
                break
            frame = frame.f_back
    finally:
        del frame
    _no_send_invalidate(data)
    return None


def _no_send_cookies_db(conn):
    return (conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])


def _no_send_rows_db(conn, data):
    from core.futrend_cash_day_v4 import _read_no_send_subject_rows_db
    return _read_no_send_subject_rows_db(conn, data['base'], data['entry'], old_entry_id=data['baseline']['old_entry_id'])


def _no_send_epoch_db(conn):
    row = conn.execute('SELECT revision FROM main.futrend_day_source_epoch_v1 WHERE singleton=1').fetchone()
    if row is None or type(row[0]) is not int or row[0] < 0:
        raise ValueError('actual no-send epoch absent')
    return row[0]


def _no_send_writer_frame(writer):
    frame = sys._getframe(1)
    from core import database
    fn = getattr(database, writer)
    try:
        while frame is not None:
            if frame.f_code is fn.__code__ and frame.f_globals is fn.__globals__:
                return frame
            frame = frame.f_back
    finally:
        del frame
    return None


def observe_no_send_begin_db(conn, writer):
    """Observe only. Never change a writer result, transaction or exception."""
    token = _NO_SEND_ACTIVE.get()
    if token is None:
        return None
    data = _NO_SEND_STATES.get(token)
    try:
        data = _no_send_state(token)
        phases = {'_try_claim':'baseline', 'upsert_open_position':'claimed',
            'create_order_intent':'provisional', 'transition_order_intent':'prepared'}
        frame = _no_send_writer_frame(writer)
        if (data is None or frame is None or writer not in phases
                or data['phase'] != phases[writer] or data['pending'] is not None
                or conn is not data['connection'] or not conn.in_transaction
                or _no_send_cookies_db(conn) != data['baseline']['cookies']
                or _no_send_epoch_db(conn) != data['epoch']
                or _no_send_rows_db(conn,data) != data['rows']):
            raise ValueError('actual no-send writer PRE changed')
        local = frame.f_locals
        if writer == '_try_claim':
            if (local.get('bot_name') != 'FUTREND' or local.get('base') != data['base']
                    or local.get('validated_intent_id') != data['entry']
                    or local.get('claim_state') != 'CLAIMING' or local.get('allow_existing_owner') is not False):
                raise ValueError('actual fresh claim invocation differs')
        elif writer == 'upsert_open_position':
            # A same-key resync is not the controller's provisional write.
            scan = frame.f_back; record = None; mirror = None
            from trading import futrend_entry_policy
            from bot_utils.trade_state import TradeState
            while scan is not None and scan is not data['controller']:
                if scan.f_code is futrend_entry_policy.record_futrend_open.__code__:
                    record = scan
                if scan.f_code is TradeState._registry_upsert.__code__:
                    mirror = scan
                scan = scan.f_back
            if (record is None or mirror is None or record.f_locals.get('host') is not data['host']
                    or mirror.f_locals.get('self') is not data['position_state']
                    or record.f_locals.get('entry_id') != data['entry']
                    or record.f_locals.get('provisional') is not True
                    or record.f_locals.get('entry_inflight') is not True
                    or record.f_locals.get('amount') != data['amount']
                    or record.f_locals.get('fees') != 0.0
                    or local.get('normalized_bot') != 'FUTREND'
                    or local.get('normalized_symbol') != data['base']):
                raise ValueError('actual original provisional mirror required')
        else:
            executor = frame.f_back
            while executor is not None and executor.f_code is not data['executor'].__code__:
                executor = executor.f_back
            if (executor is None or executor.f_locals.get('intent_id') != data['entry']
                    or executor.f_locals.get('client_order_id') != data['client']
                    or executor.f_locals.get('pre_submit_guard') is not data['guard']
                    or executor.f_locals.get('_no_send_admission') is not token
                    or type(executor.f_locals.get('journal')) is not data['journal_class']
                    or executor.f_locals.get('exchange') is not data['exchange']):
                raise ValueError('actual fresh original journal invocation required')
            if writer == 'create_order_intent':
                if (local.get('validated_intent_id') != data['entry']
                        or local.get('episode_prepare') is not executor.f_locals.get('episode_prepare')
                        or not _active(local.get('episode_prepare'))):
                    raise ValueError('actual paired episode invocation differs')
            elif (local.get('validated_intent_id') != data['entry'] or local.get('target') != 'SUBMITTING'
                    or any(local.get(key) is not None for key in ('exchange_order_id','filled_amount',
                        'filled_notional','fee_usdt','error','fallback_client_order_id'))
                    or local.get('release_terminal_zero_claim') is not False):
                raise ValueError('only fresh no-send SUBMITTING is neutral')
        ticket = _NoSendIdentity()
        _NO_SEND_TICKETS[ticket] = dict(token=token, writer=writer, frame=frame,
            before=data['rows'], epoch=data['epoch'], post=None)
        data['pending'] = ticket
        data['guarded'] = None
        return ticket
    except BaseException:
        _no_send_invalidate(data)
        return None


def _no_send_provisional_extra(extra, data):
    if (type(extra) is not dict or extra.get('entry_id') != data['entry']
            or extra.get('provisional') is not True
            or extra.get('entry_price_unverified') is not True
            or extra.get('futures_entry_client_order_id') != data['client']
            or extra.get('futures_entry_requested_amount') != data['amount']
            or type(extra.get('futures_entry_observed_amount')) not in (int,float)
            or extra['futures_entry_observed_amount'] != 0
            or any(type(extra.get(k)) not in (int,float) or extra[k] != 0
                for k in ('funding_paid','initial_entry_fee','fees_paid'))
            or any(k in extra for k in ('entry_position_identity_v1','futures_entry_order_id',
                'futures_physical_close_pending_v1','futrend_cash_abort_fence_v1',
                'futrend_open_funding_checkpoint_v1','futures_reduce_fill_ledger_v1',
                'accounting_pending','accounting_already_booked','verified_flat_pending_accounting',
                'claim_release_pending','entry_aborted'))):
        raise ValueError('actual fresh unsubmitted provisional operands differ')


def observe_no_send_prepare_commit_db(conn, ticket):
    if ticket is None:
        return
    captured = _NO_SEND_TICKETS.get(ticket)
    data = None
    try:
        if captured is None:
            return
        data = _no_send_state(captured['token'])
        if (data is None or data['pending'] is not ticket or conn is not data['connection']
                or not conn.in_transaction or _no_send_cookies_db(conn) != data['baseline']['cookies']):
            raise ValueError('actual no-send commit preparation changed')
        before = captured['before']; after = _no_send_rows_db(conn,data)
        writer = captured['writer']; local = captured['frame'].f_locals
        epoch = _no_send_epoch_db(conn)
        rows = tuple(tuple(row) for row in conn.execute(
            'SELECT revision,source_table,operation,key1,key2,key3,old_key1,old_key2,old_key3 '
            'FROM main.futrend_day_source_changes_v1 WHERE revision>? AND revision<=? ORDER BY revision LIMIT 4',
            (captured['epoch'],epoch)).fetchall())
        expected = []
        claim, reservation, intent, episode, old_reservation = after
        old_claim, old_new_reservation, old_intent, old_episode, old_old_reservation = before
        if old_reservation != old_old_reservation:
            raise ValueError('prior generation reservation changed')
        if writer == '_try_claim':
            if (old_new_reservation is not None or old_intent is not None or old_episode is not None
                    or intent is not None or episode is not None or claim is None or reservation is None):
                raise ValueError('fresh claim/reservation population differs')
            p = local['native_owner_claim_sql_params']
            names = ('bot_name','symbol','position_type','state','extra_json','opened_at')
            if tuple(claim[k] for k in names) != p[:6]:
                raise ValueError('actual original claim operands differ')
            if any(claim[k] != v for k,v in (('buy_price',0),('buy_time',''),('amount',0),('invested_usdt',0),('leverage',1))):
                raise ValueError('claim is not the original placeholder')
            changed = set(names)|{'buy_price','buy_time','amount','invested_usdt','leverage'}
            if old_claim is not None and any(claim[k] != v for k,v in old_claim.items() if k not in changed):
                raise ValueError('reclaim changed an unrelated old field')
            p = local['native_owner_reservation_sql_params']
            keys = ('reservation_id','intent_id','bot_name','symbol','notional_usdt','mode','created_at','expires_at')
            if tuple(reservation[k] for k in keys) != p or reservation['status'] != 'ACTIVE':
                raise ValueError('actual original reservation operands differ')
            expected=[('bot_open_positions','INSERT' if old_claim is None else 'UPDATE','FUTREND',data['base'],None)]
            phase='claimed'
        elif writer == 'upsert_open_position':
            if reservation != old_new_reservation or intent != old_intent or episode != old_episode:
                raise ValueError('provisional mirror changed journal/reservation')
            if claim is None or old_claim is None:
                raise ValueError('original provisional claim absent')
            extra = json.loads(claim['extra_json']);_no_send_provisional_extra(extra,data)
            expected_claim=dict(old_claim)
            expected_claim.update(buy_price=local['safe_buy'] if local['safe_buy']>0 else old_claim['buy_price'],
                buy_time=local['buy_time'] if old_claim['buy_time'] in (None,'') else old_claim['buy_time'],
                position_type=local['normalized_position_type'],leverage=local['safe_leverage'],
                amount=local['safe_amount'],invested_usdt=local['safe_invested'],
                state=local['state_norm'],extra_json=local['extra_json'])
            if claim != expected_claim or claim['state'] != 'OPEN' or claim['amount'] != data['amount']:
                raise ValueError('full original provisional row differs')
            expected=[('bot_open_positions','UPDATE','FUTREND',data['base'],None)];phase='provisional'
        elif writer == 'create_order_intent':
            if (claim != old_claim or reservation != old_new_reservation or old_intent is not None
                    or old_episode is not None or intent is None or episode is None):
                raise ValueError('fresh journal population differs')
            if (intent['intent_id'] != data['entry'] or intent['bot_name'] != 'FUTREND'
                    or intent['mode'] != 'LIVE' or intent['symbol'] != data['symbol']
                    or intent['direction'] != 'LONG' or intent['target_amount'] != data['amount']
                    or intent['target_price'] != local['normalized_target_price']
                    or intent['created_at'] != local['now'] or intent['updated_at'] != local['now']
                    or intent['client_order_id'] != data['client'] or intent['status'] != 'PREPARED'
                    or any(intent[k] not in (None,0,0.0) for k in ('exchange_order_id','filled_amount',
                        'filled_notional','fee_usdt','fallback_client_order_id','fallback_exchange_order_id',
                        'fallback_filled_amount','fallback_filled_notional','fallback_notional_complete','fallback_fee_usdt','last_error'))
                    or episode['intent_id'] != data['entry'] or episode['symbol'] != data['symbol']
                    or episode['client_order_id'] != data['client']
                    or episode['created_at'] != local['now']
                    or episode['scope_sha256'] != data['baseline']['scope_sha256']
                    or bytes(episode['scope_body']) != _scope_bytes(data['scope'])):
                raise ValueError('fresh journal/episode values differ')
            expected=[('order_intents','INSERT',data['entry'],None,None),
                ('futrend_episode_intents_v1','INSERT',data['entry'],None,None)];phase='prepared'
        else:
            expected_intent=dict(old_intent);expected_intent.update(status='SUBMITTING',updated_at=intent['updated_at'])
            if (intent != expected_intent or old_intent['status'] != 'PREPARED'
                    or claim != old_claim or reservation != old_new_reservation or episode != old_episode):
                raise ValueError('SUBMITTING changed financial or ownership operands')
            expected=[('order_intents','UPDATE',data['entry'],None,None)];phase='submitting'
        if epoch != captured['epoch']+len(expected) or len(rows) != len(expected):
            raise ValueError('no-send revision population differs')
        for index,(row,expected_row) in enumerate(zip(rows,expected),1):
            table,op,k1,k2,k3=expected_row
            # INSERT has no OLD key; UPDATE preserves all key columns.
            old_keys=(None,None,None) if op=='INSERT' else (k1,k2,k3)
            if row != (captured['epoch']+index,table,op,k1,k2,k3,*old_keys):
                raise ValueError('foreign or unproved DAY mutation')
        captured['post']=(epoch,after,phase)
    except BaseException:
        _no_send_invalidate(data)


def observe_no_send_committed_db(conn, ticket):
    if ticket is None:
        return
    captured = _NO_SEND_TICKETS.pop(ticket,None)
    data = None
    try:
        if captured is None:
            return
        data = _no_send_state(captured['token'])
        if (data is None or data['pending'] is not ticket or captured['post'] is None
                or conn is not data['connection'] or conn.in_transaction
                or _no_send_cookies_db(conn) != data['baseline']['cookies']):
            raise ValueError('original no-send COMMIT not confirmed')
        expected_epoch,expected_rows,_phase=captured['post']
        # No new transaction is opened inside the original writer/State locks.
        # The monotone epoch brackets the full committed-row read. Any later
        # mutation is caught at the next writer/guard/final Order boundary.
        if (_no_send_epoch_db(conn)!=expected_epoch or _no_send_rows_db(conn,data)!=expected_rows
                or _no_send_epoch_db(conn)!=expected_epoch):
            raise ValueError('committed no-send source CAS changed')
        data['epoch'],data['rows'],data['phase']=captured['post']
        data['pending']=None
    except BaseException:
        _no_send_invalidate(data)


def get_actual_no_send_guard_admission(host):
    token = _NO_SEND_ACTIVE.get()
    if token is None:
        return None
    data = _no_send_state(token)
    if data is None:
        return None
    frame=sys._getframe(1)
    try:
        scan=frame.f_back; guard_frame=None; executor=None
        while scan is not None and scan is not data['controller']:
            if scan.f_code.co_name=='_require_pre_submit_guard':guard_frame=scan
            if scan.f_code is data['executor'].__code__:executor=scan;break
            scan=scan.f_back
        if (host is not data['host'] or frame.f_code is not data['guard'].__func__.__code__
                or frame.f_locals.get('self') is not host or guard_frame is None or executor is None
                or guard_frame.f_code not in data['executor'].__code__.co_consts
                or executor.f_locals.get('pre_submit_guard') is not data['guard']
                or executor.f_locals.get('_no_send_admission') is not token
                or executor.f_locals.get('intent_id') != data['entry']
                or executor.f_locals.get('client_order_id') != data['client']
                or not _active(executor.f_locals.get('episode_prepare'))
                or data['pending'] is not None or data['phase'] not in ('prepared','submitting')):
            raise ValueError('actual no-send guard invocation differs')
        return token
    except Exception:
        _no_send_invalidate(data)
        return None
    finally:
        del frame


def validate_actual_no_send_day_db(conn, token, *, scope, day, source_epoch,
        snapshot_sha256, witness_sha256, current_epoch):
    """Only an exact own neutral revision suffix preserves financial currentness."""
    if token is None:
        return False
    holds=[]
    from trading.native_training_qualification import _origin
    for name in ('_no_send_state','_no_send_matches','_no_send_journal_shape_matches','_no_send_invalidate','_no_send_cookies_db',
            '_no_send_epoch_db','_no_send_rows_db','get_actual_no_send_guard_admission'):
        function,proof=_origin(__name__,name)
        if globals().get(name) is not function or not proof.matches(function):
            raise ValueError('actual no-send validation closure differs')
        holds.append((name,function,proof))
    data = _no_send_state(token)
    try:
        if data is None:
            return False
        from core import database
        baseline=data['baseline']
        if (conn is not data['connection'] or not conn.in_transaction or data['pending'] is not None
                or data['phase'] not in ('prepared','submitting') or data['scope'] != scope
                or baseline['day'] != day or database.get_local_today_str() != day
                or baseline['epoch'] != source_epoch or data['epoch'] != current_epoch
                or baseline['snapshot_sha256'] != snapshot_sha256 or baseline['witness_sha256'] != witness_sha256
                or _no_send_cookies_db(conn) != baseline['cookies']
                or _no_send_epoch_db(conn) != current_epoch or _no_send_rows_db(conn,data) != data['rows']):
            raise ValueError('actual no-send financial currentness CAS changed')
        reservation=data['rows'][1]
        if reservation is None or reservation['status']!='ACTIVE' or reservation['expires_at']<=database._utcnow_str():
            raise ValueError('actual no-send reservation expired')
        if any(globals().get(name) is not fn or not proof.matches(fn) for name,fn,proof in holds):
            raise ValueError('actual no-send validation closure changed')
        data['guarded']=(data['phase'],current_epoch,day)
        return True
    except Exception:
        _no_send_invalidate(data)
        return False


def consume_actual_no_send_before_order(token):
    """One last local CAS, then revoke before entering any Order callback."""
    if token is None:
        return
    data=_NO_SEND_STATES.get(token)
    from core import database
    from bot_utils.futures_order import FuturesOrderNotSubmitted
    try:
        from trading.native_training_qualification import _origin
        holds=[]
        for name in ('_no_send_state','_no_send_matches','_no_send_journal_shape_matches','_no_send_invalidate','_no_send_cookies_db',
                '_no_send_epoch_db','_no_send_rows_db'):
            function,proof=_origin(__name__,name)
            if globals().get(name) is not function or not proof.matches(function):
                raise ValueError('actual no-send Order closure differs')
            holds.append((name,function,proof))
        current=_no_send_state(token)
        frame=sys._getframe(1)
        try:
            if (current is None or frame.f_code is not data['executor'].__code__
                    or frame.f_locals.get('intent_id')!=data['entry']
                    or frame.f_locals.get('pre_submit_guard') is not data['guard']
                    or frame.f_locals.get('_no_send_admission') is not token
                    or data['phase']!='submitting' or data['pending'] is not None
                    or data['guarded']!=('submitting',data['epoch'],data['baseline']['day'])):
                raise ValueError('fresh original no-send guard required at Order boundary')
        finally:
            del frame
        conn=data['connection']
        from trading.futures_reduce_fill_ledger import runtime_scope
        if runtime_scope(data['host'])!=data['scope']:
            raise ValueError('actual no-send Order account scope changed')
        if conn.in_transaction or database.get_connection() is not conn:
            raise ValueError('idle original no-send Order boundary required')
        try:
            conn.execute('BEGIN')
            if (database.get_local_today_str()!=data['baseline']['day']
                    or _no_send_cookies_db(conn)!=data['baseline']['cookies']
                    or _no_send_epoch_db(conn)!=data['epoch'] or _no_send_rows_db(conn,data)!=data['rows']):
                raise ValueError('no-send final Order boundary CAS changed')
            if data['rows'][1]['expires_at']<=database._utcnow_str():
                raise ValueError('actual no-send reservation expired before Order')
            conn.commit()
        except BaseException:
            if conn.in_transaction:conn.rollback()
            raise
        if any(globals().get(name) is not fn or not proof.matches(fn) for name,fn,proof in holds):
            raise ValueError('actual no-send Order closure changed')
    except Exception as error:
        raise FuturesOrderNotSubmitted('actual no-order-send admission changed') from error
    finally:
        if data is not None:
            data['consumed']=True
            _no_send_invalidate(data)



def _no_send_journal_shape_matches(data):
    cls=data['journal_class']
    module=sys.modules.get('trading.entry_executor')
    if type(cls) is not type or type(module) is not ModuleType:
        return False
    namespace=vars(cls)
    return (len(namespace)==len(data['journal_shape'])
        and all(name in namespace and namespace[name] is value for name,value in data['journal_shape'])
        and vars(module).get('_DatabaseJournal') is cls and cls.__bases__==(object,))


def verify_actual_no_send_journal_sources(token, journal):
    """Reject changed executable journal code before constructor/TCA dispatch."""
    if token is None:
        return
    data=_NO_SEND_STATES.get(token)
    frame=sys._getframe(1)
    try:
        if (data is None or data['thread'] is not threading.current_thread()
                or data['context'] is not _NO_SEND_ACTIVE or _NO_SEND_ACTIVE.get() is not token
                or frame.f_code is not data['executor'].__code__
                or frame.f_globals is not data['executor'].__globals__
                or frame.f_locals.get('_no_send_admission') is not token
                or frame.f_locals.get('pre_submit_guard') is not data['guard']):
            raise ValueError('actual no-send executor source boundary differs')
        # Validate the retained closure before calling even a shape helper.
        for module,name,function,proof in data['pins']:
            owner=sys.modules.get(module)
            if type(owner) is not ModuleType:
                raise ValueError('actual no-send journal module differs')
            for part in name.split('.'):
                if type(owner) not in (ModuleType,type):
                    raise ValueError('actual no-send journal namespace differs')
                owner=vars(owner).get(part)
                if type(owner) is staticmethod:
                    owner=owner.__func__
            if owner is not function or not proof.matches(function):
                raise ValueError('actual no-send journal closure changed before dispatch')
        if (not _no_send_journal_shape_matches(data)
                or journal is not None and (type(journal) is not data['journal_class'] or vars(journal))):
            raise ValueError('actual no-send journal constructor/instance differs')
    except Exception:
        if data is not None:
            data['valid']=False
            data['guarded']=None
        raise
    finally:
        del frame


def _no_send_matches(pin):
    module,name,function,proof=pin
    owner=sys.modules.get(module)
    if type(owner) is not ModuleType:
        return False
    for part in name.split('.'):
        if type(owner) not in (ModuleType,type):
            return False
        owner=vars(owner).get(part)
        if type(owner) is staticmethod:
            owner=owner.__func__
    return owner is function and proof.matches(function)
