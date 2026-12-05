"""Private clone policy and source-bound native pinned Requests observations.

These checks bind the supported pinned session, adapter, context and selected
connection through their original Python policy. They do not attest a remote
account UID, network freshness or every transitive TLS/socket implementation. No request material
is returned, logged, hashed into an account identity, or retained here.
"""
import _ast
import builtins
import importlib
import hashlib
import re
from types import CodeType, FunctionType, MethodType, BuiltinFunctionType


_REQUESTS_RESPONSE_SOURCE_SHA256 = 'd1bc0d990abf5d5ebee05f890911b4363fadf2d5264b686a963df47c529b6ace'


class _DiscardSDKLog:
    __slots__ = ()

    def debug(self, *args, **kwargs):
        return None


def configure_private_clone(client, base):
    """Configure only the already isolated worker clone before its first leaf."""
    if client is base or client.session is base.session:
        raise ValueError('isolated original worker clone required')
    client.verbose = False
    client.logger = _DiscardSDKLog()
    client.session.trust_env = False
    client.fetchHistoryCacheSize = 0
    client.fetchHistoryCache = None
    client.enableLastHttpResponse = True
    client.enableLastJsonResponse = False
    client.enableLastResponseHeaders = False
    # This isolated clone never refreshes time or retries implicitly inside a
    # previously budgeted UID/funding leaf. The base client remains unchanged.
    from config import exchange_config
    from trading.native_training_qualification import _origin
    single_rpc,proof=_origin('config.exchange_config','enable_single_rpc_source_mode')
    if vars(exchange_config).get('enable_single_rpc_source_mode') is not single_rpc or not proof.matches(single_rpc):
        raise ValueError('original explicit single-RPC source API required')
    if single_rpc(client) is not client or not proof.matches(single_rpc):
        raise ValueError('original single-RPC source API changed')
    clear_private_request_buffers(client)
    require_private_clone(client)


def require_private_clone(client):
    if (client.verbose is not False or type(client.logger) is not _DiscardSDKLog
            or type(client.fetchHistoryCacheSize) is not int or client.fetchHistoryCacheSize != 0
            or client.enableLastJsonResponse is not False or client.enableLastResponseHeaders is not False
            or client._nonce_selfheal_single_rpc is not True):
        raise ValueError('private SDK clone logging policy lost')
    hold_method(__name__, '_DiscardSDKLog', 'debug', client.logger)


def clear_private_request_buffers(client):
    for name in ('last_http_response','last_json_response','last_response_headers',
                 'last_request_url','last_request_body','last_request_headers'):
        setattr(client, name, None)


def _literal_defaults(raw, class_name, name, *, requests_overloads=False):
    compiler = vars(builtins).get('compile')
    if (type(compiler) is not BuiltinFunctionType or compiler.__module__ != 'builtins'
            or compiler.__name__ != 'compile' or compiler.__self__ is not builtins):
        raise ValueError('native builtin source-default compiler required')
    tree = compiler(raw, '<native-defaults>', 'exec', flags=1024, dont_inherit=True, optimize=0)
    classes = [n for n in tree.body if type(n) is _ast.ClassDef and n.name == class_name]
    if len(classes) != 1:
        raise ValueError('unique original transport class required')
    methods = [n for n in classes[0].body if type(n) is _ast.FunctionDef and n.name == name]
    if requests_overloads:
        # The pinned Requests source has two typing declarations before the
        # implementation. Only the latter defines the callable and its defaults.
        methods = [method for method in methods if not method.decorator_list]
    if len(methods) != 1:
        raise ValueError('unique original transport method required')
    method = methods[0]
    args = method.args
    defaults = tuple(_default_literal(node) for node in args.defaults) or None
    keyword = {key.arg: _default_literal(node) for key, node in
               zip(args.kwonlyargs, args.kw_defaults) if node is not None} or None
    return defaults, keyword, method.lineno if requests_overloads else None


def _default_literal(node):
    """Closed literal subset; no mutable ast.parse/literal_eval dispatch."""
    if type(node) is _ast.Constant and type(node.value) in (type(None),bool,int,float,str,bytes):
        return node.value
    if type(node) is _ast.Tuple:
        return tuple(_default_literal(item) for item in node.elts)
    if type(node) is _ast.List:
        return [_default_literal(item) for item in node.elts]
    if type(node) is _ast.Dict:
        if any(key is None for key in node.keys):
            raise ValueError('source default cannot unpack a mapping')
        return {_default_literal(key): _default_literal(value) for key,value in zip(node.keys,node.values)}
    if type(node) is _ast.UnaryOp and type(node.op) in (_ast.UAdd,_ast.USub):
        value = _default_literal(node.operand)
        if type(value) not in (int,float):
            raise ValueError('numeric native source default required')
        return value if type(node.op) is _ast.UAdd else -value
    raise ValueError('nonliteral native defaults need a separately bound owner')


def hold_method(module_name, class_name, name, receiver=None):
    from trading import futrend_cash_allocation_plan_v3 as owner
    module = importlib.import_module(module_name)
    cls = vars(module).get(class_name)
    if type(cls) is not type:
        raise ValueError('original transport class required')
    descriptor = vars(cls).get(name)
    fn = descriptor.fget if type(descriptor) is property else descriptor.__func__ if type(descriptor) is staticmethod else descriptor
    path, raw, top, source_sha = owner._read_compiled_owner(module)
    classes = top.get(class_name, [])
    codes = [] if len(classes) != 1 else [c for c in classes[0].co_consts
             if type(c) is CodeType and c.co_name == name]
    requests_overloads = ((module_name, class_name, name) == ('requests.models', 'Response', 'iter_content')
                          and source_sha == _REQUESTS_RESPONSE_SOURCE_SHA256)
    defaults, keyword, implementation_line = _literal_defaults(
        raw, class_name, name, requests_overloads=requests_overloads,
    )
    if implementation_line is not None:
        if type(descriptor) is not FunctionType:
            raise ValueError('original undecorated transport method required')
        codes = [code for code in codes if code.co_firstlineno == implementation_line]
    if (type(fn) is not FunctionType or fn.__globals__ is not vars(module)
            or fn.__builtins__ is not vars(builtins) or len(codes) != 1
            or not owner._code_matches_fresh_compile(fn.__code__, codes[0])
            or not owner._plain_defaults_same(fn.__defaults__, defaults)
            or not owner._plain_defaults_same(fn.__kwdefaults__, keyword)):
        raise ValueError('native method code or defaults differ from complete source')
    if fn.__code__.co_freevars:
        if (fn.__code__.co_freevars!=('__class__',) or fn.__closure__ is None
                or len(fn.__closure__)!=1 or fn.__closure__[0].cell_contents is not cls):
            raise ValueError('original native super-method class closure required')
    elif fn.__closure__ is not None:
        raise ValueError('unexpected native method closure')
    if receiver is not None:
        actual = getattr(receiver, name)
        if (name in getattr(receiver, '__dict__', {}) or type(actual) is not MethodType
                or actual.__self__ is not receiver or actual.__func__ is not fn):
            raise ValueError('original transport receiver required')
    return (module_name, class_name, name, receiver, cls, descriptor, fn,
            fn.__code__, source_sha)


def check_methods(holds):
    # Fresh wholebuffer and fresh literal defaults on every POST, including
    # in-place mutations of mutable defaults (object identity is insufficient).
    for held in holds:
        fresh = hold_method(*held[:4])
        if any(fresh[i] is not held[i] for i in (4, 5, 6, 7)) or fresh[8] != held[8]:
            raise ValueError('original transport source or receiver changed')


def hold_transport(client):
    """One supported native TLS API; no stock-Session or subclass fallback."""
    from requests.sessions import Session
    from requests.adapters import HTTPAdapter
    from config import native_tls_policy as native
    from trading.native_training_qualification import _origin
    import ssl
    from urllib3.connection import HTTPSConnection
    import logging
    import urllib3.connectionpool as pool
    logger = vars(pool).get('log')
    if type(logger) is not logging.Logger or logger.isEnabledFor(logging.DEBUG):
        raise ValueError('private transport refuses URL-debug logging')
    hold_method('logging', 'Logger', 'isEnabledFor', logger)
    session = client.session
    if (client.verify is not True or client.validateServerSsl is not True
            or client.headers not in (None,{})
            or any(getattr(client,name,None) not in (None,'',{}) for name in (
                'proxyUrl','proxyUrlCallback','httpProxy','httpProxyCallback',
                'httpsProxy','httpsProxyCallback','socksProxy','socksProxyCallback','proxies'))
            or type(session) is not native._PinnedSession or session.auth is not None
            or session.hooks != {'response': []} or session.proxies
            or session.params not in (None,{})
            or session.trust_env is not False or session.verify is not True
            or session.cert is not None or session.stream is not False):
        raise ValueError('direct private stock transport policy required')
    adapter = session.adapters.get('https://')
    if (type(adapter) is not native._PinnedAdapter
            or list(session.adapters) != ['https://', 'http://']
            or session.adapters['http://'] is not adapter or adapter.proxy_manager
            or adapter.max_retries.total != 0
            or native._PinnedSession.__bases__!=(Session,) or native._PinnedAdapter.__bases__!=(HTTPAdapter,)
            or native._PinnedHTTPSConnection.__bases__!=(native.HTTPSConnection,)
            or native._PinnedHTTPSConnectionPool.__bases__!=(native.HTTPSConnectionPool,)
            or native._PinnedHTTPSConnectionPool.ConnectionCls is not native._PinnedHTTPSConnection
            or native._PinnedContext.__bases__!=(ssl.SSLContext,)):
        raise ValueError('exact supported pinned TLS adapter/class routing required')
    if (native.HTTPAdapter is not HTTPAdapter or native.HTTPSConnection is not HTTPSConnection
            or native.HTTPSConnectionPool is not pool.HTTPSConnectionPool or native.ssl is not ssl):
        raise ValueError('original native TLS superclass imports changed')
    from trading import futrend_cash_allocation_plan_v3 as code_owner
    _path,_raw,top,_sha=code_owner._read_compiled_owner(native)
    for name in ('_PinnedSession','_PinnedAdapter','_PinnedHTTPSConnection','_PinnedHTTPSConnectionPool','_PinnedContext'):
        declarations=top.get(name,())
        if (len(declarations)!=1 or any(key not in set(declarations[0].co_names)|{'__dict__','__weakref__','__doc__'}
                for key in vars(getattr(native,name)))):
            raise ValueError('unoriginal native TLS class namespace')
    functions=[]
    for name in ('_fingerprints','_profile_from_pem','load_pinned_profile','validate_context','context_profile',
            '_verify_arguments','_verify_environment','_check_connection','_validate_existing_session'):
        fn,proof=_origin('config.native_tls_policy',name)
        if vars(native).get(name) is not fn or not proof.matches(fn):
            raise ValueError('original native TLS policy function required')
        functions.append((name,fn,proof))
    # Closed currently supported profile, checked independently of mutable
    # module constants before asking the original policy to validate context.
    if (native.CERTIFI_VERSION!='2026.10.19'
            or native.CERTIFI_BUNDLE_SHA256!='50f79f98dac192b20dbf73f35c56f0b0c557ab267ff5199d1117cc1180b70785'):
        raise ValueError('supported native TLS trust profile changed')
    context=adapter._native_context
    if type(context) is not native._PinnedContext or context._native_sealed is not True:
        raise ValueError('actual sealed native TLS context required')
    holds = []
    for module, cls, names, receiver in (
        ('requests.sessions', 'Session', ('request','prepare_request','get_adapter'), session),
        ('requests.sessions', 'Session', ('send',), None),
        ('requests.adapters', 'HTTPAdapter', ('build_response','request_url','add_headers'), adapter),
        ('requests.adapters', 'HTTPAdapter', ('send','get_connection_with_tls_context','build_connection_pool_key_attributes'), None),
        ('config.native_tls_policy','_PinnedSession',('merge_environment_settings','send'),session),
        ('config.native_tls_policy','_PinnedAdapter',('__init__','init_poolmanager','_configure_manager','send',
            'get_connection_with_tls_context','build_connection_pool_key_attributes','cert_verify',
            '_check_pool','_check_actual_pool','proxy_manager_for'),adapter),
        ('config.native_tls_policy','_PinnedHTTPSConnectionPool',('_get_conn',),None),
        ('config.native_tls_policy','_PinnedHTTPSConnection',('request','connect','send'),None),
        ('config.native_tls_policy','_PinnedContext',('__new__',),None),
        ('config.native_tls_policy','_PinnedContext',('__init__','__setattr__','_mutable','load_verify_locations',
            'load_default_certs','set_default_verify_paths','load_cert_chain','set_ciphers','set_alpn_protocols',
            'wrap_socket','wrap_bio'),context),
        ('requests.models', 'Response', ('text', 'content', 'iter_content'), None),
    ):
        holds.extend(hold_method(module, cls, name, receiver) for name in names)
    native._validate_existing_session(session)
    native.validate_context(context)
    if client._ssl_patch_applied is not True or client._native_tls_profile!=native.context_profile(context):
        raise ValueError('actual native clone trust profile differs')
    for name,fn,proof in functions:
        if vars(native).get(name) is not fn or not proof.matches(fn):
            raise ValueError('native TLS policy changed during PRE')
    return tuple(holds), session, adapter, context, tuple(functions)


def require_request_boundary(client, scope, params, uid_request, url, method, headers, body):
    """Reject another destination/body/key before each actual transport send."""
    from urllib.parse import urlsplit, parse_qsl
    from requests.structures import CaseInsensitiveDict
    if (type(url) is not str or len(url)>4096 or method!='GET' or body is not None
            or type(headers) not in (dict,CaseInsensitiveDict)):
        raise ValueError('private original body-free GET boundary required')
    route=urlsplit(url)
    if (route.scheme!='https' or route.hostname!='api.mexc.com'
            or route.port not in (None,443) or route.username is not None or route.password is not None
            or route.fragment or route.path!=('/api/v3/uid' if uid_request else '/api/v1/private/position/funding_records')):
        raise ValueError('private original native route required before send')
    pairs=parse_qsl(route.query,keep_blank_values=True,strict_parsing=True,max_num_fields=16)
    query=dict(pairs)
    if len(query)!=len(pairs):
        raise ValueError('original signed query repeats a field')
    if uid_request:
        if (set(query)!={'timestamp','recvWindow','signature'}
                or any(re.fullmatch('[0-9]{1,20}',query[key])is None for key in ('timestamp','recvWindow'))
                or not 0<int(query['timestamp'])<2**63 or not 0<int(query['recvWindow'])<=60000
                or re.fullmatch('[0-9a-f]{64}',query['signature'])is None):
            raise ValueError('original signed UID query required before send')
    elif query!={key:str(value) for key,value in params.items() if key!='maxRetriesOnFailure'}:
        raise ValueError('original signed funding query required before send')
    api_key=headers.get('X-MEXC-APIKEY' if uid_request else 'ApiKey')
    if (type(api_key)is not str or not 1<=len(api_key)<=4096
            or hashlib.sha256(('mexc\0'+api_key).encode('utf-8')).hexdigest()!=scope['account_scope']):
        raise ValueError('actual signing credential scope differs before send')
    if any(str(key).lower() in ('host','authorization','proxy-authorization') for key in headers):
        raise ValueError('private original request cannot override authority routing')
    require_private_clone(client)



def require_inventory_request_boundary(client,scope,params,role,url,method,headers,body):
    """Exact unfiltered account routes or the two closed native-order GETs."""
    from urllib.parse import urlsplit,parse_qsl
    from requests.structures import CaseInsensitiveDict
    paths={'exchange.request_day_inventory_open_v1':'position/open_positions',
        'exchange.request_day_inventory_history_v1':'position/list/history_positions',
        'exchange.request_day_inventory_funding_v1':'position/funding_records',
        'exchange.request_day_inventory_order_id_v1':'order/get/{order_id}',
        'exchange.request_day_inventory_order_client_v1':'order/external/{symbol}/{external_oid}'}
    if (type(role)is not str or role not in paths or type(url)is not str or len(url)>4096
            or method!='GET' or body is not None or type(headers)not in(dict,CaseInsensitiveDict)):
        raise ValueError('actual closed inventory body-free GET boundary required')
    order_role=role in ('exchange.request_day_inventory_order_id_v1','exchange.request_day_inventory_order_client_v1')
    concrete=paths[role];order_query=None
    if order_role:
        from trading.futrend_day_inventory_source_v1 import inventory_contract_route_data
        concrete,order_query=inventory_contract_route_data(role,params)
    route=urlsplit(url)
    if (route.scheme!='https' or route.hostname!='api.mexc.com' or route.port not in(None,443)
            or route.username is not None or route.password is not None or route.fragment
            or route.path!='/api/v1/private/'+concrete):
        raise ValueError('actual original inventory route required before send')
    pairs=parse_qsl(route.query,keep_blank_values=True,strict_parsing=True,max_num_fields=8)
    query=dict(pairs)
    expected_fields={'maxRetriesOnFailure'}
    if role in ('exchange.request_day_inventory_history_v1','exchange.request_day_inventory_funding_v1'):
        expected_fields|={'page_num','page_size'}
    if role=='exchange.request_day_inventory_funding_v1':expected_fields|={'start_time','end_time'}
    if order_role:
        if len(query)!=len(pairs) or query!=order_query:
            raise ValueError('actual native order path params leaked into signed query')
    elif (type(params)is not dict or set(params)!=expected_fields
            or any(type(value)is not int for value in params.values())
            or params['maxRetriesOnFailure']!=0 or len(query)!=len(pairs)
            or query!={key:str(value)for key,value in params.items()if key!='maxRetriesOnFailure'}):
        raise ValueError('actual unfiltered inventory signed query differs before send')
    api_key=headers.get('ApiKey')
    if (type(api_key)is not str or not 1<=len(api_key)<=4096
            or hashlib.sha256(('mexc\0'+api_key).encode('utf8')).hexdigest()!=scope['account_scope']):
        raise ValueError('actual inventory signing credential differs before send')
    if any(str(key).lower()in('host','authorization','proxy-authorization')for key in headers):
        raise ValueError('actual inventory cannot override authority routing')
    require_private_clone(client)


def check_transport(client, held):
    holds, session, adapter, context, functions = held
    current = hold_transport(client)
    if current[1] is not session or current[2] is not adapter or current[3] is not context:
        raise ValueError('private original transport changed')
    check_methods(holds)
    from config import native_tls_policy as native
    for name,fn,proof in functions:
        if vars(native).get(name) is not fn or not proof.matches(fn):
            raise ValueError('native TLS policy changed during request')
    require_private_clone(client)


def validate_transport_frames(held, frames, returns, fetch_frame, signed):
    """Join the exact pinned wrappers, original superframes and TLS receiver."""
    from requests.models import PreparedRequest, Response
    from config import native_tls_policy as native
    _, session, adapter, context, _functions = held
    req_frame = frames.get('transport_request')
    send_frame = frames.get('transport_send')
    adapter_frame = frames.get('adapter_send')
    build_frame = frames.get('adapter_build_response')
    text_frame = frames.get('response_text')
    response = returns.get('adapter_build_response')
    if any(frame is None for frame in (req_frame, send_frame, adapter_frame, build_frame, text_frame)):
        raise ValueError('complete original transport frames required')
    prepared = send_frame.f_locals.get('request')
    native_send=frames.get('native_transport_send');native_adapter=frames.get('native_adapter_send')
    native_connection=frames.get('native_adapter_connection');connection_frame=frames.get('adapter_connection')
    native_key=frames.get('native_adapter_pool_key');key_frame=frames.get('adapter_pool_key')
    verify_frame=frames.get('native_adapter_verify');merge_frame=frames.get('native_transport_environment')
    pool_frame=frames.get('native_pool_get_conn');request_frame=frames.get('native_connection_request')
    if any(frame is None for frame in (native_send,native_adapter,native_connection,connection_frame,
            native_key,key_frame,verify_frame,merge_frame,pool_frame,request_frame)):
        raise ValueError('complete supported native TLS wrapper frames required')
    pool=returns.get('native_adapter_connection');connection=returns.get('native_pool_get_conn')
    if (type(pool) is not native._PinnedHTTPSConnectionPool or type(connection) is not native._PinnedHTTPSConnection
            or returns.get('adapter_connection') is not pool or adapter_frame.f_locals.get('conn') is not pool
            or verify_frame.f_locals.get('conn') is not pool or pool_frame.f_locals.get('self') is not pool
            or request_frame.f_locals.get('self') is not connection or connection.ssl_context is not context
            or native_send.f_locals.get('self') is not session or native_send.f_locals.get('request') is not prepared
            or native_send.f_locals.get('adapter') is not adapter or send_frame.f_locals.get('adapter') is not adapter
            or native_adapter.f_locals.get('self') is not adapter or native_adapter.f_locals.get('request') is not prepared
            or native_key.f_locals.get('request') is not prepared or key_frame.f_locals.get('request') is not prepared
            or native_key.f_locals.get('verify') is not True or native_key.f_locals.get('cert') is not None
            or verify_frame.f_locals.get('verify') is not True or verify_frame.f_locals.get('cert') is not None
            or merge_frame.f_locals.get('self') is not session
            or merge_frame.f_locals.get('verify') is not True or merge_frame.f_locals.get('cert') is not None
            or returns.get('native_transport_environment')!={'proxies':{},'stream':False,'verify':True,'cert':None}
            or any(returns.get(name) is not response for name in ('native_transport_send','native_adapter_send'))):
        raise ValueError('actual pinned TLS pool/connection/request chain differs')
    adapter._check_actual_pool(pool);native._check_connection(connection,context)
    for name in ('native_pool_get_conn','native_connection_request','native_connection_connect','native_context_wrap_socket'):
        observed=frames.get(name)
        if observed is None:continue
        ancestor=observed.f_back
        for _ in range(32):
            if ancestor is None or ancestor is adapter_frame:break
            ancestor=ancestor.f_back
        if ancestor is not adapter_frame:raise ValueError('native TLS operation left actual adapter invocation')
    connect=frames.get('native_connection_connect');wrapped=frames.get('native_context_wrap_socket')
    if (connect is None)!=(wrapped is None):raise ValueError('actual fresh TLS connect/wrap pairing differs')
    if connect is not None:
        if connect.f_locals.get('self') is not connection or wrapped.f_locals.get('self') is not context:
            raise ValueError('actual fresh TLS connection/context differs')
        socket=returns.get('native_context_wrap_socket')
        if getattr(socket,'context',None) is not context:
            raise ValueError('actual native TLS socket context differs')
    if (type(prepared) is not PreparedRequest or type(response) is not Response
            or req_frame.f_back is not fetch_frame or req_frame.f_locals.get('self') is not session
            or send_frame.f_locals.get('self') is not session
            or adapter_frame.f_locals.get('self') is not adapter
            or adapter_frame.f_locals.get('request') is not prepared
            or build_frame.f_locals.get('req') is not prepared
            or build_frame.f_locals.get('resp') is not adapter_frame.f_locals.get('resp')
            or response.raw is not build_frame.f_locals.get('resp')
            or response.request is not prepared or response.history
            or text_frame.f_locals.get('self') is not response
            or fetch_frame.f_locals.get('response') is not response
            or any(returns.get(name) is not response for name in
                   ('transport_request', 'transport_send', 'adapter_send'))):
        raise ValueError('actual original request and response chain differs')
    if (signed.get('body') is not None or fetch_frame.f_locals.get('body') is not None
            or fetch_frame.f_locals.get('request_body') is not None
            or req_frame.f_locals.get('data') is not None
            or req_frame.f_locals.get('json') is not None
            or req_frame.f_locals.get('files') is not None or prepared.body is not None
            or fetch_frame.f_locals.get('proxies') not in (None, {})
            or req_frame.f_locals.get('proxies') not in (None, {})
            or req_frame.f_locals.get('verify') is not True
            or prepared.method != 'GET' or prepared.url != signed.get('url')
            or prepared.hooks != {'response': []}
            or not 200 <= response.status_code < 300
            or type(returns.get('response_text')) is not str):
        raise ValueError('body-free successful original GET transport required')
    return returns['response_text']
