"""Original isolated MEXC funding HTTP-text observation; no money/ACK grant.

Only an actual successful original request may yield a wire-scalar observation.
No raw response, URL, headers or credentials leave this module. The digest names
CCXT's original response text after its original on_rest_response.strip(), not
compressed network bytes. Original Source/SQL/receipt admission remains separate.
"""
from fractions import Fraction
import hashlib
import re
import sys
from types import FunctionType,MethodType,CodeType,BuiltinFunctionType

MAX_BODY=8*1024*1024
MAX_NODES=100000
MAX_DEPTH=24
MAX_PROFILE_EVENTS=20000
MAX_MATCHED_PROFILE_EVENTS=64
_DECIMAL=re.compile(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?\Z')
_NUMBER=re.compile(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?')
_DIGITS=re.compile(r'(?:0|[1-9][0-9]{0,19})\Z')


FundingWireUnavailable=ValueError


class _ActualWirePage:
    """Ephemeral original phase witness; never include in serialized output."""
    __slots__=('payload','host','binding','client','source_collector_frame',
        'source_leaf_frame','thread_id','role')

    def __init__(self,payload,host,binding,client,source_collector_frame,source_leaf_frame,thread_id,role):
        caller=sys._getframe(1)
        producer=vars(sys.modules[__name__]).get('funding_wire_read_phase')
        if (type(producer)is not FunctionType or caller.f_code is not producer.__code__
                or caller.f_globals is not globals() or caller.f_locals.get('host')is not host
                or caller.f_locals.get('binding')is not binding or caller.f_locals.get('client')is not client
                or caller.f_locals.get('outer')is not source_collector_frame
                or caller.f_locals.get('frame')is not source_leaf_frame
                or caller.f_locals.get('thread')!=thread_id or caller.f_locals.get('role')!=role):
            raise FundingWireUnavailable('original successful wire phase constructor frame required')
        for name,value in (('payload',payload),('host',host),('binding',binding),('client',client),
                ('source_collector_frame',source_collector_frame),('source_leaf_frame',source_leaf_frame),
                ('thread_id',thread_id),('role',role)):
            object.__setattr__(self,name,value)

    def __setattr__(self,name,value):
        raise TypeError('immutable ephemeral original wire witness')

    def __reduce_ex__(self,protocol):
        raise TypeError('original wire witnesses cannot be persisted')


def decode_actual_wire_page_data(witness,host,binding):
    import json
    import _thread
    if (type(witness)is not _ActualWirePage or witness.host is not host
            or witness.binding is not binding or witness.client is not binding.client
            or witness.thread_id!=_thread.get_ident()
            or sys._getframe(1)is not witness.source_leaf_frame):
        raise FundingWireUnavailable('actual original sourceleaf phase witness required')
    return json.loads(witness.payload)


def _flags():
    from trading.funding_allocation_v3_r1 import authority_flags
    return authority_flags()


def _decimal_fraction(value):
    from decimal import Decimal
    if type(value)is not str or not 1<=len(value)<=128 or not _DECIMAL.fullmatch(value):
        raise FundingWireUnavailable('bounded original funding scalar required')
    # Bound exponent BEFORE Decimal/Fraction construction.
    exponent=value.lower().partition('e')[2]
    if exponent and (len(exponent.lstrip('+-'))>3 or abs(int(exponent))>100):
        raise FundingWireUnavailable('original funding scalar exponent exceeds budget')
    number=Decimal(value)
    if not number.is_finite()or abs(number.adjusted())>100:
        raise FundingWireUnavailable('original funding scalar exceeds budget')
    answer=Fraction(number)
    if max(answer.numerator.bit_length(),answer.denominator.bit_length())>4096:
        raise FundingWireUnavailable('original funding rational exceeds budget')
    return answer


def _integer(value,positive=False):
    if type(value)is not str or not _DIGITS.fullmatch(value):
        raise FundingWireUnavailable('original funding identity is not canonical integer text')
    answer=int(value)
    if not (0<answer<2**63 if positive else 0<=answer<2**63):
        raise FundingWireUnavailable('original funding integer exceeds budget')
    return answer


def _strict_http_json_data(text,limit):
    """Lossless scalar spans plus SDK quote-numbers semantics; duplicate reject.

    Builtin C scanstring only decodes a bounded JSON string. All object/array,
    duplicate, token, number, depth and node decisions are owned here. This is
    not an attestation of all transitive C/native implementations.
    """
    import json.decoder as decoder
    scan=decoder.c_scanstring
    if (type(scan)is not BuiltinFunctionType or decoder.scanstring is not scan
            or type(scan.__module__)is not str or scan.__module__!='_json'
            or type(scan.__name__)is not str or scan.__name__!='scanstring'):
        raise FundingWireUnavailable('actual original bounded JSON string decoder required')
    if type(text)is not str or type(limit)is not int or not 1<=limit<=MAX_BODY or len(text)>limit:
        raise FundingWireUnavailable('bounded actual original HTTP text required')
    raw=text.encode('utf-8')
    if not 1<=len(raw)<=limit:raise FundingWireUnavailable('original HTTP text exceeds byte budget')
    index=0;nodes=0;scalars={};row_hashes={}
    def blank():
        nonlocal index
        while index<len(text)and text[index]in' \t\r\n':index+=1
    def string():
        nonlocal index
        start=index
        try:value,end=scan(text,index+1,True)
        except (ValueError,UnicodeError)as exc:raise FundingWireUnavailable('invalid original JSON string')from exc
        if type(value)is not str:raise FundingWireUnavailable('plain original JSON string required')
        index=end
        return value,text[start:end]
    def value(depth,path):
        nonlocal index,nodes
        blank();nodes+=1
        if nodes>MAX_NODES or depth>MAX_DEPTH or index>=len(text):
            raise FundingWireUnavailable('original HTTP JSON structure exceeds budget')
        start=index;char=text[index];kind=None;token=None
        if char=='{':
            answer={};index+=1;blank()
            if index<len(text)and text[index]=='}':index+=1
            else:
                while True:
                    blank()
                    if index>=len(text)or text[index]!='"':raise FundingWireUnavailable('original JSON key required')
                    key,_=string()
                    if key in answer:raise FundingWireUnavailable('duplicate original JSON key')
                    if len(answer)>=128:raise FundingWireUnavailable('original JSON object exceeds budget')
                    blank()
                    if index>=len(text)or text[index]!=':':raise FundingWireUnavailable('original JSON colon required')
                    index+=1;answer[key]=value(depth+1,path+(key,));blank()
                    if index<len(text)and text[index]=='}':index+=1;break
                    if index>=len(text)or text[index]!=',':raise FundingWireUnavailable('original JSON object terminator required')
                    index+=1
            if len(path)==3 and path[:2]==('data','resultList')and type(path[2])is int:
                row_hashes[path[2]]=hashlib.sha256(text[start:index].encode('utf-8')).hexdigest()
            if path==('data',) and ({'orderId','vol','dealVol'}<=set(answer)
                    or {'orderId','symbol','state'}<=set(answer) and answer['state'] in ('1','5')):
                row_hashes[path]=hashlib.sha256(text[start:index].encode('utf-8')).hexdigest()
        elif char=='[':
            answer=[];index+=1;blank()
            if index<len(text)and text[index]==']':index+=1
            else:
                while True:
                    if len(answer)>=500:raise FundingWireUnavailable('original JSON array exceeds budget')
                    answer.append(value(depth+1,path+(len(answer),)));blank()
                    if index<len(text)and text[index]==']':index+=1;break
                    if index>=len(text)or text[index]!=',':raise FundingWireUnavailable('original JSON array terminator required')
                    index+=1
        elif char=='"':answer,token=string();kind='json_string'
        elif text.startswith('true',index):answer=True;index+=4
        elif text.startswith('false',index):answer=False;index+=5
        elif text.startswith('null',index):answer=None;index+=4
        else:
            match=_NUMBER.match(text,index)
            if match is None:raise FundingWireUnavailable('original JSON token is invalid')
            token=match.group();_decimal_fraction(token);answer=token;index=match.end();kind='json_number'
        if (len(path)==4 and path[:2]==('data','resultList')and type(path[2])is int
                and path[3]in('id','positionId','funding','settleTime','positionType','symbol')):
            if token is None:raise FundingWireUnavailable('original funding join scalar is not text or number')
            if len(token)>256:raise FundingWireUnavailable('original funding join lexeme exceeds budget')
            scalars[(path[2],path[3])]=(kind,token)
        # Separate single-order keys; existing funding-array scalar/hash keys
        # and their validation remain unchanged.
        if path in (('data','vol'),('data','dealVol')) and token is not None and len(token)<=256:
            scalars[path]=(kind,token)
        if path==('uid',):
            scalars[path]=(kind,token)
        return answer
    parsed=value(0,());blank()
    if index!=len(text):raise FundingWireUnavailable('original HTTP JSON has trailing input')
    if decoder.c_scanstring is not scan or decoder.scanstring is not scan:
        raise FundingWireUnavailable('original JSON string decoder changed')
    return parsed,scalars,row_hashes,hashlib.sha256(raw).hexdigest()


def _hold_original_nonce_fetch2(client):
    """Only the current original clone factory's exact nonce closure."""
    import builtins
    from config import exchange_config as config
    from ccxt.base.exchange import Exchange
    from trading.native_training_qualification import _origin
    install,install_proof=_origin('config.exchange_config','_install_nonce_selfheal')
    refresh,refresh_proof=_origin('config.exchange_config','_maybe_refresh_exchange_clock')
    wrapper=vars(client).get('fetch2')
    expected=[code for code in install.__code__.co_consts if type(code)is CodeType and code.co_name=='_fetch2_selfheal']
    if (vars(config).get('_install_nonce_selfheal') is not install or not install_proof.matches(install)
            or vars(config).get('_maybe_refresh_exchange_clock') is not refresh or not refresh_proof.matches(refresh)
            or type(wrapper)is not FunctionType or wrapper.__globals__ is not vars(config)
            or wrapper.__builtins__ is not vars(builtins) or len(expected)!=1
            or wrapper.__code__ is not expected[0] or wrapper.__defaults__ is not None or wrapper.__kwdefaults__ is not None
            or wrapper.__code__.co_freevars!=('ex','orig_fetch2') or wrapper.__closure__ is None
            or len(wrapper.__closure__)!=2 or client._nonce_selfheal_installed is not True
            or client._nonce_selfheal_single_rpc is not True):
        raise FundingWireUnavailable('original native clone nonce closure required')
    receiver,original=(cell.cell_contents for cell in wrapper.__closure__)
    if (receiver is not client or type(original)is not MethodType or original.__self__ is not client
            or original.__func__ is not Exchange.fetch2):
        raise FundingWireUnavailable('original nonce closure receiver/fetch2 differs')
    return wrapper,wrapper.__code__,config,original,install,install_proof,refresh,refresh_proof


def _hold_sdk_methods(client):
    import builtins
    from trading import futrend_cash_allocation_plan_v3 as code_owner
    import importlib
    from trading.funding_wire_transport_v2 import hold_method
    holds=[];nonce=_hold_original_nonce_fetch2(client)
    for module_name,class_name,names in (
            ('ccxt.base.exchange','Exchange',('request','fetch2','fetch','on_rest_response','parse_json','on_json_response','set_last_request',
                'prepare_request_headers','check_proxy_url_settings','check_proxy_settings','check_conflicting_proxies')),
            ('ccxt.mexc','mexc',('sign',))):
        module=importlib.import_module(module_name);cls=vars(module).get(class_name)
        if type(cls)is not type:raise FundingWireUnavailable('actual original SDK class required')
        _path,_raw,top,_sha=code_owner._read_compiled_owner(module)
        codes=top.get(class_name,[])
        if len(codes)!=1:raise FundingWireUnavailable('unique original SDK class source required')
        fresh={name:[code for code in codes[0].co_consts if type(code)is CodeType and code.co_name==name]for name in names}
        for name in names:
            hold_method(module_name,class_name,name,None if name=='fetch2' else client)
            fn=vars(cls).get(name)
            if (type(fn)is not FunctionType or fn.__globals__ is not vars(module)or fn.__builtins__ is not vars(builtins)
                    or (name!='fetch2' and name in vars(client))or len(fresh[name])!=1
                    or not code_owner._code_matches_fresh_compile(fn.__code__,fresh[name][0])):
                raise FundingWireUnavailable('SDK method differs from original native source')
            actual=nonce[3] if name=='fetch2' else getattr(client,name)
            if type(actual)is not MethodType or actual.__self__ is not client or actual.__func__ is not fn:
                raise FundingWireUnavailable('original funding SDK method receiver differs')
            holds.append((cls,name,fn,fn.__code__,fn.__defaults__,fn.__kwdefaults__,module,class_name,_sha))
    return tuple(holds),nonce


def _check_sdk_methods(client,holds):
    # One fresh SAME wholebuffer per module on EVERY POST check. This is a
    # local validation snapshot, never a cache of mutable source across calls.
    from trading import futrend_cash_allocation_plan_v3 as code_owner
    from trading.funding_wire_transport_v2 import hold_method
    native_holds,nonce=holds;current=_hold_original_nonce_fetch2(client)
    if (any(current[i] is not nonce[i] for i in (0,1,2,3,4,6))
            or not nonce[5].matches(nonce[4]) or not nonce[7].matches(nonce[6])):
        raise FundingWireUnavailable('original native nonce wrapper changed')
    fresh={}
    for cls,name,fn,code,defaults,kw,module,class_name,source_sha in native_holds:
        hold_method(module.__name__,class_name,name,None if name=='fetch2' else client)
        if module not in fresh:
            path,raw,top,sha=code_owner._read_compiled_owner(module)
            fresh[module]=(top,sha)
        top,sha=fresh[module]
        classes=top.get(class_name,[])
        methods=[] if len(classes)!=1 else [c for c in classes[0].co_consts if type(c)is CodeType and c.co_name==name]
        if (sha!=source_sha or len(methods)!=1
                or not code_owner._code_matches_fresh_compile(code,methods[0])):
            raise FundingWireUnavailable('original funding SDK wholebuffer changed during request')
        if (vars(cls).get(name)is not fn or fn.__code__ is not code or fn.__globals__ is not vars(module)
                or fn.__defaults__ is not defaults or fn.__kwdefaults__ is not kw or (name!='fetch2' and name in vars(client))):
            raise FundingWireUnavailable('original funding SDK method changed during request')
        actual=nonce[3] if name=='fetch2' else getattr(client,name)
        if type(actual)is not MethodType or actual.__self__ is not client or actual.__func__ is not fn:
            raise FundingWireUnavailable('original funding SDK receiver changed during request')


def _source_leaf_frame(host,binding,role):
    from trading import futrend_cash_sources as cash_source
    from trading import futrend_cash_allocation_plan_v3 as code_owner
    inventory_roles=('exchange.request_day_inventory_uid_v1','exchange.request_day_inventory_open_v1',
        'exchange.request_day_inventory_history_v1','exchange.request_day_inventory_funding_v1',
        'exchange.request_day_inventory_order_id_v1','exchange.request_day_inventory_order_client_v1')
    if role in inventory_roles:
        from trading import futrend_day_inventory_source_v1 as source
        name='collect_actual_day_inventory_page';kwdefaults=None
    else:
        source=cash_source;name='collect_futrend_cash_sources';kwdefaults={'wire_capture':False,'native_stream':False}
    frame=sys._getframe(2)
    function=vars(source).get(name)
    _path,_raw,top,_sha=code_owner._read_compiled_owner(source)
    codes=top.get(name,[])
    if (type(function)is not FunctionType or function.__globals__ is not vars(source)or len(codes)!=1
            or not code_owner._code_matches_fresh_compile(function.__code__,codes[0])):
        raise FundingWireUnavailable('actual original declared collector source required')
    children=[code for code in function.__code__.co_consts if type(code)is CodeType and code.co_name=='leaf']
    if (len(children)!=1 or frame.f_code is not children[0]or frame.f_globals is not vars(source)
            or frame.f_locals.get('host')is not host or frame.f_locals.get('binding')is not binding):
        raise FundingWireUnavailable('actual original declared source leaf frame required')
    if function.__defaults__ is not None or not code_owner._plain_defaults_same(function.__kwdefaults__,kwdefaults):
        raise FundingWireUnavailable('original declared source collector defaults differ')
    return frame,function,function.__code__,_sha


def _check_source_collector(function,code,source_sha):
    from trading import futrend_cash_sources as cash_source
    from trading import futrend_cash_allocation_plan_v3 as owner
    if function.__globals__ is vars(cash_source):
        source=cash_source;name='collect_futrend_cash_sources';kwdefaults={'wire_capture':False,'native_stream':False}
    else:
        from trading import futrend_day_inventory_source_v1 as source
        name='collect_actual_day_inventory_page';kwdefaults=None
        if function.__globals__ is not vars(source):
            raise FundingWireUnavailable('closed original source collector module required')
    _path,_raw,top,sha=owner._read_compiled_owner(source)
    codes=top.get(name,[])
    if (vars(source).get(name)is not function or function.__code__ is not code
            or function.__globals__ is not vars(source) or sha!=source_sha or len(codes)!=1
            or not owner._code_matches_fresh_compile(code,codes[0])
            or function.__defaults__ is not None or not owner._plain_defaults_same(function.__kwdefaults__,kwdefaults)):
        raise FundingWireUnavailable('original source collector wholebuffer or defaults changed')


def _validate_request_data(role,target,args,kwargs,client):
    from trading import position_funding as funding
    from trading.mexc_account_uid_source_v2 import LEAF_ROLE as UID_ROLE
    if role in ('exchange.request_day_inventory_uid_v1','exchange.request_day_inventory_open_v1',
            'exchange.request_day_inventory_history_v1','exchange.request_day_inventory_funding_v1',
            'exchange.request_day_inventory_order_id_v1','exchange.request_day_inventory_order_client_v1'):
        from trading.futrend_day_inventory_source_v1 import validate_inventory_request_data
        return validate_inventory_request_data(role,target,args,kwargs,client)
    if role == UID_ROLE:
        if (type(target)is not MethodType or target.__self__ is not client
                or target.__func__ is not client.request.__func__
                or type(args)is not tuple or args != ('uid',['spot','private'],'GET',{'maxRetriesOnFailure':0})
                or type(args[3])is not dict or type(args[3]['maxRetriesOnFailure'])is not int
                or type(kwargs)is not dict or kwargs != {'config':{'cost':1}}
                or type(kwargs['config'])is not dict or type(kwargs['config']['cost'])is not int):
            raise FundingWireUnavailable('actual native UID request shape differs')
        return (('maxRetriesOnFailure',0),)
    if (type(role)is not str or role!=funding.LEAF_ROLE or type(target)is not MethodType
            or target.__self__ is not client or target.__func__ is not client.request.__func__
            or type(args)is not tuple or len(args)!=4 or args[:3]!=(funding.PATH,list(funding.API),funding.METHOD)
            or type(args[3])is not dict or type(kwargs)is not dict or kwargs!={'config':{'cost':2}}):
        raise FundingWireUnavailable('actual original funding request shape differs')
    params=args[3]
    names={'symbol','position_id','position_type','start_time','end_time','page_num','page_size','maxRetriesOnFailure'}
    if any(type(key)is not str for key in params)or set(params)!=names:
        raise FundingWireUnavailable('actual complete original funding request required')
    if (type(params['symbol'])is not str or not 1<=len(params['symbol'])<=128
            or type(params['position_id'])is not str or not _DIGITS.fullmatch(params['position_id'])
            or type(params['position_type'])is not int or params['position_type']not in(1,2)
            or any(type(params[k])is not int or not 0<params[k]<2**63 for k in('start_time','end_time','page_num','page_size'))
            or params['start_time']>params['end_time']or not 1<=params['page_size']<=100
            or type(params['maxRetriesOnFailure'])is not int or params['maxRetriesOnFailure']!=0):
        raise FundingWireUnavailable('actual funding request operands differ')
    return tuple(sorted(params.items()))


def _wire_page_data(text,response,params,remaining_bytes):
    from trading import position_funding as funding
    from trading import futrend_cash_batch_plan as codec
    from trading.funding_allocation_v3_r1 import pack
    parsed,tokens,row_hashes,body_hash=_strict_http_json_data(text,remaining_bytes)
    if funding._raw(parsed,MAX_BODY)!=funding._raw(response,MAX_BODY):
        raise FundingWireUnavailable('original raw/SDK response differs or was rounded')
    meta,rows,sdk_sha,_used=funding._page(response,current=params['page_num'],page_size=params['page_size'],
        native_symbol=params['symbol'],position_type=params['position_type'],position_id=params['position_id'],
        since_ms=params['start_time'],until_ms=params['end_time'],remaining_bytes=MAX_BODY,retain_allocation_operands=True,
        total_limit=None)
    originals=parsed['data']['resultList'];events=[]
    for index,(row,normal)in enumerate(zip(originals,rows)):
        amount=_decimal_fraction(row['funding']);native_id=str(_integer(row['id'],True))
        if 'positionId'in row and str(_integer(row['positionId'],True))!=params['position_id']:
            raise FundingWireUnavailable('original HTTP funding row belongs to another PID')
        if (native_id!=normal['event_id']or -amount!=_decimal_fraction(normal['cost_usdt'])
                or _integer(row['settleTime'],True)!=normal['settle_time_ms']):
            raise FundingWireUnavailable('original HTTP scalar and original funding DTO differ')
        kind,token=tokens[(index,'funding')]
        events.append(dict(event_id=native_id,position_id=params['position_id'],settle_time_ms=normal['settle_time_ms'],
            position_type=normal['position_type'],native_funding_exact=pack(amount),signed_cost_exact=pack(-amount),funding_scalar_text=row['funding'],
            funding_json_kind=kind,funding_json_token=token,native_row_sha256=normal['native_row_sha256'],
            http_row_sha256=row_hashes[index],position_id_basis='native_body_and_request'if'positionId'in row else'original_native_request_filter',
            authority_flags=_flags()))
    return dict(schema=1,kind='original_ccxt_funding_http_text_page_v1',request_sha256=codec.digest(params),metadata=meta,
        http_text_bytes=len(text.encode('utf-8')),
        sdk_response_sha256=sdk_sha,http_text_sha256=body_hash,events=events,
        body_basis='CCXT original on_rest_response UTF8 text after strip; not compressed wire bytes',authority_flags=_flags())


def _wire_uid_data(text,response,scope,remaining_bytes):
    parsed,scalars,row_hashes,body_hash=_strict_http_json_data(text,remaining_bytes)
    if (type(parsed)is not dict or set(parsed)!={'uid'} or type(response)is not dict or parsed!=response
            or type(parsed['uid'])is not str or not 1<=len(parsed['uid'])<=64
            or not parsed['uid'].isascii() or not parsed['uid'].isdigit()
            or scalars.get(('uid',),(None,None))[0]!='json_string'):
        raise FundingWireUnavailable('native UID HTTP text and SDK response differ')
    return dict(schema=2,kind='original_mexc_uid_wire_observation_v2',
        native_account_uid_sha256=hashlib.sha256(('mexc\0uid\0'+parsed['uid']).encode('ascii')).hexdigest(),
        credential_scope_sha256=scope['account_scope'],http_text_sha256=body_hash,
        http_text_bytes=len(text.encode('utf-8')),authority_flags=_flags())


def funding_wire_read_phase(host,binding,role,target,args,kwargs,*,remaining_bytes):
    """Private original funding worker RPC; passive exact-native frame witness.

    next yields private cleanup handles for the ORIGINAL source leaf only.
    send(actual_success_response) returns scalar observation DATA. Source must
    call the held cleanup setter in its own finally even if phase.close fails.
    No frame, response, URL, headers or cleanup handle enters persisted output.
    """
    from trading import allocation_domain_equivalence_v1 as domain
    from trading import allocation_replay_basis_v1 as replay
    from trading import futrend_cash_allocation_plan_v3 as owner
    from trading import position_funding as funding
    from trading import funding_wire_transport_v2 as transport
    from trading import futrend_cash_sources as source
    from trading import mexc_account_uid_source_v2 as uid_owner
    from trading.futrend_cash_worker import require_current_worker_request,_require_decimal_json_policy
    from urllib.parse import urlsplit,parse_qsl
    import _thread
    import _hashlib
    frame=outer=client=response=fetch_frame=fetch2_frame=signer=api_key=transport_text=rest_frame=None
    try:
        if (hashlib.sha256 is not _hashlib.openssl_sha256 or type(hashlib.sha256)is not BuiltinFunctionType
                or hashlib.sha256.__module__!='_hashlib' or hashlib.sha256.__name__!='openssl_sha256'):
            raise FundingWireUnavailable('actual native SHA256 primitive required')
        inventory_role=role in ('exchange.request_day_inventory_uid_v1','exchange.request_day_inventory_open_v1',
            'exchange.request_day_inventory_history_v1','exchange.request_day_inventory_funding_v1',
            'exchange.request_day_inventory_order_id_v1','exchange.request_day_inventory_order_client_v1')
        inventory_owner=None
        if inventory_role:
            from trading import futrend_day_inventory_source_v1 as inventory_owner
        witnesses=tuple(domain._direct_owner_witness(module)for module in
            (domain,owner,replay,replay._codec(),sys.modules[__name__],funding,transport,uid_owner)
            +((inventory_owner,) if inventory_role else ()))
        domain._check_direct_owners(witnesses)
        frame,function,code,source_sha=_source_leaf_frame(host,binding,role);client=binding.client
        require_current_worker_request(host,binding);_require_decimal_json_policy(client)
        if type(remaining_bytes)is not int or not 1<=remaining_bytes<=MAX_BODY:
            raise FundingWireUnavailable('original wire byte budget exhausted')
        params_hold=_validate_request_data(role,target,args,kwargs,client);params=dict(params_hold)
        uid_request = role in (uid_owner.LEAF_ROLE,'exchange.request_day_inventory_uid_v1')
        holds=_hold_sdk_methods(client)
        transport.require_private_clone(client)
        transport_hold=transport.hold_transport(client)
        outer=frame
        for _ in range(16):
            if outer is None or outer.f_code is code:break
            outer=outer.f_back
        if (outer is None or outer.f_globals is not function.__globals__ or outer.f_locals.get('host')is not host
                or outer.f_locals.get('binding')is not binding):
            raise FundingWireUnavailable('actual original wire source collection scope required')
        scope=outer.f_locals.get('scope');identity=outer.f_locals.get('identity')
        if inventory_role:
            inventory_owner.validate_inventory_subject_data(scope,identity,role,params)
        elif (type(scope)is not dict or scope.get('bot')!='FUTREND'or scope.get('mode')!='LIVE'or scope.get('venue')!='mexc'
                or type(identity)is not dict or (not uid_request and identity.get('position_id')!=params['position_id'])
                or identity.get('position_side')not in('LONG','SHORT')):
            raise FundingWireUnavailable('actual original native funding scope differs')
        inventory_path=inventory_query=None
        if inventory_role and not uid_request:
            inventory_path,inventory_query=inventory_owner.inventory_contract_route_data(role,params)
        route_path=('/api/v3/uid' if uid_request else '/api/v1/private/'+inventory_path
            if inventory_role else '/api/v1/private/position/funding_records')
        def request_boundary(url,method,headers,body):
            if inventory_role and not uid_request:
                transport.require_inventory_request_boundary(client,scope,params,role,url,method,headers,body)
            else:
                transport.require_request_boundary(client,scope,params,uid_request,url,method,headers,body)
        scope_preimage=replay._codec().canonical(scope)
        identity_preimage=replay._codec().canonical(identity)
        getter=sys.getprofile;setter=sys.setprofile;ident=_thread.get_ident
        for fn,module_name,name in ((getter,'sys','getprofile'),(setter,'sys','setprofile'),(ident,'_thread','get_ident')):
            if (type(fn)is not BuiltinFunctionType or type(fn.__module__)is not str or fn.__module__!=module_name
                    or type(fn.__name__)is not str or fn.__name__!=name):
                raise FundingWireUnavailable('actual native profile/thread boundary required')
        previous=getter()
        if previous is not None:
            raise FundingWireUnavailable('exclusive private observation profile required')
        thread=ident();calls={};returns={};frames={};invalid=[];matched=0;profile_events=0;armed=False
        sdk_frames={'request','fetch2','fetch','on_rest_response','parse_json','on_json_response','set_last_request','sign'}
        ordered={name:(fn,held_code,module,client)for cls,name,fn,held_code,defaults,kw,module,class_name,source_sha in holds[0]
            if name in sdk_frames}
        nonce=holds[1]
        ordered['native_nonce_fetch2']=(nonce[0],nonce[1],nonce[2],None)
        transport_names={('Session','request'):'transport_request',('Session','prepare_request'):'transport_prepare',
            ('Session','send'):'transport_send',
            ('_PinnedSession','merge_environment_settings'):'native_transport_environment',
            ('_PinnedSession','send'):'native_transport_send',
            ('_PinnedAdapter','send'):'native_adapter_send',
            ('_PinnedAdapter','get_connection_with_tls_context'):'native_adapter_connection',
            ('HTTPAdapter','get_connection_with_tls_context'):'adapter_connection',
            ('_PinnedAdapter','build_connection_pool_key_attributes'):'native_adapter_pool_key',
            ('HTTPAdapter','build_connection_pool_key_attributes'):'adapter_pool_key',
            ('_PinnedAdapter','cert_verify'):'native_adapter_verify',
            ('_PinnedHTTPSConnectionPool','_get_conn'):'native_pool_get_conn',
            ('_PinnedHTTPSConnection','request'):'native_connection_request',
            ('_PinnedHTTPSConnection','connect'):'native_connection_connect',
            ('_PinnedContext','wrap_socket'):'native_context_wrap_socket',
            ('HTTPAdapter','send'):'adapter_send',('HTTPAdapter','build_response'):'adapter_build_response',
            ('Response','text'):'response_text'}
        for module_name,class_name,name,receiver,cls,descriptor,fn,held_code,sha in transport_hold[0]:
            if (class_name,name) not in transport_names:
                continue
            if class_name=='Session':receiver=transport_hold[1]
            elif class_name=='HTTPAdapter':receiver=transport_hold[2]
            ordered[transport_names[(class_name,name)]]=(fn,held_code,sys.modules[module_name],receiver)
        optional_frames={'native_connection_connect','native_context_wrap_socket'}
        parents={'native_nonce_fetch2':'request','fetch2':'native_nonce_fetch2','sign':'fetch2','set_last_request':'fetch2','fetch':'fetch2',
            'on_rest_response':'fetch','parse_json':'fetch','on_json_response':'parse_json',
            'transport_request':'fetch','transport_prepare':'transport_request',
            'native_transport_environment':'transport_request','native_transport_send':'transport_request',
            'transport_send':'native_transport_send','native_adapter_send':'transport_send','adapter_send':'native_adapter_send',
            'native_adapter_connection':'adapter_send','adapter_connection':'native_adapter_connection',
            'native_adapter_pool_key':'adapter_connection','adapter_pool_key':'native_adapter_pool_key',
            'native_adapter_verify':'adapter_send','adapter_build_response':'adapter_send','response_text':'fetch'}
        def passive(actual,event,arg):
            nonlocal matched,profile_events
            if previous is not None:previous(actual,event,arg)
            profile_events+=1
            if profile_events>MAX_PROFILE_EVENTS:
                if not invalid:invalid.append('profile_callback_budget_exceeded')
                return
            if event not in('call','return'):return
            for name,(fn,held_code,module,receiver)in ordered.items():
                if actual.f_code is not held_code or actual.f_globals is not vars(module):continue
                matched+=1
                if matched>MAX_MATCHED_PROFILE_EVENTS:
                    if not invalid:invalid.append('native_frame_budget_exceeded')
                    return
                if ident()!=thread or (receiver is not None and actual.f_locals.get('self')is not receiver):
                    if not invalid:invalid.append('foreign_native_thread_or_client')
                    return
                if event=='call':
                    if name=='fetch2':
                        nonce_frame=frames.get('native_nonce_fetch2')
                        if nonce_frame is None or nonce_frame.f_locals.get('single_rpc') is not True:
                            raise FundingWireUnavailable('original nonce wrapper left single-RPC mode')
                    if name=='sign':
                        native_fetch=frames.get('fetch2')
                        if (native_fetch is None or type(native_fetch.f_locals.get('retries'))is not int
                                or native_fetch.f_locals['retries']!=0 or native_fetch.f_locals.get('i')!=0):
                            raise FundingWireUnavailable('original SDK retries must be zero before signing or transport')
                    if name in ('fetch','transport_request'):
                        local=actual.f_locals
                        request_boundary(
                            local.get('url'),local.get('method'),local.get('headers'),
                            local.get('body') if name=='fetch' else local.get('data'))
                        if name=='transport_request' and (local.get('json')is not None or local.get('files')is not None):
                            raise FundingWireUnavailable('private original GET cannot attach JSON or files')
                    elif name in ('native_transport_send','transport_send','native_adapter_send','adapter_send'):
                        from requests.models import PreparedRequest
                        prepared=actual.f_locals.get('request')
                        if type(prepared)is not PreparedRequest or prepared.hooks!={'response':[]}:
                            raise FundingWireUnavailable('actual original prepared GET required before send')
                        request_boundary(
                            prepared.url,prepared.method,prepared.headers,prepared.body)
                    calls[name]=calls.get(name,0)+1;frames[name]=actual
                    if name in parents and actual.f_back is not frames.get(parents[name]):
                        if not invalid:invalid.append('ambiguous_native_frame_sequence')
                else:
                    if name=='adapter_build_response':
                        from requests.models import Response
                        if type(arg)is not Response or type(arg.status_code)is not int or not 200<=arg.status_code<300:
                            raise FundingWireUnavailable('private native HTTP redirects/errors are unavailable')
                    returns[name]=arg
                    if name=='fetch':
                        # References only until source POST; never serialised.
                        returns['actual_http_text']=actual.f_locals.get('http_response')
                return
        if client.enableLastHttpResponse is not True:
            raise FundingWireUnavailable('supported original last HTTP response unavailable')
        client.last_http_response=None
        try:
            setter(passive);armed=True
            # Only the genuine source leaf holds these private native cleanup refs.
            response=yield (getter,setter,previous,ident,thread)
            if (getter()is not passive or sys.getprofile is not getter or sys.setprofile is not setter
                    or ident()!=thread or sys._getframe(1)is not frame):
                raise FundingWireUnavailable('original native profiler/source boundary lost')
            if (function.__code__ is not code or _validate_request_data(role,target,args,kwargs,client)!=params_hold
                    or outer.f_locals.get('scope')is not scope or outer.f_locals.get('identity')is not identity
                    or replay._codec().canonical(scope)!=scope_preimage
                    or replay._codec().canonical(identity)!=identity_preimage
                    or invalid or any(calls.get(name)!=1 for name in ordered if name not in optional_frames)
                    or any(calls.get(name,0) not in (0,1) for name in optional_frames)
                    or any(returns.get(name)is not response for name in('request','native_nonce_fetch2','fetch2','fetch'))
                    or type(returns.get('actual_http_text'))is not str
                    or returns['actual_http_text']is not client.last_http_response):
                raise FundingWireUnavailable('actual successful native funding frame sequence unavailable')
            signer=returns.get('sign');fetch_frame=frames.get('fetch');fetch2_frame=frames.get('fetch2')
            if (type(signer)is not dict or fetch_frame is None or fetch2_frame is None
                    or fetch2_frame.f_locals.get('request')is not signer
                    or fetch_frame.f_locals.get('url')!=signer.get('url')
                    or fetch_frame.f_locals.get('method')!='GET'or signer.get('method')!='GET'
                    or fetch_frame.f_locals.get('headers')is not signer.get('headers')or type(signer.get('headers'))is not dict):
                raise FundingWireUnavailable('actual original native signer/fetch request differs')
            transport_text=transport.validate_transport_frames(transport_hold,frames,returns,fetch_frame,signer)
            if invalid:raise FundingWireUnavailable('native TLS postvalidation exceeded the original observation budget')
            rest_frame=frames.get('on_rest_response')
            if (rest_frame is None or rest_frame.f_locals.get('response_body')!=transport_text
                    or returns.get('on_rest_response') is not returns.get('actual_http_text')):
                raise FundingWireUnavailable('actual transport text/SDK boundary differs')
            api_key=signer['headers'].get('X-MEXC-APIKEY' if uid_request else 'ApiKey')
            if (type(api_key)is not str or not 1<=len(api_key)<=4096
                    or hashlib.sha256(('mexc\0'+api_key).encode('utf-8')).hexdigest()!=scope.get('account_scope')):
                raise FundingWireUnavailable('actual native signing account scope differs')
            api_key=None
            setter(previous);armed=False
            domain._check_direct_owners(witnesses)
            _check_source_collector(function,code,source_sha)
            require_current_worker_request(host,binding);_require_decimal_json_policy(client);_check_sdk_methods(client,holds)
            transport.check_transport(client,transport_hold)
            if client.enableLastHttpResponse is not True:raise FundingWireUnavailable('last HTTP response mode changed')
            url=signer.get('url')
            if url!=client.last_request_url:
                raise FundingWireUnavailable('actual signed request and last request differ')
            if type(url)is not str or len(url)>4096:raise FundingWireUnavailable('bounded actual original request URL required')
            parsed=urlsplit(url)
            if (parsed.scheme!='https'or parsed.hostname!='api.mexc.com'or parsed.port not in(None,443)
                    or parsed.username is not None or parsed.password is not None or parsed.fragment
                    or parsed.path!=route_path):
                raise FundingWireUnavailable('actual original funding request route differs')
            pairs=parse_qsl(parsed.query,keep_blank_values=True,strict_parsing=True,max_num_fields=16)
            if uid_request:
                query=dict(pairs)
                if (len(pairs)!=3 or set(query)!={'timestamp','recvWindow','signature'}
                        or not query['timestamp'].isdigit() or not query['recvWindow'].isdigit()
                        or not 0<int(query['timestamp'])<2**63 or not 0<int(query['recvWindow'])<=60000
                        or re.fullmatch('[0-9a-f]{64}',query['signature'])is None):
                    raise FundingWireUnavailable('actual original UID signed query differs')
                result=_wire_uid_data(returns['actual_http_text'],response,scope,remaining_bytes)
            else:
                expected=(inventory_query if inventory_role else
                    {k:str(v)for k,v in params.items()if k!='maxRetriesOnFailure'})
                if len(pairs)!=len(expected)or len({k for k,v in pairs})!=len(pairs)or dict(pairs)!=expected:
                    raise FundingWireUnavailable('actual original signed request query differs')
                result=(inventory_owner.inventory_wire_page_data(returns['actual_http_text'],response,scope,role,params,remaining_bytes)
                    if inventory_role else _wire_page_data(returns['actual_http_text'],response,params,remaining_bytes))
            _check_sdk_methods(client,holds);require_current_worker_request(host,binding)
            transport.check_transport(client,transport_hold)
            domain._check_direct_owners(witnesses,fresh=True)
            _check_source_collector(function,code,source_sha)
            return _ActualWirePage(replay._codec().canonical(result,MAX_BODY),host,binding,client,
                outer,frame,thread,role)
        finally:
            if armed and ident()==thread:setter(previous)
            if client is not None:transport.clear_private_request_buffers(client)
            frames.clear();returns.clear();ordered.clear()
            frame=None;outer=None;client=None;response=None;previous=None;fetch_frame=None;fetch2_frame=None;signer=None;api_key=None
            transport_text=None;rest_frame=None;transport_hold=None

    finally:
        frame=None;outer=None;client=None;response=None;fetch_frame=None;fetch2_frame=None;signer=None;api_key=None
        host=None;binding=None;target=None;args=None;kwargs=None
        transport_text=None;rest_frame=None




def finish_funding_wire_collection_data(host,binding,pages,errors,funding,scope,identity,first,second,uid_pages):
    """Original collection clock bound joins separate wire observations, no ACK.

    One actual complete SDK inventory and its final page-one reread must match
    all successful original wire reads. No partial set is a native known zero.
    """
    from trading import futrend_cash_sources as source
    from trading import futrend_cash_allocation_plan_v3 as code_owner
    from trading import futrend_cash_batch_plan as p
    frame=sys._getframe(1);fn=vars(source).get('collect_futrend_cash_sources')
    _path,_raw,top,_sha=code_owner._read_compiled_owner(source);codes=top.get('collect_futrend_cash_sources',[])
    if (type(fn)is not FunctionType or len(codes)!=1 or frame.f_code is not fn.__code__ or frame.f_globals is not vars(source)
            or not code_owner._code_matches_fresh_compile(fn.__code__,codes[0])
            or any(frame.f_locals.get(k)is not v for k,v in (('host',host),('binding',binding),('wire_pages',pages),
                ('wire_errors',errors),('funding',funding),('scope',scope),('identity',identity),('first',first),('second',second),
                ('wire_uid_pages',uid_pages)))):
        raise FundingWireUnavailable('actual original complete wire collection frame required')
    if errors or funding is None:
        return dict(schema=1,kind='original_funding_wire_collection_v1',status='unavailable',
            reason='original_complete_wire_funding_evidence_missing',events=None,source_available_by_ms=None,
            authority_flags=_flags())
    if type(pages)is not list or len(pages)!=len(funding['pages'])+1 or not 1<=len(pages)<=51:
        raise FundingWireUnavailable('complete original wire page inventory differs')
    if (type(uid_pages)is not list or len(uid_pages)!=2
            or any(page.get('kind')!='original_mexc_uid_wire_observation_v2'
                   or page.get('credential_scope_sha256')!=scope['account_scope'] for page in uid_pages)
            or uid_pages[0]['native_account_uid_sha256']!=uid_pages[1]['native_account_uid_sha256']):
        raise FundingWireUnavailable('matching signed native UID before and after funding required')
    declared=funding['pages']+[funding['first_page_recheck']]
    for actual,old in zip(pages,declared):
        if (actual['request_sha256']!=p.digest(dict(old['native_params'],maxRetriesOnFailure=0))
                or actual['sdk_response_sha256']!=old['response_sha256']or actual['metadata']!=old['metadata']):
            raise FundingWireUnavailable('original wire pages do not match actual funding inventory')
    events=[];seen=set();actual_rows={row['event_id']:row for row in funding['payments']}
    for page in pages[:-1]:
        for event in page['events']:
            key=event['event_id']
            if key in seen or key not in actual_rows:raise FundingWireUnavailable('original wire event membership differs')
            old=actual_rows[key]
            if (event['native_row_sha256']!=old['native_row_sha256']or event['settle_time_ms']!=old['settle_time_ms']
                    or event['position_id']!=identity['position_id']
                    or _decimal_fraction(old['cost_usdt'])!=_decimal_fraction(event['funding_scalar_text'])*-1):
                raise FundingWireUnavailable('original wire funding scalar differs from complete DTO')
            seen.add(key);events.append(event)
    if seen!=set(actual_rows):raise FundingWireUnavailable('original wire inventory is incomplete')
    if (type(first)is not tuple or type(second)is not tuple or len(first)!=4 or len(second)!=4
            or any(type(v)is not int for v in first+second)or not 0<first[0]<=first[1]<=second[1]
            or second[2]<first[3]):raise FundingWireUnavailable('original source availability clocks differ')
    result=dict(schema=1,kind='original_funding_wire_collection_v1',status='complete_observation_data',
        scope=dict(scope),entry_id=identity['entry_id'],position_id=identity['position_id'],symbol=identity['symbol'],position_type=identity['position_side'],
        funding_facts_sha256=funding['facts_sha256'],pages=pages,events=events,
        native_account_uid_sha256=uid_pages[0]['native_account_uid_sha256'],native_uid_observations=uid_pages,
        source_observation_lower_ms=first[0],source_available_by_ms=second[1],
        availability_basis='actual original collection clock after native response; not SQL commit/read ACK',
        known_native_zero=False,account_truth_verified=False,position_exclusivity_verified=False,
        network_cache_freedom_verified=False,native_account_uid_verified=False,
        transport_basis='source-bound stock Python Requests boundaries; transitive TLS/socket origins are not attested',
        authority_flags=_flags())
    p.canonical(result,MAX_BODY)
    return result
