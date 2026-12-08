"""Closed CROSS original market-consumption data. JSON is never an issuer."""
import math
from trading.original_persistence_receipts import canonical, digest
from trading.original_cross_receipt_contract import OBSERVATION_FLAGS, _domain, _interval, _same
from trading.native_finance_receipt_contract import _shape, _hex, _text

KIND='original_cross_market_observation_v1'
RECEIPT_KIND='original_cross_market_receipt_v1'
MAX_BYTES=2*1024*1024
MAX_RECORDS=256
ROWS_PER_FRAGMENT=32
STAGES=('sdk_fragment','native_fragment','parse','guard','cache_write','universe','target','macro','book','context','quality','feature_link')
COMMON={'schema_version','kind','observation_id','scope','operation_id','invocation_id',
    'basket_operation_id','entry_id','caller_loaded','observed_interval','verification_flags','stage','data'}
SDK_ROLES=('tickers','ohlcv','funding','book')
DATA_KEYS={
 'sdk_fragment':{'sample_id','role','receiver_id','target_sha256','request','fragment_index',
    'expected_fragments','total_rows','total_bytes','projection_sha256','rows'},
 'parse':{'source','symbol','interval_ms','now_ms','closes','rows_sha256','parser_target_sha256','parser_alias_verified'},
 'guard':{'name','args','kwargs','result','target_sha256'},
 'cache_write':{'symbol','write_generation','source','value','current_universe_sample_id'},
 'universe':{'sample_id','complete','reasons','sdk_samples','parse_refs','guard_refs','cache_refs',
    'lookback','need','universe_limit','min_volume','max_funding','candidates','prices','symbol_map',
    'quote_volumes','funding_basis','market_metadata'},
 'target':{'universe','prices_sha256','params','recent_returns','completed_crash_flat_slot','book','target_sha256'},
 'macro':{'universe','target','prices_sha256','quote_volumes','funding_basis','book','outputs','target_sha256'},
 'book':{'source','symbol','direction','book','exec_price','spread_pct','unavailable','receipt_monotonic',
    'prepared','original_timestamp_valid'},
 'context':{'symbol','direction','universe','target','macro','lookback_hours','target_side_count','context','funding_basis'},
 'quality':{'symbol','direction','context','spread_pct','max_spread_pct','max_funding_pct',
    'is_claimed_policy_value','is_claimed_native_read_verified','score','score_error','target_sha256'},
 'feature_link':{'raw21_ref','universe','target','macro','book','context','quality','funding_basis','source_reasons'},
}


def plain(value, *, limit=MAX_BYTES):
    pending=[(value,0)];count=0
    while pending:
        item,depth=pending.pop();count+=1
        if count>8192 or depth>16:raise ValueError('bounded CROSS market tree required')
        if item is None or type(item)is bool:continue
        if type(item)is int:
            if item.bit_length()>256:raise ValueError('bounded market integer required')
        elif type(item)is float:
            if not math.isfinite(item):raise ValueError('nonfinite market datum remains unavailable')
        elif type(item)is str:
            if len(item)>65536:raise ValueError('market string bound')
        elif type(item)is dict:
            if len(item)>2048 or any(type(k)is not str or len(k)>160 for k in item):raise ValueError('market map bound')
            pending.extend((child,depth+1)for pair in item.items()for child in pair)
        elif type(item)in (list,tuple):
            if len(item)>2048:raise ValueError('market sequence bound')
            pending.extend((child,depth+1)for child in item)
        else:raise ValueError('plain original market data required')
    result=canonical(value)
    if len(result)>limit:raise ValueError('CROSS market byte bound')
    return result


def ref(value, *, nullable=False):
    if value is None and nullable:return
    _shape(value,('id','sha256'));_hex(value['id'],32);_hex(value['sha256'])


def validate_original_cross_market_observation(value):
    _shape(value,COMMON);_same(value['schema_version'],1);_same(value['kind'],KIND)
    if type(value['schema_version'])is not int:raise ValueError('market schema integer required')
    _domain(value['scope']);_hex(value['observation_id'],32)
    for name in ('operation_id','invocation_id'):_text(value[name],256)
    if value['basket_operation_id']is not None:_hex(value['basket_operation_id'],32)
    if value['entry_id']is not None:_text(value['entry_id'],64)
    _interval(value['observed_interval']);_same(value['verification_flags'],OBSERVATION_FLAGS)
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'))
    if value['caller_loaded']['module']!='core.cross_bot':raise ValueError('original CROSS caller required')
    if value['caller_loaded']['qualname']not in (
        'CrossBot._rebalance_tick','CrossBot._fetch_universe_prices','CrossBot._funding_ok',
        'CrossBot._cross_entry_book','CrossBot._cross_entry_quality_context','CrossBot._calculate_cross_entry_quality','CrossBot._open_leg'):
        raise ValueError('closed original market caller role required')
    _hex(value['caller_loaded']['manifest_sha256'])
    stage=value['stage']
    if stage not in STAGES:raise ValueError('closed CROSS market stage required')
    data=value['data'];_shape(data,DATA_KEYS[stage]);plain(data)
    if stage=='native_fragment':
        _validate_native_market_fragment(data)
        return value
    if stage=='sdk_fragment':
        for name in ('sample_id','receiver_id'):_hex(data[name],32)
        for name in ('target_sha256','projection_sha256'):_hex(data[name])
        if data['role']not in SDK_ROLES:raise ValueError('closed original SDK role required')
        for name in ('fragment_index','expected_fragments','total_rows','total_bytes'):
            if type(data[name])is not int:raise ValueError('exact integer fragment metadata required')
        if not (1<=data['expected_fragments']<=MAX_RECORDS and 0<=data['fragment_index']<data['expected_fragments']
                and 0<=data['total_rows']<=8192 and 0<data['total_bytes']<=MAX_BYTES):
            raise ValueError('CROSS fragment declaration bound')
        if type(data['rows'])is not list or len(data['rows'])>ROWS_PER_FRAGMENT:raise ValueError('bounded native fragment rows required')
        _shape(data['request'],('symbol','timeframe','limit'))
        if data['request']['symbol']is not None:_text(data['request']['symbol'],80)
        if data['request']['timeframe']not in (None,'1h'):raise ValueError('original CROSS timeframe differs')
        if data['request']['limit']is not None and(type(data['request']['limit'])is not int or not 0<data['request']['limit']<=2048):raise ValueError('native request limit bound')
        for row in data['rows']:_projected_row(data['role'],row)
    elif stage=='parse':
        ref(data['source']);_text(data['symbol'],80);_hex(data['rows_sha256']);_hex(data['parser_target_sha256']);_same(data['parser_alias_verified'],True)
        for name in ('interval_ms','now_ms'):
            if type(data[name])not in (int,float)or not math.isfinite(data[name])or data[name]<=0:raise ValueError('actual parser clock/interval operand required')
    elif stage=='guard':
        if data['name']not in ('_is_crypto_base','is_blacklisted','is_claimed_by_other','market_active_cache','funding_ok','explicit_trade_symbol_matches'):raise ValueError('closed consumed guard role')
        if type(data['args'])is not list or type(data['kwargs'])is not dict:raise ValueError('actual guard argument hull')
        if data['name']=='_is_crypto_base':
            if len(data['args'])!=1:raise ValueError('exact crypto base guard argument')
            _text(data['args'][0],80)
            if data['kwargs']:
                _shape(data['kwargs'],('market_noncrypto',))
                if type(data['kwargs']['market_noncrypto'])is not bool:raise ValueError('actual market classification must be boolean')
        if data['name']=='market_active_cache':
            if data['result']is not None and type(data['result'])is not bool:raise ValueError('native cached active operand')
        elif type(data['result'])is not bool:raise ValueError('actual boolean control operand required')
        if data['name']=='explicit_trade_symbol_matches':
            if len(data['args'])!=2:raise ValueError('exact original symbol checker arguments')
            _shape(data['args'][0],('symbol',));_symbol_operand(data['args'][0]['symbol']);_text(data['args'][1],80)
            _same(data['kwargs'],{})
        _hex(data['target_sha256'])
    elif stage=='cache_write':
        _text(data['symbol'],80);_hex(data['write_generation'],32);ref(data['source']);_hex(data['current_universe_sample_id'],32)
        if type(data['value'])not in (int,float)or not math.isfinite(data['value']):raise ValueError('native funding write scalar required')
    elif stage=='universe':
        _hex(data['sample_id'],32)
        if type(data['complete'])is not bool:raise ValueError('explicit universe completeness required')
        for name in ('sdk_samples','parse_refs','guard_refs','cache_refs'):
            if type(data[name])is not list or len(data[name])>MAX_RECORDS:raise ValueError('bounded source refs required')
            for item in data[name]:ref(item)
    elif stage in ('target','macro'):
        ref(data['universe']);_hex(data['prices_sha256']);_hex(data['target_sha256'])
        if stage=='macro':ref(data['target'])
    elif stage=='book':
        ref(data['source'],nullable=True)
        if type(data['unavailable'])is not bool or type(data['prepared'])is not bool:raise ValueError('explicit original book branch required')
    elif stage=='context':
        for name in ('universe','target','macro'):ref(data[name])
    elif stage=='quality':
        _hex(data['target_sha256'])
        if type(data['score_error'])is not bool:raise ValueError('explicit original quality error required')
        _same(data['is_claimed_native_read_verified'],False)
    elif stage=='feature_link':
        ref(data['raw21_ref'])
        for name in ('universe','target','macro','book','context','quality'):ref(data[name],nullable=True)
    return value


def assemble_market_fragments(observations):
    """After full receipt validation; duplicate indices are never completeness."""
    if type(observations)is not list or not observations:raise ValueError('market fragments missing')
    first=observations[0]['data'];expected=first['expected_fragments']
    if len(observations)!=expected:raise ValueError('market fragment count incomplete')
    headers={k:v for k,v in first.items()if k not in ('rows','fragment_index')}
    fragments={}
    for value in observations:
        validate_original_cross_market_observation(value);data=value['data']
        if value['stage']!='sdk_fragment':raise ValueError('native SDK fragments required')
        _same({k:v for k,v in data.items()if k not in ('rows','fragment_index')},headers)
        if data['fragment_index']in fragments:raise ValueError('duplicate native fragment index')
        fragments[data['fragment_index']]=data['rows']
    if set(fragments)!=set(range(expected)):raise ValueError('market fragment indices incomplete')
    rows=[row for index in range(expected)for row in fragments[index]]
    payload=dict(role=first['role'],receiver_id=first['receiver_id'],target_sha256=first['target_sha256'],request=first['request'],rows=rows)
    serialized=plain(payload)
    if len(rows)!=first['total_rows']or len(serialized)!=first['total_bytes']or digest(payload)!=first['projection_sha256']:
        raise ValueError('native market projection total/digest mismatch')
    return payload


def _financial(value):
    import re
    if value is None or type(value)is bool:return
    if type(value)is int and value.bit_length()<=256:return
    if type(value)is float and math.isfinite(value):return
    if type(value)is str and len(value)<=128 and re.fullmatch(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?',value):return
    raise ValueError('bounded native financial scalar required')


def _symbol(value):
    import re
    if value is None:return
    if type(value)is str and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9/_:.-]{0,79}',value):return
    raise ValueError('closed native market symbol required')


def _projected_row(role,row):
    if role=='ohlcv':
        if type(row)is not list or not 5<=len(row)<=8:raise ValueError('native candle projection shape')
        for value in row:_financial(value)
    elif role=='tickers':
        _shape(row,('key','symbol','quote_volume','info_symbol'))
        for key in ('key','info_symbol'):_symbol(row[key])
        _symbol_operand(row['symbol'])
        _financial(row['quote_volume'])
    elif role=='funding':
        _shape(row,('symbol','funding_rate','funding_timestamp','native_symbol','native_interval','native_next_update'))
        for key in ('symbol','native_symbol'):_symbol(row[key])
        for key in ('funding_rate','funding_timestamp','native_interval','native_next_update'):_financial(row[key])
    elif role=='book':
        _shape(row,('symbol','info_symbol','timestamp','bids','asks'))
        _symbol_operand(row['symbol']);_symbol(row['info_symbol'])
        _financial(row['timestamp'])
        for side in ('bids','asks'):
            if type(row[side])is not list or len(row[side])>5:raise ValueError('bounded original book levels')
            for level in row[side]:
                if type(level)is not list or not 2<=len(level)<=3:raise ValueError('native book level shape')
                for item in level:_financial(item)


def _symbol_operand(value):
    if value is None or type(value)is str and len(value)<=160:return
    raise ValueError('bounded exact original symbol operand required')


NATIVE_DATA_KEYS={'sample_id','role','receiver_id','target_sha256','request','native_sources',
    'shared_sources','routes','catalog','complete','reasons','expected_fragments','total_rows',
    'total_bytes','native_sha256','fragment_index','rows'}


def _validate_native_market_fragment(data):
    _shape(data,NATIVE_DATA_KEYS)
    for name in('sample_id','receiver_id'):_hex(data[name],32)
    for name in('target_sha256','native_sha256'):_hex(data[name])
    if data['role']not in SDK_ROLES:raise ValueError('closed native public role required')
    for name in('fragment_index','expected_fragments','total_rows','total_bytes'):
        if type(data[name])is not int:raise ValueError('exact native fragment declaration required')
    if not(1<=data['expected_fragments']<=MAX_RECORDS and 0<=data['fragment_index']<data['expected_fragments']
            and 0<=data['total_rows']<=4096 and 0<data['total_bytes']<=MAX_BYTES):
        raise ValueError('native source manifest bound')
    _shape(data['request'],('symbol','timeframe','limit'))
    if data['request']['symbol']is not None:_text(data['request']['symbol'],80)
    if data['request']['timeframe']not in(None,'1h'):raise ValueError('actual native source timeframe required')
    if data['request']['limit']is not None and(type(data['request']['limit'])is not int or not 0<data['request']['limit']<=2048):raise ValueError('native requested limit bound')
    if type(data['complete'])is not bool:raise ValueError('explicit native completeness required')
    expected=[]if data['complete']else['original_native_parse_or_source_join_unfinished']
    if data['reasons']!=expected:raise ValueError('closed native completeness reason required')
    for name in('native_sources','shared_sources'):
        if type(data[name])is not dict or not 1<=len(data[name])<=64:raise ValueError('closed native source profiles required')
        for key,value in data[name].items():_text(key,80);_hex(value)
    if set(data['native_sources'])!={'target','fetch','parser','catalog_fetch','catalog_default','catalog_load','catalog_set'}:
        raise ValueError('complete native public code inventory required')
    if type(data['routes'])is not list or not 1<=len(data['routes'])<=16:raise ValueError('bounded actual native routes required')
    for route in data['routes']:
        _shape(route,('path','public_params','native_return_ns'))
        if route['path']not in('/api/v2/mix/market/tickers','/api/v2/mix/market/candles',
                '/api/v2/mix/market/history-candles','/api/v2/mix/market/merge-depth',
                '/api/v2/mix/market/current-fund-rate','/api/v2/mix/market/contracts','/api/v2/spot/public/symbols'):
            raise ValueError('closed original native public route required')
        if type(route['native_return_ns'])is not int or route['native_return_ns']<0:raise ValueError('actual raw return coordinate required')
        if type(route['public_params'])is not dict or set(route['public_params'])-{'productType','symbol','granularity','limit','startTime','endTime','kLineType'}:raise ValueError('public request operands only')
        for key,value in route['public_params'].items():_text(value,256)
    if data['catalog']is not None:
        _shape(data['catalog'],('actual_load_observed','rows'));_same(data['catalog']['actual_load_observed'],True)
        if type(data['catalog']['rows'])is not int or not 0<=data['catalog']['rows']<=4096:raise ValueError('actual native catalog row count required')
    if type(data['rows'])is not list or len(data['rows'])>ROWS_PER_FRAGMENT:raise ValueError('bounded native fragment required')
    for row in data['rows']:
        _native_market_row(data['role'],row,len(data['routes']))
        if data['complete'] and row['kind']in('raw_only','catalog_only'):raise ValueError('unfinished rows cannot be complete')
        if not data['complete'] and row['kind']in('mapped','catalog'):raise ValueError('unfinished source cannot certify unified mapping')


def _native_market_row(role,row,route_count):
    _shape(row,('kind','native','unified','raw_location'))
    if row['kind']not in('mapped','catalog','raw_only','catalog_only'):raise ValueError('closed native mapping row required')
    location=row['raw_location'];_shape(location,('response','path'))
    if type(location['response'])is not int or not 0<=location['response']<route_count:raise ValueError('actual original raw response required')
    if type(location['path'])is not list or len(location['path'])>12:raise ValueError('bounded native raw row location required')
    for part in location['path']:
        if type(part)is int and 0<=part<=2048:continue
        _text(part,80)
    plain(row['native']);plain(row['unified'])
    _native_public_fields('catalog'if row['kind']in('catalog','catalog_only')else role,row['native'])
    if row['kind']=='mapped':_projected_row(role,row['unified'])
    elif row['kind']=='catalog':
        _shape(row['unified'],('id','symbol','active','type','spot','swap','linear','inverse','base','quote','settle'))
        for name in('active','spot','swap','linear','inverse'):
            if row['unified'][name]is not None and type(row['unified'][name])is not bool:raise ValueError('native catalog boolean required')
    elif row['unified']is not None:raise ValueError('unfinished native source cannot invent unified output')


def native_market_payload_bytes(payload):
    """Bound each row before whole-body hash; existing fragment limits stay."""
    if type(payload)is not dict or type(payload.get('rows'))is not list or len(payload['rows'])>4096:raise ValueError('bounded native source body required')
    plain({key:value for key,value in payload.items()if key!='rows'})
    for row in payload['rows']:_native_market_row(payload['role'],row,len(payload['routes']))
    raw=canonical(payload)
    if len(raw)>MAX_BYTES:raise ValueError('native source body byte bound')
    return raw


def assemble_native_market_fragments(observations):
    if type(observations)is not list or not observations:raise ValueError('native source fragments missing')
    first=observations[0]['data'];headers={k:v for k,v in first.items()if k not in('fragment_index','rows')}
    pieces={}
    for value in observations:
        validate_original_cross_market_observation(value)
        if value['stage']!='native_fragment':raise ValueError('closed native source fragments required')
        data=value['data'];_same({k:v for k,v in data.items()if k not in('fragment_index','rows')},headers)
        if data['fragment_index']in pieces:raise ValueError('duplicate native source fragment')
        pieces[data['fragment_index']]=data['rows']
    if set(pieces)!=set(range(first['expected_fragments'])):raise ValueError('incomplete native source fragment set')
    rows=[row for index in range(first['expected_fragments'])for row in pieces[index]]
    payload={key:value for key,value in first.items()if key not in('fragment_index','expected_fragments','total_rows','total_bytes','native_sha256','rows')}
    payload['rows']=rows;raw=native_market_payload_bytes(payload)
    if len(rows)!=first['total_rows']or len(raw)!=first['total_bytes']or digest(payload)!=first['native_sha256']:raise ValueError('native source manifest/body differs')
    return payload



def _native_public_fields(role,row):
    if role=='ohlcv':
        if type(row)is not list or not 6<=len(row)<=8:raise ValueError('actual native OHLCV raw fields required')
        for value in row:_financial(value)
        return
    fields={'tickers':{'symbol','ts','quoteVolume','turnover24h','baseVolume','volume24h','open24h','openPrice24h','lastPr','lastPrice','high24h','low24h','bidPr','askPr','change24h'},
        'funding':{'symbol','ts','fundingRate','fundingRateInterval','ratePeriod','nextUpdate','nextFundingTime'},
        'book':{'symbol','ts','bids','asks'},'catalog':{'symbol','symbolStatus','status','symbolType','baseCoin','quoteCoin'}}[role]
    if type(row)is not dict or set(row)-fields:raise ValueError('closed consumed native public fields required')
    names={'symbol','symbolStatus','status','symbolType','baseCoin','quoteCoin'}
    for name,value in row.items():
        if name in names:_symbol(value)
        elif name in('bids','asks'):
            if type(value)is not list or len(value)>5:raise ValueError('actual native book level bound')
            for level in value:
                if type(level)is not list or not 2<=len(level)<=3:raise ValueError('native book tuple shape')
                for item in level:_financial(item)
        else:_financial(value)

DATA_KEYS['native_fragment']=NATIVE_DATA_KEYS
