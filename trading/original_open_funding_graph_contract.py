"""Closed regular-OPEN funding graph family; no carrier or account grant."""
from trading import original_close_graph_contract as shared

KIND = 'original_futrend_open_funding_graph_event_v1'
SCHEMA = 12
ROOT = 'host.advance_open_funding_row'
FAMILY = dict(name='open_funding_worker',schema=SCHEMA,kind=KIND,root=ROOT,
    caller_kind='private_open_funding_maintenance',facts=('symbol','row'),root_arity=3,
    physical_layout='open_funding_entry',
    fixed={ROOT:('trading.futrend_open_funding_maintenance','_advance_futrend_open_funding_row'),
        'source.read_open_funding_snapshot':('core.database','read_futrend_open_funding_claim_snapshot_db'),
        'source.collect_open_private_funding':('trading.futrend_open_funding_source','collect_open_private_funding'),
        'source.collect_open_legacy_funding':('trading.futrend_open_funding_legacy','collect_open_legacy_funding'),
        'exchange.request_position_funding':('ccxt.base.exchange','Exchange.request'),
        'exchange.fetch_funding_history':('ccxt.mexc','mexc.fetch_funding_history'),
        'exchange.fetch_funding_rate':('ccxt.mexc','mexc.fetch_funding_rate'),
        'exchange.market':('ccxt.base.exchange','Exchange.market')},
    services=frozenset((ROOT,'source.read_open_funding_snapshot',
        'source.collect_open_private_funding','source.collect_open_legacy_funding',
        'exchange.request_position_funding','exchange.fetch_funding_history','exchange.fetch_funding_rate','exchange.market',
        'service.try_consume_api_call','service.record_api_error',
        'clock.availability_time_interval_ms','clock.monotonic_ns')))


def validate_open_funding_graph_event(value):
    result = shared.validate_close_graph_event(value,_family=FAMILY)
    scope,row = result['scope'],result['close_invocation']['caller_facts']['row']
    if (scope['bot']!='FUTREND' or scope['mode']!='LIVE' or scope['venue']!='mexc'
            or scope['market_type']!='swap' or type(row.get('entry_id')) is not str or not row['entry_id']
            or 'futures_physical_close_pending_v1' in row or 'futrend_open_funding_checkpoint_v1' in row):
        raise ValueError('regular OPEN funding cannot borrow a carrier/foreign worker scope')
    service = result['request']['service']
    if (service in ('source.read_open_funding_snapshot','source.collect_open_private_funding',
            'source.collect_open_legacy_funding') and result['phase']=='completion'
            and result['outcome']['status']=='returned'):
        _,_,_,returned = shared.document_parts(result['document_after'],after=True)
        returned = shared.document_plain_value(result['document_after'],returned)
        if service=='source.read_open_funding_snapshot':
            if (type(returned) is not dict or set(returned)!={'schema','kind','scope','claim','row','claim_sha256'}
                    or type(returned['schema']) is not int or returned['schema']!=1
                    or returned['kind']!='original_futrend_open_funding_claim_snapshot_v1'
                    or not shared._same(returned['scope'],{key:scope[key] for key in ('bot','mode','venue','account_scope')})
                    or type(returned['claim']) is not dict or type(returned['row']) is not dict
                    or type(returned['claim'].get('extra_json')) is not dict
                    or 'futures_physical_close_pending_v1' in returned['row']
                    or 'futures_physical_close_pending_v1' in returned['claim']['extra_json']
                    or returned['claim'].get('bot_name')!='FUTREND' or returned['claim'].get('state')!='OPEN'
                    or returned['claim'].get('symbol')!=result['close_invocation']['caller_facts']['symbol'].split('/')[0]
                    or returned['row'].get('entry_id')!=row['entry_id']
                    or not shared._hex(returned['claim_sha256'],64)):
                raise ValueError('regular OPEN graph has another actual six-key SQL return')
        elif returned is not None:
            expected_kind = ('open_private_funding_observation_v1' if service.endswith('private_funding')
                else 'open_legacy_funding_observation_v1')
            if (type(returned) is not dict or type(returned.get('schema')) is not int or returned['schema']!=1
                    or returned.get('kind')!=expected_kind
                    or not shared._same(returned.get('scope'),{key:scope[key] for key in ('bot','mode','venue','account_scope')})
                    or not shared._hex(returned.get('claim_sha256'),64)):
                raise ValueError('regular OPEN graph has another actual collector return')
    if service in ('service.try_consume_api_call','service.record_api_error'):
        _,args,kwargs,_ = shared.document_parts(result['document_before'])
        values = shared.document_plain_value(result['document_before'],args)
        options = shared.document_plain_value(result['document_before'],kwargs)
        if not values or values[0] not in ('fetch_funding_history','estimate_funding_rate'):
            raise ValueError('regular OPEN funding has another actual admission endpoint')
        from trading.original_service_dto import validate_service_response_packet
        if service=='service.try_consume_api_call':
            expected={'return_reservation':True}
            if values[0]=='estimate_funding_rate':
                expected['critical']=False
            if (len(values)!=1 or options!=expected or options.get('return_reservation') is not True
                    or values[0]=='estimate_funding_rate' and options.get('critical') is not False):
                raise ValueError('regular OPEN funding requires its original noncritical reservation')
            if result['phase']=='completion' and result['outcome']['status']=='returned':
                _,_,_,returned = shared.document_parts(result['document_after'],after=True)
                validate_service_response_packet(service,
                    shared.document_plain_value(result['document_after'],returned),options)
        else:
            if len(values)!=2 or options:
                raise ValueError('regular OPEN error requires its actual endpoint/reservation')
            validate_service_response_packet('service.try_consume_api_call',values[1],{'return_reservation':True})
    return result


def validate_open_funding_graph_pair(request,completion):
    validate_open_funding_graph_event(request)
    validate_open_funding_graph_event(completion)
    return shared.validate_close_graph_pair(request,completion,_family=FAMILY)
