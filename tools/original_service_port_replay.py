"""Consume one recorded native service-port pair with the existing replay codec.

This is a bounded adapter for explicitly covered ports. It neither replays
the complete private caller nor submits an exchange order or native write.
"""
from __future__ import annotations

from trading.original_persistence_receipts import canonical
from trading.original_service_port_contract import validate_port_event


def _encode_operands(service, value):
    from types import MethodType, SimpleNamespace
    from tools.futrend_caller_replay import (_encode, _Host, _Reference, _Operation,
                                             ApiCallReservation)
    from trading.futrend_io_contract import encode_argument
    from trading.original_service_dto import encode_service_argument

    def special(item):
        converted = encode_service_argument(item)
        if converted is not NotImplemented:
            return converted
        if (service == 'service.portfolio_limits_from_config' and type(item) is MethodType
                and type(item.__self__) is _Host and item.__func__ is _Host.C):
            return {'callback': 'host.C'}
        if isinstance(item, (_Reference, _Operation, SimpleNamespace, ApiCallReservation)):
            return _encode(item)
        return NotImplemented
    return encode_argument(value, special_adapter=special)


def replay_original_port_result(pair, service, args, kwargs=None):
    """Require matching frozen operands and all linked evidence at the cutoff."""
    from tools.futrend_caller_replay import _decode, _validate_native_return
    if (type(pair) is not dict or pair.get('state') != 'RECORDED'
            or pair.get('linked_evidence_available_at_cutoff') is not True
            or any(pair.get(name) is not False for name in (
                'original_first_ack_verified', 'full_private_io_coverage_verified',
                'source_authority_verified', 'account_truth_verified', 'promotion_eligible'))):
        raise ValueError('native port replay needs a retained, timely unqualified pair')
    request = validate_port_event(pair.get('request'))
    completion = validate_port_event(pair.get('completion'))
    if request['kind'] in {'original_retry_port_event_v1', 'original_fetch_port_event_v1'}:
        raise ValueError('native retry replay requires its complete callback graph')
    variable = {'phase', 'record_id', 'observation', 'outcome', 'leaf_records', 'leaf_capture_failures'}
    if (request['phase'] != 'request' or completion['phase'] != 'completion'
            or completion['leaf_capture_failures']
            or canonical({k: v for k, v in request.items() if k not in variable})
            != canonical({k: v for k, v in completion.items() if k not in variable})):
        raise ValueError('native port replay request/completion mismatch')
    expected_leaves = [{**leaf, 'state': 'RECORDED'} for leaf in completion['leaf_records']]
    if (any(leaf['queued'] is not True for leaf in completion['leaf_records'])
            or canonical(pair.get('leaf_records')) != canonical(expected_leaves)):
        raise ValueError('native port replay linked evidence is incomplete')
    frozen = request['request']
    if (service != frozen['service'] or canonical(_encode_operands(service, args)) != canonical(frozen['args'])
            or canonical(_encode_operands(service, {} if kwargs is None else kwargs)) != canonical(frozen['kwargs'])):
        raise ValueError('native port replay operands differ from the original pre-mutation request')
    outcome = completion['outcome']
    if outcome['status'] not in ('returned', 'raised'):
        raise ValueError('native port replay outcome was not representable')
    if outcome['status'] == 'raised' and outcome['response']['error'] in {'KeyboardInterrupt', 'SystemExit'}:
        raise ValueError('native control interruption is recorded but not replayable')
    response = _decode(outcome['response'])
    _validate_native_return(frozen, response)
    if isinstance(response, BaseException):
        raise response
    return response
