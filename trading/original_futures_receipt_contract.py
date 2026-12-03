"""Closed original FUTURES software observations; no account/cash authority."""
from importlib import import_module

from trading.native_finance_receipt_contract import (
    _shape, _hex, _scope, _text, _equal, FALSE_FLAGS,
)
from trading.original_persistence_receipts import canonical, digest


OBSERVATION_SPECS = {
    'original_futures_entry_admin_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation','validate_original_futures_entry_admin',
        'original_futures_entry_admin_observation_v1'),
    'original_futures_market_source_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation','validate_original_futures_market_source',
        'original_futures_market_source_observation_v1'),
    'original_futures_public_source_link_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation','validate_original_futures_public_source_link',
        'original_futures_public_source_link_observation_v1'),
    'original_futures_public_source_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation','validate_original_futures_public_source',
        'original_futures_public_source_observation_v1'),
    'original_futures_private_cost_read_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation','validate_original_futures_private_cost_read',
        'original_futures_private_cost_read_observation_v1'),
    'original_futures_fragment_cost_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation','validate_original_futures_fragment_cost',
        'original_futures_fragment_cost_observation_v1'),
    'original_futures_feature_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation', 'validate_original_futures_observation',
        'original_futures_feature_observation_v1'),
    'original_futures_decision_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation', 'validate_original_futures_observation',
        'original_futures_decision_observation_v1'),
    'original_futures_entry_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation', 'validate_original_futures_observation',
        'original_futures_entry_observation_v1'),
    'original_futures_promotion_receipt_v1': ('trading.original_futures_runtime_capture',
        'inspect_original_futures_observation', 'validate_original_futures_observation',
        'original_futures_promotion_observation_v1'),
    'original_futures_state_receipt_v1': ('trading.original_futures_state_capture',
        'inspect_original_futures_state_observation', 'validate_original_futures_state_observation',
        'original_futures_state_write_observation_v1'),
}


def validate_original_futures_receipt(value):
    _shape(value, ('schema_version','kind','record_id','operation_id','invocation_id',
        'request_sha256','source_policy_sha256','scope','generation','producer_id',
        'observation','observation_sha256','verification_flags'))
    if type(value['schema_version']) is not int or value['schema_version'] != 3:
        raise ValueError('original futures receipt schema required')
    if value['kind'] not in OBSERVATION_SPECS:
        raise ValueError('closed original futures receipt kind required')
    _hex(value['record_id'],32)
    for key in ('operation_id','invocation_id','producer_id'):
        _text(value[key],256)
    for key in ('request_sha256','source_policy_sha256','observation_sha256'):
        _hex(value[key])
    _text(value['generation'],256,nullable=True)
    _scope(value['scope'])
    if value['scope']['bot'] != 'FUTURES' or value['scope']['market_type'] != 'swap':
        raise ValueError('explicit FUTURES swap receipt required')
    _equal(value['verification_flags'],FALSE_FLAGS)
    module,_,validator,kind=OBSERVATION_SPECS[value['kind']]
    observation=getattr(import_module(module),validator)(value['observation'])
    if observation['kind'] != kind:
        raise ValueError('original futures observation kind differs')
    _equal(observation['scope'],value['scope'])
    if value['generation'] is not None and value['generation'] != observation['entry_id']:
        raise ValueError('original futures receipt entry generation differs')
    if value['observation_sha256'] != digest(observation):
        raise ValueError('original futures observation digest differs')
    canonical(value)
    return value
