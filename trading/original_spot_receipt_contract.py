"""Closed receipts for original SPOT/TREND software observations only."""
from trading.native_finance_receipt_contract import _shape, _hex, _scope, _text, _equal, FALSE_FLAGS
from trading.original_persistence_receipts import canonical, digest

OBSERVATION_SPECS = {
    'original_spot_recovery_read_receipt_v1': ('trading.original_spot_recovery_read_capture',
        'inspect_original_spot_recovery_read_observation','validate_original_spot_recovery_read_observation',
        'original_spot_recovery_read_observation_v1'),
    'original_spot_public_producer_receipt_v1': ('trading.original_spot_runtime_capture',
        'inspect_original_spot_observation','validate_original_spot_observation',
        'original_spot_public_producer_observation_v1'),
    'original_spot_upstream_receipt_v1': ('trading.original_spot_runtime_capture',
        'inspect_original_spot_observation','validate_original_spot_observation',
        'original_spot_upstream_observation_v1'),
    'original_spot_acquisition_state_receipt_v1': ('trading.original_spot_state_capture',
        'inspect_original_spot_state_observation','validate_original_spot_state_observation',
        'original_spot_state_write_observation_v3'),
    'original_spot_cash_read_receipt_v1': ('trading.original_spot_entry_capture',
        'inspect_original_spot_entry_observation','validate_original_spot_entry_observation',
        'original_spot_cash_read_observation_v1'),
    'original_spot_feature_receipt_v1': ('trading.original_spot_runtime_capture',
        'inspect_original_spot_observation', 'validate_original_spot_observation',
        'original_spot_feature_observation_v1'),
    'original_spot_admission_receipt_v1': ('trading.original_spot_runtime_capture',
        'inspect_original_spot_observation', 'validate_original_spot_observation',
        'original_spot_admission_observation_v1'),
    'original_spot_state_receipt_v1': ('trading.original_spot_state_capture',
        'inspect_original_spot_state_observation', 'validate_original_spot_state_observation',
        'original_spot_state_write_observation_v2'),
    'original_spot_entry_fill_receipt_v1': ('trading.original_spot_entry_capture',
        'inspect_original_spot_entry_observation', 'validate_original_spot_entry_observation',
        'original_spot_entry_fill_observation_v1'),
    'original_spot_entry_promotion_receipt_v1': ('trading.original_spot_entry_capture',
        'inspect_original_spot_entry_observation', 'validate_original_spot_entry_observation',
        'original_spot_entry_promotion_observation_v1'),
}


def validate_original_spot_receipt(value):
    _shape(value, ('schema_version','kind','record_id','operation_id','invocation_id',
        'request_sha256','source_policy_sha256','scope','generation','producer_id',
        'observation','observation_sha256','verification_flags'))
    if type(value['schema_version']) is not int or value['schema_version']!=3:
        raise ValueError('original spot receipt schema required')
    if value['kind'] not in OBSERVATION_SPECS:raise ValueError('original spot receipt kind required')
    _hex(value['record_id'],32)
    for key in ('operation_id','invocation_id','producer_id'):_text(value[key],256)
    for key in ('request_sha256','source_policy_sha256','observation_sha256'):_hex(value[key])
    _text(value['generation'],256,nullable=True);_scope(value['scope'])
    _equal(value['verification_flags'],FALSE_FLAGS)
    from importlib import import_module
    module,_,validator,kind=OBSERVATION_SPECS[value['kind']]
    observation=getattr(import_module(module),validator)(value['observation'])
    if observation['kind']!=kind:raise ValueError('original spot receipt observation kind differs')
    _equal(observation['scope'],value['scope'])
    if value['generation'] is not None and value['generation']!=observation['entry_id']:
        raise ValueError('original spot receipt entry generation differs')
    if value['observation_sha256']!=digest(observation):
        raise ValueError('original spot observation digest differs')
    canonical(value)
    return value
