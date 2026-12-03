"""Read one held FUTREND admin observation and genuine receipt delivery."""
import sys
from types import FunctionType,ModuleType
from trading.original_persistence_receipts import canonical,digest


def read_original_futrend_admin(observation,delivery):
    from trading.native_training_qualification import _origin
    matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    module=sys.modules.get('trading.loaded_code_identity')
    if type(module) is not ModuleType:raise ValueError('original matcher module required')
    ns=vars(module);klass=ns.get('FrozenFunction');code=matcher.__code__;glob=matcher.__globals__
    if (type(matcher) is not FunctionType or type(klass) is not type or vars(klass).get('matches') is not matcher
            or glob is not ns or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
            or matcher.__closure__ is not None):raise ValueError('original matcher required')
    def checked(binding,target):
        if (sys.modules.get('trading.loaded_code_identity') is not module or vars(module) is not ns
                or ns.get('FrozenFunction') is not klass or vars(klass).get('matches') is not matcher
                or matcher.__code__ is not code or matcher.__globals__ is not glob
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
                or matcher.__closure__ is not None or type(binding) is not klass):
            raise ValueError('held reader matcher changed')
        return matcher(binding,target)
    specs=(('trading.original_futrend_admin_capture','inspect_original_futrend_admin_observation'),
        ('trading.original_futrend_admin_capture','inspect_original_futrend_admin_facts'),
        ('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery'),
        ('trading.original_futrend_admin_receipt_contract','validate_original_futrend_admin_receipt'))
    heads=[]
    for mod,name in specs:
        fn,binding=_origin(mod,name)
        loaded=sys.modules.get(mod)
        if type(loaded) is not ModuleType or vars(loaded).get(name) is not fn or not checked(binding,fn):
            raise ValueError('actual original reader source required')
        heads.append((mod,loaded,name,fn,binding))
    mod,loaded,name,fn,binding=heads[0]
    if sys.modules.get(mod) is not loaded or vars(loaded).get(name) is not fn or not checked(binding,fn):raise ValueError('admin inspector changed before call')
    opaque_facts=fn(observation)
    mod,loaded,name,fn,binding=heads[1]
    if sys.modules.get(mod) is not loaded or vars(loaded).get(name) is not fn or not checked(binding,fn):raise ValueError('admin facts converter changed before call')
    observed=fn(opaque_facts)
    mod,loaded,name,fn,binding=heads[2]
    if sys.modules.get(mod) is not loaded or vars(loaded).get(name) is not fn or not checked(binding,fn):raise ValueError('delivery inspector changed before call')
    native=fn(delivery).to_native()
    mod,loaded,name,fn,binding=heads[3]
    if sys.modules.get(mod) is not loaded or vars(loaded).get(name) is not fn or not checked(binding,fn):raise ValueError('receipt validator changed before call')
    record=fn(native['source_record'])
    if (native['kind']!='native_finance_receipt_delivery_v1' or native['record_id']!=record['record_id']
            or native['record_sha256']!=digest(record) or record['observation_sha256']!=digest(observed)
            or canonical(record['observation'])!=canonical(observed)):
        raise ValueError('actual original admin delivery/observation differs')
    for mod,loaded,name,fn,binding in heads:
        if sys.modules.get(mod) is not loaded or vars(loaded).get(name) is not fn or not checked(binding,fn):
            raise ValueError('actual original reader source changed')
    return dict(kind='original_futrend_admin_read_v2' if 'scope_version' in observed['scope'] else 'original_futrend_admin_read_v1',observation=observed,
        receipt_record_id=record['record_id'],native_delivery_observed=True,
        first_witness_commit_verified=native['persistence_observation']['first_witness_commit_verified'],
        source_authority_verified=False,account_truth_verified=False,setting_verified=False,
        fill_verified=False,cash_verified=False,finance_verified=False,serving_authorized=False)
