"""Exact original research-reader compatibility, never native/account authority.

The ten historical manifests are static metadata copied from pinned M0 source
and independently read-qualified original Golden evidence. No historical code
or external profile file is loaded. An exact historical hit needs no target
import. Other variants of the same closed roles must match today's actual
loaded Python callable via the original freeze_function codec.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
import hashlib
import importlib
import json
import re
from types import MappingProxyType
from typing import Literal

from trading.loaded_code_identity import freeze_function

LEGACY_PROFILE_ID = 'futrend_original_known_ar70_v1'
CURRENT_PROFILE_ID = 'original_native_current_loaded_v1'
LEGACY_CATALOG_SHA256 = '0878b87c03cd6be2f99341c9d2cf59b028491cfa9524f7f2ae9d7b84ccfd4aea'
CURRENT_POLICY_SHA256 = 'b70ff8a8427086ab71cb4b73705be6e3f99d43d630cb235c10dea982ee03b21e'
_CATALOG_BYTES = b'{"accepted_source_snapshot_sha256":"799152c2a7333b564ad2673c22832bfc25eb1c57307bcaa9a82aed63e54f7fb5","golden_independent_review_sha256":"699b2ba6c2c137f517b7d965c1e2d4ef0d44712e6c1c8280b1d87e8862553cc2","golden_manifest_sha256":"feee3c0ae19a19f14ba4733098951c597b531f459aa387ac0b0ec1419314aa5c","kind":"original_native_research_compatibility_catalog_v1","profile_id":"futrend_original_known_ar70_v1","qualification":"known_semantic_research_reader_compatibility_only","source_anchor_sha256":"a318af305ec90fdd68d518825fb5ed10af4cc1369805bb906b488aa12485ec0b","source_profile_sha256":"824ec63062a8a4d2a6d7aeb749bead16d69127a4ead83b065398de111330f96b","targets":[{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"trading.expectancy_telemetry","qualname":"emit_expectancy_candidate"},"closure":"absent","code_location_bound":false,"code_sha256":"1ed81980a65a2a48a78353a88ff78ba91fad98fce6cdcdf9715ba7c7cedcd388","defaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"50d8056f03f1006a46f89c320bb9577b0bebf70a0158ea6a55dcf7ad289b2fbf","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"a1fb4d9d3ec7932127bf2f4d1128aac0d5ec1aa2f80378c999b71f65c2ec3a94","module":"trading.expectancy_telemetry","qualname":"emit_expectancy_candidate","source":"trading/expectancy_telemetry.py","source_sha256":"00347bbbb285209d46acade619458d229a0bea3df20269eb2822248901449c7d"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"bot_utils.trade_state","qualname":"promote_position_generation"},"closure":"absent","code_location_bound":false,"code_sha256":"467c6cbf0ed36b9268b4bf7ada9dffe9cf6caec4fa24fce5357fd1c18c2d2ab9","defaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"fc6bfc255e3ce6d203b77b893ab0c1c67cafe15a521076bddd60721acd8969d3","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"4aa4aa8b64570fb2ce8e927cba3bf867f6fd098ea0239e4f10461697b45b7729","module":"bot_utils.trade_state","qualname":"promote_position_generation","source":"bot_utils/trade_state.py","source_sha256":"97ce4fbd74d05c16013c88fab6fc5de4bc8f226766f2f9317064b1ea706d6f32"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"trading.futrend_entry_policy","qualname":"run_futrend_open_position"},"closure":"absent","code_location_bound":false,"code_sha256":"c01abcf8d3512a78eb7f5345a4917f1688605b884d9b2b9ca11a2fc4ed1aa985","defaults_sha256":"0da854ecd419524f2c8ea0370140b198090c2a0549ad7728f427405381524693","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"223f0dfb0be208809f1fd85cc29fae56b90990b2e2f81c47160ac5414bee24eb","module":"trading.futrend_entry_policy","qualname":"run_futrend_open_position","source":"trading/futrend_entry_policy.py","source_sha256":"eaa1cab829179def20b7ce46e9fdcfb53da8fc7f7838cca860d526df0547d724"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"trading.entry_admission","qualname":"evaluate_entry_admission"},"closure":"absent","code_location_bound":false,"code_sha256":"a06ee9ae5b6aa0918d7adfdec06a0b2abf278e0ce6915926708134ac14912477","defaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"2de3a2e1f0971e5d3288bb3121483c323b67492f0ae0b66c442d27b9f833ff19","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"b68259049bef860c9be32b13048c061d42f404d14d7cabbca9e1ea100acdd1c5","module":"trading.entry_admission","qualname":"evaluate_entry_admission","source":"trading/entry_admission.py","source_sha256":"afaaad8934d0c4e769a1b97e691aa371a6e44097d35f792a9a2b0b75d092e69a"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"trading.futrend_close_policy","qualname":"run_futrend_close_position"},"closure":"absent","code_location_bound":false,"code_sha256":"e34769a961bb67277dd7f9ee86dfd499e0e92af75566d1d12dd081c20203081d","defaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"5ab3cfbc3734ab0ac473bdad1484918a6b45852af2df144fdb7a5b5e59574f4d","module":"trading.futrend_close_policy","qualname":"run_futrend_close_position","source":"trading/futrend_close_policy.py","source_sha256":"226a74d2a58ee1a3d7f363d1d86dbc78fc4948a8875b0373227bb60329cc0623"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"trading.futrend_flow_helpers","qualname":"handle_futrend_exit_recovery_gate"},"closure":"absent","code_location_bound":false,"code_sha256":"22c67de86d2067274931b13bc2a27ba86bbe5bed3ebdab97783e4b87b9634ba9","defaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"67a4632bdb982fa44382b3a616cfacfb246ca974faede70aa14513ef946d8463","module":"trading.futrend_flow_helpers","qualname":"handle_futrend_exit_recovery_gate","source":"trading/futrend_flow_helpers.py","source_sha256":"2ed2997d17a271cec052829b245bd522dc5d4aa03b554190e689d6b795a01c1a"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"core.futures_bot_exits","qualname":"_persist_futures_partial_accounting_wal"},"closure":"absent","code_location_bound":false,"code_sha256":"3b8190ee54cff9e4e84f67b04328b8cbe71d33407a8e2240d098b05e30204f4d","defaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"d2fb24bd728fc24248bcc95b4b6be9b118cd95ab4858382fe933b0c97896d2bf","module":"core.futures_bot_exits","qualname":"_persist_futures_partial_accounting_wal","source":"core/futures_bot_exits.py","source_sha256":"db98609f7bad9ba100e5faa04aed7aaebf7b615e61beeea4666685cc3326cb60"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"core.database","qualname":"save_trade_db"},"closure":"absent","code_location_bound":false,"code_sha256":"8df9d54920bf9e63ba11d7b461aa190c336b78322f81af23732f3ad829147571","defaults_sha256":"3857122dac0c2268f0463960811df321299e2515fba3ed7ae3eeff37704520e4","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"73841dfda4afb8c9d9721dbfa9270bfecb0804ca430719f7f282af4f56b829dd","module":"core.database","qualname":"save_trade_db","source":"core/database.py","source_sha256":"9e15ffbd8d18512bb663d292268508559213b069ad38ed589b94762e3774ab6d"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"bot_utils.trade_state","qualname":"update_many_if_current"},"closure":"absent","code_location_bound":false,"code_sha256":"20455047a4d3afebf474aa19d8c016eaa0686963421d829a11516463c2c24dc4","defaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"93bf391790d9bc828fd0d81ed73edb9875ccae1457656813b3573736a6309e00","module":"bot_utils.trade_state","qualname":"update_many_if_current","source":"bot_utils/trade_state.py","source_sha256":"97ce4fbd74d05c16013c88fab6fc5de4bc8f226766f2f9317064b1ea706d6f32"},{"loaded_manifest":{"binding_kind":"function","callable_role":{"module":"trading.futures_partial_exit_policy","qualname":"execute_futures_partial_tp"},"closure":"absent","code_location_bound":false,"code_sha256":"6276f57662fd6643700fd835f5772bdf4e5a7190c5442f803f2f6328b9710d17","defaults_sha256":"da33d64ea6256528f183299a9a589b0e3495061a246388d7df6c944c20d2de5d","global_dependencies_verified":false,"kind":"loaded_python_function_v1","kwdefaults_sha256":"d2262ef7a468fd376564f2e67a23d0880ca93404ef1cb5e632f7b0e34eeb8dfd","owner_state_verified":false,"python":{"cache_tag":"cpython-312","implementation":"cpython","implementation_version":[3,12,10,"final",0],"version":[3,12,10,"final",0]},"schema_version":1,"source_authority_verified":false},"loaded_manifest_sha256":"e632d9d88a8e85100a87edd85734f2c71acb7a83972f05cbb1e667929a62bcb1","module":"trading.futures_partial_exit_policy","qualname":"execute_futures_partial_tp","source":"trading/futures_partial_exit_policy.py","source_sha256":"72592c05efa8478c2f68038e1e8cb717d3dd32ec04250f6c27f762551e3f7334"}]}'
_CURRENT_POLICY_BYTES = b'{"closed_target_catalog_sha256":"0878b87c03cd6be2f99341c9d2cf59b028491cfa9524f7f2ae9d7b84ccfd4aea","kind":"original_native_current_loaded_match_policy_v1","lookup":"current_closed_role_freeze_function_matches_v1","qualification":"current_loaded_metadata_only"}'

_MANIFEST_FIELDS = frozenset({'schema_version', 'kind', 'binding_kind', 'callable_role',
    'python', 'code_sha256', 'defaults_sha256', 'kwdefaults_sha256', 'closure',
    'global_dependencies_verified', 'owner_state_verified', 'source_authority_verified', 'code_location_bound'})
_FALSE_FIELDS = ('global_dependencies_verified', 'owner_state_verified',
                 'source_authority_verified', 'code_location_bound')
_PYTHON = {'implementation': 'cpython', 'cache_tag': 'cpython-312',
           'version': [3, 12, 10, 'final', 0], 'implementation_version': [3, 12, 10, 'final', 0]}
_HEX = re.compile(r'[0-9a-f]{64}\Z')


def _canonical(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True,
                      separators=(',', ':'), allow_nan=False).encode('ascii')


def _manifest_bytes(manifest, module, qualname):
    # Exact primitive types prevent True==1 and custom dict/string equality
    # from qualifying a different complete manifest as a catalog identity.
    if (type(manifest) is not dict or any(type(k) is not str for k in manifest)
            or set(manifest) != _MANIFEST_FIELDS):
        raise ValueError('original native manifest requires its exact closed shape')
    if (type(manifest['schema_version']) is not int or manifest['schema_version'] != 1
            or type(manifest['kind']) is not str or manifest['kind'] != 'loaded_python_function_v1'
            or type(manifest['binding_kind']) is not str or manifest['binding_kind'] != 'function'
            or type(manifest['closure']) is not str or manifest['closure'] != 'absent'
            or any(manifest[k] is not False for k in _FALSE_FIELDS)):
        raise ValueError('unsupported original native manifest semantics')
    role = manifest['callable_role']
    if (type(role) is not dict or any(type(k) is not str for k in role)
            or set(role) != {'module', 'qualname'}
            or type(role['module']) is not str or type(role['qualname']) is not str
            or role != {'module': module, 'qualname': qualname}):
        raise ValueError('original native callable role differs from requested target')
    for name in ('code_sha256', 'defaults_sha256', 'kwdefaults_sha256'):
        value = manifest[name]
        if type(value) is not str or _HEX.fullmatch(value) is None:
            raise ValueError('invalid original native content identity')
    python = manifest['python']
    if (type(python) is not dict or any(type(k) is not str for k in python)
            or set(python) != set(_PYTHON)):
        raise ValueError('original native Python identity is not closed')
    for name in ('implementation', 'cache_tag'):
        if type(python[name]) is not str or python[name] != _PYTHON[name]:
            raise ValueError('original native Python implementation changed')
    for name in ('version', 'implementation_version'):
        version = python[name]
        if (type(version) is not list or len(version) != 5
                or any(type(version[i]) is not int for i in (0, 1, 2, 4))
                or type(version[3]) is not str or version != _PYTHON[name]):
            raise ValueError('original native Python version changed')
    return _canonical(manifest)


def _compile_catalog():
    if (hashlib.sha256(_CATALOG_BYTES).hexdigest() != LEGACY_CATALOG_SHA256
            or hashlib.sha256(_CURRENT_POLICY_BYTES).hexdigest() != CURRENT_POLICY_SHA256):
        raise ValueError('compiled original native policy identity changed')
    catalog = json.loads(_CATALOG_BYTES)
    if catalog['profile_id'] != LEGACY_PROFILE_ID or len(catalog['targets']) != 10:
        raise ValueError('compiled original native catalog changed')
    targets = {}
    for row in catalog['targets']:
        pair = row['module'], row['qualname']
        raw = _manifest_bytes(row['loaded_manifest'], *pair)
        if pair in targets or hashlib.sha256(raw).hexdigest() != row['loaded_manifest_sha256']:
            raise ValueError('compiled original native target identity changed')
        targets[pair] = raw
    return MappingProxyType(targets), catalog['source_profile_sha256'], catalog['source_anchor_sha256']


_LEGACY_TARGETS, _PROFILE_ARTIFACT_SHA256, _SOURCE_ANCHOR_SHA256 = _compile_catalog()


@dataclass(frozen=True, slots=True)
class NativeTargetCompatibility:
    """Research metadata only. Contains neither a callable nor a permission."""
    match_kind: Literal['known_legacy_research', 'current_loaded']
    module: str
    qualname: str
    content_sha256: str
    policy_profile_id: str
    policy_profile_ref: str
    catalog_sha256: str
    profile_artifact_sha256: str | None
    source_anchor_sha256: str | None
    research_only: bool = field(default=True, init=False)
    source_authority_verified: bool = field(default=False, init=False)
    account_truth_verified: bool = field(default=False, init=False)
    original_first_ack_verified: bool = field(default=False, init=False)
    native_effect_verified: bool = field(default=False, init=False)
    raw_feature_coverage_verified: bool = field(default=False, init=False)
    promotion_eligible: bool = field(default=False, init=False)

    def to_native(self):
        return asdict(self)


def validate_original_native_target(manifest, module, qualname):
    """Match one complete manifest to a closed original role or raise ValueError.

    Exact legacy content has precedence and needs no current module import.
    A different current manifest must match a freshly frozen actual target;
    arbitrary matching names, self hashes or caller-supplied profile claims
    never add a historical catalog entry. Neither route verifies dependencies,
    account/source authority, raw inputs, native effects or a first ACK.
    """
    if type(module) is not str or type(qualname) is not str:
        raise ValueError('original native target role must use exact strings')
    pair = module, qualname
    if pair not in _LEGACY_TARGETS:
        raise ValueError('unknown original native target role')
    raw = _manifest_bytes(manifest, module, qualname)
    digest = hashlib.sha256(raw).hexdigest()
    if raw == _LEGACY_TARGETS[pair]:
        return NativeTargetCompatibility('known_legacy_research', module, qualname, digest,
            LEGACY_PROFILE_ID, LEGACY_CATALOG_SHA256, LEGACY_CATALOG_SHA256,
            _PROFILE_ARTIFACT_SHA256, _SOURCE_ANCHOR_SHA256)
    try:
        current = importlib.import_module(module)
        for part in qualname.split('.'):
            current = getattr(current, part)
        frozen = freeze_function(current)
        actual = _manifest_bytes(frozen.manifest, module, qualname)
        if actual != raw or not frozen.matches(current):
            raise ValueError('original native target content differs from current loaded body')
    except (ImportError, AttributeError, TypeError, RuntimeError, RecursionError) as error:
        raise ValueError('original native current target unavailable') from error
    return NativeTargetCompatibility('current_loaded', module, qualname, digest,
        CURRENT_PROFILE_ID, CURRENT_POLICY_SHA256, LEGACY_CATALOG_SHA256, None, None)
