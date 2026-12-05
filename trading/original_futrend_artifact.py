"""Pure, report-only adaptation of the original FUTREND research result.

An accepted legacy cash campaign is not proof of raw feature coverage. This
adapter retains the fitted payload while representing missing original facts
explicitly. It never fits, reads paths, registers, stages or activates a model.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
import re

from trading.expectancy_contract_codec import (
    ContractCodecError, ParsedBoundExpectancyArtifact,
    canonical_digest_preimages, decode_bound_expectancy_artifact,
)
from trading.original_futrend_training import (
    FEATURE_ORDER, FEATURE_SCHEMA, LABEL_BASIS, MAX_REPORT_BYTES, _COSTS,
    _physical_cash_identities,
)
from trading.original_reader_profiles import (
    APPROVED_RESEARCH_READERS, STRICT_READER_CLOSURES,
    valid_reader_source_manifest, resolve_reader_compatibility_v2, resolve_futrend_sim_reader_compatibility,
)

_READER_SHA256 = "06b7c8a1d411ca3b152179a20ba82892c72b59e40a4ad814d8c1dc57d4f985c9"
# The additional research reader preserves the original LONG/cash policy and
# adds exact legacy-profile resolution and the actual raw-capture closure.
# Neither identity grants raw coverage or native source authority by itself.
_READER_SHA256S = frozenset((_READER_SHA256,
    "7a33811f0fb10db1f6a66d2bc7fce91d9274b91d61cbe557211eda76c52839d9",
    "c4862d0da81e91248f3d56e2c1bddb494e0763c3452ff55ff24c9b2038750589")) | APPROVED_RESEARCH_READERS
# Populated only after the actual strict reader has been frozen/reviewed. An
# approved legacy cash reader cannot attest a schema2 raw-selection report.
_STRICT_READER_CLOSURES = {
    **STRICT_READER_CLOSURES,
    "c4862d0da81e91248f3d56e2c1bddb494e0763c3452ff55ff24c9b2038750589": {
        "trading/original_raw_training.py": "3cd0edaa5458d5a58431ecdaccb970ae252d41eb2da88dd895759c31c2b07cf5",
        "core/original_feature_observation_reader.py": "46d6c45dba32f023b71d7ef790ba4778bc12e7b9ca5a0528df24630745875756",
        "trading/original_feature_observation.py": "e7897927e15e381e3ccb115d5fa44185d4f71746a5a8e0392e8b76cb5c7adc3a",
        "trading/original_feature_record_contract.py": "824b6316eb5a23c29b93614bc68f5c6c128d8d4933787bfc37412acac3ad01a0",
        "trading/original_native_profiles.py": "176ee9469caa7a7d878b220b1eadfa364ba447b162aeedd1b9d0ea9862d48262",
        "trading/loaded_code_identity.py": "7365e0ecd02cadfd9b3567aed93588dd0443634200fb912565029f836ae093ca",
        "core/original_service_port_reader.py": "795b60dc283329a11b737ba2de301d2918f1dec3b17c55a12e7b576763155023",
        "core/original_partial_effect_reader.py": "b7caa1725433fda90acd6c08ff1132739ce917692a433b4b751d0c2f0e9d530e",
        "trading/expectancy_training.py": "e79cffabbce1a547889222ab6b4e0aa070578a7636115b2723a5b2029ac4653b",
    },
}
_READER_PATH = "trading/original_futrend_training.py"


def resolve_strict_reader_compatibility(sources, *, scope=None, cost_policy=None):
    """Pure pre-fit check of historical V1 or one exact reviewed V2 closure.

    Historical profiles retain their original subset rule. V2 separately
    requires a complete exact path set; it never updates old report subjects.
    No result grants a native qualification, model selection or promotion.
    """
    if type(sources) is not dict:
        return None
    reader = sources.get(_READER_PATH)
    reader_sha = reader.get('sha256') if type(reader) is dict else None
    if type(reader_sha) is not str:
        return None
    closure = _STRICT_READER_CLOSURES.get(reader_sha)
    if closure is not None and all(type(sources.get(path)) is dict and sources[path].get('sha256') == value
                                  for path, value in closure.items()):
        return dict(schema_version=1, kind='original_strict_reader_compatibility_resolution_v1',
            profile_id='historical_strict_'+reader_sha, reader_sha256=reader_sha,
            source_closure_sha256=hashlib.sha256(_canonical(closure)).hexdigest(),
            source_authority_verified=False, serving_authorized=False)
    historical = resolve_reader_compatibility_v2(sources)
    if historical is not None:
        return historical
    return resolve_futrend_sim_reader_compatibility(sources, scope=scope, cost_policy=cost_policy)


_OUTPUT_UNIT = "net_return_bps_of_final_filled_entry_margin"
_DENOMINATOR = "actual_final_filled_entry_margin_usdt"
_UNITS = ("quality_score_points_0_100", "price_spread_bps_of_mid",
          "percentage_points", "count", "simple_bar_return_std_ratio")
_FLAGS = ("promotion_eligible", "runtime_model_changed", "account_truth_verified",
          "source_authority_verified", "original_first_ack_verified",
          "retained_namespace_completeness_verified", "full_private_io_coverage_verified",
          "startup_continuity_verified", "statistical_independence_verified")
_HEX = re.compile(r"[0-9a-f]{64}\Z")


class _InvalidReport(ValueError):
    pass


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf8")


def _hash(value):
    return hashlib.sha256(_canonical(value)).hexdigest()


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise _InvalidReport("duplicate_report_key")
        result[key] = value
    return result


def _plain_tree(value, depth=0, active=None):
    # Report bounds are the original report bounds, not the smaller new-wire
    # node budget. No old estimator/loader limit is changed by this consumer.
    if depth > 64:
        raise _InvalidReport("report_depth_exceeded")
    kind = type(value)
    if value is None or kind in (str, bool, int):
        return
    if kind is float:
        if not math.isfinite(value):
            raise _InvalidReport("nonfinite_report_number")
        return
    if kind not in (dict, list):
        raise _InvalidReport("non_json_report_value")
    active = set() if active is None else active
    identity = id(value)
    if identity in active:
        raise _InvalidReport("cyclic_report")
    active.add(identity)
    try:
        if kind is dict:
            if any(type(key) is not str for key in value):
                raise _InvalidReport("non_string_report_key")
            values = value.values()
        else:
            values = value
        for item in values:
            _plain_tree(item, depth + 1, active)
    finally:
        active.remove(identity)


def _clone_report(report):
    if type(report) is bytes:
        if len(report) > MAX_REPORT_BYTES:
            raise _InvalidReport("report_byte_budget_exceeded")
        report = json.loads(report.decode("utf8"), object_pairs_hook=_unique,
                            parse_constant=lambda _: (_ for _ in ()).throw(
                                _InvalidReport("nonfinite_report_number")))
    _plain_tree(report)
    raw = _canonical(report)
    if len(raw) > MAX_REPORT_BYTES or type(report) is not dict:
        raise _InvalidReport("invalid_report_document")
    return json.loads(raw)


def _utc(value):
    if type(value) is not str or not 20 <= len(value) <= 40:
        raise _InvalidReport("invalid_report_time")
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise _InvalidReport("naive_report_time")
    return moment.astimezone(timezone.utc)


def _utc_text(value):
    return _utc(value).isoformat().replace("+00:00", "Z")


def _integer(value, minimum):
    if type(value) is not int or value < minimum:
        raise _InvalidReport("invalid_report_integer")
    return value


def _finite(value, minimum=0.):
    if type(value) not in (float, int) or not math.isfinite(float(value)) or value < minimum:
        raise _InvalidReport("invalid_report_control")
    return value


def _digest(value):
    if type(value) is not str or _HEX.fullmatch(value) is None:
        raise _InvalidReport("invalid_report_digest")
    return value


def _source_graph(sources):
    if type(sources) is not dict or not 1 <= len(sources) <= 512:
        raise _InvalidReport("invalid_report_sources")
    result = []
    for path, entry in sorted(sources.items()):
        if (type(path) is not str or not 1 <= len(path) <= 256
                or "\\" in path or ":" in path or path.startswith("/")
                or any(part in ("", ".", "..") for part in path.split("/"))
                or type(entry) is not dict or set(entry) != {"sha256", "bytes"}):
            raise _InvalidReport("invalid_report_source_entry")
        size = _integer(entry["bytes"], 1)
        if size > 2 * 1024**2:
            raise _InvalidReport("report_source_size_exceeded")
        result.append(dict(path=path, sha256=_digest(entry["sha256"]), bytes=size))
    return result


def _validate_report(report):
    if (report.get("kind") != "original_futrend_research_training"
            or type(report.get("schema_version")) is not int or report["schema_version"] not in (1, 2)):
        raise _InvalidReport("unsupported_original_report")
    body = {key: value for key, value in report.items() if key != "experiment_sha256"}
    if _digest(report.get("experiment_sha256")) != _hash(body):
        raise _InvalidReport("original_report_digest_mismatch")
    if (report.get("research_only") is not True
            or any(report.get(flag) is not False for flag in _FLAGS)
            or report.get("dependency_lock_is_environment_verification") is not False):
        raise _InvalidReport("report_authority_claim")
    if type(report.get("fit_requested")) is not bool:
        raise _InvalidReport("invalid_fit_requested")
    state, model = report.get("state"), report.get("model")
    if not ((state == "corpus_only" and model is None and report["fit_requested"] is False)
            or (state == "fitted" and type(model) is dict and report["fit_requested"] is True)):
        raise _InvalidReport("inconsistent_fit_result")
    corpus, controls = report.get("corpus"), report.get("controls")
    if type(corpus) is not dict or type(controls) is not dict:
        raise _InvalidReport("missing_original_corpus_or_controls")
    if (corpus.get("kind") != "original_futrend_campaign_corpus"
            or type(corpus.get("schema_version")) is not int or corpus["schema_version"] != report["schema_version"]
            or corpus.get("feature_schema") != FEATURE_SCHEMA
            or corpus.get("feature_order") != list(FEATURE_ORDER)
            or corpus.get("label_basis") != LABEL_BASIS):
        raise _InvalidReport("original_corpus_contract_mismatch")
    scope = corpus.get("scope")
    if type(scope) is dict and 'scope_version' in scope:
        # Pure wire DATA validation. Actual original owner/source qualification
        # belongs to the training reader, never this report-only adapter.
        from trading.expectancy_contract_codec import _shape, _DEFS
        _shape(scope, _DEFS['CredentialCaptureScopeV2'])
    elif (type(scope) is not dict or set(scope) != {"bot", "venue", "market_type", "mode", "account_scope"}
            or scope["bot"] != "FUTREND" or scope["market_type"] != "swap"
            or scope["mode"] not in ("LIVE", "SIM")):
        raise _InvalidReport("unsupported_original_scope")
    policy = corpus.get("label_cost_policy")
    if policy not in _COSTS or (scope["mode"] == "LIVE") != (policy in ("private_account_payments_v1", "private_position_payments_v2", "native_closed_receipt_pit_v1")):
        raise _InvalidReport("original_mode_cost_mismatch")
    if policy in ("private_position_payments_v2", "native_closed_receipt_pit_v1") and scope["venue"] != "mexc":
        raise _InvalidReport("unsupported_position_cash_venue")
    cutoff = _utc(corpus.get("as_of"))
    if cutoff != _utc(controls.get("final_as_of")) or controls.get("feature_order") != list(FEATURE_ORDER):
        raise _InvalidReport("original_controls_scope_mismatch")
    _integer(controls.get("min_train"), 30)
    _integer(controls.get("test_size"), 1)
    _integer(controls.get("min_calibration"), 20)
    _finite(controls.get("purge_seconds"))
    _finite(controls.get("ridge"))
    fraction = _finite(controls.get("calibration_fraction"), .05)
    if (fraction > .5 or controls.get("grouping_policy") != "entry_utc_day_v1"
            or controls.get("skip_unready_folds") is not True):
        raise _InvalidReport("original_split_policy_mismatch")
    campaigns = corpus.get("campaigns")
    if (type(campaigns) is not list or _integer(corpus.get("qualified_labels"), 0) != len(campaigns)):
        raise _InvalidReport("original_campaign_count_mismatch")
    ids, physical_trades, latest = set(), set(), None
    native_scope2 = policy == 'native_closed_receipt_pit_v1' and scope.get('scope_version') == 2
    for campaign in campaigns:
        if type(campaign) is not dict:
            raise _InvalidReport("invalid_original_campaign")
        unsigned = {key: value for key, value in campaign.items() if key != "campaign_sha256"}
        if _digest(campaign.get("campaign_sha256")) != _hash(unsigned):
            raise _InvalidReport("original_campaign_digest_mismatch")
        identity = campaign.get("entry_id")
        if type(identity) is not str or not identity or identity in ids:
            raise _InvalidReport("duplicate_original_entry")
        ids.add(identity)
        lower, candidate, closed, ready = (_utc(campaign.get(key)) for key in
            ("decision_lower_time", "candidate_time", "label_closed_time", "label_available_time"))
        if not lower <= candidate <= closed <= ready <= cutoff:
            raise _InvalidReport("original_campaign_time_mismatch")
        if policy == 'native_closed_receipt_pit_v1':
            finance = campaign.get('finance_evidence')
            fields = {'kind', 'seal_sha256', 'run_sha256', 'available_by_ms'}
            if native_scope2:
                fields.update(('collector_version', 'trade_receipts'))
            if (type(finance) is not dict or set(finance) != fields
                    or finance.get('kind') != 'actual_entry_finance_pit_source_v1'
                    or type(finance.get('available_by_ms')) is not int or finance['available_by_ms'] <= 0
                    or finance['available_by_ms'] > int(ready.timestamp() * 1000)):
                raise _InvalidReport('native_closed_pit_finance_witness_mismatch')
            _digest(finance['seal_sha256'])
            _digest(finance['run_sha256'])
            if native_scope2:
                trades = _physical_cash_identities(dict(campaign, label_available_time=ready),
                                                   scope, int(cutoff.timestamp() * 1000))
                if physical_trades.intersection(trades):
                    raise _InvalidReport('duplicate_original_physical_trade')
                physical_trades.update(trades)
        latest = ready if latest is None else max(latest, ready)
    dataset = dict(scope=scope, as_of=corpus["as_of"], feature_schema=FEATURE_SCHEMA,
                   label_basis=LABEL_BASIS, cost_policy=policy, campaigns=campaigns)
    if report["schema_version"] == 2:
        from trading.original_raw_artifact_contract import validate_strict_raw_training_basis, MODE
        raw = validate_strict_raw_training_basis(report, corpus, controls)
        dataset.update(raw_feature_mode=MODE, raw_basis_sha256=raw["raw_basis_sha256"])
    if _digest(corpus.get("dataset_sha256")) != _hash(dataset):
        raise _InvalidReport("original_dataset_digest_mismatch")
    return corpus, controls, _source_graph(report.get("sources")), latest


def _unknown(reason):
    return dict(status="unknown", value=None, evidence_refs=[], reason_code=reason)


def _known_report_fact(value, report_sha256):
    return dict(status="known", value=value, evidence_refs=[dict(kind="training_report",
        id="original_futrend_report_"+report_sha256, sha256=report_sha256,
        witness_sha256=None, namespace_identity_ref_sha256=None)], reason_code=None)


def _apply_strict_raw_facts(original, features):
    """Only selected native raw facts; not a consumer or activation attestation."""
    raw=original["corpus"]["raw_training"]
    if raw["state"] != "qualified":
        raise _InvalidReport("fitted_strict_report_without_qualified_raw_basis")
    report_sha=original["experiment_sha256"]
    for declared, actual in zip(features["features"], raw["producer_policy"]["features"], strict=True):
        for field, value in (("producer_policy_ref", actual["producer_policy_sha256"]),
                             ("window_contract", actual["window_contract"])):
            previous=declared.get(field)
            if type(previous) is dict and previous.get("status")=="known" and previous.get("value")!=value:
                raise _InvalidReport("declared_policy_differs_from_original_raw_training")
            declared[field]=_known_report_fact(value, report_sha)
    features["training_raw_coverage"]=_known_report_fact(raw["coverage"], report_sha)


@dataclass(frozen=True)
class ArtifactCandidateResult:
    state: str
    artifact: ParsedBoundExpectancyArtifact | None
    unavailable_field_paths: tuple[str, ...] = ()
    reason_codes: tuple[str, ...] = ()
    scope_version: int = 1

    def __post_init__(self):
        if type(self.scope_version) is not int or self.scope_version not in (1, 2):
            raise ValueError('exact original artifact scope version required')

    def to_native(self):
        return dict(schema_version=self.scope_version, kind="artifact_candidate_result_v"+str(self.scope_version), state=self.state,
            artifact=None if self.artifact is None else self.artifact.to_native(),
            unavailable_field_paths=list(self.unavailable_field_paths), reason_codes=list(self.reason_codes),
            stage_performed=False, activation_performed=False, runtime_model_changed=False)


def _declared_contract(expected):
    value = _clone_report(expected)
    if set(value) != {"scope", "feature_contract", "target_contract", "decision_policy"}:
        raise _InvalidReport("declared_contract_fields_mismatch")
    if any(type(value[name]) is not dict for name in value):
        raise _InvalidReport("invalid_declared_contract")
    return value


def build_original_futrend_artifact_candidate(report, *, expected_contract):
    """Consume a real original report without changing it or its fitted model.

    The caller declares a matching route, never the missing historical facts.
    In particular a declared raw coverage/window/profile does not backfill the
    legacy report. The returned candidate is research data, not model service.
    """
    version = 1
    try:
        original = _clone_report(report)
        corpus, controls, graph, latest = _validate_report(original)
        version = 2 if 'scope_version' in corpus['scope'] else 1
        declared = _declared_contract(expected_contract)
        scope, features, target = declared["scope"], declared["feature_contract"], declared["target_contract"]
        native_scope = corpus["scope"]
        if version == 2:
            from trading.expectancy_contract_codec import _shape, _DEFS
            _shape(scope, _DEFS['ScopeV2'])
            # Preserve all six actual capture fields, including the version.
            if {key: scope[key] for key in native_scope} != native_scope:
                raise _InvalidReport("declared_scope_mismatch")
        else:
            for field, origin in (("bot", "bot"), ("venue", "venue"), ("market_type", "market_type"),
                                  ("execution_mode", "mode"), ("account_scope", "account_scope")):
                if scope.get(field) != native_scope[origin]:
                    raise _InvalidReport("declared_scope_mismatch")
        if scope.get("allowed_directions") != ["LONG"] or scope.get("settlement_currency") != "USDT":
            raise _InvalidReport("declared_direction_or_currency_mismatch")
        if (features.get("feature_schema") != FEATURE_SCHEMA
                or features.get("feature_order") != list(FEATURE_ORDER)
                or features.get("missingness_policy") != "original_raw_known_required_v1"
                or type(features.get("features")) is not list
                or len(features["features"]) != len(FEATURE_ORDER)
                or any(type(item) is not dict for item in features["features"])
                or [(item.get("name"), item.get("unit")) for item in features["features"]
                    ] != list(zip(FEATURE_ORDER, _UNITS))):
            raise _InvalidReport("declared_feature_contract_mismatch")
        policy = corpus["label_cost_policy"]
        statuses = _COSTS[policy]
        required_target = dict(label_basis=LABEL_BASIS, output_unit=_OUTPUT_UNIT,
            denominator_basis=_DENOMINATOR, cost_policy=policy,
            cost_evidence_status=statuses[0], cost_evidence_source=statuses[1],
            cost_evidence_basis=statuses[2], qualified_label_directions=["LONG"])
        if any(target.get(key) != value for key, value in required_target.items()):
            raise _InvalidReport("declared_target_contract_mismatch")
        required_decision = dict(policy_id="existing_net_expectancy_defaults_v1", min_expected_net_bps=0.,
            expected_value_operator=">", min_probability_positive=.5, probability_operator=">=",
            output_unit=_OUTPUT_UNIT)
        if declared["decision_policy"] != required_decision:
            raise _InvalidReport("declared_decision_policy_mismatch")
        if original["model"] is None:
            return ArtifactCandidateResult("no_fitted_model", None, ("numeric_payload",), ("no_fitted_model",), scope_version=version)
        if version == 2:
            # The current reviewed catalog describes legacy five-field readers.
            # No old reader hash can qualify a new six-field capture cohort.
            return ArtifactCandidateResult("incomplete_contract", None,
                ("training_contract.known_writer_reader_profile_ref",),
                ("original_scope2_reader_profile_unavailable",), scope_version=2)
        if not corpus["campaigns"] or latest is None:
            raise _InvalidReport("fitted_report_without_campaigns")
        reader = original["sources"].get(_READER_PATH, {})
        strict_profile = None
        if original["schema_version"] == 2:
            strict_profile = resolve_strict_reader_compatibility(
                original["sources"], scope=native_scope, cost_policy=policy)
            if strict_profile is None:
                return ArtifactCandidateResult("incomplete_contract", None,
                    ("feature_contract.training_raw_coverage",), ("original_strict_raw_profile_unavailable",), scope_version=version)
        if (reader.get("sha256") not in _READER_SHA256S
                and not (strict_profile is not None and strict_profile['schema_version'] == 2)):
            return ArtifactCandidateResult("incomplete_contract", None,
                ("training_contract.known_writer_reader_profile_ref",), ("original_direction_profile_unavailable",), scope_version=version)
        trial = original.get("trial_registration")
        trial_fields = ("trial_id", "planned_params_sha256", "status", "registered_before_evaluation",
                        "registration_reused", "historical_preregistration_verified", "independent_trial_count_verified")
        if type(trial) is not dict or any(name not in trial for name in trial_fields):
            raise _InvalidReport("missing_original_trial_registration")
        # These are statements of missing retained facts, not defaults inferred
        # from the caller's current configuration or declared desired contract.
        scope["consumer_policy_ref"] = _unknown("original_consumer_policy_not_retained")
        if original["schema_version"] == 2:
            _apply_strict_raw_facts(original, features)
        else:
            for feature in features["features"]:
                feature["producer_policy_ref"] = _unknown("original_feature_policy_not_retained")
                feature["window_contract"] = _unknown("original_producer_window_not_retained")
            features["training_raw_coverage"] = _unknown("legacy_raw_feature_coverage_unproved")
        for name in ("cashflow_assembly_policy_ref", "cost_policy_ref", "direction_conditioning_policy_ref"):
            target[name] = _unknown("original_policy_reference_not_retained")
        split = {name: controls[name] for name in ("min_train", "test_size", "purge_seconds", "ridge",
            "calibration_fraction", "min_calibration", "grouping_policy", "skip_unready_folds")}
        split["split_policy"] = "whole_utc_day_grouped_availability_purged"
        training = dict(dataset_sha256=corpus["dataset_sha256"], training_report_sha256=original["experiment_sha256"],
            training_report_digest_basis="original_futrend_report_without_experiment_sha256_canonical_v1",
            trial_registration={name: trial[name] for name in trial_fields},
            data_as_of_utc=_utc_text(corpus["as_of"]), max_retained_label_available_utc=latest.isoformat().replace("+00:00", "Z"),
            split_controls=split, source_graph=graph,
            known_writer_reader_profile_ref=_unknown("original_report_has_no_accepted_profile_observation"),
            environment_verification_status="unverified")
        flags = dict(research_only=True, independent_holdout_verified=False,
                     **{name: False for name in _FLAGS})
        artifact = dict(schema_version=version, kind="bound_expectancy_artifact_v"+str(version), scope=scope,
            feature_contract=features, target_contract=target, training_contract=training,
            decision_policy=declared["decision_policy"], numeric_payload=original["model"], research_flags=flags,
            payload_sha256="0" * 64, scope_sha256="0" * 64, contract_sha256="0" * 64, artifact_sha256="0" * 64)
        preimages = canonical_digest_preimages(artifact)
        for name in ("payload_sha256", "scope_sha256", "contract_sha256"):
            artifact[name] = hashlib.sha256(preimages[name]).hexdigest()
        artifact["artifact_sha256"] = hashlib.sha256(canonical_digest_preimages(artifact)["artifact_sha256"]).hexdigest()
        parsed = decode_bound_expectancy_artifact(_canonical(artifact), scope_version=version)
        unresolved = parsed.unresolved_paths
        return ArtifactCandidateResult("incomplete_contract" if unresolved else "candidate", parsed,
            unresolved, ("original_retained_facts_incomplete",) if unresolved else (), scope_version=version)
    except (_InvalidReport, ContractCodecError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return ArtifactCandidateResult("invalid_report", None, (), ("invalid_original_report_or_declared_contract",), scope_version=version)


def build_native_original_futrend_artifact_candidate(report, *, expected_contract,
        native_training_qualification, consumer_profile):
    """Qualify a new actual native result without changing historical reports."""
    result = build_original_futrend_artifact_candidate(report, expected_contract=expected_contract)
    if result.artifact is None:
        return result
    if result.scope_version == 2:
        return ArtifactCandidateResult('unavailable_native_qualification', None,
            ('native_credential_scope2_consumer',), ('credential_scope2_research_only',), scope_version=2)
    try:
        from trading.native_model_consumer import qualify_original_futrend_artifact
        artifact = qualify_original_futrend_artifact(result.artifact,
            training_qualification=native_training_qualification, consumer_profile=consumer_profile)
        return ArtifactCandidateResult('candidate' if not artifact.unresolved_paths else 'incomplete_contract',
            artifact, artifact.unresolved_paths)
    except (ValueError, TypeError, KeyError):
        return ArtifactCandidateResult('unavailable_native_qualification', None,
            ('native_training_qualification',), ('original_native_qualification_unavailable',))
