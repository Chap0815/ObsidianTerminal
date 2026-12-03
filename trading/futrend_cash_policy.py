"""Fresh policy-body provenance DATA, independent of optional research capture.

An actual source/body match does not verify globals, caller frames, SDK traffic,
private account authority or label availability. Those need their own proofs.
"""


def capture_futrend_cash_policy_descriptor(*, activity_version=1, native_sequence=False):
    """Read actual defining source and match a closed set of loaded functions."""
    from trading import futrend_cash_batch_plan as plan
    from trading import position_cash_runtime as runtime
    from trading.native_training_qualification import _origin
    if type(activity_version) is not int or activity_version not in (1, 2):
        raise ValueError('closed original activity policy version required')
    if type(native_sequence) is not bool or (native_sequence and activity_version!=2):
        raise ValueError('closed native sequence policy version required')

    expected_limits = dict(max_fragments=128, max_payments=500, max_bytes=8 * 1024 * 1024,
        max_requests=128, max_seconds=60, collector_max_pages=10, collector_page_size=50,
        settlement_batch_bound_ms=15000, minimum_close_observation_age_ms=30000)
    actual_limits = dict(max_fragments=plan.MAX_FRAGMENTS, max_payments=plan.MAX_PAYMENTS,
        max_bytes=runtime.MAX_BYTES, max_requests=runtime.MAX_REQUESTS,
        max_seconds=runtime.MAX_SECONDS, collector_max_pages=10, collector_page_size=50,
        settlement_batch_bound_ms=runtime.SETTLEMENT_BATCH_BOUND_MS,
        minimum_close_observation_age_ms=runtime.MIN_CLOSE_OBSERVATION_AGE_MS)
    if plan.canonical(actual_limits) != plan.canonical(expected_limits):
        raise ValueError('current cash policy limits differ from the closed original contract')
    callees = (
        ('trading.futrend_cash_policy', 'capture_futrend_cash_policy_descriptor'),
        ('trading.futrend_cash_plan_builder', 'build_futrend_cash_batch_plan'),
        ('trading.futrend_cash_sources', 'collect_futrend_cash_sources'),
        ('trading.position_activity', 'collect_position_activity'),
        ('trading.position_funding', 'collect_position_funding'),
        ('trading.futrend_cash_batch_plan', 'bind_activity_fragment_executions'),
        ('trading.futrend_cash_batch_plan', 'validate_plan'),
        ('trading.futrend_cash_trade_operands', 'build_futrend_fragment_trade_arguments'),
        ('trading.futures_math', 'calc_unrealized_pnl'),
        ('trading.futures_math', 'price_move_pct'),
        ('trading.fee_math', 'safe_proportional_fee'),
        ('core.database', 'normalize_futrend_trade_arguments'),
        ('trading.futrend_cash_sources', '_validated_cash_source_subject'),
        ('trading.futrend_closed_cash_maintenance', 'build_futrend_closed_cash_plan'),
    )
    if activity_version == 2:
        callees = callees[:3] + (('trading.position_activity_v2', 'collect_position_activity_v2'),) + callees[4:]
    if native_sequence:
        callees=plan.POLICY_FUNCTIONS_V3
        actual_limits=dict(actual_limits,max_payments=None,max_bytes=None,collector_max_pages=None,
            turn_max_bytes=runtime.MAX_BYTES,native_workbatch_max_items=plan.MAX_PAYMENTS)
        if plan.canonical(actual_limits)!=plan.canonical(plan.POLICY_LIMITS_V3):
            raise ValueError('actual native sequence policy limits differ')
    compiled, fingerprints, bindings = {}, [], []
    for module_name, qualname in callees:
        function, frozen = _origin(module_name, qualname, compiled)
        manifest = frozen.manifest
        if (manifest.get('global_dependencies_verified') is not False
                or manifest.get('source_authority_verified') is not False):
            raise ValueError('body fingerprint must not claim global/source authority')
        fingerprints.append(dict(module=module_name, qualname=qualname,
            body_sha256=frozen.sha256, manifest=manifest))
        bindings.append((function, frozen))
    if any(not frozen.matches(function) for function, frozen in bindings):
        raise ValueError('cash policy loaded function changed during actual source reads')
    version=3 if native_sequence else activity_version
    descriptor = dict(schema=version, kind='futrend_cash_policy_body_descriptor_v' + str(version),
        policy_id=plan.POLICY, limits=actual_limits, functions=fingerprints,
        global_dependencies_verified=False, source_authority_verified=False,
        account_truth_verified=False, promotion_eligible=False)
    plan.canonical(descriptor, 32768)
    return descriptor
