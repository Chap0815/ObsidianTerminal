"""Select retained original closed-worker training inputs.

No historical DATA replay, external subjects, UI transport or authority grant.
Unrecognized/ambiguous evidence fails the whole request, without an export.
"""
def _select_original_subjects(receiver, *, bot, owner_journal_capability, deadline):
    from trading.original_spot_runtime_capture import OriginalSpotObservation, inspect_original_spot_observation
    from trading.original_spot_entry_capture import OriginalSpotEntryObservation, inspect_original_spot_entry_observation
    from trading.original_spot_state_capture import OriginalSpotStateObservation, inspect_original_spot_state_observation
    from trading.native_finance_journal import NativeFinanceCommitObservation, inspect_native_finance_commit_observation
    from trading.native_owner_write_journal import NativeOwnerWriteObservation, inspect_native_owner_write_observation
    from trading.original_persistence_receipts import digest
    from trading.native_training_qualification import _origin
    from trading.original_trend_worker_capture import (
        _current_original_spot_sim_closed_read, _current_original_trend_sim_closed_read)
    from sqlite_safety import remaining_sqlite_timeout

    remaining_sqlite_timeout(deadline)
    aliases = {'SPOT': _current_original_spot_sim_closed_read, 'TREND': _current_original_trend_sim_closed_read}
    accessor = aliases[bot]
    accessor_name = ('_current_original_spot_sim_closed_read' if bot == 'SPOT'
                     else '_current_original_trend_sim_closed_read')
    current, current_binding = _origin('trading.original_trend_worker_capture', accessor_name)
    if current is not accessor or current(refresh=True) is not receiver:
        raise ValueError('actual active closed read required')
    connection = receiver.connection
    journal_capability = receiver.journal_capability

    specs = (
        (OriginalSpotObservation, inspect_original_spot_observation, 'trading.original_spot_runtime_capture', 'inspect_original_spot_observation'),
        (OriginalSpotEntryObservation, inspect_original_spot_entry_observation, 'trading.original_spot_entry_capture', 'inspect_original_spot_entry_observation'),
        (OriginalSpotStateObservation, inspect_original_spot_state_observation, 'trading.original_spot_state_capture', 'inspect_original_spot_state_observation'),
        (NativeFinanceCommitObservation, inspect_native_finance_commit_observation, 'trading.native_finance_journal', 'inspect_native_finance_commit_observation'),
        (NativeOwnerWriteObservation, inspect_native_owner_write_observation, 'trading.native_owner_write_journal', 'inspect_native_owner_write_observation'),
    )
    roles = [(module, name, fn) for _, fn, module, name in specs]
    roles.append(('trading.original_persistence_receipts', 'digest', digest))
    bindings = []
    for module, name, alias in roles:
        actual, binding = _origin(module, name)
        if actual is not alias: raise ValueError('original selector source alias changed')
        bindings.append((module, name, actual, binding))
    sources = receiver.sources
    if type(sources) is not tuple or not sources:
        raise ValueError('actual closed sources required')
    scope = dict(sources[0][0].scope)
    if any(service.scope != scope for service, _ in sources):
        raise ValueError('closed source scope differs')
    if scope.get('bot') != bot or scope.get('mode') != 'SIM' or scope.get('market_type') != 'spot':
        raise ValueError('original SIM spot scope required')
    grouped = {}
    all_ids = set()
    public = {}
    total_refs = 0
    for service, audit in sources:
        remaining_sqlite_timeout(deadline)
        total_refs += len(audit.public_references)
        total_refs += sum(len(references) for group in audit.operation_references for _, references in group)
        if total_refs > 6 * 4096:
            raise ValueError('bounded original reference selection required')
        for ref in audit.public_references:
            remaining_sqlite_timeout(deadline)
            if ref.record_id in public or ref.delivery is None or ref.observation is None:
                raise ValueError('ambiguous or unavailable public producer')
            if dict(ref.context.scope) != scope:
                raise ValueError('foreign public producer scope')
            # Inspector checks same original closed owner and retained ACK.
            if type(ref.observation) is not OriginalSpotObservation:
                raise ValueError('unsupported public producer observation')
            facts = inspect_original_spot_observation(ref.observation).to_native()
            if facts.get('kind') != 'original_spot_public_producer_observation_v1':
                raise ValueError('original public producer required')
            public[ref.record_id] = ref
        for group in audit.operation_references:
            for key, references in group:
                if key not in ('observations', 'finance', 'owners'):
                    if references: raise ValueError('unsupported original receipt group')
                    continue
                for ref in references:
                    remaining_sqlite_timeout(deadline)
                    if ref.record_id in all_ids or ref.delivery is None or ref.observation is None:
                        raise ValueError('ambiguous or unavailable operation reference')
                    all_ids.add(ref.record_id)
                    if dict(ref.context.scope) != scope:
                        raise ValueError('foreign operation reference scope')
                    spec = next((row for row in specs if type(ref.observation) is row[0]), None)
                    if spec is None: raise ValueError('unsupported original observation')
                    facts = spec[1](ref.observation).to_native()
                    native_scope = facts.get('native_scope', facts.get('scope'))
                    if type(native_scope) is not dict: raise ValueError('original observation scope unavailable')
                    entry = facts.get('entry_id', native_scope.get('entry_id'))
                    if type(entry) is not str or not entry:
                        raise ValueError('original entry identity unavailable')
                    if ref.context.generation is not None and ref.context.generation != entry:
                        raise ValueError('original reference generation differs')
                    group_row = grouped.setdefault(entry, dict(features=[], upstream=[], observations=[], finance=[], owners=[]))
                    if len(grouped) > 4096:
                        raise ValueError('bounded original subject selection required')
                    if type(ref.observation) is OriginalSpotObservation:
                        if key != 'observations': raise ValueError('runtime observation group mismatch')
                        kind = facts.get('kind')
                        if kind == 'original_spot_feature_observation_v1':
                            group_row['features'].append((ref, facts)); group_row['observations'].append(ref)
                        elif kind == 'original_spot_upstream_observation_v1':
                            group_row['upstream'].append((ref, facts))
                        elif kind == 'original_spot_admission_observation_v1':
                            group_row['observations'].append(ref)
                        else: raise ValueError('unsupported runtime observation kind')
                    elif type(ref.observation) in (OriginalSpotEntryObservation, OriginalSpotStateObservation):
                        if key != 'observations': raise ValueError('observation group mismatch')
                        group_row['observations'].append(ref)
                    elif type(ref.observation) is NativeFinanceCommitObservation:
                        if key != 'finance': raise ValueError('finance group mismatch')
                        group_row['finance'].append(ref)
                    else:
                        if key != 'owners' or bot != 'TREND': raise ValueError('owner group mismatch')
                        group_row['owners'].append(ref)
    if not grouped and bot != 'SPOT': raise ValueError('no original closed subjects')
    subjects = []
    for entry, row in grouped.items():
        remaining_sqlite_timeout(deadline)
        if len(row['features']) != 1 or len(row['upstream']) != 1 or len(row['owners']) > 1:
            raise ValueError('incomplete or ambiguous original entry references')
        feature_ref, feature = row['features'][0]
        upstream_ref, upstream = row['upstream'][0]
        if (upstream.get('feature_observation_id') != feature.get('observation_id')
                or upstream.get('feature_observation_sha256') != digest(feature)):
            raise ValueError('original upstream feature link differs')
        graph = upstream.get('upstream')
        if type(graph) is not dict:
            raise ValueError('original producer graph unavailable')
        incomplete_spot = (bot == 'SPOT' and graph.get('complete') is False
                           and type(graph.get('reason_codes')) is list and bool(graph['reason_codes']))
        if not incomplete_spot and (graph.get('complete') is not True or graph.get('reason_codes')):
            raise ValueError('original producer graph unavailable')
        producer_rows = graph.get('producer_refs')
        if type(producer_rows) is not list or (not producer_rows and not incomplete_spot):
            raise ValueError('original producer references unavailable')
        ids = [item.get('record_id') if type(item) is dict else None for item in producer_rows]
        if any(type(item) is not str for item in ids) or len(set(ids)) != len(ids):
            raise ValueError('ambiguous original producer reference')
        if any(item not in public for item in ids):
            raise ValueError('original producer reference missing')
        subjects.append(dict(entry_id=entry, feature_reference=feature_ref,
            upstream_reference=upstream_ref, producer_references=tuple(public[item] for item in ids),
            cash_options=dict(observation_receipts=tuple(row['observations']),
                finance_receipts=tuple(row['finance']),
                owner_receipt=row['owners'][0] if row['owners'] else None,
                finance_connection=connection, journal_capability=journal_capability,
                owner_journal_capability=owner_journal_capability)))
    for module, name, function, binding in bindings:
        actual, _ = _origin(module, name)
        if actual is not function or not binding.matches(actual):
            raise ValueError('original selector source changed')
    actual, _ = _origin('trading.original_trend_worker_capture', accessor_name)
    if (actual is not current or not current_binding.matches(actual) or current(refresh=True) is not receiver
            or receiver.sources is not sources or any(service.scope != scope for service, _ in sources)):
        raise ValueError('original closed read changed')
    return tuple(subjects)


def select_original_trend_sim_training_inputs(receiver, *, owner_journal_capability, deadline):
    """Select actual closed references; original readers decide eligibility."""
    from sqlite_safety import remaining_sqlite_timeout
    from trading.native_training_qualification import _origin
    from trading.original_trend_worker_capture import (OriginalTrendSimClosedSourceRead,
        _current_original_trend_sim_closed_read)

    remaining_sqlite_timeout(deadline)
    current, current_binding = _origin('trading.original_trend_worker_capture',
                                       '_current_original_trend_sim_closed_read')
    check, check_binding = _origin('trading.original_trend_worker_capture',
                                   'OriginalTrendSimClosedSourceRead._check')
    if (current is not _current_original_trend_sim_closed_read
            or type(receiver) is not OriginalTrendSimClosedSourceRead
            or getattr(type(receiver), '_check') is not check
            or current(refresh=True) is not receiver):
        raise ValueError('actual active original closed read required')
    roster = check(receiver, refresh=True)
    sources = receiver.sources
    connection, journal_capability = receiver.connection, receiver.journal_capability
    if type(sources) is not tuple or not 2 <= len(sources) <= 6 or len(roster.states) != len(sources):
        raise ValueError('bounded complete original closed roster required')
    scope = dict(sources[0][0].scope)
    if any(service.scope != scope for service, _ in sources):
        raise ValueError('closed source scope differs')
    states = []
    for service, audit in sources:
        remaining_sqlite_timeout(deadline)
        matches = [state for state in roster.states if state['service'] is service
                   and state.get('SIM_source_closed_audit') is audit]
        if len(matches) != 1 or any(state is matches[0] for state in states):
            raise ValueError('original closed source roster is ambiguous')
        states.append(matches[0])
    subjects = _select_original_subjects(receiver, bot='TREND',
        owner_journal_capability=owner_journal_capability, deadline=deadline)
    receipt_paths = tuple(state['receipt_path'] for state in states)
    services = tuple(service for service, _ in sources)
    actual_current, _ = _origin('trading.original_trend_worker_capture',
                                '_current_original_trend_sim_closed_read')
    actual_check, _ = _origin('trading.original_trend_worker_capture',
                              'OriginalTrendSimClosedSourceRead._check')
    if (actual_current is not current or not current_binding.matches(actual_current)
            or actual_check is not check or not check_binding.matches(actual_check)
            or getattr(type(receiver), '_check') is not check
            or current(refresh=True) is not receiver or check(receiver, refresh=True) is not roster
            or receiver.sources is not sources or receiver.connection is not connection
            or receiver.journal_capability is not journal_capability
            or any(service.scope != scope for service in services)):
        raise ValueError('original closed source changed')
    return dict(receipt_paths=receipt_paths, subjects=subjects, scope=dict(scope),
                closed_owner_services=services)


def select_original_spot_sim_corpus_inputs(receiver, *, deadline):
    """Select receipts from the active, separately scoped SPOT Main read."""
    from sqlite_safety import remaining_sqlite_timeout
    from trading.native_training_qualification import _origin
    from trading.original_trend_worker_capture import _current_original_spot_sim_closed_read

    remaining_sqlite_timeout(deadline)
    module = 'trading.original_trend_worker_capture'
    name = '_current_original_spot_sim_closed_read'
    current, binding = _origin(module, name)
    if current is not _current_original_spot_sim_closed_read or current(refresh=True) is not receiver:
        raise ValueError('actual active original SPOT SIM read required')
    settings = receiver.host._dev_spot_worker_capture
    states = tuple(settings.worker_states)
    sources = receiver.sources
    paths = tuple(state['receipt_path'] for state in states)
    services = tuple(service for service, _ in sources)
    scope = dict(services[0].scope)
    select, select_binding = _origin(__name__, '_select_original_subjects')
    if select is not _select_original_subjects:
        raise ValueError('original SPOT SIM subject selector changed')
    subjects = select(receiver, bot='SPOT', owner_journal_capability=None, deadline=deadline)
    remaining_sqlite_timeout(deadline)
    actual_current, _ = _origin(module, name)
    actual_select, _ = _origin(__name__, '_select_original_subjects')
    if (actual_current is not current or not binding.matches(actual_current)
            or actual_select is not select or not select_binding.matches(actual_select)
            or current(refresh=True) is not receiver or receiver.sources is not sources
            or receiver.host._dev_spot_worker_capture is not settings
            or len(states) != len(settings.worker_states)
            or any(a is not b for a, b in zip(states, settings.worker_states, strict=True))
            or tuple(state['receipt_path'] for state in states) != paths
            or any(service.scope != scope for service in services)):
        raise ValueError('original SPOT SIM corpus inputs changed')
    return dict(receipt_paths=paths, subjects=subjects, scope=scope, closed_owner_services=services)
