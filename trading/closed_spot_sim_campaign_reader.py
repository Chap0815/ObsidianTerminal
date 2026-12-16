"""Read committed SPOT and TREND SIM campaign DATA without a live owner."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
import stat

from trading.file_paths import checked_path, io_path
from trading.original_persistence_receipts import canonical, digest
from trading.original_spot_sim_training_job import _campaign_manifest_bytes


_FEATURE = 'original_spot_feature_receipt_v1'
_UPSTREAM = 'original_spot_upstream_receipt_v1'
_PUBLIC = 'original_spot_public_producer_receipt_v1'
_FILL = 'original_spot_entry_fill_receipt_v1'
_PROMOTION = 'original_spot_entry_promotion_receipt_v1'
_STATE = 'original_spot_state_receipt_v1'
_FINANCE = 'native_finance_commit_receipt_v1'
_RAW = frozenset({_FEATURE, _UPSTREAM, _PUBLIC})
_ROLES = _RAW | {_FILL, _PROMOTION, _STATE, _FINANCE, 'original_spot_acquisition_state_receipt_v1',
                 'original_spot_recovery_read_receipt_v1'}
_PERSISTENCE_KINDS = {
    'fact_commit_observation': 'native_receipt_fact_commit_return_v1',
    'witness_commit_observation': 'native_receipt_witness_commit_return_v1',
    'readback_observation': 'native_receipt_delivery_readback_v1',
}
_SPOT_WORKER_CORPUS_DOMAIN = 'original_spot_sim_worker_corpus_v1'
_SPOT_WORKER_OWNER_BASIS = 'original_spot_sim_worker_corpus_owner_basis_v1'


def _hex_digest(value):
    return type(value) is str and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def _aggregate_campaign_digest(value, *, deadline):
    """Hash a bounded set of verified partitions without serializing a new export."""
    from sqlite_safety import remaining_sqlite_timeout

    encoder = json.JSONEncoder(sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
    digest_stream = sha256()
    for index, text in enumerate(encoder.iterencode(value)):
        if index % 1024 == 0:
            remaining_sqlite_timeout(deadline)
        digest_stream.update(text.encode('utf-8'))
    remaining_sqlite_timeout(deadline)
    return digest_stream.hexdigest()


def _export_file(path, maximum):
    path = io_path(checked_path(path, label='SPOT SIM campaign export file'))
    with path.open('rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= maximum:
            raise ValueError('bounded unaliased SPOT SIM export file required')
        raw = stream.read(maximum + 1)
    if len(raw) != info.st_size:
        raise ValueError('SPOT SIM export size changed')
    return raw


def _available_ms(projection):
    stamp = datetime.fromisoformat(projection['label_available_time'])
    elapsed = stamp - datetime(1970, 1, 1, tzinfo=timezone.utc)
    if elapsed.microseconds % 1000:
        raise ValueError('original SPOT SIM availability must preserve milliseconds')
    return (elapsed.days * 86400 + elapsed.seconds) * 1000 + elapsed.microseconds // 1000


def _read_campaign_records(sqls, campaign, seen, finance_seen, deadline, owner_coverage, raw_available_ms):
    from core.native_finance_receipt_reader import _receipt_rows
    from core.original_receipt_store import _validate_record, _validate_witness
    from sqlite_safety import remaining_sqlite_timeout

    records = campaign['records']
    entry = campaign['projection']['entry_id']
    bound = campaign['available_by_ms']
    references = campaign['projection']['raw_receipt_refs']
    raw_refs = {ref['record_id']: (ref['record_sha256'], ref['witness_sha256']) for ref in references}
    if len(raw_refs) != len(references):
        raise ValueError('duplicate original SPOT campaign raw receipt reference')
    if type(records) is not list or not 2 <= len(records) <= 130:
        raise ValueError('bounded original SPOT campaign receipt inventory required')
    found = set()
    roles = defaultdict(list)
    raw_namespaces = {}
    previous = None
    label_clock_upper = raw_clock_upper = 0
    worker = campaign['schema_version'] == 3
    has_observations = campaign['schema_version'] >= 2
    namespaces = [digest(identity) for identity in (campaign['receipt_identities'] if worker
                                                    else [campaign['receipt_identity']])]
    receipt_fields = {'record_id', 'record_sha256', 'witness_sha256', 'persistence_upper_ms'}
    if has_observations:
        receipt_fields.add('persistence_observations')
    if worker:
        receipt_fields.add('receipt_index')
    for item in records:
        remaining_sqlite_timeout(deadline)
        if type(item) is not dict or set(item) != receipt_fields:
            raise ValueError('original SPOT campaign receipt fields changed')
        record_id, record_sha, witness_sha = item['record_id'], item['record_sha256'], item['witness_sha256']
        if (type(record_id) is not str or not 1 <= len(record_id) <= 256
                or (previous is not None and previous >= record_id)
                or not _hex_digest(record_sha) or not _hex_digest(witness_sha)):
            raise ValueError('original SPOT campaign receipt identity changed')
        previous = record_id
        index = item['receipt_index'] if worker else 0
        if type(index) is not int or not 0 <= index < len(sqls):
            raise ValueError(f"original {campaign['scope']['bot']} SIM receipt partition differs")
        spans = item['persistence_upper_ms']
        if (type(spans) is not dict or spans.keys() != _PERSISTENCE_KINDS.keys()
                or any(type(value) is not int or not 0 < value <= bound for value in spans.values())):
            raise ValueError('recorded SPOT campaign persistence bounds differ')
        if record_id in raw_refs:
            if raw_refs[record_id] != (record_sha, witness_sha):
                raise ValueError('original SPOT campaign raw reference differs')
            found.add(record_id)
            raw_namespaces[record_id] = namespaces[index]
        rows = _receipt_rows(sqls[index], record_id)
        if len(rows) != 1:
            raise ValueError('original SPOT campaign receipt unavailable')
        if worker and any(_receipt_rows(other_sql, record_id) for other, other_sql in enumerate(sqls)
                          if other != index):
            raise ValueError(f"original {campaign['scope']['bot']} SIM receipt appears in another partition")
        raw, stored_sha, size, declared, witness_raw, stored_witness_sha, witness_id = rows[0]
        if (type(raw) is not bytes or size != declared or len(raw) != size or sha256(raw).hexdigest() != record_sha
                or stored_sha != record_sha or type(witness_raw) is not bytes
                or stored_witness_sha != witness_sha or witness_id != record_id):
            raise ValueError('original SPOT campaign fact or witness bytes differ')
        record = _validate_record(raw)
        witness = _validate_witness(witness_raw, witness_sha, record_id, record_sha)
        if record['record_id'] != record_id or record['scope'] != campaign['scope'] or witness['witness_kind'] != 'fact_commit_ack':
            raise ValueError('original SPOT campaign receipt scope differs')
        witness_upper = witness['available_by_ms']
        if witness_upper is not None and witness_upper > bound:
            raise ValueError('original SPOT campaign persisted witness bound differs from label availability')
        if has_observations:
            _check_persistence_observations(item['persistence_observations'], spans, witness)
        observation = record['observation']
        kind = record['kind']
        if kind not in _ROLES or (kind in _RAW) != (record_id in raw_refs):
            raise ValueError('original SPOT campaign receipt role differs')
        if has_observations:
            receipt_upper = _recorded_receipt_upper(kind, observation, spans)
            label_clock_upper = max(label_clock_upper, receipt_upper)
            if kind in _RAW:
                raw_clock_upper = max(raw_clock_upper, receipt_upper)
        if owner_coverage is not None:
            coverage = owner_coverage[index]
            coverage['receipts'].add(record_id)
            coverage['writers'].add(witness['writer_id'])
            if kind != _PUBLIC:
                coverage['operations'].add(record['operation_id'])
            if kind == _FEATURE:
                coverage['entry_operations'].add(record['operation_id'])
        roles[kind].append(record)
        if kind == _PUBLIC:
            if observation['entry_id'] is not None:
                raise ValueError('original SPOT campaign producer reference differs')
        else:
            actual = observation['native_scope']['entry_id'] if kind == _FINANCE else observation.get('entry_id')
            if actual != entry or record_id in seen:
                raise ValueError('original SPOT campaign receipt assigned to another entry')
            seen.add(record_id)
    if found != raw_refs.keys():
        raise ValueError('original SPOT campaign raw receipt inventory is incomplete')
    if has_observations and (bound != label_clock_upper or raw_available_ms != raw_clock_upper):
        raise ValueError('original SIM campaign availability differs from receipt clocks')
    _check_campaign_roles(roles, campaign['projection'], finance_seen, raw_refs, raw_namespaces)


def _check_writer_coverage(writer, coverage):
    service, = writer['services']
    if len(coverage['writers']) != 1 or len(coverage['receipts']) > service['stored']:
        raise ValueError('original SPOT campaign writer receipt coverage differs')
    if (writer.get('actor_policy') != 'original_spot_sim_same_actor_v1'
            or writer.get('worker_closed_audit_qualified') is not False):
        raise ValueError('original SPOT campaign entry capture audit coverage differs')
    _check_capture_coverage(writer, coverage['operations'], coverage['entry_operations'])


def _check_capture_coverage(writer, operations, entry_operations, *, worker=False):
    count = writer.get('selected_operation_count')
    if type(count) is not int or count != len(operations):
        raise ValueError('original SIM campaign selected operation coverage differs')
    audits = writer.get('selected_entry_capture_audits')
    if type(audits) is not list or not len(entry_operations) <= len(audits) <= count:
        raise ValueError('original SIM campaign entry capture audit coverage differs')
    counters = {'started', 'finished', 'features', 'failures'}
    flags = {'account_truth_verified', 'serving_authorized', 'source_authority_verified'} if worker else set()
    counters.add('admissions' if worker else 'upstream_failures')
    for audit in audits:
        if (type(audit) is not dict or set(audit) != counters | flags
                or any(type(audit[key]) is not int or audit[key] < 0 for key in counters)
                or any(audit[key] is not False for key in flags)
                or audit['started'] <= 0 or audit['started'] != audit['finished']
                or audit['failures'] or audit.get('upstream_failures', 0)):
            raise ValueError('original SIM campaign entry capture audit is unready')


def _check_closed_writer(writer, *, worker, partitions, spot_worker=False):
    if spot_worker:
        kind = _SPOT_WORKER_OWNER_BASIS
    elif worker:
        kind = 'original_spot_sim_closed_worker_owner_basis_v1'
    else:
        kind = 'original_spot_sim_closed_same_actor_owner_basis_v1'
    if type(writer) is not dict or writer.get('kind') != kind:
        raise ValueError('recorded SIM closed owner basis required')
    services = writer.get('services')
    if type(services) is not list or len(services) != partitions:
        raise ValueError('recorded SIM closed writer roster required')
    for service in services:
        if (type(service) is not dict or service.get('resources_closed') is not True
                or service.get('worker_alive') is not False
                or any(type(service.get(key)) is not int or service[key] != 0
                       for key in ('queued', 'dropped', 'failures', 'capture_failures'))
                or any(type(service.get(key)) is not int or service[key] < (0 if worker else 1)
                       for key in ('accepted', 'stored'))
                or service['accepted'] != service['stored']):
            raise ValueError('recorded SIM writer was not closed cleanly')


def _check_worker_writer_coverage(writer, coverages, receipt_roles, *, spot_worker=False):
    audit_pins = writer.get('closed_source_audit_sha256')
    roles = writer.get('selected_original_worker_roles')
    actor_policy = _SPOT_WORKER_CORPUS_DOMAIN if spot_worker else 'original_spot_sim_closed_worker_v1'
    bot = 'SPOT' if spot_worker else 'TREND'
    if (writer.get('actor_policy') != actor_policy
            or writer.get('worker_closed_audit_qualified') is not True
            or writer.get('same_actor_SIM_only') is not False
            or writer.get('durable_cross_process_qualified') is not False
            or type(audit_pins) is not list or len(audit_pins) != len(coverages)
            or not all(_hex_digest(pin) for pin in audit_pins) or len(set(audit_pins)) != len(audit_pins)):
        raise ValueError(f'recorded {bot} SIM closed worker coverage differs')
    writers = set()
    selected_roles = set()
    for service, coverage, role in zip(writer['services'], coverages, receipt_roles, strict=True):
        selected = coverage['writers']
        if len(selected) > 1 or writers & selected or len(coverage['receipts']) > service['stored']:
            raise ValueError(f'original {bot} SIM writer receipt coverage differs')
        writers.update(selected)
        if selected:
            selected_roles.add(role)
    if roles != sorted(selected_roles):
        raise ValueError(f'original {bot} SIM selected worker roster differs')
    _check_capture_coverage(writer, set().union(*(item['operations'] for item in coverages)),
                            set().union(*(item['entry_operations'] for item in coverages)), worker=True)


def _check_campaign_roles(roles, projection, finance_seen, raw_refs, raw_namespaces):
    import math

    from core.original_spot_receipt_reader import _close, _number
    from trading.native_finance_journal import TRADE_COLUMNS
    from trading.original_spot_state_capture import _terminal_match, _terminal_trade, _trade_match

    if any(len(roles[kind]) != 1 for kind in (_FEATURE, _UPSTREAM, _FILL, _PROMOTION)) or not roles[_FINANCE]:
        raise ValueError('original SPOT campaign required receipt roles missing')
    feature = roles[_FEATURE][0]
    observation = feature['observation']
    upstream = roles[_UPSTREAM][0]['observation']
    producers = {record['record_id']: (record['observation']['observation_id'], record['observation_sha256'])
                 for record in roles[_PUBLIC]}
    selected = upstream['upstream']['producer_refs']
    if (feature['record_id'] != projection['feature_record_id'] or digest(feature) != projection['feature_record_sha256']
            or upstream['feature_observation_id'] != feature['observation']['observation_id']
            or upstream['feature_observation_sha256'] != feature['observation_sha256']
            or len(selected) != len(producers)
            or {ref['record_id']: (ref['observation_id'], ref['observation_sha256']) for ref in selected} != producers):
        raise ValueError('original SPOT campaign feature and upstream receipts differ')
    _check_normalized_feature(projection, feature, upstream['upstream'], roles[_PUBLIC], raw_refs, raw_namespaces)
    fill = roles[_FILL][0]
    entry_promotion = roles[_PROMOTION][0]['observation']
    if (fill['observation']['feature_observation_id'] != feature['observation']['observation_id']
            or fill['observation']['feature_observation_sha256'] != feature['observation_sha256']
            or fill['observation']['entry_invocation_id'] != feature['observation']['invocation_id']
            or entry_promotion['fill_observation_id'] != fill['observation']['observation_id']
            or entry_promotion['fill_observation_sha256'] != fill['observation_sha256']
            or any(entry_promotion[key] != fill['observation'][key]
                   for key in ('feature_observation_id', 'feature_observation_sha256', 'entry_invocation_id'))):
        raise ValueError('original SPOT campaign fill and promotion receipts differ')
    fill_interval = fill['observation']['observed_interval']
    if (observation['observed_interval']['monotonic_after_ns'] > fill_interval['monotonic_before_ns']
            or fill_interval['monotonic_after_ns'] > entry_promotion['observed_interval']['monotonic_before_ns']):
        raise ValueError('original SPOT campaign feature, fill or promotion order differs')
    state_records = {record['observation']['observation_id']: record for record in roles[_STATE]}
    states = sorted((record['observation'] for record in roles[_STATE]),
                    key=lambda event: (event['monotonic_before_ns'], event['revision_before']))
    promotions = [event for event in states if event['stage'] == 'entry_promotion']
    removals = [event for event in states if event['stage'] in ('terminal_remove', 'recovery_terminal_remove')]
    if len(promotions) != 1 or len(removals) != 1:
        raise ValueError('original SPOT campaign promotion or terminal state missing')
    promotion, removal = promotions[0], removals[0]
    reference = entry_promotion['state_event_ref']
    if (reference['id'] != promotion['observation_id'] or reference['sha256'] != digest(promotion)
            or reference['writer_id'] != promotion['writer_id'] or reference['revision'] != promotion['revision_after']
            or any(state['writer_id'] != promotion['writer_id'] for state in states)
            or removal['effect_outcome'] != 'removed'):
        raise ValueError('original SPOT campaign state generation differs')
    _check_state_continuity(states, promotion)
    terminal_count = 0
    terminal_ack = None
    finance = {}
    for record in roles[_FINANCE]:
        obs = record['observation']
        checkpoint = obs['owner_checkpoint']
        if checkpoint is not None and checkpoint['kind'] in ('native_spot_owner_checkpoint_v1', 'native_spot_owner_checkpoint_v2'):
            basis = checkpoint['state_entry_pin']
            if any(canonical(basis[key]) != canonical(promotion['after'][state_key]) for key, state_key in (
                    ('entry_id', 'entry_id'), ('buy_time', 'buy_time'), ('buy_price', 'buy'),
                    ('original_amount', 'original_amount'))):
                raise ValueError('original SPOT campaign finance owner basis differs')
        ack = obs['commit_result']['commit_ack_observation']
        key = (ack['generation_id'], ack['trade_id'])
        if key in finance_seen or ack['first_ack_verified'] is not True:
            raise ValueError('original SPOT campaign finance receipt repeated or unconfirmed')
        finance_seen.add(key)
        partial = dict(zip(TRADE_COLUMNS, obs['actual_params']))['is_partial']
        if partial == 0:
            terminal_count += 1
            terminal_ack = ack
        finance[key] = (record, ack['monotonic_after_ns'])
    if terminal_count != 1:
        raise ValueError('one original SPOT campaign terminal finance receipt required')
    _check_projection_times(projection, observation, terminal_ack)
    matched = set()
    fragments = []
    partial_quantity = 0.0
    fields = ('entry_id', 'symbol', 'bot_name', 'is_sim', 'is_futures', 'position_type', 'is_partial',
        'buy_price', 'buy_time', 'sell_price', 'sell_time', 'invested_usdt', 'fees_usdt', 'profit_usdt', 'exchange_order_id')
    partial_wals = {'partial_wal', 'full_partial_wal', 'recovery_wal'}
    terminal_wals = {'terminal_wal', 'recovery_terminal_wal'}
    for wal in states:
        stage = wal['stage']
        if stage not in partial_wals | terminal_wals:
            continue
        partial = stage in partial_wals
        pending = wal['updates'].get('accounting_pending_partials')
        trade = (pending[-1] if type(pending) is list and pending else None) if partial else _terminal_trade(wal)
        if type(trade) is not dict:
            raise ValueError('original SPOT campaign state WAL trade missing')
        matches = [(key, ack_ns) for key, (record, ack_ns) in finance.items() if (
            _trade_match(record['observation'], trade, wal) if partial else _terminal_match(record['observation'], wal)
        )]
        if len(matches) != 1:
            raise ValueError('original SPOT campaign state WAL lacks a unique finance receipt')
        key, ack_ns = matches[0]
        if key in matched:
            continue  # Recovery can write a later WAL for the same original financial effect.
        if not wal['monotonic_after_ns'] <= ack_ns <= removal['monotonic_before_ns']:
            raise ValueError('original SPOT campaign finance receipt chronology differs')
        if partial:
            debit = _number(wal['before']['amount']) - _number(wal['after']['amount'])
            if debit <= 0:
                raise ValueError('original SPOT campaign partial quantity debit missing')
            partial_quantity += debit
        elif removal['revision_before'] < wal['revision_after']:
            raise ValueError('original SPOT campaign terminal revision differs')
        clear = removal if not partial else next((event for event in states
            if event['stage'] in ('partial_clear', 'recovery_clear', 'full_partial_clear')
            and event['monotonic_before_ns'] >= ack_ns and event['revision_before'] >= wal['revision_after']
            and canonical(event['updates'].get('accounting_pending_partials')) == canonical(pending[:-1])), None)
        if clear is None:
            raise ValueError('original SPOT campaign partial clearance missing')
        finance_record, _ = finance[key]
        params = finance_record['observation']['actual_params']
        values = dict(zip(TRADE_COLUMNS, params))
        fragments.append(dict(generation_id=key[0], trade_id=key[1], actual_params_sha256=digest(params),
            model_outputs={name: values[name] for name in fields},
            wal_ref=_model_receipt_ref(state_records[wal['observation_id']]), sql_ref=_model_receipt_ref(finance_record),
            clear_ref=_model_receipt_ref(state_records[clear['observation_id']])))
        matched.add(key)
    if matched != finance.keys():
        raise ValueError('original SPOT campaign finance receipt has no matching lifecycle')
    entry_result = fill['observation']['native_result']
    initial = _number(entry_result['net_amount'])
    remaining = _number(removal['before']['amount'])
    if (initial <= 0 or remaining < 0 or removal['after'] is not None
            or canonical(promotion['after']['amount']) != canonical(entry_result['net_amount'])
            or not _close(partial_quantity + remaining, initial)):
        raise ValueError('original SPOT campaign quantity conservation differs')
    invested = math.fsum(_number(fragment['model_outputs']['invested_usdt']) for fragment in fragments)
    if not _close(invested, _number(entry_result['invested_usdt'])):
        raise ValueError('original SPOT campaign invested quote conservation differs')
    _check_modeled_target(projection, observation, fill, fragments, roles)


def _check_state_continuity(states, promotion):
    balances = ('amount', 'invested_usdt', 'accounting_pending_partials', 'accounting_pending',
        'accounting_pending_exchange_order_id', 'accounting_already_booked')
    entry_basis = ('entry_id', 'buy_time', 'buy', 'original_amount')
    previous = promotion
    for event in states:
        if event['state'] != 'RECORDED' or event['original_caller_verified'] is not True:
            raise ValueError('original SPOT campaign state caller unverified')
        if event is promotion:
            continue
        if event['revision_before'] < previous['revision_after']:
            raise ValueError('original SPOT campaign state continuity revision differs')
        before, prior = event['before'], previous['after']
        if type(before) is dict and type(prior) is dict and any(
                canonical(before.get(key)) != canonical(prior.get(key)) for key in balances):
            raise ValueError('original SPOT campaign financial state continuity differs')
        if any(canonical(snapshot.get(key)) != canonical(promotion['after'].get(key))
                for snapshot in (before, event['after']) if snapshot is not None for key in entry_basis):
            raise ValueError('original SPOT campaign entry state continuity differs')
        previous = event


def _stored_clock_upper(clock, sampled_ns):
    """Recompute recorded clock DATA without adopting a historical process clock."""
    from trading.native_finance_receipt_contract import _clock

    _clock(clock)
    if (clock['status'] != 'known' or type(sampled_ns) is not int
            or sampled_ns < clock['monotonic_before_ns']):
        raise ValueError('original SPOT campaign recorded clock upper unavailable')
    elapsed = sampled_ns - clock['monotonic_before_ns']
    upper = clock['upper_ms'] + (elapsed + 999999) // 1000000
    if not 0 < upper < 2**63:
        raise ValueError('original SPOT campaign recorded clock upper unavailable')
    return upper


def _recorded_receipt_upper(kind, observation, persistence_upper_ms):
    """Mirror the original reader's availability arithmetic over recorded DATA."""
    if kind == _FINANCE:
        ack = observation['commit_result']['commit_ack_observation']
        source_upper = _stored_clock_upper(ack['capture_after'], ack['monotonic_sampled_ns'])
    elif observation['kind'].startswith(('original_spot_state_write_', 'original_futures_state_write_')):
        source_upper = _stored_clock_upper(observation['capture_after'], observation['monotonic_after_ns'])
    else:
        interval = observation['observed_interval']
        source_upper = _stored_clock_upper(interval['clock_after'], interval['monotonic_after_ns'])

    available = max(source_upper, *persistence_upper_ms.values())
    if kind == _PUBLIC:
        clock = observation['producer']['interval']['after']['clock']
        available = max(available, _stored_clock_upper(clock, clock['monotonic_after_ns']))
    return available


def _check_persistence_observations(observations, bounds, witness):
    """Verify the saved span arithmetic and sequence as historical DATA."""
    from trading.native_finance_receipt_contract import _clock

    if type(observations) is not dict or observations.keys() != _PERSISTENCE_KINDS.keys():
        raise ValueError('original SPOT campaign persistence observations missing')
    fields = {'kind', 'monotonic_before_ns', 'monotonic_after_ns', 'monotonic_sampled_ns',
        'capture_before', 'capture_after', 'caller_loaded_manifest_sha256'}
    previous_sample = 0
    nonce = None
    for key, kind in _PERSISTENCE_KINDS.items():
        span = observations[key]
        if (type(span) is not dict or span.keys() != fields or span['kind'] != kind
                or not _hex_digest(span['caller_loaded_manifest_sha256'])):
            raise ValueError('original SPOT campaign persistence observation fields differ')
        start, finished, sampled = (span[name] for name in
            ('monotonic_before_ns', 'monotonic_after_ns', 'monotonic_sampled_ns'))
        if any(type(value) is not int for value in (start, finished, sampled)) or not previous_sample <= start <= finished <= sampled:
            raise ValueError('original SPOT campaign persistence observation order differs')
        for clock, lower, upper in ((span['capture_before'], start, finished), (span['capture_after'], finished, sampled)):
            _clock(clock)
            if clock['status'] == 'known' and not lower <= clock['monotonic_before_ns'] <= clock['monotonic_after_ns'] <= upper:
                raise ValueError('original SPOT campaign persistence clock lies outside its observation')
        after = span['capture_after']
        if _stored_clock_upper(after, sampled) != bounds[key] or (nonce is not None and after['process_nonce'] != nonce):
            raise ValueError('original SPOT campaign recorded persistence bound differs')
        previous_sample = sampled
        nonce = after['process_nonce']
    witness_sample = witness['monotonic_ns']
    if witness_sample is not None and not (
            observations['fact_commit_observation']['monotonic_sampled_ns'] <= witness_sample
            <= observations['witness_commit_observation']['monotonic_before_ns']):
        raise ValueError('original SPOT campaign witness sample lies outside the commit observations')


def _check_projection_times(projection, observation, terminal_ack):
    from trading.native_finance_receipt_contract import _clock
    from trading.original_futrend_training import _native_time

    interval = observation['observed_interval']
    before, after = interval['clock_before'], interval['clock_after']
    _clock(before)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    candidate_upper = _stored_clock_upper(after, after['monotonic_after_ns'])
    if (before['status'] != 'known' or not 0 < before['lower_ms'] <= candidate_upper < 2**63
            or projection['decision_lower_time'] != (epoch + timedelta(milliseconds=before['lower_ms'])).isoformat()
            or projection['candidate_time'] != (epoch + timedelta(milliseconds=candidate_upper)).isoformat()):
        raise ValueError('original SPOT campaign predecision time differs from its receipt')

    terminal_upper = _stored_clock_upper(terminal_ack['capture_after'], terminal_ack['monotonic_sampled_ns'])
    if terminal_upper != projection['original_terminal_COMMIT_upper_ms']:
        raise ValueError('original SPOT campaign terminal time differs from its receipt')
    closed = max(_native_time(projection['original_terminal_model_sell_time']),
                 epoch + timedelta(milliseconds=terminal_upper))
    if projection['label_closed_time'] != closed.isoformat():
        raise ValueError('original SPOT campaign terminal time differs from its label')


def _check_normalized_feature(projection, feature, graph, producers, raw_refs, raw_namespaces):
    from trading.expectancy_contract_codec import decode_original_feature_observation, normalize_original_spot_feature_observation

    def evidence(record):
        record_id = record['record_id']
        record_sha256, witness_sha256 = raw_refs[record_id]
        return dict(kind='original_native_record', id=record_id, sha256=record_sha256,
            witness_sha256=witness_sha256, namespace_identity_ref_sha256=raw_namespaces[record_id])

    nodes = [record['observation']['producer'] for record in producers]
    refs = {node['node_id']: evidence(record) for node, record in zip(nodes, producers, strict=True)}
    if len(refs) != len(nodes) or refs.keys() != {link['node_id'] for link in graph['nodes']}:
        raise ValueError('original SPOT campaign feature observation differs from its producer receipts')
    normalized = normalize_original_spot_feature_observation(feature['observation'], graph, nodes,
        feature_ref=evidence(feature), node_refs=refs)
    if (decode_original_feature_observation(normalized).content_digest
            != projection['raw_normalized_observation_sha256']):
        raise ValueError('original SPOT campaign feature observation differs from its receipts')


def _model_receipt_ref(record):
    return dict(record_id=record['record_id'], sha256=digest(record))


def _check_modeled_target(projection, observation, fill, fragments, roles):
    from decimal import Decimal
    from fractions import Fraction
    from trading.original_spot_cash_contract import build_original_spot_model_cost_evidence

    entry = fill['observation']
    if entry['original_order'] is not None:
        raise ValueError('original SPOT campaign SIM fill contains a private order')
    modeled = build_original_spot_model_cost_evidence(
        scope=projection['scope'], entry_id=projection['entry_id'],
        symbol=observation['symbol'].removesuffix('/USDT'),
        entry_result=entry['native_result'], fragments=fragments,
        source_refs=[_model_receipt_ref(record) for kind, records in roles.items()
                     if kind not in (_UPSTREAM, _PUBLIC) for record in records],
    )
    target = modeled['target']
    ratio = target['exact_model_return_ratio']
    if (modeled['data_status'] != 'internally_complete' or ratio is None
            or digest(target) != projection['model_target_sha256']
            or fragments[-1]['model_outputs']['sell_time'] != projection['original_terminal_model_sell_time']):
        raise ValueError('original SPOT campaign modeled target differs from its receipts')
    bps = float(Fraction(Decimal(ratio['numerator'])) / Fraction(Decimal(ratio['denominator'])) * 10000)
    if bps != projection['grouped_label_row']['net_return_bps']:
        raise ValueError('original SPOT campaign modeled target differs from its label')


def read_closed_spot_sim_campaign_export(output, *, receipt_path, expected_scope,
                                         expected_export_sha256, as_of_ms, deadline):
    """Read a pinned job export as of a cutoff. This grants no training authority."""
    result, _, _, _, _ = _read_pinned_spot_sim_campaign_export(
        output, receipt_paths=(receipt_path,), expected_scope=expected_scope,
        expected_export_sha256=expected_export_sha256, as_of_ms=as_of_ms, deadline=deadline,
    )
    return result


def read_closed_spot_sim_worker_campaign_export(output, *, receipt_paths, expected_scope,
                                                expected_export_sha256, as_of_ms, deadline):
    """Read a closed-worker SPOT SIM corpus with its original receipt partitions."""
    result, _, _, _, _ = _read_pinned_spot_sim_campaign_export(
        output, receipt_paths=receipt_paths, expected_scope=expected_scope,
        expected_export_sha256=expected_export_sha256, as_of_ms=as_of_ms,
        deadline=deadline, spot_worker=True,
    )
    return result


def read_closed_trend_sim_campaign_export(output, *, receipt_paths, expected_scope,
                                          expected_export_sha256, as_of_ms, deadline):
    """Read a TREND SIM DATA export with its original receipt partitions."""
    if type(expected_scope) is not dict or expected_scope.get('bot') != 'TREND':
        raise ValueError('explicit TREND SIM campaign scope required')
    result, _, _, _, _ = _read_pinned_spot_sim_campaign_export(
        output, receipt_paths=receipt_paths, expected_scope=expected_scope,
        expected_export_sha256=expected_export_sha256, as_of_ms=as_of_ms, deadline=deadline,
    )
    return result


def _read_pinned_spot_sim_campaign_export(output, *, receipt_paths, expected_scope,
                                           expected_export_sha256, as_of_ms, deadline,
                                           require_observations=False, spot_worker=False):
    from sqlite_safety import remaining_sqlite_timeout
    from core.native_finance_receipt_reader import _snapshot
    from tools.original_futrend_train import _export_digest
    from tools.simulation_workspace import MANIFEST_MAX_BYTES
    from trading.model_review_status import _validate_sim_report
    from trading.native_finance_journal import _identity
    from trading.original_spot_sim_training_job import _private_receipts

    remaining_sqlite_timeout(deadline)
    if (not _hex_digest(expected_export_sha256) or type(as_of_ms) is not int or not 0 < as_of_ms < 2**63
            or type(expected_scope) is not dict or expected_scope.get('bot') not in ('SPOT', 'TREND')
            or expected_scope.get('mode') != 'SIM'):
        raise ValueError('explicit pinned original SIM campaign export and cutoff required')
    trend = expected_scope['bot'] == 'TREND'
    if spot_worker and trend:
        raise ValueError('SPOT worker export requires SPOT SIM scope')
    minimum = 2 if spot_worker else 1
    maximum = 6 if trend else 2 if spot_worker else 1
    if type(receipt_paths) is not tuple or not minimum <= len(receipt_paths) <= maximum:
        raise ValueError('explicit original SIM receipt partition roster required')
    output = checked_path(output, label='original SIM campaign export')
    paths = tuple(checked_path(path, label='original SIM receipt') for path in receipt_paths)
    report_name, batch_name = 'original_spot_sim.report.json', 'original_spot_sim.campaigns.json'
    exports = {name: _export_file(output / name, MANIFEST_MAX_BYTES) for name in (report_name, batch_name)}
    if _export_digest(output, exports) != expected_export_sha256:
        raise ValueError('original SPOT SIM export digest differs')
    report = json.loads(exports[report_name])
    batch = json.loads(exports[batch_name])
    bot = expected_scope['bot']
    prefix = f'closed_{bot.lower()}_sim_campaign'
    versions = (2, 3) if trend else (3,) if spot_worker else (1, 2)
    if (type(batch) is not dict or set(batch) != {'kind', 'schema_version', 'report_sha256', 'source_pins', 'campaigns'}
            or type(batch['schema_version']) is not int or batch['schema_version'] not in versions
            or batch['kind'] != f"{prefix}_batch_data_v{batch['schema_version']}"
            or batch['report_sha256'] != sha256(exports[report_name]).hexdigest()
            or _campaign_manifest_bytes(batch) != exports[batch_name]):
        raise ValueError('original SPOT SIM campaign export fields changed')
    worker = batch['schema_version'] == 3
    if worker != (len(paths) > 1):
        raise ValueError('original SIM export and receipt partition roster differ')
    if require_observations and batch['schema_version'] < 2:
        raise ValueError('original SIM fit DATA requires recorded persistence observations')
    pins = batch['source_pins']
    if (type(pins) is not dict or set(pins) != {
            'trading/original_spot_sim_training_job.py', 'trading/native_spot_data_publication.py'}
            or not all(_hex_digest(pin) for pin in pins.values())):
        raise ValueError('original SPOT SIM publisher pins unavailable')
    corpus, _, _, _ = _validate_sim_report(report)
    if (report['state'] != 'corpus_only' or report['same_actor_SIM_only'] is not (not worker)
            or corpus['scope'] != expected_scope):
        raise ValueError('original SPOT SIM corpus scope differs')
    if spot_worker and (report['kind'] != _SPOT_WORKER_CORPUS_DOMAIN
                        or report['training_domain'] != _SPOT_WORKER_CORPUS_DOMAIN
                        or report['fit_requested'] is not False
                        or report['worker_closed_audit_qualified'] is not False
                        or report['durable_cross_process_qualified'] is not False):
        raise ValueError('original SPOT worker report must be corpus-only')
    projections = {item['entry_id']: item for item in corpus['campaign_projections']}
    raw_rows = {row['entry_id']: row for row in corpus['raw_rows']}
    entries = set(projections)
    campaigns = batch['campaigns']
    if type(campaigns) is not list or not projections or len(projections) != len(campaigns):
        raise ValueError('original SPOT SIM campaign coverage differs')
    receipt_identities = [_identity(path, directory=False) for path in paths]
    receipt_roles = None
    if worker:
        first = campaigns[0]
        if type(first) is not dict:
            raise ValueError(f'original {bot} SIM receipt partition roster differs')
        expected_identities = first.get('receipt_identities')
        receipt_roles = first.get('receipt_roles')
        locations = {digest(identity): (identity, path) for identity, path in zip(receipt_identities, paths, strict=True)}
        if (type(expected_identities) is not list or len(expected_identities) != len(paths)
                or type(receipt_roles) is not list or len(receipt_roles) != len(paths)
                or receipt_roles[:2] != ['monitor', 'scan']
                or any(role != 'emergency' for role in receipt_roles[2:])
                or len(locations) != len(paths)
                or len({(item['volume_id'], item['file_id']) for item in receipt_identities}) != len(paths)):
            raise ValueError(f'original {bot} SIM receipt partition roster differs')
        ordered_paths = []
        for identity in expected_identities:
            actual, path = locations.pop(digest(identity), (None, None))
            if type(identity) is not dict or identity != actual:
                raise ValueError(f'original {bot} SIM receipt partition differs')
            ordered_paths.append(path)
        receipt_identities = expected_identities
        paths = tuple(ordered_paths)
    seen = set()
    finance_seen = set()
    ready = []
    closed_writer = None
    owner_coverage = ([{'receipts': set(), 'writers': set(), 'operations': set(), 'entry_operations': set()}
                       for _ in paths] if batch['schema_version'] >= 2 else None)
    identity_field = 'receipt_identities' if worker else 'receipt_identity'
    expected_identity = receipt_identities if worker else receipt_identities[0]
    campaign_fields = {'kind', 'schema_version', 'scope', identity_field, 'records', 'writer',
                       'projection', 'available_by_ms', 'training_qualified', 'serving_authorized'}
    if worker:
        campaign_fields.add('receipt_roles')

    def read_campaigns(sqls):
        nonlocal closed_writer
        for campaign in campaigns:
            remaining_sqlite_timeout(deadline)
            if (type(campaign) is not dict or set(campaign) != campaign_fields
                    or type(campaign['schema_version']) is not int or campaign['schema_version'] != batch['schema_version']
                    or campaign['kind'] != f"{prefix}_data_v{batch['schema_version']}"
                    or campaign['scope'] != expected_scope
                    or campaign[identity_field] != expected_identity
                    or worker and campaign['receipt_roles'] != receipt_roles
                    or campaign['training_qualified'] is not False or campaign['serving_authorized'] is not False):
                raise ValueError('original SPOT SIM campaign or physical receipt file differs')
            projection = campaign['projection']
            bound = campaign['available_by_ms']
            if (type(projection) is not dict or type(projection.get('entry_id')) is not str
                    or projections.pop(projection['entry_id'], None) != projection
                    or type(bound) is not int or bound != _available_ms(projection)):
                raise ValueError('original SPOT SIM campaign projection or availability differs')
            raw = raw_rows[projection['entry_id']]
            if batch['schema_version'] >= 2 and (
                    raw.get('raw_record_id') != projection['feature_record_id']
                    or raw.get('raw_record_sha256') != projection['feature_record_sha256']):
                raise ValueError('original SIM raw row refers to a different feature receipt')
            writer = campaign['writer']
            if closed_writer is None:
                _check_closed_writer(writer, worker=worker, partitions=len(paths), spot_worker=spot_worker)
                closed_writer = writer
            elif writer != closed_writer:
                raise ValueError('recorded SPOT SIM writer differs between campaigns')
            _read_campaign_records(sqls, campaign, seen, finance_seen, deadline, owner_coverage,
                                   raw['available_by_ms'])
            if bound <= as_of_ms:
                ready.append(campaign)

    def read_snapshots(connections, sqls=()):
        if len(sqls) == len(connections):
            return read_campaigns(sqls)
        return _snapshot(connections[len(sqls)], deadline, lambda sql: read_snapshots(connections, (*sqls, sql)))

    with _private_receipts(paths, deadline, {'connections': [], 'job': None, 'pending': None}) as connections:
        read_snapshots(connections)
    if worker:
        _check_worker_writer_coverage(closed_writer, owner_coverage, receipt_roles, spot_worker=spot_worker)
    elif owner_coverage is not None:
        _check_writer_coverage(closed_writer, owner_coverage[0])
    remaining_sqlite_timeout(deadline)
    if ([_identity(path, directory=False) for path in paths] != receipt_identities
            or _export_digest(output, exports) != expected_export_sha256):
        raise ValueError('original SPOT SIM campaign files changed during read')
    result = dict(kind=f'{prefix}_cutoff_data_v1', scope=dict(expected_scope),
        export_sha256=expected_export_sha256, as_of_ms=as_of_ms, campaigns=ready,
        unavailable_campaign_count=len(campaigns) - len(ready), training_qualified=False,
        serving_authorized=False)
    remaining_sqlite_timeout(deadline)
    selected_raw = tuple(raw_rows[item['projection']['entry_id']] for item in ready) if require_observations else ()
    return result, entries, finance_seen, corpus['raw_policy_sha256'], selected_raw


def read_closed_spot_sim_campaign_corpus(exports, *, expected_scope, as_of_ms, deadline):
    """Combine independently pinned exports into one cutoff-bound SPOT SIM DATA cohort."""
    cohort, _ = _read_closed_sim_campaign_corpus(exports, bot='SPOT', expected_scope=expected_scope,
                                               as_of_ms=as_of_ms, deadline=deadline)
    return cohort


def read_closed_trend_sim_campaign_corpus(exports, *, expected_scope, as_of_ms, deadline):
    """Combine separately published TREND SIM worker exports as of one cutoff."""
    cohort, _ = _read_closed_sim_campaign_corpus(exports, bot='TREND', expected_scope=expected_scope,
                                               as_of_ms=as_of_ms, deadline=deadline)
    return cohort


def _read_closed_sim_campaign_corpus(exports, *, bot, expected_scope, as_of_ms, deadline,
                                    require_observations=False):
    from sqlite_safety import remaining_sqlite_timeout

    if type(expected_scope) is not dict or (expected_scope.get('bot'), expected_scope.get('mode')) != (bot, 'SIM'):
        raise ValueError(f'explicit {bot} SIM corpus scope required')
    if type(exports) is not tuple or not 1 <= len(exports) <= 128:
        raise ValueError(f'bounded explicit original {bot} SIM exports required')
    export_digests = set()
    entries = set()
    finance_subjects = set()
    projections = []
    raw_rows = []
    raw_policy_sha256 = None
    for export in exports:
        remaining_sqlite_timeout(deadline)
        spot_worker = bot == 'SPOT' and type(export) is dict and 'receipt_paths' in export
        partition_field = 'receipt_paths' if bot == 'TREND' or spot_worker else 'receipt_path'
        if type(export) is not dict or set(export) != {'output', partition_field, 'export_sha256'}:
            raise ValueError(f'closed original {bot} SIM export reference required')
        export_sha = export['export_sha256']
        if not _hex_digest(export_sha) or export_sha in export_digests:
            raise ValueError(f'original {bot} SIM export digest invalid or repeated')
        export_digests.add(export_sha)
        paths = export[partition_field] if partition_field == 'receipt_paths' else (export[partition_field],)
        readback, selected_entries, selected_finance, selected_policy, selected_raw = _read_pinned_spot_sim_campaign_export(
            export['output'], receipt_paths=paths, expected_scope=expected_scope,
            expected_export_sha256=export_sha, as_of_ms=as_of_ms, deadline=deadline,
            require_observations=require_observations, spot_worker=spot_worker,
        )
        if entries & selected_entries or finance_subjects & selected_finance:
            raise ValueError(f'original {bot} SIM entry or finance effect repeats across exports')
        if not _hex_digest(selected_policy) or (raw_policy_sha256 is not None and raw_policy_sha256 != selected_policy):
            raise ValueError(f'original {bot} SIM raw policy differs across exports')
        raw_policy_sha256 = selected_policy
        entries.update(selected_entries)
        finance_subjects.update(selected_finance)
        if len(entries) > 4096:
            raise ValueError(f'bounded original {bot} SIM campaign corpus required')
        projections.extend(item['projection'] for item in readback['campaigns'])
        raw_rows.extend(selected_raw)
    remaining_sqlite_timeout(deadline)
    projections.sort(key=lambda item: (item['candidate_time'], item['entry_id']))
    cohort = dict(kind=f'closed_{bot.lower()}_sim_campaign_corpus_data_v1', scope=dict(expected_scope),
        as_of_ms=as_of_ms, raw_policy_sha256=raw_policy_sha256, export_sha256s=sorted(export_digests),
        campaign_projections=projections, unavailable_campaign_count=len(entries) - len(projections),
        training_qualified=False, serving_authorized=False)
    cohort['dataset_sha256'] = _aggregate_campaign_digest(cohort, deadline=deadline)
    remaining_sqlite_timeout(deadline)
    return cohort, raw_rows


def read_closed_sim_campaign_fit_data(exports, *, expected_scope, as_of_ms, deadline):
    """Read the original modeled fitter operands as DATA without granting authority."""
    from sqlite_safety import remaining_sqlite_timeout
    from trading.expectancy_training import GroupedCandidateLabel
    from trading.original_spot_cash_contract import original_spot_sim_training_target_domain
    from trading.original_spot_sim_training import _selected_basis

    bot = expected_scope.get('bot') if type(expected_scope) is dict else None
    if bot not in ('SPOT', 'TREND'):
        raise ValueError('explicit original SPOT or TREND SIM fit DATA scope required')
    cohort, raw_rows = _read_closed_sim_campaign_corpus(exports, bot=bot, expected_scope=expected_scope,
        as_of_ms=as_of_ms, deadline=deadline, require_observations=True)
    projections = cohort['campaign_projections']
    target = original_spot_sim_training_target_domain(expected_scope)
    dataset = dict(scope=cohort['scope'], as_of_ms=as_of_ms, target_domain=target,
                   raw_policy_sha256=cohort['raw_policy_sha256'], campaign_proofs=projections)
    raw_by_entry = {row['entry_id']: row for row in raw_rows}
    labels = []
    for projection in projections:
        remaining_sqlite_timeout(deadline)
        row = projection['grouped_label_row']
        labels.append(GroupedCandidateLabel(candidate_time=datetime.fromisoformat(row['candidate_time']),
            decision_lower_time=datetime.fromisoformat(row['decision_lower_time']),
            label_closed_time=datetime.fromisoformat(row['label_closed_time']),
            label_available_time=datetime.fromisoformat(row['label_available_time']),
            features={feature['name']: feature['value'] for feature in row['features']},
            net_return_bps=row['net_return_bps'], entry_id=row['entry_id'], cluster_id=row['cluster_id']))
    labels = tuple(labels)
    corpus = dict(scope=cohort['scope'], state='sim_campaigns_recorded' if labels else 'unready',
        target_domain=target, raw_policy_sha256=cohort['raw_policy_sha256'],
        raw_rows=[raw_by_entry[row.entry_id] for row in labels], campaign_projections=projections,
        dataset_sha256=_aggregate_campaign_digest(dataset, deadline=deadline),
        coverage=dict(unknown_rows=cohort['unavailable_campaign_count']))
    selected = _selected_basis(labels, corpus, None) if labels else None
    remaining_sqlite_timeout(deadline)
    return dict(kind='closed_sim_campaign_fit_data_v1', labels=labels, corpus=corpus,
        selected_basis=selected, export_sha256s=cohort['export_sha256s'],
        training_qualified=False, serving_authorized=False)
