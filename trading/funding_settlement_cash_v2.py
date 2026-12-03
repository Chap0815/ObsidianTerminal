"""Versioned native settlement economic bodies; allocation is a separate ledger.

Builders/validators below are DATA. Actual original Wire/SQL/Scope/Claim admission
must be joined by the source-owned SQL controller; a caller dictionary, hash or
flag is never money permission. Economic bodies contain NO availability/ACK.
"""
from copy import deepcopy
import hashlib
from trading.futrend_cash_batch_plan import canonical,digest,hash_text,shape,token
from trading.funding_allocation_v3_r1 import rational,authority_flags

POLICY='native_settlement_cash_once_v2'
MAX_EVENT_BYTES=16384
EVENT_FIELDS=('schema','kind','native_account_uid_sha256','venue','position_id','event_id','symbol','position_type',
    'currency','settle_time_ms','native_funding_exact','signed_cost_exact','policy_id')
SOURCE_FIELDS=('observing_scope_sha256','credential_scope_sha256','observing_entry_id','native_funding_scalar_text',
    'native_funding_json_kind','native_funding_json_token_sha256','original_sdk_native_row_sha256',
    'http_row_sha256','http_text_sha256','wire_collection_sha256','position_id_basis')
# No allocation_consumer_id, trade_id or single-fragment disposition exists here.
# Separate SQL allocation revisions keep the complete coupled consumer/OPEN/
# unresolved vector and FK this one immutable cash identity, never another -F.
SQL_CONTRACT={
    'event_table':'futrend_native_settlement_cash_v2',
    'identity':['native_account_uid_sha256','venue','position_id','event_id'],
    'immutable_economic_fields':list(EVENT_FIELDS),
    'account_identity_basis':'two original signed /api/v3/uid observations around funding; credential scope remains separate provenance',
    'source_link_table':'futrend_settlement_wire_admissions_v2',
    'source_input_owner':'original_funding_source_stage_v1',
    'source_input_version':1,
    'source_link':['cash_record_id','source_operation_id','native_event_id','source_input_root',
        'page_num','wire_page_root','uid_evidence_root','actual_preimage','prior_cash_record_id',
        'prior_cash_sha256','owner_profile_sha256'],
    'legacy_suppression_table':'futrend_native_settlement_cash_v2',
    'legacy_suppression':['native_account_uid_sha256','venue','position_id','event_id','legacy_event_record_id',
        'economic_owner=retained_legacy_reference'],
    'receipt_join':'original typed commit ACK OR later existing-read ACK; NEVER rename later read as missing original ACK',
    'uid_alias_availability':'actual completed StageSummary/final-UID read ACK; independently pinned UID and UID-receipt highwaters',
    'money_source_gate':'live original SourceStage finish + immutable StageSummary/Payment/Page FKs and fresh full Claim/State/Head CAS; no Source20 admission is claimed',
    'allocation_gate':'separate exact coupled vector FK-bound to the full original R1 result seal including OPEN/unresolved; missing/ambiguous allocation never blocks known native cash or becomes FIFO',
    'migration':'new additive owner; no legacy table rewrites and no global schema slot reserved by this component',
}


def _flags():return authority_flags()


def _identity(body):
    return tuple(body[name]for name in SQL_CONTRACT['identity'])


def validate_settlement_event_body(value):
    shape(value,EVENT_FIELDS);canonical(value,MAX_EVENT_BYTES)
    if type(value['schema'])is not int or value['schema']!=2 or value['kind']!='native_settlement_cash_economic_body_v2':
        raise ValueError('native settlement economic body v2 required')
    if (value['venue']!='mexc'or value['position_type']!='LONG'or value['currency']!='USDT'or value['policy_id']!=POLICY):
        raise ValueError('explicit native MEXC LONG USDT settlement cohort required')
    hash_text(value['native_account_uid_sha256'])
    for key in ('position_id','event_id'):
        text=value[key]
        if type(text)is not str or not text.isascii()or not text.isdigit()or text.startswith('0')or len(text)>20:
            raise ValueError('original bounded positive native identity required')
    token(value['symbol'],128)
    if not value['symbol'].endswith('/USDT:USDT'):raise ValueError('actual full native symbol required')
    if type(value['settle_time_ms'])is not int or not 0<value['settle_time_ms']<2**63:
        raise ValueError('actual nominal native settlement timestamp required')
    funding=rational(value['native_funding_exact']);cost=rational(value['signed_cost_exact'])
    if cost!=-funding:raise ValueError('native funding/cost sign conservation differs')
    return deepcopy(value)


def build_settlement_event_candidates_data(wire):
    """A complete original observation yields one DATA candidate per actual ID.

    Empty complete query yields zero events, never a fabricated funding0 event.
    Missing original observation yields unavailable, never [] meaning known zero.
    Actual SQL/source admission is explicitly outside this DATA constructor.
    """
    if type(wire)is not dict or wire.get('kind')!='original_funding_wire_collection_v1':
        raise ValueError('closed original wire collection DATA required')
    if wire.get('status')!='complete_observation_data':
        return dict(schema=2,kind='native_settlement_event_candidates_v2',status='unavailable',events=None,
            source_available_by_ms=None,reason='original_native_wire_observation_missing',authority_flags=_flags())
    from trading.funding_wire_cash_source_v1 import _decimal_fraction
    if (wire['scope'].get('bot')!='FUTREND'or wire['scope'].get('mode')!='LIVE'or wire['scope'].get('venue')!='mexc'
            or wire['position_type']!='LONG'):
        raise ValueError('actual FUTREND LIVE LONG settlement scope required')
    canonical(wire,8*1024*1024)
    hash_text(wire['scope']['account_scope']);observing_scope=digest(wire['scope']);collection=digest(wire);events=[];seen=set()
    # account_scope is checked against the ACTUAL signer by the original wire
    # phase. This DATA builder does not authenticate a caller-provided scope.
    scope=wire['scope']['account_scope']
    native_uid=wire['native_account_uid_sha256'];hash_text(native_uid)
    uid_pages=wire['native_uid_observations']
    if (type(uid_pages)is not list or len(uid_pages)!=2 or any(
            page.get('native_account_uid_sha256')!=native_uid or page.get('credential_scope_sha256')!=scope
            for page in uid_pages)):
        raise ValueError('separate matching original UID observations required')
    page_by_event={};event_by_id={}
    for page in wire['pages'][:-1]:
        for event in page['events']:
            if event['event_id']in page_by_event:raise ValueError('duplicate original wire event')
            page_by_event[event['event_id']]=page;event_by_id[event['event_id']]=event
    if set(page_by_event)!={event['event_id']for event in wire['events']}:
        raise ValueError('complete original wire page membership differs')
    for event in wire['events']:
        if event['event_id']in seen:raise ValueError('native settlement ID repeats')
        if canonical(event)!=canonical(event_by_id[event['event_id']]):
            raise ValueError('actual complete page/event payload differs')
        seen.add(event['event_id']);page=page_by_event[event['event_id']]
        body=dict(schema=2,kind='native_settlement_cash_economic_body_v2',native_account_uid_sha256=native_uid,venue='mexc',
            position_id=wire['position_id'],event_id=event['event_id'],symbol=wire['symbol'],
            position_type='LONG',currency='USDT',settle_time_ms=event['settle_time_ms'],
            native_funding_exact=deepcopy(event['native_funding_exact']),signed_cost_exact=deepcopy(event['signed_cost_exact']),
            policy_id=POLICY)
        observation=dict(observing_scope_sha256=observing_scope,credential_scope_sha256=scope,observing_entry_id=wire['entry_id'],
            native_funding_scalar_text=event['funding_scalar_text'],native_funding_json_kind=event['funding_json_kind'],
            native_funding_json_token_sha256=hashlib.sha256(event['funding_json_token'].encode('utf-8')).hexdigest(),
            original_sdk_native_row_sha256=event['native_row_sha256'],http_row_sha256=event['http_row_sha256'],
            http_text_sha256=page['http_text_sha256'],wire_collection_sha256=collection,
            position_id_basis=event['position_id_basis'])
        shape(observation,SOURCE_FIELDS);canonical(observation,MAX_EVENT_BYTES)
        token(observation['observing_entry_id'],64)
        for key in SOURCE_FIELDS:
            if key.endswith('sha256'):hash_text(observation[key])
        if (observation['native_funding_json_kind'] not in ('json_number','json_string')
                or observation['position_id_basis'] not in ('native_body_and_request','original_native_request_filter')):
            raise ValueError('actual original native scalar/PID basis required')
        if event['position_id']!=wire['position_id']or event['position_type']!=1 or -_decimal_fraction(event['funding_scalar_text'])!=rational(body['signed_cost_exact']):
            raise ValueError('native wire event scope/amount differs')
        validate_settlement_event_body(body)
        events.append(dict(body=body,body_sha256=digest(body),identity=list(_identity(body)),
            status='unprojected_requires_original_source_SQL_CAS',
            source_observation=observation,
            account_or_position_exclusivity_verified=False,authority_flags=_flags()))
    return dict(schema=2,kind='native_settlement_event_candidates_v2',status='complete_comparison_data',events=events,
        source_available_by_ms=wire['source_available_by_ms'],
        availability_basis='source observation only; economic SQL commit and read ACK remain absent',
        native_window_empty=not events,native_lifetime_zero_verified=False,authority_flags=_flags())


def compare_existing_settlement_data(candidate,actual_existing_body):
    """Existing native identity is idempotent or conflicting, never additive."""
    fresh=validate_settlement_event_body(candidate);old=validate_settlement_event_body(actual_existing_body)
    if _identity(fresh)!=_identity(old):raise ValueError('actual existing native settlement identity differs')
    # Economic identity and amounts do not depend on which bot/entry observed
    # the response, a refresh timestamp, or JSON whitespace. New source links
    # cannot create another cash effect. The first immutable body is retained.
    same=canonical(fresh)==canonical(old)
    return dict(schema=2,status='exact_existing_native_event'if same else'conflicting_existing_native_event',
        writable_new_cash=False,existing_body_unchanged=True,authority_flags=_flags())
