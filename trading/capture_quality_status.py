"""Pure, bounded capture-quality projection; no data reads or training grants."""
from __future__ import annotations

import math

DURATION_BASIS = 'all_core_streams_per_expected_market_v1'
_MAX_COUNT = 1_000_000


def _count(value):
    return value if type(value) is int and 0 <= value <= _MAX_COUNT else None


def _number(value):
    if type(value) not in (int, float):
        return None
    try:
        result = float(value)
    except (ValueError, OverflowError):
        return None
    return result if math.isfinite(result) and 0 <= result <= 1e15 else None


def _text(value, limit=300):
    return ' '.join(value.split())[:limit] if type(value) is str else ''


def _coverage(value, sealed):
    if type(value) is not dict or value.get('duration_basis') != DURATION_BASIS:
        return None
    reports = _count(value.get('reports'))
    expected, usable, excluded = (_number(value.get(key)) for key in
        ('expected_market_seconds', 'usable_market_seconds', 'excluded_market_seconds'))
    if (reports is None or sealed is None or not 0 < reports <= sealed
            or any(item is None for item in (expected, usable, excluded))
            or usable > expected or excluded > expected
            or not math.isclose(usable + excluded, expected, rel_tol=1e-9, abs_tol=1e-3)):
        return None
    return {'reports': reports, 'duration_basis': DURATION_BASIS,
            'expected_market_seconds': expected, 'usable_market_seconds': usable,
            'excluded_market_seconds': excluded}


def capture_integrity_quality_fields(integrity):
    """Add full counts and bounded duration metadata, not full interval lists.

Counts are taken before the runtime health's diagnostic day lists are clipped.
Unknown/malformed values stay unknown; they do not become zero coverage.
"""
    raw = integrity if type(integrity) is dict else {}
    counts = {}
    for field, source in (('invalid_day_count', 'invalid_days'),
                          ('degraded_day_count', 'degraded_days'),
                          ('no_coverage_day_count', 'no_coverage_days')):
        values = raw.get(source)
        counts[field] = _count(len(values)) if type(values) in (list, tuple) else None
    sealed = _count(raw.get('sealed_days'))
    coverage = _coverage(raw.get('coverage_v4'), sealed)
    return {'quality_schema_version': 1, **counts, 'coverage_v4': coverage,
            'coverage_v4_invalid': raw.get('coverage_v4') is not None and coverage is None}


def _card(title, value, detail, severity='neutral'):
    return {'title': title, 'value': _text(value, 180), 'detail': _text(detail, 450),
            'severity': severity}


def capture_quality_status(venue_health, *, runtime_fresh=False):
    """Keep live collection, stored integrity and scoped coverage separate."""
    health = venue_health if type(venue_health) is dict else {}
    integrity = health.get('integrity_health')
    integrity = integrity if type(integrity) is dict else {}
    reported_state, reported_reason = health.get('state'), health.get('reason')
    fresh = (runtime_fresh is True and bool(health)
             and health.get('component') == 'venue_recorder'
             and (reported_state is None or type(reported_state) is str)
             and (reported_reason is None or type(reported_reason) is str)
             and reported_state not in {'starting', 'invalid', 'stalled'}
             and reported_reason not in {'poll_stale', 'poll_timestamp_invalid', 'startup_poll_stale',
                                         'startup_timestamp_invalid', 'invalid_health_payload'})
    current = [health.get(key) for key in ('rest_ok', 'l2_ok', 'l2_data_healthy', 'trade_stream_healthy')]
    if not fresh:
        operation = _card('Capture operation', 'Not current', 'No fresh FUTURES recorder evidence is available.')
    elif any(type(value) is not bool for value in current):
        operation = _card('Capture operation', 'Not assessed', 'Current stream status is incomplete.')
    elif all(current):
        operation = _card('Capture operation', 'Recent data', 'Current recorder data is fresh; stored coverage is assessed separately.', 'success')
    else:
        operation = _card('Capture operation', 'Some data unavailable', 'Available streams remain useful; missing streams are not clean data.', 'warning')

    sealed, valid, usable, degraded, invalid, empty = (_count(integrity.get(key)) for key in
        ('sealed_days', 'valid_days', 'usable_days', 'degraded_day_count', 'invalid_day_count', 'no_coverage_day_count'))
    known = (integrity.get('quality_schema_version') == 1
             and type(integrity.get('quality_schema_version')) is int
             and integrity.get('verified_once') is True
             and all(value is not None for value in (sealed, valid, usable, degraded, invalid, empty))
             and usable == valid + degraded and sealed == valid + degraded + invalid + empty)
    state = 'unknown'
    quality = _card('Stored capture quality', 'Not assessed', 'No verified closed-day summary is available.')
    if (integrity.get('verified_once') is True and type(integrity.get('quality_schema_version')) is int
            and integrity['quality_schema_version'] == 1 and invalid is not None and invalid > 0):
        state = 'invalid'
        detail = (f'{sealed} assessed days: {valid} valid, {degraded} with gaps, {invalid} invalid, {empty} without coverage.'
                  if known else f'{invalid} invalid days are reported; other totals are incomplete.')
        quality = _card('Stored capture quality', 'Invalid data present', detail + ' Integrity failures remain excluded.', 'error')
    elif known and sealed:
        detail = f'{sealed} assessed days: {valid} valid, {degraded} with gaps, {invalid} invalid, {empty} without coverage.'
        if degraded:
            state = 'gapped'
            quality = _card('Stored capture quality', 'Usable with gaps', detail + ' Usable sections are retained.', 'warning')
        elif empty:
            state = 'no_coverage'
            quality = _card('Stored capture quality', 'Coverage missing', detail + ' Missing observations are not corruption.', 'warning')
        else:
            state = 'complete'
            quality = _card('Stored capture quality', 'Valid reports', detail + ' Under each recorded validation contract.', 'success')
    elif known:
        quality = _card('Stored capture quality', 'No closed days assessed', 'Collection has not yet produced a verified closed-day report.')

    coverage = _coverage(integrity.get('coverage_v4'), sealed)
    coverage_card = _card('Common data coverage', 'Duration unknown', 'Older or missing reports do not prove a usable duration.')
    if coverage is not None:
        expected = coverage['expected_market_seconds']
        usable_seconds = coverage['usable_market_seconds']
        excluded = coverage['excluded_market_seconds']
        if expected > 0:
            coverage_card = _card('Common data coverage',
                f'{usable_seconds / 3600:.2f} / {expected / 3600:.2f} market h ({100 * usable_seconds / expected:.1f}%)',
                f'{excluded / 3600:.2f} market h excluded in {coverage["reports"]}/{sealed} assessed days. '
                'Intersection of all four core streams per expected market; individual recipes may use more data.',
                'warning' if excluded else 'success')
        else:
            coverage_card = _card('Common data coverage', 'No expected market interval', 'No duration is inferred from a calendar day.')
    if integrity.get('coverage_v4_invalid') is True:
        coverage_card = _card('Common data coverage', 'Not assessed', 'The reported coverage metadata is inconsistent.')
        if state != 'invalid':
            state = 'unknown'
            quality['value'] = 'Coverage not assessed'
            quality['severity'] = 'neutral'

    continuity = integrity.get('continuity')
    continuity = continuity if type(continuity) is dict else {}
    observed, window = _count(continuity.get('observed_days')), _count(continuity.get('window_days'))
    progress = _card('Capture window', 'Not assessed', 'Capture coverage does not approve training or live models.')
    if observed is not None and window is not None and 0 < window and observed <= window:
        progress = _card('Capture window', f'{observed}/{window} closed days observed',
            'Window criteria met; research and model approval remain separate.'
            if continuity.get('ready') is True and continuity.get('ok') is True
            else 'Window assessment is pending or its criteria are unmet; usable sections remain retained.')

    if not fresh:
        state = 'stale' if health else 'unknown'
        for card in (quality, coverage_card, progress):
            if card['value'] not in {'Not assessed', 'Duration unknown', 'No closed days assessed'}:
                card['value'] = 'Last report: ' + card['value']
            card['severity'] = 'error' if card is quality and card['severity'] == 'error' else 'neutral'
    cards = (operation, quality, coverage_card, progress)
    severity = 'error' if quality['severity'] == 'error' else 'warning' if fresh and (
        quality['severity'] == 'warning' or operation['severity'] == 'warning'
        or coverage_card['severity'] == 'warning') else (
            'success' if fresh and state == 'complete' and operation['severity'] == 'success'
            and coverage_card['severity'] == 'success' and coverage is not None
            and coverage['reports'] == sealed else 'neutral')
    summary = f'FUTURES captures: {operation["value"]} | {quality["value"]}'
    detail = '\n'.join(f'{card["title"]}: {card["value"]}. {card["detail"]}' for card in cards)
    return {'state': state, 'severity': severity, 'summary': summary, 'detail': detail, 'cards': cards}


def capture_runtime_quality(runtime_status, *, now_monotonic, now_wall, expected_run_id=None):
    """Pure ownership/freshness check for an already-read FUTURES heartbeat."""
    status = runtime_status if type(runtime_status) is dict else {}
    reported_status = status.get('status')
    fresh = (status.get('bot') == 'FUTURES' and type(reported_status) is str and reported_status in {
        'starting', 'started', 'ready', 'running', 'degraded'}
        and (expected_run_id is None or status.get('run_id') == expected_run_id))
    mono, wall = _number(status.get('monotonic_ts')), _number(status.get('wall_ts', status.get('epoch_ts')))
    clock_now = _number(now_monotonic) if mono is not None and mono > 0 else _number(now_wall)
    then = mono if mono is not None and mono > 0 else wall
    fresh = bool(fresh and clock_now is not None and then is not None and then > 0
                 and -5.0 <= clock_now - then <= 45.0)
    health = status.get('venue_health') if status.get('bot') == 'FUTURES' else None
    return capture_quality_status(health, runtime_fresh=fresh)
