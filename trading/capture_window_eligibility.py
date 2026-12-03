"""Recipe-scoped windows over verified, immutable capture-day reports.

Intervals are half-open [start, end). There is no interpolation, zero filling,
account/source assertion or model approval here. Raw market ids stay raw.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
import json
from pathlib import Path

_STREAMS = frozenset(('overview', 'depth', 'trades', 'l2_stream'))
_V4 = 'scoped_observation_coverage_v4'
_LEGACY = frozenset(('bounded_outage_exclusion_v1', 'bounded_outage_exclusion_v2',
                     'bounded_outage_exclusion_v3'))
_ALL = 'ALL_USDT_SWAPS'


def _utc(value):
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError('capture window endpoints must be native aware UTC datetimes')
    return value


def _text_time(value):
    if type(value) is not str or not value.endswith('Z'):
        raise ValueError('capture interval needs canonical UTC text')
    parsed = datetime.fromisoformat(value[:-1] + '+00:00')
    if parsed.isoformat().replace('+00:00', 'Z') != value:
        raise ValueError('capture interval is not canonical')
    return _utc(parsed)


def _selection(required_streams, market):
    if type(required_streams) not in (tuple, list, set, frozenset):
        raise ValueError('capture dependencies need a bounded native stream collection')
    if (not 0 < len(required_streams) <= len(_STREAMS)
            or any(type(item) is not str or item not in _STREAMS for item in required_streams)
            or len(set(required_streams)) != len(required_streams)):
        raise ValueError('invalid required capture streams')
    if (type(market) is not str or not 0 < len(market) <= 128 or market != market.strip()
            or any(ord(char) < 32 or ord(char) == 127 for char in market)):
        raise ValueError('capture query needs its exact raw market id')
    return frozenset(required_streams)


def _overlaps(left, right, start, end):
    return left < end and start < right


def _covers(intervals, start, end):
    cursor = start
    for left, right in intervals:
        if right <= cursor:
            continue
        if left > cursor:
            return False
        cursor = max(cursor, right)
        if cursor >= end:
            return True
    return False


@dataclass(frozen=True, slots=True, init=False)
class VerifiedCaptureDay:
    """Frozen verified data view; use verified_capture_day to construct it."""
    day: date
    report_sha256: str
    _status: str = field(repr=False)
    _contract: str = field(repr=False)
    _representation: str | None = field(repr=False)
    _observed: frozenset = field(repr=False)
    _membership: tuple = field(repr=False)
    _gaps: tuple = field(repr=False)

    def __init__(self, *args, **kwargs):
        raise TypeError('use verified_capture_day to bind actual sealed artifacts')

    def assess(self, *, required_streams, market, start, end):
        streams = _selection(required_streams, market)
        _utc(start), _utc(end)
        if end <= start:
            raise ValueError('capture query must have a positive half-open duration')
        day_start = datetime.combine(self.day, time.min, tzinfo=timezone.utc)
        day_end = day_start + timedelta(days=1)
        reasons = set()
        if start < day_start or end > day_end:
            reasons.add('outside_capture_day')
        if self._status == 'invalid':
            reasons.add('capture_integrity_invalid')
        elif self._status == 'no_coverage':
            reasons.add('capture_coverage_unavailable')
        elif self._status not in {'valid', 'usable_with_gaps'}:
            reasons.add('capture_status_unknown')
        scoped = self._contract == _V4
        if scoped:
            if self._representation != 'exact_scoped_intervals':
                reasons.add('capture_coverage_representation_unavailable')
            reasons.update('required_stream_unavailable:' + stream for stream in streams - self._observed)
            if market != _ALL:
                membership = [(left, right) for name, left, right in self._membership if name == market]
                if not _covers(membership, start, end):
                    reasons.add('market_membership_unobserved:' + market)
            elif not _covers(sorted((left, right) for _, left, right in self._membership), start, end):
                reasons.add('market_membership_unavailable')
        # Legacy seals contain only a cross-stream/market union. Conservatively
        # retain its old exclusion: do not manufacture precision retrospectively.
        for left, right, gap_streams, gap_markets in self._gaps:
            if not _overlaps(left, right, start, end):
                continue
            if not scoped:
                reasons.add('legacy_global_capture_gap')
                continue
            relevant_streams = gap_streams & streams
            if 'transport' in gap_streams and streams & {'trades', 'l2_stream'}:
                relevant_streams = relevant_streams | {'transport'}
            if not relevant_streams:
                continue
            if market == _ALL or _ALL in gap_markets or market in gap_markets:
                reasons.update('capture_gap:' + stream for stream in relevant_streams)
        return {'eligible': not reasons, 'reasons': sorted(reasons),
            'report_sha256': self.report_sha256, 'day': self.day.isoformat(),
            'interval_contract': 'half_open_utc_v1', 'scope_precision': 'stream_market' if scoped else 'legacy_global',
            'seal_verified': True, 'data_integrity_ok': self._status != 'invalid', 'source_authority_verified': False,
            'account_truth_verified': False, 'promotion_eligible': False}


def verified_capture_day(root, report, verification_cache=None):
    """Verify sealed report and actual partition manifests once, then no query I/O.

    The caller owns the normal immutable-partition/snapshot read discipline.
    A view describes this verified report generation, not future file changes.
    """
    from trading.capture_integrity import _read_integrity_report, _verify_sealed_report
    if type(report) is not dict or type(report.get('day')) is not str:
        raise ValueError('capture window view needs a closed-day report')
    day = date.fromisoformat(report['day'])
    if day.isoformat() != report['day']:
        raise ValueError('capture report day is not canonical')
    root = Path(root)
    actual = _read_integrity_report(root / 'integrity' / (day.isoformat() + '.json'))
    encoded = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
    if encoded(actual) != encoded(report):
        raise ValueError('capture report differs from the published seal')
    _verify_sealed_report(root, actual, expected_day=day, verification_cache=verification_cache)
    availability = actual.get('availability')
    if type(availability) is not dict:
        raise ValueError('capture report has no verified availability contract')
    contract = availability.get('contract')
    if contract not in _LEGACY | {_V4}:
        raise ValueError('unsupported capture coverage contract')
    scoped = contract == _V4
    # Invalid legacy reports did not receive full interval validation. Never
    # turn an old budget-only invalid seal into a new admissible window.
    usable = actual.get('status') in {'valid', 'usable_with_gaps'}
    raw_gaps = (availability.get('scoped_exclusion_intervals' if scoped else 'exclusion_intervals') or []) if usable else []
    gaps = []
    for item in raw_gaps:
        left, right = _text_time(item['start']), _text_time(item['end'])
        if right <= left:
            raise ValueError('invalid verified capture exclusion')
        gaps.append((left, right, frozenset(item['streams']), frozenset(item['markets'])))
    membership = []
    for item in availability.get('market_membership_intervals', []) if scoped and usable else []:
        membership.append((item['market'], _text_time(item['start']), _text_time(item['end'])))
    view = object.__new__(VerifiedCaptureDay)
    fields = dict(day=day, report_sha256=actual['report_sha256'],
        _status=actual['status'], _contract=contract,
        _representation=availability.get('coverage_representation'),
        _observed=frozenset(availability.get('observed_streams', [])),
        _membership=tuple(sorted(membership)), _gaps=tuple(sorted(gaps)))
    for name, value in fields.items():
        object.__setattr__(view, name, value)
    return view


def assess_capture_window(days, *, required_streams, market, start, end):
    """Compose actual UTC days; missing days censor only this requested window."""
    _selection(required_streams, market)
    _utc(start), _utc(end)
    if end <= start or end - start > timedelta(days=3660):
        raise ValueError('invalid bounded capture query duration')
    if type(days) not in (tuple, list) or len(days) > 3661:
        raise ValueError('capture window needs a bounded native verified-day list')
    index = {}
    for value in days:
        if type(value) is not VerifiedCaptureDay or value.day in index:
            raise ValueError('duplicate or unverified capture day')
        index[value.day] = value
    cursor, reasons, hashes = start, set(), []
    while cursor < end:
        boundary = min(end, datetime.combine(cursor.date() + timedelta(days=1), time.min, tzinfo=timezone.utc))
        view = index.get(cursor.date())
        if view is None:
            reasons.add('capture_day_missing:' + cursor.date().isoformat())
        else:
            result = view.assess(required_streams=required_streams, market=market, start=cursor, end=boundary)
            reasons.update(result['reasons'])
            hashes.append(view.report_sha256)
        cursor = boundary
    return {'eligible': not reasons, 'reasons': sorted(reasons), 'report_sha256': hashes,
        'interval_contract': 'half_open_utc_v1', 'source_authority_verified': False,
        'account_truth_verified': False, 'promotion_eligible': False}
