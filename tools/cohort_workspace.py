"""Immutable, parent-bound cohort continuation generations for offline runs.

The original baseline/checkpoint is generation zero and is never rewritten.
Fixed next-generation slots provide cross-process compare-and-set by exclusive
publication. A readable slot alone is not a durable publication acknowledgement.
"""
from __future__ import annotations

from contextlib import contextmanager
import re
import threading
import time

from tools.simulation_workspace import (
    MANIFEST_MAX_BYTES, ReproducibleRun, _absolute_without_links, _atomic_write,
    _canonical_bytes, _is_linklike,
)
from trading.capture_replay_cohorts import METHOD, _safe, _sha
from trading.file_paths import io_path, logical_path

MAX_GENERATIONS = 256
MAX_READ_BYTES = 256 * 1024 * 1024
MAX_DIRECTORY_ENTRIES = 4096
MAX_JSON_NODES = 4000000
# Publication checks the whole head roster on both sides of its commit.
# Bound that cumulative offline I/O without cutting off the normal roster.
MAX_ACTIVE_SECONDS = 20.0
_GENERATION = re.compile(r'([0-9]{8})\.json\Z')
_TEMP = re.compile(r'\.[0-9]{8}\.json\.[0-9]+\.[0-9a-f]{32}\.tmp\Z')
# Budget scanning only. The strict JSON decoder still validates syntax and values.
# Consume quoted text and bare atoms in bounded blocks without per-byte Python dispatch.
_JSON_STRING_BODY = rb'(?:[^"\\]++|\\.)*+(")?'
_JSON_STRING_TAIL = re.compile(_JSON_STRING_BODY, re.DOTALL)
_JSON_TOKEN = re.compile(rb'"' + _JSON_STRING_BODY + rb'|[{}\[\]]|[^\t\n\r ,:"{}\[\]]+', re.DOTALL)
_FIELDS = {'schema_version', 'kind', 'run_id', 'entity', 'params_hash', 'generation',
    'base_evidence_sha256', 'parent_evidence_sha256', 'parent_head_token',
    'parent_report_sha256', 'report'}


class CohortContinuationConflict(ValueError):
    """A different immutable successor won the requested parent slot."""


def _same(left, right):
    return _canonical_bytes(left) == _canonical_bytes(right)


def _hex(value):
    return type(value) is str and len(value) == 64 and all(char in '0123456789abcdef' for char in value)


def _entity(value):
    if type(value) is str and value == 'baseline':
        return value
    if type(value) is int and value >= 0:
        return value
    raise ValueError('cohort entity must be baseline or an exact nonnegative task index')


class _ReadBudget:
    def __init__(self):
        self.bytes = self.entries = self.nodes = 0
        self.seconds = 0.0
        self.started = None

    def check(self):
        current = 0.0 if self.started is None else time.monotonic() - self.started
        if self.seconds + current >= MAX_ACTIVE_SECONDS:
            raise ValueError('cohort store cumulative active time budget exceeded')

    def raw(self, raw):
        self.check()
        if len(raw) > MANIFEST_MAX_BYTES:
            raise ValueError('cohort generation exceeds its 16MiB envelope limit')
        self.bytes += len(raw)
        if self.bytes > MAX_READ_BYTES:
            raise ValueError('cohort store cumulative byte budget exceeded')
        quoted, escape, atom, depth = False, False, False, 0
        for offset in range(0, len(raw), 4096):
            self.check()
            if self.nodes > MAX_JSON_NODES and raw[offset] in b'\t\n\r ,:':
                raise ValueError('cohort store cumulative JSON node budget exceeded')
            bound = min(offset + 4096, len(raw))
            cursor = offset
            if quoted:
                # Resume inside a string, consuming any byte escaped across the boundary.
                tail = _JSON_STRING_TAIL.match(raw, cursor + escape, bound)
                cursor = tail.end()
                quoted = tail[1] is None
                escape = quoted and cursor < bound
                if quoted:
                    continue
            for token in _JSON_TOKEN.finditer(raw, cursor, bound):
                if token.start() != cursor:
                    atom = False  # A separator ended the preceding bare atom.
                cursor = token.end()
                byte = raw[token.start()]
                if byte == 34:
                    quoted, atom = token[1] is None, False
                    escape = quoted and cursor < bound
                    self.nodes += 1
                elif byte in (123, 91):
                    depth += 1
                    atom = False
                    self.nodes += 1
                    if depth > 96:
                        raise ValueError('cohort JSON depth budget exceeded')
                elif byte in (125, 93):
                    depth -= 1
                    atom = False
                    if depth < 0:
                        raise ValueError('invalid cohort JSON nesting')
                elif not atom:
                    self.nodes += 1
                    atom = True
                if self.nodes > MAX_JSON_NODES:
                    raise ValueError('cohort store cumulative JSON node budget exceeded')
                if quoted:
                    break
            if cursor < bound:
                atom = False
        self.check()


def _report(value):
    if (type(value) is not dict or value.get('method') != METHOD
            or type(value.get('context_binding')) is not dict
            or value.get('context_sha256') != _sha(value['context_binding'])
            or value.get('report_sha256') != _sha({key: item for key, item in value.items()
                                                  if key != 'report_sha256'})
            or any(value.get(key) is not False for key in ('promotion_eligible',
                'actual_start_state_verified', 'continuous_runtime_pnl_verified',
                'source_authority_verified', 'account_truth_verified'))
            or value.get('research_only') is not True):
        raise ValueError('invalid bound cohort research report')
    context, cohorts = value['context_binding'], value.get('cohorts')
    total = context.get('timestamps')
    if type(total) is not int or total < 0 or type(cohorts) is not list or len(cohorts) > total:
        raise ValueError('invalid cohort research time ledger')
    next_ = 0 if total else None
    for cohort in cohorts:
        if type(cohort) is not dict or next_ is None or cohort.get('start_index') != next_:
            raise ValueError('cohort research skips or overlaps its processed prefix')
        end = cohort.get('last_processed_index')
        if type(end) is not int or not next_ <= end < total:
            raise ValueError('invalid cohort processed time boundary')
        next_ = cohort.get('next_unprocessed_index')
        if next_ is not None and (type(next_) is not int or next_ != end + 1 or next_ >= total):
            raise ValueError('invalid cohort unprocessed time boundary')
        if next_ is None and end != total - 1:
            raise ValueError('cohort research silently omitted remaining times')
    if not _same(value.get('reference_result'), cohorts[0]['result'] if cohorts else None):
        raise ValueError('cohort reference differs from its original first account')
    if value.get('complete') is not (next_ is None):
        raise ValueError('cohort research falsely claims complete execution')
    cursor = value.get('continuation_cursor')
    if next_ is None:
        if cursor is not None or value.get('remaining_timestamps') != 0:
            raise ValueError('complete cohort research has a pending cursor')
    elif (type(cursor) is not dict or cursor.get('next_index') != next_
            or cursor.get('context_sha256') != value['context_sha256']
            or cursor.get('completed_cohort_ledger_sha256') != _sha(cohorts)
            or value.get('remaining_timestamps') != total - next_):
        raise ValueError('cohort research cursor differs from its immutable prefix')
    return value


def _extension(previous, following):
    _report(following)
    if previous['complete']:
        raise ValueError('complete cohort research cannot acquire another generation')
    old, new = previous['cohorts'], following['cohorts']
    if (not _same(previous['context_binding'], following['context_binding'])
            or not _same(previous['reference_result'], following['reference_result'])
            or len(new) <= len(old) or not _same(old, new[:len(old)])):
        raise ValueError('cohort continuation changed its context, reference or immutable prefix')
    if not following['complete'] and following['continuation_cursor']['next_index'] <= previous['continuation_cursor']['next_index']:
        raise ValueError('cohort continuation made no strict cursor progress')


class CohortContinuationStore:
    """Compose with a genuine run; budgets apply across this store invocation.

    The active-time budget excludes native simulations between method calls.
    Domain accounting is independently checked by validate_cohort_report at the
    orchestration boundary. Checksums are consistency bindings, not signatures.
    """
    def __init__(self, run: ReproducibleRun):
        if type(run) is not ReproducibleRun:
            raise ValueError('cohort continuations require a genuine reproducible run')
        self.run = run
        self._budget = _ReadBudget()
        self._lock = threading.Lock()

    @contextmanager
    def _operation(self):
        with self._lock:
            self._budget.check()
            self._budget.started = time.monotonic()
            try:
                yield
            finally:
                self._budget.seconds += time.monotonic() - self._budget.started
                self._budget.started = None

    def _read(self, path):
        path = _absolute_without_links(path, label='cohort immutable evidence')
        if not io_path(path).is_file():
            raise ValueError('cohort evidence must be a real existing file')
        with io_path(path).open('rb') as handle:
            raw = handle.read(MANIFEST_MAX_BYTES + 1)
        self._budget.raw(raw)
        # Existing strict decoder rejects duplicate keys and nonfinite values.
        # Parse these exact bounded bytes, avoiding a second filesystem read.
        import json
        def unique(items):
            value = {}
            for key, item in items:
                if key in value:
                    raise ValueError('cohort JSON has duplicate keys')
                value[key] = item
            return value
        def reject(_value):
            raise ValueError('cohort JSON contains a nonfinite constant')
        try:
            value = json.loads(raw.decode('utf-8-sig'), object_pairs_hook=unique, parse_constant=reject)
        except (UnicodeError, RecursionError, OverflowError, json.JSONDecodeError) as error:
            raise ValueError('invalid cohort JSON evidence') from error
        if type(value) is not dict:
            raise ValueError('cohort evidence must be a JSON object')
        return _safe(value)

    def _run_binding(self):
        self.run._revalidate_sources()
        manifest = self._read(self.run.root / 'run_manifest.json')
        if manifest.get('run_id') != self.run.run_id or not _same(manifest.get('run_spec'), self.run.spec):
            raise ValueError('cohort reproducible run manifest changed')

    def _directory(self, entity):
        root = self.run.root / 'cohort_continuations'
        path = root / 'baseline' if entity == 'baseline' else root / 'tasks' / f'{entity:08d}'
        path = _absolute_without_links(path, label='cohort generation directory')
        path.relative_to(self.run.root)
        return path

    def _base(self, entity, params):
        path = self.run.root / 'baseline.json' if entity == 'baseline' else self.run._checkpoint_path(entity)
        sealed = self._read(path)
        value = self.run._verify_evidence(sealed, label='cohort generation-zero base')
        fields = ({'run_id', 'params_hash', 'params', 'result'} if entity == 'baseline'
                  else {'run_id', 'candidate_index', 'params_hash', 'record'})
        if (value.get('run_id') != self.run.run_id or value.get('params_hash') != self.run._params_hash(params)
                or set(value) != fields
                or (entity != 'baseline' and (type(value.get('candidate_index')) is not int
                                             or value['candidate_index'] != entity))
                or (entity == 'baseline' and (type(value.get('params')) is not dict
                    or self.run._params_hash(value['params']) != value['params_hash']))):
            raise ValueError('cohort base differs from its exact run/task/parameters')
        record = value.get('result') if entity == 'baseline' else value.get('record')
        if type(record) is not dict:
            raise ValueError('cohort base result is missing')
        report = _report(record.get('cohort_research'))
        if report['context_binding'].get('dataset_fingerprint') != self.run.spec['dataset_fingerprint']:
            raise ValueError('cohort base dataset differs from its reproducible run')
        return report, sealed['evidence_sha256']

    def _view(self, entity, params, report, generation, base_sha, evidence_sha):
        token = _sha({'run_id': self.run.run_id, 'entity': entity, 'params_hash': self.run._params_hash(params),
            'generation': generation, 'base_evidence_sha256': base_sha,
            'evidence_sha256': evidence_sha, 'report_sha256': report['report_sha256']})
        return {'report': report, 'generation': generation, 'head_token': token,
                'base_evidence_sha256': base_sha, 'evidence_sha256': evidence_sha}

    def _head(self, entity, params):
        self._run_binding()
        report, base_sha = self._base(entity, params)
        view = self._view(entity, params, report, 0, base_sha, base_sha)
        directory = self._directory(entity)
        numbers = []
        if io_path(directory).exists():
            if not io_path(directory).is_dir() or _is_linklike(directory):
                raise ValueError('cohort generation namespace is not a real directory')
            for raw in io_path(directory).iterdir():
                self._budget.check()
                self._budget.entries += 1
                if self._budget.entries > MAX_DIRECTORY_ENTRIES:
                    raise ValueError('cohort store cumulative directory-entry budget exceeded')
                path = logical_path(raw, label='cohort namespace entry')
                if _is_linklike(path) or not io_path(path).is_file():
                    raise ValueError('cohort namespace contains a link or non-file')
                match = _GENERATION.fullmatch(path.name)
                if match:
                    numbers.append(int(match[1]))
                elif not _TEMP.fullmatch(path.name):
                    raise ValueError('cohort namespace contains an unknown generation entry')
        numbers.sort()
        if len(numbers) > MAX_GENERATIONS or numbers != list(range(1, len(numbers) + 1)):
            raise ValueError('cohort generation ledger has a hole, fork or exceeds its limit')
        for number in numbers:
            sealed = self._read(directory / f'{number:08d}.json')
            value = self.run._verify_evidence(sealed, label='cohort continuation generation')
            if (set(value) != _FIELDS or type(value.get('schema_version')) is not int
                    or value['schema_version'] != 1 or value['kind'] != 'cohort_continuation_generation_v1'
                    or value['run_id'] != self.run.run_id or value['entity'] != entity
                    or type(value['entity']) is not type(entity)
                    or value['params_hash'] != self.run._params_hash(params)
                    or value['generation'] != number or type(value['generation']) is not int
                    or value['base_evidence_sha256'] != base_sha
                    or value['parent_evidence_sha256'] != view['evidence_sha256']
                    or value['parent_head_token'] != view['head_token']
                    or value['parent_report_sha256'] != report['report_sha256']):
                raise ValueError('cohort generation parent/run/task/base binding differs')
            _extension(report, value['report'])
            report = value['report']
            view = self._view(entity, params, report, number, base_sha, sealed['evidence_sha256'])
        if view['generation'] > 0:
            self._barrier(directory)
            self._run_binding()
        self._budget.check()
        return view

    def head(self, entity, params):
        entity = _entity(entity)
        with self._operation():
            params = _safe(params)
            if type(params) is not dict:
                raise ValueError('cohort parameters must be an object')
            return self._head(entity, params)

    def _barrier(self, directory):
        # The workspace's historical Windows fsync tolerates PermissionError.
        # New publications use the stronger existing phase-2 directory chain.
        from tools.futures_capture_phase2 import _sync_phase2_publication_chain
        _sync_phase2_publication_chain(directory, stop_at=self.run.root)

    def _retry(self, entity, params, expected, report, current):
        if current['generation'] > 0 and _same(current['report'], report):
            path = self._directory(entity) / f'{current["generation"]:08d}.json'
            sealed = self._read(path)
            if sealed.get('parent_head_token') == expected:
                self._run_binding()
                _atomic_write(path, _canonical_bytes(sealed), existing='match')
                self._barrier(path.parent)
                self._run_binding()
                self._budget.check()
                return current
        raise CohortContinuationConflict('a different cohort successor won the requested parent slot')

    def record(self, entity, params, *, expected_head_token, report):
        entity = _entity(entity)
        if not _hex(expected_head_token):
            raise ValueError('cohort publication needs parameters and an exact expected head token')
        with self._operation():
            params, report = _safe(params), _safe(report)
            if type(params) is not dict:
                raise ValueError('cohort publication needs object parameters')
            current = self._head(entity, params)
            if current['head_token'] != expected_head_token:
                return self._retry(entity, params, expected_head_token, report, current)
            if current['generation'] >= MAX_GENERATIONS:
                raise ValueError('cohort generation limit reached')
            _extension(current['report'], report)
            number = current['generation'] + 1
            sealed = self.run._seal_evidence({'schema_version': 1,
                'kind': 'cohort_continuation_generation_v1', 'run_id': self.run.run_id,
                'entity': entity, 'params_hash': self.run._params_hash(params), 'generation': number,
                'base_evidence_sha256': current['base_evidence_sha256'],
                'parent_evidence_sha256': current['evidence_sha256'], 'parent_head_token': expected_head_token,
                'parent_report_sha256': current['report']['report_sha256'], 'report': report})
            raw = _canonical_bytes(sealed)
            self._budget.raw(raw)
            path = self._directory(entity) / f'{number:08d}.json'
            self._run_binding()
            try:
                _atomic_write(path, raw, existing='veto')
            except ValueError:
                winner = self._head(entity, params)
                return self._retry(entity, params, expected_head_token, report, winner)
            self._barrier(path.parent)
            self._run_binding()
            self._budget.check()
            return self._view(entity, params, report, number, current['base_evidence_sha256'], sealed['evidence_sha256'])
