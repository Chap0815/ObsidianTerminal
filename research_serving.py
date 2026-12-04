"""Explicit, process-owned GUI/flat-FUTREND LAB serving; never financial authority.

Only the private serving bootstrap activates this module. A DEV profile alone
does not activate serving. Paths remain research DATA;
source/update ownership stays with the original installation.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import threading
import time
from urllib.parse import urlsplit

_SOURCE = Path(__file__).resolve().parent
LAB_PROFILE_ENV = 'OBSIDIAN_RESEARCH_LAB_PROFILE'
_DEV_PROFILE = 'research_lab_dev.json'
_ACTIVE = None
_ATTEMPTED = False
_SPAWN_DIAG_RESERVED = False
_ID = re.compile(r'[0-9a-f]{32}\Z')
_PUBLIC = {
    'spot': '5591f78777442f52089284eead74f2dad0d27d54ab5e452159635da6fcc5a413',
    'contract': '7f9d080c967ac9de9d8d5e4ba4531a8ac492b162bb2d06e5ec410770efe62a44',
    'currency': '6a005bd336c4c8fcbea1bea5ea8dc773b6f805152cd99a65724ed1f76dd7c731',
}
_INVENTORY_CURRENCY_SHA256 = '4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945'
_GET_PATHS = frozenset({
    '/api/v3/exchangeInfo', '/api/v3/capital/config/getall', '/api/v3/time',
    '/api/v1/contract/detail', '/api/v1/contract/ping', '/api/v1/contract/ticker',
    '/api/v1/private/account/assets', '/api/v1/private/position/open_positions',
    '/api/v1/contract/kline/BTC_USDT',
})
_REQUIRED_SOURCE = (
    'research_serving.py', 'research_runtime.py', 'research_worker.py',
    'research_control_transport.py', 'research_control_protocol.py',
    'research_process_manager.py', 'launcher/ui/app.py', 'launcher/main.py',
    'launcher/state/__init__.py',
    'launcher/core/process_manager.py', 'launcher/core/bot_controller.py',
    'launcher/config/settings.py', 'bots/_bootstrap.py', 'bots/main_bot_trendfut.py',
    'core/pre_start_check.py', 'core/database.py', 'core/paths.py',
    'config/native_tls_policy.py', 'config/exchange_config.py',
    'bot_utils/shutdown_control.py', 'bot_utils/subprocess_capture.py',
    'bot_utils/thread_exchange.py', 'tools/release_requirements.py',
)


def _shape(value, keys):
    if type(value) is not dict or any(type(k) is not str for k in value) or set(value) != set(keys):
        raise ValueError('closed serving DATA shape required')


def _identity(value):
    if type(value) is not str or _ID.fullmatch(value) is None:
        raise ValueError('native serving run identity required')
    return value


def _raw(path, maximum):
    from research_runtime import _resolve_without_reparse
    resolved = _resolve_without_reparse(Path(path))
    if not resolved.is_file():
        raise ValueError('regular serving input required')
    with resolved.open('rb') as stream:
        raw = stream.read(maximum + 1)
    if not 0 < len(raw) <= maximum:
        raise ValueError('bounded serving input required')
    return resolved, raw


def _json(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('duplicate serving DATA key')
            result[key] = value
        return result
    return json.loads(raw, object_pairs_hook=pairs,
                      parse_constant=lambda _value: (_ for _ in ()).throw(ValueError('finite DATA required')))


@dataclass(frozen=True, slots=True)
class _LabProfile:
    path: Path
    brain: Path
    public_directory: str


def lab_profile_selected():
    """Offer the LAB action only for an explicitly selected local DEV profile."""
    if not os.environ.get(LAB_PROFILE_ENV):
        return False
    try:
        _load_lab_profile()
    except (OSError, ValueError, RecursionError):
        return False
    return True


def _lab_directory(path):
    from research_runtime import _resolve_without_reparse
    resolved = _resolve_without_reparse(path)
    if not resolved.is_dir():
        raise ValueError('real LAB directory required')
    return resolved


def _load_lab_profile():
    path = Path(os.environ.get(LAB_PROFILE_ENV, ''))
    if path.name != _DEV_PROFILE or path.parent.name != 'tools':
        raise ValueError('explicit DEV LAB profile required')
    path, raw = _raw(path, 4096)
    value = _json(raw)
    _shape(value, {'source', 'public_directory'})
    if any(type(item) is not str for item in value.values()):
        raise ValueError('explicit DEV LAB paths required')
    if (_lab_directory(Path(value['source'])) != _SOURCE
            or _lab_directory(Path(__file__).absolute().parent) != _SOURCE):
        raise ValueError('DEV LAB profile does not belong to this product source')
    brain = path.parent.parent
    if brain.is_relative_to(_SOURCE) or _SOURCE.is_relative_to(brain):
        raise ValueError('DEV LAB workspace must remain disjoint from product source')
    public_directory = value['public_directory']
    if re.fullmatch(r'[A-Za-z0-9_-]+', public_directory) is None:
        raise ValueError('one declared LAB public input directory required')
    return _LabProfile(path, brain, public_directory)


def read_lab_manifest(path, *, expected_sha256=None):
    """Read only declared LAB/public inputs; never a live credential/config file."""
    return _read_lab_manifest(path, _load_lab_profile(), expected_sha256)


def _read_lab_manifest(path, profile, expected_sha256, workspace_base=None):
    from research_runtime import _resolve_without_reparse
    temporary = _lab_directory(profile.brain / 'tmp')
    if workspace_base is not None and not _lab_directory(workspace_base).is_relative_to(temporary):
        raise ValueError('Research serving workspace must remain in B/tmp')
    resolved = _resolve_without_reparse(Path(path))
    if not resolved.is_relative_to(temporary):
        raise ValueError('explicit LAB manifest must belong to the B temporary workspace')
    resolved, raw = _raw(resolved, 4096)
    if expected_sha256 is not None and (
            type(expected_sha256) is not str or hashlib.sha256(raw).hexdigest() != expected_sha256):
        raise ValueError('serving LAB publication changed')
    value = _json(raw)
    _shape(value, {'schema_version', 'profile', 'port', 'ca', 'public_inputs', 'source_snapshot'})
    manifest_profile = value['profile']
    if (type(value['schema_version']) is not int or value['schema_version'] != 1
            or type(manifest_profile) is not str or manifest_profile not in ('mexc_startup_v1', 'mexc_inventory_v1')
            or type(value['port']) is not int or not 1024 <= value['port'] <= 65535):
        raise ValueError('exact startup-only loopback LAB profile required')
    _shape(value['ca'], {'path', 'sha256'})
    if type(value['ca']['path']) is not str or type(value['ca']['sha256']) is not str:
        raise ValueError('native CA pin required')
    ca_path = _resolve_without_reparse(Path(value['ca']['path']))
    if not ca_path.is_relative_to(temporary):
        raise ValueError('LAB CA must belong to the B temporary workspace')
    ca_path, pem = _raw(ca_path, 2 * 1024 * 1024)
    if hashlib.sha256(pem).hexdigest() != value['ca']['sha256']:
        raise ValueError('LAB CA bytes changed')
    _shape(value['public_inputs'], _PUBLIC)
    public_root = _lab_directory(profile.brain / 'artifacts' / profile.public_directory)
    for name, expected in _PUBLIC.items():
        item = value['public_inputs'][name]
        inventory_currency = manifest_profile == 'mexc_inventory_v1' and name == 'currency'
        if inventory_currency:
            expected = _INVENTORY_CURRENCY_SHA256
        _shape(item, {'path', 'sha256'})
        if type(item['path']) is not str or type(item['sha256']) is not str or item['sha256'] != expected:
            raise ValueError('original declared public input pin required')
        public_path = _resolve_without_reparse(Path(item['path']))
        declared_directory = (public_path.is_relative_to(temporary)
                              if inventory_currency else public_path.parent == public_root)
        if not declared_directory:
            raise ValueError('original declared public input directory required')
        public_path, body = _raw(public_path, 4 * 1024 * 1024)
        if hashlib.sha256(body).hexdigest() != expected:
            raise ValueError('declared public input changed')
    _shape(value['source_snapshot'], {'path', 'bytes', 'sha256'})
    _verify_source_snapshot(value['source_snapshot'], profile)
    return value, pem, raw


def _verify_source_snapshot(reference, profile):
    """Fresh code inventory proof only; explicitly no release/build authority."""
    from research_runtime import _resolve_without_reparse
    if (type(reference['path']) is not str or type(reference['bytes']) is not int
            or not 0 < reference['bytes'] <= 2 * 1024 * 1024
            or type(reference['sha256']) is not str or len(reference['sha256']) != 64
            or any(c not in '0123456789abcdef' for c in reference['sha256'])):
        raise ValueError('closed Research source reference required')
    snapshot_path = _resolve_without_reparse(Path(reference['path']))
    if not any(snapshot_path.is_relative_to(_lab_directory(profile.brain / directory))
               for directory in ('artifacts', 'tmp')):
        raise ValueError('Research source reference must remain in B')
    snapshot_path, raw = _raw(snapshot_path, 2 * 1024 * 1024)
    if len(raw) != reference['bytes'] or hashlib.sha256(raw).hexdigest() != reference['sha256']:
        raise ValueError('Research source snapshot changed')
    snapshot = _json(raw)
    if type(snapshot) is not dict or type(snapshot.get('sources')) is not dict:
        raise ValueError('original sources snapshot shape required')
    sources = snapshot['sources']
    _shape(sources, {'files', 'files_count', 'sha256'})
    rows = sources['files']
    if (type(rows) is not list or not 1 <= len(rows) <= 8192
            or type(sources['files_count']) is not int or sources['files_count'] != len(rows)
            or type(sources['sha256']) is not str or len(sources['sha256']) != 64):
        raise ValueError('bounded source inventory required')
    if hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(',', ':')).encode('utf-8')).hexdigest() != sources['sha256']:
        raise ValueError('source inventory vector digest differs')
    outside = snapshot.get('outside_roster_sources', [])
    if type(outside) is not list or len(outside) != 2:
        raise ValueError('two explicit product-state source pins required')
    for row in outside:
        _shape(row, {'path', 'bytes', 'sha256'})
        if (type(row['path']) is not str or Path(row['path']) not in (
                _SOURCE / 'launcher/state/poller.py', _SOURCE / 'launcher/state/__init__.py')):
            raise ValueError('only explicit launcher-state product sources may be outside the roster')
    # Common excludes state directories. These actual product imports remain
    # explicit source pins, never overrides; duplicate/Bytes/SHA/PREPOST checks
    # below apply equally to both. Missing or stale pins cannot be adopted.
    rows = rows + outside
    seen, total = set(), 0
    # Existing snapshots include fixed tooling sources outside the repository.
    # They remain source DATA, never arbitrary config/state/account inputs.
    tooling = _lab_directory(profile.brain / 'tools')
    root = _SOURCE.resolve(strict=True)
    stdlib = Path(os.__file__).resolve(strict=True).parent
    native = Path(sys._base_executable).resolve(strict=True).parent / 'DLLs'
    roots = (root, tooling, stdlib, native)
    for row in rows:
        _shape(row, {'path', 'bytes', 'sha256'})
        if (type(row['path']) is not str or type(row['bytes']) is not int
                or not 0 <= row['bytes'] <= 16 * 1024 * 1024
                or type(row['sha256']) is not str or len(row['sha256']) != 64
                or any(c not in '0123456789abcdef' for c in row['sha256'])):
            raise ValueError('closed source file pin required')
        path = _resolve_without_reparse(Path(row['path']))
        if path.suffix.lower() not in ('.py', '.pyw', '.json', '.ini', '.txt', '.toml', '.pyd', '.dll') and path not in (
                root / 'installer/build_release.bat', root / 'installer/obsidian.iss'):
            raise ValueError('source inventory contains non-source data')
        selected_root = next((base for base in roots if path.is_relative_to(base)), None)
        if selected_root is None:
            raise ValueError('source inventory escaped supported source roots')
        relative = path.relative_to(selected_root)
        if any(part.lower() in ('data', 'logs', 'captures', 'backups', 'archive') for part in relative.parts):
            raise ValueError('runtime data is not a source inventory')
        if path.name.lower() in ('.env', 'bot_config.json'):
            raise ValueError('private configuration is not a source inventory')
        key = str(path).casefold()
        if key in seen:
            raise ValueError('duplicate source inventory path')
        seen.add(key)
        total += row['bytes']
        if total > 512 * 1024 * 1024:
            raise ValueError('source inventory total exceeds bound')
        with path.open('rb') as stream:
            actual = stream.read(row['bytes'] + 1)
        if len(actual) != row['bytes'] or hashlib.sha256(actual).hexdigest() != row['sha256']:
            raise ValueError('Research source input changed')
    if any(str(root / name).casefold() not in seen for name in _REQUIRED_SOURCE):
        raise ValueError('required serving product source missing from snapshot')
    # Same nine source-directory scopes as the existing common roster; no
    # arbitrary snapshot path is treated as a request to scan another root.
    discovered = entries = 0
    with os.scandir(root) as children:
        for child in children:
            entries += 1
            if entries > 65536:
                raise ValueError('source directory inventory exceeds bound')
            if Path(child.name).suffix.lower() in ('.py', '.pyw'):
                path = _resolve_without_reparse(Path(child.path))
                if not child.is_file(follow_symlinks=False) or str(path).casefold() not in seen:
                    raise ValueError('current root module is not pinned')
    for name in ('bot_utils', 'bots', 'config', 'core', 'launcher', 'news', 'trading', 'tools', 'tests'):
        pending = [root / name]
        while pending:
            directory = pending.pop()
            with os.scandir(directory) as children:
                for child in children:
                    entries += 1
                    if entries > 65536:
                        raise ValueError('source directory inventory exceeds bound')
                    path = _resolve_without_reparse(Path(child.path))
                    if child.is_dir(follow_symlinks=False):
                        # Only Common's excluded test-source subtree is omitted.
                        # Product state (including launcher/state) stays fully
                        # scanned, so a new unpinned product module still fails.
                        if child.name != '__pycache__' and path != root / 'tests/state':
                            pending.append(path)
                    elif Path(child.name).suffix.lower() in ('.py', '.pyw'):
                        discovered += 1
                        if discovered > 8192 or str(path).casefold() not in seen:
                            raise ValueError('current source closure has an unpinned module')
    # PRE/POST pin of the inventory itself, never an adopted current epoch.
    if _raw(snapshot_path, 2 * 1024 * 1024)[1] != raw:
        raise ValueError('source inventory changed during validation')
    return True


def verify_source_admission():
    binding = current_binding()
    if binding is None:
        raise RuntimeError('explicit own-PID LAB serving context required')
    manifest = _json(binding.lab_manifest)
    return _verify_source_snapshot(manifest['source_snapshot'], binding.lab_profile)


@dataclass(frozen=True, slots=True)
class _ServingBinding:
    runtime: object
    role: str
    run_id: str
    request_id: str
    port: int
    pem: bytes
    lab_manifest: bytes
    lab_profile: _LabProfile


def current_binding():
    binding = _ACTIVE
    if binding is None:
        return None
    from research_runtime import research_runtime_paths
    if (type(binding) is not _ServingBinding
            or research_runtime_paths(_SOURCE) is not binding.runtime
            or binding.runtime.pid != os.getpid()):
        raise RuntimeError('original process-owned serving namespace changed')
    return binding


def _network_fence(event, args):
    if event in ('os.startfile', 'os.startfile/2', 'os.system'):
        raise PermissionError('external operating actions are unavailable in serving LAB')
    if event == 'subprocess.Popen':
        # Only the existing BotProcess's internally owned serving spawn may
        # create another process. This also denies metadata Git/LLM/updaters.
        from research_control_transport import ServingSpawn
        frame = sys._getframe(1)
        try:
            for _ in range(12):
                if frame is None:
                    break
                if (frame.f_code is ServingSpawn.spawn.__code__
                        and frame.f_globals is ServingSpawn.spawn.__globals__
                        and type(frame.f_locals.get('self')) is ServingSpawn):
                    return
                frame = frame.f_back
        finally:
            del frame
        raise PermissionError('only the owned Research BotProcess child is supported')
    if event not in ('socket.getaddrinfo', 'socket.connect', 'socket.sendto'):
        return
    binding = current_binding()
    if binding is None:
        raise RuntimeError('serving network fence lost its namespace')
    if event == 'socket.getaddrinfo':
        if not args or type(args[0]) is not str or args[0] != '127.0.0.1':
            raise PermissionError('research serving permits only its loopback LAB')
    elif event in ('socket.connect', 'socket.sendto'):
        address = args[-1]
        if (type(address) is not tuple or len(address) != 2
                or type(address[0]) is not str or address[0] != '127.0.0.1'
                or type(address[1]) is not int or address[1] != binding.port):
            raise PermissionError('research serving endpoint mismatch')


def activate(role, run_id, request_id, manifest_path, *, lab_sha256):
    """Called before application imports, after the child's own empty-root boot."""
    global _ACTIVE, _ATTEMPTED
    from research_runtime import research_runtime_paths, _late_import_present
    if (_ATTEMPTED or threading.current_thread() is not threading.main_thread()
            or len(threading.enumerate()) != 1 or _late_import_present()
            or type(role) is not str or role not in ('gui', 'bot')):
        raise RuntimeError('one quiet pre-import serving activation required')
    if os.name != 'nt' or sys.version_info[:3] != (3, 12, 10):
        raise RuntimeError('pinned Windows Python 3.12.10 serving runtime required')
    from importlib.metadata import version
    if version('ccxt') != '4.5.64':
        raise RuntimeError('pinned CCXT 4.5.64 serving runtime required')
    if type(lab_sha256) is not str:
        raise ValueError('serving activation requires a pinned LAB publication')
    _ATTEMPTED = True
    runtime = research_runtime_paths(_SOURCE)
    if runtime is None:
        raise RuntimeError('own research runtime must be configured first')
    profile = _load_lab_profile()
    value, pem, raw = _read_lab_manifest(manifest_path, profile, lab_sha256, runtime.runtime_root)
    _ACTIVE = _ServingBinding(runtime, role, _identity(run_id), _identity(request_id), value['port'], pem, raw, profile)
    # Remove inherited real credential aliases before any application import.
    for name in tuple(os.environ):
        upper = name.upper()
        if any(part in upper for part in ('API_KEY', 'API_SECRET', 'APIKEY', 'SECRET_KEY',
                'PASSPHRASE', 'TELEGRAM_TOKEN', 'TELEGRAM_BOT_TOKEN', 'PROXY',
                'REQUESTS_CA_BUNDLE', 'CURL_CA_BUNDLE', 'SSLKEYLOGFILE')):
            os.environ.pop(name, None)
    # Existing declared MEXC startup fixture credentials, never operator inputs.
    os.environ.update(EXCHANGE='mexc', API_KEY='dummy_lab-mexc-key', API_SECRET='dummy_lab-mexc-secret',
        USE_PROXY='false', TELEGRAM_TOKEN='', TELEGRAM_CHAT_ID='',
        PYTHON_DOTENV_DISABLED='1', PYTHONDONTWRITEBYTECODE='1')
    for name in ('OBSIDIAN_SHUTDOWN_CONTROL_PATH', 'OBSIDIAN_LAUNCHER_PRESTART_OK', 'BOT_RUN_ID'):
        os.environ.pop(name, None)
    sys.addaudithook(_network_fence)
    from config.native_tls_policy import install_research_lab_profile
    install_research_lab_profile(_ACTIVE)
    return _ACTIVE


def require_lab_request(url, method):
    binding = current_binding()
    if binding is None:
        return
    if type(url) is not str or type(method) is not str:
        raise ValueError('native LAB request metadata required')
    target = urlsplit(url)
    if (target.scheme != 'https' or target.hostname != '127.0.0.1'
            or target.port != binding.port or target.username is not None or target.password is not None
            or target.fragment or method != 'GET' or target.path not in _GET_PATHS):
        raise PermissionError('startup-only LAB request denied')


def bind_exchange(exchange):
    binding = current_binding()
    if binding is None:
        return exchange
    import ccxt
    if (type(exchange) is not ccxt.mexc or exchange.id != 'mexc'
            or type(exchange.apiKey) is not str or exchange.apiKey != 'dummy_lab-mexc-key'
            or type(exchange.secret) is not str or exchange.secret != 'dummy_lab-mexc-secret'
            or type(exchange.urls) is not dict or type(exchange.urls.get('api')) is not dict):
        raise ValueError('only the declared original MEXC LAB client is supported')
    # CCXT's original signer consumes api[section][access], including the
    # contract/private path prefixes. Never flatten this nested native ABI.
    originals = {
        'spot': {'public': 'https://api.mexc.com', 'private': 'https://api.mexc.com'},
        'spot2': {'public': 'https://www.mexc.com/open/api/v2', 'private': 'https://www.mexc.com/open/api/v2'},
        'contract': {'public': 'https://api.mexc.com/api/v1/contract', 'private': 'https://api.mexc.com/api/v1/private'},
        'broker': {'private': 'https://api.mexc.com/api/v3/broker'},
    }
    endpoint = 'https://127.0.0.1:' + str(binding.port)
    redirected = {}
    _shape(exchange.urls['api'], originals)
    for section, accesses in originals.items():
        current = exchange.urls['api'][section]
        _shape(current, accesses)
        redirected[section] = {}
        for access, original in accesses.items():
            target = endpoint + urlsplit(original).path
            value = current[access]
            if type(value) is not str or value not in (original, target):
                raise ValueError('original MEXC section/access routing required')
            redirected[section][access] = target
    exchange.urls = dict(exchange.urls, api=redirected)
    exchange.proxies = {}
    exchange.session.trust_env = False
    return exchange


def validate_bot_config(value):
    if (type(value) is not dict or value.get('SIMULATION') is not False
            or type(value.get('MAX_NEW_TRADES_PER_TICK')) is not int
            or value['MAX_NEW_TRADES_PER_TICK'] != 0 or value.get('USE_LLM') is not False):
        raise ValueError('flat startup-only declared FUTREND LAB configuration required')
    return value


def _serving_frame(kind, run_id, request_id, pid, **fields):
    return dict(kind=kind, schema_version=1, run_id=run_id, request_id=request_id,
                runtime_pid=pid, **fields)


def _wait_frame(reader, deadline, expected, run_id, request_id, pid, *, spawn=None):
    from research_control_protocol import decode_frame
    class BoundStop:
        def is_set(self):
            return time.monotonic() >= deadline
        def wait(self, seconds):
            time.sleep(min(seconds, max(0., deadline - time.monotonic())))
    raw = reader.next_frame(BoundStop())
    if raw is None:
        raise EOFError('serving bootstrap cancelled or expired')
    frame = decode_frame(raw)
    if (frame['kind'] != expected or frame['run_id'] != run_id
            or frame['request_id'] != request_id
            or (pid is not None and frame['runtime_pid'] != pid)
            or (spawn is not None and not spawn.peer_current(frame['runtime_pid']))
            or (pid is None and spawn is None)):
        raise ValueError('serving bootstrap peer or phase mismatch')
    return frame


def bot_child_main(runtime_root, run_id, request_id, gate_handle, read_handle, write_handle):
    """Direct Popen child; no wrapper PID and no stdout redirection."""
    from research_control_transport import open_serving_child_endpoint, wait_serving_gate
    wait_serving_gate(gate_handle)
    reader, writer = open_serving_child_endpoint(read_handle, write_handle)
    from research_runtime import configure_isolated_research_runtime
    record = configure_isolated_research_runtime(runtime_root)
    os.chdir(record.runtime_root)
    run_id, request_id = _identity(run_id), _identity(request_id)
    deadline = time.monotonic() + 180.
    control = None
    bootstrap_primary = None
    try:
        writer.send(_serving_frame('serving_bootstrap_ready', run_id, request_id, os.getpid()))
        frame = _wait_frame(reader, deadline, 'serving_configure', run_id, request_id, os.getpid())
        config_path, raw = _raw(record.runtime_root / 'bot_config.json', 1024 * 1024)
        if hashlib.sha256(raw).hexdigest() != frame['config_sha256']:
            raise ValueError('serving config publication changed')
        config = _json(raw)
        _shape(config, {'FUTREND', 'UI'})
        validate_bot_config(config['FUTREND'])
        _shape(config['UI'], {'VISIBLE_BOTS'})
        if config['UI']['VISIBLE_BOTS'] != ['FUTREND']:
            raise ValueError('serving config requires exactly one visible FUTREND bot')
        binding = activate('bot', run_id, request_id, record.runtime_root / 'lab.json',
                           lab_sha256=frame['lab_sha256'])
        writer.send(_serving_frame('serving_configured', run_id, request_id, os.getpid()))
        _wait_frame(reader, deadline, 'serving_run', run_id, request_id, os.getpid())
        from research_control_transport import handoff_serving_reader
        control = handoff_serving_reader(reader)
    except BaseException as error:
        bootstrap_primary = error
        error._research_serving_pipe_owners = (reader, writer, control)
        raise
    finally:
        from research_control_transport import _close_serving_owners
        try:
            _close_serving_owners((reader, writer if control is None else None), bootstrap_primary)
        except BaseException as cleanup_error:
            cleanup_error._research_serving_pipe_owners = (reader, writer, control)
            _close_serving_owners((writer, control), cleanup_error)
            raise
    os.environ['BOT_RUN_ID'] = run_id
    os.environ['BOT_NAME'] = 'FUTREND'
    from bot_utils.shutdown_control import prepare_shutdown_control, SHUTDOWN_CONTROL_ENV
    path = prepare_shutdown_control(record.runtime_root, 'FUTREND', run_id)
    os.environ[SHUTDOWN_CONTROL_ENV] = path
    stop = threading.Event()
    errors = []
    def watch_control():
        selected = None
        try:
            # EOF is the parent's cooperative cancellation. Never synthesize a
            # business result or signal an uninitialized default signal handler.
            from research_control_protocol import decode_frame
            from bot_utils.shutdown_control import publish_shutdown_request, PRESERVE_POSITIONS, CLOSE_POSITIONS
            while not stop.is_set():
                raw = control.next_frame(stop)
                if raw is None:
                    if not stop.is_set() and selected is None:
                        publish_shutdown_request(path, run_id=run_id, pid=os.getpid(),
                            mode=PRESERVE_POSITIONS, project_root=record.runtime_root)
                    return
                frame = decode_frame(raw)
                if (frame['kind'] != 'serving_stop' or frame['run_id'] != run_id
                        or frame['request_id'] != request_id or frame['runtime_pid'] != os.getpid()):
                    raise ValueError('closed serving stop peer required')
                mode = CLOSE_POSITIONS if frame['mode'] == 'close' else PRESERVE_POSITIONS
                if selected == CLOSE_POSITIONS:
                    mode = CLOSE_POSITIONS
                selected = mode
                publish_shutdown_request(path, run_id=run_id, pid=os.getpid(),
                    mode=mode, project_root=record.runtime_root)
        except BaseException as error:
            errors.append(type(error).__name__)
            try:
                from bot_utils.shutdown_control import publish_shutdown_request, PRESERVE_POSITIONS, CLOSE_POSITIONS
                publish_shutdown_request(path, run_id=run_id, pid=os.getpid(),
                    mode=(CLOSE_POSITIONS if selected == CLOSE_POSITIONS else PRESERVE_POSITIONS),
                    project_root=record.runtime_root)
            except BaseException as cleanup_error:
                errors.append(type(cleanup_error).__name__)
        finally:
            try:
                control.close()
            except BaseException as error:
                errors.append(type(error).__name__)
    watcher = threading.Thread(target=watch_control, name='research-serving-control', daemon=False)
    primary = None
    stage = 'childWatcherStart'
    try:
        watcher.start()
        stage = 'childLauncherDatabase'
        from launcher.main import _initialize_database_for_launcher
        _initialize_database_for_launcher()
        stage = 'childBotImport'
        from bots.main_bot_trendfut import run_bot
        stage = 'childRunBot'
        run_bot()
    except BaseException as error:
        primary = error
        try:
            if (current_binding() is binding and binding.role == 'bot'
                    and binding.runtime is record and binding.run_id == run_id
                    and binding.request_id == request_id
                    and record.runtime_root.name == 'bot_' + run_id
                    and _lab_directory(record.runtime_root).is_relative_to(
                        _lab_directory(binding.lab_profile.brain / 'tmp'))):
                _write_serving_start_failure(record.runtime_root, primary, stage, {
                    'research_serving.py', 'launcher/main.py', 'bots/main_bot_trendfut.py',
                    'bots/_bootstrap.py', 'core/database.py', 'core/pre_start_check.py',
                    'core/futures_bot.py',
                })
        except BaseException:
            pass  # The original failure and resource owner govern cleanup.
        raise
    finally:
        stop.set()
        try:
            if watcher.ident is not None:
                watcher.join(timeout=5.)
            else:
                control.close()
            writer.close()
            if watcher.is_alive() or errors:
                raise RuntimeError('serving control cleanup unconfirmed')
        except BaseException:
            if primary is None:
                raise
            primary.add_note('Research control cleanup remains unconfirmed')


@dataclass(slots=True)
class _BotRun:
    root: Path
    request_id: str
    spawn: object
    run_id: str
    runtime_pid: int | None = None
    control_path: str | None = None
    stop_mode: str | None = None
    stop_deadline: float | None = None
    stop_lock: object = field(default_factory=threading.Lock)


def bound_bot_identity(owner):
    """Fresh Job membership joins the held peer to the actual BotProcess run."""
    with owner._lifecycle_lock:
        run = getattr(owner, '_research_serving_run', None)
        if (run is None or run.spawn.proc is not owner.proc
                or run.run_id != owner.run_id or not run.spawn.peer_current(run.runtime_pid)):
            return False
        return run.runtime_pid, run.run_id


def spawn_bot(owner, snapshot, environment, popen_kwargs, executable):
    """Original BotProcess owns every resource before the gate can release."""
    global _SPAWN_DIAG_RESERVED
    binding = current_binding()
    if (binding is None or binding.role != 'gui' or owner.bot_name != 'FUTREND'
            or owner.module != 'bots.main_bot_trendfut'):
        raise ValueError('only the actual FUTREND Research GUI start is supported')
    validate_bot_config(snapshot)
    from research_runtime import _validate_runtime_root
    from research_control_transport import ServingSpawn
    import uuid
    stage = 'validateRoot'
    try:
        root = binding.runtime.runtime_root / ('bot_' + _identity(owner.run_id))
        root.mkdir()
        _validate_runtime_root(root, _SOURCE)
        # Publish the actual construction owner before __init__ can allocate any
        # native resource or fail. Its exception also retains this same object.
        stage = 'ServingSpawnCtor'
        resource = ServingSpawn.__new__(ServingSpawn)
        run = _BotRun(root, uuid.uuid4().hex, resource, owner.run_id)
        owner._research_serving_run = run
        resource.__init__()
        stage = 'spawn'
        child_environment = environment.copy()
        child_environment[LAB_PROFILE_ENV] = str(binding.lab_profile.path)
        kwargs = dict(popen_kwargs, env=child_environment, cwd=_SOURCE)
        proc = run.spawn.spawn(executable, _SOURCE / 'research_worker.py', root,
                               owner.run_id, run.request_id, kwargs)
        owner.proc = proc
        owner.start_config = snapshot
        stage = 'release'
        run.spawn.release()
        stage = 'bootstrap'
        deadline = time.monotonic() + 180.
        ready = _wait_frame(run.spawn.reader, deadline, 'serving_bootstrap_ready', run.run_id,
            run.request_id, None, spawn=run.spawn)
    except BaseException as primary:
        # One primitive note in this original GUI's retained namespace only.
        # This never changes the original exception or resource/cleanup owner.
        try:
            if current_binding() is binding and _SPAWN_DIAG_RESERVED is False:
                destination = _lab_directory(binding.runtime.runtime_root)
                if not destination.is_relative_to(_lab_directory(binding.lab_profile.brain / 'tmp')):
                    raise ValueError('diagnostic namespace is not isolated')
                _SPAWN_DIAG_RESERVED = True
                _write_serving_start_failure(destination, primary, stage, {
                    'research_serving.py', 'research_control_transport.py', 'research_control_protocol.py',
                    'research_runtime.py', 'research_worker.py', 'bot_utils/subprocess_capture.py',
                    'launcher/core/process_manager.py',
                })
        except BaseException:
            pass  # Diagnostic failure must never mask the original startup failure.
        raise
    run.runtime_pid = ready['runtime_pid']
    # The PID-specific child proved its empty-root bootstrap. Only now may
    # config/control be provisioned; the actual source/update root stays fixed.
    from bot_utils.atomic_publish import atomic_write_bytes
    from bot_utils.shutdown_control import prepare_shutdown_control
    config = json.dumps({'FUTREND': snapshot, 'UI': {'VISIBLE_BOTS': ['FUTREND']}},
                        sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                        allow_nan=False).encode('utf-8')
    if len(config) > 1024 * 1024:
        raise ValueError('bounded original start snapshot required')
    atomic_write_bytes(root / 'bot_config.json', config)
    atomic_write_bytes(root / 'lab.json', binding.lab_manifest)
    run.control_path = prepare_shutdown_control(root, 'FUTREND', owner.run_id)
    owner._shutdown_control_path = run.control_path
    run.spawn.writer.send(_serving_frame('serving_configure', run.run_id, run.request_id, run.runtime_pid,
        config_sha256=hashlib.sha256(config).hexdigest(),
        lab_sha256=hashlib.sha256(binding.lab_manifest).hexdigest()))
    _wait_frame(run.spawn.reader, deadline, 'serving_configured', run.run_id, run.request_id,
        run.runtime_pid, spawn=run.spawn)
    run.spawn.product_release_attempted = True
    run.spawn.writer.send(_serving_frame('serving_run', run.run_id, run.request_id, run.runtime_pid))
    return proc, run.control_path


def stop_bot(owner, graceful_close=False):
    """Cooperative Research stop; never force-kill an uncertain active actor."""
    with owner._lifecycle_lock:
        run = getattr(owner, '_research_serving_run', None)
        if run is None:
            return None
        proc, run_id, peer_pid = run.spawn.proc, run.run_id, run.runtime_pid
        state = owner._reader_state
        if state is not None and (state['proc'] is not proc or state['run_id'] != run_id):
            raise RuntimeError('Research stdout reader subject mismatch')
        if owner.run_id != run_id:
            raise RuntimeError('Research run identity changed')
        if run.stop_deadline is None:
            run.stop_deadline = time.monotonic() + owner._GRACEFUL_TIMEOUT_SEC
        bound = run.stop_deadline
    # A CLOSE upgrade must remain possible while an earlier PRESERVE stop
    # waits. The existing publish lock plus lifecycle check joins this frame
    # to the snapshot; the later stop lock serializes resource retirement only.
    with owner._shutdown_request_publish_lock:
        with owner._lifecycle_lock:
            if (owner._research_serving_run is run and owner.run_id == run_id
                    and proc is not None and run.spawn.product_release_attempted
                    and proc.poll() is None):
                requested = 'close' if graceful_close or run.stop_mode == 'close' else 'preserve'
                if requested != run.stop_mode:
                    if not run.spawn.peer_current(peer_pid):
                        if proc.poll() is None:
                            raise RuntimeError('Research runtime peer is not in its owned Job')
                    else:
                        try:
                            run.spawn.writer.send(_serving_frame('serving_stop', run_id,
                                run.request_id, peer_pid, mode=requested))
                        except BrokenPipeError:
                            if proc.poll() is None:
                                raise
                            # No acknowledged request. The exact dead opener
                            # must still pass reader and Job retirement below.
                        else:
                            run.stop_mode = requested
    # Old stop callers serialize on the OLD run object, not a later owner's
    # fields. A new run can only be published after exact retirement below.
    with run.stop_lock:
        with owner._lifecycle_lock:
            if owner._research_serving_run is not run:
                return peer_pid
            if owner.run_id != run_id:
                raise RuntimeError('Research run identity changed')
            if owner._reader_state is not state:
                raise RuntimeError('Research stdout reader owner changed')
            if proc is not None and owner.proc is not proc:
                # Failed spawn may own proc before BotProcess.start returned.
                if owner.proc is not None or run.spawn.product_release_attempted:
                    raise RuntimeError('Research process/run ownership changed')
        if proc is None:
            run.spawn.close_unspawned()
        elif not run.spawn.release_attempted:
            if not run.spawn.abort_unreleased():
                raise RuntimeError('unreleased owned Research child remains retained')
        elif not run.spawn.product_release_attempted:
            run.spawn.cancel()
        if proc is not None:
            while proc.poll() is None and time.monotonic() < bound:
                time.sleep(.025)
            if proc.poll() is None:
                raise RuntimeError('owned Research child or descendants remain unconfirmed')
            if state is not None:
                thread = state['thread']
                if thread is None or thread is threading.current_thread():
                    raise RuntimeError('owned Research stdout reader remains retained')
                thread.join(timeout=max(0., bound - time.monotonic()))
                if not state['done'].is_set() or thread.is_alive():
                    raise RuntimeError('owned Research stdout reader remains retained')
            if not run.spawn.close_dead():
                raise RuntimeError('owned Research child or descendants remain unconfirmed')
            owner._close_process_stdout(proc)
        with owner._lifecycle_lock:
            if (owner._research_serving_run is not run or owner.run_id != run_id
                    or (owner.proc is not proc and owner.proc is not None)):
                return peer_pid  # Never clean/retire a subsequent run.
            if not owner._cleanup_shutdown_control(run.control_path):
                raise RuntimeError('owned Research shutdown control remains retained')
        # The original marker acquires the ordinary lifecycle Lock itself.
        # Keep this exact run/root retained under stop_lock while it runs, so
        # start cannot publish a successor and the marker need not re-enter.
        if proc is not None:
            owner._mark_runtime_stopped(proc.returncode, expected_run_id=run_id,
                expected_pid=peer_pid or proc.pid,
                stopped_by='launcher' if run.stop_mode is not None else 'process_exit')
        with owner._lifecycle_lock:
            if (owner._research_serving_run is not run or owner.run_id != run_id
                    or (owner.proc is not proc and owner.proc is not None)):
                return peer_pid
            if owner._reader_state is not state:
                raise RuntimeError('Research stdout reader owner changed')
            if owner.proc is proc:
                owner.proc = None
            if owner._failed_start_owned_proc is proc:
                owner._failed_start_owned_proc = None
            owner._reader_state = None
            owner._research_serving_run = None
        return peer_pid if peer_pid is not None else (proc.pid if proc is not None else None)


def gui_child_main(runtime_root, run_id, request_id, lab_manifest, *, lab_sha256):
    """The real application/Widgets; no fake Main/SIM actor or bot manager."""
    from research_control_transport import open_child_endpoint
    from research_control_protocol import decode_frame
    reader, writer = open_child_endpoint()
    from research_runtime import configure_isolated_research_runtime
    record = configure_isolated_research_runtime(runtime_root)
    os.chdir(record.runtime_root)
    activate('gui', run_id, request_id, lab_manifest, lab_sha256=lab_sha256)
    from bot_utils.atomic_publish import atomic_write_bytes
    from bots.main_bot_trendfut import TrendFuturesLauncher
    from launcher.main import _initialize_database_for_launcher
    cfg = dict(TrendFuturesLauncher.DEFAULTS)
    cfg.update(SIMULATION=False, MAX_NEW_TRADES_PER_TICK=0, USE_LLM=False)
    atomic_write_bytes(record.runtime_root / 'bot_config.json',
                       json.dumps({'FUTREND': cfg, 'UI': {'VISIBLE_BOTS': ['FUTREND']}}, allow_nan=False).encode('utf-8'))
    _initialize_database_for_launcher()
    from launcher.ui.app import ObsidianApp
    app = ObsidianApp()
    import queue
    actions = queue.Queue(2)
    stop, cancelled = threading.Event(), threading.Event()
    failures = []
    def control_reader():
        next_action = 1
        try:
            while not stop.is_set():
                raw = reader.next_frame(stop)
                if raw is None:
                    if not stop.is_set():
                        cancelled.set()
                    return
                frame = decode_frame(raw)
                if (frame['kind'] not in ('cancel', 'stop_budget', 'gui_action')
                        or frame['run_id'] != run_id or frame['request_id'] != request_id
                        or frame['target_pid'] != os.getpid()):
                    raise ValueError('GUI serving control peer or mode mismatch')
                if frame['kind'] == 'gui_action':
                    if (next_action > 2 or frame['ordinal'] != next_action
                            or frame['action'] != ('start', 'stop')[next_action - 1]):
                        raise ValueError('GUI widget action replay or order mismatch')
                    next_action += 1
                    actions.put_nowait(frame['action'])
                else:
                    cancelled.set()
        except BaseException as error:
            failures.append(type(error).__name__)
            cancelled.set()
        finally:
            try:
                reader.close()
            except BaseException as error:
                failures.append(type(error).__name__)
    thread = threading.Thread(target=control_reader, name='research-gui-control', daemon=False)
    pending_action = None
    def poll_cancel():
        nonlocal pending_action
        if cancelled.is_set():
            if not failures and 'stop-FUTREND' in app.critical_workers.active_names():
                # The original widget stop still owns its post-process cleanup.
                app.after(25, poll_cancel)
                return
            # Execute the actual cleanup on Tk's own thread, never a fake Main
            # actor and never a callback into Tk from the control reader.
            # Preserve the original stop/position decision. Calling the final
            # destroy helper directly would orphan a still-owned BotProcess.
            # A declined/pending dialog retains this GUI and the outer Job.
            app._on_close()
        elif not app._clean_shutdown_completed:
            if pending_action is None:
                try:
                    pending_action = actions.get_nowait()
                except queue.Empty:
                    pass
            if pending_action is not None:
                try:
                    button = app.cards['FUTREND'][pending_action + '_btn']
                    if getattr(button, '_keyboard_activation_enabled', None) is not True:
                        raise RuntimeError('original keyboard-enabled widget required')
                    widget_state = button.cget('state')
                    if type(widget_state) is not str or widget_state not in ('normal', 'disabled'):
                        raise RuntimeError('original widget state required')
                    # Dashboard readiness is independent of child READY. Keep
                    # this unique action while disabled or not yet mapped;
                    # never force-enable or consume a silently ignored invoke.
                    if (widget_state == 'normal' and button._canvas.winfo_ismapped()
                            and not cancelled.is_set()):
                        button._canvas.focus_force()
                        # Dispatch synchronously on Tk's thread, so no dashboard
                        # refresh can disable it between this check and Return.
                        # The original keyboard binding remains the only caller;
                        # no callback substitution or success ACK is introduced.
                        button._canvas.event_generate('<Return>', when='now')
                        pending_action = None
                except BaseException as error:
                    failures.append(type(error).__name__)
                    cancelled.set()
            app.after(25, poll_cancel)
    thread.start()
    app.after(25, poll_cancel)
    primary = None
    try:
        writer.send(dict(kind='ready', schema_version=1, run_id=run_id,
                         runtime_pid=os.getpid(), allowed_modes=[]))
        app.mainloop()
    except BaseException as error:
        primary = error
        raise
    finally:
        pending = primary
        try:
            stop.set()
            thread.join(timeout=5.)
            closed = app._clean_shutdown_completed and not thread.is_alive() and not failures
            writer.send(dict(kind='result', schema_version=1, run_id=run_id,
                runtime_pid=os.getpid(), request_id=request_id,
                state=('cancelled' if cancelled.is_set() else 'completed') if closed else 'cleanup_pending',
                resources_closed=closed))
            if not closed:
                raise RuntimeError('original Research GUI shutdown remains unconfirmed')
        except BaseException as cleanup_error:
            if primary is None:
                pending = cleanup_error
                raise
            primary.add_note('Research GUI control cleanup remains unconfirmed')
        finally:
            from research_control_transport import _close_serving_owners
            _close_serving_owners((writer,), pending)



def _write_serving_start_failure(destination, primary, stage, allowed):
    """Write one bounded DATA note in the previously validated owner root."""
    cursor = frame = code = None
    try:
        label = 'OTHER'
        for exception_type, name in ((ValueError, 'ValueError'), (TypeError, 'TypeError'),
                (RuntimeError, 'RuntimeError'), (OSError, 'OSError'), (PermissionError, 'PermissionError'),
                (FileNotFoundError, 'FileNotFoundError'), (TimeoutError, 'TimeoutError'), (EOFError, 'EOFError'),
                (BrokenPipeError, 'BrokenPipeError'), (ImportError, 'ImportError'),
                (ModuleNotFoundError, 'ModuleNotFoundError'), (AttributeError, 'AttributeError'),
                (KeyError, 'KeyError'), (IndexError, 'IndexError'), (AssertionError, 'AssertionError'),
                (MemoryError, 'MemoryError'), (OverflowError, 'OverflowError'),
                (RecursionError, 'RecursionError'), (KeyboardInterrupt, 'KeyboardInterrupt'), (SystemExit, 'SystemExit')):
            if type(primary) is exception_type:
                label = name
                break
        coordinates = []
        prefix = str(_SOURCE).replace('\\', '/') + '/'
        cursor = BaseException.__dict__['__traceback__'].__get__(primary, type(primary))
        for _ in range(16):
            if cursor is None or len(coordinates) == 8:
                break
            frame = cursor.tb_frame
            code = frame.f_code
            filename, function, line = code.co_filename, code.co_qualname, cursor.tb_lineno
            if (type(filename) is str and len(filename) <= 4096
                    and type(function) is str and 0 < len(function) <= 160
                    and all(c in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.<>' for c in function)
                    and type(line) is int and 0 < line <= 10000000):
                normalized = filename.replace('\\', '/')
                if normalized.startswith(prefix) and normalized[len(prefix):] in allowed:
                    coordinates.append(dict(file=normalized[len(prefix):], function=function, line=line))
            cursor = cursor.tb_next
        note = dict(kind='research_serving_first_spawn_failure_v1', schema_version=1,
            stage=stage, exception_class=label, coordinates=coordinates, truncated=cursor is not None,
            diagnostic_only=True, source_authority_verified=False, native_acceptance=False, financial_authority=False)
        raw = json.dumps(note, sort_keys=True, ensure_ascii=True, allow_nan=False).encode('utf-8')
        if len(raw) > 8192:
            raise ValueError('diagnostic metadata bound')
        with (destination / 'serving_first_spawn_failure_v1.json').open('xb') as output:
            output.write(raw)
    finally:
        cursor = frame = code = None
