"""Bind selected loaded FUTURES SIM entry roles to a deployment manifest at startup."""

import ast
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import sys
from types import CodeType, MethodType


ENTRY_ROLE_NAMES = frozenset(("open_trade", "candidate_emit", "candidate_commit", "prefill",
                             "state_tca_finalize", "tca_capture", "tca_commit"))
CROSS_ENTRY_ROLE_NAMES = ENTRY_ROLE_NAMES | {"cross_score", "cross_book", "base_depth"}
_MANIFEST_LIMIT = 256 * 1024
_SOURCE_LIMIT = 2 * 1024 * 1024
_PUBLICATION_CHAINS = {
    "candidate_commit": ("candidate_commit", "candidate_emit", "open_trade"),
    "prefill": ("prefill", "open_trade"),
    "tca_commit": ("tca_commit", "tca_capture", "state_tca_finalize", "open_trade"),
}


def _entry_targets(owner):
    from core import database
    from trading import candidate_microstructure, expectancy_telemetry

    return (("open_trade", owner, "_try_open_trade"),
            ("candidate_emit", expectancy_telemetry, "emit_expectancy_candidate"),
            ("candidate_commit", database, "save_expectancy_candidate"),
            ("prefill", expectancy_telemetry, "capture_prefill_feature_observation"),
            ("state_tca_finalize", owner, "_finalize_simulated_entry_tca"),
            ("tca_capture", candidate_microstructure, "capture_simulated_entry_tca"),
            ("tca_commit", database, "persist_simulated_entry_tca_bundle"))


def cross_entry_targets(owner):
    return (("open_trade", owner, "_open_leg"),
            ("cross_score", owner, "_score_cross_entry_quality"),
            ("cross_book", owner, "_cross_entry_book"),
            ("base_depth", owner, "_cross_sim_base_depth"),
            *_entry_targets(owner)[1:])


def bind_cross_sim_builds(owner, root, build_info, *, include_partial=False):
    """Compile each manifest source once. Each evidence boundary checks its own roles."""
    from core import database

    if owner.BOT_NAME != "CROSS" or owner.simulation is not True:
        return (None,) * (4 if include_partial else 3)
    try:
        from trading.cross_sim_exit_depth import exit_targets, partial_exit_targets

        exits = exit_targets(owner)
        partial = partial_exit_targets(owner) if include_partial else ()
    except Exception:
        # This optional observer has no role in entry or in the financial insert.
        exits = partial = ()
    booking = (("cross_close", owner, "_close_leg_inner"),
               ("trade_commit", database, "save_trade_db"))
    groups = (cross_entry_targets(owner), exits, booking)
    if include_partial:
        groups += (partial,)
    return _bind_manifest_groups(root, build_info, groups)


def _function(container, name):
    target = getattr(container, name, None)
    return target.__func__ if isinstance(target, MethodType) and target.__self__ is container else target


def _bounded_bytes(path, maximum):
    from tools.update_deploy_manifest import _absolute_without_links

    path = _absolute_without_links(path, label="FUTURES SIM entry build source")
    expected = path.stat(follow_symlinks=False)
    if (not stat.S_ISREG(expected.st_mode) or not 0 < expected.st_size <= maximum
            or getattr(expected, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise ValueError("bounded regular FUTURES SIM source required")
    with path.open("rb") as stream:
        opened = os.fstat(stream.fileno())
        if (opened.st_dev, opened.st_ino, opened.st_size) != (expected.st_dev, expected.st_ino, expected.st_size):
            raise ValueError("FUTURES SIM entry build source changed during open")
        raw = stream.read(maximum + 1)
    if len(raw) != expected.st_size:
        raise ValueError("FUTURES SIM entry build source changed during read")
    return raw


def _source_matches_code(module_code, loaded_code):
    if module_code.co_qualname == loaded_code.co_qualname and module_code == loaded_code:
        return True
    return any(_source_matches_code(code, loaded_code) for code in module_code.co_consts if isinstance(code, CodeType))


def _same_literal(expected, actual):
    if type(expected) is not type(actual):
        return False
    if type(expected) is tuple:
        return len(expected) == len(actual) and all(_same_literal(a, b) for a, b in zip(expected, actual))
    return type(expected) in (str, int, float, bool, type(None)) and expected == actual


def _source_roles(source, filename):
    parsed = ast.parse(source, filename=filename)
    signatures = {
        (min([node.lineno, *(item.lineno for item in node.decorator_list)]), node.name): node.args
        for node in ast.walk(parsed) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    return compile(parsed, filename, "exec", dont_inherit=True), signatures


def _source_matches_defaults(signature, defaults, keywords):
    positional = tuple(ast.literal_eval(value) for value in signature.defaults) or None
    keyword = {name.arg: ast.literal_eval(value)
               for name, value in zip(signature.kwonlyargs, signature.kw_defaults) if value is not None}
    return (_same_literal(positional, defaults) and keyword.keys() == dict(keywords).keys()
            and all(_same_literal(keyword[name], value) for name, value in keywords))


@dataclass(frozen=True, slots=True)
class _Role:
    name: str
    container: object
    attribute: str
    function: object
    code: CodeType
    defaults: tuple | None
    keyword_defaults: tuple
    fingerprint: str

    def matches_frame(self, frame):
        return frame.f_code is self.code and frame.f_globals is self.function.__globals__

    def is_current(self):
        current = _function(self.container, self.attribute)
        if current is not self.function or current.__code__ is not self.code or current.__defaults__ is not self.defaults:
            return False
        keywords = current.__kwdefaults__ or {}
        return (len(keywords) == len(self.keyword_defaults)
                and all(key in keywords and keywords[key] is value for key, value in self.keyword_defaults))


@dataclass(frozen=True, slots=True)
class _EntryBuild:
    build_id: str
    manifest_sha256: str
    roles: tuple[_Role, ...]

    def describe(self, roles):
        return dict(deploy_build_id=self.build_id, deploy_manifest_sha256=self.manifest_sha256,
                    loaded_roles={item.name: item.fingerprint for item in roles})

    def observe(self, owner, frame, role_name):
        role = next((item for item in self.roles if item.name == role_name), None)
        if (role is None or role.container is not owner or frame.f_locals.get("self") is not owner
                or not role.matches_frame(frame) or not all(item.is_current() for item in self.roles)):
            return None
        return self.describe(self.roles)


def bind_futures_sim_entry_build(owner, project_root, build_info):
    """Return a startup pin when each loaded role matches the published source bytes."""
    if owner.BOT_NAME != "FUTURES" or owner.simulation is not True:
        return None
    return _bind_manifest_roles(project_root, build_info, _entry_targets(owner))


def _bind_manifest_roles(project_root, build_info, targets):
    return _bind_manifest_groups(project_root, build_info, (targets,))[0]


def _bind_manifest_groups(project_root, build_info, groups):
    """One manifest snapshot, with independent validation for each caller chain."""
    from tools.update_deploy_manifest import _manifest_build_id
    from trading.loaded_code_identity import LoadedCodeIdentityUnavailable, freeze_function

    missing = (None,) * len(groups)
    if build_info.get("source") != "DEPLOY_MANIFEST.json":
        return missing
    root = Path(project_root)
    try:
        raw = _bounded_bytes(root / "DEPLOY_MANIFEST.json", _MANIFEST_LIMIT)
        manifest = json.loads(raw)
        files = manifest["files"]
        records = {row["path"]: row for row in files}
        build_id = manifest["build_id"]
        if (len(records) != len(files) or len(records) != manifest["file_count"]
                or build_id != build_info["build_id"] or build_id != _manifest_build_id(files)):
            return missing
    except (AttributeError, KeyError, OSError, TypeError, ValueError, RecursionError, OverflowError):
        return missing
    manifest_digest = sha256(raw).hexdigest()
    sources = {}

    def bind(targets):
        roles = []
        for name, container, attribute in targets:
            function = _function(container, attribute)
            relative = function.__module__.replace(".", "/") + ".py"
            if re.fullmatch(r"(?:core|trading|launcher/core|bot_utils)/[a-z_]+\.py", relative) is None:
                return None
            code = function.__code__
            if relative not in sources:
                source = _bounded_bytes(root / relative, _SOURCE_LIMIT)
                record = records[relative]
                if record["bytes"] != len(source) or record["sha256"] != sha256(source).hexdigest():
                    return None
                sources[relative] = _source_roles(source, code.co_filename)
            module_code, signatures = sources[relative]
            defaults = function.__defaults__
            keywords = tuple((function.__kwdefaults__ or {}).items())
            signature = signatures.get((code.co_firstlineno, code.co_name))
            if (signature is None or not _source_matches_code(module_code, code)
                    or not _source_matches_defaults(signature, defaults, keywords)):
                return None
            roles.append(_Role(name, container, attribute, function, code, defaults, keywords,
                               freeze_function(function).sha256))
        if not all(role.is_current() for role in roles):
            return None
        return _EntryBuild(build_id, manifest_digest, tuple(roles))

    pins = []
    for targets in groups:
        try:
            pins.append(bind(targets) if targets else None)
        except (AttributeError, KeyError, OSError, SyntaxError, TypeError, ValueError,
                LoadedCodeIdentityUnavailable, RecursionError, OverflowError):
            pins.append(None)
    return tuple(pins)


def _entry_pin(owner):
    if getattr(owner, "BOT_NAME", None) == "CROSS":
        return getattr(owner, "_cross_sim_entry_build", None) if owner.simulation is True else None
    return getattr(owner, "_futures_sim_entry_build", None)


def observe_futures_sim_entry_build(owner, role):
    """Read the startup pin at an original role without source I/O or rehashing."""
    try:
        pin = _entry_pin(owner)
        if type(pin) is not _EntryBuild:
            return None
        return pin.observe(owner, sys._getframe(1), role)
    except Exception:
        return None


def verify_futures_sim_entry_publication(entry_id, expected, boundary):
    """Accept build metadata only on the original synchronous publication chain."""
    chain = _PUBLICATION_CHAINS[boundary]
    sites = []
    frame = sys._getframe(1)
    for role_name in chain:
        if frame is None:
            return False
        sites.append((role_name, frame))
        frame = frame.f_back
    origin = sites[-1][1]
    owner = origin.f_locals.get("self")
    pin = _entry_pin(owner)
    if (type(pin) is not _EntryBuild or origin.f_locals.get("entry_id") != entry_id
            or pin.observe(owner, origin, "open_trade") != expected):
        return False
    roles = {item.name: item for item in pin.roles}
    return all(roles[role_name].matches_frame(site) for role_name, site in sites)
