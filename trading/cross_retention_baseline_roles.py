"""Derive CROSS role fingerprints from a frozen manifest and source archive."""

import ast
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import sys
from types import CodeType, FunctionType
from zipfile import ZipFile

from trading import loaded_code_identity
from trading.futures_sim_entry_build import _source_roles
from trading.file_paths import io_path


# _bind_manifest_groups fingerprints the underlying function for every role.
_ROLE_SOURCES = {
    "open_trade": ("core.cross_bot", "CrossBot._open_leg"),
    "cross_score": ("core.cross_bot", "CrossBot._score_cross_entry_quality"),
    "cross_book": ("core.cross_bot", "CrossBot._cross_entry_book"),
    "base_depth": ("core.cross_bot", "CrossBot._cross_sim_base_depth"),
    "candidate_emit": ("trading.expectancy_telemetry", "emit_expectancy_candidate"),
    "candidate_commit": ("core.database", "save_expectancy_candidate"),
    "prefill": ("trading.expectancy_telemetry", "capture_prefill_feature_observation"),
    "state_tca_finalize": ("core.futures_bot", "FuturesBot._finalize_simulated_entry_tca"),
    "tca_capture": ("trading.candidate_microstructure", "capture_simulated_entry_tca"),
    "tca_commit": ("core.database", "persist_simulated_entry_tca_bundle"),
    "cross_close": ("core.cross_bot", "CrossBot._close_leg_inner"),
    "book_clock": ("core.cross_bot", "CrossBot._cross_sim_book_receipt"),
    "exit_origin": ("trading.cross_sim_exit_depth", "publish_exit_depth"),
    "trade_commit": ("core.database", "save_trade_db"),
}
_CODEC_PATH = "trading/loaded_code_identity.py"


def _member(archive, records, name):
    info = archive.getinfo(name)
    record = records[name]
    if not 0 < info.file_size == record["bytes"] <= 2 * 1024 * 1024:
        raise ValueError("frozen CROSS role source has invalid size")
    raw = archive.read(info)
    if len(raw) != info.file_size or sha256(raw).hexdigest() != record["sha256"]:
        raise ValueError("frozen CROSS role source differs from its manifest")
    return raw


def _function_code(module_code, qualname):
    cursor = module_code
    current = []
    for name in qualname.split("."):
        current.append(name)
        expected = ".".join(current)
        matches = [value for value in cursor.co_consts
                   if type(value) is CodeType and value.co_qualname == expected]
        if len(matches) != 1:
            raise ValueError("frozen CROSS role has no unique source definition")
        cursor = matches[0]
    return cursor


def _registered_bytes(path, digest, limit):
    with io_path(path).open("rb") as stream:
        raw = stream.read(limit + 1)
    if not 0 < len(raw) <= limit or sha256(raw).hexdigest() != digest:
        raise ValueError("frozen CROSS baseline bytes differ from the registration")
    return raw


def frozen_cross_baseline_roles(manifest_path, archive_path, *, baseline, require_legacy_schedule=False):
    """Compile declared source members as data. Never import the archived modules."""
    if sys.version_info[:3] != (3, 12, 10) or sys.flags.optimize:
        raise ValueError("CROSS role fingerprints require unoptimized Python 3.12.10")
    manifest = json.loads(_registered_bytes(manifest_path, baseline["deploy_manifest_sha256"], 262144))
    archive_bytes = _registered_bytes(archive_path, baseline["source_bundle_sha256"], 64 * 1024 * 1024)
    records = {row["path"]: row for row in manifest["files"]}
    if (manifest["build_id"] != baseline["deploy_build_id"]
            or len(records) != len(manifest["files"]) or len(records) != manifest["file_count"]):
        raise ValueError("ambiguous frozen CROSS manifest")
    with ZipFile(BytesIO(archive_bytes)) as archive:
        if len(archive.NameToInfo) != len(archive.filelist):
            raise ValueError("ambiguous frozen CROSS archive")
        if require_legacy_schedule:
            for source in ("core/database.py", "trading/cross_sim_slot_time.py"):
                if b"sim_cross_slot_schedule" in _member(archive, records, source):
                    raise ValueError("frozen CROSS baseline source already provides native slot schedules")
        codec = _member(archive, records, _CODEC_PATH)
        if codec != Path(loaded_code_identity.__file__).read_bytes():
            raise ValueError("running CROSS role codec differs from the frozen source")
        modules, roles = {}, {}
        for role, (module, qualname) in _ROLE_SOURCES.items():
            if module not in modules:
                relative = module.replace(".", "/") + ".py"
                modules[module] = _source_roles(_member(archive, records, relative), relative)
            compiled, signatures = modules[module]
            code = _function_code(compiled, qualname)
            signature = signatures[(code.co_firstlineno, code.co_name)]
            defaults = tuple(ast.literal_eval(value) for value in signature.defaults) or None
            function = FunctionType(code, {"__name__": module}, argdefs=defaults)
            function.__kwdefaults__ = {
                name.arg: ast.literal_eval(value)
                for name, value in zip(signature.kwonlyargs, signature.kw_defaults, strict=True)
                if value is not None
            } or None
            roles[role] = loaded_code_identity.freeze_function(function).sha256
    return roles
