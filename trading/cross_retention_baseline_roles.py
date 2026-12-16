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
from trading.cross_sim_slot_ranking import _RANK_SIGNAL_ROLES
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
_RANK_CODEC_PATH = "trading/cross_sim_slot_ranking.py"
_RANK_ROLE_SOURCES = {
    "cross_rebalance": ("core.cross_bot", "CrossBot._rebalance_tick"),
    "market_target_call": ("trading.original_cross_runtime_capture", "invoke_original_cross_market_derive"),
    **{name: ("trading.xsec_signal", name) for name in _RANK_SIGNAL_ROLES},
}
_OBSERVER_ROLE_SOURCES = {
    **{name: source for name, source in _RANK_ROLE_SOURCES.items()
       if name not in ("retention_buffer3_book", "select_retained_ranked_symbols")},
    "native_rank_capture": ("trading.cross_sim_slot_ranking", "remember_original_slot_rank"),
    "native_commit": ("trading.cross_rebalance_journal", "finish"),
}
_BOUNDARY_OBSERVER_ROLE_SOURCES = {
    "cross_rebalance": ("core.cross_bot", "CrossBot._rebalance_tick"),
    "universe": ("core.cross_bot", "CrossBot._fetch_universe_prices"),
    "universe_call": ("trading.original_cross_runtime_capture", "invoke_original_cross_universe"),
    "sdk_call": ("trading.original_cross_runtime_capture", "invoke_original_cross_market_sdk"),
    "parse_call": ("trading.original_cross_runtime_capture", "invoke_original_cross_market_parse"),
    "candle_parser": ("trading.safe_numeric", "parse_ohlcv_closes"),
    "native_commit": ("trading.cross_rebalance_journal", "finish"),
}
_FUNDING_OBSERVER_ROLE_SOURCES = {
    "cross_close": _ROLE_SOURCES["cross_close"],
    "trade_commit": _ROLE_SOURCES["trade_commit"],
    "fragment_funding": ("bot_utils.futures_funding", "sim_fragment_funding"),
    "estimate_funding": ("bot_utils.futures_funding", "estimate_funding_paid"),
    "verified_schedule": ("bot_utils.futures_funding", "_verified_funding_schedule"),
    "count_settlements": ("bot_utils.futures_funding", "count_funding_settlements"),
    "public_funding": ("config.exchange_config", "safe_fetch_funding_rate"),
}
_MARKED_BOOKING_ROLE_SOURCES = {
    "cross_partial_close": ("trading.futures_partial_exit_policy", "execute_futures_partial_tp"),
    "partial_depth": ("trading.cross_sim_exit_depth", "observe_partial_exit_depth"),
    "bounded_depth": ("core.cross_bot", "CrossBot._cross_sim_shutdown_book"),
    "cross_partial_recovery": ("core.futures_bot_exits", "FuturesExitsMixin._retry_pending_partial_accounting"),
    "launcher_close": ("launcher.core.positions", "_direct_close_remaining_futures"),
}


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
    return _frozen_cross_roles(manifest_path, archive_path, build=baseline,
                               require_legacy_schedule=require_legacy_schedule, include_rank=False)[0]


def frozen_cross_execution_profiles(manifest_path, archive_path, *, build, require_legacy_schedule=False):
    """Derive execution and native rank profiles from one registered archive."""
    return _frozen_cross_roles(manifest_path, archive_path, build=build,
                               require_legacy_schedule=require_legacy_schedule, include_rank=True)


def frozen_cross_observer_rank_roles(manifest_path, archive_path, *, build):
    """Derive the distinct legacy observer profile from the unmodified baseline archive."""
    return _frozen_cross_roles(manifest_path, archive_path, build=build,
                               require_legacy_schedule=True, include_rank=True,
                               observer_sources=_OBSERVER_ROLE_SOURCES)[1]


def frozen_cross_observer_boundary_roles(manifest_path, archive_path, *, build):
    """Recover the archived market and journal roles used by the boundary observer."""
    return _frozen_cross_roles(manifest_path, archive_path, build=build, require_legacy_schedule=True,
                               include_rank=False, observer_sources=_BOUNDARY_OBSERVER_ROLE_SOURCES)[1]


def frozen_cross_observer_funding_roles(manifest_path, archive_path, *, build):
    """Recover the original terminal funding observer's archived fingerprints."""
    return _frozen_cross_roles(manifest_path, archive_path, build=build, require_legacy_schedule=True,
                               include_rank=False, observer_sources=_FUNDING_OBSERVER_ROLE_SOURCES)[1]


def _funding_interval_default(raw, node):
    if not isinstance(node, ast.Name) or node.id != "_FUNDING_SETTLEMENT_SEC":
        return ast.literal_eval(node)
    assignments = [line.value for line in ast.parse(raw).body if isinstance(line, ast.Assign)
                   and any(isinstance(target, ast.Name) and target.id == node.id for target in line.targets)]
    value, = assignments
    if (not isinstance(value, ast.BinOp) or not isinstance(value.op, ast.Mult)
            or ast.literal_eval(value.left) != 8 or ast.literal_eval(value.right) != 3600):
        raise ValueError("unexpected archived CROSS funding interval default")
    return 8 * 3600


def _frozen_cross_roles(manifest_path, archive_path, *, build, require_legacy_schedule, include_rank, observer_sources=None):
    if sys.version_info[:3] != (3, 12, 10) or sys.flags.optimize:
        raise ValueError("CROSS role fingerprints require unoptimized Python 3.12.10")
    manifest = json.loads(_registered_bytes(manifest_path, build["deploy_manifest_sha256"], 262144))
    archive_bytes = _registered_bytes(archive_path, build["source_bundle_sha256"], 64 * 1024 * 1024)
    records = {row["path"]: row for row in manifest["files"]}
    if (manifest["build_id"] != build["deploy_build_id"]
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
        native_rank = False
        if include_rank and _RANK_CODEC_PATH in records:
            rank_codec = ast.parse(_member(archive, records, _RANK_CODEC_PATH))
            native_rank = any(isinstance(item, ast.FunctionDef) and item.name == "bind_cross_rank_build" for item in rank_codec.body)
        if observer_sources is _OBSERVER_ROLE_SOURCES and (native_rank or _RANK_CODEC_PATH not in records):
            raise ValueError("frozen CROSS rank observer requires an archived legacy ranking producer")
        evidence_sources = observer_sources or (_RANK_ROLE_SOURCES if native_rank else {})
        execution_sources = _ROLE_SOURCES | (_MARKED_BOOKING_ROLE_SOURCES if native_rank else {})
        for role, (module, qualname) in (execution_sources | evidence_sources).items():
            if module not in modules:
                relative = module.replace(".", "/") + ".py"
                modules[module] = _source_roles(_member(archive, records, relative), relative)
            compiled, signatures = modules[module]
            code = _function_code(compiled, qualname)
            signature = signatures[(code.co_firstlineno, code.co_name)]
            defaults = tuple(ast.literal_eval(value) for value in signature.defaults) or None
            function = FunctionType(code, {"__name__": module}, argdefs=defaults)
            function.__kwdefaults__ = {
                name.arg: (_funding_interval_default(_member(archive, records, "bot_utils/futures_funding.py"), value)
                           if role == "count_settlements" and name.arg == "interval_sec" else ast.literal_eval(value))
                for name, value in zip(signature.kwonlyargs, signature.kw_defaults, strict=True)
                if value is not None
            } or None
            roles[role] = loaded_code_identity.freeze_function(function).sha256
    return ({role: roles[role] for role in execution_sources},
            {role: roles[role] for role in evidence_sources} if evidence_sources else None)
