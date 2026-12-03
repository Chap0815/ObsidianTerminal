"""Process-local path configuration for an isolated research runtime.

This configures path names only; it grants no authority and starts no runtime.
Legacy relative I/O needs a dedicated child cwd; this API never calls chdir.
"""
from __future__ import annotations
from dataclasses import dataclass
import os
from pathlib import Path
import stat
import sys
import threading


@dataclass(frozen=True, slots=True)
class ResearchRuntimePaths:
    source_root: Path
    runtime_root: Path
    pid: int
    root_identity: tuple[int, int]


_ACTIVE: ResearchRuntimePaths | None = None
_BLOCKED_PREFIXES = ("core", "bots", "config", "bot_utils", "trading", "launcher")


def _late_import_present() -> bool:
    names = tuple(sys.modules)
    return any(name == prefix or name.startswith(prefix + ".")
               for name in names if isinstance(name, str)
               for prefix in _BLOCKED_PREFIXES)


def _resolve_without_reparse(path: Path) -> Path:
    if os.name == "nt" and path.drive.startswith("\\\\"):
        raise ValueError("runtime root must use a local drive")
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError("runtime root must be absolute and contain no '..'")
    for item in reversed((path, *path.parents)):
        try:
            info = item.lstat()
        except OSError as exc:
            raise ValueError("runtime root and its ancestors must exist") from exc
        attrs = getattr(info, "st_file_attributes", 0)
        reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
        if stat.S_ISLNK(info.st_mode) or attrs & reparse:
            raise ValueError("runtime root and its ancestors must not be reparse points")
    return path.resolve(strict=True)


def _validate_runtime_root(
    root: str | os.PathLike[str], source_root: Path,
) -> tuple[Path, tuple[int, int]]:
    try:
        path = Path(root)
        runtime = _resolve_without_reparse(path)
        source = source_root.resolve(strict=True)
        if not runtime.is_dir():
            raise ValueError("runtime root must be an existing directory")
        if source == runtime or source in runtime.parents or runtime in source.parents:
            raise ValueError("runtime root and source root must be disjoint")
        with os.scandir(runtime) as entries:
            if next(entries, None) is not None:
                raise ValueError("runtime root must be empty")
        info = runtime.lstat()
        attrs = getattr(info, "st_file_attributes", 0)
        reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
        if not stat.S_ISDIR(info.st_mode) or attrs & reparse:
            raise ValueError("runtime root must remain a real directory")
        return runtime, (info.st_dev, info.st_ino)
    except (TypeError, OSError) as exc:
        raise ValueError("invalid runtime root") from exc


def _require_main_and_quiet() -> None:
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError("configuration is main-thread only")
    if any(thread is not threading.main_thread() for thread in threading.enumerate()):
        raise RuntimeError("configuration requires no other live Python threads")


def configure_isolated_research_runtime(
    root: str | os.PathLike[str],
) -> ResearchRuntimePaths:
    """Configure process-local paths once; this grants no runtime authority."""
    global _ACTIVE
    _require_main_and_quiet()
    if _ACTIVE is not None:
        raise RuntimeError("research runtime was already configured in this process")
    if _late_import_present():
        raise RuntimeError("configure research runtime before core/application imports")
    source = Path(__file__).resolve().parent
    runtime, identity = _validate_runtime_root(root, source)
    _require_main_and_quiet()
    if _late_import_present():
        raise RuntimeError("application import occurred during runtime path validation")
    _ACTIVE = ResearchRuntimePaths(source, runtime, os.getpid(), identity)
    return _ACTIVE


def research_runtime_paths(
    source_root: str | os.PathLike[str],
) -> ResearchRuntimePaths | None:
    """Return a matching path record only; it conveys no authority."""
    record = _ACTIVE
    if record is None:
        return None
    if record.pid != os.getpid():
        raise RuntimeError("research runtime record belongs to another process")
    try:
        source = Path(source_root).resolve(strict=True)
    except (TypeError, OSError) as exc:
        raise ValueError("invalid source root") from exc
    if source != record.source_root:
        raise ValueError("source root does not match configured research runtime")
    try:
        runtime = _resolve_without_reparse(record.runtime_root)
        info = runtime.lstat()
    except (ValueError, OSError) as exc:
        raise RuntimeError("configured runtime root is no longer trusted") from exc
    attrs = getattr(info, "st_file_attributes", 0)
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    if (runtime != record.runtime_root or not stat.S_ISDIR(info.st_mode)
            or attrs & reparse or (info.st_dev, info.st_ino) != record.root_identity):
        raise RuntimeError("configured runtime root identity changed")
    return record
