"""Logical file identities and explicit native I/O paths.

Windows extended paths are an internal I/O representation, never a dataset
identity or a URI. These checks reject existing links/reparse points; they do
not make filesystem access atomic against concurrent namespace replacement.
"""
from __future__ import annotations

import os
import re
from pathlib import Path, PureWindowsPath
import stat
from urllib.parse import quote

_MAX_RAW_CHARS = 65_536
_MAX_WINDOWS_UNITS = 32_767
_EXTENDED = '\\\\?\\'
_EXTENDED_UNC = '\\\\?\\UNC\\'
_REPARSE = getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0x400)
_WINDOWS_INVALID_COMPONENT = re.compile(r'[\x00-\x1f<>:"|?*\ud800-\udfff]')


def _text(value, label):
    try:
        raw = os.fspath(value)
    except TypeError as error:
        raise ValueError(f'{label} must be a file path') from error
    if (type(raw) is not str or not raw or len(raw) > _MAX_RAW_CHARS or '\0' in raw):
        raise ValueError(f'{label} must be a bounded nonempty text file path')
    expanded = os.path.expanduser(raw)
    if not expanded or len(expanded) > _MAX_RAW_CHARS or '\0' in expanded:
        raise ValueError(f'{label} expands to an unsupported file path')
    return expanded


def _windows_component(part, label):
    if part in ('.', '..'):
        return
    if (not part or len(part) > 255 or part[-1] in ' .'
            or _WINDOWS_INVALID_COMPONENT.search(part)
            or PureWindowsPath(part).is_reserved()
            or (not part.isascii() and len(part.encode('utf-16-le')) > 255 * 2)):
        raise ValueError(f'{label} contains an unsupported Windows file component')


def _windows_parts(raw, label):
    raw = raw.replace('/', '\\')
    if raw[:8].upper() == _EXTENDED_UNC:
        raw = '\\\\' + raw[8:]
    elif raw.startswith(_EXTENDED):
        remainder = raw[4:]
        if (len(remainder) < 3 or remainder[0] not in
                'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ'
                or remainder[1:3] != ':\\'):
            raise ValueError(f'{label} uses an unsupported device namespace')
        raw = remainder
    if raw.startswith(('\\\\.\\', '\\??\\', '\\\\??\\', _EXTENDED)):
        raise ValueError(f'{label} uses an unsupported device namespace')
    pure = PureWindowsPath(raw)
    if pure.drive and not pure.root:
        raise ValueError(f'{label} must not use a drive-relative path')
    if pure.root and not pure.drive:
        raise ValueError(f'{label} must not use a current-drive rooted path')
    if not pure.is_absolute():
        # getcwd supplies an absolute location, not a per-drive working dir.
        current = os.getcwd().replace('/', '\\')
        if current.startswith(_EXTENDED):
            current_anchor, current_parts = _windows_parts(current, label)
            current = str(PureWindowsPath(current_anchor, *current_parts))
        pure = PureWindowsPath(current) / pure
    anchor = pure.anchor
    if not pure.is_absolute():
        raise ValueError(f'{label} must identify an absolute filesystem path')
    if pure.drive.startswith('\\\\'):
        share_parts = pure.drive[2:].split('\\')
        if len(share_parts) != 2:
            raise ValueError(f'{label} must identify a complete UNC share')
        for part in share_parts:
            if part in ('.', '..'):
                raise ValueError(f'{label} must identify a complete UNC share')
            _windows_component(part, label)
    elif (len(pure.drive) != 2 or pure.drive[1] != ':'
            or pure.drive[0] not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ'):
        raise ValueError(f'{label} uses an unsupported Windows namespace')
    parts = tuple(pure.parts[1:])
    for part in parts:
        _windows_component(part, label)
    return anchor, parts


def _parts(value, label):
    raw = _text(value, label)
    if os.name == 'nt':
        return _windows_parts(raw, label)
    path = Path(raw)
    if not path.is_absolute():
        path = Path.cwd() / path
    return path.anchor, tuple(path.parts[1:])


def logical_path(value, *, label):
    """Return a prefix-free absolute identity without following links.

    Parent traversal is deliberately not erased here. Use checked_path on the
    original input when safe existing ``..`` paths must be supported.
    """
    anchor, parts = _parts(value, label)
    if '..' in parts:
        raise ValueError(f'{label} parent traversal requires checked_path')
    result = Path(anchor).joinpath(*parts)
    if os.name == 'nt':
        _windows_native(result, label)
    return result


def _windows_native(logical, label):
    text = str(logical)
    native = (_EXTENDED_UNC + text[2:] if text.startswith('\\\\') else _EXTENDED + text)
    units = len(native.encode('utf-16-le', 'surrogatepass')) // 2 + 1
    if units > _MAX_WINDOWS_UNITS:
        raise ValueError(f'{label} exceeds the Windows extended file path bound')
    return Path(native)


def io_path(value, *, keep_short=False):
    """Use the internal extended file namespace only on Windows."""
    if os.name != 'nt':
        return Path(value)
    if keep_short:
        path = Path(value)
        # Leave headroom for Win32 directory creation and SQLite sidecars.
        if len(str(path).encode('utf-16-le', 'surrogatepass')) < 248 * 2:
            return path
    return _windows_native(logical_path(value, label='I/O path'), 'I/O path')


def is_linklike_metadata(info):
    """Classify an existing lstat sample without another filesystem probe."""
    return (stat.S_ISLNK(info.st_mode)
            or bool(getattr(info, 'st_file_attributes', 0) & _REPARSE))


def is_linklike(value):
    """Missing paths are not links; other stat failures remain visible."""
    try:
        info = io_path(value).lstat()
    except FileNotFoundError:
        return False
    return is_linklike_metadata(info)


def checked_path(value, *, label):
    """Check original prefixes before normalizing parent traversal.

    For ``real/link/../target``, ``real/link`` is checked before it could be
    erased. Existing prefixes, including the final one, must be link-free.
    Missing tails are allowed for explicit subsequent creation.
    """
    anchor, parts = _parts(value, label)
    current = Path(anchor)
    if is_linklike(current):
        raise ValueError(f'{label} must not contain links or reparse points')
    for part in parts:
        current = current.parent if part == '..' else current / part
        if is_linklike(current):
            raise ValueError(f'{label} must not contain links or reparse points')
    # Already inspected every prefix in the original traversal, including
    # components removed by '..'. There is no resolve()/target substitution.
    return logical_path(current, label=label)


def sqlite_file_uri(value, *, mode='ro'):
    """Build an escaped local SQLite URI with normal Windows locking.

    Windows uses its explicit long-path VFS. Network-share database admission
    is outside this contract; no no-lock or immutable-mode shortcut is used.
    """
    if type(mode) is not str or mode not in ('ro', 'rw', 'rwc'):
        raise ValueError('unsupported SQLite file access mode')
    anchor, _parts_ignored = _parts(value, 'SQLite file')
    if os.name == 'nt' and anchor.startswith('\\\\'):
        raise ValueError('UNC SQLite databases are not supported by this path contract')
    path = checked_path(value, label='SQLite file')
    if os.name == 'nt':
        # Escape the WHOLE native filename, including its namespace '?'. A
        # normal C:/ URI plus longpath VFS still hits Win32 MAX_PATH on some
        # supported runtimes. Encoded backslashes stay inside the URI path;
        # there is no authority and no unescaped namespace query delimiter.
        return ('file:' + quote(str(io_path(path)), safe='')
                + '?mode=' + mode + '&vfs=win32-longpath')
    return path.as_uri() + '?mode=' + mode
