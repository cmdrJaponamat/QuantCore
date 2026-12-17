"""Bounded discovery and stable reads confined to an explicitly chosen installation."""

import os
import stat
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated, BinaryIO

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from quantcore.connectors.wow_forever.contracts import SAVED_FILE, BridgeCode, BridgeError
from quantcore.settings_sources import LayeredSettings


class BridgeSettings(LayeredSettings):
    model_config = SettingsConfigDict(env_prefix="QUANTCORE_WOW_BRIDGE_", frozen=True)

    roots: tuple[Path, ...] = ()
    max_accounts: Annotated[int, Field(ge=1, le=512)] = 64
    max_bytes: Annotated[int, Field(ge=1024, le=8388608)] = 1048576
    max_nodes: Annotated[int, Field(ge=32, le=100000)] = 12000
    max_depth: Annotated[int, Field(ge=5, le=16)] = 8
    max_string_bytes: Annotated[int, Field(ge=32, le=4096)] = 256
    max_future_seconds: Annotated[int, Field(ge=0, le=3600)] = 120


def _absolute(path: Path) -> Path:
    if ".." in path.parts or path.anchor.startswith("\\\\"):
        raise BridgeError(BridgeCode.INVALID_PATH)
    return path.absolute()


def _checked(path: Path, *, directory: bool) -> None:
    for part in reversed((path, *path.parents)):
        info = part.lstat()
        if stat.S_ISLNK(info.st_mode) or (
            getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        ):
            raise BridgeError(BridgeCode.INVALID_PATH)
        if part != path or directory:
            if not stat.S_ISDIR(info.st_mode):
                raise BridgeError(BridgeCode.INVALID_PATH)
        elif not stat.S_ISREG(info.st_mode):
            raise BridgeError(BridgeCode.INVALID_PATH)


def installations(settings: BridgeSettings) -> tuple[Path, ...]:
    found = {}
    for value in settings.roots:
        root = _absolute(value)
        for candidate in (root, root / "_forever_"):
            if candidate.name.lower() != "_forever_":
                continue
            try:
                _checked(candidate / "Interface" / "AddOns", directory=True)
                _checked(candidate / "WTF" / "Account", directory=True)
            except FileNotFoundError:
                continue
            except OSError:
                raise BridgeError(BridgeCode.SOURCE_UNAVAILABLE) from None
            found[candidate] = None
    return tuple(found)


def find_exports(root: Path, settings: BridgeSettings) -> tuple[Path, ...]:
    root = _absolute(root)
    if root not in installations(settings):
        raise BridgeError(BridgeCode.INVALID_PATH)
    accounts = root / "WTF" / "Account"
    found = []
    try:
        _checked(accounts, directory=True)
        with os.scandir(accounts) as entries:
            for index, entry in enumerate(entries):
                if index >= settings.max_accounts:
                    raise BridgeError(BridgeCode.LIMIT_EXCEEDED)
                path = Path(entry.path) / "SavedVariables" / SAVED_FILE
                try:
                    _checked(path, directory=False)
                except (FileNotFoundError, BridgeError):
                    continue
                found.append(path)
    except OSError:
        raise BridgeError(BridgeCode.SOURCE_UNAVAILABLE) from None
    return tuple(sorted(found))


def _windows_check_handle(fd: int, path: Path) -> None:
    import ctypes
    import msvcrt
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    drive_type = kernel.GetDriveTypeW
    drive_type.argtypes = [wintypes.LPCWSTR]
    drive_type.restype = wintypes.UINT
    if drive_type(path.anchor) not in (2, 3):
        raise BridgeError(BridgeCode.INVALID_PATH)

    final_path = kernel.GetFinalPathNameByHandleW
    final_path.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
    final_path.restype = wintypes.DWORD
    buffer = ctypes.create_unicode_buffer(32768)
    length = final_path(msvcrt.get_osfhandle(fd), buffer, len(buffer), 0)
    prefix = "\\\\?\\"
    if not 0 < length < len(buffer) or Path(buffer.value.removeprefix(prefix)) != path:
        raise BridgeError(BridgeCode.INVALID_PATH)


def _posix_open(path: Path) -> int:
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    directory = os.open(path.anchor, flags)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, flags, dir_fd=directory)
            os.close(directory)
            directory = child
        return os.open(path.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
    finally:
        os.close(directory)


@contextmanager
def _open(path: Path):
    _checked(path, directory=False)
    if os.name == "posix":
        fd = _posix_open(path)
    elif os.name == "nt":
        fd = os.open(path, os.O_RDONLY | os.O_BINARY)
    else:
        raise BridgeError(BridgeCode.INVALID_PATH)
    with os.fdopen(fd, "rb") as handle:
        if os.name == "nt":
            _windows_check_handle(handle.fileno(), path)
        yield handle


def _signature(file: BinaryIO) -> tuple[int, ...]:
    metadata = os.fstat(file.fileno())
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
        raise BridgeError(BridgeCode.INVALID_PATH)
    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
    )


def read_export(root: Path, path: Path, settings: BridgeSettings) -> bytes:
    root = _absolute(root)
    path = _absolute(path)
    if root not in installations(settings) or not path.is_relative_to(root):
        raise BridgeError(BridgeCode.INVALID_PATH)
    parts = path.relative_to(root).parts
    if (
        len(parts) != 5
        or parts[:2] != ("WTF", "Account")
        or parts[3:] != ("SavedVariables", SAVED_FILE)
    ):
        raise BridgeError(BridgeCode.INVALID_PATH)
    try:
        with _open(path) as file:
            before = _signature(file)
            if before[2] > settings.max_bytes:
                raise BridgeError(BridgeCode.LIMIT_EXCEEDED)
            data = file.read(settings.max_bytes + 1)
            if len(data) > settings.max_bytes:
                raise BridgeError(BridgeCode.LIMIT_EXCEEDED)
            if len(data) != before[2] or before != _signature(file):
                raise BridgeError(BridgeCode.RETRY_SNAPSHOT)
        with _open(path) as current:
            if before != _signature(current):
                raise BridgeError(BridgeCode.RETRY_SNAPSHOT)
    except FileNotFoundError:
        raise BridgeError(BridgeCode.RETRY_SNAPSHOT) from None
    except OSError:
        raise BridgeError(BridgeCode.SOURCE_UNAVAILABLE) from None
    return data
