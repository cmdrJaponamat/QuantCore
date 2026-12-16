"""Managed file identities and symlink-safe operations inside configured directories."""

import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path

from quantcore.storage.base import StorageError


@contextmanager
def managed_directory(root: Path, *, create: bool = False) -> Iterator[int]:
    # Open every directory component without following links.
    path = root.absolute()
    if ".." in path.parts:
        raise StorageError("Недопустимый путь управляемого каталога.")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    descriptor = os.open(path.anchor, flags)
    try:
        for component in path.parts[1:]:
            if create:
                try:
                    os.mkdir(component, 0o700, dir_fd=descriptor)
                except FileExistsError:
                    pass
            child = os.open(component, flags, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
        yield descriptor
    finally:
        os.close(descriptor)


def file_info(directory: int, name: str) -> os.stat_result:
    if name in ("", ".", "..") or "/" in name or "\\" in name:
        raise StorageError("Недопустимое имя управляемого файла.")
    result = os.stat(name, dir_fd=directory, follow_symlinks=False)
    if not stat.S_ISREG(result.st_mode):
        raise StorageError("Управляемый файл должен быть обычным файлом.")
    return result


def unlink_managed(
    directory: int, name: str, expected: tuple[int, int] | tuple[int, int, int] | None = None
) -> int | None:
    try:
        current = file_info(directory, name)
        actual = (current.st_dev, current.st_ino, current.st_mtime_ns)
        if expected is not None and actual[: len(expected)] != expected:
            raise StorageError("Идентичность управляемого файла изменилась.")
        os.unlink(name, dir_fd=directory)
        os.fsync(directory)
        return current.st_size
    except FileNotFoundError:
        return None


def root_identity(root: Path, directory: int) -> str:
    location = os.fstat(directory)
    return sha256(f"{root.absolute()}\n{location.st_dev}:{location.st_ino}".encode()).hexdigest()
