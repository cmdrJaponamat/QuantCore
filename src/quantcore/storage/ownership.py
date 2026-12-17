"""Shared process ownership for command-line writers."""

from collections.abc import Iterator
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from os import O_CREAT, O_NOFOLLOW, O_RDWR, close, open
from pathlib import Path

from quantcore.storage.base import StorageError


@contextmanager
def writer_lease(path: Path) -> Iterator[None]:
    path = path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    file = open(path.with_name(path.name + ".writer.lock"), O_CREAT | O_RDWR | O_NOFOLLOW, 0o600)
    try:
        try:
            flock(file, LOCK_EX | LOCK_NB)
        except BlockingIOError as error:
            raise StorageError("STORAGE_WRITER_BUSY") from error
        yield
    finally:
        close(file)
