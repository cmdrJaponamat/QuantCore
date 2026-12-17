"""Atomic, metadata-only backfill checkpoints in a local directory."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from tempfile import NamedTemporaryFile

from pydantic import TypeAdapter, ValidationError

from quantcore.backfill.models import BackfillCheckpoint, JobId
from quantcore.storage.base import StorageError
from quantcore.storage.managed import file_info, managed_directory, unlink_managed

_JOB_ID = TypeAdapter(JobId)


class CheckpointStore:
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    @contextmanager
    def locked(self, job_id: str) -> Iterator[int]:
        job_id = _JOB_ID.validate_python(job_id)
        try:
            with managed_directory(self.directory, create=True) as directory:
                with os.fdopen(
                    os.open(
                        f"{job_id}.lock",
                        os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW,
                        0o600,
                        dir_fd=directory,
                    ),
                    "rb",
                ) as lock:
                    flock(lock.fileno(), LOCK_EX | LOCK_NB)
                    yield directory
        except OSError as error:
            raise StorageError(
                "Контрольная точка недоступна или задание уже выполняется."
            ) from error

    def exists(self, directory: int, job_id: str) -> bool:
        job_id = _JOB_ID.validate_python(job_id)
        try:
            os.stat(f"{job_id}.json", dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            return False
        return True

    def load(self, directory: int, job_id: str) -> BackfillCheckpoint:
        job_id = _JOB_ID.validate_python(job_id)
        try:
            file_info(directory, f"{job_id}.json")
            with os.fdopen(
                os.open(
                    f"{job_id}.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
                ),
                "rb",
            ) as file:
                checkpoint = BackfillCheckpoint.model_validate_json(file.read())
            if checkpoint.job_id != job_id:
                raise StorageError("Контрольная точка принадлежит другому заданию.")
            return checkpoint
        except (OSError, ValidationError) as error:
            raise StorageError("Не удалось прочитать контрольную точку.") from error

    def save(self, directory: int, checkpoint: BackfillCheckpoint) -> None:
        temporary = None
        try:
            with NamedTemporaryFile(dir=f"/proc/self/fd/{directory}", delete=False) as file:
                temporary = Path(file.name).name
                file.write(checkpoint.model_dump_json().encode())
                file.flush()
                os.fsync(file.fileno())
            os.replace(
                temporary, f"{checkpoint.job_id}.json", src_dir_fd=directory, dst_dir_fd=directory
            )
            os.fsync(directory)
        except OSError as error:
            raise StorageError("Не удалось подтвердить контрольную точку.") from error
        finally:
            if temporary is not None:
                unlink_managed(directory, temporary)
