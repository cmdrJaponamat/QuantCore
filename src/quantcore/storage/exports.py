"""Parquet publication and deletion intents for managed exports."""

import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from duckdb import DuckDBPyConnection

from quantcore.storage.base import StorageError, StoragePolicyError
from quantcore.storage.managed import file_info, managed_directory, root_identity, unlink_managed

EXPORT_DEADLINES = """
    SELECT e.*, least(e.expires_at, (
        SELECT min(d.expires_at) FROM unnest(e.dependencies) k(key)
        JOIN effective_retention_deadlines d ON d.retention_key = k.key
    )) AS deadline FROM managed_exports e
"""
_PAYLOAD = "payload.parquet"


@contextmanager
def _staging(directory: int, name: str) -> Iterator[int]:
    if not name.startswith(".quantcore-") or "/" in name or "\\" in name:
        raise StorageError("Некорректное имя временного каталога.")
    fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
    try:
        yield fd
    finally:
        os.close(fd)


def cleanup_stage(directory: int, name: str, expected: tuple[int, int]) -> list[int]:
    try:
        with _staging(directory, name) as staging:
            info = os.fstat(staging)
            if (info.st_dev, info.st_ino) != expected:
                raise StorageError("Идентичность временного каталога изменилась.")
            names = set(os.listdir(staging))
            if not names <= {_PAYLOAD, f"{_PAYLOAD}.tmp"}:
                raise StorageError("Неизвестный файл во временном каталоге.")
            sizes = [unlink_managed(staging, filename) for filename in names]
        os.rmdir(name, dir_fd=directory)
        os.fsync(directory)
        return [size for size in sizes if size is not None]
    except FileNotFoundError:
        return []


def publish_export(
    db: DuckDBPyConnection,
    root: Path,
    path: Path,
    deadline: datetime | None,
    dependencies: list[str],
    policies: str,
    copy: Callable[[Path], None],
) -> None:
    if path.absolute().parent != root.absolute() or path.suffix != ".parquet":
        raise StoragePolicyError("Для управляемого экспорта нужен Parquet в заданном каталоге.")
    artifact_id = uuid4().hex
    stage = f".quantcore-{artifact_id}.stage"
    with managed_directory(root, create=True) as directory:
        root_id = root_identity(root, directory)
        try:
            file_info(directory, path.name)
        except FileNotFoundError:
            pass
        else:
            raise StorageError("Файл экспорта уже существует.")
        os.mkdir(stage, 0o700, dir_fd=directory)
        with _staging(directory, stage) as staging:
            folder = os.fstat(staging)
            expected = (folder.st_dev, folder.st_ino)
            try:
                db.execute(
                    """
                    INSERT INTO managed_exports
                    VALUES (?, ?, ?, ?, NULL, NULL, NULL, ?, ?, ?, ?, ?, 'WRITING')
                """,
                    [
                        artifact_id,
                        root_id,
                        path.name,
                        stage,
                        *expected,
                        deadline,
                        dependencies,
                        policies,
                    ],
                )
            except BaseException:
                cleanup_stage(directory, stage, expected)
                raise
            copy(Path(f"/proc/self/fd/{staging}") / _PAYLOAD)
            fd = os.open(_PAYLOAD, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=staging)
            try:
                payload = os.fstat(fd)
                os.fchmod(fd, 0o600)
                os.fsync(fd)
                os.fsync(staging)
            finally:
                os.close(fd)
            db.execute(
                """
                UPDATE managed_exports
                SET device = ?, inode = ?, mtime_ns = ?, status = 'PUBLISHING'
                WHERE artifact_id = ?
            """,
                [payload.st_dev, payload.st_ino, payload.st_mtime_ns, artifact_id],
            )
            os.link(
                _PAYLOAD,
                path.name,
                src_dir_fd=staging,
                dst_dir_fd=directory,
                follow_symlinks=False,
            )
            os.fsync(directory)
        cleanup_stage(directory, stage, expected)
        db.execute(
            "UPDATE managed_exports SET status = 'READY' WHERE artifact_id = ?", [artifact_id]
        )


def managed_export_path(db: DuckDBPyConnection, root: Path, filename: str, now: datetime) -> Path:
    with managed_directory(root) as directory:
        row = db.execute(
            f"""SELECT device, inode, mtime_ns FROM ({EXPORT_DEADLINES})
                WHERE root_id = ? AND filename = ? AND status = 'READY'
                AND (deadline IS NULL OR deadline > ?)""",
            [root_identity(root, directory), filename, now],
        ).fetchone()
        if row is None:
            raise StoragePolicyError("Управляемый экспорт недоступен.")
        info = file_info(directory, filename)
        if (info.st_dev, info.st_ino, info.st_mtime_ns) != row:
            raise StorageError("Идентичность управляемого экспорта изменилась.")
    return root / filename
