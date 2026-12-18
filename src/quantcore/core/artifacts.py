"""Integrity checks for files and manifests."""

import json
from hashlib import file_digest, sha256
from pathlib import Path
from zipfile import ZipFile, ZipInfo


def file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def json_sha256(payload: object) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(encoded.encode()).hexdigest()


def read_verified_bytes(path: Path, size: int, digest: str, *, error: str) -> bytes:
    with path.open("rb") as stream:
        raw = stream.read(size + 1)
    if len(raw) != size or sha256(raw).hexdigest() != digest:
        raise ValueError(error)
    return raw


def checked_zip_member(
    archive: ZipFile,
    name: str,
    max_expanded: int,
    *,
    error: str,
    ignore_case: bool = False,
) -> ZipInfo:
    entries = archive.infolist()
    if len(entries) != 1:
        raise ValueError(error)
    member = entries[0]
    matches = member.filename.lower() == name.lower() if ignore_case else member.filename == name
    if not matches or member.file_size > max_expanded:
        raise ValueError(error)
    return member
