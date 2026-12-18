"""Personal cache, tombstone and cursor changes within a bound SQLite transaction."""

import sqlite3
from datetime import datetime
from uuid import UUID

from quantcore.central_contract import Resource
from quantcore.client.models import ClientCode, ClientError, LocalPersonal
from quantcore.personal.sync_contract import SYNC_RESOURCES, SyncPage


def save_personal(db: sqlite3.Connection, resource: Resource, observation: LocalPersonal):
    tombstone = db.execute(
        "SELECT revision FROM sync_tombstones WHERE resource=? AND entity_id=?",
        (resource.value, str(observation.value.id)),
    ).fetchone()
    if tombstone is not None and (observation.revision or 0) <= tombstone["revision"]:
        return
    previous = db.execute(
        "SELECT payload FROM personal WHERE resource=? AND entity_id=?",
        (resource.value, str(observation.value.id)),
    ).fetchone()
    if previous is not None:
        current = LocalPersonal[resource.model].model_validate_json(previous[0])
        if (current.revision or 0) > (observation.revision or 0) or (
            current.revision == observation.revision
            and current.server_updated_at is not None
            and observation.server_updated_at is None
        ):
            return
    db.execute(
        "INSERT OR REPLACE INTO personal VALUES(?, ?, ?)",
        (
            resource.value,
            str(observation.value.id),
            observation.model_dump_json(),
        ),
    )


def committed_personal(
    db: sqlite3.Connection, resource: Resource, key: UUID
) -> LocalPersonal | None:
    row = db.execute(
        "SELECT payload FROM personal WHERE resource=? AND entity_id=?",
        (resource.value, str(key)),
    ).fetchone()
    return LocalPersonal[resource.model].model_validate_json(row[0]) if row else None


def read_cursor(db: sqlite3.Connection) -> UUID | None:
    row = db.execute("SELECT cursor FROM sync_state WHERE id=1").fetchone()
    return UUID(row[0]) if row else None


def apply_page(
    db: sqlite3.Connection, expected_cursor: UUID | None, page: SyncPage, now: datetime
) -> None:
    if read_cursor(db) != expected_cursor:
        raise ClientError(ClientCode.CONFLICT)
    if page.mode == "BOOTSTRAP":
        db.executemany(
            "DELETE FROM personal WHERE resource=?",
            [(resource.value,) for resource in SYNC_RESOURCES],
        )
    for item in page.items:
        if item.value is None:
            db.execute(
                """
                INSERT INTO sync_tombstones VALUES(?, ?, ?)
                ON CONFLICT(resource, entity_id) DO UPDATE
                SET revision=max(revision, excluded.revision)
                """,
                (item.resource.value, str(item.entity_id), item.revision),
            )
            cached = committed_personal(db, item.resource, item.entity_id)
            if cached is not None and cached.revision <= item.revision:
                db.execute(
                    "DELETE FROM personal WHERE resource=? AND entity_id=?",
                    (item.resource.value, str(item.entity_id)),
                )
            continue
        save_personal(
            db,
            item.resource,
            LocalPersonal[item.resource.model](
                value=item.value,
                revision=item.revision,
                server_updated_at=item.updated_at,
                cached_at=now,
            ),
        )
    db.execute("INSERT OR REPLACE INTO sync_state VALUES(1, ?)", (str(page.next_cursor),))
