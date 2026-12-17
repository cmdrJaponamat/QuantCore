"""Small versioned SQLite workspace. One active identity and one durable outbox."""

import os
import sqlite3
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Self
from uuid import UUID, uuid4

from pydantic import ValidationError

from quantcore.central_contract import MarketPage, Mutation, Resource
from quantcore.client.models import (
    ClientCode,
    ClientError,
    ImportState,
    LocalBinding,
    LocalImport,
    LocalPersonal,
    OutboxEntry,
    OutboxState,
)
from quantcore.personal.models import Record, WriteReceipt
from quantcore.personal.sync_contract import SYNC_RESOURCES, BatchReceipt, SyncPage

_APPLICATION_ID = 0x5143434C
_MIGRATIONS = (
    (
        "CREATE TABLE binding(id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL)",
        """CREATE TABLE personal(resource TEXT NOT NULL, entity_id TEXT NOT NULL,
           payload TEXT NOT NULL, PRIMARY KEY(resource, entity_id))""",
        """CREATE TABLE outbox(sequence INTEGER PRIMARY KEY, mutation_id TEXT NOT NULL UNIQUE,
           resource TEXT NOT NULL, entity_id TEXT NOT NULL, payload TEXT NOT NULL,
           fingerprint TEXT NOT NULL, state TEXT NOT NULL, created_at TEXT NOT NULL,
           UNIQUE(resource, entity_id))""",
        """CREATE TABLE acknowledged(mutation_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,
           receipt TEXT NOT NULL)""",
    ),
    ("CREATE TABLE market_cache(id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL)",),
    (
        "ALTER TABLE outbox ADD COLUMN import_scope TEXT",
        """CREATE TABLE local_imports(
           scope TEXT NOT NULL, capture_id TEXT NOT NULL, sequence INTEGER NOT NULL,
           payload TEXT NOT NULL, PRIMARY KEY(scope, capture_id), UNIQUE(scope, sequence))""",
    ),
    (
        "CREATE TABLE sync_state(id INTEGER PRIMARY KEY CHECK(id=1), cursor TEXT NOT NULL)",
        """CREATE TABLE sync_tombstones(resource TEXT NOT NULL, entity_id TEXT NOT NULL,
           revision INTEGER NOT NULL, PRIMARY KEY(resource, entity_id))""",
    ),
)


class LocalStore:
    def __init__(self, path: Path, *, timeout: float = 2) -> None:
        self._db = None
        try:
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            try:
                fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                mode = path.lstat().st_mode
                if not stat.S_ISREG(mode) or (os.name == "posix" and mode & 0o077):
                    raise ClientError(ClientCode.LOCAL_STORAGE) from None
            else:
                os.close(fd)
            self._db = sqlite3.connect(path, timeout=timeout, isolation_level=None)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA secure_delete=ON")
            with self._transaction() as db:
                app_id = db.execute("PRAGMA application_id").fetchone()[0]
                version = db.execute("PRAGMA user_version").fetchone()[0]
                if (
                    not app_id
                    and not version
                    and not db.execute(
                        "SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' LIMIT 1"
                    ).fetchone()
                ):
                    db.execute(f"PRAGMA application_id={_APPLICATION_ID}")
                elif app_id != _APPLICATION_ID or not 1 <= version <= len(_MIGRATIONS):
                    raise ClientError(ClientCode.LOCAL_STORAGE)
                for number, migration in enumerate(_MIGRATIONS[version:], start=version + 1):
                    for statement in migration:
                        db.execute(statement)
                    db.execute(f"PRAGMA user_version={number}")
        except (OSError, sqlite3.Error, ClientError):
            self.close()
            raise ClientError(ClientCode.LOCAL_STORAGE) from None

    def __enter__(self) -> Self:
        return self

    def close(self) -> None:
        if self._db is not None:
            self._db.close()
            self._db = None

    def __exit__(self, *_: object) -> None:
        self.close()

    @contextmanager
    def _transaction(self, binding: LocalBinding | None = None) -> Iterator[sqlite3.Connection]:
        db = self._db
        if db is None:
            raise ClientError(ClientCode.LOCAL_STORAGE)
        try:
            db.execute("BEGIN IMMEDIATE")
            if binding is not None and self._binding(db) != binding:
                raise ClientError(ClientCode.PROFILE_CHANGED)
            yield db
            db.commit()
        except BaseException as error:
            db.rollback()
            if isinstance(error, (sqlite3.Error, ValidationError)):
                raise ClientError(ClientCode.LOCAL_STORAGE) from None
            raise

    @staticmethod
    def _binding(db: sqlite3.Connection) -> LocalBinding | None:
        row = db.execute("SELECT payload FROM binding WHERE id=1").fetchone()
        return LocalBinding.model_validate_json(row[0]) if row else None

    def binding(self) -> LocalBinding | None:
        with self._transaction() as db:
            return self._binding(db)

    def activate(self, expected: LocalBinding | None, new: LocalBinding | None) -> None:
        with self._transaction() as db:
            if self._binding(db) != expected:
                raise ClientError(ClientCode.PROFILE_CHANGED)
            if new is None or expected is not None and expected.identity != new.identity:
                for table in (
                    "personal",
                    "outbox",
                    "acknowledged",
                    "market_cache",
                    "local_imports",
                    "sync_state",
                    "sync_tombstones",
                ):
                    db.execute(f"DELETE FROM {table}")
            if new is None:
                db.execute("DELETE FROM binding")
            else:
                db.execute("INSERT OR REPLACE INTO binding VALUES(1, ?)", (new.model_dump_json(),))

    def queue(
        self,
        binding: LocalBinding,
        resource: Resource,
        mutation: Mutation,
        now: datetime,
        max_pending: int,
    ) -> WriteReceipt | None:
        with self._transaction(binding) as db:
            return self._enqueue(db, resource, mutation, now, max_pending)

    @staticmethod
    def _enqueue(
        db: sqlite3.Connection,
        resource: Resource,
        mutation: Mutation,
        now: datetime,
        max_pending: int,
        scope: str | None = None,
    ) -> WriteReceipt | None:
        if resource == Resource.DEVICES or type(mutation.value) is not resource.model:
            raise ClientError(ClientCode.REJECTED)
        payload = Mutation[resource.model].model_validate(mutation.model_dump()).model_dump_json()
        fingerprint = sha256(f"{resource.value}:{payload}".encode()).hexdigest()
        key = str(mutation.mutation_id)
        receipt = db.execute(
            "SELECT fingerprint, receipt FROM acknowledged WHERE mutation_id=?", (key,)
        ).fetchone()
        if receipt is not None:
            if scope is not None or receipt["fingerprint"] != fingerprint:
                raise ClientError(ClientCode.CONFLICT)
            return WriteReceipt.model_validate_json(receipt["receipt"]).model_copy(
                update={"replayed": True}
            )
        previous = db.execute(
            """SELECT mutation_id, fingerprint, import_scope FROM outbox
               WHERE mutation_id=? OR (resource=? AND entity_id=?)""",
            (key, resource.value, str(mutation.value.id)),
        ).fetchall()
        if previous:
            if (
                len(previous) == 1
                and previous[0]["mutation_id"] == key
                and previous[0]["fingerprint"] == fingerprint
                and previous[0]["import_scope"] == scope
            ):
                return None
            raise ClientError(ClientCode.CONFLICT)
        if db.execute("SELECT count(*) FROM outbox").fetchone()[0] >= max_pending:
            raise ClientError(ClientCode.QUEUE_FULL)
        db.execute(
            """INSERT INTO outbox(mutation_id, resource, entity_id, payload,
                                  fingerprint, state, created_at, import_scope)
               VALUES(?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                key,
                resource.value,
                str(mutation.value.id),
                payload,
                fingerprint,
                OutboxState.HELD if scope else OutboxState.PENDING,
                now.isoformat(),
                scope,
            ),
        )
        return None

    def hold_import(
        self,
        binding: LocalBinding,
        capture: LocalImport,
        changes: tuple[tuple[Resource, Mutation], ...],
        now: datetime,
        max_pending: int,
    ) -> ImportState:
        scope = str(capture.scope)
        with self._transaction(binding) as db:
            previous = db.execute(
                "SELECT payload FROM local_imports WHERE scope=? AND capture_id=?",
                (scope, capture.capture_id),
            ).fetchone()
            if previous is not None:
                saved = LocalImport.model_validate_json(previous[0])
                if saved.fingerprint != capture.fingerprint:
                    raise ClientError(ClientCode.CONFLICT)
                return ImportState.DUPLICATE
            latest = db.execute(
                "SELECT payload FROM local_imports WHERE scope=? ORDER BY sequence DESC LIMIT 1",
                (scope,),
            ).fetchone()
            if latest is not None:
                baseline = LocalImport.model_validate_json(latest[0])
                if capture.sequence == baseline.sequence:
                    raise ClientError(ClientCode.CONFLICT)
                if (
                    capture.sequence < baseline.sequence
                    or capture.observed_at < baseline.observed_at
                ):
                    return ImportState.STALE
            if db.execute(
                "SELECT 1 FROM outbox WHERE import_scope=? AND state != ? LIMIT 1",
                (scope, OutboxState.HELD),
            ).fetchone():
                raise ClientError(ClientCode.CONFLICT)
            db.execute("DELETE FROM outbox WHERE import_scope=?", (scope,))
            for resource, mutation in changes:
                if self._enqueue(db, resource, mutation, now, max_pending, scope) is not None:
                    raise ClientError(ClientCode.CONFLICT)
            db.execute(
                "INSERT INTO local_imports VALUES(?, ?, ?, ?)",
                (scope, capture.capture_id, capture.sequence, capture.model_dump_json()),
            )
        return ImportState.IMPORTED

    def outbox(
        self, binding: LocalBinding, limit: int, *, include_held: bool = True
    ) -> tuple[OutboxEntry, ...]:
        with self._transaction(binding) as db:
            rows = db.execute(
                "SELECT * FROM outbox WHERE (? OR import_scope IS NULL) ORDER BY sequence LIMIT ?",
                (include_held, limit),
            ).fetchall()
            return tuple(self._outbox_entry(row) for row in rows)

    @staticmethod
    def _outbox_entry(row: sqlite3.Row) -> OutboxEntry:
        resource = Resource(row["resource"])
        return OutboxEntry(
            resource=resource,
            mutation=Mutation[resource.model].model_validate_json(row["payload"]),
            state=row["state"],
            created_at=row["created_at"],
        )

    def count(self, binding: LocalBinding) -> int:
        with self._transaction(binding) as db:
            return db.execute("SELECT count(*) FROM outbox WHERE import_scope IS NULL").fetchone()[
                0
            ]

    def acknowledge(
        self, binding: LocalBinding, receipt: WriteReceipt, entry: OutboxEntry, now: datetime
    ) -> None:
        with self._transaction(binding) as db:
            self._acknowledge(db, receipt, entry, now)

    @staticmethod
    def _acknowledge(
        db: sqlite3.Connection,
        receipt: WriteReceipt,
        entry: OutboxEntry,
        now: datetime,
        *,
        cache: bool = True,
    ) -> None:
        key = str(entry.mutation.mutation_id)
        row = db.execute("SELECT fingerprint FROM outbox WHERE mutation_id=?", (key,)).fetchone()
        if row:
            db.execute(
                "INSERT INTO acknowledged VALUES(?, ?, ?)",
                (key, row["fingerprint"], receipt.model_dump_json()),
            )
            db.execute("DELETE FROM outbox WHERE mutation_id=?", (key,))
            if cache:
                LocalStore._save_personal(
                    db,
                    entry.resource,
                    LocalPersonal[entry.resource.model](
                        value=entry.mutation.value, revision=receipt.revision, cached_at=now
                    ),
                )

    def mark(self, binding: LocalBinding, key: UUID, state: OutboxState) -> None:
        with self._transaction(binding) as db:
            db.execute("UPDATE outbox SET state=? WHERE mutation_id=?", (state, str(key)))

    def discard_blocked(self, binding: LocalBinding, key: UUID) -> None:
        with self._transaction(binding) as db:
            db.execute(
                "DELETE FROM outbox WHERE mutation_id=? AND state != ? AND import_scope IS NULL",
                (str(key), OutboxState.PENDING),
            )

    @staticmethod
    def _save_personal(db: sqlite3.Connection, resource: Resource, observation: LocalPersonal):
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

    def cache_personal(
        self, binding: LocalBinding, resource: Resource, record: Record, fetched_at: datetime
    ) -> None:
        observation = LocalPersonal[resource.model](
            value=record.value,
            revision=record.revision,
            cached_at=fetched_at,
            server_updated_at=record.updated_at,
        )
        with self._transaction(binding) as db:
            self._save_personal(db, resource, observation)

    def personal(
        self, binding: LocalBinding, resource: Resource, entity_id: UUID
    ) -> LocalPersonal | None:
        with self._transaction(binding) as db:
            keys = (resource.value, str(entity_id))
            pending = db.execute(
                "SELECT * FROM outbox WHERE resource=? AND entity_id=?",
                keys,
            ).fetchone()
            if pending:
                entry = self._outbox_entry(pending)
                return LocalPersonal[resource.model](
                    value=entry.mutation.value,
                    revision=entry.mutation.base_revision or None,
                    cached_at=entry.created_at,
                    outbox_state=entry.state,
                )
            row = db.execute(
                "SELECT payload FROM personal WHERE resource=? AND entity_id=?",
                keys,
            ).fetchone()
            return LocalPersonal[resource.model].model_validate_json(row[0]) if row else None

    def evict_personal(self, binding: LocalBinding, resource: Resource, key: UUID) -> None:
        with self._transaction(binding) as db:
            db.execute(
                "DELETE FROM personal WHERE resource=? AND entity_id=?", (resource.value, str(key))
            )

    def _committed(
        self, db: sqlite3.Connection, resource: Resource, key: UUID
    ) -> LocalPersonal | None:
        row = db.execute(
            "SELECT payload FROM personal WHERE resource=? AND entity_id=?",
            (resource.value, str(key)),
        ).fetchone()
        return LocalPersonal[resource.model].model_validate_json(row[0]) if row else None

    def admit_import(
        self, binding: LocalBinding, scope: UUID, fingerprint: str, now: datetime
    ) -> int:
        with self._transaction(binding) as db:
            latest = db.execute(
                """
                SELECT payload FROM local_imports WHERE scope=? ORDER BY sequence DESC LIMIT 1
                """,
                (str(scope),),
            ).fetchone()
            if latest is None:
                raise ClientError(ClientCode.REJECTED)
            capture = LocalImport.model_validate_json(latest[0])
            if capture.fingerprint != fingerprint or capture.metadata.get("synthetic") is not True:
                raise ClientError(ClientCode.REJECTED)
            rows = db.execute(
                """
                SELECT * FROM outbox WHERE import_scope=? AND state=? ORDER BY sequence
                """,
                (str(scope), OutboxState.HELD),
            ).fetchall()
            for row in rows:
                entry = self._outbox_entry(row)
                current = self._committed(db, entry.resource, entry.mutation.value.id)
                if current is not None and current.value == entry.mutation.value:
                    db.execute("DELETE FROM outbox WHERE mutation_id=?", (row["mutation_id"],))
                    continue
                self._prepare_sync(
                    db, entry, current.revision if current else 0, now, new_key=False
                )
            return len(rows)

    @staticmethod
    def _prepare_sync(db, entry, revision, now, *, new_key: bool) -> None:
        new = Mutation[entry.resource.model](
            mutation_id=uuid4() if new_key else entry.mutation.mutation_id,
            base_revision=revision,
            value=entry.mutation.value,
        )
        payload = new.model_dump_json()
        fingerprint = sha256(f"{entry.resource.value}:{payload}".encode()).hexdigest()
        db.execute(
            """
            UPDATE outbox SET mutation_id=?, payload=?, fingerprint=?, state=?, created_at=?
            WHERE mutation_id=?
            """,
            (
                str(new.mutation_id),
                payload,
                fingerprint,
                OutboxState.PENDING,
                now.isoformat(),
                str(entry.mutation.mutation_id),
            ),
        )

    def sync_outbox(
        self, binding: LocalBinding, limit: int, approved: frozenset[str]
    ) -> tuple[OutboxEntry, ...]:
        with self._transaction(binding) as db:
            rows = db.execute(
                """
                SELECT *, (SELECT payload FROM local_imports WHERE scope=outbox.import_scope
                           ORDER BY sequence DESC LIMIT 1) AS capture
                FROM outbox WHERE import_scope IS NOT NULL AND state=?
                ORDER BY sequence LIMIT ?
                """,
                (OutboxState.PENDING, limit),
            ).fetchall()
            for row in rows:
                capture = LocalImport.model_validate_json(row["capture"])
                if (
                    capture.fingerprint not in approved
                    or capture.metadata.get("synthetic") is not True
                ):
                    raise ClientError(ClientCode.ACCESS_DENIED)
            return tuple(self._outbox_entry(row) for row in rows)

    def resolve_sync(
        self, binding: LocalBinding, key: UUID, now: datetime, *, keep_server: bool
    ) -> None:
        with self._transaction(binding) as db:
            row = db.execute(
                """
                SELECT * FROM outbox WHERE mutation_id=? AND import_scope IS NOT NULL
                  AND state IN (?, ?)
                """,
                (str(key), OutboxState.CONFLICT, OutboxState.REJECTED),
            ).fetchone()
            if row is None:
                raise ClientError(ClientCode.NOT_FOUND)
            if keep_server:
                db.execute("DELETE FROM outbox WHERE mutation_id=?", (str(key),))
                return
            entry = self._outbox_entry(row)
            current = self._committed(db, entry.resource, entry.mutation.value.id)
            if (
                entry.state != OutboxState.CONFLICT
                or current is None
                or (current.revision is None or current.revision <= entry.mutation.base_revision)
            ):
                raise ClientError(ClientCode.CONFLICT)
            self._prepare_sync(db, entry, current.revision, now, new_key=True)

    def apply_batch(
        self,
        binding: LocalBinding,
        entries: tuple[OutboxEntry, ...],
        report: BatchReceipt,
        now: datetime,
    ) -> None:
        with self._transaction(binding) as db:
            for entry, result in zip(entries, report.items, strict=True):
                if result.receipt is not None:
                    self._acknowledge(db, result.receipt, entry, now, cache=False)
                else:
                    state = (
                        OutboxState.CONFLICT
                        if result.status == "CONFLICT"
                        else OutboxState.REJECTED
                    )
                    db.execute(
                        "UPDATE outbox SET state=? WHERE mutation_id=? "
                        "AND import_scope IS NOT NULL",
                        (state, str(result.mutation_id)),
                    )

    @staticmethod
    def _cursor(db: sqlite3.Connection) -> UUID | None:
        row = db.execute("SELECT cursor FROM sync_state WHERE id=1").fetchone()
        return UUID(row[0]) if row else None

    def sync_cursor(self, binding: LocalBinding) -> UUID | None:
        with self._transaction(binding) as db:
            return self._cursor(db)

    def apply_sync_page(
        self, binding: LocalBinding, expected_cursor: UUID | None, page: SyncPage, now: datetime
    ) -> None:
        with self._transaction(binding) as db:
            if self._cursor(db) != expected_cursor:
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
                    cached = self._committed(db, item.resource, item.entity_id)
                    if cached is not None and cached.revision <= item.revision:
                        db.execute(
                            "DELETE FROM personal WHERE resource=? AND entity_id=?",
                            (item.resource.value, str(item.entity_id)),
                        )
                    continue
                self._save_personal(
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

    def market(self, binding: LocalBinding) -> MarketPage | None:
        with self._transaction(binding) as db:
            row = db.execute("SELECT payload FROM market_cache WHERE id=1").fetchone()
            return MarketPage.model_validate_json(row[0]) if row else None

    def cache_market(self, binding: LocalBinding, page: MarketPage | None) -> None:
        with self._transaction(binding) as db:
            if page is None:
                db.execute("DELETE FROM market_cache")
            else:
                db.execute(
                    "INSERT OR REPLACE INTO market_cache VALUES(1, ?)", (page.model_dump_json(),)
                )
