"""Tenant-scoped PostgreSQL transactions using a bounded synchronous connection pool."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from json import dumps
from typing import Self
from uuid import UUID, uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import BaseModel

from quantcore.config import PersonalPostgresSettings
from quantcore.personal.models import (
    Balance,
    Change,
    ChangePage,
    Character,
    ClientInstallation,
    GameProfile,
    InventoryPosition,
    PersonalConsent,
    PersonalEntity,
    PersonalListing,
    PersonalTransaction,
    Portfolio,
    PortfolioPosition,
    Record,
    TrustedTenantContext,
    User,
    UserPreferences,
    Wallet,
    WriteReceipt,
)
from quantcore.personal.repository import (
    AccessDenied,
    IdempotencyConflict,
    PersonalConstraintError,
    PersonalStorageError,
    RevisionConflict,
    SyncBootstrapLimit,
    SyncCursorExpired,
)
from quantcore.personal.sync_contract import (
    CONSENT_VERSION,
    MAX_BOOTSTRAP,
    SYNC_RESOURCES,
    BatchReceipt,
    SyncPage,
    SyncRow,
)

_TABLES: dict[type[PersonalEntity], str] = {
    GameProfile: "game_profiles",
    Character: "characters",
    ClientInstallation: "installations",
    Portfolio: "portfolios",
    PortfolioPosition: "portfolio_positions",
    Wallet: "wallets",
    Balance: "balances",
    InventoryPosition: "inventory",
    PersonalTransaction: "transactions",
    PersonalListing: "listings",
    UserPreferences: "preferences",
    PersonalConsent: "consents",
}
_SYNC_TABLES = {_TABLES[resource.model]: resource for resource in SYNC_RESOURCES}
_MAX_PAGE_SIZE = 1000
_MAX_ACTIVE_CURSORS = 1024


class _PersonalConnection(psycopg.Connection):
    @classmethod
    def connect(cls, conninfo: str = "", **kwargs) -> Self:
        try:
            return super().connect(conninfo, **kwargs)
        except psycopg.Error:
            # The pool logs connection failures. Do not pass server error text to it.
            raise psycopg.OperationalError("PERSONAL_POSTGRES_CONNECT_FAILED") from None


class PostgresPersonalStore:
    """Owns the pool. Only the authenticated application may supply tenant context."""

    def __init__(
        self,
        dsn: str | PersonalPostgresSettings,
        *,
        max_connections: int | None = None,
        connection_timeout: float | None = None,
        statement_timeout_ms: int | None = None,
    ) -> None:
        if isinstance(dsn, PersonalPostgresSettings):
            if max_connections is not None or connection_timeout is not None:
                raise ValueError("CONFLICTING_POSTGRES_SETTINGS")
            config = dsn
        else:
            overrides = {
                name: value
                for name, value in {
                    "max_connections": max_connections,
                    "connection_timeout": connection_timeout,
                }.items()
                if value is not None
            }
            config = PersonalPostgresSettings(dsn=dsn, **overrides)
        if statement_timeout_ms is not None and (
            type(statement_timeout_ms) is not int or not 1 <= statement_timeout_ms <= 60000
        ):
            raise ValueError("INVALID_PERSONAL_STATEMENT_TIMEOUT")
        self._statement_timeout_ms = statement_timeout_ms
        conninfo = config.dsn.get_secret_value()
        try:
            conninfo_to_dict(conninfo)
        except psycopg.Error:
            raise ValueError("INVALID_PERSONAL_POSTGRES_DSN") from None
        self._pool = ConnectionPool(
            conninfo,
            connection_class=_PersonalConnection,
            min_size=1,
            max_size=config.max_connections,
            timeout=config.connection_timeout,
            kwargs={"autocommit": True, "row_factory": dict_row},
            open=False,
        )

    def __enter__(self) -> Self:
        self._pool.open()
        return self

    def close(self) -> None:
        self._pool.close()

    def __exit__(self, *_: object) -> None:
        self.close()

    @staticmethod
    def _runtime_role(conn: psycopg.Connection[DictRow]) -> bool:
        role = conn.execute("""
                    SELECT NOT (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb)
                        AND pg_has_role(current_user, 'quantcore_personal_runtime', 'USAGE')
                        AND NOT pg_has_role(current_user, 'quantcore_personal_owner', 'MEMBER')
                        AND current_user = session_user AS safe
                    FROM pg_catalog.pg_roles WHERE rolname = current_user
                """).fetchone()
        return role is not None and role["safe"]

    def ready(self) -> bool:
        try:
            with self._pool.connection() as conn:
                return (
                    self._runtime_role(conn)
                    and conn.execute(
                        "SELECT to_regclass('personal.users') IS NOT NULL "
                        "AND to_regclass('personal.sync_cursors') IS NOT NULL AS installed"
                    ).fetchone()["installed"]
                )
        except (psycopg.Error, PoolTimeout):
            return False

    @contextmanager
    def transaction(self, actor: TrustedTenantContext) -> Iterator["PostgresPersonalRepository"]:
        if not isinstance(actor, TrustedTenantContext):
            raise AccessDenied()
        actor = TrustedTenantContext.model_validate(actor.model_dump())
        try:
            with self._pool.connection() as conn, conn.transaction():
                conn.execute("SET LOCAL search_path = pg_catalog")
                conn.execute("SET LOCAL row_security = on")
                if not self._runtime_role(conn):
                    raise AccessDenied()
                if self._statement_timeout_ms is not None:
                    conn.execute(
                        "SELECT set_config('statement_timeout', %s, true), "
                        "set_config('lock_timeout', %s, true)",
                        (str(self._statement_timeout_ms), str(self._statement_timeout_ms)),
                    )
                conn.execute("SET LOCAL TIME ZONE 'UTC'")
                conn.execute(
                    "SELECT set_config('quantcore.tenant_id', %s, true)",
                    (str(actor.tenant_id),),
                )
                repo = PostgresPersonalRepository(conn, actor)
                try:
                    repo._authenticate()
                    yield repo
                finally:
                    repo._active = False
        except psycopg.IntegrityError:
            raise PersonalConstraintError() from None
        except (psycopg.Error, PoolTimeout):
            raise PersonalStorageError() from None


class PostgresPersonalRepository:
    """Valid only inside its owning database transaction."""

    def __init__(self, conn: psycopg.Connection[DictRow], actor: TrustedTenantContext) -> None:
        self._conn = conn
        self._actor = actor
        self._active = True

    @property
    def _db(self) -> psycopg.Connection[DictRow]:
        if not self._active:
            raise AccessDenied()
        return self._conn

    @property
    def _tenant(self) -> UUID:
        return self._actor.tenant_id

    def _authenticate(self) -> None:
        # One row serializes commits, account deletion and installation revocation within a tenant.
        stream = self._db.execute(
            """
            SELECT last_sequence FROM personal.tenant_streams
            WHERE tenant_id = %s FOR UPDATE
        """,
            (self._tenant,),
        ).fetchone()
        if stream is None:
            raise AccessDenied()
        self.get_user()
        installation = self.get(ClientInstallation, self._actor.installation_id)
        if installation is None or installation.value.revoked_at is not None:
            raise AccessDenied()

    def get_user(self) -> User:
        row = self._db.execute(
            """
            SELECT tenant_id, account_id, issuer, subject FROM personal.users
            WHERE tenant_id = %s AND account_id = %s
        """,
            (self._tenant, self._actor.account_id),
        ).fetchone()
        if row is None:
            raise AccessDenied()
        return User.model_validate(row)

    @staticmethod
    def _record[T: PersonalEntity](model: type[T], row: DictRow) -> Record[T]:
        values = {name: row[name] for name in model.model_fields}
        return Record(
            value=model.model_validate(values),
            revision=row["revision"],
            updated_at=row["updated_at"],
        )

    def get[T: PersonalEntity](self, model: type[T], entity_id: UUID) -> Record[T] | None:
        table = sql.Identifier("personal", _TABLES[model])
        row = self._db.execute(
            sql.SQL("SELECT * FROM {} WHERE tenant_id = %s AND id = %s").format(table),
            (self._tenant, entity_id),
        ).fetchone()
        return self._record(model, row) if row is not None else None

    def list[T: PersonalEntity](
        self, model: type[T], *, after_id: UUID | None = None, limit: int = 100
    ) -> tuple[Record[T], ...]:
        _check_limit(limit)
        table = sql.Identifier("personal", _TABLES[model])
        rows = self._db.execute(
            sql.SQL("""
                SELECT * FROM {} WHERE tenant_id = %s AND (%s::uuid IS NULL OR id > %s)
                ORDER BY id LIMIT %s
            """).format(table),
            (self._tenant, after_id, after_id, limit),
        )
        return tuple(self._record(model, row) for row in rows)

    def put(self, value: PersonalEntity, *, base_revision: int, mutation_id: UUID) -> WriteReceipt:
        model = type(value)
        value = model.model_validate(value.model_dump())
        if isinstance(value, ClientInstallation) and value.revoked_at is not None:
            raise PersonalConstraintError()
        if type(base_revision) is not int or base_revision < 0:
            raise RevisionConflict()
        kind = _TABLES[model]
        fingerprint = _fingerprint("put", kind, value.id, base_revision, _canonical(value))
        with self._mutation():
            replayed = self._replay(mutation_id, fingerprint)
            if replayed:
                return replayed
            current = self.get(model, value.id)
            if current is None:
                if base_revision != 0 or self._was_deleted(kind, value.id):
                    raise RevisionConflict()
            elif current.revision != base_revision:
                raise RevisionConflict()
            elif isinstance(current.value, ClientInstallation) and current.value.revoked_at:
                raise AccessDenied()
            if isinstance(value, PersonalTransaction):
                if current is not None:
                    raise RevisionConflict()
                self._check_correction(value)
            if (
                isinstance(value, (Balance, InventoryPosition, PersonalListing))
                and current is not None
            ):
                earlier = current.value.observed_at
                if earlier is not None and (
                    value.observed_at is None or value.observed_at <= earlier
                ):
                    if value != current.value:
                        raise RevisionConflict()
            table = sql.Identifier("personal", kind)
            columns = tuple(
                name for name in model.model_fields if name != "id" and name != "revoked_at"
            )
            values = tuple(_db_value(getattr(value, name)) for name in columns)
            revision = base_revision + 1
            if current is None:
                cols = ("tenant_id", "id", *columns, "revision")
                self._db.execute(
                    sql.SQL(
                        "INSERT INTO {} ({}, updated_at) VALUES ({}, clock_timestamp())"
                    ).format(
                        table,
                        sql.SQL(", ").join(map(sql.Identifier, cols)),
                        sql.SQL(", ").join(sql.Placeholder() for _ in cols),
                    ),
                    (self._tenant, value.id, *values, revision),
                )
            else:
                assignments = sql.SQL(", ").join(
                    sql.SQL("{} = %s").format(sql.Identifier(col)) for col in columns
                )
                self._db.execute(
                    sql.SQL("""
                        UPDATE {} SET {}, revision = %s, updated_at = clock_timestamp()
                        WHERE tenant_id = %s AND id = %s
                    """).format(table, assignments),
                    (*values, revision, self._tenant, value.id),
                )
            record = self.get(model, value.id) if kind in _SYNC_TABLES else None
            receipt = self._record_change(
                kind, value.id, revision, False, mutation_id, fingerprint, sync_record=record
            )
            if isinstance(value, ClientInstallation) and current is None:
                self._audit(receipt.sequence, "INSTALLATION_REGISTERED")
            elif isinstance(value, PersonalConsent):
                self._audit(receipt.sequence, "CONSENT_CHANGED", consent=value)
            return receipt

    def delete(
        self, model: type[PersonalEntity], entity_id: UUID, *, base_revision: int, mutation_id: UUID
    ) -> WriteReceipt:
        if model in (ClientInstallation, PersonalTransaction, PersonalConsent):
            raise PersonalConstraintError()
        kind = _TABLES[model]
        fingerprint = _fingerprint("delete", kind, entity_id, base_revision)
        with self._mutation():
            replayed = self._replay(mutation_id, fingerprint)
            if replayed:
                return replayed
            self._require_revision(self.get(model, entity_id), base_revision)
            self._db.execute(
                sql.SQL("DELETE FROM {} WHERE tenant_id = %s AND id = %s").format(
                    sql.Identifier("personal", kind)
                ),
                (self._tenant, entity_id),
            )
            return self._record_change(
                kind, entity_id, base_revision + 1, True, mutation_id, fingerprint
            )

    def revoke_installation(
        self, installation_id: UUID, *, base_revision: int, mutation_id: UUID
    ) -> WriteReceipt:
        kind = _TABLES[ClientInstallation]
        fingerprint = _fingerprint("revoke", kind, installation_id, base_revision)
        with self._mutation():
            replayed = self._replay(mutation_id, fingerprint)
            if replayed:
                return replayed
            current = self._require_revision(
                self.get(ClientInstallation, installation_id), base_revision
            )
            if current.value.revoked_at is not None:
                raise RevisionConflict()
            revision = base_revision + 1
            self._db.execute(
                """
                UPDATE personal.installations
                SET revoked_at = clock_timestamp(), updated_at = clock_timestamp(), revision = %s
                WHERE tenant_id = %s AND id = %s
            """,
                (revision, self._tenant, installation_id),
            )
            receipt = self._record_change(
                kind, installation_id, revision, False, mutation_id, fingerprint
            )
            self._audit(receipt.sequence, "INSTALLATION_REVOKED")
            if installation_id == self._actor.installation_id:
                self._active = False
            return receipt

    def changes(
        self, *, after: int = 0, through: int | None = None, limit: int = 100
    ) -> ChangePage:
        _check_limit(limit)
        high = self._db.execute(
            "SELECT last_sequence FROM personal.tenant_streams WHERE tenant_id = %s",
            (self._tenant,),
        ).fetchone()
        assert high is not None
        watermark = high["last_sequence"] if through is None else through
        if (
            type(after) is not int
            or type(watermark) is not int
            or not 0 <= after <= watermark <= high["last_sequence"]
        ):
            raise ValueError("INVALID_PERSONAL_CHANGE_RANGE")
        rows = self._db.execute(
            """
            SELECT sequence, entity_kind, entity_id, revision, deleted, changed_at
            FROM personal.changes WHERE tenant_id = %s AND sequence > %s AND sequence <= %s
            ORDER BY sequence LIMIT %s
        """,
            (self._tenant, after, watermark, limit),
        )
        return ChangePage(
            changes=tuple(Change.model_validate(row) for row in rows), high_watermark=watermark
        )

    def sync_consent(self) -> int | None:
        row = self._db.execute(
            """
            SELECT revision FROM personal.consents WHERE tenant_id=%s
              AND purpose='PERSONAL_SYNC' AND policy_version=%s AND granted
            """,
            (self._tenant, CONSENT_VERSION),
        ).fetchone()
        return row["revision"] if row else None

    def sync_page(
        self, cursor: UUID | None, *, limit: int, consent_revision: int, ttl: timedelta
    ) -> SyncPage:
        state = self._db.execute(
            """
            SELECT last_sequence, clock_timestamp() AS now FROM personal.tenant_streams
            WHERE tenant_id=%s
            """,
            (self._tenant,),
        ).fetchone()
        high, now = state["last_sequence"], state["now"]
        installation = self._actor.installation_id
        if cursor is None:
            rows = []
            for resource in SYNC_RESOURCES:
                records = self.list(resource.model, limit=MAX_BOOTSTRAP + 1 - len(rows))
                rows.extend(
                    SyncRow(
                        resource=resource,
                        entity_id=record.value.id,
                        revision=record.revision,
                        updated_at=record.updated_at,
                        value=record.value,
                    )
                    for record in records
                )
                if len(rows) > MAX_BOOTSTRAP:
                    raise SyncBootstrapLimit()
            after, through, mode = high, None, "BOOTSTRAP"
        else:
            registered = self._db.execute(
                """
                SELECT after_sequence, through_sequence FROM personal.sync_cursors
                WHERE tenant_id=%s AND installation_id=%s AND token=%s
                  AND consent_revision=%s AND expires_at>%s
                """,
                (self._tenant, installation, cursor, consent_revision, now),
            ).fetchone()
            if registered is None:
                raise SyncCursorExpired()
            after = registered["after_sequence"]
            through = registered["through_sequence"]
            through = high if through is None else through
            versions = self._db.execute(
                """
                SELECT sequence, entity_kind, entity_id, revision, deleted, changed_at, sync_record
                FROM personal.changes
                WHERE tenant_id=%s AND sequence>%s AND sequence<=%s
                ORDER BY sequence LIMIT %s
                """,
                (self._tenant, after, through, limit),
            ).fetchall()
            rows = []
            for version in versions:
                resource = _SYNC_TABLES.get(version["entity_kind"])
                if resource is None:
                    continue
                record = version["sync_record"]
                if not version["deleted"] and record is None:
                    raise SyncCursorExpired()
                rows.append(
                    SyncRow(
                        resource=resource,
                        entity_id=version["entity_id"],
                        revision=version["revision"],
                        updated_at=record["updated_at"] if record else version["changed_at"],
                        value=record["value"] if record else None,
                    )
                )
            after = versions[-1]["sequence"] if len(versions) == limit else through
            through, mode = (through if after < through else None), "DELTA"
        token = self._next_sync_cursor(installation, after, through, consent_revision, now, ttl)
        return SyncPage(
            mode=mode,
            items=tuple(rows),
            next_cursor=token,
            has_more=through is not None,
            as_of=now,
        )

    def _next_sync_cursor(
        self,
        installation: UUID,
        after: int,
        through: int | None,
        consent_revision: int,
        now: datetime,
        ttl: timedelta,
    ) -> UUID:
        current = self._db.execute(
            """
            SELECT token FROM personal.sync_cursors
            WHERE tenant_id=%s AND installation_id=%s AND consent_revision=%s
              AND after_sequence=%s AND through_sequence IS NOT DISTINCT FROM %s
              AND expires_at>%s
            ORDER BY expires_at DESC LIMIT 1
            """,
            (self._tenant, installation, consent_revision, after, through, now),
        ).fetchone()
        if current:
            return current["token"]
        self._db.execute(
            """
            DELETE FROM personal.sync_cursors WHERE tenant_id=%s AND installation_id=%s
              AND (expires_at<=%s OR consent_revision<>%s OR token IN (
                SELECT token FROM personal.sync_cursors
                WHERE tenant_id=%s AND installation_id=%s
                ORDER BY expires_at DESC, token OFFSET %s
              ))
            """,
            (
                self._tenant,
                installation,
                now,
                consent_revision,
                self._tenant,
                installation,
                _MAX_ACTIVE_CURSORS - 1,
            ),
        )
        token = uuid4()
        self._db.execute(
            """
            INSERT INTO personal.sync_cursors
                (tenant_id, installation_id, token, consent_revision,
                 after_sequence, through_sequence, expires_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            """,
            (self._tenant, installation, token, consent_revision, after, through, now + ttl),
        )
        return token

    def sync_batch_receipt(self, batch_id: UUID, fingerprint: bytes) -> BatchReceipt | None:
        row = self._db.execute(
            """
            SELECT fingerprint, receipt FROM personal.sync_batches
            WHERE tenant_id=%s AND installation_id=%s AND batch_id=%s
            """,
            (self._tenant, self._actor.installation_id, batch_id),
        ).fetchone()
        if row is None:
            return None
        if row["fingerprint"] != fingerprint:
            raise IdempotencyConflict()
        return BatchReceipt.model_validate(row["receipt"])

    def remember_sync_batch(self, receipt: BatchReceipt, fingerprint: bytes) -> None:
        self._db.execute(
            """
            INSERT INTO personal.sync_batches
                (tenant_id, installation_id, batch_id, fingerprint, receipt)
            VALUES (%s,%s,%s,%s,%s)
            """,
            (
                self._tenant,
                self._actor.installation_id,
                receipt.batch_id,
                fingerprint,
                Jsonb(receipt.model_dump(mode="json")),
            ),
        )

    def purge_user(self) -> None:
        """Delete the authenticated user's active rows. The caller verifies intent."""
        with self._mutation():
            self._db.execute("SET CONSTRAINTS ALL DEFERRED")
            self._db.execute(
                "DELETE FROM personal.users WHERE tenant_id = %s AND account_id = %s",
                (self._tenant, self._actor.account_id),
            )
            self._db.execute("SET CONSTRAINTS ALL IMMEDIATE")
            self._active = False

    @contextmanager
    def _mutation(self) -> Iterator[None]:
        try:
            with self._db.transaction():
                yield
        except psycopg.IntegrityError:
            raise PersonalConstraintError() from None

    def _check_correction(self, value: PersonalTransaction) -> None:
        if value.correction_of is not None:
            original = self.get(PersonalTransaction, value.correction_of)
            if original is None or (original.value.character_id, original.value.portfolio_id) != (
                value.character_id,
                value.portfolio_id,
            ):
                raise PersonalConstraintError()

    def _was_deleted(self, kind: str, entity_id: UUID) -> bool:
        return (
            self._db.execute(
                """
            SELECT 1 FROM personal.changes WHERE tenant_id = %s AND entity_kind = %s
                AND entity_id = %s AND deleted LIMIT 1
        """,
                (self._tenant, kind, entity_id),
            ).fetchone()
            is not None
        )

    def _replay(self, key: UUID, fingerprint: bytes) -> WriteReceipt | None:
        row = self._db.execute(
            """
            SELECT fingerprint, entity_id, revision, sequence FROM personal.mutation_receipts
            WHERE tenant_id = %s AND mutation_id = %s
        """,
            (self._tenant, key),
        ).fetchone()
        if row is None:
            return None
        if row.pop("fingerprint") != fingerprint:
            raise IdempotencyConflict()
        return WriteReceipt(**row, replayed=True)

    def _record_change(
        self,
        kind: str,
        entity_id: UUID,
        revision: int,
        deleted: bool,
        key: UUID,
        fingerprint: bytes,
        *,
        sync_record: Record | None = None,
    ) -> WriteReceipt:
        row = self._db.execute(
            """
            UPDATE personal.tenant_streams SET last_sequence = last_sequence + 1
            WHERE tenant_id = %s RETURNING last_sequence
        """,
            (self._tenant,),
        ).fetchone()
        assert row is not None
        sequence = row["last_sequence"]
        self._db.execute(
            """
            INSERT INTO personal.changes
                (tenant_id, sequence, entity_kind, entity_id, revision, deleted, sync_record)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                self._tenant,
                sequence,
                kind,
                entity_id,
                revision,
                deleted,
                Jsonb(sync_record.model_dump(mode="json")) if sync_record is not None else None,
            ),
        )
        self._db.execute(
            """
            INSERT INTO personal.mutation_receipts (tenant_id, mutation_id, fingerprint, entity_id,
                                                    revision, sequence)
            VALUES (%s, %s, %s, %s, %s, %s)
        """,
            (self._tenant, key, fingerprint, entity_id, revision, sequence),
        )
        return WriteReceipt(entity_id=entity_id, revision=revision, sequence=sequence)

    def _audit(self, sequence: int, action: str, *, consent: PersonalConsent | None = None) -> None:
        evidence = (
            (consent.purpose, consent.policy_version, consent.granted)
            if consent
            else (None, None, None)
        )
        self._db.execute(
            """
            INSERT INTO personal.access_audit
                (tenant_id, sequence, installation_id, action,
                 consent_purpose, consent_version, consent_granted)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (self._tenant, sequence, self._actor.installation_id, action, *evidence),
        )

    @staticmethod
    def _require_revision[T: PersonalEntity](record: Record[T] | None, revision: int) -> Record[T]:
        if type(revision) is not int or record is None or record.revision != revision:
            raise RevisionConflict()
        return record


def _fingerprint(
    operation: str, kind: str, entity_id: UUID, revision: int, value: dict | None = None
) -> bytes:
    payload = (1, operation, kind, str(entity_id), revision, value)
    return sha256(
        dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    ).digest()


def _canonical(value: PersonalEntity) -> dict:
    result = value.model_dump(mode="json")
    # Numeric equality must not depend on insignificant fractional zeros or signed zero.
    for field in type(value).model_fields:
        raw = getattr(value, field)
        if isinstance(raw, Decimal):
            result[field] = (
                format(raw, "f").rstrip("0").rstrip(".")
                if raw and raw.as_tuple().exponent < 0
                else format(raw, "f")
                if raw
                else "0"
            )
    return result


def _db_value(value: object) -> object:
    return Jsonb(value.model_dump(mode="json")) if isinstance(value, BaseModel) else value


def _check_limit(limit: int) -> None:
    if type(limit) is not int or not 1 <= limit <= _MAX_PAGE_SIZE:
        raise ValueError("INVALID_PERSONAL_PAGE_LIMIT")
