"""Tenant-scoped PostgreSQL transactions using a bounded synchronous connection pool."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Self

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import DictRow, dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

from quantcore.config import PersonalPostgresSettings
from quantcore.personal.models import (
    TrustedTenantContext,
)
from quantcore.personal.postgres_repository import PostgresPersonalRepository
from quantcore.personal.repository import (
    AccessDenied,
    PersonalConstraintError,
    PersonalStorageError,
)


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
