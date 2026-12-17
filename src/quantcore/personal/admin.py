"""Owner-only migrations and initial personal account provisioning."""

from hashlib import sha256
from importlib.resources import files
from uuid import uuid4

import psycopg

from quantcore.personal.models import ClientInstallation, TrustedTenantContext, User
from quantcore.personal.repository import PersonalConstraintError, PersonalStorageError

OWNER_ROLE = "quantcore_personal_owner"


def _require_owner(connection: psycopg.Connection) -> None:
    if connection.execute("SELECT current_user").fetchone() != (OWNER_ROLE,):
        raise PersonalStorageError()


def apply_migrations(dsn: str) -> None:
    """Apply ordered immutable scripts using the dedicated owner connection."""
    scripts = sorted(
        resource.name
        for resource in files("quantcore.personal").joinpath("migrations").iterdir()
        if resource.name.endswith(".sql")
    )
    root = files("quantcore.personal").joinpath("migrations")
    try:
        with psycopg.connect(dsn, autocommit=True) as conn, conn.transaction():
            conn.execute("SET LOCAL search_path = pg_catalog")
            _require_owner(conn)
            conn.execute("SELECT pg_advisory_xact_lock(hashtext('quantcore.personal.migrations'))")
            conn.execute("CREATE SCHEMA IF NOT EXISTS personal")
            conn.execute("REVOKE ALL ON SCHEMA personal FROM PUBLIC")
            conn.execute("GRANT USAGE ON SCHEMA personal TO quantcore_personal_runtime")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS personal.schema_migrations (
                    name text PRIMARY KEY,
                    checksum bytea NOT NULL,
                    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
                )
            """)
            applied = dict(
                conn.execute(
                    "SELECT name, checksum FROM personal.schema_migrations ORDER BY name"
                ).fetchall()
            )
            if not scripts or list(applied) != scripts[: len(applied)]:
                raise PersonalStorageError()
            for name in scripts:
                content = root.joinpath(name).read_bytes()
                checksum = sha256(content).digest()
                if name in applied:
                    if applied[name] != checksum:
                        raise PersonalStorageError()
                    continue
                conn.execute(content.decode("utf-8"), prepare=False)
                conn.execute(
                    "INSERT INTO personal.schema_migrations (name, checksum) VALUES (%s, %s)",
                    (name, checksum),
                )
    except psycopg.Error:
        raise PersonalStorageError() from None


def provision_user(
    dsn: str, *, issuer: str, subject: str, installation_name: str
) -> TrustedTenantContext:
    """Provision via a trusted owner path after identity verification external to Storage."""
    user = User(tenant_id=uuid4(), account_id=uuid4(), issuer=issuer, subject=subject)
    installation = ClientInstallation(id=uuid4(), display_name=installation_name)
    try:
        with psycopg.connect(dsn, autocommit=True) as conn, conn.transaction():
            conn.execute("SET LOCAL search_path = pg_catalog")
            _require_owner(conn)
            conn.execute(
                "SELECT set_config('quantcore.tenant_id', %s, true)", (str(user.tenant_id),)
            )
            conn.execute(
                "INSERT INTO personal.users (tenant_id, account_id, issuer, subject) "
                "VALUES (%s, %s, %s, %s)",
                (user.tenant_id, user.account_id, user.issuer, user.subject),
            )
            conn.execute(
                "INSERT INTO personal.tenant_streams (tenant_id, last_sequence) VALUES (%s, 1)",
                (user.tenant_id,),
            )
            conn.execute(
                """
                INSERT INTO personal.installations
                    (tenant_id, id, display_name, revision, updated_at)
                VALUES (%s, %s, %s, 1, clock_timestamp())
                """,
                (user.tenant_id, installation.id, installation.display_name),
            )
            conn.execute(
                """
                INSERT INTO personal.changes
                    (tenant_id, sequence, entity_kind, entity_id, revision, deleted)
                VALUES (%s, 1, 'installations', %s, 1, false)
                """,
                (user.tenant_id, installation.id),
            )
            conn.execute(
                """
                INSERT INTO personal.access_audit (tenant_id, sequence, installation_id, action)
                VALUES (%s, 1, %s, 'INSTALLATION_REGISTERED')
                """,
                (user.tenant_id, installation.id),
            )
    except psycopg.IntegrityError:
        raise PersonalConstraintError() from None
    except psycopg.Error:
        raise PersonalStorageError() from None
    return TrustedTenantContext(
        tenant_id=user.tenant_id, account_id=user.account_id, installation_id=installation.id
    )
