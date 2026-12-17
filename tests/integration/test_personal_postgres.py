"""Exercise the personal store against a disposable PostgreSQL cluster or CI service."""

import os
import shutil
import subprocess
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from secrets import token_urlsafe
from tempfile import TemporaryDirectory
from threading import Event
from uuid import uuid4

import pytest

from quantcore.personal.models import (
    AssetRef,
    Balance,
    Character,
    ClientInstallation,
    GameProfile,
    InventoryPosition,
    PersonalConsent,
    PersonalListing,
    PersonalTransaction,
    Portfolio,
    PortfolioPosition,
    UserPreferences,
    Wallet,
)
from quantcore.personal.repository import (
    AccessDenied,
    IdempotencyConflict,
    PersonalConstraintError,
    PersonalStorageError,
    RevisionConflict,
)

if os.environ.get("QUANTCORE_REQUIRE_POSTGRES_TESTS") != "1":
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")

import psycopg  # noqa: E402
from psycopg import sql  # noqa: E402
from psycopg.conninfo import conninfo_to_dict, make_conninfo  # noqa: E402

from quantcore.personal.admin import apply_migrations, provision_user  # noqa: E402
from quantcore.personal.postgres import PostgresPersonalStore  # noqa: E402


@pytest.fixture(scope="session")
def postgres_admin() -> Iterator[str]:
    dsn = os.environ.get("QUANTCORE_TEST_POSTGRES_ADMIN_DSN")
    if dsn:
        yield dsn
        return
    bindir = os.environ.get("QUANTCORE_TEST_PG_BINDIR")
    initdb = str(Path(bindir) / "initdb") if bindir else shutil.which("initdb")
    pg_ctl = str(Path(bindir) / "pg_ctl") if bindir else shutil.which("pg_ctl")
    if not initdb or not pg_ctl:
        if bindir or os.environ.get("QUANTCORE_REQUIRE_POSTGRES_TESTS") == "1":
            pytest.fail("PostgreSQL binaries or a disposable CI service are required")
        pytest.skip("Set QUANTCORE_TEST_PG_BINDIR or use a disposable PostgreSQL service")
    with TemporaryDirectory(prefix="qc-pg-") as directory:
        root = Path(directory)
        cluster = root / "cluster"
        subprocess.run(
            [
                initdb,
                "-D",
                str(cluster),
                "--no-locale",
                "--encoding=UTF8",
                "--username=postgres",
                "--auth-local=trust",
                "--auth-host=reject",
            ],
            check=True,
            capture_output=True,
        )
        subprocess.run(
            [
                pg_ctl,
                "-D",
                str(cluster),
                "-l",
                str(root / "server.log"),
                "-o",
                f"-c listen_addresses='' -k {root}",
                "-w",
                "start",
            ],
            check=True,
            capture_output=True,
        )
        try:
            yield make_conninfo(host=str(root), dbname="postgres", user="postgres")
        finally:
            subprocess.run(
                [pg_ctl, "-D", str(cluster), "-m", "fast", "-w", "stop"],
                check=True,
                capture_output=True,
            )


@pytest.fixture(scope="session")
def database(postgres_admin) -> Iterator[tuple[str, str, str]]:
    database = f"qc_personal_{uuid4().hex}"
    owner = "quantcore_personal_owner"
    runtime = "quantcore_personal_runtime"
    passwords = {owner: token_urlsafe(24), runtime: token_urlsafe(24)}
    with psycopg.connect(postgres_admin, autocommit=True) as conn:
        for role, password in passwords.items():
            conn.execute(
                sql.SQL("""
                CREATE ROLE {} LOGIN PASSWORD {} NOSUPERUSER NOBYPASSRLS NOCREATEROLE NOCREATEDB
            """).format(sql.Identifier(role), sql.Literal(password))
            )
        conn.execute(
            sql.SQL("CREATE DATABASE {} OWNER {}").format(
                sql.Identifier(database), sql.Identifier(owner)
            )
        )
        try:
            base = conninfo_to_dict(postgres_admin)
            base["dbname"] = database
            owner_dsn, runtime_dsn = (
                make_conninfo(**(base | {"user": role, "password": passwords[role]}))
                for role in (owner, runtime)
            )
            apply_migrations(owner_dsn)
            yield owner_dsn, runtime_dsn, make_conninfo(**base)
        finally:
            conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))
            for role in (runtime, owner):
                conn.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


@pytest.fixture()
def actors(database):
    owner, _, _ = database
    return tuple(
        provision_user(owner, issuer="synthetic", subject=str(uuid4()), installation_name=label)
        for label in ("test-a", "test-b")
    )


def put(repo, value, revision=0, key=None):
    return repo.put(value, base_revision=revision, mutation_id=key or uuid4())


def scope(conn, actor):
    conn.execute("SELECT set_config('quantcore.tenant_id', %s, true)", (str(actor.tenant_id),))


def test_round_trip_types_money_and_utc(database, actors):
    _, runtime, _ = database
    a, _ = actors
    money = AssetRef(namespace="fiat", asset_id="USD")
    copper = AssetRef(namespace="wow-forever", asset_id="copper")
    item = AssetRef(namespace="wow-forever", asset_id="item-42", variant_id="sample")
    token = AssetRef(namespace="crypto", asset_id="TEST")
    profile1 = GameProfile(id=uuid4(), game_namespace="wow-forever", display_name="Test")
    profile2 = profile1.model_copy(update={"id": uuid4()})
    char1 = Character(id=uuid4(), profile_id=profile1.id, display_name="Test", region="EU")
    char2 = char1.model_copy(update={"id": uuid4()})
    char3 = char1.model_copy(update={"id": uuid4(), "profile_id": profile2.id})
    portfolio1 = Portfolio(id=uuid4(), display_name="Test", quote_currency=money)
    portfolio2 = portfolio1.model_copy(update={"id": uuid4()})
    wallet = Wallet(id=uuid4(), character_id=char1.id, display_name="Test")
    time = datetime(2026, 12, 17, 15, tzinfo=timezone(timedelta(hours=3)))
    balance = Balance(
        id=uuid4(),
        wallet_id=wallet.id,
        currency=copper,
        amount="10000.000000000000000001",
        observed_at=time,
    )
    transaction = PersonalTransaction(
        id=uuid4(),
        portfolio_id=portfolio1.id,
        kind="PURCHASE",
        asset=token,
        quantity="0.000000000000000001",
        currency=money,
        unit_price="12.000000000000000001",
        evidence_kind="MANUAL",
        occurred_at=time,
    )
    values = (
        profile1,
        profile2,
        char1,
        char2,
        char3,
        portfolio1,
        portfolio2,
        wallet,
        balance,
        PortfolioPosition(id=uuid4(), portfolio_id=portfolio2.id, asset=token, quantity="-0.6"),
        InventoryPosition(
            id=uuid4(), character_id=char1.id, location_key="bags", asset=item, quantity=2
        ),
        transaction,
        transaction.model_copy(update={"id": uuid4()}),
        PersonalListing(
            id=uuid4(),
            character_id=char2.id,
            asset=item,
            quantity=2,
            currency=copper,
            total_price=100,
            status="ACTIVE",
        ),
        UserPreferences(id=uuid4(), profile_id=profile2.id, locale="ru"),
        PersonalConsent(id=uuid4(), purpose="PERSONAL_SYNC", policy_version="one", granted=False),
    )
    with PostgresPersonalStore(runtime) as storage:
        with storage.transaction(a) as repo:
            assert repo.get_user().account_id == a.account_id
            for value in values:
                assert put(repo, value).revision == 1
        with storage.transaction(a) as repo:
            for value in values:
                stored = repo.get(type(value), value.id)
                assert stored.value == value
                assert stored.updated_at.tzinfo == UTC
            value = repo.get(Balance, balance.id).value
            assert value.amount == Decimal("10000.000000000000000001")
            assert value.observed_at == time.astimezone(UTC)
            assert len(repo.list(Character)) == 3
            assert len(repo.list(GameProfile)) == len(repo.list(Portfolio)) == 2


def test_rls_crud_composite_fk_and_role_boundaries(database, actors):
    owner, runtime, _ = database
    a, b = actors
    profile = GameProfile(id=uuid4(), game_namespace="wow-forever", display_name="Synthetic")
    with PostgresPersonalStore(runtime, max_connections=1) as storage:
        with storage.transaction(a) as repo:
            put(repo, profile)
        with storage.transaction(b) as repo:
            assert repo.get(GameProfile, profile.id) is None
            assert not repo.list(GameProfile)
            with pytest.raises(RevisionConflict):
                repo.delete(GameProfile, profile.id, base_revision=1, mutation_id=uuid4())
            with pytest.raises(PersonalConstraintError):
                put(
                    repo,
                    Character(id=uuid4(), profile_id=profile.id, region="EU", display_name="Cross"),
                )
            assert repo.changes().high_watermark == 1
        with storage.transaction(a) as repo:
            assert repo.get(GameProfile, profile.id).revision == 1

    with psycopg.connect(runtime, autocommit=True) as conn:
        with conn.transaction():
            scope(conn, b)
            assert conn.execute("SELECT id FROM personal.game_profiles").fetchall() == []
            assert (
                conn.execute("UPDATE personal.game_profiles SET display_name = 'x'").rowcount == 0
            )
            assert conn.execute("DELETE FROM personal.game_profiles").rowcount == 0
            with pytest.raises(psycopg.errors.InsufficientPrivilege), conn.transaction():
                conn.execute(
                    """
                    INSERT INTO personal.game_profiles
                    VALUES (%s, %s, 'test', 'test', 1, clock_timestamp())
                """,
                    (a.tenant_id, uuid4()),
                )
        assert conn.execute("SELECT id FROM personal.game_profiles").fetchall() == []
        for statement in (
            "SET ROLE quantcore_personal_owner",
            "TRUNCATE personal.game_profiles",
            "ALTER TABLE personal.game_profiles DISABLE ROW LEVEL SECURITY",
            "SELECT name FROM personal.schema_migrations",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(statement)
        with conn.transaction():
            scope(conn, a)
            conn.execute("SET LOCAL row_security = off")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute("SELECT id FROM personal.game_profiles")
    with psycopg.connect(owner) as conn:
        assert not conn.execute("SELECT id FROM personal.game_profiles").fetchall()
    with PostgresPersonalStore(owner) as store, pytest.raises(AccessDenied):
        with store.transaction(a):
            pytest.fail("Migration credentials cannot be used as runtime")


def test_pooled_connection_resets_after_commit_denial_and_rollback(database, actors):
    _, runtime, _ = database
    a, b = actors
    wrong_owner = a.model_copy(update={"account_id": b.account_id})
    wrong_installation = a.model_copy(update={"installation_id": b.installation_id})
    profile = GameProfile(id=uuid4(), game_namespace="wow-forever", display_name="Rollback")
    with PostgresPersonalStore(runtime, max_connections=1) as store:
        pids = []
        for actor in (a, wrong_owner, b, wrong_installation, a):
            with store._pool.connection() as conn:
                row = conn.execute(
                    "SELECT pg_backend_pid() AS pid, personal.current_tenant() AS tenant"
                ).fetchone()
                pids.append(row["pid"])
                assert row["tenant"] is None
            if actor in (wrong_owner, wrong_installation):
                with pytest.raises(AccessDenied), store.transaction(actor):
                    pytest.fail("Untrusted account or installation admitted")
            else:
                with (
                    pytest.raises(RuntimeError, match="rollback"),
                    store.transaction(actor) as repo,
                ):
                    assert repo.get(GameProfile, profile.id) is None
                    put(repo, profile)
                    raise RuntimeError("rollback")
        assert len(set(pids)) == 1
        with store.transaction(a) as repo:
            assert repo.get(GameProfile, profile.id) is None
            assert repo.changes().high_watermark == 1
        with pytest.raises(AccessDenied):
            repo.get(GameProfile, profile.id)


def test_changes_conflicts_idempotency_tombstones_and_savepoints(database, actors):
    _, runtime, _ = database
    a, b = actors
    profile = GameProfile(id=uuid4(), game_namespace="wow-forever", display_name="Before")
    after = profile.model_copy(update={"display_name": "After"})
    key = uuid4()
    with PostgresPersonalStore(runtime) as store:
        with store.transaction(a) as repo:
            created = put(repo, profile, key=key)
            assert put(repo, profile, key=key).model_copy(update={"replayed": False}) == created
            with pytest.raises(IdempotencyConflict):
                put(repo, after, key=key)
            with pytest.raises(RevisionConflict):
                put(repo, after)
            rev2 = put(repo, after, revision=1)
            assert rev2.sequence == created.sequence + 1
            first = repo.changes(limit=1)
        with store.transaction(a) as repo:
            tombstone = repo.delete(GameProfile, profile.id, base_revision=2, mutation_id=uuid4())
            second = repo.changes(after=first.changes[-1].sequence, through=first.high_watermark)
            assert [r.revision for r in second.changes] == [1, 2]
            assert repo.changes(after=first.high_watermark).changes[0].deleted
            assert tombstone.revision == 3
            with pytest.raises(RevisionConflict):
                put(repo, profile)
            assert repo.get(GameProfile, profile.id) is None
        with store.transaction(b) as repo:
            assert put(repo, profile, key=key).revision == 1
            assert repo.changes().high_watermark == 2


def test_confirmed_events_and_stale_observations(database, actors):
    _, runtime, _ = database
    a, _ = actors
    asset = AssetRef(namespace="test", asset_id="1")
    portfolio = Portfolio(id=uuid4(), display_name="Test", quote_currency=asset)
    wallet = Wallet(id=uuid4(), display_name="Test", portfolio_id=portfolio.id)
    time = datetime(2026, 1, 1, tzinfo=UTC)
    balance = Balance(
        id=uuid4(), wallet_id=wallet.id, currency=asset, amount="1.10", observed_at=time
    )
    event = PersonalTransaction(
        id=uuid4(),
        portfolio_id=portfolio.id,
        kind="PURCHASE",
        asset=asset,
        quantity=1,
        evidence_kind="PROVIDER_RECORD",
        source_event_ref="one",
    )
    with PostgresPersonalStore(runtime) as store, store.transaction(a) as repo:
        put(repo, portfolio)
        put(repo, wallet)
        key = uuid4()
        put(repo, balance, key=key)
        assert put(repo, balance.model_copy(update={"amount": Decimal("1.1")}), key=key).replayed
        with pytest.raises(RevisionConflict):
            put(
                repo,
                balance.model_copy(
                    update={"amount": Decimal(0), "observed_at": time - timedelta(1)}
                ),
                1,
            )
        put(repo, event)
        with pytest.raises(PersonalConstraintError):
            put(repo, event.model_copy(update={"id": uuid4()}))
        with pytest.raises(RevisionConflict):
            put(repo, event, revision=1)
        with pytest.raises(PersonalConstraintError):
            repo.delete(PersonalTransaction, event.id, base_revision=1, mutation_id=uuid4())
        put(
            repo,
            event.model_copy(
                update={
                    "kind": "CORRECTION",
                    "id": uuid4(),
                    "correction_of": event.id,
                    "source_event_ref": None,
                }
            ),
        )
        with pytest.raises(PersonalConstraintError):
            repo.delete(Portfolio, portfolio.id, base_revision=1, mutation_id=uuid4())
        assert repo.get(Portfolio, portfolio.id) is not None


def test_revoke_audit_and_purge_isolated_active_records(database, actors):
    _, runtime, admin = database
    a, b = actors
    second = ClientInstallation(id=uuid4(), display_name="Revoked")
    old = a.model_copy(update={"installation_id": second.id})
    profile = GameProfile(id=uuid4(), game_namespace="wow-forever", display_name="Synthetic")
    sale = AssetRef(namespace="test", asset_id="one")
    char = Character(id=uuid4(), profile_id=profile.id, display_name="Character", region="EU")
    with PostgresPersonalStore(runtime, max_connections=2) as store:
        with store.transaction(a) as repo:
            put(repo, profile)
            put(repo, char)
            put(
                repo,
                PersonalTransaction(
                    id=uuid4(),
                    character_id=char.id,
                    asset=sale,
                    kind="SALE",
                    quantity=1,
                    evidence_kind="MANUAL",
                ),
            )
            put(repo, second)
            put(
                repo,
                PersonalConsent(
                    id=uuid4(), purpose="MARKET_CONTRIBUTION", policy_version="1", granted=False
                ),
            )
        with store.transaction(b) as repo:
            put(repo, profile)
        with store.transaction(old) as repo:
            assert repo.get(Character, char.id) is not None
        with store.transaction(a) as repo:
            key = uuid4()
            assert (
                repo.revoke_installation(second.id, base_revision=1, mutation_id=key).revision == 2
            )
            assert repo.revoke_installation(second.id, base_revision=1, mutation_id=key).replayed
            assert repo.get(ClientInstallation, second.id).value.revoked_at is not None
            with pytest.raises(AccessDenied):
                put(repo, second, revision=2)
        with pytest.raises(AccessDenied), store.transaction(old):
            pytest.fail("Revoked installation admitted")
        with psycopg.connect(runtime, autocommit=True) as conn, conn.transaction():
            scope(conn, a)
            assert conn.execute("SELECT count(*) FROM personal.access_audit").fetchone() == (4,)
            assert conn.execute("""
                SELECT consent_purpose, consent_version, consent_granted
                FROM personal.access_audit WHERE action = 'CONSENT_CHANGED'
            """).fetchone() == ("MARKET_CONTRIBUTION", "1", False)
            with pytest.raises(psycopg.errors.CheckViolation), conn.transaction():
                conn.execute(
                    "UPDATE personal.installations SET revoked_at = NULL WHERE id = %s",
                    (second.id,),
                )
        with store.transaction(a) as repo:
            repo.purge_user()
            with pytest.raises(AccessDenied):
                repo.get_user()
        with pytest.raises(AccessDenied), store.transaction(a):
            pytest.fail("Deleted account admitted")
        with store.transaction(b) as repo:
            assert repo.get(GameProfile, profile.id) is not None
    with psycopg.connect(admin) as conn:
        for table in (
            "users",
            "game_profiles",
            "characters",
            "transactions",
            "consents",
            "changes",
            "mutation_receipts",
            "installations",
            "access_audit",
            "tenant_streams",
        ):
            assert (
                conn.execute(
                    sql.SQL("SELECT 1 FROM {} WHERE tenant_id = %s").format(
                        sql.Identifier("personal", table)
                    ),
                    (a.tenant_id,),
                ).fetchone()
                is None
            )


def test_same_tenant_serializes_updates_without_blocking_another(database, actors):
    _, runtime, _ = database
    a, b = actors
    profile = GameProfile(id=uuid4(), game_namespace="wow", display_name="Test")
    changed = profile.model_copy(update={"display_name": "Changed"})
    attempted = Event()
    with (
        PostgresPersonalStore(runtime, max_connections=3) as store,
        ThreadPoolExecutor() as threads,
    ):
        with store.transaction(a) as repo:
            put(repo, profile)

        def stale():
            attempted.set()
            with store.transaction(a) as repo:
                return put(repo, changed, revision=1)

        with store.transaction(a) as repo:
            confirmed = put(repo, changed, revision=1)
            pending = threads.submit(stale)
            assert attempted.wait(timeout=5)
            with store.transaction(b) as separate:
                assert put(separate, profile).sequence == 2
        with pytest.raises(RevisionConflict):
            pending.result(timeout=5)
        with store.transaction(a) as repo:
            assert repo.changes().high_watermark == confirmed.sequence


def test_migration_repeat_and_runtime_denial(database):
    owner, runtime, admin = database
    apply_migrations(owner)
    with pytest.raises(PersonalStorageError):
        apply_migrations(runtime)
    with psycopg.connect(admin) as conn:
        assert conn.execute("SELECT name FROM personal.schema_migrations").fetchall() == [
            ("001_initial.sql",)
        ]
        assert conn.execute("""
            SELECT bool_and(relrowsecurity AND relforcerowsecurity)
            FROM pg_class WHERE relnamespace = 'personal'::regnamespace
                AND relkind = 'r' AND relname <> 'schema_migrations'
        """).fetchone() == (True,)


@pytest.mark.parametrize("invalid", [float("inf"), 0.1, "1e-19", "100000000000000000000"])
def test_precision_boundaries_reject_invalid_values(invalid):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        Balance(
            id=uuid4(),
            wallet_id=uuid4(),
            currency=AssetRef(namespace="test", asset_id="unit"),
            amount=invalid,
        )


def test_database_rejects_rounded_money_and_runtime_has_no_market_access(database, actors):
    _, runtime, _ = database
    actor, _ = actors
    wallet = Wallet(id=uuid4(), display_name="Wallet")
    asset = AssetRef(namespace="test", asset_id="asset")
    with PostgresPersonalStore(runtime) as storage, storage.transaction(actor) as repo:
        put(repo, wallet)
        balance = Balance(id=uuid4(), wallet_id=wallet.id, currency=asset, amount=0)
        put(repo, balance)
    with psycopg.connect(runtime, autocommit=True) as conn, conn.transaction():
        scope(conn, actor)
        with pytest.raises(psycopg.errors.CheckViolation), conn.transaction():
            conn.execute("UPDATE personal.balances SET amount = 0.0000000000000000001")
        assert conn.execute("SELECT amount FROM personal.balances").fetchone() == (Decimal(0),)
        with pytest.raises(psycopg.errors.InsufficientPrivilege), conn.transaction():
            conn.execute("UPDATE personal.transactions SET quantity = 1")
