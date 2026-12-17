"""Disposable PostgreSQL shared by personal and Central API integration tests."""

import os
import shutil
import subprocess
from collections.abc import Iterator
from pathlib import Path
from secrets import token_urlsafe
from tempfile import TemporaryDirectory
from uuid import uuid4

import pytest


@pytest.fixture(scope="session")
def postgres_admin() -> Iterator[str]:
    pytest.importorskip("psycopg")
    from psycopg.conninfo import make_conninfo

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
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    from quantcore.personal.admin import apply_migrations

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
    from quantcore.personal.admin import provision_user

    owner, _, _ = database
    return tuple(
        provision_user(owner, issuer="synthetic", subject=str(uuid4()), installation_name=label)
        for label in ("test-a", "test-b")
    )
