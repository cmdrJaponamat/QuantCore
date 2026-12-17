"""Portable synthetic tests, without importing the server or its storage."""

import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest

from quantcore.central_contract import Mutation, Resource
from quantcore.client.credentials import MemoryVault, OSVault
from quantcore.client.http import CentralAPI
from quantcore.client.models import ClientCode, ClientError, OutboxState, TestCredential
from quantcore.client.service import QuantCoreClient
from quantcore.client.settings import ClientSettings
from quantcore.client.sqlite import LocalStore

ORIGIN = datetime(2026, 12, 17, tzinfo=UTC)
RESOURCE = Resource.GAME_PROFILES


def credential(token_byte="a", *, expires_at=None):
    return TestCredential(
        token=token_byte * 43, expires_at=expires_at or ORIGIN + timedelta(minutes=10)
    )


def change(name="test-profile", revision=0, resource_id=None, operation_id=None):
    return Mutation(
        value=RESOURCE.model(
            id=resource_id or uuid4(), display_name=name, game_namespace="synthetic"
        ),
        base_revision=revision,
        mutation_id=operation_id or uuid4(),
    )


class CentralFixture:
    def __init__(self):
        self.now = ORIGIN
        self.accounts = {letter * 43: (str(uuid4()), str(uuid4())) for letter in ("a", "b", "c")}
        self.accounts["c" * 43] = self.accounts["a" * 43]
        self.records = {}
        self.receipts = {}
        self.revoked = set()
        self.offline = False
        self.lose_response = False
        self.block_market = False
        self.cache_allowed = True
        self.generation = uuid4()

    def request(self, request):
        if self.offline:
            raise httpx.ConnectError("sensitive-network-detail", request=request)
        token = request.headers["authorization"].removeprefix("Bearer ")
        if token not in self.accounts:
            return httpx.Response(401)
        if token in self.revoked:
            return httpx.Response(403)
        account, device = self.accounts[token]
        path = request.url.path
        if path.endswith("/me"):
            return httpx.Response(
                200, json=dict(account_id=account, installation_id=device, scopes=["personal:read"])
            )
        if path.endswith("/offers"):
            if self.block_market:
                return httpx.Response(503, json={"error": {"code": "DATA_UNAVAILABLE"}})
            return httpx.Response(
                200,
                json={
                    "generation": str(self.generation),
                    "as_of": ORIGIN.isoformat(),
                    "available_at": ORIGIN.isoformat(),
                    "expires_at": (ORIGIN + timedelta(seconds=30)).isoformat(),
                    "policy_version": "1",
                    "local_cache_allowed": self.cache_allowed,
                    "items": [],
                    "next_offset": None,
                },
            )
        identifier = path.rsplit("/", 1)[-1]
        key = (account, identifier)
        if request.method == "GET":
            if key not in self.records:
                return httpx.Response(404)
            return httpx.Response(200, json=self.records[key])
        payload = json.loads(request.content)
        mutation_id = (account, payload["mutation_id"])
        if mutation_id in self.receipts:
            return httpx.Response(200, json=self.receipts[mutation_id] | {"replayed": True})
        expected_revision = self.records.get(key, {}).get("revision", 0)
        if payload["base_revision"] != expected_revision:
            return httpx.Response(409)
        revision = expected_revision + 1
        self.records[key] = {
            "value": payload["value"],
            "revision": revision,
            "updated_at": self.now.isoformat(),
        }
        receipt = {
            "entity_id": identifier,
            "revision": revision,
            "sequence": len(self.receipts) + 1,
        }
        self.receipts[mutation_id] = receipt
        if self.lose_response:
            self.lose_response = False
            raise httpx.ReadTimeout("sensitive-network-detail", request=request)
        return httpx.Response(200, json=receipt)


@pytest.fixture
def local(tmp_path):
    vault, server = MemoryVault(), CentralFixture()
    settings = ClientSettings(_env_file=None, database=tmp_path / "client.sqlite", retry_attempts=1)

    def create():
        return QuantCoreClient(
            settings,
            vault=vault,
            transport=httpx.MockTransport(server.request),
            clock=lambda: server.now,
        )

    return create, server, vault, settings.database


def test_offline_restart_and_lost_ack_replays_same_mutation(local):
    create, server, _, _ = local
    draft = change()
    with create() as client:
        client.activate(credential())
        server.offline = True
        assert client.stage(RESOURCE, draft) is None
        assert client.stage(RESOURCE, draft) is None
        assert client.cached_personal(RESOURCE, draft.value.id).outbox_state == OutboxState.PENDING
        assert client.flush().stopped_on == ClientCode.OFFLINE
    with create() as client:
        assert client.queued()[0].mutation.value == draft.value
        server.offline = False
        server.lose_response = True
        assert client.flush().remaining == 1
    with create() as client:
        assert client.flush().acknowledged == 1
        assert client.queued() == ()
        assert client.stage(RESOURCE, draft).replayed
        assert len(server.receipts) == 1
        cached = client.cached_personal(RESOURCE, draft.value.id)
        assert cached.revision == 1 and cached.server_updated_at is None
        assert client.refresh_personal(RESOURCE, draft.value.id).server_updated_at == ORIGIN


def test_profile_switch_wipes_records_queue_and_credential(local):
    create, _, vault, path = local
    draft = change("synthetic-profile-to-wipe")
    with create() as client:
        client.activate(credential())
        client.stage(RESOURCE, draft)
        client.refresh_market()
        with create() as other_handle:
            client.activate(credential("b"))
            with pytest.raises(ClientError, match="PROFILE_CHANGED"):
                other_handle.queued()
        assert client.queued() == ()
        with pytest.raises(ClientError, match="CACHE_UNAVAILABLE"):
            client.cached_personal(RESOURCE, draft.value.id)
        with pytest.raises(ClientError, match="CACHE_UNAVAILABLE"):
            client.cached_market()
    assert len(vault._credentials) == 1
    assert b"synthetic-profile-to-wipe" not in path.read_bytes()
    assert credential("b").token.get_secret_value().encode() not in path.read_bytes()


def test_expiry_preserves_draft_for_same_identity_and_revoke_purges(local):
    create, server, vault, path = local
    draft = change("synthetic-draft-to-revoke")
    with create() as client:
        client.activate(credential(expires_at=ORIGIN + timedelta(seconds=1)))
        client.stage(RESOURCE, draft)
        server.now += timedelta(seconds=1)
        with pytest.raises(ClientError, match="SESSION_REQUIRED"):
            client.cached_personal(RESOURCE, draft.value.id)
        client.activate(credential("c"))
        assert len(client.queued()) == 1
        server.revoked.add("c" * 43)
        assert client.flush().stopped_on == ClientCode.DEVICE_REVOKED
        with pytest.raises(ClientError, match="SESSION_REQUIRED"):
            client.queued()
    assert not vault._credentials
    assert b"synthetic-draft-to-revoke" not in path.read_bytes()


def test_cache_expiry_policy_revocation_and_offline_mode(local):
    create, server, _, _ = local
    with create() as client:
        client.activate(credential())
        assert client.refresh_market().synthetic
        server.offline = True
        assert client.cached_market().generation == server.generation
        with pytest.raises(ClientError, match="OFFLINE"):
            client.refresh_market()
        server.now += timedelta(seconds=30)
        with pytest.raises(ClientError, match="CACHE_UNAVAILABLE"):
            client.cached_market()
        server.now = ORIGIN
        server.offline = False
        client.refresh_market()
        server.block_market = True
        with pytest.raises(ClientError, match="CACHE_UNAVAILABLE"):
            client.refresh_market()
        with pytest.raises(ClientError, match="CACHE_UNAVAILABLE"):
            client.cached_market()


def test_conflict_blocks_fifo_until_explicit_discard(local):
    create, _, _, _ = local
    conflict, next_change = change(revision=7), change()
    with create() as client:
        client.activate(credential())
        client.stage(RESOURCE, conflict)
        client.stage(RESOURCE, next_change)
        assert client.flush().stopped_on == ClientCode.CONFLICT
        assert client.queued()[0].state == OutboxState.CONFLICT
        assert client.flush().acknowledged == 0
        client.discard_blocked(conflict.mutation_id)
        assert client.flush().acknowledged == 1


def test_sqlite_migrates_v1_preserving_drafts_and_rejects_foreign_db(local, tmp_path):
    create, _, _, path = local
    draft = change()
    with create() as client:
        client.activate(credential())
        client.stage(RESOURCE, draft)
    with closing(sqlite3.connect(path)) as db:
        db.execute("DROP TABLE sync_tombstones")
        db.execute("DROP TABLE sync_state")
        db.execute("DROP TABLE local_imports")
        db.execute("ALTER TABLE outbox DROP COLUMN import_scope")
        db.execute("DROP TABLE market_cache")
        db.execute("PRAGMA user_version=1")
        db.commit()
    with create() as client:
        assert client.queued()[0].mutation.value == draft.value
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 4

    unrelated = tmp_path / "unrelated.sqlite"
    with closing(sqlite3.connect(unrelated)) as db:
        db.execute("CREATE TABLE unrelated(a INTEGER)")
        db.commit()
    with pytest.raises(ClientError, match="LOCAL_STORAGE"):
        LocalStore(unrelated)


def test_retry_budget_and_redirect_safety():
    clock = [0.0]
    calls = []

    def step(delay):
        clock[0] += delay

    def request(req):
        calls.append(req.url)
        return (
            httpx.Response(429, headers={"Retry-After": "1"})
            if len(calls) == 1
            else httpx.Response(307, headers={"Location": "https://not-our-server.example"})
        )

    with (
        CentralAPI(
            ClientSettings(_env_file=None),
            clock=lambda: ORIGIN,
            steady=lambda: clock[0],
            wait=step,
            transport=httpx.MockTransport(request),
        ) as api,
        pytest.raises(ClientError, match="REJECTED"),
    ):
        api.profile(credential())
    assert clock[0] == 1 and len(calls) == 2 and calls[0] == calls[1]

    def unbounded_retry(req):
        return httpx.Response(429, headers={"Retry-After": "86400"})

    with (
        CentralAPI(
            ClientSettings(_env_file=None),
            clock=lambda: ORIGIN,
            transport=httpx.MockTransport(unbounded_retry),
        ) as api,
        pytest.raises(ClientError, match="RATE_LIMITED") as failure,
    ):
        api.profile(credential())
    assert failure.value.retry_after == 86400


def test_client_imports_without_server_or_posix_storage():
    code = """
import sys
from quantcore.client.service import QuantCoreClient
assert QuantCoreClient is not None
assert not ({'duckdb', 'fastapi', 'uvicorn', 'psycopg'} & sys.modules.keys())
assert not any(mod.startswith(('quantcore.storage', 'quantcore.api')) for mod in sys.modules)
"""
    subprocess.run([sys.executable, "-c", code], check=True)


def test_os_vault_denies_unapproved_backend_and_redacts(monkeypatch, local):
    keyring = pytest.importorskip("keyring")
    monkeypatch.setattr(keyring, "get_keyring", lambda: object())
    with pytest.raises(ClientError, match="VAULT_UNAVAILABLE"):
        OSVault()

    fake = type("WinVaultKeyring", (), {"__module__": "keyring.backends.Windows"})
    backend = fake()
    values = {}
    backend.set_password = lambda service, key, value: values.update({(service, key): value})
    backend.get_password = lambda service, key: values.get((service, key))
    backend.delete_password = lambda service, key: values.pop((service, key))
    monkeypatch.setattr(keyring, "get_keyring", lambda: backend)
    vault, slot, secret = OSVault(), uuid4(), credential()
    vault.put(slot, secret)
    assert vault.get(slot).token == secret.token
    assert secret.token.get_secret_value() not in repr(secret)
    assert secret.token.get_secret_value() not in secret.model_dump_json()
    vault.remove(slot)
    assert vault.get(slot) is None

    create, server, _, _ = local
    with create() as client:
        client.activate(secret)
        server.offline = True
        with pytest.raises(ClientError) as error:
            client.validate_session()
        assert "sensitive-network-detail" not in str(error.value)


def test_market_storage_requires_explicit_permission(local):
    create, server, _, _ = local
    with create() as client:
        client.activate(credential())
        server.cache_allowed = False
        assert not client.refresh_market().local_cache_allowed
        with pytest.raises(ClientError, match="CACHE_UNAVAILABLE"):
            client.cached_market()


def test_vault_failure_and_localization_modes(monkeypatch, local):
    create, server, vault, _ = local
    with create() as client:
        client.activate(credential())
        draft = change()
        client.stage(RESOURCE, draft)

        def unavailable(*_):
            raise ClientError(ClientCode.VAULT_UNAVAILABLE)

        monkeypatch.setattr(vault, "put", unavailable)
        with pytest.raises(ClientError, match="VAULT_UNAVAILABLE"):
            client.activate(credential("b"))
        assert client.queued()[0].mutation.value == draft.value
        server.offline = True
        assert client.localize(ClientError(ClientCode.OFFLINE)) == "Server temporarily unavailable."

    with QuantCoreClient(
        ClientSettings(_env_file=None, database=local[-1], locale="ru"),
        vault=vault,
    ) as client:
        assert client.localize(ClientError(ClientCode.OFFLINE)) == "Сервер временно недоступен."


def test_failed_local_commit_preserves_outbox_for_server_replay(local):
    create, server, _, path = local
    draft = change()
    with create() as client:
        client.activate(credential())
        client.stage(RESOURCE, draft)
    with closing(sqlite3.connect(path)) as db:
        db.execute("""
            CREATE TRIGGER reject_cache BEFORE INSERT ON personal
            BEGIN SELECT RAISE(ABORT, 'fixture failure'); END
        """)
        db.commit()
    with create() as client:
        with pytest.raises(ClientError, match="LOCAL_STORAGE"):
            client.flush()
        assert len(client.queued()) == 1
        assert len(server.receipts) == 1
    with closing(sqlite3.connect(path)) as db:
        db.execute("DROP TRIGGER reject_cache")
        db.commit()
    with create() as client:
        assert client.flush().acknowledged == 1
        assert client.stage(RESOURCE, draft).replayed
        assert len(server.receipts) == 1


@pytest.mark.parametrize(
    "origin, allow_http",
    [
        ("http://example.test", True),
        ("http://127.0.0.1:8000", False),
        ("https://user:secret@example.test", False),
    ],
)
def test_origin_rejects_cleartext_or_credentials(origin, allow_http):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        ClientSettings(_env_file=None, origin=origin, allow_test_http=allow_http)


def test_delta_cursor_and_tombstone_are_atomic(local):
    from quantcore.personal.models import Record
    from quantcore.personal.sync_contract import SyncPage, SyncRow

    create, _, _, path = local
    draft = change()
    with create() as client:
        client.activate(credential())

    with LocalStore(path) as store:
        binding = store.binding()
        visible = SyncRow(
            resource=RESOURCE,
            entity_id=draft.value.id,
            revision=1,
            updated_at=ORIGIN,
            value=draft.value,
        )
        initial = SyncPage(
            mode="BOOTSTRAP", items=(visible,), next_cursor=uuid4(), has_more=False, as_of=ORIGIN
        )
        store.apply_sync_page(binding, None, initial, ORIGIN)
        delete = SyncPage(
            mode="DELTA",
            items=(visible.model_copy(update={"revision": 2, "value": None}),),
            next_cursor=uuid4(),
            has_more=False,
            as_of=ORIGIN,
        )
        with closing(sqlite3.connect(path)) as db:
            db.execute("""
                CREATE TRIGGER reject_cursor BEFORE INSERT ON sync_state
                BEGIN SELECT RAISE(ABORT, 'fixture failure'); END
            """)
        with pytest.raises(ClientError, match="LOCAL_STORAGE"):
            store.apply_sync_page(binding, initial.next_cursor, delete, ORIGIN)
        assert store.sync_cursor(binding) == initial.next_cursor
        assert store.personal(binding, RESOURCE, draft.value.id).value == draft.value
        with closing(sqlite3.connect(path)) as db:
            db.execute("DROP TRIGGER reject_cursor")
        store.apply_sync_page(binding, initial.next_cursor, delete, ORIGIN)
        # A late older read cannot recreate a deleted version.
        store.cache_personal(
            binding,
            RESOURCE,
            Record[RESOURCE.model](value=draft.value, revision=1, updated_at=ORIGIN),
            ORIGIN,
        )
        assert store.personal(binding, RESOURCE, draft.value.id) is None
        assert store.sync_cursor(binding) == delete.next_cursor
