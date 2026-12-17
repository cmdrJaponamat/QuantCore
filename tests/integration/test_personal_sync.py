"""Real PostgreSQL and Central API, trusted Lua fixture, offline client transport."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4, uuid5

import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("psycopg")

import os  # noqa: E402
import shutil  # noqa: E402
import subprocess  # noqa: E402

from fastapi.testclient import TestClient  # noqa: E402

from quantcore.api.auth import TestSessions  # noqa: E402
from quantcore.api.server import create_app  # noqa: E402
from quantcore.api.settings import APISettings  # noqa: E402
from quantcore.api.sync import SyntheticSyncAdmission  # noqa: E402
from quantcore.central_contract import Mutation, Resource, Scope  # noqa: E402
from quantcore.client.credentials import MemoryVault  # noqa: E402
from quantcore.client.models import ClientError, OutboxState, TestCredential  # noqa: E402
from quantcore.client.service import QuantCoreClient  # noqa: E402
from quantcore.client.settings import ClientSettings  # noqa: E402
from quantcore.connectors.wow_forever.bridge import WoWBridge, _mutations  # noqa: E402
from quantcore.connectors.wow_forever.contracts import SAVED_FILE, CharacterConfirmation  # noqa: E402
from quantcore.connectors.wow_forever.files import BridgeSettings  # noqa: E402
from quantcore.connectors.wow_forever.parser import parse_capture  # noqa: E402
from quantcore.personal.models import (  # noqa: E402
    Balance,
    Character,
    ClientInstallation,
    GameProfile,
    InventoryPosition,
    PersonalConsent,
)
from quantcore.personal.postgres import PostgresPersonalStore  # noqa: E402
from quantcore.personal.sync_contract import CONSENT_VERSION, MutationBatch, SyncMutation  # noqa: E402

PREFIX = "/api/v1/personal"
HERE = Path(__file__).resolve().parents[2]


def _headers(token):
    return {"Authorization": f"Bearer {token}"}


def _consent(repo, *, granted=True, revision=0, key=None):
    value = PersonalConsent(
        id=key or uuid4(), purpose="PERSONAL_SYNC", policy_version=CONSENT_VERSION, granted=granted
    )
    repo.put(value, base_revision=revision, mutation_id=uuid4())
    return value.id


def _profile(repo, name):
    profile = GameProfile(id=uuid4(), game_namespace="wow-forever", display_name=name)
    repo.put(profile, base_revision=0, mutation_id=uuid4())
    return profile.id


@pytest.fixture
def sync(database, actors):
    _, runtime, _ = database
    a, b = actors
    store = PostgresPersonalStore(runtime)
    sessions = TestSessions()
    admitted = SyntheticSyncAdmission()
    for actor in actors:
        admitted.enroll(actor.tenant_id)
    app = create_app(
        store, settings=APISettings(_env_file=None), sessions=sessions, sync_admission=admitted
    )
    with TestClient(app) as http:
        second = ClientInstallation(id=uuid4(), display_name="Second synthetic installation")
        with store.transaction(a) as repo:
            a_consent = _consent(repo)
            a_profile = _profile(repo, "First profile")
            repo.put(second, base_revision=0, mutation_id=uuid4())
        with store.transaction(b) as repo:
            _consent(repo)
            b_profile = _profile(repo, "Other tenant")
        a2 = a.model_copy(update={"installation_id": second.id})
        yield http, store, sessions, admitted, a, a2, b, a_profile, b_profile, a_consent


def _lua_fixture():
    lua = shutil.which("lua5.1") or shutil.which("lua")
    if lua is None:
        if os.environ.get("QUANTCORE_REQUIRE_LUA") == "1":
            pytest.fail("The end-to-end addon test requires Lua")
        pytest.skip("Optional Lua runtime is unavailable")
    return subprocess.run(
        [
            lua,
            str(HERE / "tests/client/fixtures/verify_addon.lua"),
            str(HERE / "addons/QuantCoreForever" / SAVED_FILE),
            "synthetic",
        ],
        check=True,
        capture_output=True,
        timeout=5,
    ).stdout


def test_addon_batch_recovery_conflict_partial_and_device_revocation(sync, tmp_path):
    http, store, sessions, allowed, a, a2, b, profile, _, _ = sync
    root = tmp_path / "_forever_"
    (root / "Interface/AddOns").mkdir(parents=True)
    file = root / "WTF/Account/Test/SavedVariables" / SAVED_FILE
    file.parent.mkdir(parents=True)
    now = datetime.fromtimestamp(1797499000, UTC)
    bridge = WoWBridge(BridgeSettings(_env_file=None, roots=(root,)), clock=lambda: now)
    original = _lua_fixture()
    assert b"Player-TEST-1" in original
    second = original.replace(b"1797498000", b"1797498002").replace(
        b'"capture_seq"] = 1', b'"capture_seq"] = 2'
    )
    second = second.replace(b'"900"', b'"901"')
    partial = second.replace(b"1797498002", b"1797498003").replace(
        b'"capture_seq"] = 2', b'"capture_seq"] = 3'
    )
    # In the third capture no bag observations are present, as from an unavailable bag API.
    capture = parse_capture(partial, bridge.settings)
    partial = _minimal_partial(partial, capture)
    other_character = original.replace(b"Player-TEST-1", b"Player-TEST-2")
    fixtures = [original, second, partial, other_character]
    approved_items, fingerprints, confirmations = [], [], []
    for data in fixtures:
        file.write_bytes(data)
        known = parse_capture(data, bridge.settings)
        preview = bridge.preview(root, file)
        fingerprints.append(preview.fingerprint)
        confirmed = CharacterConfirmation(
            game_profile_id=profile,
            character_ref_local=preview.character.character_ref_local,
            region="EU",
        )
        confirmations.append(confirmed)
        character_id = uuid5(profile, f"wow-forever:True:{known.character.character_ref_local}")
        approved_items.extend(
            SyncMutation(resource=resource, mutation=mutation)
            for resource, mutation in _mutations(known, confirmed, character_id)
        )
    allowed.enroll(a.tenant_id, tuple(approved_items))
    tokens = {x.installation_id: sessions.issue(x, frozenset(Scope)) for x in (a, a2, b)}
    vault = MemoryVault()
    wire = {"offline": False, "drop_reply": False}

    def send(req):
        if wire["offline"]:
            raise httpx.ConnectError("fixture disconnected", request=req)
        result = http.request(req.method, str(req.url), headers=req.headers, content=req.content)
        if req.url.path.endswith("/mutations") and wire["drop_reply"]:
            wire["drop_reply"] = False
            raise httpx.ReadTimeout("fixture response lost", request=req)
        return httpx.Response(result.status_code, headers=result.headers, content=result.content)

    expiry = datetime.now(UTC) + timedelta(minutes=5)

    def start(actor):
        return QuantCoreClient(
            ClientSettings(
                _env_file=None,
                database=tmp_path / f"{actor.installation_id}.sqlite",
                retry_attempts=1,
            ),
            vault=vault,
            transport=httpx.MockTransport(send),
            clock=lambda: now,
            approved_sync_fingerprints=frozenset(fingerprints),
        )

    def activate(client, actor):
        client.activate(TestCredential(token=tokens[actor.installation_id], expires_at=expiry))

    def import_known(client, i):
        file.write_bytes(fixtures[i])
        result = bridge.import_snapshot(
            client, root, file, confirmations[i], expected_fingerprint=fingerprints[i]
        )
        assert result.status == "IMPORTED"
        client.admit_sync_fixture(
            result.character_id, fingerprints[i], consent_version=CONSENT_VERSION
        )
        return result

    with start(a) as client:
        activate(client, a)
        assert client.pull_sync().mode == "BOOTSTRAP"
        file.write_bytes(
            original.replace(b'["synthetic"] = true', b'["synthetic"] = false').replace(
                b'["time_basis"] = "synthetic"', b'["time_basis"] = "server"'
            )
        )
        preview = bridge.preview(root, file)
        held = bridge.import_snapshot(
            client, root, file, confirmations[0], expected_fingerprint=preview.fingerprint
        )
        with pytest.raises(ClientError, match="ACCESS_DENIED"):
            client.admit_sync_fixture(
                held.character_id, preview.fingerprint, consent_version=CONSENT_VERSION
            )
        assert client.push_sync().acknowledged == 0
        # The real-labelled rows remain local and use a separate character identity.
        first = import_known(client, 0)
        wire["offline"] = True
        with pytest.raises(ClientError, match="OFFLINE"):
            client.push_sync()
        wire.update(offline=False, drop_reply=True)
        with pytest.raises(ClientError, match="OFFLINE"):
            client.push_sync()
        assert sum(entry.state == OutboxState.PENDING for entry in client.queued()) == 4

    with start(a) as client, start(a2) as replica, start(b) as unrelated:
        assert client.push_sync().acknowledged == 4
        assert all(entry.state == OutboxState.HELD for entry in client.queued())
        activate(replica, a2)
        assert any(row.entity_id == first.character_id for row in replica.pull_sync().items)
        activate(unrelated, b)
        assert all(row.entity_id != first.character_id for row in unrelated.pull_sync().items)
        import_known(client, 1)
        with store.transaction(a2) as repo:
            (current_balance,) = repo.list(Balance)
            inventory = repo.list(InventoryPosition)[0].value
            repo.put(
                current_balance.value.model_copy(
                    update={
                        "amount": Decimal("777"),
                        "observed_at": current_balance.value.observed_at + timedelta(seconds=1),
                    }
                ),
                base_revision=current_balance.revision,
                mutation_id=uuid4(),
            )
        with pytest.raises(ClientError, match="CONFLICT"):
            # A second snapshot may not replace admitted drafts before they are acknowledged.
            file.write_bytes(partial)
            bridge.import_snapshot(
                client, root, file, confirmations[2], expected_fingerprint=fingerprints[2]
            )
        result = client.push_sync()
        assert (result.acknowledged, result.conflicts, result.rejected) == (1, 1, 0)
        # The second replica sees the latest accepted balance using delta rather than bootstrap.
        assert replica.pull_sync().mode == "DELTA"
        client.pull_sync()
        (conflict,) = [entry for entry in client.queued() if entry.state == OutboxState.CONFLICT]
        assert conflict.state == OutboxState.CONFLICT
        client.resolve_sync(conflict.mutation.mutation_id, keep_server=False)
        assert client.push_sync().acknowledged == 1
        import_known(client, 2)
        assert client.push_sync().rejected == 0
        import_known(client, 3)
        assert client.push_sync().acknowledged == 4
        with store.transaction(a) as repo:
            assert len(repo.list(Character)) == 2
            assert repo.get(InventoryPosition, inventory.id) is not None
            repo.revoke_installation(a2.installation_id, base_revision=1, mutation_id=uuid4())
        with pytest.raises(ClientError, match="DEVICE_REVOKED"):
            replica.pull_sync()
        with pytest.raises(ClientError, match="SESSION_REQUIRED"):
            replica.queued()


def _minimal_partial(original, parsed):
    # The fixture serializer emits a nested array before its next root-level field.
    import re

    replaced = re.sub(
        rb'\["bags"\] = .*?(?=\["capture_id"\])',
        b'["bags"] = {},\n',
        original,
        count=1,
        flags=re.S,
    )
    assert replaced != original and parsed.bags
    return replaced


def test_cursor_scope_watermark_tombstone_and_consent_epoch(sync):
    http, store, sessions, _, a, a2, b, _, _, consent = sync
    ha, hb, ha2 = (_headers(sessions.issue(actor, frozenset(Scope))) for actor in (a, b, a2))
    first = http.get(PREFIX + "/bootstrap", headers=ha)
    assert first.status_code == 200
    cursor = first.json()["next_cursor"]
    for headers in (hb, ha2):
        bad = http.get(PREFIX + "/changes", params={"cursor": cursor}, headers=headers)
        assert bad.status_code == 410
    with store.transaction(a) as repo:
        first_id = _profile(repo, "First after watermark")
        second_id = _profile(repo, "Second after watermark")
    page = http.get(PREFIX + "/changes", params={"cursor": cursor, "limit": 1}, headers=ha)
    assert page.status_code == 200 and page.json()["has_more"]
    assert page.json()["items"][0]["entity_id"] == str(first_id)
    next_cursor = page.json()["next_cursor"]
    with store.transaction(a) as repo:
        current = repo.get(GameProfile, second_id)
        repo.put(
            current.value.model_copy(update={"display_name": "Updated after window"}),
            base_revision=1,
            mutation_id=uuid4(),
        )
    page = http.get(PREFIX + "/changes", params={"cursor": next_cursor, "limit": 1}, headers=ha)
    assert page.status_code == 200 and not page.json()["has_more"]
    assert page.json()["items"][0]["revision"] == 1
    fresh = page.json()["next_cursor"]
    with store.transaction(a) as repo:
        repo.delete(GameProfile, first_id, base_revision=1, mutation_id=uuid4())
    page = http.get(PREFIX + "/changes", params={"cursor": fresh}, headers=ha)
    assert [row["revision"] for row in page.json()["items"]] == [2, 2]
    assert page.json()["items"][1]["value"] is None
    with store.transaction(a) as repo:
        _consent(repo, granted=False, revision=1, key=consent)
    blocked = http.get(PREFIX + "/changes", params={"cursor": fresh}, headers=ha)
    assert blocked.status_code == 403
    assert blocked.json()["error"]["code"] == "SYNC_CONSENT_REQUIRED"
    with store.transaction(a) as repo:
        _consent(repo, granted=True, revision=2, key=consent)
    assert http.get(PREFIX + "/changes", params={"cursor": fresh}, headers=ha).status_code == 410


def test_server_admission_batch_conflict_and_cross_tenant_links(sync):
    http, _, sessions, allowed, a, _, b, profile, foreign_profile, _ = sync
    token = _headers(sessions.issue(a, frozenset(Scope)))

    def character(parent, *, base=0):
        return SyncMutation(
            resource=Resource.CHARACTERS,
            mutation=Mutation(
                mutation_id=uuid4(),
                base_revision=base,
                value=Character(
                    id=uuid4(), profile_id=parent, display_name="Synthetic", region="EU"
                ),
            ),
        )

    valid, foreign, stale = (
        character(profile),
        character(foreign_profile),
        character(profile, base=1),
    )
    batch = MutationBatch(batch_id=uuid4(), items=(valid, foreign, stale))
    response = http.post(PREFIX + "/mutations", headers=token, json=batch.model_dump(mode="json"))
    assert response.status_code == 403 and response.json()["error"]["code"] == "SYNC_NOT_ADMITTED"
    allowed.enroll(a.tenant_id, batch.items)
    response = http.post(PREFIX + "/mutations", headers=token, json=batch.model_dump(mode="json"))
    assert response.status_code == 200, response.text
    assert [item["status"] for item in response.json()["items"]] == [
        "ACCEPTED",
        "REJECTED",
        "CONFLICT",
    ]
    changed = batch.model_copy(update={"items": (valid,)})
    assert (
        http.post(
            PREFIX + "/mutations", headers=token, json=changed.model_dump(mode="json")
        ).status_code
        == 409
    )
    denied = http.get(
        f"{PREFIX}/characters/{valid.mutation.value.id}",
        headers=_headers(sessions.issue(b, frozenset(Scope))),
    )
    assert denied.status_code == 404
