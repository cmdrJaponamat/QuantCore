import os
import shutil
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from quantcore.central_contract import Mutation, Resource
from quantcore.client.credentials import MemoryVault
from quantcore.client.models import ClientError, OutboxState, TestCredential
from quantcore.client.service import QuantCoreClient
from quantcore.client.settings import ClientSettings
from quantcore.connectors.wow_forever.bridge import WoWBridge
from quantcore.connectors.wow_forever.contracts import (
    SAVED_FILE,
    BridgeError,
    CharacterConfirmation,
)
from quantcore.connectors.wow_forever.files import BridgeSettings, find_exports, installations
from quantcore.connectors.wow_forever.parser import parse_capture
from quantcore.personal.models import GameProfile

_FIXTURE = Path(__file__).parent / "fixtures" / SAVED_FILE
_SOURCE = _FIXTURE.read_bytes()
_NOW = datetime.fromtimestamp(1797498000, UTC)


@pytest.fixture
def export(tmp_path):
    root = tmp_path / "WoW путь with spaces" / "_forever_"
    (root / "Interface" / "AddOns").mkdir(parents=True)
    file = root / "WTF" / "Account" / "Synthetic" / "SavedVariables" / SAVED_FILE
    file.parent.mkdir(parents=True)
    file.write_bytes(_SOURCE)
    settings = BridgeSettings(_env_file=None, roots=(root.parent,))
    return root, file, settings


def test_discovery_parsing_and_confirmed_metadata(export):
    root, file, settings = export
    assert installations(settings) == (root,)
    assert find_exports(root, settings) == (file,)
    preview = WoWBridge(settings, clock=lambda: _NOW).preview(root, file)
    assert preview.character.realm == "Synthetic Realm"
    assert preview.character.name == "Испытатель"
    assert preview.character.faction == "Alliance"
    assert preview.observed_at == _NOW and preview.wallet_known
    assert preview.coverage == "partial_bags" and preview.item_slots == 1
    assert parse_capture(_SOURCE.replace(b"\n", b"\r\n"), settings).observed_at == _NOW
    escaped = _SOURCE.replace(b"Synthetic Realm", rb"Synthetic\032Realm")
    assert parse_capture(escaped, settings).character.realm == "Synthetic Realm"


@pytest.mark.parametrize(
    ("payload", "code"),
    [
        (_SOURCE[:-8], "RETRY_SNAPSHOT"),
        (_SOURCE + b"\nos.execute('anything')", "INVALID_FORMAT"),
        (
            _SOURCE.replace(b'["item_id"] = 1001', b'["item_id"] = os.execute("x")'),
            "INVALID_FORMAT",
        ),
        (_SOURCE.replace(b'["item_id"] = 1001', b'["item_id"] = 1000 + 1'), "INVALID_FORMAT"),
        (_SOURCE + _SOURCE, "INVALID_FORMAT"),
        (_SOURCE.replace(b'["wallet_copper"]', b'["schema_version"]'), "INVALID_FORMAT"),
        (
            _SOURCE.replace(b'["schema_version"] = 1', b'["schema_version"] = 2'),
            "UNSUPPORTED_VERSION",
        ),
        (_SOURCE.replace(b'["complete_record"] = true,', b""), "RETRY_SNAPSHOT"),
        (_SOURCE.replace(b'["synthetic"] = true', b'["synthetic"] = 1'), "INVALID_FORMAT"),
        (
            _SOURCE.replace(b'["coverage"] = "partial_bags"', b'["coverage"] = "observed_bags"'),
            "INVALID_FORMAT",
        ),
    ],
)
def test_untrusted_or_incomplete_lua_is_rejected(payload, code):
    with pytest.raises(BridgeError, match=code):
        parse_capture(payload, BridgeSettings(_env_file=None))


def test_limits_for_file_string_depth_and_nodes(export):
    root, file, settings = export
    file.write_bytes(b"a" * 2048)
    with pytest.raises(BridgeError, match="LIMIT_EXCEEDED"):
        WoWBridge(BridgeSettings(_env_file=None, roots=settings.roots, max_bytes=1024)).preview(
            root, file
        )
    for source, overrides in (
        (_SOURCE, {"max_nodes": 32}),
        (_SOURCE.replace(b"Synthetic Realm", b"a" * 300), {}),
        (b"QuantCoreExportV1 = " + b"{" * 20 + b"}" * 20, {}),
    ):
        with pytest.raises(BridgeError, match="LIMIT_EXCEEDED"):
            parse_capture(source, BridgeSettings(_env_file=None, **overrides))


def test_outside_root_and_symlinks_are_rejected(export, tmp_path):
    root, file, settings = export
    other = tmp_path / SAVED_FILE
    other.write_bytes(_SOURCE)
    with pytest.raises(BridgeError, match="INVALID_PATH"):
        WoWBridge(settings).preview(root, other)
    with pytest.raises(BridgeError, match="INVALID_PATH"):
        WoWBridge(settings).preview(root, file.parent / ".." / file.name)
    file.unlink()
    try:
        file.symlink_to(other)
    except OSError:
        if os.name == "nt":
            pytest.skip("Runner lacks permission to create a symbolic link")
        raise
    assert find_exports(root, settings) == ()
    with pytest.raises(BridgeError, match="INVALID_PATH"):
        WoWBridge(settings).preview(root, file)


@pytest.fixture
def client_factory(tmp_path):
    vault = MemoryVault()
    settings = ClientSettings(_env_file=None, database=tmp_path / "bridge.sqlite", retry_attempts=1)
    profiles = {key: (uuid4(), uuid4()) for key in ("a", "b")}
    calls = []

    def request(req):
        calls.append(req.method)
        account, device = profiles[req.headers["authorization"].split()[1][0]]
        return httpx.Response(
            200,
            json=dict(
                account_id=str(account),
                installation_id=str(device),
                scopes=["personal:read"],
            ),
        )

    def start():
        return QuantCoreClient(
            settings, vault=vault, transport=httpx.MockTransport(request), clock=lambda: _NOW
        )

    def activate(client, key="a"):
        client.activate(TestCredential(token=key * 43, expires_at=_NOW + timedelta(hours=1)))

    return start, activate, calls


def _profile(client):
    profile = GameProfile(id=uuid4(), game_namespace="wow-forever", display_name="Test")
    client.stage(
        Resource.GAME_PROFILES, Mutation(mutation_id=uuid4(), base_revision=0, value=profile)
    )
    return profile.id


def _confirmed(bridge, root, file, profile):
    preview = bridge.preview(root, file)
    confirmation = CharacterConfirmation(
        game_profile_id=profile,
        character_ref_local=preview.character.character_ref_local,
        region="EU",
    )
    return confirmation, preview.fingerprint


def test_imports_multiple_characters_deduplicates_and_isolates(export, client_factory):
    root, file, settings = export
    bridge = WoWBridge(settings, clock=lambda: _NOW)
    start, activate, _ = client_factory
    with start() as client:
        activate(client)
        profile = _profile(client)
        first, first_hash = _confirmed(bridge, root, file, profile)
        result = bridge.import_snapshot(client, root, file, first, expected_fingerprint=first_hash)
        assert result.status == "IMPORTED" and result.observations == 4
        gold = next(
            item.mutation.value for item in client.queued() if item.resource == Resource.BALANCES
        )
        assert str(gold.amount) == "9000000000000001"
        assert client.cached_personal(Resource.CHARACTERS, result.character_id).outbox_state == (
            OutboxState.HELD
        )
        file.write_bytes(_SOURCE.replace(b"Player-TEST-1", b"Player-TEST-2"))
        second, second_hash = _confirmed(bridge, root, file, profile)
        other = bridge.import_snapshot(client, root, file, second, expected_fingerprint=second_hash)
        assert other.character_id != result.character_id and len(client.queued()) == 9
    with start() as client:
        file.write_bytes(_SOURCE)
        repeat = bridge.import_snapshot(client, root, file, first, expected_fingerprint=first_hash)
        assert repeat.status == "DUPLICATE" and repeat.observations == 0
        assert len(client.queued()) == 9
        activate(client, "b")
        assert client.queued() == ()
        with pytest.raises(ClientError, match="CACHE_UNAVAILABLE"):
            bridge.import_snapshot(client, root, file, first, expected_fingerprint=first_hash)


def test_later_capture_replaces_held_batch_without_inventing_zeroes(export, client_factory):
    root, file, settings = export
    bridge = WoWBridge(settings, clock=lambda: _NOW)
    start, activate, _ = client_factory
    with start() as client:
        activate(client)
        profile = _profile(client)
        first, first_hash = _confirmed(bridge, root, file, profile)
        bridge.import_snapshot(client, root, file, first, expected_fingerprint=first_hash)
        update = (
            _SOURCE.replace(b"snapshot-one", b"snapshot-two")
            .replace(b'["capture_seq"] = 1', b'["capture_seq"] = 2')
            .replace(b'["wallet_copper"] = "9000000000000001",', b"")
            .replace(
                b'["state"] = "item", ["item_id"] = 1001, ["quantity"] = 2',
                b'["state"] = "unknown"',
            )
        )
        file.write_bytes(update)
        with pytest.raises(BridgeError, match="CONFIRM_CHARACTER"):
            bridge.import_snapshot(client, root, file, first, expected_fingerprint=first_hash)
        same, update_hash = _confirmed(bridge, root, file, profile)
        result = bridge.import_snapshot(client, root, file, same, expected_fingerprint=update_hash)
        assert result.status == "IMPORTED" and result.observations == 1
        assert all(
            entry.resource not in (Resource.BALANCES, Resource.INVENTORY)
            for entry in client.queued()
        )
        file.write_bytes(_SOURCE.replace(b"snapshot-one", b"different-at-seq-one"))
        old, old_hash = _confirmed(bridge, root, file, profile)
        assert (
            bridge.import_snapshot(client, root, file, old, expected_fingerprint=old_hash).status
            == "STALE"
        )


def test_flush_excludes_held_rows_and_failed_batch_is_atomic(export, client_factory):
    root, file, settings = export
    bridge = WoWBridge(settings, clock=lambda: _NOW)
    start, activate, calls = client_factory
    with start() as client:
        activate(client)
        profile = _profile(client)
        selection, fingerprint = _confirmed(bridge, root, file, profile)
        client.settings = client.settings.model_copy(update={"max_outbox": 2})
        with pytest.raises(ClientError, match="QUEUE_FULL"):
            bridge.import_snapshot(client, root, file, selection, expected_fingerprint=fingerprint)
        assert len(client.queued()) == 1
        client.settings = client.settings.model_copy(update={"max_outbox": 1000})
        assert (
            bridge.import_snapshot(
                client, root, file, selection, expected_fingerprint=fingerprint
            ).status
            == "IMPORTED"
        )
        # Only the ordinary profile draft may reach the HTTP client.
        calls.clear()
        report = client.flush()
        assert calls == ["GET", "PUT"]
        assert report.acknowledged == 0  # stub provides no write receipt
        assert sum(item.state == OutboxState.HELD for item in client.queued()) == 4


def test_lua_addon_with_stubbed_game_functions():
    lua = shutil.which("lua5.1") or shutil.which("lua")
    if lua is None:
        if os.environ.get("QUANTCORE_REQUIRE_LUA") == "1":
            pytest.fail("Lua is required by this test run")
        pytest.skip("Optional Lua runtime is unavailable; Python parser tests remain active")
    addon = Path(__file__).resolve().parents[2] / "addons" / "QuantCoreForever" / SAVED_FILE
    result = subprocess.run(
        [lua, str(_FIXTURE.with_name("verify_addon.lua")), str(addon)],
        check=True,
        capture_output=True,
        timeout=5,
    )
    capture = parse_capture(result.stdout, BridgeSettings(_env_file=None))
    assert capture.bags[0].slots[0].item_id == 12
    assert capture.bags[0].slots[1].state == "unknown"
    assert capture.wallet_copper == "900"


def test_changed_during_read_is_deferred(export, monkeypatch):
    from contextlib import contextmanager

    from quantcore.connectors.wow_forever import files

    root, file, settings = export
    original = files._open
    calls = 0

    @contextmanager
    def open_replaced(path):
        nonlocal calls
        calls += 1
        if calls == 2:
            fresh = file.with_suffix(".temporary")
            fresh.write_bytes(_SOURCE.replace(b"snapshot-one", b"snapshot-two"))
            fresh.replace(file)
        with original(path) as opened:
            yield opened

    monkeypatch.setattr(files, "_open", open_replaced)
    with pytest.raises(BridgeError, match="RETRY_SNAPSHOT"):
        WoWBridge(settings, clock=lambda: _NOW).preview(root, file)


def test_same_capture_key_with_changed_payload_is_conflict(export, client_factory):
    root, file, settings = export
    bridge = WoWBridge(settings, clock=lambda: _NOW)
    start, activate, _ = client_factory
    with start() as client:
        activate(client)
        profile = _profile(client)
        selection, fingerprint = _confirmed(bridge, root, file, profile)
        bridge.import_snapshot(client, root, file, selection, expected_fingerprint=fingerprint)
        file.write_bytes(_SOURCE.replace(b"9000000000000001", b"12345"))
        selection, fingerprint = _confirmed(bridge, root, file, profile)
        with pytest.raises(ClientError, match="CONFLICT"):
            bridge.import_snapshot(client, root, file, selection, expected_fingerprint=fingerprint)
        assert len(client.queued()) == 5
