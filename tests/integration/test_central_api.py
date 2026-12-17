"""Central API with real tenant-scoped PostgreSQL transactions."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from statistics import median, quantiles
from time import perf_counter
from uuid import uuid4

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("psycopg")

from fastapi.testclient import TestClient  # noqa: E402

from quantcore.adapters.base import SnapshotRequest  # noqa: E402
from quantcore.adapters.synthetic import SyntheticAdapter  # noqa: E402
from quantcore.api.auth import Scope, TestSessions  # noqa: E402
from quantcore.api.market import MarketReader, publish_offers  # noqa: E402
from quantcore.api.server import create_app  # noqa: E402
from quantcore.api.settings import APISettings  # noqa: E402
from quantcore.personal.postgres import PostgresPersonalStore  # noqa: E402
from quantcore.storage.base import StoragePolicyError  # noqa: E402
from quantcore.storage.duckdb import DuckDBStorage  # noqa: E402
from quantcore.storage.ownership import writer_lease  # noqa: E402

PREFIX = "/api/v1"


@pytest.fixture
def api(database, actors, tmp_path):
    _, runtime, _ = database
    now = [datetime.now(UTC)]

    def clock():
        return now[0]

    sessions = TestSessions(clock=clock)
    tokens = [sessions.issue(actor, frozenset(Scope)) for actor in actors]
    policy_calls = []
    projection = tmp_path / "offers.json"

    def policy():
        from quantcore.api.market import current_synthetic_policy

        return policy_calls[-1] if policy_calls else current_synthetic_policy()

    reader = MarketReader(projection, 1048576, clock=clock, policy=policy)
    limits = APISettings(_env_file=None, body_limit=2048, requests_per_minute=1000)
    store = PostgresPersonalStore(runtime, max_connections=4, statement_timeout_ms=3000)
    app = create_app(store, settings=limits, sessions=sessions, market=reader)
    with TestClient(app) as client:
        yield client, tokens, sessions, now, projection, policy_calls


def auth(token):
    return {"Authorization": f"Bearer {token}"}


def change(entity_id, fields, revision=0):
    return {
        "value": {"id": str(entity_id), **fields},
        "base_revision": revision,
        "mutation_id": str(uuid4()),
    }


def error(response, status, code):
    assert response.status_code == status, response.text
    result = response.json()["error"]
    assert result["code"] == code
    assert result["request_id"] == response.headers["x-request-id"]
    assert response.headers["cache-control"] == "no-store"
    return result


def test_openapi_health_and_authentication(api, actors):
    client, tokens, sessions, now, *_ = api
    schema = client.app.openapi()
    assert schema["components"]["securitySchemes"]["HTTPBearer"]["scheme"] == "bearer"
    assert PREFIX + "/personal/transactions/{resource_id}" in schema["paths"]
    assert PREFIX + "/market/uploads" not in schema["paths"]
    assert client.get(PREFIX + "/health").json() == {"status": "OK"}
    assert client.get(PREFIX + "/readiness").json() == {"status": "READY"}
    endpoint = PREFIX + "/me"
    error(client.get(endpoint), 401, "INVALID_SESSION")
    error(client.get(endpoint, headers=auth("invalid")), 401, "INVALID_SESSION")
    response = client.get(endpoint, headers=auth(tokens[0]))
    assert response.json()["account_id"] == str(actors[0].account_id)
    expired = sessions.issue(actors[0], frozenset(Scope), ttl=timedelta(seconds=1))
    now[0] += timedelta(seconds=1)
    error(client.get(endpoint, headers=auth(expired)), 401, "INVALID_SESSION")
    insufficient = sessions.issue(actors[0], frozenset({Scope.MARKET}))
    error(client.get(endpoint, headers=auth(insufficient)), 403, "ACCESS_DENIED")


def test_postgres_isolation_pagination_and_revisions(api, actors):
    client, tokens, *_ = api
    a, b = map(auth, tokens)
    path = PREFIX + "/personal/game-profiles"
    resource = uuid4()
    uri = f"{path}/{resource}"
    payload = change(resource, {"game_namespace": "synthetic-wow", "display_name": "A test"})
    first = client.put(uri, headers=a, json=payload)
    assert first.status_code == 200 and first.json()["revision"] == 1
    assert client.put(uri, headers=a, json=payload).json()["replayed"]
    invalid_key_reuse = payload | {"value": payload["value"] | {"display_name": "other"}}
    error(client.put(uri, headers=a, json=invalid_key_reuse), 409, "PERSONAL_IDEMPOTENCY_CONFLICT")
    current = change(resource, {"game_namespace": "synthetic-wow", "display_name": "new"}, 1)
    alternate = change(resource, {"game_namespace": "synthetic-wow", "display_name": "other"}, 1)
    error(client.get(uri, headers=b | {"X-Tenant-ID": str(actors[0].tenant_id)}), 404, "NOT_FOUND")
    error(client.put(uri, headers=b, json=current), 404, "NOT_FOUND")
    error(
        client.put(uri, headers=b, json=current | {"tenant_id": str(actors[0].tenant_id)}),
        422,
        "INVALID_REQUEST",
    )
    assert client.put(uri, headers=a, json=current).json()["revision"] == 2
    error(client.put(uri, headers=a, json=alternate), 409, "PERSONAL_REVISION_CONFLICT")
    char = uuid4()
    cross_tenant = change(
        char, {"profile_id": str(resource), "display_name": "cross-tenant", "region": "eu"}
    )
    error(
        client.put(f"{PREFIX}/personal/characters/{char}", headers=b, json=cross_tenant),
        422,
        "PERSONAL_CONSTRAINT_VIOLATION",
    )
    second = uuid4()
    assert (
        client.put(
            f"{path}/{second}",
            headers=a,
            json=change(second, {"game_namespace": "synthetic-wow", "display_name": "Second"}),
        ).status_code
        == 200
    )
    page = client.get(path, headers=a, params={"limit": 1}).json()
    assert len(page["items"]) == 1 and page["next_after_id"]
    next_page = client.get(path, headers=a, params={"after_id": page["next_after_id"]}).json()
    assert len(next_page["items"]) == 1 and next_page["next_after_id"] is None
    assert client.get(path, headers=b).json()["items"] == []


def test_device_registration_ownership_and_revocation(api, actors):
    client, tokens, sessions, *_ = api
    a, b = map(auth, tokens)
    device_id = uuid4()
    path = f"{PREFIX}/devices/{device_id}"
    register = {
        "id": str(device_id),
        "display_name": "Second device",
        "mutation_id": str(uuid4()),
        "base_revision": 0,
    }
    assert client.put(path, headers=a, json=register).json()["revision"] == 1
    registered_actor = actors[0].model_copy(update={"installation_id": device_id})
    device = auth(sessions.issue(registered_actor, frozenset(Scope)))
    assert client.get(PREFIX + "/me", headers=device).status_code == 200
    revoke = {"mutation_id": str(uuid4()), "base_revision": 1}
    error(client.request("DELETE", path, headers=b, json=revoke), 404, "NOT_FOUND")
    assert client.request("DELETE", path, headers=a, json=revoke).json()["revision"] == 2
    assert client.request("DELETE", path, headers=a, json=revoke).json()["replayed"]
    error(client.get(PREFIX + "/me", headers=device), 403, "ACCESS_DENIED")


def test_limits_malformed_input_and_localized_redaction(api):
    client, tokens, *_ = api
    endpoint = f"{PREFIX}/personal/game-profiles/{uuid4()}"
    headers = auth(tokens[0]) | {"Content-Type": "application/json", "Accept-Language": "ru"}
    invalid = client.put(endpoint, headers=headers, content=b'{"marker":"private-value"')
    detail = error(invalid, 422, "INVALID_REQUEST")
    assert detail["message"] == "Некорректный запрос."
    assert "private-value" not in invalid.text and tokens[0] not in invalid.text
    error(client.put(endpoint, headers=headers, content=b"x" * 2049), 413, "PAYLOAD_TOO_LARGE")
    error(
        client.put(endpoint, headers=headers, content=iter([b"x" * 1024, b"y" * 1025])),
        413,
        "PAYLOAD_TOO_LARGE",
    )


def test_market_projection_policy_expiry_and_writer_compatibility(api, tmp_path):
    client, tokens, _, now, projection, policies = api
    market = PREFIX + "/shared/market/offers"
    headers = auth(tokens[0])
    error(client.get(market, headers=headers), 503, "DATA_UNAVAILABLE")
    db_path = tmp_path / "writer.duckdb"
    db = DuckDBStorage(db_path, clock=lambda: now[0])
    try:
        with writer_lease(db_path):
            db.initialize()
            for share in (False, True):
                now[0] += timedelta(seconds=1)
                adapter = SyntheticAdapter(
                    observed_at=now[0], received_at=now[0], share_offers=share
                )
                result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
                db.save_snapshot(result)
                snapshot_id = result.snapshot.snapshot_id
                if not share:
                    with pytest.raises(StoragePolicyError):
                        publish_offers(
                            db, projection, snapshot_id=snapshot_id, now=now[0], max_bytes=1048576
                        )
                    assert not projection.exists()
            generation = publish_offers(
                db, projection, snapshot_id=snapshot_id, now=now[0], max_bytes=1048576
            )
            response = client.get(market, headers=headers, params={"limit": 1})
            assert response.status_code == 200, response.text
            assert response.json()["synthetic"] and response.json()["generation"] == str(generation)
            assert response.json()["next_offset"] == 1
            error(
                client.get(market, headers=headers, params={"offset": 1, "generation": uuid4()}),
                410,
                "STALE_GENERATION",
            )
            policies.append(None)
            error(client.get(market, headers=headers), 503, "DATA_UNAVAILABLE")
            policies.clear()
            now[0] += timedelta(minutes=5)
            error(client.get(market, headers=headers), 503, "DATA_UNAVAILABLE")
    finally:
        db.close()


@pytest.mark.parametrize("workers", [1, 8])
def test_synthetic_api_latency(api, workers):
    client, tokens, *_ = api

    def request(index):
        start = perf_counter()
        response = client.get(PREFIX + "/me", headers=auth(tokens[index % 2]))
        assert response.status_code == 200
        return (perf_counter() - start) * 1000

    request(0)
    started = perf_counter()
    with ThreadPoolExecutor(workers) as executor:
        times = list(executor.map(request, range(80)))
    elapsed = perf_counter() - started
    p95 = quantiles(times, n=100)[94]
    print(
        f"workers={workers} requests={len(times)} throughput={len(times) / elapsed:.1f}/s "
        f"p50={median(times):.2f}ms p95={p95:.2f}ms max={max(times):.2f}ms"
    )


def test_market_reader_while_another_process_holds_writer(api, tmp_path):
    import subprocess
    import sys

    client, tokens, _, now, projection, _ = api
    code = """
import sys
from pathlib import Path
from datetime import datetime
from quantcore.adapters.base import SnapshotRequest
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.api.market import publish_offers
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.ownership import writer_lease

base, target, instant = sys.argv[1:]
now = datetime.fromisoformat(instant)
path = Path(base)
db = DuckDBStorage(path, clock=lambda: now)
with writer_lease(path):
    try:
        db.initialize()
        adapter = SyntheticAdapter(observed_at=now, received_at=now, share_offers=True)
        result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
        db.save_snapshot(result)
        publish_offers(db, Path(target), snapshot_id=result.snapshot.snapshot_id,
                      max_bytes=1048576, now=now)
        print("ready", flush=True)
        sys.stdin.read()
    finally:
        db.close()
"""
    with subprocess.Popen(
        [
            sys.executable,
            "-c",
            code,
            str(tmp_path / "market.duckdb"),
            str(projection),
            now[0].isoformat(),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as worker:
        try:
            from select import select

            assert select([worker.stdout], [], [], 10)[0]
            assert worker.stdout.readline().strip() == "ready"
            response = client.get(PREFIX + "/shared/market/offers", headers=auth(tokens[0]))
            assert response.status_code == 200 and worker.poll() is None
            assert len(response.json()["items"]) == 3
        finally:
            worker.stdin.close()
            try:
                worker.wait(timeout=10)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait()
        assert worker.returncode == 0


def test_transaction_decimal_and_unverified_evidence(api):
    client, tokens, *_ = api
    headers = auth(tokens[0])
    portfolio = uuid4()
    currency = {"namespace": "fiat", "asset_id": "USD"}
    result = client.put(
        f"{PREFIX}/personal/portfolios/{portfolio}",
        headers=headers,
        json=change(portfolio, {"display_name": "Test portfolio", "quote_currency": currency}),
    )
    assert result.status_code == 200
    trade = uuid4()
    path = f"{PREFIX}/personal/transactions/{trade}"
    value = {
        "portfolio_id": str(portfolio),
        "kind": "PURCHASE",
        "asset": {"namespace": "synthetic", "asset_id": "test-instrument"},
        "quantity": "10.000000000000000001",
        "currency": currency,
        "unit_price": "1.23",
        "evidence_kind": "PROVIDER_RECORD",
    }
    error(
        client.put(path, headers=headers, json=change(trade, value)),
        422,
        "UNVERIFIED_EVENT_EVIDENCE",
    )
    value["evidence_kind"] = "MANUAL"
    assert client.put(path, headers=headers, json=change(trade, value)).status_code == 200
    assert client.get(path, headers=headers).json()["value"]["quantity"] == value["quantity"]
    error(
        client.put(path, headers=headers, json=change(trade, value | {"unit_price": "2.50"}, 1)),
        409,
        "PERSONAL_REVISION_CONFLICT",
    )


def test_real_central_api_client_restart_and_device_revocation(api, actors, tmp_path):
    import httpx

    from quantcore.central_contract import Mutation, Resource
    from quantcore.client.credentials import MemoryVault
    from quantcore.client.models import ClientCode, TestCredential
    from quantcore.client.service import QuantCoreClient
    from quantcore.client.settings import ClientSettings

    http, tokens, sessions, now, *_ = api
    user = actors[0]
    device = uuid4()
    registered = http.put(
        f"{PREFIX}/devices/{device}",
        headers=auth(tokens[0]),
        json={
            "id": str(device),
            "display_name": "Synthetic client",
            "base_revision": 0,
            "mutation_id": str(uuid4()),
        },
    )
    assert registered.status_code == 200
    actor = user.model_copy(update={"installation_id": device})
    token = sessions.issue(actor, frozenset(Scope))
    credential = TestCredential(token=token, expires_at=now[0] + timedelta(minutes=10))
    settings = ClientSettings(
        _env_file=None, database=tmp_path / "portable.sqlite", retry_attempts=1
    )
    flags = {"offline": False, "drop_ack": False}
    vault = MemoryVault()

    def request(req):
        if flags["offline"]:
            raise httpx.ConnectError("offline", request=req)
        delivered = http.request(req.method, str(req.url), headers=req.headers, content=req.content)
        if flags["drop_ack"] and req.method == "PUT":
            flags["drop_ack"] = False
            raise httpx.ReadTimeout("Lost acknowledgement", request=req)
        return httpx.Response(
            delivered.status_code, headers=delivered.headers, content=delivered.content
        )

    def start():
        return QuantCoreClient(settings, vault=vault, transport=httpx.MockTransport(request))

    resource = Resource.GAME_PROFILES
    draft = Mutation(
        value=resource.model(id=uuid4(), game_namespace="synthetic", display_name="Test"),
        base_revision=0,
        mutation_id=uuid4(),
    )
    with start() as client:
        assert client.activate(credential).installation_id == device
        flags["offline"] = True
        client.stage(resource, draft)
        assert client.flush().stopped_on == ClientCode.OFFLINE
        flags.update(offline=False, drop_ack=True)
        assert client.flush().remaining == 1
    with start() as client:
        assert client.flush().acknowledged == 1
        assert client.stage(resource, draft).replayed
        assert client.refresh_personal(resource, draft.value.id).revision == 1
        result = http.request(
            "DELETE",
            f"{PREFIX}/devices/{device}",
            headers=auth(tokens[0]),
            json={"mutation_id": str(uuid4()), "base_revision": 1},
        )
        assert result.status_code == 200
        assert client.flush().stopped_on == ClientCode.DEVICE_REVOKED
        assert not vault._credentials
