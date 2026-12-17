"""API diagnostics and bounded ASGI handling with no network or database."""

from asyncio import sleep
from contextlib import nullcontext

import anyio
import pytest

pytest.importorskip("fastapi")

from fastapi.testclient import TestClient  # noqa: E402

from quantcore.api.auth import TestSessions  # noqa: E402
from quantcore.api.server import create_app  # noqa: E402
from quantcore.api.settings import APISettings  # noqa: E402
from quantcore.config import Settings  # noqa: E402


class OfflineStore:
    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def transaction(self, actor):
        return nullcontext()

    def ready(self):
        return False


def test_readiness_rate_limit_and_cors():
    app = create_app(
        OfflineStore(),
        settings=APISettings(
            _env_file=None, requests_per_minute=2, cors_origins=("https://client.example",)
        ),
        sessions=TestSessions(),
    )
    with TestClient(app) as client:
        endpoint = "/api/v1/readiness"
        response = client.get(endpoint, headers={"Origin": "https://client.example"})
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DEPENDENCY_UNAVAILABLE"
        assert response.headers["Access-Control-Allow-Origin"] == "https://client.example"
        response = client.get(endpoint, headers={"Origin": "https://untrusted.example"})
        assert "Access-Control-Allow-Origin" not in response.headers
        limited = client.get(endpoint)
        assert limited.status_code == 429
        assert limited.headers["Retry-After"].isdigit()


def test_unexpected_error_is_sanitized_and_startup_is_fail_closed(caplog):
    class FaultyStore(OfflineStore):
        def ready(self):
            raise RuntimeError("private DSN and query content")

    limits = APISettings(_env_file=None)
    with pytest.raises(ValueError, match="PRODUCTION_AUTH_UNAVAILABLE"):
        create_app(
            FaultyStore(),
            settings=limits,
            sessions=TestSessions(),
            app_settings=Settings(_env_file=None, environment="production"),
        )
    app = create_app(FaultyStore(), settings=limits, sessions=TestSessions())
    with TestClient(app) as client:
        result = client.get("/api/v1/readiness")
        assert result.status_code == 500
        assert result.json()["error"]["code"] == "INTERNAL_ERROR"
        assert "private DSN" not in result.text + caplog.text


def test_stalled_upload_is_rejected_without_processing():
    app = create_app(
        OfflineStore(),
        settings=APISettings(_env_file=None, upload_timeout_seconds=0.01),
        sessions=TestSessions(),
    )
    messages = []

    async def receive():
        await sleep(1)

    async def send(message):
        messages.append(message)

    async def scenario():
        await app(
            {
                "type": "http",
                "method": "PUT",
                "path": "/api/v1/devices/x",
                "headers": [],
                "scheme": "http",
                "query_string": b"",
                "server": ("testserver", 80),
            },
            receive,
            send,
        )

    anyio.run(scenario)
    assert messages[0]["status"] == 408
    assert b"REQUEST_TIMEOUT" in messages[1]["body"]
