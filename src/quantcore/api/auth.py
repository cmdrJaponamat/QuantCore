"""Opaque test sessions. Only trusted application code can issue a session."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from hashlib import sha256
from secrets import token_urlsafe
from threading import Lock

from quantcore.personal.models import TrustedTenantContext


class Scope(StrEnum):
    READ = "personal:read"
    WRITE = "personal:write"
    DEVICES = "devices:manage"
    MARKET = "market:read"


@dataclass(frozen=True)
class Session:
    actor: TrustedTenantContext
    scopes: frozenset[Scope]
    expires_at: datetime


class TestSessions:
    __test__ = False

    def __init__(self, *, clock=lambda: datetime.now(UTC)) -> None:
        self._clock = clock
        self._sessions: dict[bytes, Session] = {}
        self._lock = Lock()

    def issue(
        self,
        actor: TrustedTenantContext,
        scopes: frozenset[Scope],
        *,
        ttl: timedelta = timedelta(minutes=10),
    ) -> str:
        if not timedelta(0) < ttl <= timedelta(hours=1):
            raise ValueError("TEST_SESSION_TTL")
        token = token_urlsafe(32)
        now = self._clock()
        with self._lock:
            self._sessions = {
                digest: session
                for digest, session in self._sessions.items()
                if session.expires_at > now
            }
            self._sessions[sha256(token.encode()).digest()] = Session(actor, scopes, now + ttl)
        return token

    def authenticate(self, token: str) -> Session | None:
        if len(token) != 43 or not token.isascii():
            return None
        with self._lock:
            session = self._sessions.get(sha256(token.encode()).digest())
            return session if session and session.expires_at > self._clock() else None
