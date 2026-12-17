"""Cooperative execution hooks shared by scheduled and direct ingestion."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


@dataclass(frozen=True)
class ExecutionHooks:
    checkpoint: Callable[[], None]
    request: Callable[[str], float]


_hooks: ContextVar[ExecutionHooks | None] = ContextVar("execution_hooks", default=None)


@contextmanager
def execution_scope(hooks: ExecutionHooks) -> Iterator[None]:
    token = _hooks.set(hooks)
    try:
        yield
    finally:
        _hooks.reset(token)


def checkpoint() -> None:
    hooks = _hooks.get()
    if hooks is not None:
        hooks.checkpoint()


def before_request(endpoint: str) -> float | None:
    hooks = _hooks.get()
    return hooks.request(endpoint) if hooks is not None else None


def bounded_deadline(now: datetime, delay: timedelta) -> datetime:
    """Clamp untrusted wait durations to the representable UTC range."""
    return now + min(delay, datetime.max.replace(tzinfo=UTC) - now)
