"""Provider and endpoint request pacing shared across scheduled jobs."""

from collections.abc import Callable
from datetime import datetime, timedelta
from threading import RLock

from quantcore.core.execution import bounded_deadline
from quantcore.scheduler.models import JobCode, ProviderBudget
from quantcore.scheduler.state import StateStore


class ExecutionStopped(Exception):
    def __init__(self, code: JobCode) -> None:
        self.code = code
        super().__init__(code.value)


class RequestLimiter:
    def __init__(
        self,
        budgets: dict[str, ProviderBudget],
        store: StateStore,
        clock: Callable[[], datetime],
        monotonic: Callable[[], float],
    ) -> None:
        self._budgets = budgets
        self._store = store
        self._clock = clock
        self._monotonic = monotonic
        self._wall_deadlines = store.deadlines()
        self._steady_deadlines: dict[tuple[str, str], float] = {}
        self._lock = RLock()

    def delay(self, provider: str) -> float:
        with self._lock:
            return self._delay((provider, ""), self._clock(), self._monotonic())

    def _delay(self, key: tuple[str, str], now: datetime, steady: float) -> float:
        wall = self._wall_deadlines.get(key, now)
        return max(
            0.0, (wall - now).total_seconds(), self._steady_deadlines.get(key, steady) - steady
        )

    def acquire(self, provider: str, endpoint: str) -> float:
        """Reserve a request immediately or return how long the worker must wait."""
        with self._lock:
            budget = self._budgets[provider]
            windows = {(provider, ""): budget.rate.spacing}
            if endpoint in budget.endpoints:
                windows[provider, endpoint] = budget.endpoints[endpoint].spacing
            now = self._clock()
            steady = self._monotonic()
            delay = max(self._delay(key, now, steady) for key in windows)
            if delay > 0:
                return delay
            deadlines = {key: now + window for key, window in windows.items()}
            self._store.reserve(deadlines)
            self._wall_deadlines.update(deadlines)
            self._steady_deadlines.update(
                {key: steady + window.total_seconds() for key, window in windows.items()}
            )
            return 0.0

    def defer(self, provider: str, delay: timedelta) -> None:
        with self._lock:
            now = self._clock()
            steady = self._monotonic()
            key = (provider, "")
            existing = timedelta(seconds=self._delay(key, now, steady))
            wall = bounded_deadline(now, max(existing, delay))
            seconds = (wall - now).total_seconds()
            self._store.reserve({key: wall})
            self._wall_deadlines[key] = wall
            self._steady_deadlines[key] = steady + seconds
