"""Explicit, provider-budgeted health probes."""

from contextlib import ExitStack
from datetime import UTC, datetime
from time import monotonic

from quantcore.adapters.crypto.adapter import CCXTMarketAdapter
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.core.enums import Operation
from quantcore.core.errors import (
    AdapterError,
    AuthenticationError,
    ConfigurationError,
    RateLimitError,
    SourceUnavailableError,
)
from quantcore.core.execution import ExecutionHooks, execution_scope
from quantcore.core.models import DomainModel, Id, Instant
from quantcore.observability.inspection import Health
from quantcore.scheduler.launch import LaunchConfig
from quantcore.scheduler.limits import RequestLimiter
from quantcore.scheduler.models import CollectionJob
from quantcore.scheduler.state import StateStore


class ProbeReport(DomainModel):
    job_id: Id
    status: Health
    checked_at: Instant
    requests: int
    retry_after_seconds: float | None = None


class _Wait(Exception):
    def __init__(self, seconds: float):
        self.seconds = seconds


def probe(config: LaunchConfig, job_id: str, *, allow_network: bool) -> ProbeReport:
    job = next((job for job in config.scheduler.jobs if job.job_id == job_id), None)
    if not job or not job.enabled or not isinstance(job.execution, CollectionJob):
        raise ValueError("PROBE_COLLECTION_JOB_REQUIRED")
    binding = config.bindings[job_id]
    if binding.adapter != "synthetic" and not allow_network:
        raise ValueError("NETWORK_DISABLED")
    requests = 0
    delayed = None

    def clock():
        return datetime.now(UTC)

    with ExitStack() as stack:
        state = stack.enter_context(StateStore(config.state_path))
        budget = RequestLimiter(config.scheduler.providers, state, clock, monotonic)
        assert job.provider is not None
        deadline = monotonic() + job.timeout_seconds

        def admit(endpoint: str) -> float:
            nonlocal requests
            provider = job.provider
            assert provider is not None and job.request_limit is not None
            if requests >= job.request_limit or monotonic() >= deadline:
                raise SourceUnavailableError(
                    source_id=job.execution.source_id, operation=Operation.HEALTH_CHECK
                )
            if delay := budget.acquire(provider, endpoint):
                raise _Wait(delay)
            requests += 1
            return max(0.001, deadline - monotonic())

        try:
            if binding.adapter == "umbral":
                adapter = stack.enter_context(UmbralMarketAdapter(binding.umbral))
            elif binding.adapter == "ccxt":
                adapter = stack.enter_context(CCXTMarketAdapter(binding.ccxt))
            else:
                adapter = SyntheticAdapter()
            with execution_scope(ExecutionHooks(lambda: None, admit)):
                if not adapter.guards_transport_requests:
                    admit(Operation.HEALTH_CHECK.value)
                status = Health.HEALTHY if adapter.health_check().available else Health.UNAVAILABLE
        except _Wait as error:
            status = Health.RATE_LIMITED
            delayed = error.seconds
        except RateLimitError as error:
            status = Health.RATE_LIMITED
            if error.retry_after is not None:
                budget.defer(job.provider, error.retry_after)
                delayed = error.retry_after.total_seconds()
        except (AuthenticationError, ConfigurationError):
            status = Health.CONFIGURATION_ERROR
        except AdapterError:
            status = Health.UNAVAILABLE
    return ProbeReport(
        job_id=job_id,
        status=status,
        checked_at=clock(),
        requests=requests,
        retry_after_seconds=delayed,
    )
