"""One-request HTTP transport with safe adapter errors."""

import json
from collections.abc import Callable
from datetime import datetime, timedelta
from decimal import Decimal
from time import perf_counter
from uuid import uuid4

import httpx

from quantcore.adapters.http import parse_retry_after
from quantcore.adapters.umbral.config import SOURCE_ID, UmbralSettings
from quantcore.core.enums import Operation
from quantcore.core.errors import (
    AuthenticationError,
    ConfigurationError,
    InvalidResponseError,
    RateLimitError,
    SourceTimeoutError,
    SourceUnavailableError,
)
from quantcore.core.execution import before_request
from quantcore.core.models import SourceResponse


def _reject_json_constant(_: str) -> None:
    raise ValueError("JSON number is not finite")


class UmbralClient:
    def __init__(
        self,
        config: UmbralSettings,
        *,
        transport: httpx.BaseTransport | None,
        clock: Callable[[], datetime],
    ) -> None:
        self._clock = clock
        self._config = config
        self._http = httpx.Client(
            base_url=str(config.base_url),
            timeout=httpx.Timeout(config.read_timeout, connect=config.connect_timeout),
            headers={"Accept": "application/json", "User-Agent": config.user_agent},
            transport=transport,
        )

    def close(self) -> None:
        self._http.close()

    def get(
        self, endpoint: str, params: dict[str, str], operation: Operation
    ) -> tuple[object, SourceResponse]:
        if self._http.is_closed:
            raise ConfigurationError(source_id=SOURCE_ID, operation=operation)
        remaining = before_request(f"/{endpoint}")
        started = perf_counter()
        requested_at = self._clock()
        try:
            if remaining is None:
                response = self._http.get(endpoint, params=params)
            else:
                timeout = httpx.Timeout(
                    min(self._config.read_timeout, remaining),
                    connect=min(self._config.connect_timeout, remaining),
                )
                response = self._http.get(endpoint, params=params, timeout=timeout)
        except httpx.TimeoutException:
            raise SourceTimeoutError(source_id=SOURCE_ID, operation=operation) from None
        except httpx.DecodingError:
            raise InvalidResponseError(source_id=SOURCE_ID, operation=operation) from None
        except httpx.RequestError:
            raise SourceUnavailableError(source_id=SOURCE_ID, operation=operation) from None
        received_at = self._clock()
        request_duration = timedelta(seconds=perf_counter() - started)
        status = response.status_code
        if status in (401, 403):
            raise AuthenticationError(source_id=SOURCE_ID, operation=operation, http_status=status)
        if status == 429:
            raise RateLimitError(
                source_id=SOURCE_ID,
                operation=operation,
                http_status=status,
                retry_after=parse_retry_after(response.headers.get("Retry-After"), received_at),
            )
        if status == 408:
            raise SourceTimeoutError(source_id=SOURCE_ID, operation=operation, http_status=status)
        if status == 425 or 500 <= status <= 599:
            raise SourceUnavailableError(
                source_id=SOURCE_ID, operation=operation, http_status=status
            )
        if status not in (200, 206):
            raise InvalidResponseError(source_id=SOURCE_ID, operation=operation, http_status=status)
        content_type = response.headers.get("Content-Type", "").partition(";")[0].strip().lower()
        if content_type != "application/json" and not content_type.endswith("+json"):
            raise InvalidResponseError(source_id=SOURCE_ID, operation=operation, http_status=status)
        try:
            payload = json.loads(
                response.content,
                parse_float=Decimal,
                parse_constant=_reject_json_constant,
            )
        except (ValueError, UnicodeError):
            raise InvalidResponseError(
                source_id=SOURCE_ID, operation=operation, http_status=status
            ) from None
        metadata = SourceResponse(
            response_id=str(uuid4()),
            endpoint=f"/{endpoint}",
            requested_at=requested_at,
            received_at=received_at,
            request_duration=request_duration,
            http_status=status,
            api_version="v1",
            etag=response.headers.get("ETag") or None,
        )
        return payload, metadata
