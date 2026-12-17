"""Synchronous typed Central API client with a bounded retry window."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from time import monotonic, sleep
from typing import Self
from uuid import UUID

import httpx
from pydantic import ValidationError

from quantcore.adapters.http import parse_retry_after
from quantcore.central_contract import API_V1, MarketPage, Mutation, Page, Resource, UserProfile
from quantcore.client.models import ClientCode, ClientError, TestCredential
from quantcore.client.settings import ClientSettings
from quantcore.core.models import DomainModel
from quantcore.personal.models import Record, WriteReceipt
from quantcore.personal.sync_contract import BatchReceipt, MutationBatch, SyncPage

_RETRYABLE = frozenset({ClientCode.OFFLINE, ClientCode.RATE_LIMITED})
_HTTP_CODES = {
    401: ClientCode.SESSION_REQUIRED,
    403: ClientCode.ACCESS_DENIED,
    404: ClientCode.NOT_FOUND,
    409: ClientCode.CONFLICT,
    410: ClientCode.CACHE_UNAVAILABLE,
    429: ClientCode.RATE_LIMITED,
    502: ClientCode.OFFLINE,
    503: ClientCode.OFFLINE,
    504: ClientCode.OFFLINE,
}


class CentralAPI:
    def __init__(
        self,
        settings: ClientSettings,
        *,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        steady: Callable[[], float] = monotonic,
        wait: Callable[[float], None] = sleep,
    ) -> None:
        self.settings = settings
        self.origin = str(settings.origin).rstrip("/")
        self._clock = clock
        self._steady = steady
        self._wait = wait
        self._client = httpx.Client(
            base_url=self.origin,
            follow_redirects=False,
            transport=transport,
            trust_env=False,
            headers={"Accept-Encoding": "identity", "Accept-Language": settings.locale},
        )
        self._deferred_until = float("-inf")

    def __enter__(self) -> Self:
        return self

    def close(self) -> None:
        self._client.close()

    def __exit__(self, *_: object) -> None:
        self.close()

    def _send[T: DomainModel](
        self,
        method: str,
        path: str,
        credential: TestCredential,
        *,
        model: type[T],
        request: DomainModel | None = None,
        params: dict[str, int | str] | None = None,
    ) -> T:
        end = self._steady() + self.settings.retry_budget_seconds
        delay = self.settings.retry_initial_seconds
        for attempt in range(self.settings.retry_attempts):
            if self._clock() >= credential.expires_at:
                raise ClientError(ClientCode.SESSION_REQUIRED)
            remaining = end - self._steady()
            deferred = self._deferred_until - self._steady()
            if deferred > 0:
                raise ClientError(ClientCode.RATE_LIMITED, retry_after=deferred)
            try:
                payload = self._request(
                    method,
                    path,
                    credential,
                    request,
                    params,
                    min(remaining, self.settings.io_timeout_seconds),
                )
                return model.model_validate_json(payload)
            except ValidationError:
                raise ClientError(ClientCode.INVALID_RESPONSE) from None
            except ClientError as error:
                if error.code not in _RETRYABLE:
                    raise
                pause = max(delay, error.retry_after or 0)
                if (
                    attempt + 1 == self.settings.retry_attempts
                    or self._steady() + pause >= end
                    or self._clock() + timedelta(seconds=pause) >= credential.expires_at
                ):
                    raise
                self._wait(pause)
                delay = min(delay * 2, self.settings.retry_max_seconds)
        raise AssertionError("unreachable retry loop")

    def _request(
        self,
        method: str,
        path: str,
        credential: TestCredential,
        request: DomainModel | None,
        params: dict[str, int | str] | None,
        budget: float,
    ) -> bytes:
        if budget <= 0:
            raise ClientError(ClientCode.OFFLINE)
        deadline = self._steady() + budget
        headers = {"Authorization": f"Bearer {credential.token.get_secret_value()}"}
        options = {"json": request.model_dump(mode="json")} if request is not None else {}
        try:
            with self._client.stream(
                method,
                API_V1 + path,
                headers=headers,
                params=params,
                timeout=httpx.Timeout(
                    budget, connect=min(budget, self.settings.connect_timeout_seconds)
                ),
                **options,
            ) as response:
                status = response.status_code
                retry_after = None
                if status in (429, 503):
                    header = response.headers.get("Retry-After", "")
                    retry = parse_retry_after(header[:64], self._clock())
                    if retry is not None:
                        retry_after = retry.total_seconds()
                        self._deferred_until = max(
                            self._deferred_until, self._steady() + retry_after
                        )
                if status != 200 and status != 503:
                    raise ClientError(
                        _HTTP_CODES.get(status, ClientCode.REJECTED), retry_after=retry_after
                    )
                content = bytearray()
                if response.headers.get("content-encoding", "identity") != "identity":
                    raise ClientError(ClientCode.INVALID_RESPONSE)
                for chunk in response.iter_bytes(chunk_size=65536):
                    if self._steady() >= deadline:
                        raise ClientError(ClientCode.OFFLINE)
                    if len(content) + len(chunk) > self.settings.response_limit_bytes:
                        raise ClientError(ClientCode.INVALID_RESPONSE)
                    content.extend(chunk)
                if status == 503:
                    # Only the documented code invalidates a prior projection.
                    import json

                    try:
                        data = json.loads(content)
                    except (ValueError, UnicodeError):
                        data = None
                    if isinstance(data, dict) and isinstance(detail := data.get("error"), dict):
                        if detail.get("code") == "DATA_UNAVAILABLE":
                            raise ClientError(ClientCode.CACHE_UNAVAILABLE)
                    raise ClientError(ClientCode.OFFLINE, retry_after=retry_after)
                return bytes(content)
        except httpx.TransportError:
            raise ClientError(ClientCode.OFFLINE) from None
        except httpx.HTTPError:
            raise ClientError(ClientCode.INVALID_RESPONSE) from None

    def profile(self, credential: TestCredential) -> UserProfile:
        return self._send("GET", "/me", credential, model=UserProfile)

    def list_personal(
        self,
        credential: TestCredential,
        resource: Resource,
        *,
        after_id: UUID | None = None,
        limit: int = 50,
    ) -> Page:
        params: dict[str, int | str] = {"limit": limit}
        if after_id is not None:
            params["after_id"] = str(after_id)
        return self._send(
            "GET", resource.path, credential, model=Page[resource.model], params=params
        )

    def read_personal(self, credential: TestCredential, resource: Resource, key: UUID) -> Record:
        record = self._send(
            "GET", f"{resource.path}/{key}", credential, model=Record[resource.model]
        )
        if record.value.id != key:
            raise ClientError(ClientCode.INVALID_RESPONSE)
        return record

    def put(
        self, credential: TestCredential, resource: Resource, mutation: Mutation
    ) -> WriteReceipt:
        if resource == Resource.DEVICES or type(mutation.value) is not resource.model:
            raise ClientError(ClientCode.REJECTED)
        typed = Mutation[resource.model].model_validate(mutation.model_dump())
        receipt = self._send(
            "PUT",
            f"{resource.path}/{typed.value.id}",
            credential,
            request=typed,
            model=WriteReceipt,
        )
        if receipt.entity_id != typed.value.id or receipt.revision != typed.base_revision + 1:
            raise ClientError(ClientCode.INVALID_RESPONSE)
        return receipt

    def offers(
        self, credential: TestCredential, *, offset: int = 0, generation: UUID | None = None
    ) -> MarketPage:
        params: dict[str, int | str] = {"offset": offset}
        if generation is not None:
            params["generation"] = str(generation)
        return self._send(
            "GET", "/shared/market/offers", credential, model=MarketPage, params=params
        )

    def sync_bootstrap(self, credential: TestCredential) -> SyncPage:
        return self._send("GET", "/personal/bootstrap", credential, model=SyncPage)

    def sync_changes(self, credential: TestCredential, cursor: UUID, limit: int) -> SyncPage:
        return self._send(
            "GET",
            "/personal/changes",
            credential,
            model=SyncPage,
            params={"cursor": str(cursor), "limit": limit},
        )

    def sync_push(self, credential: TestCredential, batch: MutationBatch) -> BatchReceipt:
        receipt = self._send(
            "POST",
            "/personal/mutations",
            credential,
            model=BatchReceipt,
            request=batch,
        )
        if receipt.batch_id != batch.batch_id or len(receipt.items) != len(batch.items):
            raise ClientError(ClientCode.INVALID_RESPONSE)
        for returned, sent in zip(receipt.items, batch.items, strict=True):
            mutation = sent.mutation
            if returned.mutation_id != mutation.mutation_id or (
                returned.receipt is not None
                and (
                    returned.receipt.entity_id != mutation.value.id
                    or returned.receipt.revision != mutation.base_revision + 1
                )
            ):
                raise ClientError(ClientCode.INVALID_RESPONSE)
        return receipt
