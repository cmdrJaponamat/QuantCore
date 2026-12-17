"""Client lifecycle, local reads and bounded replay of queued mutations."""

from collections.abc import Callable
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from typing import Self
from uuid import UUID, uuid4

import httpx

from quantcore.central_contract import MarketPage, Mutation, Resource, UserProfile
from quantcore.cli.i18n import Translator
from quantcore.client.credentials import CredentialVault, OSVault
from quantcore.client.http import CentralAPI
from quantcore.client.models import (
    ClientCode,
    ClientError,
    FlushReport,
    ImportState,
    LocalBinding,
    LocalImport,
    LocalPersonal,
    OutboxEntry,
    OutboxState,
    TestCredential,
)
from quantcore.client.settings import ClientSettings
from quantcore.client.sqlite import LocalStore
from quantcore.personal.models import WriteReceipt


class QuantCoreClient:
    """One local workspace and one owning client thread."""

    def __init__(
        self,
        settings: ClientSettings,
        *,
        vault: CredentialVault | None = None,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.settings = settings
        self._clock = clock
        self._vault = vault if vault is not None else OSVault()
        self._resources = ExitStack()
        try:
            self._api = self._resources.enter_context(
                CentralAPI(settings, transport=transport, clock=clock)
            )
            self._store = self._resources.enter_context(
                LocalStore(settings.database, timeout=settings.sqlite_busy_timeout_seconds)
            )
            self._binding = self._store.binding()
        except BaseException:
            self._resources.close()
            raise
        self._translate = Translator(settings.locale, settings.fallback_locale, settings.locale_dir)

    def __enter__(self) -> Self:
        return self

    def close(self) -> None:
        self._resources.close()

    def __exit__(self, *_: object) -> None:
        self.close()

    def localize(self, error: ClientError) -> str:
        return self._translate(f"client.error.{error.code.value}")

    def activate(self, credential: TestCredential) -> UserProfile:
        """Verify server-side identity before changing the local binding."""
        previous = self._binding
        current = self._vault.get(previous.slot) if previous is not None else None
        if (
            previous is not None
            and previous.origin == self._api.origin
            and current is not None
            and current.token == credential.token
        ):
            profile = self._validate(previous, credential)
        else:
            profile = self._api.profile(credential)
        if self._clock() >= credential.expires_at:
            raise ClientError(ClientCode.SESSION_REQUIRED)
        new = LocalBinding(
            origin=self._api.origin,
            account_id=profile.account_id,
            installation_id=profile.installation_id,
            slot=uuid4(),
        )
        self._vault.put(new.slot, credential)
        try:
            self._store.activate(previous, new)
        except BaseException:
            self._vault.remove(new.slot)
            raise
        self._binding = new
        if previous is not None:
            self._vault.remove(previous.slot)
        return profile

    def logout(self) -> None:
        previous = self._binding
        self._store.activate(previous, None)
        self._binding = None
        if previous is not None:
            self._vault.remove(previous.slot)

    def _session(self) -> tuple[LocalBinding, TestCredential]:
        binding = self._binding
        if binding is None or binding.origin != self._api.origin:
            raise ClientError(ClientCode.SESSION_REQUIRED)
        if self._store.binding() != binding:
            raise ClientError(ClientCode.PROFILE_CHANGED)
        credential = self._vault.get(binding.slot)
        if credential is None:
            raise ClientError(ClientCode.SESSION_REQUIRED)
        if self._clock() >= credential.expires_at:
            self._vault.remove(binding.slot)
            raise ClientError(ClientCode.SESSION_REQUIRED)
        return binding, credential

    def _validate(self, binding: LocalBinding, credential: TestCredential) -> UserProfile:
        try:
            profile = self._api.profile(credential)
        except ClientError as error:
            if error.code == ClientCode.ACCESS_DENIED:
                self.logout()
                raise ClientError(ClientCode.DEVICE_REVOKED) from None
            if error.code == ClientCode.SESSION_REQUIRED:
                self._vault.remove(binding.slot)
            raise
        if (profile.account_id, profile.installation_id) != (
            binding.account_id,
            binding.installation_id,
        ):
            self.logout()
            raise ClientError(ClientCode.PROFILE_CHANGED)
        return profile

    def validate_session(self) -> UserProfile:
        return self._validate(*self._session())

    def stage(self, resource: Resource, mutation: Mutation) -> WriteReceipt | None:
        binding, _ = self._session()
        return self._store.queue(
            binding, resource, mutation, self._clock(), self.settings.max_outbox
        )

    def hold_import(
        self, capture: LocalImport, changes: tuple[tuple[Resource, Mutation], ...]
    ) -> ImportState:
        binding, _ = self._session()
        return self._store.hold_import(
            binding, capture, changes, self._clock(), self.settings.max_outbox
        )

    def queued(self) -> tuple[OutboxEntry, ...]:
        binding, _ = self._session()
        return self._store.outbox(binding, self.settings.max_outbox)

    def discard_blocked(self, key: UUID) -> None:
        binding, _ = self._session()
        self._store.discard_blocked(binding, key)

    def _operation_failure(
        self, error: ClientError, binding: LocalBinding, credential: TestCredential
    ) -> None:
        if error.code == ClientCode.SESSION_REQUIRED:
            self._vault.remove(binding.slot)
        if error.code == ClientCode.ACCESS_DENIED:
            self._validate(binding, credential)

    def flush(self) -> FlushReport:
        binding, credential = self._session()
        acknowledged = 0
        stopped = None
        try:
            self._validate(binding, credential)
            for entry in self._store.outbox(binding, self.settings.flush_limit, include_held=False):
                if entry.state != OutboxState.PENDING:
                    raise ClientError(ClientCode(entry.state.value))
                try:
                    receipt = self._api.put(credential, entry.resource, entry.mutation)
                except ClientError as error:
                    self._operation_failure(error, binding, credential)
                    if error.code == ClientCode.CONFLICT:
                        self._store.mark(binding, entry.mutation.mutation_id, OutboxState.CONFLICT)
                    elif error.code in (
                        ClientCode.REJECTED,
                        ClientCode.NOT_FOUND,
                        ClientCode.ACCESS_DENIED,
                    ):
                        self._store.mark(binding, entry.mutation.mutation_id, OutboxState.REJECTED)
                    raise
                self._store.acknowledge(binding, receipt, entry, self._clock())
                acknowledged += 1
        except ClientError as error:
            if error.code in (ClientCode.LOCAL_STORAGE, ClientCode.VAULT_UNAVAILABLE):
                raise
            stopped = error.code
        return FlushReport(
            acknowledged=acknowledged,
            remaining=self._store.count(binding) if self._binding == binding else 0,
            stopped_on=stopped,
        )

    def refresh_personal(self, resource: Resource, key: UUID) -> LocalPersonal:
        binding, credential = self._session()
        try:
            record = self._api.read_personal(credential, resource, key)
        except ClientError as error:
            self._operation_failure(error, binding, credential)
            if error.code in (ClientCode.NOT_FOUND, ClientCode.ACCESS_DENIED):
                self._store.evict_personal(binding, resource, key)
            raise
        self._store.cache_personal(binding, resource, record, self._clock())
        return self.cached_personal(resource, key)

    def cached_personal(self, resource: Resource, key: UUID) -> LocalPersonal:
        binding, _ = self._session()
        item = self._store.personal(binding, resource, key)
        now = self._clock()
        if item is None:
            raise ClientError(ClientCode.CACHE_UNAVAILABLE)
        if not item.outbox_state and not (
            item.cached_at
            <= now
            < item.cached_at + timedelta(seconds=self.settings.personal_cache_seconds)
        ):
            self._store.evict_personal(binding, resource, key)
            raise ClientError(ClientCode.CACHE_UNAVAILABLE)
        return item

    def refresh_market(self) -> MarketPage:
        binding, credential = self._session()
        try:
            page = self._api.offers(credential)
        except ClientError as error:
            self._operation_failure(error, binding, credential)
            if error.code in (
                ClientCode.CACHE_UNAVAILABLE,
                ClientCode.ACCESS_DENIED,
                ClientCode.INVALID_RESPONSE,
            ):
                self._store.cache_market(binding, None)
            raise
        now = self._clock()
        if not page.available_at <= page.as_of <= now < page.expires_at:
            self._store.cache_market(binding, None)
            raise ClientError(ClientCode.CACHE_UNAVAILABLE)
        self._store.cache_market(binding, page if page.local_cache_allowed else None)
        return page

    def cached_market(self) -> MarketPage:
        binding, _ = self._session()
        page = self._store.market(binding)
        now = self._clock()
        if (
            page is None
            or not page.local_cache_allowed
            or not page.available_at <= page.as_of <= now < page.expires_at
        ):
            self._store.cache_market(binding, None)
            raise ClientError(ClientCode.CACHE_UNAVAILABLE)
        return page
