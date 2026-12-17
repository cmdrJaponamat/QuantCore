"""Credentials backed by an approved OS vault, with an in-memory test implementation."""

import json
from typing import Protocol
from uuid import UUID

from quantcore.client.models import ClientCode, ClientError, TestCredential


class CredentialVault(Protocol):
    def put(self, slot: UUID, credential: TestCredential) -> None: ...
    def get(self, slot: UUID) -> TestCredential | None: ...
    def remove(self, slot: UUID) -> None: ...


class MemoryVault:
    def __init__(self) -> None:
        self._credentials: dict[UUID, TestCredential] = {}

    def put(self, slot: UUID, credential: TestCredential) -> None:
        self._credentials[slot] = credential

    def get(self, slot: UUID) -> TestCredential | None:
        return self._credentials.get(slot)

    def remove(self, slot: UUID) -> None:
        self._credentials.pop(slot, None)


class OSVault:
    _SERVICE = "QuantCore.Client.TestSession"
    _BACKENDS = frozenset(
        {
            ("keyring.backends.Windows", "WinVaultKeyring"),
            ("keyring.backends.SecretService", "Keyring"),
            ("keyring.backends.kwallet", "DBusKeyring"),
            ("keyring.backends.macOS", "Keyring"),
        }
    )

    def __init__(self) -> None:
        try:
            import keyring

            backend = keyring.get_keyring()
            cls = type(backend)
            if (cls.__module__, cls.__name__) not in self._BACKENDS:
                raise ClientError(ClientCode.VAULT_UNAVAILABLE)
            self._backend = backend
        except Exception:
            raise ClientError(ClientCode.VAULT_UNAVAILABLE) from None

    def put(self, slot: UUID, credential: TestCredential) -> None:
        try:
            self._backend.set_password(
                self._SERVICE,
                str(slot),
                json.dumps(
                    {
                        "token": credential.token.get_secret_value(),
                        "expires_at": credential.expires_at.isoformat(),
                    }
                ),
            )
        except Exception:
            raise ClientError(ClientCode.VAULT_UNAVAILABLE) from None

    def get(self, slot: UUID) -> TestCredential | None:
        try:
            data = self._backend.get_password(self._SERVICE, str(slot))
            return TestCredential.model_validate_json(data) if data is not None else None
        except Exception:
            raise ClientError(ClientCode.VAULT_UNAVAILABLE) from None

    def remove(self, slot: UUID) -> None:
        try:
            if self._backend.get_password(self._SERVICE, str(slot)) is not None:
                self._backend.delete_password(self._SERVICE, str(slot))
        except Exception:
            raise ClientError(ClientCode.VAULT_UNAVAILABLE) from None
