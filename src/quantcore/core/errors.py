"""Safe, typed failures at the adapter boundary."""

from datetime import timedelta
from typing import ClassVar

from quantcore.core.enums import Operation


class AdapterError(Exception):
    """Report a safe category without forwarding an upstream body or exception text."""

    description: ClassVar[str] = "Ошибка адаптера."
    retryable: ClassVar[bool] = False

    def __init__(
        self,
        *,
        source_id: str,
        operation: Operation,
        http_status: int | None = None,
    ) -> None:
        self.source_id = source_id
        self.operation = operation
        self.http_status = http_status
        super().__init__(self.description)


class AuthenticationError(AdapterError):
    description = "Источник отклонил аутентификацию."


class RateLimitError(AdapterError):
    description = "Источник ограничил частоту запросов."
    retryable = True

    def __init__(
        self,
        *,
        source_id: str,
        operation: Operation,
        retry_after: timedelta | None = None,
        http_status: int | None = None,
    ) -> None:
        if retry_after is not None and retry_after < timedelta(0):
            raise ValueError("Retry-After не может быть отрицательным")
        self.retry_after = retry_after
        super().__init__(source_id=source_id, operation=operation, http_status=http_status)


class SourceUnavailableError(AdapterError):
    description = "Источник временно недоступен."
    retryable = True


class SourceTimeoutError(SourceUnavailableError):
    description = "Истёк таймаут запроса к источнику."


class InvalidResponseError(AdapterError):
    description = "Источник вернул некорректный ответ."


class SchemaMismatchError(InvalidResponseError):
    description = "Схема ответа источника несовместима с адаптером."


class UnsupportedOperationError(AdapterError):
    description = "Адаптер не поддерживает запрошенную операцию."


class ConfigurationError(AdapterError):
    description = "Конфигурация адаптера или выбранного рынка некорректна."
