"""ASGI request limits, sanitized errors and technical request logging."""

import logging
from asyncio import timeout
from collections import deque
from contextlib import suppress
from functools import lru_cache
from time import monotonic
from uuid import uuid4

from pydantic import Field
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from quantcore.api.settings import APISettings
from quantcore.cli.i18n import Translator
from quantcore.core.models import DomainModel
from quantcore.observability.logging import event

_LOG = logging.getLogger(__name__)


class ErrorDetail(DomainModel):
    code: str
    message_key: str
    params: dict[str, str] = Field(default_factory=dict)
    request_id: str
    message: str


class ErrorResponse(DomainModel):
    error: ErrorDetail


class APIError(Exception):
    def __init__(self, status: int, code: str, *, retry_after: int | None = None) -> None:
        self.status = status
        self.code = code
        self.retry_after = retry_after


def error_response(request: Request, failure: APIError) -> JSONResponse:
    state = request.scope.get("state", {})
    translator = state.get("translator") or Translator("en")
    key = f"api.error.{failure.code}"
    headers = {"WWW-Authenticate": "Bearer"} if failure.status == 401 else {}
    if failure.retry_after is not None:
        headers["Retry-After"] = str(failure.retry_after)
    body = ErrorResponse(
        error=ErrorDetail(
            code=failure.code,
            message_key=key,
            request_id=state.get("request_id", ""),
            message=translator(key),
        )
    )
    return JSONResponse(body.model_dump(mode="json"), failure.status, headers)


class RequestBoundary:
    def __init__(
        self, app: ASGIApp, *, settings: APISettings, locale: str, fallback: str, locale_dir
    ) -> None:
        self.app = app
        self.settings = settings
        self.locale = locale
        self.translator = lru_cache(maxsize=32)(
            lambda language: Translator(language, fallback, locale_dir)
        )
        self.arrivals: deque[float] = deque()
        self.active = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = monotonic()
        request = Request(scope)
        language = request.headers.get("accept-language", "").partition(",")[0].partition(";")[0]
        if len(language) > 24 or not language:
            language = self.locale
        request.state.translator = self.translator(language)
        request.state.request_id = uuid4().hex
        status = None

        async def send_safe(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                headers = message.setdefault("headers", [])
                headers.extend(
                    [
                        (b"cache-control", b"no-store"),
                        (b"x-request-id", request.state.request_id.encode()),
                        (b"x-content-type-options", b"nosniff"),
                    ]
                )
            await send(message)

        admitted = False
        try:
            while self.arrivals and self.arrivals[0] <= started - 60:
                self.arrivals.popleft()
            if len(self.arrivals) >= self.settings.requests_per_minute:
                raise APIError(
                    429, "RATE_LIMITED", retry_after=max(1, int(61 + self.arrivals[0] - started))
                )
            self.arrivals.append(started)
            if self.active >= self.settings.max_concurrency:
                raise APIError(503, "BUSY", retry_after=1)
            self.active += 1
            admitted = True

            lengths = request.headers.getlist("content-length")
            if lengths:
                if len(lengths) != 1 or not lengths[0].isdigit() or len(lengths[0]) > 12:
                    raise APIError(400, "INVALID_REQUEST")
                if int(lengths[0]) > self.settings.body_limit:
                    raise APIError(413, "PAYLOAD_TOO_LARGE")
            body = bytearray()
            try:
                async with timeout(self.settings.upload_timeout_seconds):
                    while True:
                        message = await receive()
                        if message["type"] == "http.disconnect":
                            return
                        chunk = message.get("body", b"")
                        if len(body) + len(chunk) > self.settings.body_limit:
                            raise APIError(413, "PAYLOAD_TOO_LARGE")
                        body.extend(chunk)
                        if not message.get("more_body"):
                            break
            except TimeoutError:
                raise APIError(408, "REQUEST_TIMEOUT") from None

            async def consume() -> Message:
                nonlocal body
                if body is None:
                    return await receive()
                result = {"type": "http.request", "body": bytes(body), "more_body": False}
                body = None
                return result

            await self.app(scope, consume, send_safe)
        except APIError as error:
            await error_response(request, error)(scope, receive, send_safe)
        except Exception:
            if status is not None:
                raise RuntimeError("API_RESPONSE_FAILED") from None
            await error_response(request, APIError(500, "INTERNAL_ERROR"))(
                scope, receive, send_safe
            )
        finally:
            if admitted:
                self.active -= 1
            with suppress(Exception):
                event(
                    _LOG,
                    logging.INFO,
                    "API_REQUEST",
                    correlation_id=request.state.request_id,
                    http_status=status,
                    duration_seconds=round(monotonic() - started, 6),
                )
