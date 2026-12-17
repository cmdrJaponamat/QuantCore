"""Central API composition and loopback-only development entry point."""

from argparse import ArgumentParser
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Annotated, Protocol
from uuid import UUID

from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic_settings import SettingsError
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException
from starlette.middleware.cors import CORSMiddleware
from starlette.responses import JSONResponse

from quantcore.api.auth import Scope, Session, TestSessions
from quantcore.api.market import MarketPage, MarketReader, StaleProjection
from quantcore.api.personal import PageLimit, personal_router
from quantcore.api.settings import APISettings
from quantcore.api.sync import SyntheticSyncAdmission, sync_router
from quantcore.api.transport import APIError, ErrorResponse, RequestBoundary, error_response
from quantcore.central_contract import API_V1
from quantcore.config import Settings
from quantcore.core.models import DomainModel
from quantcore.observability.logging import configure_operational_logging
from quantcore.personal.repository import (
    AccessDenied,
    IdempotencyConflict,
    PersonalConstraintError,
    PersonalStorage,
    PersonalStorageError,
    RevisionConflict,
)
from quantcore.storage.base import StoragePolicyError


class RuntimeStorage(PersonalStorage, Protocol):
    def ready(self) -> bool: ...
    def __enter__(self) -> object: ...
    def __exit__(self, *args: object) -> None: ...


class HealthResponse(DomainModel):
    status: str


def create_app(
    storage: RuntimeStorage,
    *,
    settings: APISettings,
    sessions: TestSessions,
    app_settings: Settings | None = None,
    market: MarketReader | None = None,
    sync_admission: SyntheticSyncAdmission | None = None,
) -> FastAPI:
    app_settings = app_settings or Settings()
    if app_settings.environment == "production":
        raise ValueError("PRODUCTION_AUTH_UNAVAILABLE")
    market = market or MarketReader(settings.projection_path, settings.projection_limit)
    bearer = HTTPBearer(auto_error=False)

    def require(scope: Scope) -> Callable:
        def resolve(
            credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
        ) -> Session:
            session = sessions.authenticate(credentials.credentials) if credentials else None
            if session is None:
                raise APIError(401, "INVALID_SESSION")
            if scope not in session.scopes:
                raise APIError(403, "ACCESS_DENIED")
            return session

        return resolve

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await run_in_threadpool(storage.__enter__)
        try:
            yield
        finally:
            await run_in_threadpool(storage.__exit__, None, None, None)

    app = FastAPI(
        title="QuantCore Central API",
        version="1.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
        responses={
            status: {"model": ErrorResponse}
            for status in (400, 401, 403, 404, 408, 409, 410, 413, 422, 429, 500, 503)
        },
    )
    app.add_middleware(
        RequestBoundary,
        settings=settings,
        locale=settings.locale or app_settings.locale,
        fallback=app_settings.fallback_locale,
        locale_dir=app_settings.locale_dir,
    )
    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(settings.cors_origins),
            allow_methods=["GET", "PUT", "DELETE"],
            allow_headers=["Authorization", "Content-Type"],
            expose_headers=["X-Request-ID", "Retry-After"],
        )
    app.include_router(personal_router(storage, require), prefix=API_V1)
    app.include_router(
        sync_router(
            storage,
            require,
            sync_admission or SyntheticSyncAdmission(),
            cursor_ttl=timedelta(seconds=settings.sync_cursor_seconds),
        ),
        prefix=API_V1,
    )

    @app.exception_handler(APIError)
    async def api_error(request: Request, error: APIError) -> JSONResponse:
        return error_response(request, error)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, _: RequestValidationError) -> JSONResponse:
        return error_response(request, APIError(422, "INVALID_REQUEST"))

    @app.exception_handler(HTTPException)
    async def routing_error(request: Request, error: HTTPException) -> JSONResponse:
        code = "NOT_FOUND" if error.status_code == 404 else "INVALID_REQUEST"
        response = error_response(request, APIError(error.status_code, code))
        if error.headers and "Allow" in error.headers:
            response.headers["Allow"] = error.headers["Allow"]
        return response

    @app.exception_handler(PersonalStorageError)
    async def personal_error(request: Request, error: PersonalStorageError) -> JSONResponse:
        if isinstance(error, AccessDenied):
            failure = APIError(403, "ACCESS_DENIED")
        elif isinstance(error, (RevisionConflict, IdempotencyConflict)):
            failure = APIError(409, error.code)
        elif isinstance(error, PersonalConstraintError):
            failure = APIError(422, error.code)
        else:
            failure = APIError(503, "DEPENDENCY_UNAVAILABLE")
        return error_response(request, failure)

    @app.get(f"{API_V1}/health", tags=["diagnostics"])
    def health() -> HealthResponse:
        return HealthResponse(status="OK")

    @app.get(f"{API_V1}/readiness", tags=["diagnostics"])
    def readiness() -> HealthResponse:
        if not storage.ready():
            raise APIError(503, "DEPENDENCY_UNAVAILABLE")
        return HealthResponse(status="READY")

    @app.get(f"{API_V1}/shared/market/offers", tags=["market"])
    def offers(
        session: Annotated[Session, Depends(require(Scope.MARKET))],
        limit: PageLimit = 50,
        offset: Annotated[int, Query(ge=0, le=1000)] = 0,
        generation: UUID | None = None,
    ) -> MarketPage:
        with storage.transaction(session.actor):
            pass
        if offset and generation is None:
            raise APIError(422, "INVALID_REQUEST")
        try:
            return market.read(offset, limit, generation)
        except StaleProjection:
            raise APIError(410, "STALE_GENERATION") from None
        except StoragePolicyError:
            raise APIError(503, "DATA_UNAVAILABLE") from None

    return app


def main() -> int:
    import uvicorn

    from quantcore.personal.postgres import PostgresPersonalStore

    parser = ArgumentParser(description="QuantCore Central API development server")
    parser.add_argument("--openapi", action="store_true", help="Output the OpenAPI specification")
    args = parser.parse_args()
    try:
        limits = APISettings()
        settings = Settings(log_format=limits.log_format)
        if settings.environment == "production" or settings.personal_postgres is None:
            raise ValueError("SERVER_CONFIGURATION")
        store = PostgresPersonalStore(
            settings.personal_postgres, statement_timeout_ms=limits.database_timeout_ms
        )
        app = create_app(store, settings=limits, sessions=TestSessions(), app_settings=settings)
        if args.openapi:
            from json import dumps

            print(dumps(app.openapi(), ensure_ascii=False))
            return 0
        configure_operational_logging(settings)
    except (OSError, ValueError, SettingsError):
        print("CENTRAL_API_CONFIGURATION_INVALID")
        return 2
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=limits.port,
        access_log=False,
        proxy_headers=False,
        server_header=False,
        timeout_keep_alive=limits.keep_alive_seconds,
        timeout_graceful_shutdown=limits.shutdown_timeout_seconds,
    )
    return 0
