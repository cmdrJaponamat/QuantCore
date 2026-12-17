"""Personal HTTP resources backed by scoped PostgreSQL transactions."""

from collections.abc import Callable
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Query
from pydantic import Field

from quantcore.api.auth import Scope, Session
from quantcore.api.transport import APIError
from quantcore.core.models import DomainModel
from quantcore.personal.models import (
    Balance,
    Character,
    ClientInstallation,
    GameProfile,
    InventoryPosition,
    Label,
    PersonalEntity,
    PersonalTransaction,
    Portfolio,
    PortfolioPosition,
    Record,
    Wallet,
    WriteReceipt,
)
from quantcore.personal.repository import PersonalRepository, PersonalStorage

PageLimit = Annotated[int, Query(ge=1, le=100)]


class UserProfile(DomainModel):
    account_id: UUID
    installation_id: UUID
    scopes: tuple[Scope, ...]


class Page[T: PersonalEntity](DomainModel):
    items: tuple[Record[T], ...]
    next_after_id: UUID | None


class MutationKey(DomainModel):
    mutation_id: UUID
    base_revision: Annotated[int, Field(strict=True, ge=0)]


class Mutation[T: PersonalEntity](MutationKey):
    value: T


class InstallationMutation(MutationKey):
    id: UUID
    display_name: Label


def _write(repo: PersonalRepository, resource_id: UUID, change: Mutation) -> WriteReceipt:
    value = change.value
    if value.id != resource_id:
        raise APIError(422, "RESOURCE_ID_MISMATCH")
    if change.base_revision and repo.get(type(value), resource_id) is None:
        raise APIError(404, "NOT_FOUND")
    if isinstance(value, PersonalTransaction) and value.evidence_kind not in ("MANUAL", "UNKNOWN"):
        raise APIError(422, "UNVERIFIED_EVENT_EVIDENCE")
    return repo.put(value, base_revision=change.base_revision, mutation_id=change.mutation_id)


def _entity_routes(
    router: APIRouter,
    path: str,
    model: type[PersonalEntity],
    storage: PersonalStorage,
    require: Callable[[Scope], Callable],
    *,
    writable: bool = True,
) -> None:
    Read = Annotated[Session, Depends(require(Scope.READ))]
    Write = Annotated[Session, Depends(require(Scope.WRITE))]

    def list_items(session: Read, after_id: UUID | None = None, limit: PageLimit = 50) -> Page:
        with storage.transaction(session.actor) as repo:
            records = repo.list(model, after_id=after_id, limit=limit + 1)
        return Page[model](
            items=records[:limit],
            next_after_id=records[limit - 1].value.id if len(records) > limit else None,
        )

    def get_item(resource_id: UUID, session: Read) -> Record:
        with storage.transaction(session.actor) as repo:
            result = repo.get(model, resource_id)
            if result is None:
                raise APIError(404, "NOT_FOUND")
        return result

    def put_item(resource_id: UUID, change: Mutation[model], session: Write) -> WriteReceipt:
        with storage.transaction(session.actor) as repo:
            return _write(repo, resource_id, change)

    router.add_api_route(path, list_items, methods=["GET"], response_model=Page[model])
    router.add_api_route(
        path + "/{resource_id}", get_item, methods=["GET"], response_model=Record[model]
    )
    if writable:
        router.add_api_route(path + "/{resource_id}", put_item, methods=["PUT"])


def personal_router(storage: PersonalStorage, require: Callable[[Scope], Callable]) -> APIRouter:
    router = APIRouter(tags=["personal"])

    @router.get("/me")
    def profile(session: Annotated[Session, Depends(require(Scope.READ))]) -> UserProfile:
        with storage.transaction(session.actor) as repo:
            user = repo.get_user()
        return UserProfile(
            account_id=user.account_id,
            installation_id=session.actor.installation_id,
            scopes=tuple(sorted(session.scopes)),
        )

    for path, model in (
        ("game-profiles", GameProfile),
        ("characters", Character),
        ("portfolios", Portfolio),
        ("positions", PortfolioPosition),
        ("wallets", Wallet),
        ("balances", Balance),
        ("inventory", InventoryPosition),
        ("transactions", PersonalTransaction),
    ):
        _entity_routes(router, f"/personal/{path}", model, storage, require)
    _entity_routes(router, "/devices", ClientInstallation, storage, require, writable=False)

    @router.put("/devices/{device_id}")
    def register_device(
        device_id: UUID,
        request: InstallationMutation,
        session: Annotated[Session, Depends(require(Scope.DEVICES))],
    ) -> WriteReceipt:
        change = Mutation[ClientInstallation](
            value=ClientInstallation(id=request.id, display_name=request.display_name),
            base_revision=request.base_revision,
            mutation_id=request.mutation_id,
        )
        with storage.transaction(session.actor) as repo:
            return _write(repo, device_id, change)

    @router.delete("/devices/{device_id}")
    def revoke_device(
        device_id: UUID,
        request: Annotated[MutationKey, Body()],
        session: Annotated[Session, Depends(require(Scope.DEVICES))],
    ) -> WriteReceipt:
        with storage.transaction(session.actor) as repo:
            if repo.get(ClientInstallation, device_id) is None:
                raise APIError(404, "NOT_FOUND")
            return repo.revoke_installation(
                device_id, base_revision=request.base_revision, mutation_id=request.mutation_id
            )

    return router
