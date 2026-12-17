"""Maps an explicitly confirmed WoW capture into the existing local client outbox."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from uuid import UUID, uuid5

from quantcore.central_contract import Mutation, Resource
from quantcore.client.models import LocalImport
from quantcore.client.service import QuantCoreClient
from quantcore.connectors.wow_forever.contracts import (
    BridgeCode,
    BridgeError,
    Capture,
    CapturePreview,
    CharacterConfirmation,
    ImportReport,
)
from quantcore.connectors.wow_forever.files import BridgeSettings, read_export
from quantcore.connectors.wow_forever.parser import parse_capture
from quantcore.personal.models import AssetRef, Balance, Character, InventoryPosition, Wallet

_NAMESPACE = "wow-forever"
_COPPER = AssetRef(namespace=_NAMESPACE, asset_id="copper")


class WoWBridge:
    def __init__(
        self,
        settings: BridgeSettings,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.settings = settings
        self.clock = clock

    def _read(self, root: Path, path: Path) -> tuple[Capture, CapturePreview]:
        capture = parse_capture(read_export(root, path, self.settings), self.settings)
        now = self.clock()
        if capture.observed_at > now + timedelta(seconds=self.settings.max_future_seconds):
            raise BridgeError(BridgeCode.INVALID_CAPTURE_TIME)
        fingerprint = sha256(capture.model_dump_json().encode("utf-8")).hexdigest()
        return capture, CapturePreview(
            character=capture.character,
            observed_at=capture.observed_at,
            read_at=now,
            coverage=capture.coverage,
            wallet_known=capture.wallet_copper is not None,
            item_slots=sum(slot.state == "item" for bag in capture.bags for slot in bag.slots),
            synthetic=capture.synthetic,
            fingerprint=fingerprint,
        )

    def preview(self, root: Path, path: Path) -> CapturePreview:
        return self._read(root, path)[1]

    def import_snapshot(
        self,
        client: QuantCoreClient,
        root: Path,
        path: Path,
        confirmation: CharacterConfirmation,
        *,
        expected_fingerprint: str,
    ) -> ImportReport:
        capture, preview = self._read(root, path)
        if capture.character.character_ref_local != confirmation.character_ref_local or (
            preview.fingerprint != expected_fingerprint
        ):
            raise BridgeError(BridgeCode.CONFIRM_CHARACTER)
        profile = client.cached_personal(Resource.GAME_PROFILES, confirmation.game_profile_id)
        if profile.value.game_namespace != _NAMESPACE:
            raise BridgeError(BridgeCode.CONFIRM_CHARACTER)
        character_id = uuid5(
            confirmation.game_profile_id,
            f"{_NAMESPACE}:{capture.synthetic}:{capture.character.character_ref_local}",
        )
        changes = _mutations(capture, confirmation, character_id)
        status = client.hold_import(
            LocalImport(
                scope=character_id,
                capture_id=capture.capture_id,
                sequence=capture.capture_seq,
                observed_at=capture.observed_at,
                fingerprint=preview.fingerprint,
                metadata={
                    "coverage": capture.coverage,
                    "game_build": capture.game_build,
                    "game_interface": capture.game_interface,
                    "addon_version": capture.addon_version,
                    "read_at": preview.read_at.isoformat(),
                    "synthetic": capture.synthetic,
                },
            ),
            changes,
        )
        return ImportReport(
            status=status.value,
            character_id=character_id,
            observed_at=preview.observed_at,
            read_at=preview.read_at,
            coverage=preview.coverage,
            observations=len(changes) if status.value == "IMPORTED" else 0,
        )


def _mutations(
    capture: Capture, confirmation: CharacterConfirmation, character_id: UUID
) -> tuple[tuple[Resource, Mutation], ...]:
    identity = Character(
        id=character_id,
        profile_id=confirmation.game_profile_id,
        display_name=capture.character.name,
        region=confirmation.region,
        # The reported realm is evidence in the local preview. It is not a verified realm key.
        faction=capture.character.faction.lower() if capture.character.faction else None,
    )
    pending = [(Resource.CHARACTERS, identity)]
    if capture.wallet_copper is not None:
        wallet_id = uuid5(character_id, "money")
        wallet = Wallet(id=wallet_id, character_id=character_id, display_name="Copper")
        balance = Balance(
            id=uuid5(wallet_id, "copper"),
            wallet_id=wallet_id,
            currency=_COPPER,
            amount=capture.wallet_copper,
            observed_at=capture.observed_at,
        )
        pending.extend(((Resource.WALLETS, wallet), (Resource.BALANCES, balance)))
    for bag in capture.bags:
        for slot in bag.slots:
            if slot.state != "item":
                continue
            location = f"bag:{bag.bag_id}:{slot.slot}"
            position = InventoryPosition(
                id=uuid5(character_id, location),
                character_id=character_id,
                asset=AssetRef(namespace=_NAMESPACE, asset_id=str(slot.item_id)),
                location_key=location,
                quantity=slot.quantity,
                observed_at=capture.observed_at,
            )
            pending.append((Resource.INVENTORY, position))
    return tuple(
        (
            resource,
            Mutation[resource.model](
                value=value,
                base_revision=0,
                mutation_id=uuid5(
                    character_id, f"{capture.capture_id}:{resource.value}:{value.id}"
                ),
            ),
        )
        for resource, value in pending
    )
