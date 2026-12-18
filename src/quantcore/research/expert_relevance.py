"""Frozen research challenger. No market data or text as input."""

from collections import Counter
from datetime import date
from typing import Literal, NamedTuple

from quantcore.core.models import DomainModel, Id
from quantcore.research.entity_mapping import Level


class ResearchRules(DomainModel, frozen=True):
    version: Id
    instrument: Literal["EUR/USD"]
    members: dict[Id, date]
    regional: tuple[Id, ...]
    economic: tuple[Id, ...]
    negotiations: tuple[Id, ...]
    risk: tuple[Id, ...]
    flashpoints: tuple[tuple[Id, Id], ...]
    escalation: tuple[Id, ...]
    public_roles: tuple[Id, ...]
    routine: tuple[Id, ...]


class Decision(NamedTuple):
    level: Level
    reason: str


def screen(
    rules: ResearchRules,
    day: date,
    code: str,
    actors: tuple[str | None, str | None],
    roles: tuple[str | None, str | None],
) -> Decision:
    countries = {c for c in actors if c}
    if not countries or not code.isdigit():
        return Decision("UNKNOWN", "UNRESOLVED")
    bilateral = len(countries) == 2
    linked = any(day >= rules.members[c] for c in countries if c in rules.members)
    region = bool(countries.intersection(rules.regional))
    external = bilateral and (linked or region)
    if bilateral and any(set(pair) == countries for pair in rules.flashpoints):
        if code.startswith(rules.escalation):
            return Decision("POTENTIAL", "CROSS_BORDER_STRESS")
    if external and code in rules.economic:
        return Decision("POTENTIAL", "ECONOMIC_CHANNEL")
    if external and code.startswith(rules.risk):
        return Decision("POTENTIAL", "POLICY_RISK")
    if external and (
        code in rules.negotiations
        or (code.startswith("04") and set(roles).intersection(rules.public_roles))
    ):
        return Decision("POTENTIAL", "OFFICIAL_CONTACT")
    if not bilateral and None in actors:
        if linked or region or code in rules.economic or not code.startswith(rules.routine):
            return Decision("UNKNOWN", "PARTIAL_CONTEXT")
    if linked and actors[0] == actors[1] and not code.startswith(rules.routine):
        return Decision("UNKNOWN", "DOMESTIC_SCALE")
    return Decision("LOW", "NO_SPECIFIC_CHANNEL")


def report(reference: list[Level], predictions: list[Level]):
    positive = {"POTENTIAL", "HIGH"}
    counts = Counter()
    for truth, predicted in zip(reference, predictions, strict=True):
        if truth == "UNKNOWN":
            continue
        if truth in positive:
            counts["tp" if predicted in positive else "fn"] += 1
        elif predicted in positive:
            counts["fp"] += 1
        elif predicted == "UNKNOWN":
            counts["abstain_low"] += 1
        else:
            counts["tn"] += 1
    tp, fp, fn = counts["tp"], counts["fp"], counts["fn"]

    def ratio(a, b):
        return a / b if b else None

    return dict(
        n=len(reference),
        reference_unknown=reference.count("UNKNOWN"),
        predicted_unknown=predictions.count("UNKNOWN"),
        unknown_share=ratio(predictions.count("UNKNOWN"), len(reference)),
        tp=tp,
        fp=fp,
        fn=fn,
        tn=counts["tn"],
        abstain_low=counts["abstain_low"],
        precision=ratio(tp, tp + fp),
        recall=ratio(tp, tp + fn),
        f1=ratio(2 * tp, 2 * tp + fp + fn),
    )
