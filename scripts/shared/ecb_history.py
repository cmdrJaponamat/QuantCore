"""Verified pre-holdout ECB snapshot reader for baseline and dataset tools."""

import json
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

from quantcore.research.baselines import HOLDOUT_START, TRAIN_START
from scripts.acquire_ecb_history import CURRENCIES, MAX_YEAR, POLICY, URL, parse_year


def _read_preholdout(root: Path) -> tuple[dict[str, dict[date, Decimal | None]], str]:
    manifest = json.loads((root / "manifest.json").read_text())
    if (
        manifest["mode"] != "RETROSPECTIVE_ONLY"
        or manifest["point_in_time_eligible"]
        or manifest["policy_id"] != POLICY
    ):
        raise ValueError("unexpected_research_admission")
    years = {}
    by_currency: dict[str, dict[date, Decimal | None]] = {key: {} for key in sorted(CURRENCIES)}
    for year in range(TRAIN_START.year, HOLDOUT_START.year):
        entry = manifest["years"][str(year)]
        with (root / f"ecb-exr-{year}.csv").open("rb") as stream:
            raw = stream.read(MAX_YEAR + 1)
        digest = sha256(raw).hexdigest()
        if (
            not 0 < len(raw) <= MAX_YEAR
            or digest != entry["sha256"]
            or entry["url"] != URL
            or entry["params"] != {"startPeriod": f"{year}-01-01", "endPeriod": f"{year}-12-31"}
        ):
            raise ValueError("invalid_preholdout_lineage")
        years[str(year)] = digest
        for _, currency, day, value, _, _, _, _ in parse_year(raw, year, digest):
            by_currency[currency][date.fromisoformat(day)] = (
                Decimal(value) if value is not None else None
            )
    return by_currency, sha256(json.dumps(years, sort_keys=True).encode()).hexdigest()
