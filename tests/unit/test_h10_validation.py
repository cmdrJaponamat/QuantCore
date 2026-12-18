"""Synthetic audit of a conflicting Board release and DDP snapshot."""

import csv
import hashlib
import json
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest


def test_reconciliation_separates_numeric_error_from_missing_rate(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    from scripts.archive.acquire_h10_history import PAIRS
    from scripts.archive.reconcile_h10_ddp import COLUMNS, reconcile

    release = date(2010, 11, 8)
    dates = tuple(date(2010, 11, 1) + timedelta(days=index) for index in range(5))
    labels = [f"Nov. {day.day}" for day in dates]
    header = "".join(f"<th>{value}</th>" for value in ("COUNTRY", "CURRENCY", *labels))
    data = {}
    lines = []
    for pair, (country, unit, usd_per_currency) in PAIRS.items():
        base = Decimal("150") if pair == "USD/JPY" else Decimal("1")
        values = tuple(base + Decimal(index) / 100 for index in (0, 0, 2, 3, 4))
        data[pair] = values
        cells = f"<td>{unit}</td>" + "".join(f"<td>{value:.4f}</td>" for value in values)
        label = f"*{country}" if usd_per_currency else country
        lines.append(f"<tr><th>{label}</th>{cells}</tr>")
    body = (
        f"<p>Release Date: {release:%B %d, %Y}</p><table><tr>{header}</tr>{''.join(lines)}</table>"
    ).encode()
    source = tmp_path / "20101108.html"
    source.write_bytes(body)
    audit = {
        "manifest": [
            {
                "release": release.isoformat(),
                "sha256": hashlib.sha256(body).hexdigest(),
                "dates": [day.isoformat() for day in dates],
            }
        ]
    }
    (tmp_path / "audit.json").write_text(json.dumps(audit))
    ddp_path = tmp_path / "ddp.csv"
    with ddp_path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        for _ in range(5):
            writer.writerow(["metadata"])
        writer.writerow(["Time Period", *COLUMNS.values()])
        for index, day in enumerate(dates):
            values = {pair: f"{data[pair][index]:.4f}" for pair in PAIRS}
            if index == 1:
                values["EUR/USD"] = "1.0100"
            if index == 3:
                values["USD/JPY"] = "ND"
            writer.writerow([day.isoformat(), *(values[pair] for pair in COLUMNS)])

    result = reconcile(tmp_path, ddp_path)
    assert result["gate"] == "STOP"
    assert result["mismatches"] == 2
    assert result["numeric_conflicts"] == 1
    assert result["missing_value_conflicts"] == 1
    assert result["repeated_six_pair_days"] == [["2010-11-08", "2010-11-01", "2010-11-02"]]

    source.write_bytes(body + b" ")
    with pytest.raises(ValueError, match="source_checksum_mismatch"):
        reconcile(tmp_path, ddp_path)
