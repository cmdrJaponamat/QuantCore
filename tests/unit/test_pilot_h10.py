"""The real-data pilot must reject unproven versions and oversized responses."""

from datetime import date
from pathlib import Path
from runpy import run_path

import pytest

pilot = run_path(str(Path(__file__).resolve().parents[2] / "scripts/archive/pilot_h10.py"))
LIMIT = pilot["LIMIT"]
verify_document = pilot["verify_document"]


def test_pilot_rejects_later_page_version() -> None:
    with pytest.raises(RuntimeError, match="version date is unproven"):
        verify_document(
            date(2020, 1, 6),
            b"release",
            "Thu, 30 Jan 2020 21:15:00 GMT",
            0,
        )


def test_pilot_enforces_total_and_document_budgets() -> None:
    header = "Mon, 11 Mar 2024 20:15:04 GMT"
    with pytest.raises(RuntimeError, match="HTTP budget exceeded"):
        verify_document(date(2024, 3, 11), b"x", header, LIMIT)
    with pytest.raises(RuntimeError, match="HTTP budget exceeded"):
        verify_document(date(2024, 3, 11), b"x" * (512 * 1024 + 1), header, 0)
