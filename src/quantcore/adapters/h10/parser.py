"""Parse the Board's dated HTML table and the older fixed-column PRE format."""

import re
from datetime import date
from decimal import Decimal
from html.parser import HTMLParser

_MONTHS = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)
_MONTH = {alias: i for i, month in enumerate(_MONTHS, 1) for alias in (month, month[:3])}
_COLUMN = re.compile(r"([A-Z][a-z]+)\.?\s+(\d{1,2})")
_VALUE = re.compile(r"[0-9]{1,12}(?:\.[0-9]{1,12})?")


class _ReleaseHTML(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.text: list[str] = []
        self.pre: list[str] = []
        self.tables: list[list[list[str]]] = []
        self.in_pre = False
        self.table_depth = 0
        self.row: list[str] | None = None
        self.cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "pre":
            self.in_pre = True
        if tag == "table":
            self.table_depth += 1
            if self.table_depth == 1:
                self.tables.append([])
        elif self.table_depth == 1 and tag == "tr":
            self.row = []
        elif self.table_depth == 1 and self.row is not None and tag in ("td", "th"):
            self.cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "pre":
            self.in_pre = False
        if tag == "table" and self.table_depth:
            self.table_depth -= 1
        elif self.table_depth == 1 and tag == "tr" and self.row is not None:
            self.tables[-1].append(self.row)
            self.row = None
        elif self.table_depth == 1 and tag in ("td", "th") and self.cell is not None:
            assert self.row is not None
            self.row.append(" ".join("".join(self.cell).split()))
            self.cell = None

    def handle_data(self, data: str) -> None:
        self.text.append(data)
        if self.in_pre:
            self.pre.append(data)
        if self.cell is not None:
            self.cell.append(data)


def _legacy_table(content: str, country: str) -> list[list[str]]:
    lines = content.splitlines()
    header = next((line for line in lines if re.match(r"^\s*COUNTRY\s+UNIT\s+", line)), "")
    columns = list(_COLUMN.finditer(header))
    if not columns:
        return []
    # Published PRE uses right-aligned numeric columns. Keep interior and tail blanks.
    edges = [match.start() - 3 for match in columns] + [10_000]
    rows = [["COUNTRY", "UNIT", *(match.group() for match in columns)]]
    for line in lines:
        label = " ".join(line[: header.index("UNIT") - 2].split())
        if label.lstrip("*").strip() == country:
            unit = line[header.index("UNIT") - 2 : edges[0]].strip()
            rows.append([label, unit, *(line[a:b].strip() for a, b in zip(edges, edges[1:]))])
    return rows


def parse_release(
    body: bytes,
    release_date: date,
    dates: tuple[date, ...],
    *,
    country: str,
    unit: str,
    usd_per_currency: bool,
) -> tuple[Decimal | None, ...]:
    html = _ReleaseHTML()
    html.feed(body.decode("utf-8-sig"))
    html.close()
    matches = re.findall(r"Release Date:\s*([A-Z][a-z]+)\s+(\d+),\s+(\d{4})", " ".join(html.text))
    if not matches or {
        date(int(year), _MONTH[month], int(day)) for month, day, year in matches
    } != {release_date}:
        raise ValueError("unexpected_release_date")

    table = next(
        (table for table in html.tables if table and table[0][:2] == ["COUNTRY", "CURRENCY"]),
        None,
    )
    if table is None:
        table = _legacy_table("".join(html.pre), country)
    if not table:
        raise ValueError("missing_rate_table")
    columns = []
    for label in table[0][2:]:
        match = _COLUMN.fullmatch(label)
        if not match:
            raise ValueError("unexpected_date_column")
        columns.append((_MONTH[match[1]], int(match[2])))
    if columns != [(value.month, value.day) for value in dates]:
        raise ValueError("columns_do_not_match_manifest")
    rows = [row for row in table[1:] if row and row[0].lstrip("*").strip() == country]
    if len(rows) != 1:
        raise ValueError("missing_or_duplicate_currency")
    row = rows[0]
    if len(row) != len(dates) + 2 or row[1] != unit or row[0].startswith("*") != usd_per_currency:
        raise ValueError("unexpected_currency_units")
    result = []
    for text in row[2:]:
        if text in ("", "ND"):
            result.append(None)
        elif _VALUE.fullmatch(text) and (value := Decimal(text)) > 0:
            result.append(value)
        else:
            raise ValueError("invalid_reference_rate")
    return tuple(result)
