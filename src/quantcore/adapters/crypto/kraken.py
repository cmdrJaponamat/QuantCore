"""Kraken wire details kept behind CCXT's public unified methods."""

from typing import Any
from urllib.parse import urlsplit

import ccxt

from quantcore.core.execution import before_request


class KrakenExact(ccxt.kraken):
    def fetch(self, url, method="GET", headers=None, body=None):
        remaining = before_request(urlsplit(url).path)
        if remaining is None:
            return super().fetch(url, method, headers, body)
        original = self.timeout
        redirects = self.session.max_redirects
        try:
            self.session.max_redirects = 0
            self.timeout = min(original, max(1, int(remaining * 1000)))
            return super().fetch(url, method, headers, body)
        finally:
            self.timeout = original
            self.session.max_redirects = redirects

    def parse_ohlcv(self, ohlcv: Any, market: Any = None) -> list:
        # Kraken returns [Unix seconds, O, H, L, C, VWAP, base volume, trade count].
        if (
            not isinstance(ohlcv, list)
            or len(ohlcv) != 8
            or type(ohlcv[0]) is not int
            or any(not isinstance(ohlcv[index], str) for index in (1, 2, 3, 4, 6))
        ):
            # The adapter converts this CCXT error at the operation boundary.
            raise ccxt.BadResponse("Unexpected Kraken OHLC format")
        timestamp, open_, high, low, close, _, volume, _ = ohlcv
        return [timestamp * 1000, open_, high, low, close, volume]

    def parse_ohlcvs(
        self,
        ohlcvs: list,
        market: Any = None,
        timeframe: str = "1m",
        since: int | None = None,
        limit: int | None = None,
        tail: bool = False,
    ) -> list[list]:
        rows = super().parse_ohlcvs(ohlcvs, market, timeframe, since, limit, tail)
        if not rows:
            return []
        # The exchange marks the final wire row as uncommitted. CCXT may trim
        # that row for a historical request, so use the wire array's boundary.
        current_timestamp = ohlcvs[-1][0] * 1000
        return [[*row, row[0] != current_timestamp] for row in rows]


KRAKEN_API = "https://api.kraken.com"
KRAKEN_DOCS = "https://docs.kraken.com/api-reference/market-data/get-ohlc-data"
KRAKEN_TERMS = "https://www.kraken.com/legal/global-terms"
KRAKEN_HISTORY_LIMIT = 720
