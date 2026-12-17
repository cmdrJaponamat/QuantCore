"""Read-only public spot market data via the CCXT unified API."""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from time import perf_counter
from typing import Protocol, Self
from uuid import uuid4

import ccxt
from pydantic import TypeAdapter, ValidationError

from quantcore.adapters.base import (
    HealthCheckResult,
    HistoryLimits,
    InstrumentCatalog,
    MarketBarRequest,
    MarketBarResult,
    MarketDataAdapter,
    MarketRequest,
)
from quantcore.adapters.crypto.config import CCXTSettings
from quantcore.adapters.crypto.constants import (
    KRAKEN_API,
    KRAKEN_DOCS,
    KRAKEN_HISTORY_LIMIT,
    KRAKEN_TERMS,
)
from quantcore.adapters.crypto.kraken import KrakenExact
from quantcore.adapters.http import parse_retry_after
from quantcore.core.bars import BAR_PERIODS, MarketBar, PriceSemantics, StandardPriceMetric
from quantcore.core.enums import (
    Completeness,
    InstrumentType,
    MappingStatus,
    MarketDataType,
    MarketType,
    Operation,
    QualitySeverity,
    Resolution,
    SnapshotStatus,
    SourceStatus,
    SourceType,
    VariantScope,
)
from quantcore.core.errors import (
    AuthenticationError,
    ConfigurationError,
    InvalidResponseError,
    RateLimitError,
    SchemaMismatchError,
    SourceTimeoutError,
    SourceUnavailableError,
    UnsupportedOperationError,
)
from quantcore.core.models import (
    AdapterCapabilities,
    DataProvenance,
    DataQualityIssue,
    DataSource,
    DataUsagePolicy,
    Instant,
    Instrument,
    Market,
    MarketSegment,
    SourceInstrumentMapping,
    SourceMarketMapping,
    SourceResponse,
    SpotSegmentAttributes,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_INSTANT = TypeAdapter(Instant)


class PublicExchange(Protocol):
    id: str
    has: Mapping
    timeframes: Mapping
    last_response_headers: Mapping | None

    def load_markets(self) -> Mapping: ...
    def fetch_ohlcv(self, symbol: str, timeframe: str, since: int | None, limit: int) -> list: ...
    def fetch_status(self) -> Mapping: ...
    def close(self) -> None: ...


class CCXTMarketAdapter(MarketDataAdapter):
    def __init__(
        self,
        config: CCXTSettings | None = None,
        *,
        exchange: PublicExchange | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.config = config or CCXTSettings()
        venue = self.config.exchange_id
        self._source_id = f"ccxt:{venue}"
        self._clock = clock
        if (
            venue != "kraken"
            or self.config.max_candles > KRAKEN_HISTORY_LIMIT
            or (exchange is not None and exchange.id != venue)
        ):
            raise ConfigurationError(source_id=self._source_id, operation=Operation.FETCH_BARS)
        self._exchange = (
            exchange
            if exchange is not None
            else KrakenExact({"timeout": self.config.timeout_ms, "enableRateLimit": True})
        )
        self._owns_exchange = exchange is None
        self.guards_transport_requests = exchange is None or isinstance(exchange, KrakenExact)
        self._markets: Mapping | None = None
        self.market = Market(
            market_id=f"crypto:{venue}",
            market_type=MarketType.CRYPTO_EXCHANGE,
            name=venue,
            platform=venue,
            environment="production",
        )
        self.segment = MarketSegment(
            market_segment_id=f"{self.market.market_id}:spot",
            market_id=self.market.market_id,
            segment_key="spot",
            attributes=SpotSegmentAttributes(venue=venue),
        )
        self.market_mapping = SourceMarketMapping(
            source_market_mapping_id=f"{self._source_id}:spot",
            source_market_namespace=f"{venue}:public",
            source_market_id="spot",
            source_id=self._source_id,
            market_segment_id=self.segment.market_segment_id,
            mapping_status=MappingStatus.VERIFIED,
            verification_method="venue-spot-api",
            verified_at=self._now(),
            valid_from=_EPOCH,
            evidence_reference=KRAKEN_DOCS,
        )
        self.usage_policy = DataUsagePolicy(
            usage_policy_id=f"{self._source_id}:spot-ohlcv:v1",
            source_id=self._source_id,
            dataset_scope=f"{venue}:spot:ohlcv",
            policy_version="1",
            terms_url=KRAKEN_TERMS,
            valid_from=_EPOCH,
            evidence_reference=(KRAKEN_TERMS,),
        )
        if self._exchange.has.get("fetchOHLCV") is not True or any(
            tf.value not in (self._exchange.timeframes or {}) for tf in self.config.timeframes
        ):
            self.close()
            raise UnsupportedOperationError(
                source_id=self._source_id, operation=Operation.FETCH_BARS
            )
        self._source = DataSource(
            source_id=self._source_id,
            source_key=self._source_id,
            name=venue,
            source_type=SourceType.VENUE_API,
            status=SourceStatus.ACTIVE,
            base_url=KRAKEN_API,
            documentation_url=KRAKEN_DOCS,
            terms_url=KRAKEN_TERMS,
            schema_version="kraken-spot-ohlc-v1",
            capabilities=AdapterCapabilities(
                data_types={MarketDataType.MARKET_BAR},
                supports_snapshot=False,
                supports_catalog=True,
                requires_authentication=False,
                bar_resolutions=frozenset(self.config.timeframes),
            ),
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_exchange:
            self._exchange.close()
            self._owns_exchange = False

    @property
    def source(self) -> DataSource:
        return self._source

    def _now(self) -> datetime:
        return _INSTANT.validate_python(self._clock())

    def _call[T](self, operation: Operation, fn: Callable[[], T]) -> T:
        fields = {"source_id": self._source_id, "operation": operation}
        try:
            return fn()
        except (ccxt.RateLimitExceeded, ccxt.DDoSProtection):
            headers = self._exchange.last_response_headers or {}
            header = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
            raise RateLimitError(
                **fields, retry_after=parse_retry_after(header, self._now())
            ) from None
        except (ccxt.AuthenticationError, ccxt.PermissionDenied):
            raise AuthenticationError(**fields) from None
        except ccxt.RequestTimeout:
            raise SourceTimeoutError(**fields) from None
        except ccxt.NetworkError:
            raise SourceUnavailableError(**fields) from None
        except ccxt.NotSupported:
            raise UnsupportedOperationError(**fields) from None
        except (ccxt.BadSymbol, ccxt.ArgumentsRequired):
            raise ConfigurationError(**fields) from None
        except ccxt.BadResponse:
            raise SchemaMismatchError(**fields) from None
        except ccxt.BaseError:
            raise InvalidResponseError(**fields) from None

    def _check_market(self, request: MarketRequest, operation: Operation) -> None:
        if request.market != self.market_mapping:
            raise ConfigurationError(source_id=self._source_id, operation=operation)

    def get_instruments(self, request: MarketRequest) -> InstrumentCatalog:
        self._check_market(request, Operation.GET_INSTRUMENTS)
        return self._catalog(self.config.symbols, Operation.GET_INSTRUMENTS)

    def _catalog(self, symbols: tuple[str, ...], operation: Operation) -> InstrumentCatalog:
        if self._markets is None:
            self._markets = self._call(operation, self._exchange.load_markets)
        instruments = []
        mappings = []
        for symbol in symbols:
            row = self._markets.get(symbol)
            if (
                not isinstance(row, Mapping)
                or row.get("spot") is not True
                or row.get("active") is False
                or row.get("quote") != self.config.quote_currency
            ):
                raise ConfigurationError(source_id=self._source_id, operation=operation)
            try:
                venue_id = row["id"]
                base = row["base"]
                instrument = Instrument(
                    instrument_id=f"{self.segment.market_segment_id}:{venue_id}",
                    instrument_type=InstrumentType.SPOT_PAIR,
                    namespace=self.segment.market_segment_id,
                    instrument_key=venue_id,
                    symbol=symbol,
                    base_asset=base,
                    quote_asset=row["quote"],
                    unit_of_measure=base,
                )
                mappings.append(
                    SourceInstrumentMapping(
                        source_id=self._source_id,
                        source_instrument_id=venue_id,
                        source_instrument_mapping_id=f"{self._source_id}:spot:{venue_id}",
                        source_instrument_namespace=self.market_mapping.source_market_namespace,
                        source_market_mapping_id=self.market_mapping.source_market_mapping_id,
                        source_variant_scope=VariantScope.NOT_APPLICABLE,
                        instrument_id=instrument.instrument_id,
                        mapping_status=MappingStatus.VERIFIED,
                        verification_method="ccxt-load-markets",
                        verified_at=self._now(),
                        evidence_reference=KRAKEN_DOCS,
                        valid_from=_EPOCH,
                    )
                )
            except (KeyError, ValidationError):
                raise SchemaMismatchError(source_id=self._source_id, operation=operation) from None
            instruments.append(instrument)
        return InstrumentCatalog(
            market=self.market_mapping,
            source_type=self.source.source_type,
            instruments=tuple(instruments),
            mappings=tuple(mappings),
            completeness=Completeness.COMPLETE,
        )

    def history_limits(
        self, data_type: MarketDataType, resolution: Resolution
    ) -> HistoryLimits | None:
        if data_type != MarketDataType.MARKET_BAR or resolution not in self.config.timeframes:
            return None
        return HistoryLimits(
            max_records=self.config.max_candles,
            recent_intervals=KRAKEN_HISTORY_LIMIT + 1,
            server_time_range=True,
        )

    def fetch_bars(self, request: MarketBarRequest) -> MarketBarResult:
        operation = Operation.FETCH_BARS
        self._check_market(request, operation)
        period = BAR_PERIODS[request.timeframe]
        now = self._now()
        end_limit = now
        if request.include_open:
            end_limit = now - (now - _EPOCH) % period + period
        if (
            request.symbol not in self.config.symbols
            or request.timeframe not in self.source.capabilities.bar_resolutions
            or request.limit > self.config.max_candles
            or request.cursor is not None
            or (
                request.start is not None
                and request.end is not None
                and (
                    request.end - request.start > period * request.limit or request.end > end_limit
                )
            )
        ):
            raise ConfigurationError(source_id=self._source_id, operation=operation)
        started = self._now()
        timer = perf_counter()
        catalog = self._catalog((request.symbol,), operation)
        instrument = catalog.instruments[0]
        since = (request.start - _EPOCH) // timedelta(milliseconds=1) if request.start else None
        rows = self._call(
            operation,
            lambda: self._exchange.fetch_ohlcv(
                request.symbol, request.timeframe.value, since, request.limit
            ),
        )
        received = self._now()
        response_id = str(uuid4())
        endpoint = "ccxt.fetch_ohlcv"
        provenance = DataProvenance(
            provenance_id=response_id,
            source_id=self._source_id,
            source_type=self.source.source_type,
            source_market_namespace=self.market_mapping.source_market_namespace,
            source_market_id=self.market_mapping.source_market_id,
            source_market_mapping_id=self.market_mapping.source_market_mapping_id,
            response_id=response_id,
            run_id=request.run_id,
            endpoint=endpoint,
            requested_at=started,
            received_at=received,
            usage_policy_id=self.usage_policy.usage_policy_id,
            normalizer_version="1",
            domain_schema_version="1",
            source_schema_version=self.source.schema_version,
        )
        bars = []
        rejected = 0
        seen = set()
        try:
            if not isinstance(rows, (list, tuple)) or len(rows) > request.limit:
                raise ValueError("unexpected OHLCV batch")
            for row in rows:
                ms, open_, high, low, close, volume, *flags = row
                if len(flags) > 1 or (flags and type(flags[0]) is not bool):
                    raise ValueError("unexpected OHLCV finality")
                if type(ms) is not int:
                    raise ValueError("unexpected OHLCV timestamp")
                start = _EPOCH + timedelta(milliseconds=ms)
                if start in seen:
                    raise ValueError("duplicate OHLCV timestamp")
                seen.add(start)
                if (request.start is not None and start < request.start) or (
                    request.end is not None and start >= request.end
                ):
                    rejected += 1
                    continue
                end = start + period
                bars.append(
                    MarketBar(
                        source_id=self._source_id,
                        market_segment_id=self.segment.market_segment_id,
                        instrument_id=instrument.instrument_id,
                        timeframe=request.timeframe,
                        open_time=start,
                        close_time=end,
                        open=open_,
                        high=high,
                        low=low,
                        close=close,
                        volume=volume,
                        price_semantics=PriceSemantics.TRADE_BASED,
                        price_metric=StandardPriceMetric.EXECUTED_TRADE,
                        quote_currency=self.config.quote_currency,
                        volume_unit=instrument.unit_of_measure,
                        # A unified six-field injected exchange has no finality signal.
                        is_closed=end <= started and (not flags or flags[0]),
                        received_at=received,
                        available_at=received,
                        provenance=provenance,
                    )
                )
        except (ValueError, TypeError, OverflowError):
            raise SchemaMismatchError(source_id=self._source_id, operation=operation) from None
        bars.sort(key=lambda bar: bar.open_time)
        gap = any(a.close_time != b.open_time for a, b in zip(bars, bars[1:]))
        if request.start is not None:
            gap = (
                gap
                or not bars
                or bars[0].open_time != request.start
                or bars[-1].close_time != request.end
            )
        issues = (
            (
                DataQualityIssue(
                    issue_type="OHLCV_COVERAGE_GAP",
                    severity=QualitySeverity.WARNING,
                    detected_at=received,
                    source_instrument_mapping_id=catalog.mappings[0].source_instrument_mapping_id,
                ),
            )
            if gap
            else ()
        )
        status = (
            SnapshotStatus.PARTIAL if gap else SnapshotStatus.NEW if bars else SnapshotStatus.EMPTY
        )
        return MarketBarResult(
            market=self.market_mapping,
            source_type=self.source.source_type,
            status=status,
            symbol=request.symbol,
            timeframe=request.timeframe,
            observations=tuple(bars),
            catalog=catalog,
            usage_policy=self.usage_policy,
            provenance=provenance,
            quality_issues=issues,
            response=SourceResponse(
                response_id=response_id,
                endpoint=endpoint,
                requested_at=started,
                received_at=received,
                records_received=len(rows),
                records_rejected=rejected,
                source_fields=("timestamp", "open", "high", "low", "close", "volume"),
                request_duration=timedelta(seconds=perf_counter() - timer),
            ),
        )

    def health_check(self) -> HealthCheckResult:
        result = self._call(Operation.HEALTH_CHECK, self._exchange.fetch_status)
        if not isinstance(result, Mapping) or not isinstance(result.get("status"), str):
            raise SchemaMismatchError(source_id=self._source_id, operation=Operation.HEALTH_CHECK)
        return HealthCheckResult(
            source_id=self._source_id,
            source_type=self.source.source_type,
            checked_at=self._now(),
            available=result.get("status") == "ok",
        )
