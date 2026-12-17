"""Bounded Kraken OHLCVT CSV adapter for explicitly synthetic fixtures."""

from bisect import bisect_left
from collections.abc import Callable
from csv import Error as CSVError
from csv import reader
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from re import fullmatch
from typing import Annotated, Literal, NamedTuple

from pydantic import Field, PositiveInt, StringConstraints, TypeAdapter, ValidationError

from quantcore.adapters.base import (
    HistoryLimits,
    InstrumentCatalog,
    MarketBarRequest,
    MarketBarResult,
    MarketDataAdapter,
    MarketRequest,
)
from quantcore.adapters.historical import EPOCH, dataset_identity, delivery, spot_catalog
from quantcore.core.bars import BAR_PERIODS, MarketBar, PriceSemantics, StandardPriceMetric, aligned
from quantcore.core.enums import (
    DataPermission,
    MappingStatus,
    MarketDataType,
    Operation,
    Resolution,
    SnapshotStatus,
    SourceStatus,
    SourceType,
)
from quantcore.core.errors import ConfigurationError, InvalidResponseError, SchemaMismatchError
from quantcore.core.execution import checkpoint
from quantcore.core.models import (
    AdapterCapabilities,
    DataSource,
    DataUsagePolicy,
    DomainModel,
    Instant,
    SourceMarketMapping,
)

_SOURCE = "synthetic:kraken-csv"
_SYMBOLS = {"BTC/USD": "XBTUSD", "ETH/USD": "ETHUSD", "SOL/USD": "SOLUSD"}
_CLOCK = TypeAdapter(Instant)


class KrakenCSVFixture(DomainModel):
    symbol: Literal["BTC/USD", "ETH/USD", "SOL/USD"]
    resolution: Resolution
    path: Path
    sha256: Annotated[str, StringConstraints(strict=True, pattern=r"^[a-f0-9]{64}$")]
    synthetic: Literal[True]


class KrakenFixtureLimits(DomainModel):
    max_file_bytes: PositiveInt = Field(default=2 * 1024 * 1024, le=16 * 1024 * 1024)
    max_rows: PositiveInt = Field(default=30_000, le=250_000)
    max_page: PositiveInt = Field(default=720, le=10_000)


class _Candle(NamedTuple):
    start: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    trades: int


def _parse(body: bytes, timeframe: Resolution, row_limit: int) -> tuple[_Candle, ...]:
    rows: list[_Candle] = []
    for index, row in enumerate(reader(body.decode("ascii").splitlines(), strict=True)):
        if index % 256 == 0:
            checkpoint()
        if (
            index >= row_limit
            or len(row) != 7
            or not fullmatch(r"[0-9]{1,10}", row[0])
            or not fullmatch(r"[0-9]{1,12}", row[6])
            or any(not fullmatch(r"[0-9]{1,18}(?:\.[0-9]{1,18})?", value) for value in row[1:6])
        ):
            raise ValueError("invalid_ohlcvt_record")
        point = _Candle(
            EPOCH + timedelta(seconds=int(row[0])),
            *(Decimal(value) for value in row[1:6]),
            int(row[6]),
        )
        if (
            not aligned(point.start, timeframe)
            or not 0
            < point.low
            <= min(point.open, point.close)
            <= max(point.open, point.close)
            <= point.high
            or point.volume <= 0
            or point.trades <= 0
            or (rows and point.start < rows[-1].start)
        ):
            raise ValueError("invalid_ohlcvt_series")
        if rows and point.start == rows[-1].start:
            if point != rows[-1]:
                raise ValueError("conflicting_ohlcvt_interval")
            continue
        rows.append(point)
    return tuple(rows)


class KrakenFixtureAdapter(MarketDataAdapter):
    guards_transport_requests = True

    def __init__(
        self,
        fixtures: tuple[KrakenCSVFixture, ...],
        *,
        limits: KrakenFixtureLimits | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.limits = limits or KrakenFixtureLimits()
        self._clock = clock
        self._fixtures = {(item.symbol, item.resolution): item for item in fixtures}
        if not fixtures or len(fixtures) != len(self._fixtures):
            raise ValueError("invalid_fixture_manifest")
        for spec in fixtures:
            minutes = BAR_PERIODS[spec.resolution] // timedelta(minutes=1)
            if spec.path.name != f"{_SYMBOLS[spec.symbol]}_{minutes}.csv":
                raise ValueError("unexpected_fixture_member")
        self.history_identity = dataset_identity(
            self.limits.model_dump_json(),
            *(
                self._fixtures[key].model_dump_json(exclude={"path"})
                for key in sorted(self._fixtures)
            ),
        )
        self._source = DataSource(
            source_id=_SOURCE,
            source_key="kraken-csv-fixture",
            name="Synthetic Kraken OHLCVT CSV",
            source_type=SourceType.SYNTHETIC,
            capabilities=AdapterCapabilities(
                data_types={MarketDataType.MARKET_BAR},
                supports_snapshot=False,
                supports_catalog=True,
                requires_authentication=False,
                bar_resolutions={item.resolution for item in fixtures},
            ),
            status=SourceStatus.ACTIVE,
            schema_version="kraken-ohlcvt-csv-v1",
        )
        self.market_mapping = SourceMarketMapping(
            source_id=_SOURCE,
            source_market_mapping_id=f"{_SOURCE}:spot",
            source_market_namespace=_SOURCE,
            source_market_id="spot",
            market_segment_id="synthetic:crypto:kraken-spot",
            mapping_status=MappingStatus.UNVERIFIED,
            valid_from=EPOCH,
        )
        self._policy = DataUsagePolicy(
            source_id=_SOURCE,
            usage_policy_id=f"{_SOURCE}:v1",
            dataset_scope=f"{_SOURCE}:fixtures",
            policy_version="1",
            valid_from=EPOCH,
            normalized_storage_allowed=DataPermission.ALLOWED,
            historical_archive_allowed=DataPermission.ALLOWED,
            statistical_analysis_allowed=DataPermission.ALLOWED,
            derived_data_allowed=DataPermission.ALLOWED,
        )
        symbols = sorted({item.symbol for item in fixtures})
        self._catalog = spot_catalog(
            self.source,
            self.market_mapping,
            tuple((symbol, _SYMBOLS[symbol]) for symbol in symbols),
        )
        self._cached: tuple[KrakenCSVFixture, tuple[_Candle, ...]] | None = None

    @property
    def source(self) -> DataSource:
        return self._source

    def get_instruments(self, request: MarketRequest) -> InstrumentCatalog:
        if request.market != self.market_mapping:
            raise ConfigurationError(source_id=_SOURCE, operation=Operation.GET_INSTRUMENTS)
        return self._catalog

    def history_limits(
        self, data_type: MarketDataType, resolution: Resolution
    ) -> HistoryLimits | None:
        if (
            data_type != MarketDataType.MARKET_BAR
            or resolution not in self.source.capabilities.bar_resolutions
        ):
            return None
        return HistoryLimits(max_records=self.limits.max_page, server_time_range=False)

    def _read(self, fixture: KrakenCSVFixture) -> tuple[_Candle, ...]:
        if self._cached is not None and self._cached[0] == fixture:
            return self._cached[1]
        fields = {"source_id": _SOURCE, "operation": Operation.FETCH_BARS}
        try:
            if not fixture.path.is_file():
                raise InvalidResponseError(**fields)
            with fixture.path.open("rb") as stream:
                body = stream.read(self.limits.max_file_bytes + 1)
        except OSError:
            raise InvalidResponseError(**fields) from None
        if len(body) > self.limits.max_file_bytes or sha256(body).hexdigest() != fixture.sha256:
            raise InvalidResponseError(**fields)
        try:
            rows = _parse(body, fixture.resolution, self.limits.max_rows)
        except (ValueError, CSVError):
            raise SchemaMismatchError(**fields) from None
        self._cached = fixture, rows
        return rows

    def fetch_bars(self, request: MarketBarRequest) -> MarketBarResult:
        fields = {"source_id": _SOURCE, "operation": Operation.FETCH_BARS}
        started = _CLOCK.validate_python(self._clock())
        fixture = self._fixtures.get((request.symbol, request.timeframe))
        period = BAR_PERIODS[request.timeframe]
        if (
            request.market != self.market_mapping
            or fixture is None
            or request.cursor is not None
            or request.start is None
            or request.end is None
            or request.limit > self.limits.max_page
            or request.end - request.start > request.limit * period
        ):
            raise ConfigurationError(**fields)
        rows = self._read(fixture)
        start = bisect_left(rows, request.start, key=lambda row: row.start)
        last_closed = started - (started - EPOCH) % period
        end = bisect_left(rows, min(request.end, last_closed), key=lambda row: row.start)
        selected = rows[start:end]
        received = _CLOCK.validate_python(self._clock())
        response, provenance = delivery(
            self.market_mapping,
            self.source,
            self._policy,
            endpoint=f"synthetic:kraken/{fixture.path.name}",
            checksum=fixture.sha256,
            started=started,
            received=received,
            run_id=request.run_id,
            records=len(selected),
        )
        catalog = spot_catalog(
            self.source, self.market_mapping, ((request.symbol, _SYMBOLS[request.symbol]),)
        )
        instrument = catalog.instruments[0]
        try:
            observations = tuple(
                MarketBar(
                    source_id=_SOURCE,
                    market_segment_id=self.market_mapping.market_segment_id,
                    instrument_id=instrument.instrument_id,
                    timeframe=request.timeframe,
                    open_time=row.start,
                    close_time=row.start + period,
                    open=row.open,
                    high=row.high,
                    low=row.low,
                    close=row.close,
                    volume=row.volume,
                    quote_currency=instrument.quote_asset,
                    volume_unit=instrument.unit_of_measure,
                    is_closed=True,
                    received_at=received,
                    available_at=received,
                    provenance=provenance,
                    price_semantics=PriceSemantics.TRADE_BASED,
                    price_metric=StandardPriceMetric.EXECUTED_TRADE,
                )
                for row in selected
            )
        except ValidationError:
            raise SchemaMismatchError(**fields) from None
        return MarketBarResult(
            market=self.market_mapping,
            source_type=self.source.source_type,
            response=response,
            usage_policy=self._policy,
            provenance=provenance,
            catalog=catalog,
            status=SnapshotStatus.NEW if observations else SnapshotStatus.EMPTY,
            observations=observations,
            symbol=request.symbol,
            timeframe=request.timeframe,
        )
