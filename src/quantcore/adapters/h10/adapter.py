"""Bounded H.10 backfill over a manifest of independently verified dated editions."""

from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_HALF_EVEN, Decimal, localcontext
from hashlib import sha256
from typing import Annotated, Self
from zoneinfo import ZoneInfo

import httpx
from pydantic import Field, PositiveInt, StringConstraints, TypeAdapter, model_validator

from quantcore.adapters.base import (
    HistoricalPriceObservation,
    HistoryLimits,
    HistoryRequest,
    HistoryResult,
    InstrumentCatalog,
    MarketDataAdapter,
    MarketRequest,
)
from quantcore.adapters.h10.parser import parse_release
from quantcore.adapters.historical import EPOCH, dataset_identity, delivery, spot_catalog
from quantcore.adapters.http import parse_retry_after
from quantcore.core.bars import aligned
from quantcore.core.enums import (
    AvailabilityBasis,
    Completeness,
    MappingStatus,
    MarketDataType,
    ObservationState,
    Operation,
    PeriodStatus,
    Resolution,
    SourceStatus,
    SourceType,
    VerificationStatus,
)
from quantcore.core.errors import (
    AuthenticationError,
    ConfigurationError,
    InvalidResponseError,
    RateLimitError,
    SchemaMismatchError,
    SourceTimeoutError,
    SourceUnavailableError,
)
from quantcore.core.execution import before_request, checkpoint
from quantcore.core.models import (
    AdapterCapabilities,
    DataSource,
    DataUsagePolicy,
    DomainModel,
    Id,
    Instant,
    SourceMarketMapping,
)

H10_URL = "https://www.federalreserve.gov/releases/h10/"
H10_TERMS = "https://www.federalreserve.gov/disclaimer.htm"
_SOURCE = "federal-reserve:h10"
_SCOPE = "h10:board-weekly-bilateral-rates"
_EASTERN = ZoneInfo("America/New_York")
_CLOCK = TypeAdapter(Instant)
_DAY = timedelta(days=1)
_SUPPORTED = {
    "EUR/USD": ("RXI$US_N.B.EU", "EMU MEMBERS", "EURO", True),
    "GBP/USD": ("RXI$US_N.B.UK", "UNITED KINGDOM", "POUND", True),
    "USD/JPY": ("RXI_N.B.JA", "JAPAN", "YEN", False),
    "USD/CHF": ("RXI_N.B.SZ", "SWITZERLAND", "FRANC", False),
    "AUD/USD": ("RXI$US_N.B.AL", "AUSTRALIA", "DOLLAR", True),
    "USD/CAD": ("RXI_N.B.CA", "CANADA", "DOLLAR", False),
}
type SHA256 = Annotated[str, StringConstraints(strict=True, pattern=r"^[a-f0-9]{64}$")]


class H10Release(DomainModel):
    release_date: date
    observation_dates: tuple[date, ...] = Field(min_length=1, max_length=7)
    sha256: SHA256
    evidence_reference: Id
    published_at: Instant | None = None

    @property
    def url(self) -> str:
        return f"{H10_URL}{self.release_date:%Y%m%d}/"

    @property
    def available_at(self) -> datetime:
        return self.published_at or datetime.combine(
            self.release_date + _DAY, time.min, tzinfo=_EASTERN
        ).astimezone(UTC)

    @property
    def revision(self) -> int:
        return (self.available_at - EPOCH) // timedelta(microseconds=1)

    @model_validator(mode="after")
    def check_dates(self) -> Self:
        if (
            self.release_date <= EPOCH.date()
            or tuple(sorted(set(self.observation_dates))) != self.observation_dates
            or self.observation_dates[-1] >= self.release_date
            or (
                self.published_at
                and self.published_at.astimezone(_EASTERN).date() < self.release_date
            )
        ):
            raise ValueError("invalid_h10_release_dates")
        return self


class H10Settings(DomainModel):
    symbols: tuple[Id, ...] = Field(default=tuple(_SUPPORTED), min_length=1, max_length=12)
    max_document_bytes: PositiveInt = Field(default=512 * 1024, le=2 * 1024 * 1024)
    max_releases: PositiveInt = Field(default=128, le=1_024)
    max_intervals: PositiveInt = Field(default=31, le=366)
    timeout_seconds: float = Field(default=10, gt=0, le=60)
    min_request_interval: timedelta = Field(default=timedelta(seconds=1), ge=timedelta(0))

    @model_validator(mode="after")
    def check_symbols(self) -> Self:
        if len(set(self.symbols)) != len(self.symbols) or any(
            symbol not in _SUPPORTED and _inverse(symbol) not in _SUPPORTED
            for symbol in self.symbols
        ):
            raise ValueError("unsupported_h10_symbol")
        return self


def _inverse(symbol: str) -> str:
    return "/".join(reversed(symbol.split("/")))


class H10Adapter(MarketDataAdapter):
    guards_transport_requests = True

    def __init__(
        self,
        releases: tuple[H10Release, ...],
        *,
        settings: H10Settings | None = None,
        policy: DataUsagePolicy | None = None,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.settings = settings or H10Settings()
        self._clock = clock
        if (
            not 0 < len(releases) <= self.settings.max_releases
            or len({release.available_at for release in releases}) != len(releases)
            or len({(release.release_date, release.sha256) for release in releases})
            != len(releases)
        ):
            raise ValueError("invalid_h10_manifest")
        self._releases = tuple(sorted(releases, key=lambda release: release.available_at))
        if policy is not None and (
            policy.source_id != _SOURCE
            or policy.dataset_scope != _SCOPE
            or policy.verification_status != VerificationStatus.VERIFIED
        ):
            raise ValueError("invalid_h10_policy_scope")
        self._policy = policy or DataUsagePolicy(
            source_id=_SOURCE,
            usage_policy_id=f"{_SOURCE}:pending",
            dataset_scope=_SCOPE,
            policy_version="1",
            terms_url=H10_TERMS,
            valid_from=EPOCH,
        )
        self.history_identity = dataset_identity(
            self.settings.model_dump_json(),
            self._policy.model_dump_json(),
            *(release.model_dump_json() for release in self._releases),
        )
        self._source = DataSource(
            source_id=_SOURCE,
            source_key="h10",
            name="Federal Reserve Board H.10",
            source_type=SourceType.DATASET,
            capabilities=AdapterCapabilities(
                data_types={MarketDataType.REFERENCE_HISTORY},
                supports_snapshot=False,
                supports_catalog=True,
                requires_authentication=False,
                history_resolutions={Resolution.DAILY},
            ),
            status=SourceStatus.ACTIVE,
            documentation_url=H10_URL,
            terms_url=H10_TERMS,
            attribution="Board of Governors of the Federal Reserve System",
            schema_version="h10-dated-html-v1",
        )
        self.market_mapping = SourceMarketMapping(
            source_id=_SOURCE,
            source_market_mapping_id=f"{_SOURCE}:bilateral",
            source_market_namespace="federal-reserve:h10-ddp",
            source_market_id="bilateral-noon-buying-rates",
            market_segment_id="fx:h10:reference",
            mapping_status=MappingStatus.UNVERIFIED,
            source_region="US",
            valid_from=EPOCH,
        )
        self._catalog = spot_catalog(
            self.source,
            self.market_mapping,
            tuple((symbol, self._pair(symbol)[0]) for symbol in self.settings.symbols),
        )
        self._client = httpx.Client(
            transport=transport,
            timeout=self.settings.timeout_seconds,
            follow_redirects=False,
            headers={"Accept-Encoding": "identity", "User-Agent": "QuantCore/0.1 H.10 research"},
        )

    @property
    def source(self) -> DataSource:
        return self._source

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _now(self) -> datetime:
        return _CLOCK.validate_python(self._clock())

    def _pair(self, symbol: str) -> tuple[str, str, str, bool]:
        return _SUPPORTED[symbol if symbol in _SUPPORTED else _inverse(symbol)]

    def get_instruments(self, request: MarketRequest) -> InstrumentCatalog:
        if request.market != self.market_mapping:
            raise ConfigurationError(source_id=_SOURCE, operation=Operation.GET_INSTRUMENTS)
        return self._catalog

    def history_limits(
        self, data_type: MarketDataType, resolution: Resolution
    ) -> HistoryLimits | None:
        if data_type != MarketDataType.REFERENCE_HISTORY or resolution != Resolution.DAILY:
            return None
        return HistoryLimits(
            max_records=self.settings.max_intervals,
            server_time_range=False,
            cursor_pagination=True,
            revisits_intervals=True,
            closed_weekdays=frozenset({5, 6}),
            min_request_interval=self.settings.min_request_interval,
        )

    def _load(self, release: H10Release) -> bytes:
        fields = {"source_id": _SOURCE, "operation": Operation.FETCH_HISTORY}
        before_request(Operation.FETCH_HISTORY.value)
        try:
            with self._client.stream("GET", release.url) as reply:
                status = reply.status_code
                if status in (401, 403):
                    raise AuthenticationError(**fields, http_status=status)
                if status == 429:
                    raise RateLimitError(
                        **fields,
                        http_status=status,
                        retry_after=parse_retry_after(
                            reply.headers.get("retry-after"), self._now()
                        ),
                    )
                if status >= 500:
                    raise SourceUnavailableError(**fields, http_status=status)
                if status != 200 or reply.headers.get("content-encoding", "identity") != "identity":
                    raise InvalidResponseError(**fields, http_status=status)
                data = bytearray()
                for chunk in reply.iter_bytes(chunk_size=16_384):
                    checkpoint()
                    if len(data) + len(chunk) > self.settings.max_document_bytes:
                        raise InvalidResponseError(**fields)
                    data.extend(chunk)
        except httpx.TimeoutException:
            raise SourceTimeoutError(**fields) from None
        except httpx.HTTPError:
            raise SourceUnavailableError(**fields) from None
        if sha256(data).hexdigest() != release.sha256:
            raise InvalidResponseError(**fields)
        return bytes(data)

    def fetch_history(self, request: HistoryRequest) -> HistoryResult:
        fields = {"source_id": _SOURCE, "operation": Operation.FETCH_HISTORY}
        limit = request.limit or self.settings.max_intervals
        if (
            request.market != self.market_mapping
            or request.instrument not in self._catalog.mappings
            or self.history_limits(request.data_type, request.resolution) is None
            or not aligned(request.period_start, request.resolution)
            or not aligned(request.period_end, request.resolution)
            or limit > self.settings.max_intervals
            or request.period_end - request.period_start > limit * _DAY
        ):
            raise ConfigurationError(**fields)
        symbol = next(
            item.symbol
            for item in self._catalog.instruments
            if item.instrument_id == request.instrument.instrument_id
        )
        start, end = request.period_start.date(), request.period_end.date()
        now = self._now()
        # Index into the immutable full manifest, so new eligibility cannot shift prior cursors.
        relevant = [
            index
            for index, release in enumerate(self._releases)
            if any(start <= day < end for day in release.observation_dates)
        ]
        if request.cursor is not None:
            if not request.cursor.isascii() or not request.cursor.isdecimal():
                raise ConfigurationError(**fields)
            index = int(request.cursor)
            if index not in relevant:
                raise ConfigurationError(**fields)
            relevant = relevant[relevant.index(index) :]
        relevant = [index for index in relevant if self._releases[index].available_at <= now]
        observations = []
        release = self._releases[relevant[0]] if relevant else None
        if release is not None:
            body = self._load(release)
            _, country, unit, usd_per_currency = self._pair(symbol)
            try:
                rates = parse_release(
                    body,
                    release.release_date,
                    release.observation_dates,
                    country=country,
                    unit=unit,
                    usd_per_currency=usd_per_currency,
                )
            except (ValueError, KeyError):
                raise SchemaMismatchError(**fields) from None
            inverse = symbol not in _SUPPORTED
            for day, rate in zip(release.observation_dates, rates, strict=True):
                if start <= day < end:
                    if inverse and rate is not None:
                        with localcontext(prec=50):
                            rate = (1 / rate).quantize(Decimal("1e-18"), rounding=ROUND_HALF_EVEN)
                    period = datetime.combine(day, time.min, tzinfo=UTC)
                    observations.append(
                        HistoricalPriceObservation(
                            data_type=MarketDataType.REFERENCE_HISTORY,
                            instrument=request.instrument,
                            period_start=period,
                            period_end=period + _DAY,
                            resolution=Resolution.DAILY,
                            currency=symbol.split("/")[1],
                            price_metrics={"reference_rate": rate},
                            aggregation_method={
                                "reference_rate": "h10-noon-ny-reciprocal-18"
                                if inverse
                                else "h10-noon-ny"
                            },
                            observation_state=ObservationState.MISSING
                            if rate is None
                            else ObservationState.OBSERVED,
                            period_status=PeriodStatus.CLOSED,
                            is_final=True,
                            revision=release.revision,
                            observed_at=datetime.combine(day, time(12), tzinfo=_EASTERN),
                            published_at=release.published_at,
                            version_evidence=release.evidence_reference,
                            version_sha256=release.sha256,
                            available_at=release.available_at,
                            availability_basis=AvailabilityBasis.SOURCE_VERSION_PUBLISHED
                            if release.published_at
                            else AvailabilityBasis.SOURCE_VERSION_DATE_BOUND,
                        )
                    )
        response, provenance = delivery(
            self.market_mapping,
            self.source,
            self._policy,
            endpoint=release.url if release else H10_URL,
            checksum=release.sha256 if release else None,
            started=now,
            received=self._now(),
            run_id=request.run_id,
            records=len(observations),
            http_status=200 if release else None,
        )
        return HistoryResult(
            market=self.market_mapping,
            source_type=self.source.source_type,
            response=response,
            usage_policy=self._policy,
            provenance=provenance,
            request=request,
            observations=tuple(observations),
            completeness=Completeness.COMPLETE,
            next_cursor=str(relevant[1]) if len(relevant) > 1 else None,
        )
