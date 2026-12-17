"""Vocabulary shared by data models and adapters."""

from enum import StrEnum


class MarketType(StrEnum):
    GAME_AUCTION = "GAME_AUCTION"
    CRYPTO_EXCHANGE = "CRYPTO_EXCHANGE"
    STOCK_EXCHANGE = "STOCK_EXCHANGE"
    COMMODITY_EXCHANGE = "COMMODITY_EXCHANGE"
    MARKETPLACE = "MARKETPLACE"


class SourceType(StrEnum):
    VENUE_API = "VENUE_API"
    INTERMEDIARY = "INTERMEDIARY"
    DATASET = "DATASET"
    ADDON_SCAN = "ADDON_SCAN"
    SYNTHETIC = "SYNTHETIC"


class SourceStatus(StrEnum):
    ACTIVE = "ACTIVE"
    UNVERIFIED = "UNVERIFIED"
    INACTIVE = "INACTIVE"


class InstrumentType(StrEnum):
    GAME_ITEM = "GAME_ITEM"
    SPOT_PAIR = "SPOT_PAIR"
    SECURITY = "SECURITY"


class MappingStatus(StrEnum):
    UNVERIFIED = "UNVERIFIED"
    VERIFIED = "VERIFIED"
    AMBIGUOUS = "AMBIGUOUS"
    RETIRED = "RETIRED"


class VariantScope(StrEnum):
    NOT_APPLICABLE = "NOT_APPLICABLE"
    PLAIN = "PLAIN"
    SPECIFIC = "SPECIFIC"
    BASE_ITEM_SERIES = "BASE_ITEM_SERIES"
    UNKNOWN = "UNKNOWN"


class PriceDomain(StrEnum):
    POSITIVE = "POSITIVE"
    NON_NEGATIVE = "NON_NEGATIVE"
    SIGNED = "SIGNED"


class PriceBasis(StrEnum):
    PER_UNIT = "PER_UNIT"
    PER_LOT = "PER_LOT"


class DataQualityStatus(StrEnum):
    VALID = "VALID"
    SUSPECT = "SUSPECT"
    INVALID = "INVALID"
    INCOMPLETE = "INCOMPLETE"
    UNKNOWN = "UNKNOWN"


class ObservationState(StrEnum):
    OBSERVED = "OBSERVED"
    NO_ACTIVE_OFFERS = "NO_ACTIVE_OFFERS"
    MISSING = "MISSING"


class Completeness(StrEnum):
    COMPLETE = "COMPLETE"
    PARTIAL = "PARTIAL"
    UNKNOWN = "UNKNOWN"


class CoverageScope(StrEnum):
    FULL_MARKET = "FULL_MARKET"
    FILTERED = "FILTERED"


class ObservationTimeBasis(StrEnum):
    SOURCE_TIMESTAMP = "SOURCE_TIMESTAMP"
    SOURCE_BUCKET = "SOURCE_BUCKET"


class AvailabilityBasis(StrEnum):
    LIVE_READY = "LIVE_READY"
    SOURCE_VERSION_PUBLISHED = "SOURCE_VERSION_PUBLISHED"
    SOURCE_VERSION_DATE_BOUND = "SOURCE_VERSION_DATE_BOUND"
    CONSERVATIVE_RECEIPT = "CONSERVATIVE_RECEIPT"
    UNKNOWN = "UNKNOWN"


class DataPermission(StrEnum):
    ALLOWED = "ALLOWED"
    PROHIBITED = "PROHIBITED"
    UNKNOWN = "UNKNOWN"
    CONDITIONAL = "CONDITIONAL"


class VerificationStatus(StrEnum):
    VERIFIED = "VERIFIED"
    PARTIAL = "PARTIAL"
    UNVERIFIED = "UNVERIFIED"


class MarketDataType(StrEnum):
    OFFER_SNAPSHOT = "OFFER_SNAPSHOT"
    OFFER_HISTORY = "OFFER_HISTORY"
    REFERENCE_HISTORY = "REFERENCE_HISTORY"
    MARKET_BAR = "MARKET_BAR"
    AUCTION_LISTING = "AUCTION_LISTING"
    OFFER_DEPTH = "OFFER_DEPTH"


class Resolution(StrEnum):
    MINUTE = "1m"
    HOURLY = "1h"
    DAILY = "1d"


class Operation(StrEnum):
    GET_INSTRUMENTS = "get_instruments"
    FETCH_SNAPSHOT = "fetch_snapshot"
    FETCH_HISTORY = "fetch_history"
    FETCH_BARS = "fetch_bars"
    HEALTH_CHECK = "health_check"


class SnapshotStatus(StrEnum):
    NEW = "NEW"
    NO_UPDATE = "NO_UPDATE"
    EMPTY = "EMPTY"
    PARTIAL = "PARTIAL"


class QualitySeverity(StrEnum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class PeriodStatus(StrEnum):
    OPEN = "OPEN"
    CLOSED = "CLOSED"
    UNKNOWN = "UNKNOWN"
