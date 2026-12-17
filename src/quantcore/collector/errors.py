"""Safe error categories for run reports."""

from enum import StrEnum


class ErrorCategory(StrEnum):
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    RATE_LIMIT = "RATE_LIMIT"
    SOURCE_TIMEOUT = "SOURCE_TIMEOUT"
    AUTHENTICATION = "AUTHENTICATION"
    INVALID_RESPONSE = "INVALID_RESPONSE"
    SCHEMA_MISMATCH = "SCHEMA_MISMATCH"
    UNSUPPORTED_OPERATION = "UNSUPPORTED_OPERATION"
    CONFIGURATION = "CONFIGURATION"
    VALIDATION = "VALIDATION"
    POLICY = "POLICY"
    STORAGE = "STORAGE"
    RAW_STORAGE = "RAW_STORAGE"
    ADAPTER = "ADAPTER"


class CollectionValidationError(Exception):
    """The adapter result and the collection request disagree."""
