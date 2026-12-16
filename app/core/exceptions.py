"""Custom domain exceptions for the Automotive Recall platform."""


class RecallPlatformError(Exception):
    """Base exception for all platform errors."""


class IngestionError(RecallPlatformError):
    """Raised when source DB or NHTSA API extraction fails."""


class StreamingError(RecallPlatformError):
    """Raised when Kafka producer or consumer operations fail."""


class StorageError(RecallPlatformError):
    """Raised when MinIO or DuckDB persistence fails."""


class ValidationError(RecallPlatformError):
    """Raised when data validation encounters an unrecoverable error."""
