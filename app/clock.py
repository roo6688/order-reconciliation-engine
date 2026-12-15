"""Injectable time source and the canonical timestamp encoding used in the database."""

from collections.abc import Callable
from datetime import UTC, datetime

Clock = Callable[[], datetime]


def utc_now() -> datetime:
    """Return the current time as a timezone-aware UTC datetime."""
    return datetime.now(UTC)


def to_db(value: datetime) -> str:
    """Encode a datetime as a fixed-width UTC ISO-8601 string (lexically sortable)."""
    if value.tzinfo is None:
        raise ValueError("Naive datetimes are not allowed; pass a timezone-aware value")
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def from_db(value: str) -> datetime:
    """Decode a timestamp written by :func:`to_db`."""
    return datetime.fromisoformat(value)
