"""Domain facts, ports and pure workflow decisions."""

from datetime import UTC, datetime


def utcnow() -> datetime:
    return datetime.now(UTC)
