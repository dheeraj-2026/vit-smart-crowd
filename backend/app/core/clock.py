"""Injectable clock protocol for deterministic time handling and testing."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Protocol
from zoneinfo import ZoneInfo


class Clock(Protocol):
    """Abstract clock returning timezone-aware UTC datetimes."""

    def now_utc(self) -> datetime:
        """Return current UTC timestamp."""
        ...

    def today_local(self, tz: ZoneInfo) -> date:
        """Return current calendar date in the given timezone."""
        ...


class SystemClock:
    """Production clock backed by the system wall clock."""

    def now_utc(self) -> datetime:
        return datetime.now(UTC)

    def today_local(self, tz: ZoneInfo) -> date:
        return self.now_utc().astimezone(tz).date()


class FrozenClock:
    """Deterministic clock for tests."""

    def __init__(self, current_utc: datetime) -> None:
        if current_utc.tzinfo is None:
            raise ValueError("FrozenClock requires a timezone-aware datetime")
        self._current_utc = current_utc.astimezone(UTC)

    def now_utc(self) -> datetime:
        return self._current_utc

    def today_local(self, tz: ZoneInfo) -> date:
        return self._current_utc.astimezone(tz).date()

    def set(self, new_utc: datetime) -> None:
        if new_utc.tzinfo is None:
            raise ValueError("FrozenClock requires a timezone-aware datetime")
        self._current_utc = new_utc.astimezone(UTC)


def get_clock() -> Clock:
    """FastAPI dependency returning the default production clock."""
    return SystemClock()
