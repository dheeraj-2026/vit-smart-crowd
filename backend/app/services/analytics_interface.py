"""Analytics plugin interface for wait-time estimation and crowd forecasting.

Provides frozen data contracts, typing Protocols, a global provider registry,
dynamic startup loading via ``ANALYTICS_PROVIDER="pkg.module:register"``,
and a gap-free 5-minute rollup history helper.
"""

from __future__ import annotations

import importlib
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol, runtime_checkable

from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories import rollup_repo
from app.services.rollup_service import floor_5min

logger = logging.getLogger(__name__)

DEFAULT_FORECAST_HORIZON_BUCKETS = 12
DEFAULT_FORECAST_HISTORY_HOURS = 24


@dataclass(frozen=True)
class RollupRow:
    """Single 5-minute rollup bucket with cumulative occupancy for analytics."""

    venue_id: str
    bucket_start: datetime
    entries: int
    exits: int
    net_delta: int
    cumulative_occupancy: int
    arrival_rate_lambda: float  # arrivals per minute


@dataclass(frozen=True)
class ForecastPoint:
    """Single future forecast point returned by a Forecaster provider."""

    bucket_start: datetime
    predicted_occupancy: float
    predicted_wait_minutes: float | None = None


@dataclass(frozen=True)
class VenueParams:
    """Static venue capacity and queueing parameters passed to analytics providers."""

    venue_id: str
    capacity: int
    service_channels_c: int
    service_rate_mu_per_min: float | None


@runtime_checkable
class WaitTimeEstimator(Protocol):
    """Protocol for M/M/c or custom wait-time estimators."""

    def estimate_wait_minutes(
        self, venue: VenueParams, lam_per_min: float, occupancy: float
    ) -> float | None: ...


@runtime_checkable
class Forecaster(Protocol):
    """Protocol for short-horizon crowd occupancy and wait-time forecasters."""

    def forecast(
        self, venue: VenueParams, history: Sequence[RollupRow], horizon_buckets: int
    ) -> list[ForecastPoint]: ...


_wait_estimator: WaitTimeEstimator | None = None
_forecaster: Forecaster | None = None
_provider_generation: int = 0


def register_provider(
    wait: WaitTimeEstimator | None = None,
    forecaster: Forecaster | None = None,
) -> None:
    """Register optional wait-time estimator and/or forecaster providers."""
    global _wait_estimator, _forecaster, _provider_generation
    if wait is not None:
        _wait_estimator = wait
    if forecaster is not None:
        _forecaster = forecaster
    _provider_generation += 1


def clear_providers() -> None:
    """Reset registered analytics providers to None (primarily for testing)."""
    global _wait_estimator, _forecaster, _provider_generation
    _wait_estimator = None
    _forecaster = None
    _provider_generation += 1


def get_provider_generation() -> int:
    """Return a monotonic counter bumped whenever providers are registered or cleared."""
    return _provider_generation


def get_wait_estimator() -> WaitTimeEstimator | None:
    """Return the currently registered WaitTimeEstimator, if any."""
    return _wait_estimator


def get_forecaster() -> Forecaster | None:
    """Return the currently registered Forecaster, if any."""
    return _forecaster


def load_provider_from_spec(spec: str) -> bool:
    """Import and invoke a provider registration entrypoint ``pkg.module:callable``.

    Returns True if a provider spec was loaded and invoked, False if spec is empty.
    Raises ValueError, ImportError, AttributeError, or TypeError on invalid specs.
    """
    cleaned = spec.strip()
    if not cleaned:
        return False

    if ":" not in cleaned:
        raise ValueError(
            f"Invalid ANALYTICS_PROVIDER spec {cleaned!r}; expected 'pkg.module:callable'"
        )

    module_path, attr_name = cleaned.split(":", 1)
    module_path = module_path.strip()
    attr_name = attr_name.strip()
    if not module_path or not attr_name:
        raise ValueError(
            f"Invalid ANALYTICS_PROVIDER spec {cleaned!r}; expected 'pkg.module:callable'"
        )

    module = importlib.import_module(module_path)
    entrypoint = getattr(module, attr_name)
    if not callable(entrypoint):
        raise TypeError(f"ANALYTICS_PROVIDER target {cleaned!r} is not callable")

    entrypoint()
    logger.info("Loaded analytics provider from %s", cleaned)
    return True


async def get_rollup_history(
    session: AsyncSession,
    venue_id: str,
    start: datetime,
    end: datetime,
    fill_gaps: bool = True,
) -> list[RollupRow]:
    """Fetch 5-minute rollup history for a venue in [start, end) with cumulative occupancy."""
    if start.tzinfo is None or start.utcoffset() is None:
        raise ValueError("start must be a timezone-aware datetime")
    if end.tzinfo is None or end.utcoffset() is None:
        raise ValueError("end must be a timezone-aware datetime")

    start_utc = start.astimezone(UTC)
    end_utc = end.astimezone(UTC)
    if start_utc >= end_utc:
        return []

    start_bucket = floor_5min(start_utc)
    rows = await rollup_repo.get_rollups_in_range(
        session,
        venue_id=venue_id,
        start_bucket=start_bucket,
        end_ts=end_utc,
    )
    by_bucket = {row.bucket_start.astimezone(UTC): row for row in rows}

    result: list[RollupRow] = []
    running_occupancy = 0

    if fill_gaps:
        cursor = start_bucket
        step = timedelta(minutes=5)
        while cursor < end_utc:
            row = by_bucket.get(cursor)
            if row is not None:
                entries = row.entries
                exits = row.exits
                net_delta = row.net_delta
                arrival_rate = float(row.arrival_rate_lambda)
            else:
                entries = 0
                exits = 0
                net_delta = 0
                arrival_rate = 0.0
            running_occupancy += net_delta
            result.append(
                RollupRow(
                    venue_id=venue_id,
                    bucket_start=cursor,
                    entries=entries,
                    exits=exits,
                    net_delta=net_delta,
                    cumulative_occupancy=running_occupancy,
                    arrival_rate_lambda=arrival_rate,
                )
            )
            cursor += step
    else:
        for row in rows:
            running_occupancy += row.net_delta
            result.append(
                RollupRow(
                    venue_id=venue_id,
                    bucket_start=row.bucket_start.astimezone(UTC),
                    entries=row.entries,
                    exits=row.exits,
                    net_delta=row.net_delta,
                    cumulative_occupancy=running_occupancy,
                    arrival_rate_lambda=float(row.arrival_rate_lambda),
                )
            )

    return result
