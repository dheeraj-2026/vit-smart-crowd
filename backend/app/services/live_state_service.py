"""Live venue state snapshot, Kalman hook, and rollup series computation service."""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.models.live_state import VenueLiveState
from app.models.venue import Venue
from app.repositories import live_state_repo, rollup_repo
from app.schemas.live import (
    ForecastPointSchema,
    LiveVenueItem,
    LiveVenuesResponse,
    RollupBucketItem,
    VenueAnalytics,
    VenueRollupsResponse,
    VenueStatus,
)
from app.services.analytics_interface import (
    DEFAULT_FORECAST_HISTORY_HOURS,
    DEFAULT_FORECAST_HORIZON_BUCKETS,
    Forecaster,
    RollupRow,
    VenueParams,
    WaitTimeEstimator,
    get_forecaster,
    get_provider_generation,
    get_rollup_history,
    get_wait_estimator,
)
from app.services.kalman import KalmanFilter1D, KalmanState
from app.services.rollup_service import floor_5min

logger = logging.getLogger(__name__)

DEFAULT_ANALYTICS_TIMEOUT_MS = 250
_MAX_ANALYTICS_CACHE_ENTRIES = 256

_cache_generation: int = -1
_wait_cache: dict[tuple[str, datetime], float | None] = {}
_forecast_cache: dict[tuple[str, datetime], list[ForecastPointSchema] | None] = {}


def clear_analytics_cache() -> None:
    """Clear cached analytics outputs."""
    _wait_cache.clear()
    _forecast_cache.clear()


def _sync_analytics_cache() -> None:
    """Invalidate cached outputs whenever analytics providers are re-registered or cleared."""
    global _cache_generation
    gen = get_provider_generation()
    if gen != _cache_generation:
        clear_analytics_cache()
        _cache_generation = gen


def _prune_cache_if_needed[CacheVal](
    cache: dict[tuple[str, datetime], CacheVal],
    *,
    keep_bucket: datetime,
) -> None:
    if len(cache) <= _MAX_ANALYTICS_CACHE_ENTRIES:
        return
    stale_keys = [key for key in cache if key[1] != keep_bucket]
    for key in stale_keys:
        cache.pop(key, None)


def classify_status(utilization: float) -> VenueStatus:
    """Map utilization ratio to crowd status tier."""
    if utilization < 0.5:
        return "low"
    if utilization < 0.8:
        return "moderate"
    if utilization < 1.0:
        return "high"
    return "full"


def compute_display_metrics(
    kalman_occupancy: float,
    capacity: int,
) -> tuple[int, float, VenueStatus]:
    """Compute (occupancy_display, utilization, status) from Kalman occupancy and capacity.

    Uses half-up rounding (``math.floor(x + 0.5)``) to match JavaScript ``Math.round``.
    """
    clamped = max(0.0, kalman_occupancy)
    occupancy_display = math.floor(clamped + 0.5)
    utilization = occupancy_display / capacity
    return occupancy_display, utilization, classify_status(utilization)


class KalmanOccupancyHook:
    """OccupancyStateHook implementation backed by the 1D Kalman filter."""

    def __init__(self, settings: Settings) -> None:
        self._filter = KalmanFilter1D(
            q=settings.kalman_q,
            r=settings.kalman_r,
            late_r_multiplier=settings.kalman_late_r_multiplier,
        )

    def on_in_order_event(self, state: VenueLiveState, delta: int) -> None:
        """Run one in-order Kalman predict/update step using raw_occupancy as z."""
        del delta
        updated = self._filter.update(
            KalmanState(
                estimate=float(state.kalman_occupancy),
                variance=float(state.kalman_variance_p),
            ),
            float(state.raw_occupancy),
        )
        state.kalman_occupancy = updated.estimate
        state.kalman_variance_p = updated.variance

    def on_late_same_day_batch_end(self, state: VenueLiveState, late_net_delta: int) -> None:
        """Run one post-batch late-event correction using higher noise R_late."""
        del late_net_delta
        updated = self._filter.update_late(
            KalmanState(
                estimate=float(state.kalman_occupancy),
                variance=float(state.kalman_variance_p),
            ),
            float(state.raw_occupancy),
        )
        state.kalman_occupancy = updated.estimate
        state.kalman_variance_p = updated.variance


def build_live_venue_item(
    venue: Venue,
    state: VenueLiveState,
    *,
    arrival_rate_lambda: float,
    est_wait_minutes: float | None = None,
    forecast: list[ForecastPointSchema] | None = None,
) -> LiveVenueItem:
    """Build a LiveVenueItem snapshot for a single venue."""
    occupancy_display, utilization, venue_status = compute_display_metrics(
        float(state.kalman_occupancy),
        venue.capacity,
    )
    return LiveVenueItem(
        venue_id=venue.id,
        name=venue.name,
        is_simulated=venue.is_simulated,
        capacity=venue.capacity,
        raw_occupancy=state.raw_occupancy,
        kalman_occupancy=float(state.kalman_occupancy),
        kalman_variance_p=float(state.kalman_variance_p),
        occupancy_display=occupancy_display,
        utilization=utilization,
        status=venue_status,
        version=state.version,
        last_event_ts=state.last_event_ts,
        updated_at=state.updated_at,
        analytics=VenueAnalytics(
            arrival_rate_lambda_per_min=arrival_rate_lambda,
            est_wait_minutes=est_wait_minutes,
            forecast=forecast,
        ),
    )


async def _run_wait_estimator(
    wait_estimator: WaitTimeEstimator,
    *,
    venue_params: VenueParams,
    arrival_rate_lambda: float,
    kalman_occupancy: float,
    cache_key: tuple[str, datetime],
    timeout_ms: int,
) -> float | None:
    if cache_key in _wait_cache:
        return _wait_cache[cache_key]

    try:
        raw_wait = await asyncio.wait_for(
            asyncio.to_thread(
                wait_estimator.estimate_wait_minutes,
                venue_params,
                arrival_rate_lambda,
                kalman_occupancy,
            ),
            timeout=timeout_ms / 1000.0,
        )
        est_wait = float(raw_wait) if raw_wait is not None else None
        _wait_cache[cache_key] = est_wait
        _prune_cache_if_needed(_wait_cache, keep_bucket=cache_key[1])
        return est_wait
    except TimeoutError:
        logger.warning(
            "Analytics WaitTimeEstimator timed out after %dms for venue_id=%s",
            timeout_ms,
            venue_params.venue_id,
        )
        return None
    except Exception:
        logger.exception(
            "Analytics WaitTimeEstimator failed for venue_id=%s",
            venue_params.venue_id,
        )
        return None


async def _run_forecaster(
    forecaster: Forecaster,
    *,
    venue_params: VenueParams,
    history: Sequence[RollupRow],
    cache_key: tuple[str, datetime],
    timeout_ms: int,
) -> list[ForecastPointSchema] | None:
    if cache_key in _forecast_cache:
        return _forecast_cache[cache_key]

    try:
        points = await asyncio.wait_for(
            asyncio.to_thread(
                forecaster.forecast,
                venue_params,
                history,
                DEFAULT_FORECAST_HORIZON_BUCKETS,
            ),
            timeout=timeout_ms / 1000.0,
        )
        forecast_items = [
            ForecastPointSchema(
                bucket_start=point.bucket_start.astimezone(UTC),
                predicted_occupancy=float(point.predicted_occupancy),
                predicted_wait_minutes=(
                    float(point.predicted_wait_minutes)
                    if point.predicted_wait_minutes is not None
                    else None
                ),
            )
            for point in points
        ]
        _forecast_cache[cache_key] = forecast_items
        _prune_cache_if_needed(_forecast_cache, keep_bucket=cache_key[1])
        return forecast_items
    except TimeoutError:
        logger.warning(
            "Analytics Forecaster timed out after %dms for venue_id=%s",
            timeout_ms,
            venue_params.venue_id,
        )
        return None
    except Exception:
        logger.exception(
            "Analytics Forecaster failed for venue_id=%s",
            venue_params.venue_id,
        )
        return None


async def _evaluate_all_venue_analytics(
    session: AsyncSession,
    entries: list[tuple[Venue, VenueLiveState, float]],
    *,
    now_utc: datetime,
    analytics_timeout_ms: int,
) -> list[tuple[float | None, list[ForecastPointSchema] | None]]:
    """Evaluate optional WaitTimeEstimator and Forecaster off the event loop with caching.

    DB history queries run sequentially on ``session`` (only on forecast cache misses),
    while CPU-bound provider callbacks execute concurrently via ``asyncio.to_thread``
    under a strict timeout budget so slow or failing plugins degrade cleanly to ``None``.
    """
    _sync_analytics_cache()
    wait_estimator = get_wait_estimator()
    forecaster = get_forecaster()
    if wait_estimator is None and forecaster is None:
        return [(None, None) for _ in entries]

    current_bucket = floor_5min(now_utc)
    history_start = now_utc - timedelta(hours=DEFAULT_FORECAST_HISTORY_HOURS)

    # Pre-fetch rollup histories sequentially on the single AsyncSession for cache misses only
    histories_by_venue: dict[str, list[RollupRow]] = {}
    if forecaster is not None:
        for venue, _state, _rate in entries:
            cache_key = (venue.id, current_bucket)
            if cache_key not in _forecast_cache:
                try:
                    histories_by_venue[venue.id] = await get_rollup_history(
                        session,
                        venue.id,
                        history_start,
                        now_utc,
                        fill_gaps=True,
                    )
                except Exception:
                    logger.exception(
                        "Failed to load rollup history for venue_id=%s",
                        venue.id,
                    )

    async def _eval_one(
        venue: Venue,
        state: VenueLiveState,
        rate: float,
    ) -> tuple[float | None, list[ForecastPointSchema] | None]:
        venue_params = VenueParams(
            venue_id=venue.id,
            capacity=venue.capacity,
            service_channels_c=venue.service_channels_c,
            service_rate_mu_per_min=(
                float(venue.service_rate_mu_per_min)
                if venue.service_rate_mu_per_min is not None
                else None
            ),
        )
        cache_key = (venue.id, current_bucket)

        est_wait: float | None = None
        if wait_estimator is not None:
            est_wait = await _run_wait_estimator(
                wait_estimator,
                venue_params=venue_params,
                arrival_rate_lambda=rate,
                kalman_occupancy=float(state.kalman_occupancy),
                cache_key=cache_key,
                timeout_ms=analytics_timeout_ms,
            )

        forecast_items: list[ForecastPointSchema] | None = None
        if forecaster is not None:
            if cache_key in _forecast_cache:
                forecast_items = _forecast_cache[cache_key]
            elif venue.id in histories_by_venue:
                forecast_items = await _run_forecaster(
                    forecaster,
                    venue_params=venue_params,
                    history=histories_by_venue[venue.id],
                    cache_key=cache_key,
                    timeout_ms=analytics_timeout_ms,
                )

        return est_wait, forecast_items

    results = await asyncio.gather(
        *(_eval_one(venue, state, rate) for venue, state, rate in entries)
    )
    return list(results)


async def get_live_venue_items(
    session: AsyncSession,
    *,
    now_utc: datetime,
    analytics_timeout_ms: int = DEFAULT_ANALYTICS_TIMEOUT_MS,
) -> list[LiveVenueItem]:
    """Load all active venues with live state, recent arrival rates, and optional analytics."""
    pairs = await live_state_repo.get_all_active_venues_with_state(session)
    max_bucket = floor_5min(now_utc)
    min_bucket = floor_5min(now_utc - timedelta(minutes=5))
    recent_rates = await rollup_repo.get_recent_arrival_rates(
        session,
        min_bucket_start=min_bucket,
        max_bucket_start=max_bucket,
    )
    entries = [
        (
            venue,
            state,
            recent_rates.get(venue.id, 0.0) if state.last_event_ts is not None else 0.0,
        )
        for venue, state in pairs
    ]
    analytics_results = await _evaluate_all_venue_analytics(
        session,
        entries,
        now_utc=now_utc,
        analytics_timeout_ms=analytics_timeout_ms,
    )
    return [
        build_live_venue_item(
            venue,
            state,
            arrival_rate_lambda=rate,
            est_wait_minutes=est_wait,
            forecast=forecast,
        )
        for (venue, state, rate), (est_wait, forecast) in zip(
            entries, analytics_results, strict=True
        )
    ]


async def get_live_venues_snapshot(
    session: AsyncSession,
    *,
    now_utc: datetime,
    ws_seq: int,
    analytics_timeout_ms: int = DEFAULT_ANALYTICS_TIMEOUT_MS,
) -> LiveVenuesResponse:
    """Build the full GET /api/v1/venues/live response payload."""
    items = await get_live_venue_items(
        session,
        now_utc=now_utc,
        analytics_timeout_ms=analytics_timeout_ms,
    )
    return LiveVenuesResponse(
        generated_at=now_utc.astimezone(UTC),
        ws_seq=ws_seq,
        venues=items,
    )


async def get_venue_rollups_series(
    session: AsyncSession,
    *,
    venue_id: str,
    start: datetime,
    end: datetime,
    fill_gaps: bool,
) -> VenueRollupsResponse:
    """Fetch 5-minute rollup buckets in [start, end) with optional gap-filling and cumsum."""
    start_utc = start.astimezone(UTC)
    end_utc = end.astimezone(UTC)
    start_bucket = floor_5min(start_utc)

    rows = await rollup_repo.get_rollups_in_range(
        session,
        venue_id=venue_id,
        start_bucket=start_bucket,
        end_ts=end_utc,
    )
    by_bucket = {row.bucket_start.astimezone(UTC): row for row in rows}

    buckets: list[RollupBucketItem] = []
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
                event_count = row.event_count
            else:
                entries = 0
                exits = 0
                net_delta = 0
                arrival_rate = 0.0
                event_count = 0
            running_occupancy += net_delta
            buckets.append(
                RollupBucketItem(
                    bucket_start=cursor,
                    entries=entries,
                    exits=exits,
                    net_delta=net_delta,
                    cumulative_occupancy=running_occupancy,
                    arrival_rate_lambda=arrival_rate,
                    event_count=event_count,
                )
            )
            cursor += step
    else:
        for row in rows:
            running_occupancy += row.net_delta
            buckets.append(
                RollupBucketItem(
                    bucket_start=row.bucket_start.astimezone(UTC),
                    entries=row.entries,
                    exits=row.exits,
                    net_delta=row.net_delta,
                    cumulative_occupancy=running_occupancy,
                    arrival_rate_lambda=float(row.arrival_rate_lambda),
                    event_count=row.event_count,
                )
            )

    return VenueRollupsResponse(
        venue_id=venue_id,
        start=start_utc,
        end=end_utc,
        fill_gaps=fill_gaps,
        buckets=buckets,
    )
