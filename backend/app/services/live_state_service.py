"""Live venue state snapshot, Kalman hook, and rollup series computation service."""

from __future__ import annotations

import logging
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
    VenueParams,
    get_forecaster,
    get_rollup_history,
    get_wait_estimator,
)
from app.services.kalman import KalmanFilter1D, KalmanState
from app.services.rollup_service import floor_5min

logger = logging.getLogger(__name__)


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
    """Compute (occupancy_display, utilization, status) from Kalman occupancy and capacity."""
    clamped = max(0.0, kalman_occupancy)
    occupancy_display = round(clamped)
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
        last_event_ts=state.last_event_ts,
        updated_at=state.updated_at,
        analytics=VenueAnalytics(
            arrival_rate_lambda_per_min=arrival_rate_lambda,
            est_wait_minutes=est_wait_minutes,
            forecast=forecast,
        ),
    )


async def _evaluate_venue_analytics(
    session: AsyncSession,
    venue: Venue,
    state: VenueLiveState,
    *,
    arrival_rate_lambda: float,
    now_utc: datetime,
) -> tuple[float | None, list[ForecastPointSchema] | None]:
    """Safely evaluate optional WaitTimeEstimator and Forecaster providers.

    Any provider error is logged and degrades cleanly to None so /venues/live never fails.
    """
    wait_estimator = get_wait_estimator()
    forecaster = get_forecaster()
    if wait_estimator is None and forecaster is None:
        return None, None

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

    est_wait: float | None = None
    if wait_estimator is not None:
        try:
            raw_wait = wait_estimator.estimate_wait_minutes(
                venue_params,
                arrival_rate_lambda,
                float(state.kalman_occupancy),
            )
            est_wait = float(raw_wait) if raw_wait is not None else None
        except Exception:
            logger.exception(
                "Analytics WaitTimeEstimator failed for venue_id=%s",
                venue.id,
            )
            est_wait = None

    forecast_items: list[ForecastPointSchema] | None = None
    if forecaster is not None:
        try:
            history = await get_rollup_history(
                session,
                venue.id,
                now_utc - timedelta(hours=DEFAULT_FORECAST_HISTORY_HOURS),
                now_utc,
                fill_gaps=True,
            )
            points = forecaster.forecast(
                venue_params,
                history,
                DEFAULT_FORECAST_HORIZON_BUCKETS,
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
        except Exception:
            logger.exception(
                "Analytics Forecaster failed for venue_id=%s",
                venue.id,
            )
            forecast_items = None

    return est_wait, forecast_items


async def get_live_venue_items(
    session: AsyncSession,
    *,
    now_utc: datetime,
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
    items: list[LiveVenueItem] = []
    for venue, state in pairs:
        rate = recent_rates.get(venue.id, 0.0) if state.last_event_ts is not None else 0.0
        est_wait, forecast = await _evaluate_venue_analytics(
            session,
            venue,
            state,
            arrival_rate_lambda=rate,
            now_utc=now_utc,
        )
        items.append(
            build_live_venue_item(
                venue,
                state,
                arrival_rate_lambda=rate,
                est_wait_minutes=est_wait,
                forecast=forecast,
            )
        )
    return items


async def get_live_venues_snapshot(
    session: AsyncSession,
    *,
    now_utc: datetime,
    ws_seq: int,
) -> LiveVenuesResponse:
    """Build the full GET /api/v1/venues/live response payload."""
    items = await get_live_venue_items(session, now_utc=now_utc)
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
