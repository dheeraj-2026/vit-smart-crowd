"""Live venue state snapshot, Kalman hook, and rollup series computation service."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.models.live_state import VenueLiveState
from app.models.venue import Venue
from app.repositories import live_state_repo, rollup_repo
from app.schemas.live import (
    LiveVenueItem,
    LiveVenuesResponse,
    RollupBucketItem,
    VenueAnalytics,
    VenueRollupsResponse,
    VenueStatus,
)
from app.services.kalman import KalmanFilter1D, KalmanState
from app.services.rollup_service import floor_5min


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
            est_wait_minutes=None,
            forecast=None,
        ),
    )


async def get_live_venue_items(
    session: AsyncSession,
    *,
    now_utc: datetime,
) -> list[LiveVenueItem]:
    """Load all active venues with live state and recent arrival rates."""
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
        items.append(build_live_venue_item(venue, state, arrival_rate_lambda=rate))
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
