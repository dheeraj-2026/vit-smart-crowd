"""Pydantic schemas for public live venue snapshots and 5-minute rollup queries."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

VenueStatus = Literal["low", "moderate", "high", "full"]


class ForecastPointSchema(BaseModel):
    """Serialized forecast point inside VenueAnalytics."""

    bucket_start: datetime
    predicted_occupancy: float
    predicted_wait_minutes: float | None = None


class VenueAnalytics(BaseModel):
    """Analytics summary embedded in each live venue snapshot."""

    arrival_rate_lambda_per_min: float
    est_wait_minutes: float | None = None
    forecast: list[ForecastPointSchema] | None = None


class LiveVenueItem(BaseModel):
    """Live occupancy snapshot for a single venue."""

    venue_id: str
    name: str
    is_simulated: bool
    capacity: int
    raw_occupancy: int
    kalman_occupancy: float
    kalman_variance_p: float
    occupancy_display: int
    utilization: float
    status: VenueStatus
    version: int
    last_event_ts: datetime | None
    updated_at: datetime
    analytics: VenueAnalytics


class LiveVenuesResponse(BaseModel):
    """Response payload for GET /api/v1/venues/live."""

    generated_at: datetime
    ws_seq: int
    venues: list[LiveVenueItem]


class RollupBucketItem(BaseModel):
    """Single 5-minute bucket entry with computed cumulative occupancy."""

    bucket_start: datetime
    entries: int
    exits: int
    net_delta: int
    cumulative_occupancy: int
    arrival_rate_lambda: float
    event_count: int


class VenueRollupsResponse(BaseModel):
    """Response payload for GET /api/v1/venues/{venue_id}/rollups."""

    venue_id: str
    start: datetime
    end: datetime
    fill_gaps: bool
    buckets: list[RollupBucketItem]
