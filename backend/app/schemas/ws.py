"""Pydantic schemas for WS /ws/live server-to-client messages."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

from app.schemas.live import LiveVenueItem, VenueStatus

WsDeltaCause = Literal["event", "batch", "backfill", "midnight_reset"]


class WsSnapshotMessage(BaseModel):
    """Initial full-state snapshot sent immediately on WS connect."""

    type: Literal["snapshot"] = "snapshot"
    seq: int
    server_ts: datetime
    venues: list[LiveVenueItem]


class WsDeltaMessage(BaseModel):
    """Coalesced per-venue state delta broadcast after DB commit."""

    type: Literal["delta"] = "delta"
    seq: int
    server_ts: datetime
    cause: WsDeltaCause
    request_id: str | None = None
    venue_id: str
    is_simulated: bool
    raw_occupancy: int
    kalman_occupancy: float
    kalman_variance_p: float
    occupancy_display: int
    utilization: float
    status: VenueStatus
    version: int
    last_event_ts: datetime | None


class WsHeartbeatMessage(BaseModel):
    """Periodic keepalive heartbeat emitted every ws_heartbeat_seconds."""

    type: Literal["heartbeat"] = "heartbeat"
    seq: int
    server_ts: datetime
