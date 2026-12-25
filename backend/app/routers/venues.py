"""Public read-only REST endpoints for live venue occupancy and 5-minute rollups."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import Clock, get_clock
from app.core.config import Settings, get_settings
from app.db.session import get_session
from app.repositories import live_state_repo
from app.schemas.live import LiveVenuesResponse, VenueRollupsResponse
from app.services.broadcaster import LiveBroadcaster, get_broadcaster
from app.services.live_state_service import (
    get_live_venues_snapshot,
    get_venue_rollups_series,
)

MAX_ROLLUP_RANGE = timedelta(days=31)

router = APIRouter(prefix="/api/v1/venues", tags=["venues"])


def _require_aware_utc(value: datetime, field_name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"{field_name} must include an explicit timezone offset (RFC 3339)",
        )
    return value.astimezone(UTC)


@router.get("/live", response_model=LiveVenuesResponse)
async def get_live_venues(
    session: Annotated[AsyncSession, Depends(get_session)],
    clock: Annotated[Clock, Depends(get_clock)],
    settings: Annotated[Settings, Depends(get_settings)],
    broadcaster: Annotated[LiveBroadcaster, Depends(get_broadcaster)],
) -> LiveVenuesResponse:
    """Return live occupancy snapshots for all active venues plus current ws_seq."""
    return await get_live_venues_snapshot(
        session,
        now_utc=clock.now_utc(),
        ws_seq=broadcaster.current_seq,
        analytics_timeout_ms=settings.analytics_timeout_ms,
    )


@router.get("/{venue_id}/rollups", response_model=VenueRollupsResponse)
async def get_venue_rollups(
    venue_id: str,
    session: Annotated[AsyncSession, Depends(get_session)],
    clock: Annotated[Clock, Depends(get_clock)],
    start: Annotated[datetime | None, Query()] = None,
    end: Annotated[datetime | None, Query()] = None,
    fill_gaps: Annotated[bool, Query()] = True,
) -> VenueRollupsResponse:
    """Return 5-minute rollup buckets with computed cumulative occupancy for a venue."""
    venue = await live_state_repo.get_active_venue(session, venue_id)
    if venue is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Unknown or inactive venue_id: {venue_id}",
        )

    resolved_end = (
        _require_aware_utc(end, "end") if end is not None else clock.now_utc().astimezone(UTC)
    )
    resolved_start = (
        _require_aware_utc(start, "start")
        if start is not None
        else resolved_end - timedelta(hours=24)
    )

    if resolved_start >= resolved_end:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="start must be strictly earlier than end",
        )
    if resolved_end - resolved_start > MAX_ROLLUP_RANGE:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Requested rollup range must not exceed 31 days",
        )

    return await get_venue_rollups_series(
        session,
        venue_id=venue.id,
        start=resolved_start,
        end=resolved_end,
        fill_gaps=fill_gaps,
    )
