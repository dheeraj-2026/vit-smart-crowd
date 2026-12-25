"""Repository helpers for venues, venue_live_state locking, and reset log counters."""

from __future__ import annotations

from collections.abc import Collection
from datetime import date

from sqlalchemy import CursorResult, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.daily_reset_log import DailyResetLog
from app.models.live_state import VenueLiveState
from app.models.venue import Venue


async def get_active_venues_by_ids(
    session: AsyncSession, venue_ids: Collection[str]
) -> dict[str, Venue]:
    """Load active Venue records for the requested IDs."""
    unique_ids = sorted(set(venue_ids))
    if not unique_ids:
        return {}
    stmt = select(Venue).where(Venue.id.in_(unique_ids), Venue.is_active.is_(True))
    result = await session.execute(stmt)
    return {venue.id: venue for venue in result.scalars().all()}


async def lock_live_states_ordered(
    session: AsyncSession, venue_ids: Collection[str]
) -> dict[str, VenueLiveState]:
    """Acquire FOR UPDATE locks on venue_live_state rows in ascending venue_id order.

    Deterministic lock ordering prevents deadlocks across concurrent multi-venue batches.
    """
    ordered_ids = sorted(set(venue_ids))
    if not ordered_ids:
        return {}
    stmt = (
        select(VenueLiveState)
        .where(VenueLiveState.venue_id.in_(ordered_ids))
        .order_by(VenueLiveState.venue_id.asc())
        .with_for_update()
    )
    result = await session.execute(stmt)
    return {state.venue_id: state for state in result.scalars().all()}


async def increment_late_events_after_reset(
    session: AsyncSession,
    *,
    venue_id: str,
    business_date: date,
    delta: int = 1,
) -> int:
    """Increment daily_reset_log.late_events_after_reset if a reset row exists for the day.

    Returns the number of updated rows (0 if no reset log exists for that business_date).
    """
    if delta <= 0:
        return 0
    stmt = (
        update(DailyResetLog)
        .where(
            DailyResetLog.venue_id == venue_id,
            DailyResetLog.business_date == business_date,
        )
        .values(late_events_after_reset=DailyResetLog.late_events_after_reset + delta)
    )
    result = await session.execute(stmt)
    if isinstance(result, CursorResult):
        return int(result.rowcount or 0)
    return 0
