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


async def get_active_venue(session: AsyncSession, venue_id: str) -> Venue | None:
    """Load a single active Venue by ID."""
    stmt = select(Venue).where(Venue.id == venue_id, Venue.is_active.is_(True))
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_all_active_venues_with_state(
    session: AsyncSession,
    *,
    venue_ids: Collection[str] | None = None,
) -> list[tuple[Venue, VenueLiveState]]:
    """Load active venues joined with their live state, ordered by venue_id."""
    stmt = (
        select(Venue, VenueLiveState)
        .join(VenueLiveState, VenueLiveState.venue_id == Venue.id)
        .where(Venue.is_active.is_(True))
        .order_by(Venue.id.asc())
    )
    if venue_ids is not None:
        ordered_ids = sorted(set(venue_ids))
        if not ordered_ids:
            return []
        stmt = stmt.where(Venue.id.in_(ordered_ids))
    result = await session.execute(stmt)
    return [(row[0], row[1]) for row in result.all()]


async def get_all_active_venue_ids(session: AsyncSession) -> list[str]:
    """Return all active venue IDs in ascending order."""
    stmt = select(Venue.id).where(Venue.is_active.is_(True)).order_by(Venue.id.asc())
    result = await session.execute(stmt)
    return list(result.scalars().all())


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
