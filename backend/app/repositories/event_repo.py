"""Repository helpers for append-only raw_crossing_events."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import case, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.raw_event import RawCrossingEvent


async def insert_event_idempotent(
    session: AsyncSession,
    *,
    event_id: uuid.UUID,
    venue_id: str,
    device_id: str,
    source: str,
    direction: str,
    event_ts: datetime,
    seq: int | None,
    buffered: bool,
    is_late: bool,
    request_id: str | None,
) -> bool:
    """Insert a raw crossing event idempotently using ON CONFLICT DO NOTHING.

    Returns True if a new row was inserted, or False if event_id already existed.
    Never issues UPDATE against raw_crossing_events (preserves append-only invariant).
    """
    stmt = (
        pg_insert(RawCrossingEvent)
        .values(
            event_id=event_id,
            venue_id=venue_id,
            device_id=device_id,
            source=source,
            direction=direction,
            event_ts=event_ts,
            seq=seq,
            buffered=buffered,
            is_late=is_late,
            request_id=request_id,
        )
        .on_conflict_do_nothing(index_elements=["event_id"])
        .returning(RawCrossingEvent.id)
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none() is not None


async def get_event_by_event_id(
    session: AsyncSession, event_id: uuid.UUID
) -> RawCrossingEvent | None:
    """Fetch an existing raw crossing event by its idempotency UUID."""
    stmt = select(RawCrossingEvent).where(RawCrossingEvent.event_id == event_id)
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_venue_day_aggregate(
    session: AsyncSession,
    *,
    venue_id: str,
    since_utc: datetime,
) -> tuple[int, datetime | None]:
    """Compute (net_raw_occupancy, max_event_ts) for events at or after ``since_utc``."""
    delta_expr = case((RawCrossingEvent.direction == "IN", 1), else_=-1)
    stmt = select(
        func.coalesce(func.sum(delta_expr), 0),
        func.max(RawCrossingEvent.event_ts),
    ).where(
        RawCrossingEvent.venue_id == venue_id,
        RawCrossingEvent.event_ts >= since_utc,
    )
    result = await session.execute(stmt)
    row = result.one()
    net_raw = int(row[0] or 0)
    max_ts: datetime | None = row[1]
    return net_raw, max_ts
