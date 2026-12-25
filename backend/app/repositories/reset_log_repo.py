"""Repository helpers for idempotent daily_reset_log persistence."""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.daily_reset_log import DailyResetLog


async def insert_reset_log_idempotent(
    session: AsyncSession,
    *,
    venue_id: str,
    business_date: date,
    raw_before: int,
    kalman_before: float,
    variance_before: float,
    drift_delta_raw: int,
    drift_delta_kalman: float,
    reset_at: datetime,
) -> bool:
    """Insert a daily_reset_log row if one does not already exist for (venue_id, business_date).

    Returns True if a new row was inserted, False if it already existed.
    """
    stmt = (
        pg_insert(DailyResetLog)
        .values(
            venue_id=venue_id,
            business_date=business_date,
            raw_before=raw_before,
            kalman_before=kalman_before,
            variance_before=variance_before,
            drift_delta_raw=drift_delta_raw,
            drift_delta_kalman=drift_delta_kalman,
            late_events_after_reset=0,
            reset_at=reset_at,
        )
        .on_conflict_do_nothing(index_elements=["venue_id", "business_date"])
        .returning(DailyResetLog.id)
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none() is not None


async def get_reset_log(
    session: AsyncSession,
    *,
    venue_id: str,
    business_date: date,
) -> DailyResetLog | None:
    """Fetch a daily_reset_log row for a given venue and business date."""
    stmt = select(DailyResetLog).where(
        DailyResetLog.venue_id == venue_id,
        DailyResetLog.business_date == business_date,
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()
