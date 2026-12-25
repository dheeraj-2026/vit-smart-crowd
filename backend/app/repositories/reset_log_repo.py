"""Repository helpers for idempotent daily_reset_log persistence."""

from __future__ import annotations

from datetime import UTC, date, datetime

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


async def increment_late_events_after_reset(
    session: AsyncSession,
    *,
    venue_id: str,
    business_date: date,
    delta: int = 1,
    now_utc: datetime | None = None,
    default_variance: float = 4.0,
) -> int:
    """Atomically increment daily_reset_log.late_events_after_reset for (venue_id, business_date).

    Upserts a zero-drift placeholder row if no reset log exists yet for that business_date
    (e.g., on day 1 after deploy or for multi-day backfills) so late counts are never lost.
    Returns the updated late_events_after_reset total.
    """
    if delta <= 0:
        return 0
    reset_ts = (now_utc or datetime.now(UTC)).astimezone(UTC)
    stmt = (
        pg_insert(DailyResetLog)
        .values(
            venue_id=venue_id,
            business_date=business_date,
            raw_before=0,
            kalman_before=0.0,
            variance_before=default_variance,
            drift_delta_raw=0,
            drift_delta_kalman=0.0,
            late_events_after_reset=delta,
            reset_at=reset_ts,
        )
        .on_conflict_do_update(
            index_elements=["venue_id", "business_date"],
            set_={
                "late_events_after_reset": DailyResetLog.late_events_after_reset + delta,
            },
        )
        .returning(DailyResetLog.late_events_after_reset)
    )
    result = await session.execute(stmt)
    return int(result.scalar_one())
