"""Deterministic 5-minute rollup computation service."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime

from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories import rollup_repo


def floor_5min(ts: datetime) -> datetime:
    """Floor a timezone-aware timestamp to its UTC 5-minute bucket boundary."""
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise ValueError("floor_5min requires a timezone-aware datetime")
    utc_ts = ts.astimezone(UTC)
    floored_minute = (utc_ts.minute // 5) * 5
    return utc_ts.replace(minute=floored_minute, second=0, microsecond=0)


async def recompute_touched_buckets(
    session: AsyncSession,
    touched_buckets: Iterable[tuple[str, datetime]],
    *,
    now_utc: datetime,
) -> int:
    """Recompute all touched (venue_id, bucket_start) rollup rows from raw events."""
    return await rollup_repo.recompute_buckets(
        session,
        touched_buckets,
        recomputed_at=now_utc,
    )
