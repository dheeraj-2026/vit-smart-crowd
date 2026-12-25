"""Repository helpers for deterministic 5-minute venue rollups."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.raw_event import RawCrossingEvent
from app.models.rollup import Venue5MinRollup


async def recompute_buckets(
    session: AsyncSession,
    venue_buckets: Iterable[tuple[str, datetime]],
    *,
    recomputed_at: datetime,
) -> int:
    """Deterministically re-aggregate each (venue_id, bucket_start) from raw_crossing_events.

    Processes buckets in sorted (venue_id, bucket_start) order to avoid lock inversion.
    Returns the number of buckets recomputed.
    """
    ordered_buckets = sorted(set(venue_buckets))
    if not ordered_buckets:
        return 0

    for venue_id, bucket_start in ordered_buckets:
        bucket_end = bucket_start + timedelta(minutes=5)
        agg_stmt = select(
            func.count().filter(RawCrossingEvent.direction == "IN").label("entries"),
            func.count().filter(RawCrossingEvent.direction == "OUT").label("exits"),
            func.count().label("event_count"),
        ).where(
            RawCrossingEvent.venue_id == venue_id,
            RawCrossingEvent.event_ts >= bucket_start,
            RawCrossingEvent.event_ts < bucket_end,
        )
        agg_row = (await session.execute(agg_stmt)).one()
        entries = int(agg_row.entries)
        exits = int(agg_row.exits)
        event_count = int(agg_row.event_count)
        net_delta = entries - exits
        arrival_rate_lambda = entries / 5.0

        upsert_stmt = (
            pg_insert(Venue5MinRollup)
            .values(
                venue_id=venue_id,
                bucket_start=bucket_start,
                entries=entries,
                exits=exits,
                net_delta=net_delta,
                arrival_rate_lambda=arrival_rate_lambda,
                event_count=event_count,
                recomputed_at=recomputed_at,
            )
            .on_conflict_do_update(
                index_elements=["venue_id", "bucket_start"],
                set_={
                    "entries": entries,
                    "exits": exits,
                    "net_delta": net_delta,
                    "arrival_rate_lambda": arrival_rate_lambda,
                    "event_count": event_count,
                    "recomputed_at": recomputed_at,
                },
            )
        )
        await session.execute(upsert_stmt)

    return len(ordered_buckets)


async def get_rollup_bucket(
    session: AsyncSession, venue_id: str, bucket_start: datetime
) -> Venue5MinRollup | None:
    """Fetch a single 5-minute rollup row."""
    stmt = select(Venue5MinRollup).where(
        Venue5MinRollup.venue_id == venue_id,
        Venue5MinRollup.bucket_start == bucket_start,
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_rollups_in_range(
    session: AsyncSession,
    *,
    venue_id: str,
    start_bucket: datetime,
    end_ts: datetime,
) -> list[Venue5MinRollup]:
    """Fetch 5-minute rollup rows for venue_id with start_bucket <= bucket_start < end_ts."""
    stmt = (
        select(Venue5MinRollup)
        .where(
            Venue5MinRollup.venue_id == venue_id,
            Venue5MinRollup.bucket_start >= start_bucket,
            Venue5MinRollup.bucket_start < end_ts,
        )
        .order_by(Venue5MinRollup.bucket_start.asc())
    )
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def get_recent_arrival_rates(
    session: AsyncSession,
    *,
    min_bucket_start: datetime,
    max_bucket_start: datetime,
) -> dict[str, float]:
    """Return latest arrival_rate_lambda per venue within [min_bucket_start, max_bucket_start]."""
    stmt = (
        select(Venue5MinRollup)
        .where(
            Venue5MinRollup.bucket_start >= min_bucket_start,
            Venue5MinRollup.bucket_start <= max_bucket_start,
        )
        .order_by(
            Venue5MinRollup.venue_id.asc(),
            Venue5MinRollup.bucket_start.desc(),
        )
    )
    result = await session.execute(stmt)
    rates: dict[str, float] = {}
    for row in result.scalars().all():
        if row.venue_id not in rates:
            rates[row.venue_id] = float(row.arrival_rate_lambda)
    return rates
