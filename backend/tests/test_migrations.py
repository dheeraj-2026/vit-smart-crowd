"""Tests for initial Alembic migration, venue/live_state seeding, and DB constraints."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import delete, select, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.models.live_state import VenueLiveState
from app.models.raw_event import RawCrossingEvent
from app.models.rollup import Venue5MinRollup
from app.models.venue import Venue


@pytest.mark.asyncio
async def test_five_venues_seeded(db_session: AsyncSession) -> None:
    result = await db_session.execute(select(Venue).order_by(Venue.id))
    venues = {v.id: v for v in result.scalars().all()}

    assert set(venues.keys()) == {
        "demo_doorway",
        "mess",
        "gym",
        "foodys",
        "academic_block",
    }
    assert venues["demo_doorway"].is_simulated is False
    for sim_id in ("mess", "gym", "foodys", "academic_block"):
        assert venues[sim_id].is_simulated is True


@pytest.mark.asyncio
async def test_venue_live_state_seeded(
    db_session: AsyncSession, test_settings: Settings
) -> None:
    result = await db_session.execute(select(VenueLiveState).order_by(VenueLiveState.venue_id))
    states = {s.venue_id: s for s in result.scalars().all()}

    assert set(states.keys()) == {
        "demo_doorway",
        "mess",
        "gym",
        "foodys",
        "academic_block",
    }
    for state in states.values():
        assert state.raw_occupancy == 0
        assert state.kalman_occupancy == 0.0
        assert state.kalman_variance_p == pytest.approx(test_settings.kalman_p0)
        assert state.last_event_ts is None
        assert state.business_date is not None


@pytest.mark.asyncio
async def test_raw_events_unique_event_id(db_session: AsyncSession) -> None:
    eid = uuid.uuid4()
    now = datetime.now(UTC)
    first = RawCrossingEvent(
        event_id=eid,
        venue_id="demo_doorway",
        device_id="esp32-door-01",
        source="hardware",
        direction="IN",
        event_ts=now,
    )
    db_session.add(first)
    await db_session.flush()

    duplicate = RawCrossingEvent(
        event_id=eid,
        venue_id="demo_doorway",
        device_id="esp32-door-01",
        source="hardware",
        direction="IN",
        event_ts=now,
    )
    db_session.add(duplicate)
    with pytest.raises(IntegrityError):
        await db_session.flush()
    await db_session.rollback()


@pytest.mark.asyncio
async def test_raw_events_append_only_trigger_blocks_update_and_delete(
    db_session: AsyncSession,
) -> None:
    eid = uuid.uuid4()
    event = RawCrossingEvent(
        event_id=eid,
        venue_id="demo_doorway",
        device_id="esp32-door-01",
        source="hardware",
        direction="IN",
        event_ts=datetime.now(UTC),
    )
    db_session.add(event)
    await db_session.flush()

    with pytest.raises(DBAPIError, match="append-only"):
        async with db_session.begin_nested():
            await db_session.execute(
                update(RawCrossingEvent)
                .where(RawCrossingEvent.event_id == eid)
                .values(is_late=True)
            )

    with pytest.raises(DBAPIError, match="append-only"):
        async with db_session.begin_nested():
            await db_session.execute(
                delete(RawCrossingEvent).where(RawCrossingEvent.event_id == eid)
            )


@pytest.mark.asyncio
async def test_rollup_5min_bucket_alignment_and_net_delta(db_session: AsyncSession) -> None:
    valid_bucket = Venue5MinRollup(
        venue_id="mess",
        bucket_start=datetime(2026, 12, 25, 12, 5, 0, tzinfo=UTC),
        entries=10,
        exits=4,
        net_delta=6,
        arrival_rate_lambda=2.0,
        event_count=14,
    )
    db_session.add(valid_bucket)
    await db_session.flush()

    bad_bucket = Venue5MinRollup(
        venue_id="mess",
        bucket_start=datetime(2026, 12, 25, 12, 7, 0, tzinfo=UTC),
        entries=1,
        exits=0,
        net_delta=1,
        arrival_rate_lambda=0.2,
        event_count=1,
    )
    db_session.add(bad_bucket)
    with pytest.raises(IntegrityError):
        await db_session.flush()
    await db_session.rollback()
