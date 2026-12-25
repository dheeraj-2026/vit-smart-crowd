"""Tests for idempotent midnight auto-reset and lifespan startup catch-up."""

from __future__ import annotations

import json
import math
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from app.core.clock import FrozenClock
from app.core.config import Settings
from app.main import create_app
from app.models.daily_reset_log import DailyResetLog
from app.models.live_state import VenueLiveState
from app.services.broadcaster import LiveBroadcaster
from app.services.midnight_reset import run_midnight_reset_once, seconds_until_next_midnight


def test_seconds_until_next_midnight_ist() -> None:
    ist = ZoneInfo("Asia/Kolkata")
    # 2026-12-25 23:59:30+05:30 == 2026-12-25 18:29:30Z -> 30s until midnight IST
    now_utc = datetime(2026, 12, 25, 18, 29, 30, tzinfo=UTC)
    assert math.isclose(seconds_until_next_midnight(now_utc, ist), 30.0, abs_tol=1e-6)


@pytest.mark.asyncio
async def test_midnight_reset_idempotent_drift_log_and_broadcast(
    db_session: AsyncSession,
    test_settings: Settings,
) -> None:
    ist = test_settings.tz
    yesterday = date(2026, 12, 25)
    today = date(2026, 12, 26)
    # 2026-12-26 00:00:05+05:30 == 2026-12-25 18:30:05Z
    clock = FrozenClock(datetime(2026, 12, 25, 18, 30, 5, tzinfo=UTC))
    assert clock.today_local(ist) == today

    # Set all venues to yesterday with non-zero drift on demo_doorway and mess
    await db_session.execute(
        update(VenueLiveState).values(
            business_date=yesterday,
            raw_occupancy=0,
            kalman_occupancy=0.0,
            kalman_variance_p=1.5,
            version=5,
        )
    )
    await db_session.execute(
        update(VenueLiveState)
        .where(VenueLiveState.venue_id == "demo_doorway")
        .values(raw_occupancy=-3, kalman_occupancy=0.4, kalman_variance_p=1.2)
    )
    await db_session.execute(
        update(VenueLiveState)
        .where(VenueLiveState.venue_id == "mess")
        .values(raw_occupancy=14, kalman_occupancy=12.75, kalman_variance_p=1.1)
    )
    await db_session.flush()

    broadcaster = LiveBroadcaster()
    queue = broadcaster.subscribe()

    # First run resets all 5 venues
    reset_ids = await run_midnight_reset_once(
        db_session,
        clock=clock,
        settings=test_settings,
        broadcaster=broadcaster,
    )
    assert sorted(reset_ids) == ["academic_block", "demo_doorway", "foodys", "gym", "mess"]
    assert broadcaster.current_seq == 5

    # Verify broadcast payloads have cause="midnight_reset" and reset values
    received_causes = []
    received_venues = []
    for _ in range(5):
        _seq, raw_payload = queue.get_nowait()
        msg = json.loads(raw_payload)
        assert msg["type"] == "delta"
        assert msg["cause"] == "midnight_reset"
        assert msg["request_id"] is None
        assert msg["raw_occupancy"] == 0
        assert msg["kalman_occupancy"] == 0.0
        assert math.isclose(msg["kalman_variance_p"], test_settings.kalman_p0)
        received_causes.append(msg["cause"])
        received_venues.append(msg["venue_id"])
    assert len(received_venues) == 5

    # Verify live state was reset in DB
    door_state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert door_state.raw_occupancy == 0
    assert door_state.kalman_occupancy == 0.0
    assert math.isclose(door_state.kalman_variance_p, test_settings.kalman_p0)
    assert door_state.business_date == today
    assert door_state.version == 6

    # Verify drift deltas logged accurately in daily_reset_log
    door_log = (
        await db_session.execute(
            select(DailyResetLog).where(
                DailyResetLog.venue_id == "demo_doorway",
                DailyResetLog.business_date == today,
            )
        )
    ).scalar_one()
    assert door_log.raw_before == -3
    assert math.isclose(door_log.kalman_before, 0.4)
    assert math.isclose(door_log.variance_before, 1.2)
    assert door_log.drift_delta_raw == -3
    assert math.isclose(door_log.drift_delta_kalman, 0.4)

    mess_log = (
        await db_session.execute(
            select(DailyResetLog).where(
                DailyResetLog.venue_id == "mess",
                DailyResetLog.business_date == today,
            )
        )
    ).scalar_one()
    assert mess_log.raw_before == 14
    assert math.isclose(mess_log.kalman_before, 12.75)

    # Second run on the same business_date is a complete idempotent no-op
    reset_ids_again = await run_midnight_reset_once(
        db_session,
        clock=clock,
        settings=test_settings,
        broadcaster=broadcaster,
    )
    assert reset_ids_again == []
    assert broadcaster.current_seq == 5
    assert queue.empty()

    log_count = (
        await db_session.execute(
            select(func.count())
            .select_from(DailyResetLog)
            .where(DailyResetLog.business_date == today)
        )
    ).scalar_one()
    assert log_count == 5


@pytest.mark.asyncio
async def test_lifespan_startup_runs_missed_midnight_catchup(
    db_engine: AsyncEngine,
    test_settings: Settings,
) -> None:
    # Pick a distinct future date so we don't collide with other tests and clean up after
    catchup_today = date(2030, 1, 2)
    catchup_yesterday = catchup_today - timedelta(days=1)
    # 2030-01-02 03:00:00+05:30 == 2030-01-01 21:30:00Z (missed midnight by 3 hours)
    clock = FrozenClock(datetime(2030, 1, 1, 21, 30, 0, tzinfo=UTC))

    # Prepare committed stale state in test DB
    async with AsyncSession(db_engine, expire_on_commit=False) as setup_session:
        await setup_session.execute(
            delete(DailyResetLog).where(DailyResetLog.business_date == catchup_today)
        )
        await setup_session.execute(
            update(VenueLiveState).values(
                business_date=catchup_today,
                raw_occupancy=0,
                kalman_occupancy=0.0,
                kalman_variance_p=test_settings.kalman_p0,
            )
        )
        await setup_session.execute(
            update(VenueLiveState)
            .where(VenueLiveState.venue_id == "demo_doorway")
            .values(
                business_date=catchup_yesterday,
                raw_occupancy=7,
                kalman_occupancy=6.5,
                kalman_variance_p=1.3,
            )
        )
        await setup_session.commit()

    try:
        app = create_app(test_settings, clock=clock)
        # Lifespan startup must have caught up demo_doorway immediately
        async with (
            app.router.lifespan_context(app),
            AsyncSession(db_engine, expire_on_commit=False) as verify_session,
        ):
            state = (
                await verify_session.execute(
                    select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
                )
            ).scalar_one()
            assert state.business_date == catchup_today
            assert state.raw_occupancy == 0
            assert state.kalman_occupancy == 0.0
            assert math.isclose(state.kalman_variance_p, test_settings.kalman_p0)

            log = (
                await verify_session.execute(
                    select(DailyResetLog).where(
                        DailyResetLog.venue_id == "demo_doorway",
                        DailyResetLog.business_date == catchup_today,
                    )
                )
            ).scalar_one()
            assert log.raw_before == 7
            assert math.isclose(log.kalman_before, 6.5)
    finally:
        # Clean up committed rows so test DB stays pristine
        async with AsyncSession(db_engine, expire_on_commit=False) as cleanup_session:
            await cleanup_session.execute(
                delete(DailyResetLog).where(DailyResetLog.business_date == catchup_today)
            )
            await cleanup_session.execute(
                update(VenueLiveState).values(
                    business_date=date.today(),
                    raw_occupancy=0,
                    kalman_occupancy=0.0,
                    kalman_variance_p=test_settings.kalman_p0,
                    last_event_ts=None,
                    version=0,
                )
            )
            await cleanup_session.commit()
