"""Tests for idempotent midnight auto-reset and lifespan startup catch-up."""

from __future__ import annotations

import asyncio
import json
import math
import uuid
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from httpx import AsyncClient
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from app.core.clock import FrozenClock
from app.core.config import Settings
from app.main import create_app
from app.models.daily_reset_log import DailyResetLog
from app.models.live_state import VenueLiveState
from app.models.raw_event import RawCrossingEvent
from app.services.broadcaster import LiveBroadcaster
from app.services.midnight_reset import (
    midnight_reset_loop,
    run_midnight_reset_once,
    seconds_until_next_midnight,
)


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


@pytest.mark.asyncio
async def test_ingestion_triggers_rollover_when_business_date_is_stale(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    test_settings: Settings,
    hardware_api_key: str,
) -> None:
    """C1: Ingestion rolls over stale business_date under FOR UPDATE before today's event."""
    today_ist = frozen_clock.today_local(test_settings.tz)
    yesterday_ist = today_ist - timedelta(days=1)
    now = frozen_clock.now_utc()

    # Simulate delayed/failed midnight reset: demo_doorway is still on yesterday with drift
    await db_session.execute(
        update(VenueLiveState)
        .where(VenueLiveState.venue_id == "demo_doorway")
        .values(
            business_date=yesterday_ist,
            raw_occupancy=9,
            kalman_occupancy=8.5,
            kalman_variance_p=1.2,
            last_event_ts=now - timedelta(hours=20),
            version=10,
        )
    )
    await db_session.flush()

    resp = await client.post(
        "/api/v1/events",
        headers={"X-API-Key": hardware_api_key},
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": now.isoformat(),
        },
    )
    assert resp.status_code == 202
    assert resp.json()["late"] is False

    state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert state.business_date == today_ist
    # Drift of 9 was reset before applying +1 -> raw_occupancy is 1, not 10
    assert state.raw_occupancy == 1
    assert state.last_event_ts == now
    # Rollover bumped version (10->11) and event bumped version (11->12)
    assert state.version == 12

    log = (
        await db_session.execute(
            select(DailyResetLog).where(
                DailyResetLog.venue_id == "demo_doorway",
                DailyResetLog.business_date == today_ist,
            )
        )
    ).scalar_one()
    assert log.raw_before == 9
    assert math.isclose(log.kalman_before, 8.5)


@pytest.mark.asyncio
async def test_midnight_reset_recomputes_from_post_midnight_events_and_clears_last_ts(
    db_session: AsyncSession,
    test_settings: Settings,
) -> None:
    """C1: Reset preserves post-midnight raw events instead of blind 0 and clears last_event_ts."""
    yesterday = date(2026, 12, 25)
    today = date(2026, 12, 26)
    # 2026-12-26 00:00:10+05:30 == 2026-12-25 18:30:10Z
    clock = FrozenClock(datetime(2026, 12, 25, 18, 30, 10, tzinfo=UTC))
    post_midnight_ts = datetime(2026, 12, 25, 18, 30, 3, tzinfo=UTC)

    await db_session.execute(
        update(VenueLiveState).values(
            business_date=yesterday,
            raw_occupancy=5,
            kalman_occupancy=4.5,
            kalman_variance_p=1.5,
            last_event_ts=datetime(2026, 12, 25, 18, 25, 0, tzinfo=UTC),
            version=3,
        )
    )
    # Insert a post-midnight crossing for demo_doorway (e.g. from +30s future-skew window)
    db_session.add(
        RawCrossingEvent(
            event_id=uuid.uuid4(),
            venue_id="demo_doorway",
            device_id="esp32-door-01",
            source="hardware",
            direction="IN",
            event_ts=post_midnight_ts,
            buffered=False,
            is_late=False,
        )
    )
    await db_session.flush()

    await run_midnight_reset_once(db_session, clock=clock, settings=test_settings)

    door_state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert door_state.business_date == today
    assert door_state.raw_occupancy == 1
    assert door_state.kalman_occupancy == 1.0
    assert door_state.last_event_ts == post_midnight_ts

    # Venues with no post-midnight events reset to 0 and clear last_event_ts to None
    mess_state = (
        await db_session.execute(select(VenueLiveState).where(VenueLiveState.venue_id == "mess"))
    ).scalar_one()
    assert mess_state.business_date == today
    assert mess_state.raw_occupancy == 0
    assert mess_state.kalman_occupancy == 0.0
    assert mess_state.last_event_ts is None


@pytest.mark.asyncio
async def test_midnight_reset_loop_retries_with_backoff_instead_of_sleeping_24h(
    test_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """C1: Failed startup/midnight resets retry with exponential backoff instead of 24h sleep."""
    # 10:00 IST — far from next midnight (~14 hours away)
    clock = FrozenClock(datetime(2026, 12, 25, 4, 30, 0, tzinfo=UTC))
    broadcaster = LiveBroadcaster()
    stop_event = asyncio.Event()
    attempts = 0

    class _DummySessionCtx:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *_exc: object) -> None:
            return None

    def _dummy_session_factory() -> _DummySessionCtx:
        return _DummySessionCtx()

    async def _flaky_reset(
        _session: AsyncSession,
        *,
        clock: FrozenClock,
        settings: Settings,
        broadcaster: LiveBroadcaster | None = None,
    ) -> list[str]:
        nonlocal attempts
        del clock, settings, broadcaster
        attempts += 1
        if attempts < 3:
            raise RuntimeError("transient DB outage")
        stop_event.set()
        return ["demo_doorway"]

    monkeypatch.setattr("app.services.midnight_reset.run_midnight_reset_once", _flaky_reset)

    await asyncio.wait_for(
        midnight_reset_loop(
            _dummy_session_factory,  # type: ignore[arg-type]
            clock=clock,
            settings=test_settings,
            broadcaster=broadcaster,
            stop_event=stop_event,
            initial_retry=True,
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.04,
        ),
        timeout=2.0,
    )
    assert attempts == 3
