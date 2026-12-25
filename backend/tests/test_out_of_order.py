"""Out-of-order and previous-business-day event ingestion tests."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock
from app.core.config import Settings
from app.models.daily_reset_log import DailyResetLog
from app.models.live_state import VenueLiveState
from app.models.raw_event import RawCrossingEvent
from app.models.rollup import Venue5MinRollup
from app.services.rollup_service import floor_5min


@pytest.mark.asyncio
async def test_late_same_day_event_updates_raw_without_regressing_last_event_ts(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    t_newer = now - timedelta(minutes=2)
    t_older_same_day = now - timedelta(minutes=10)
    headers = {"X-API-Key": hardware_api_key}

    eid_newer = uuid.uuid4()
    r1 = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(eid_newer),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": t_newer.isoformat(),
        },
    )
    assert r1.status_code == 202
    assert r1.json()["late"] is False

    eid_late = uuid.uuid4()
    r2 = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(eid_late),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": t_older_same_day.isoformat(),
            "buffered": True,
        },
    )
    assert r2.status_code == 202
    assert r2.json() == {"status": "accepted", "event_id": str(eid_late), "late": True}

    # Verify raw_crossing_events persisted is_late=True on INSERT (append-only safe)
    late_row = (
        await db_session.execute(
            select(RawCrossingEvent).where(RawCrossingEvent.event_id == eid_late)
        )
    ).scalar_one()
    assert late_row.is_late is True

    # Verify live state updated raw_occupancy commutatively and did NOT regress last_event_ts
    state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert state.raw_occupancy == 2
    assert state.last_event_ts == t_newer
    assert state.version == 2


@pytest.mark.asyncio
async def test_previous_business_day_event_leaves_live_state_untouched_and_increments_reset_log(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    test_settings: Settings,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()  # 2026-12-25 14:30:00Z == 20:00:00+05:30 IST
    today_ist = frozen_clock.today_local(test_settings.tz)

    # Seed a daily_reset_log row for today's business_date
    reset_log = DailyResetLog(
        venue_id="demo_doorway",
        business_date=today_ist,
        raw_before=3,
        kalman_before=2.5,
        variance_before=1.8,
        drift_delta_raw=3,
        drift_delta_kalman=2.5,
        late_events_after_reset=0,
    )
    db_session.add(reset_log)
    await db_session.flush()

    headers = {"X-API-Key": hardware_api_key}
    # First send a normal in-order event today so live state is non-zero
    r_today = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": now.isoformat(),
        },
    )
    assert r_today.status_code == 202

    # Now send an event from yesterday in IST (24h ago, well within 72h backfill window)
    prev_day_ts = now - timedelta(hours=24)
    eid_prev = uuid.uuid4()
    r_prev = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(eid_prev),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": prev_day_ts.isoformat(),
            "buffered": True,
        },
    )
    assert r_prev.status_code == 202
    assert r_prev.json() == {"status": "accepted", "event_id": str(eid_prev), "late": True}

    # Live state must be completely untouched by previous-day event
    state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert state.raw_occupancy == 1
    assert state.last_event_ts == now
    assert state.version == 1

    # Previous-day rollup bucket WAS recomputed
    prev_rollup = (
        await db_session.execute(
            select(Venue5MinRollup).where(
                Venue5MinRollup.venue_id == "demo_doorway",
                Venue5MinRollup.bucket_start == floor_5min(prev_day_ts),
            )
        )
    ).scalar_one()
    assert prev_rollup.entries == 1
    assert prev_rollup.net_delta == 1

    # daily_reset_log.late_events_after_reset was incremented
    await db_session.refresh(reset_log)
    assert reset_log.late_events_after_reset == 1


@pytest.mark.asyncio
async def test_batch_mixed_in_order_late_same_day_and_prev_day(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    headers = {"X-API-Key": hardware_api_key}

    # Establish last_event_ts at now - 5m
    t_anchor = now - timedelta(minutes=5)
    r0 = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": t_anchor.isoformat(),
        },
    )
    assert r0.status_code == 202

    t_in_order = now - timedelta(minutes=1)
    t_late_same_day = now - timedelta(minutes=15)
    t_prev_day = now - timedelta(hours=30)

    resp = await client.post(
        "/api/v1/events/batch",
        headers=headers,
        json={
            "device_id": "esp32-door-01",
            "source": "hardware",
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "venue_id": "demo_doorway",
                    "device_id": "esp32-door-01",
                    "source": "hardware",
                    "direction": "IN",
                    "event_ts": t_in_order.isoformat(),
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "venue_id": "demo_doorway",
                    "device_id": "esp32-door-01",
                    "source": "hardware",
                    "direction": "OUT",
                    "event_ts": t_late_same_day.isoformat(),
                    "buffered": True,
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "venue_id": "demo_doorway",
                    "device_id": "esp32-door-01",
                    "source": "hardware",
                    "direction": "IN",
                    "event_ts": t_prev_day.isoformat(),
                    "buffered": True,
                },
            ],
        },
    )
    assert resp.status_code == 202
    body = resp.json()
    assert body["received"] == 3
    assert body["accepted"] == 3
    assert body["duplicates"] == 0
    assert body["late"] == 2  # late_same_day + prev_day

    state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    # anchor (+1) + in_order (+1) + late_same_day (-1) = 1; prev_day does not touch live state
    assert state.raw_occupancy == 1
    assert state.last_event_ts == t_in_order


@pytest.mark.asyncio
async def test_multiday_backfill_targets_event_reset_date_and_upserts_missing_reset_log(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    test_settings: Settings,
    hardware_api_key: str,
) -> None:
    """Previous-day event from 2 days ago increments that day's reset log (upserting if missing)."""
    now = frozen_clock.now_utc()  # 2026-12-25 20:00 IST
    today_ist = frozen_clock.today_local(test_settings.tz)  # 2026-12-25
    two_days_ago_ts = now - timedelta(hours=48)  # 2026-12-23 20:00 IST -> closed by 2026-12-24
    expected_reset_date = today_ist - timedelta(days=1)  # 2026-12-24

    resp = await client.post(
        "/api/v1/events",
        headers={"X-API-Key": hardware_api_key},
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": two_days_ago_ts.isoformat(),
            "buffered": True,
        },
    )
    assert resp.status_code == 202
    assert resp.json()["late"] is True

    # Reset log for 2026-12-24 was safely upserted with late_events_after_reset == 1
    log_prev = (
        await db_session.execute(
            select(DailyResetLog).where(
                DailyResetLog.venue_id == "demo_doorway",
                DailyResetLog.business_date == expected_reset_date,
            )
        )
    ).scalar_one()
    assert log_prev.late_events_after_reset == 1

    # Today's reset log (2026-12-25) was NOT polluted
    log_today = (
        await db_session.execute(
            select(DailyResetLog).where(
                DailyResetLog.venue_id == "demo_doorway",
                DailyResetLog.business_date == today_ist,
            )
        )
    ).scalar_one_or_none()
    assert log_today is None
