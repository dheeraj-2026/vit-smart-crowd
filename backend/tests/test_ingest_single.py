"""Tests for single-event ingestion endpoint POST /api/v1/events."""

from __future__ import annotations

import uuid
from datetime import UTC, timedelta, timezone

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock
from app.models.live_state import VenueLiveState
from app.models.raw_event import RawCrossingEvent


@pytest.mark.asyncio
async def test_single_event_in_and_out_updates_live_state_and_stores_utc(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    ts1_ist = frozen_clock.now_utc().astimezone(ist) - timedelta(seconds=10)
    ts2_ist = frozen_clock.now_utc().astimezone(ist) - timedelta(seconds=5)
    ts3_ist = frozen_clock.now_utc().astimezone(ist)

    eid1, eid2, eid3 = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    headers = {"X-API-Key": hardware_api_key, "X-Request-ID": "req-001"}

    # 1 IN -> raw_occupancy = 1
    r1 = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(eid1),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": ts1_ist.isoformat(),
            "seq": 100,
            "buffered": False,
        },
    )
    assert r1.status_code == 202
    assert r1.json() == {"status": "accepted", "event_id": str(eid1), "late": False}

    # 2 OUTs -> raw_occupancy = -1 (unclamped to expose sensor drift)
    for eid, ts, seq in ((eid2, ts2_ist, 101), (eid3, ts3_ist, 102)):
        r = await client.post(
            "/api/v1/events",
            headers=headers,
            json={
                "event_id": str(eid),
                "venue_id": "demo_doorway",
                "device_id": "esp32-door-01",
                "source": "hardware",
                "direction": "OUT",
                "event_ts": ts.isoformat(),
                "seq": seq,
            },
        )
        assert r.status_code == 202
        assert r.json()["late"] is False

    state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert state.raw_occupancy == -1
    assert state.last_event_ts == ts3_ist.astimezone(UTC)
    assert state.version == 3

    raw_row = (
        await db_session.execute(
            select(RawCrossingEvent).where(RawCrossingEvent.event_id == eid1)
        )
    ).scalar_one()
    assert raw_row.event_ts == ts1_ist.astimezone(UTC)
    assert raw_row.request_id == "req-001"
    assert raw_row.seq == 100
    assert raw_row.is_late is False


@pytest.mark.asyncio
async def test_single_event_rejects_naive_timestamp_with_422(
    client: AsyncClient, hardware_api_key: str
) -> None:
    resp = await client.post(
        "/api/v1/events",
        headers={"X-API-Key": hardware_api_key},
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": "2026-12-25T14:30:00",  # naive (no offset)
        },
    )
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_single_event_timestamp_window_boundaries(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    headers = {"X-API-Key": hardware_api_key}

    # +31s -> 422 future_timestamp
    resp_future = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": (now + timedelta(seconds=31)).isoformat(),
        },
    )
    assert resp_future.status_code == 422

    # -72h - 1s -> 422 too_old
    resp_old = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": (now - timedelta(hours=72, seconds=1)).isoformat(),
        },
    )
    assert resp_old.status_code == 422

    # Exactly +30s -> 202 accepted
    resp_max_ok = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": (now + timedelta(seconds=30)).isoformat(),
        },
    )
    assert resp_max_ok.status_code == 202

    # Exactly -72h -> 202 accepted (previous business day, marked late)
    resp_min_ok = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": (now - timedelta(hours=72)).isoformat(),
        },
    )
    assert resp_min_ok.status_code == 202
    assert resp_min_ok.json()["late"] is True


@pytest.mark.asyncio
async def test_single_event_unknown_venue_and_invalid_fields_return_422(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    simulator_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    headers = {"X-API-Key": simulator_api_key}

    resp_unknown = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "nonexistent_venue",
            "device_id": "sim-test",
            "source": "simulator",
            "direction": "IN",
            "event_ts": now.isoformat(),
        },
    )
    assert resp_unknown.status_code == 422

    resp_bad_device = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "INVALID_UPPERCASE",
            "source": "simulator",
            "direction": "IN",
            "event_ts": now.isoformat(),
        },
    )
    assert resp_bad_device.status_code == 422

    resp_neg_seq = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "IN",
            "event_ts": now.isoformat(),
            "seq": -1,
        },
    )
    assert resp_neg_seq.status_code == 422
