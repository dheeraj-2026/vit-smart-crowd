"""Idempotency tests for single and batch crossing-event ingestion."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock
from app.models.live_state import VenueLiveState
from app.models.raw_event import RawCrossingEvent
from app.models.rollup import Venue5MinRollup
from app.services.rollup_service import floor_5min


@pytest.mark.asyncio
async def test_single_event_duplicate_returns_200_with_zero_state_change(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    eid = uuid.uuid4()
    payload = {
        "event_id": str(eid),
        "venue_id": "demo_doorway",
        "device_id": "esp32-door-01",
        "source": "hardware",
        "direction": "IN",
        "event_ts": now.isoformat(),
        "seq": 1,
    }
    headers = {"X-API-Key": hardware_api_key}

    first = await client.post("/api/v1/events", headers=headers, json=payload)
    assert first.status_code == 202
    assert first.json() == {"status": "accepted", "event_id": str(eid), "late": False}

    second = await client.post("/api/v1/events", headers=headers, json=payload)
    assert second.status_code == 200
    assert second.json() == {"status": "duplicate", "event_id": str(eid), "late": False}

    state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert state.raw_occupancy == 1
    assert state.version == 1

    raw_count = (
        await db_session.execute(
            select(func.count())
            .select_from(RawCrossingEvent)
            .where(RawCrossingEvent.event_id == eid)
        )
    ).scalar_one()
    assert raw_count == 1

    rollup = (
        await db_session.execute(
            select(Venue5MinRollup).where(
                Venue5MinRollup.venue_id == "demo_doorway",
                Venue5MinRollup.bucket_start == floor_5min(now),
            )
        )
    ).scalar_one()
    assert rollup.entries == 1
    assert rollup.event_count == 1


@pytest.mark.asyncio
async def test_batch_deduplicates_within_batch_and_across_replays(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    eid1 = uuid.uuid4()
    eid2 = uuid.uuid4()
    headers = {"X-API-Key": hardware_api_key}

    event1 = {
        "event_id": str(eid1),
        "venue_id": "demo_doorway",
        "device_id": "esp32-door-01",
        "source": "hardware",
        "direction": "IN",
        "event_ts": (now - timedelta(seconds=10)).isoformat(),
        "seq": 10,
        "buffered": True,
    }
    event2 = {
        "event_id": str(eid2),
        "venue_id": "demo_doorway",
        "device_id": "esp32-door-01",
        "source": "hardware",
        "direction": "IN",
        "event_ts": (now - timedelta(seconds=5)).isoformat(),
        "seq": 11,
        "buffered": True,
    }

    # First batch contains eid1 twice + eid2 once -> 2 accepted, 1 duplicate
    resp1 = await client.post(
        "/api/v1/events/batch",
        headers=headers,
        json={
            "device_id": "esp32-door-01",
            "source": "hardware",
            "events": [event1, event1, event2],
        },
    )
    assert resp1.status_code == 202
    assert resp1.json() == {
        "received": 3,
        "accepted": 2,
        "duplicates": 1,
        "late": 0,
        "rejected": [],
    }

    # Replay the exact same batch -> 0 accepted, 3 duplicates
    resp2 = await client.post(
        "/api/v1/events/batch",
        headers=headers,
        json={
            "device_id": "esp32-door-01",
            "source": "hardware",
            "events": [event1, event1, event2],
        },
    )
    assert resp2.status_code == 202
    assert resp2.json() == {
        "received": 3,
        "accepted": 0,
        "duplicates": 3,
        "late": 0,
        "rejected": [],
    }

    state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert state.raw_occupancy == 2
    assert state.version == 1
