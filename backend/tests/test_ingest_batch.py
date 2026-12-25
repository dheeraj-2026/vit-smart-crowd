"""Tests for batch ingestion endpoint POST /api/v1/events/batch."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock
from app.models.live_state import VenueLiveState


@pytest.mark.asyncio
async def test_batch_partial_success_and_per_item_rejection_reasons(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    simulator_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    id_valid_mess = uuid.uuid4()
    id_valid_gym = uuid.uuid4()
    id_future = uuid.uuid4()
    id_old = uuid.uuid4()
    id_unknown = uuid.uuid4()
    id_forbidden_venue = uuid.uuid4()
    id_envelope_mismatch = uuid.uuid4()

    payload = {
        "device_id": "sim-runner-01",
        "source": "simulator",
        "events": [
            {
                "event_id": str(id_valid_mess),
                "venue_id": "mess",
                "device_id": "sim-runner-01",
                "source": "simulator",
                "direction": "IN",
                "event_ts": (now - timedelta(seconds=20)).isoformat(),
                "buffered": True,
            },
            {
                "event_id": str(id_future),
                "venue_id": "mess",
                "device_id": "sim-runner-01",
                "source": "simulator",
                "direction": "IN",
                "event_ts": (now + timedelta(seconds=60)).isoformat(),
            },
            {
                "event_id": str(id_old),
                "venue_id": "mess",
                "device_id": "sim-runner-01",
                "source": "simulator",
                "direction": "IN",
                "event_ts": (now - timedelta(hours=80)).isoformat(),
            },
            {
                "event_id": str(id_unknown),
                "venue_id": "ghost_hall",
                "device_id": "sim-runner-01",
                "source": "simulator",
                "direction": "IN",
                "event_ts": now.isoformat(),
            },
            {
                "event_id": str(id_forbidden_venue),
                "venue_id": "demo_doorway",
                "device_id": "sim-runner-01",
                "source": "simulator",
                "direction": "IN",
                "event_ts": now.isoformat(),
            },
            {
                "event_id": str(id_envelope_mismatch),
                "venue_id": "gym",
                "device_id": "other-device",
                "source": "simulator",
                "direction": "IN",
                "event_ts": now.isoformat(),
            },
            {
                "event_id": str(id_valid_gym),
                "venue_id": "gym",
                "device_id": "sim-runner-01",
                "source": "simulator",
                "direction": "IN",
                "event_ts": (now - timedelta(seconds=10)).isoformat(),
                "buffered": True,
            },
        ],
    }

    resp = await client.post(
        "/api/v1/events/batch",
        headers={"X-API-Key": simulator_api_key},
        json=payload,
    )
    assert resp.status_code == 202
    body = resp.json()
    assert body["received"] == 7
    assert body["accepted"] == 2
    assert body["duplicates"] == 0
    assert body["late"] == 0
    assert body["rejected"] == [
        {"index": 1, "event_id": str(id_future), "reason": "future_timestamp"},
        {"index": 2, "event_id": str(id_old), "reason": "too_old"},
        {"index": 3, "event_id": str(id_unknown), "reason": "unknown_venue"},
        {"index": 4, "event_id": str(id_forbidden_venue), "reason": "venue_not_permitted"},
        {"index": 5, "event_id": str(id_envelope_mismatch), "reason": "envelope_mismatch"},
    ]

    states = {
        s.venue_id: s
        for s in (
            await db_session.execute(
                select(VenueLiveState).where(VenueLiveState.venue_id.in_(["mess", "gym"]))
            )
        )
        .scalars()
        .all()
    }
    assert states["mess"].raw_occupancy == 1
    assert states["gym"].raw_occupancy == 1


@pytest.mark.asyncio
async def test_batch_exceeding_500_items_returns_413(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    events = [
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": (now - timedelta(seconds=i)).isoformat(),
            "seq": i,
            "buffered": True,
        }
        for i in range(501)
    ]

    resp = await client.post(
        "/api/v1/events/batch",
        headers={"X-API-Key": hardware_api_key},
        json={
            "device_id": "esp32-door-01",
            "source": "hardware",
            "events": events,
        },
    )
    assert resp.status_code == 413


@pytest.mark.asyncio
async def test_batch_empty_events_returns_422_and_envelope_auth_mismatch_returns_403(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()

    # Empty events list -> 422 envelope error
    resp_empty = await client.post(
        "/api/v1/events/batch",
        headers={"X-API-Key": hardware_api_key},
        json={
            "device_id": "esp32-door-01",
            "source": "hardware",
            "events": [],
        },
    )
    assert resp_empty.status_code == 422

    # Hardware key with wrong envelope device_id -> 403
    resp_forbidden = await client.post(
        "/api/v1/events/batch",
        headers={"X-API-Key": hardware_api_key},
        json={
            "device_id": "esp32-door-other",
            "source": "hardware",
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "venue_id": "demo_doorway",
                    "device_id": "esp32-door-other",
                    "source": "hardware",
                    "direction": "IN",
                    "event_ts": now.isoformat(),
                }
            ],
        },
    )
    assert resp_forbidden.status_code == 403
