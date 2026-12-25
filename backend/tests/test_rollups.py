"""Deterministic 5-minute rollup recomputation tests."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock
from app.models.rollup import Venue5MinRollup
from app.services.rollup_service import floor_5min


def test_floor_5min_aligns_timestamps_to_utc_boundaries() -> None:
    ts = datetime(2026, 12, 25, 14, 29, 59, 999999, tzinfo=UTC)
    assert floor_5min(ts) == datetime(2026, 12, 25, 14, 25, 0, tzinfo=UTC)

    exact = datetime(2026, 12, 25, 14, 20, 0, 0, tzinfo=UTC)
    assert floor_5min(exact) == exact

    with pytest.raises(ValueError, match="timezone-aware"):
        floor_5min(datetime(2026, 12, 25, 14, 22, 0))


@pytest.mark.asyncio
async def test_rollups_compute_entries_exits_net_delta_and_lambda_across_buckets(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    simulator_api_key: str,
) -> None:
    # Frozen clock is 2026-12-25 14:30:00Z
    b1 = datetime(2026, 12, 25, 14, 15, 0, tzinfo=UTC)
    b2 = datetime(2026, 12, 25, 14, 20, 0, tzinfo=UTC)

    events = [
        # Bucket 1 (14:15): 3 IN, 1 OUT -> net_delta = +2, lambda = 0.6
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "IN",
            "event_ts": datetime(2026, 12, 25, 14, 15, 10, tzinfo=UTC).isoformat(),
        },
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "IN",
            "event_ts": datetime(2026, 12, 25, 14, 16, 45, tzinfo=UTC).isoformat(),
        },
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "IN",
            "event_ts": datetime(2026, 12, 25, 14, 19, 59, tzinfo=UTC).isoformat(),
        },
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "OUT",
            "event_ts": datetime(2026, 12, 25, 14, 18, 0, tzinfo=UTC).isoformat(),
        },
        # Bucket 2 (14:20): 1 IN, 3 OUT -> net_delta = -2, lambda = 0.2
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "IN",
            "event_ts": datetime(2026, 12, 25, 14, 20, 0, tzinfo=UTC).isoformat(),
        },
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "OUT",
            "event_ts": datetime(2026, 12, 25, 14, 21, 0, tzinfo=UTC).isoformat(),
        },
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "OUT",
            "event_ts": datetime(2026, 12, 25, 14, 22, 30, tzinfo=UTC).isoformat(),
        },
        {
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "OUT",
            "event_ts": datetime(2026, 12, 25, 14, 24, 59, tzinfo=UTC).isoformat(),
        },
    ]

    resp = await client.post(
        "/api/v1/events/batch",
        headers={"X-API-Key": simulator_api_key},
        json={"device_id": "sim-mess", "source": "simulator", "events": events},
    )
    assert resp.status_code == 202
    assert resp.json()["accepted"] == 8

    rows = {
        r.bucket_start: r
        for r in (
            await db_session.execute(
                select(Venue5MinRollup).where(Venue5MinRollup.venue_id == "mess")
            )
        )
        .scalars()
        .all()
    }
    assert set(rows.keys()) == {b1, b2}

    assert rows[b1].entries == 3
    assert rows[b1].exits == 1
    assert rows[b1].net_delta == 2
    assert rows[b1].arrival_rate_lambda == pytest.approx(0.6)
    assert rows[b1].event_count == 4

    assert rows[b2].entries == 1
    assert rows[b2].exits == 3
    assert rows[b2].net_delta == -2
    assert rows[b2].arrival_rate_lambda == pytest.approx(0.2)
    assert rows[b2].event_count == 4

    # Late event arriving in bucket 1 deterministically recomputes bucket 1 only
    late_resp = await client.post(
        "/api/v1/events",
        headers={"X-API-Key": simulator_api_key},
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "mess",
            "device_id": "sim-mess",
            "source": "simulator",
            "direction": "IN",
            "event_ts": datetime(2026, 12, 25, 14, 17, 15, tzinfo=UTC).isoformat(),
            "buffered": True,
        },
    )
    assert late_resp.status_code == 202
    assert late_resp.json()["late"] is True

    await db_session.refresh(rows[b1])
    await db_session.refresh(rows[b2])
    assert rows[b1].entries == 4
    assert rows[b1].exits == 1
    assert rows[b1].net_delta == 3
    assert rows[b1].arrival_rate_lambda == pytest.approx(0.8)
    assert rows[b1].event_count == 5

    # Bucket 2 remains untouched
    assert rows[b2].entries == 1
    assert rows[b2].exits == 3
    assert rows[b2].net_delta == -2
