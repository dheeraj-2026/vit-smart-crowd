"""Tests for public read-only REST endpoints (/api/v1/venues/live and /rollups)."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock
from app.models.live_state import VenueLiveState
from app.services.live_state_service import classify_status, compute_display_metrics


def test_classify_status_thresholds() -> None:
    assert classify_status(0.0) == "low"
    assert classify_status(0.499) == "low"
    assert classify_status(0.5) == "moderate"
    assert classify_status(0.799) == "moderate"
    assert classify_status(0.8) == "high"
    assert classify_status(0.999) == "high"
    assert classify_status(1.0) == "full"
    assert classify_status(1.25) == "full"


def test_compute_display_metrics_uses_half_up_rounding_matching_js_math_round() -> None:
    """M4: 0.5 and 2.5 round half-up (1 and 3) to match JS Math.round."""
    assert compute_display_metrics(0.5, 100)[0] == 1
    assert compute_display_metrics(2.5, 100)[0] == 3
    assert compute_display_metrics(2.499, 100)[0] == 2
    assert compute_display_metrics(-1.5, 100)[0] == 0


@pytest.mark.asyncio
async def test_get_venues_live_returns_all_five_venues_and_ws_seq(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    # Public endpoint — no X-API-Key required
    resp0 = await client.get("/api/v1/venues/live")
    assert resp0.status_code == 200
    body0 = resp0.json()
    assert body0["ws_seq"] == 0
    assert len(body0["venues"]) == 5

    by_id = {v["venue_id"]: v for v in body0["venues"]}
    assert set(by_id.keys()) == {
        "demo_doorway",
        "mess",
        "gym",
        "foodys",
        "academic_block",
    }
    assert by_id["demo_doorway"]["is_simulated"] is False
    assert by_id["mess"]["is_simulated"] is True

    # Analytics wait-time and forecast must remain null until M4
    for v in body0["venues"]:
        assert v["analytics"]["est_wait_minutes"] is None
        assert v["analytics"]["forecast"] is None
        assert v["status"] == "low"

    # Ingest one event -> ws_seq bumps to 1 and demo_doorway updates
    now = frozen_clock.now_utc()
    r_ingest = await client.post(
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
    assert r_ingest.status_code == 202

    # Set gym, foodys, academic_block to test moderate / high / full tiers directly
    await db_session.execute(
        update(VenueLiveState)
        .where(VenueLiveState.venue_id == "gym")
        .values(raw_occupancy=60, kalman_occupancy=60.0)  # 60 / 120 = 0.5 -> moderate
    )
    await db_session.execute(
        update(VenueLiveState)
        .where(VenueLiveState.venue_id == "foodys")
        .values(raw_occupancy=200, kalman_occupancy=200.0)  # 200 / 250 = 0.8 -> high
    )
    await db_session.execute(
        update(VenueLiveState)
        .where(VenueLiveState.venue_id == "academic_block")
        .values(raw_occupancy=1000, kalman_occupancy=1000.0)  # 1000 / 1000 = 1.0 -> full
    )
    await db_session.flush()

    resp1 = await client.get("/api/v1/venues/live")
    assert resp1.status_code == 200
    body1 = resp1.json()
    assert body1["ws_seq"] == 1

    venues1 = {v["venue_id"]: v for v in body1["venues"]}
    door = venues1["demo_doorway"]
    assert door["raw_occupancy"] == 1
    assert door["kalman_occupancy"] > 0.0
    assert door["version"] == 1
    assert door["occupancy_display"] == round(door["kalman_occupancy"])
    assert door["utilization"] == pytest.approx(door["occupancy_display"] / 50)
    assert door["analytics"]["arrival_rate_lambda_per_min"] == pytest.approx(0.2)
    assert door["analytics"]["est_wait_minutes"] is None
    assert door["analytics"]["forecast"] is None

    assert venues1["gym"]["status"] == "moderate"
    assert venues1["foodys"]["status"] == "high"
    assert venues1["academic_block"]["status"] == "full"


@pytest.mark.asyncio
async def test_get_venue_rollups_with_and_without_gap_filling(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    simulator_api_key: str,
) -> None:
    now = frozen_clock.now_utc()  # 2026-12-25 14:30:00Z
    start = now - timedelta(minutes=20)  # 14:10:00Z
    end = now  # 14:30:00Z -> 4 buckets: 14:10, 14:15, 14:20, 14:25

    headers = {"X-API-Key": simulator_api_key}
    # Bucket 14:10 -> 3 IN, 1 OUT (net +2, lambda 0.6)
    # Bucket 14:15 -> empty (gap)
    # Bucket 14:20 -> 1 IN, 2 OUT (net -1, lambda 0.2)
    events = [
        (start + timedelta(seconds=10), "IN"),
        (start + timedelta(seconds=20), "IN"),
        (start + timedelta(seconds=30), "IN"),
        (start + timedelta(seconds=40), "OUT"),
        (start + timedelta(minutes=10, seconds=10), "IN"),
        (start + timedelta(minutes=10, seconds=20), "OUT"),
        (start + timedelta(minutes=10, seconds=30), "OUT"),
    ]
    r_batch = await client.post(
        "/api/v1/events/batch",
        headers=headers,
        json={
            "device_id": "sim-mess",
            "source": "simulator",
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "venue_id": "mess",
                    "device_id": "sim-mess",
                    "source": "simulator",
                    "direction": direction,
                    "event_ts": ts.isoformat(),
                }
                for ts, direction in events
            ],
        },
    )
    assert r_batch.status_code == 202

    # fill_gaps=true (default)
    resp_filled = await client.get(
        "/api/v1/venues/mess/rollups",
        params={"start": start.isoformat(), "end": end.isoformat()},
    )
    assert resp_filled.status_code == 200
    body_filled = resp_filled.json()
    assert body_filled["venue_id"] == "mess"
    assert body_filled["fill_gaps"] is True
    buckets = body_filled["buckets"]
    assert len(buckets) == 4

    assert buckets[0]["entries"] == 3
    assert buckets[0]["exits"] == 1
    assert buckets[0]["net_delta"] == 2
    assert buckets[0]["cumulative_occupancy"] == 2
    assert buckets[0]["arrival_rate_lambda"] == pytest.approx(0.6)
    assert buckets[0]["event_count"] == 4

    # Gap bucket 14:15 has zeros and preserves cumulative_occupancy = 2
    assert buckets[1]["entries"] == 0
    assert buckets[1]["exits"] == 0
    assert buckets[1]["net_delta"] == 0
    assert buckets[1]["cumulative_occupancy"] == 2
    assert buckets[1]["arrival_rate_lambda"] == 0.0

    # Bucket 14:20 has net -1 -> cumulative_occupancy = 1
    assert buckets[2]["entries"] == 1
    assert buckets[2]["exits"] == 2
    assert buckets[2]["net_delta"] == -1
    assert buckets[2]["cumulative_occupancy"] == 1
    assert buckets[2]["arrival_rate_lambda"] == pytest.approx(0.2)

    # Gap bucket 14:25 -> cumulative_occupancy = 1
    assert buckets[3]["net_delta"] == 0
    assert buckets[3]["cumulative_occupancy"] == 1

    # fill_gaps=false returns only the 2 populated buckets
    resp_sparse = await client.get(
        "/api/v1/venues/mess/rollups",
        params={"start": start.isoformat(), "end": end.isoformat(), "fill_gaps": "false"},
    )
    assert resp_sparse.status_code == 200
    sparse_buckets = resp_sparse.json()["buckets"]
    assert len(sparse_buckets) == 2
    assert [b["cumulative_occupancy"] for b in sparse_buckets] == [2, 1]


@pytest.mark.asyncio
async def test_get_venue_rollups_validation_errors(
    client: AsyncClient,
    frozen_clock: FrozenClock,
) -> None:
    now = frozen_clock.now_utc()

    # Unknown venue -> 404
    r_404 = await client.get("/api/v1/venues/unknown_place/rollups")
    assert r_404.status_code == 404

    # Naive timestamp -> 422
    r_naive = await client.get(
        "/api/v1/venues/mess/rollups",
        params={"start": "2026-12-25T12:00:00", "end": now.isoformat()},
    )
    assert r_naive.status_code == 422

    # start >= end -> 422
    r_order = await client.get(
        "/api/v1/venues/mess/rollups",
        params={"start": now.isoformat(), "end": now.isoformat()},
    )
    assert r_order.status_code == 422

    # Range > 31 days -> 422
    r_range = await client.get(
        "/api/v1/venues/mess/rollups",
        params={
            "start": (now - timedelta(days=32)).isoformat(),
            "end": now.isoformat(),
        },
    )
    assert r_range.status_code == 422
