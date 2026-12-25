"""Tests for WS /ws/live snapshots, coalesced deltas, latency, heartbeat, and backfill silence."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from httpx import AsyncClient
from httpx_ws import aconnect_ws
from httpx_ws.transport import ASGIWebSocketTransport
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock, get_clock
from app.core.config import Settings, get_settings
from app.db.session import get_session
from app.main import create_app
from app.models.live_state import VenueLiveState
from app.services.broadcaster import LiveBroadcaster, VenueDeltaSnapshot


def _make_ws_app(
    test_settings: Settings,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    *,
    heartbeat_seconds: int = 15,
) -> tuple[ASGIWebSocketTransport, Settings]:
    cfg = test_settings.model_copy(update={"ws_heartbeat_seconds": heartbeat_seconds})
    app = create_app(cfg, clock=frozen_clock)

    async def _override_session() -> AsyncIterator[AsyncSession]:
        yield db_session

    app.dependency_overrides[get_session] = _override_session
    app.dependency_overrides[get_clock] = lambda: frozen_clock
    app.dependency_overrides[get_settings] = lambda: cfg
    return ASGIWebSocketTransport(app=app), cfg


@pytest.mark.asyncio
async def test_ws_snapshot_delta_latency_and_coalescing(
    test_settings: Settings,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
) -> None:
    await db_session.execute(
        update(VenueLiveState).values(
            business_date=frozen_clock.today_local(test_settings.tz),
            raw_occupancy=0,
            kalman_occupancy=0.0,
            kalman_variance_p=test_settings.kalman_p0,
            last_event_ts=None,
            version=0,
        )
    )
    await db_session.flush()

    transport, _cfg = _make_ws_app(test_settings, db_session, frozen_clock)
    now = frozen_clock.now_utc()

    async with (
        AsyncClient(transport=transport, base_url="http://test") as ac,
        aconnect_ws("http://test/ws/live", ac) as ws,
    ):
        # 1. Immediate initial snapshot on connect
        snapshot = await ws.receive_json()
        assert snapshot["type"] == "snapshot"
        assert snapshot["seq"] == 0
        assert len(snapshot["venues"]) == 5

        # 2. Single event -> delta pushed with echoed request_id and low latency
        req_id = "req-ws-latency-001"
        t0 = time.perf_counter()
        r_single = await ac.post(
            "/api/v1/events",
            headers={"X-API-Key": hardware_api_key, "X-Request-ID": req_id},
            json={
                "event_id": str(uuid.uuid4()),
                "venue_id": "demo_doorway",
                "device_id": "esp32-door-01",
                "source": "hardware",
                "direction": "IN",
                "event_ts": now.isoformat(),
            },
        )
        assert r_single.status_code == 202

        delta1 = await asyncio.wait_for(ws.receive_json(), timeout=2.0)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert elapsed_ms < 500.0
        assert delta1["type"] == "delta"
        assert delta1["seq"] == 1
        assert delta1["cause"] == "event"
        assert delta1["request_id"] == req_id
        assert delta1["venue_id"] == "demo_doorway"
        assert delta1["is_simulated"] is False
        assert delta1["raw_occupancy"] == 1
        assert delta1["kalman_occupancy"] > 0.0
        assert delta1["version"] == 1

        # 3. Multi-event batch for the same venue coalesces to ONE delta
        batch_req_id = "req-ws-batch-002"
        r_batch = await ac.post(
            "/api/v1/events/batch",
            headers={"X-API-Key": hardware_api_key, "X-Request-ID": batch_req_id},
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
                        "event_ts": (now + timedelta(seconds=1)).isoformat(),
                    },
                    {
                        "event_id": str(uuid.uuid4()),
                        "venue_id": "demo_doorway",
                        "device_id": "esp32-door-01",
                        "source": "hardware",
                        "direction": "IN",
                        "event_ts": (now + timedelta(seconds=2)).isoformat(),
                    },
                ],
            },
        )
        assert r_batch.status_code == 202

        delta2 = await asyncio.wait_for(ws.receive_json(), timeout=2.0)
        assert delta2["type"] == "delta"
        assert delta2["seq"] == 2
        assert delta2["cause"] == "batch"
        assert delta2["request_id"] == batch_req_id
        assert delta2["raw_occupancy"] == 3
        assert delta2["version"] == 2

        # 4. Previous-day-only backfill must NOT publish any WS delta
        prev_day_ts = now - timedelta(hours=24)
        r_prev = await ac.post(
            "/api/v1/events",
            headers={"X-API-Key": hardware_api_key, "X-Request-ID": "req-prev-day"},
            json={
                "event_id": str(uuid.uuid4()),
                "venue_id": "demo_doorway",
                "device_id": "esp32-door-01",
                "source": "hardware",
                "direction": "IN",
                "event_ts": prev_day_ts.isoformat(),
                "buffered": True,
            },
        )
        assert r_prev.status_code == 202
        assert r_prev.json()["late"] is True

        with pytest.raises(TimeoutError):
            await asyncio.wait_for(ws.receive_json(), timeout=0.2)

        # Verify global seq did not advance on previous-day backfill
        live_resp = await ac.get("/api/v1/venues/live")
        assert live_resp.json()["ws_seq"] == 2


@pytest.mark.asyncio
async def test_ws_heartbeat_and_client_ping(
    test_settings: Settings,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
) -> None:
    await db_session.execute(
        update(VenueLiveState).values(
            business_date=frozen_clock.today_local(test_settings.tz),
            raw_occupancy=0,
            kalman_occupancy=0.0,
            kalman_variance_p=test_settings.kalman_p0,
            last_event_ts=None,
            version=0,
        )
    )
    await db_session.flush()

    transport, _cfg = _make_ws_app(
        test_settings,
        db_session,
        frozen_clock,
        heartbeat_seconds=1,
    )

    async with (
        AsyncClient(transport=transport, base_url="http://test") as ac,
        aconnect_ws("http://test/ws/live", ac) as ws,
    ):
        snapshot = await ws.receive_json()
        assert snapshot["type"] == "snapshot"

        # Client ping is accepted cleanly without disconnecting
        await ws.send_json({"type": "ping"})
        # Unknown client messages are ignored without error
        await ws.send_json({"type": "unsupported"})

        heartbeat = await asyncio.wait_for(ws.receive_json(), timeout=2.5)
        assert heartbeat["type"] == "heartbeat"
        assert heartbeat["seq"] == snapshot["seq"]
        assert "server_ts" in heartbeat


def test_broadcaster_drops_stale_out_of_order_versions_per_venue(
    frozen_clock: FrozenClock,
) -> None:
    """C2: Broadcaster enforces per-venue version monotonicity and drops stale deltas."""
    broadcaster = LiveBroadcaster()
    queue = broadcaster.subscribe()
    now = frozen_clock.now_utc()

    snap_v6 = VenueDeltaSnapshot(
        venue_id="demo_doorway",
        is_simulated=False,
        capacity=50,
        raw_occupancy=6,
        kalman_occupancy=5.8,
        kalman_variance_p=1.2,
        last_event_ts=now,
        version=6,
    )
    snap_v5_stale = VenueDeltaSnapshot(
        venue_id="demo_doorway",
        is_simulated=False,
        capacity=50,
        raw_occupancy=5,
        kalman_occupancy=4.9,
        kalman_variance_p=1.25,
        last_event_ts=now - timedelta(seconds=1),
        version=5,
    )
    snap_v7 = VenueDeltaSnapshot(
        venue_id="demo_doorway",
        is_simulated=False,
        capacity=50,
        raw_occupancy=7,
        kalman_occupancy=6.7,
        kalman_variance_p=1.18,
        last_event_ts=now + timedelta(seconds=1),
        version=7,
    )

    msg6 = broadcaster.publish_snapshot(snap_v6, cause="event", server_ts=now)
    assert msg6 is not None
    assert msg6.seq == 1
    assert msg6.version == 6

    # Stale lower version and duplicate equal version are both dropped without bumping seq
    assert broadcaster.publish_snapshot(snap_v5_stale, cause="event", server_ts=now) is None
    assert broadcaster.publish_snapshot(snap_v6, cause="event", server_ts=now) is None
    assert broadcaster.current_seq == 1
    assert broadcaster.last_published_version("demo_doorway") == 6

    # Strictly newer version publishes cleanly with next monotonic seq
    msg7 = broadcaster.publish_snapshot(snap_v7, cause="event", server_ts=now)
    assert msg7 is not None
    assert msg7.seq == 2
    assert msg7.version == 7
    assert queue.qsize() == 2
