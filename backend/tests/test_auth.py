"""Authentication and authorization tests for X-API-Key ingestion endpoints."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock
from app.core.security import hash_api_key
from app.models.api_client import ApiClient


def _event_payload(
    *,
    venue_id: str = "demo_doorway",
    device_id: str = "esp32-door-01",
    source: str = "hardware",
    event_ts: datetime,
) -> dict[str, object]:
    return {
        "event_id": str(uuid.uuid4()),
        "venue_id": venue_id,
        "device_id": device_id,
        "source": source,
        "direction": "IN",
        "event_ts": event_ts.isoformat(),
    }


@pytest.mark.asyncio
async def test_missing_api_key_returns_401(
    client: AsyncClient, frozen_clock: FrozenClock
) -> None:
    resp = await client.post(
        "/api/v1/events",
        json=_event_payload(event_ts=frozen_clock.now_utc()),
    )
    assert resp.status_code == 401


@pytest.mark.asyncio
async def test_invalid_api_key_returns_401(
    client: AsyncClient, frozen_clock: FrozenClock
) -> None:
    resp = await client.post(
        "/api/v1/events",
        headers={"X-API-Key": "completely_unknown_key"},
        json=_event_payload(event_ts=frozen_clock.now_utc()),
    )
    assert resp.status_code == 401


@pytest.mark.asyncio
async def test_inactive_api_key_returns_401(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    inactive_api_key: str,
) -> None:
    resp = await client.post(
        "/api/v1/events",
        headers={"X-API-Key": inactive_api_key},
        json=_event_payload(device_id="esp32-door-99", event_ts=frozen_clock.now_utc()),
    )
    assert resp.status_code == 401


@pytest.mark.asyncio
async def test_plaintext_key_is_never_stored_only_sha256_hash(
    db_session: AsyncSession, hardware_api_key: str
) -> None:
    expected_hash = hash_api_key(hardware_api_key)
    assert len(expected_hash) == 64
    assert expected_hash != hardware_api_key

    rows = (await db_session.execute(select(ApiClient))).scalars().all()
    assert any(row.key_hash == expected_hash for row in rows)
    assert all(row.key_hash != hardware_api_key for row in rows)


@pytest.mark.asyncio
async def test_hardware_key_source_device_and_venue_enforcement(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    hardware_api_key: str,
    db_session: AsyncSession,
) -> None:
    now = frozen_clock.now_utc()
    headers = {"X-API-Key": hardware_api_key}

    # Wrong source -> 403
    resp_source = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(source="simulator", event_ts=now),
    )
    assert resp_source.status_code == 403

    # Wrong device_id -> 403
    resp_device = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(device_id="esp32-door-02", event_ts=now),
    )
    assert resp_device.status_code == 403

    # Wrong venue_id (valid venue, but hardware key is bound strictly to demo_doorway) -> 403
    resp_venue = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(venue_id="mess", event_ts=now),
    )
    assert resp_venue.status_code == 403

    # Matching source, device_id, venue_id -> 202 and updates last_used_at
    resp_ok = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(event_ts=now),
    )
    assert resp_ok.status_code == 202

    api_client = (
        await db_session.execute(
            select(ApiClient).where(ApiClient.key_hash == hash_api_key(hardware_api_key))
        )
    ).scalar_one()
    assert api_client.last_used_at == now


@pytest.mark.asyncio
async def test_simulator_key_allows_simulated_venues_and_blocks_hardware_venue(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    simulator_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    headers = {"X-API-Key": simulator_api_key}

    # Simulator key cannot post to hardware venue demo_doorway -> 403
    resp_hw_venue = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(
            venue_id="demo_doorway",
            device_id="sim-demo",
            source="simulator",
            event_ts=now,
        ),
    )
    assert resp_hw_venue.status_code == 403

    # Simulator key cannot claim source="hardware" -> 403
    resp_wrong_source = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(
            venue_id="mess",
            device_id="sim-mess",
            source="hardware",
            event_ts=now,
        ),
    )
    assert resp_wrong_source.status_code == 403

    # Simulator key can post to all simulated venues -> 202
    for venue_id in ("mess", "gym", "foodys", "academic_block"):
        resp = await client.post(
            "/api/v1/events",
            headers=headers,
            json=_event_payload(
                venue_id=venue_id,
                device_id=f"sim-{venue_id.replace('_', '-')}",
                source="simulator",
                event_ts=now,
            ),
        )
        assert resp.status_code == 202


@pytest.mark.asyncio
async def test_last_used_at_update_is_throttled_for_60_seconds(
    client: AsyncClient,
    frozen_clock: FrozenClock,
    simulator_api_key: str,
    db_session: AsyncSession,
) -> None:
    """M1: Repeated requests within 60s skip touching last_used_at to avoid row-lock contention."""
    t0 = frozen_clock.now_utc()
    headers = {"X-API-Key": simulator_api_key}

    r1 = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(venue_id="mess", device_id="sim-mess", source="simulator", event_ts=t0),
    )
    assert r1.status_code == 202

    api_client = (
        await db_session.execute(
            select(ApiClient).where(ApiClient.key_hash == hash_api_key(simulator_api_key))
        )
    ).scalar_one()
    assert api_client.last_used_at == t0

    # 30s later: within throttle window -> last_used_at stays at t0
    t1 = t0 + timedelta(seconds=30)
    frozen_clock.set(t1)
    r2 = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(venue_id="gym", device_id="sim-gym", source="simulator", event_ts=t1),
    )
    assert r2.status_code == 202
    await db_session.refresh(api_client)
    assert api_client.last_used_at == t0

    # 61s after t0: past throttle window -> last_used_at updates to t2
    t2 = t0 + timedelta(seconds=61)
    frozen_clock.set(t2)
    r3 = await client.post(
        "/api/v1/events",
        headers=headers,
        json=_event_payload(
            venue_id="foodys", device_id="sim-foodys", source="simulator", event_ts=t2
        ),
    )
    assert r3.status_code == 202
    await db_session.refresh(api_client)
    assert api_client.last_used_at == t2
