"""Unit and integration tests for the 1D Kalman filter."""

from __future__ import annotations

import math
import uuid
from datetime import timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock
from app.core.config import Settings
from app.models.live_state import VenueLiveState
from app.services.kalman import KalmanFilter1D, KalmanState, kalman_step


def test_kalman_step_matches_exact_1d_equations() -> None:
    q = 0.5
    r = 2.0
    initial = KalmanState(estimate=0.0, variance=4.0)

    updated = kalman_step(initial, measurement=1.0, q=q, r=r)

    p_prior = 4.0 + q  # 4.5
    gain = p_prior / (p_prior + r)  # 4.5 / 6.5
    expected_x = 0.0 + gain * (1.0 - 0.0)
    expected_p = (1.0 - gain) * p_prior

    assert math.isclose(updated.estimate, expected_x, rel_tol=1e-12)
    assert math.isclose(updated.variance, expected_p, rel_tol=1e-12)
    assert updated.variance > 0.0


def test_kalman_clamps_negative_measurements_at_zero() -> None:
    kf = KalmanFilter1D(q=0.5, r=2.0, late_r_multiplier=4.0)
    state = KalmanState(estimate=0.2, variance=4.0)

    updated = kf.update(state, measurement=-5.0)

    assert updated.estimate == 0.0
    assert updated.variance > 0.0


def test_kalman_variance_converges_to_steady_state_riccati() -> None:
    q = 0.5
    r = 2.0
    kf = KalmanFilter1D(q=q, r=r)
    state = KalmanState(estimate=0.0, variance=4.0)

    for _ in range(100):
        state = kf.update(state, measurement=10.0)

    # Steady-state posterior variance P* = (-Q + sqrt(Q^2 + 4*Q*R)) / 2
    expected_p_star = (-q + math.sqrt(q * q + 4.0 * q * r)) / 2.0
    assert math.isclose(state.variance, expected_p_star, rel_tol=1e-6)
    assert math.isclose(state.estimate, 10.0, rel_tol=1e-4)


def test_kalman_late_update_uses_higher_measurement_noise_without_rewinding() -> None:
    kf = KalmanFilter1D(q=0.5, r=2.0, late_r_multiplier=4.0)
    assert math.isclose(kf.late_r, 8.0)

    base = KalmanState(estimate=10.0, variance=1.5)
    in_order = kf.update(base, measurement=14.0)
    late = kf.update_late(base, measurement=14.0)

    # Late update has smaller gain -> moves estimate less aggressively than in-order update
    assert 10.0 < late.estimate < in_order.estimate < 14.0
    # Late update retains higher posterior uncertainty
    assert late.variance > in_order.variance > 0.0


def test_kalman_parameter_validation() -> None:
    with pytest.raises(ValueError, match="q"):
        KalmanFilter1D(q=0.0, r=2.0)
    with pytest.raises(ValueError, match="r"):
        KalmanFilter1D(q=0.5, r=-1.0)
    with pytest.raises(ValueError, match="late_r_multiplier"):
        KalmanFilter1D(q=0.5, r=2.0, late_r_multiplier=0.5)
    with pytest.raises(ValueError, match="variance"):
        kalman_step(KalmanState(estimate=0.0, variance=0.0), 1.0, q=0.5, r=2.0)


@pytest.mark.asyncio
async def test_kalman_wired_into_single_and_late_batch_ingestion(
    client: AsyncClient,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
    test_settings: Settings,
    hardware_api_key: str,
) -> None:
    now = frozen_clock.now_utc()
    headers = {"X-API-Key": hardware_api_key}
    kf = KalmanFilter1D(
        q=test_settings.kalman_q,
        r=test_settings.kalman_r,
        late_r_multiplier=test_settings.kalman_late_r_multiplier,
    )

    # 1. In-order IN event
    t1 = now - timedelta(minutes=2)
    r1 = await client.post(
        "/api/v1/events",
        headers=headers,
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": t1.isoformat(),
        },
    )
    assert r1.status_code == 202

    expected = kf.update(KalmanState(0.0, test_settings.kalman_p0), 1.0)
    state = (
        await db_session.execute(
            select(VenueLiveState).where(VenueLiveState.venue_id == "demo_doorway")
        )
    ).scalar_one()
    assert state.raw_occupancy == 1
    assert math.isclose(state.kalman_occupancy, expected.estimate, rel_tol=1e-9)
    assert math.isclose(state.kalman_variance_p, expected.variance, rel_tol=1e-9)

    # 2. Batch with 2 late same-day IN events -> single post-batch late correction
    r2 = await client.post(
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
                    "event_ts": (now - timedelta(minutes=10)).isoformat(),
                    "buffered": True,
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "venue_id": "demo_doorway",
                    "device_id": "esp32-door-01",
                    "source": "hardware",
                    "direction": "IN",
                    "event_ts": (now - timedelta(minutes=8)).isoformat(),
                    "buffered": True,
                },
            ],
        },
    )
    assert r2.status_code == 202
    assert r2.json()["late"] == 2

    expected_after_late = kf.update_late(expected, 3.0)
    await db_session.refresh(state)
    assert state.raw_occupancy == 3
    assert math.isclose(state.kalman_occupancy, expected_after_late.estimate, rel_tol=1e-9)
    assert math.isclose(state.kalman_variance_p, expected_after_late.variance, rel_tol=1e-9)
