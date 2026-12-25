"""Tests for Milestone 4 analytics plugin interface, lifespan loading, and rollup history."""

from __future__ import annotations

import asyncio
import dataclasses
import sys
import time
import types
import uuid
from collections.abc import AsyncIterator, Iterator, Sequence
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import FrozenClock, get_clock
from app.core.config import Settings, get_settings
from app.db.session import get_session
from app.main import create_app
from app.services.analytics_interface import (
    DEFAULT_FORECAST_HORIZON_BUCKETS,
    Forecaster,
    ForecastPoint,
    RollupRow,
    VenueParams,
    WaitTimeEstimator,
    clear_providers,
    get_forecaster,
    get_rollup_history,
    get_wait_estimator,
    load_provider_from_spec,
    register_provider,
)


@pytest.fixture(autouse=True)
def _reset_analytics_providers() -> Iterator[None]:
    """Ensure global analytics provider registry is clean before and after each test."""
    clear_providers()
    yield
    clear_providers()


class _DummyWaitEstimator:
    """Deterministic wait-time estimator for contract verification."""

    def __init__(self) -> None:
        self.calls: list[tuple[VenueParams, float, float]] = []

    def estimate_wait_minutes(
        self,
        venue: VenueParams,
        lam_per_min: float,
        occupancy: float,
    ) -> float | None:
        self.calls.append((venue, lam_per_min, occupancy))
        return round((occupancy + lam_per_min) / max(1, venue.service_channels_c), 2)


class _DummyForecaster:
    """Deterministic forecaster returning horizon_buckets future ForecastPoints."""

    def __init__(self) -> None:
        self.seen_history_lengths: dict[str, int] = {}

    def forecast(
        self,
        venue: VenueParams,
        history: Sequence[RollupRow],
        horizon_buckets: int,
    ) -> list[ForecastPoint]:
        self.seen_history_lengths[venue.venue_id] = len(history)
        base_ts = (
            history[-1].bucket_start + timedelta(minutes=5)
            if history
            else datetime(2026, 12, 25, 14, 30, 0, tzinfo=UTC)
        )
        return [
            ForecastPoint(
                bucket_start=base_ts + timedelta(minutes=5 * i),
                predicted_occupancy=float(i + 1),
                predicted_wait_minutes=round(0.5 * (i + 1), 2),
            )
            for i in range(min(3, horizon_buckets))
        ]


class _FaultyWaitEstimator:
    """Wait-time estimator that always raises."""

    def estimate_wait_minutes(
        self,
        venue: VenueParams,
        lam_per_min: float,
        occupancy: float,
    ) -> float | None:
        del venue, lam_per_min, occupancy
        raise RuntimeError("M/M/c solver exploded")


class _FaultyForecaster:
    """Forecaster that always raises."""

    def forecast(
        self,
        venue: VenueParams,
        history: Sequence[RollupRow],
        horizon_buckets: int,
    ) -> list[ForecastPoint]:
        del venue, history, horizon_buckets
        raise RuntimeError("Forecast model exploded")


def test_frozen_dataclasses_and_protocols() -> None:
    """Dataclasses are frozen and dummy implementations satisfy Protocols."""
    row = RollupRow(
        venue_id="mess",
        bucket_start=datetime(2026, 12, 25, 14, 0, 0, tzinfo=UTC),
        entries=10,
        exits=4,
        net_delta=6,
        cumulative_occupancy=6,
        arrival_rate_lambda=2.0,
    )
    params = VenueParams(
        venue_id="mess",
        capacity=600,
        service_channels_c=4,
        service_rate_mu_per_min=None,
    )
    point = ForecastPoint(
        bucket_start=datetime(2026, 12, 25, 14, 5, 0, tzinfo=UTC),
        predicted_occupancy=12.5,
        predicted_wait_minutes=1.5,
    )

    with pytest.raises(dataclasses.FrozenInstanceError):
        row.entries = 99  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        params.capacity = 999  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        point.predicted_occupancy = 0.0  # type: ignore[misc]

    assert isinstance(_DummyWaitEstimator(), WaitTimeEstimator)
    assert isinstance(_DummyForecaster(), Forecaster)


@pytest.mark.asyncio
async def test_dummy_provider_populates_live_endpoint_without_router_edits(
    client: AsyncClient,
    hardware_api_key: str,
    frozen_clock: FrozenClock,
) -> None:
    """Registering dummy providers populates est_wait_minutes and forecast in /venues/live."""
    # Ingest one event so demo_doorway has non-zero arrival rate & occupancy
    ts = frozen_clock.now_utc()
    ingest_resp = await client.post(
        "/api/v1/events",
        json={
            "event_id": str(uuid.uuid4()),
            "venue_id": "demo_doorway",
            "device_id": "esp32-door-01",
            "source": "hardware",
            "direction": "IN",
            "event_ts": ts.isoformat(),
        },
        headers={"X-API-Key": hardware_api_key},
    )
    assert ingest_resp.status_code == 202

    wait_est = _DummyWaitEstimator()
    forecaster = _DummyForecaster()
    register_provider(wait=wait_est, forecaster=forecaster)

    resp = await client.get("/api/v1/venues/live")
    assert resp.status_code == 200
    body = resp.json()

    venues_by_id = {v["venue_id"]: v for v in body["venues"]}
    demo = venues_by_id["demo_doorway"]
    analytics = demo["analytics"]

    assert analytics["est_wait_minutes"] is not None
    assert analytics["est_wait_minutes"] > 0.0
    assert isinstance(analytics["forecast"], list)
    assert len(analytics["forecast"]) == 3
    first_pt = analytics["forecast"][0]
    assert set(first_pt.keys()) == {
        "bucket_start",
        "predicted_occupancy",
        "predicted_wait_minutes",
    }
    assert first_pt["predicted_occupancy"] == 1.0
    assert first_pt["predicted_wait_minutes"] == 0.5
    # 24h window with 5-minute gap-filled buckets == 288 buckets
    assert forecaster.seen_history_lengths["demo_doorway"] == 288
    assert DEFAULT_FORECAST_HORIZON_BUCKETS == 12


@pytest.mark.asyncio
async def test_faulty_providers_degrade_cleanly_to_null(
    client: AsyncClient,
) -> None:
    """Exceptions in wait or forecast providers degrade to null without 500s."""
    # 1. Both providers fail -> both fields null, HTTP 200
    register_provider(wait=_FaultyWaitEstimator(), forecaster=_FaultyForecaster())
    resp = await client.get("/api/v1/venues/live")
    assert resp.status_code == 200
    for venue in resp.json()["venues"]:
        assert venue["analytics"]["est_wait_minutes"] is None
        assert venue["analytics"]["forecast"] is None

    # 2. Only wait estimator fails -> est_wait_minutes is None, forecast still populated
    clear_providers()
    register_provider(wait=_FaultyWaitEstimator(), forecaster=_DummyForecaster())
    resp_partial_1 = await client.get("/api/v1/venues/live")
    assert resp_partial_1.status_code == 200
    for venue in resp_partial_1.json()["venues"]:
        assert venue["analytics"]["est_wait_minutes"] is None
        assert isinstance(venue["analytics"]["forecast"], list)
        assert len(venue["analytics"]["forecast"]) == 3

    # 3. Only forecaster fails -> est_wait_minutes still populated, forecast is None
    clear_providers()
    register_provider(wait=_DummyWaitEstimator(), forecaster=_FaultyForecaster())
    resp_partial_2 = await client.get("/api/v1/venues/live")
    assert resp_partial_2.status_code == 200
    for venue in resp_partial_2.json()["venues"]:
        assert venue["analytics"]["est_wait_minutes"] is not None
        assert venue["analytics"]["forecast"] is None


@pytest.mark.asyncio
async def test_lifespan_loads_analytics_provider_from_settings(
    test_settings: Settings,
    frozen_clock: FrozenClock,
) -> None:
    """ANALYTICS_PROVIDER='pkg.module:register' is invoked during FastAPI lifespan startup."""
    module_name = "_tmp_test_analytics_plugin"
    fake_mod = types.ModuleType(module_name)

    def _register() -> None:
        register_provider(wait=_DummyWaitEstimator(), forecaster=_DummyForecaster())

    fake_mod.register = _register  # type: ignore[attr-defined]
    sys.modules[module_name] = fake_mod
    try:
        cfg = test_settings.model_copy(
            update={"analytics_provider": f"{module_name}:register"}
        )
        app = create_app(cfg, clock=frozen_clock)
        async with app.router.lifespan_context(app):
            assert isinstance(get_wait_estimator(), _DummyWaitEstimator)
            assert isinstance(get_forecaster(), _DummyForecaster)
    finally:
        sys.modules.pop(module_name, None)


@pytest.mark.asyncio
async def test_lifespan_survives_invalid_analytics_provider_spec(
    test_settings: Settings,
    frozen_clock: FrozenClock,
) -> None:
    """Invalid ANALYTICS_PROVIDER logs an error and does not prevent app startup."""
    cfg = test_settings.model_copy(
        update={"analytics_provider": "nonexistent.module.path:register"}
    )
    app = create_app(cfg, clock=frozen_clock)
    async with app.router.lifespan_context(app):
        assert get_wait_estimator() is None
        assert get_forecaster() is None


def test_load_provider_from_spec_validation() -> None:
    """load_provider_from_spec validates empty, malformed, and non-callable specs."""
    assert load_provider_from_spec("") is False
    assert load_provider_from_spec("   ") is False

    with pytest.raises(ValueError, match="expected 'pkg.module:callable'"):
        load_provider_from_spec("missing_colon_spec")

    with pytest.raises(ValueError, match="expected 'pkg.module:callable'"):
        load_provider_from_spec("pkg.module:")

    module_name = "_tmp_test_non_callable_plugin"
    fake_mod = types.ModuleType(module_name)
    fake_mod.NOT_CALLABLE = 123  # type: ignore[attr-defined]
    sys.modules[module_name] = fake_mod
    try:
        with pytest.raises(TypeError, match="not callable"):
            load_provider_from_spec(f"{module_name}:NOT_CALLABLE")
    finally:
        sys.modules.pop(module_name, None)


@pytest.mark.asyncio
async def test_get_rollup_history_fill_gaps_and_cumulative_occupancy(
    client: AsyncClient,
    db_session: AsyncSession,
    simulator_api_key: str,
) -> None:
    """get_rollup_history(fill_gaps=True) returns gap-free 5-min RollupRows with cumsum."""
    # Bucket 14:00: +2 IN, -0 OUT -> net_delta=+2, cumsum=2
    # Bucket 14:05: empty (gap)  -> net_delta=0,  cumsum=2
    # Bucket 14:10: +1 IN, -2 OUT -> net_delta=-1, cumsum=1
    # Bucket 14:15: empty (gap)  -> net_delta=0,  cumsum=1
    events = [
        ("IN", datetime(2026, 12, 25, 14, 1, 0, tzinfo=UTC)),
        ("IN", datetime(2026, 12, 25, 14, 2, 0, tzinfo=UTC)),
        ("IN", datetime(2026, 12, 25, 14, 11, 0, tzinfo=UTC)),
        ("OUT", datetime(2026, 12, 25, 14, 12, 0, tzinfo=UTC)),
        ("OUT", datetime(2026, 12, 25, 14, 13, 0, tzinfo=UTC)),
    ]
    for direction, ts in events:
        resp = await client.post(
            "/api/v1/events",
            json={
                "event_id": str(uuid.uuid4()),
                "venue_id": "mess",
                "device_id": "sim-mess",
                "source": "simulator",
                "direction": direction,
                "event_ts": ts.isoformat(),
            },
            headers={"X-API-Key": simulator_api_key},
        )
        assert resp.status_code == 202

    start = datetime(2026, 12, 25, 14, 0, 0, tzinfo=UTC)
    end = datetime(2026, 12, 25, 14, 20, 0, tzinfo=UTC)

    filled = await get_rollup_history(db_session, "mess", start, end, fill_gaps=True)
    assert len(filled) == 4
    assert [r.bucket_start for r in filled] == [
        datetime(2026, 12, 25, 14, 0, 0, tzinfo=UTC),
        datetime(2026, 12, 25, 14, 5, 0, tzinfo=UTC),
        datetime(2026, 12, 25, 14, 10, 0, tzinfo=UTC),
        datetime(2026, 12, 25, 14, 15, 0, tzinfo=UTC),
    ]
    assert [r.net_delta for r in filled] == [2, 0, -1, 0]
    assert [r.cumulative_occupancy for r in filled] == [2, 2, 1, 1]
    assert [r.entries for r in filled] == [2, 0, 1, 0]
    assert [r.exits for r in filled] == [0, 0, 2, 0]
    assert filled[0].arrival_rate_lambda == pytest.approx(0.4)
    assert filled[1].arrival_rate_lambda == pytest.approx(0.0)
    assert filled[2].arrival_rate_lambda == pytest.approx(0.2)

    sparse = await get_rollup_history(db_session, "mess", start, end, fill_gaps=False)
    assert len(sparse) == 2
    assert [r.net_delta for r in sparse] == [2, -1]
    assert [r.cumulative_occupancy for r in sparse] == [2, 1]

    # Edge cases: empty range and naive datetimes
    assert await get_rollup_history(db_session, "mess", end, start) == []
    with pytest.raises(ValueError, match="timezone-aware"):
        await get_rollup_history(
            db_session,
            "mess",
            datetime(2026, 12, 25, 14, 0, 0),
            end,
        )
    with pytest.raises(ValueError, match="timezone-aware"):
        await get_rollup_history(
            db_session,
            "mess",
            start,
            datetime(2026, 12, 25, 14, 20, 0),
        )


@pytest.mark.asyncio
async def test_slow_blocking_analytics_provider_times_out_without_blocking_event_loop(
    test_settings: Settings,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
) -> None:
    """C3: Slow CPU/blocking providers run in threads, time out cleanly, and don't freeze loop."""

    class _SlowWaitEstimator:
        def estimate_wait_minutes(
            self, venue: VenueParams, lam_per_min: float, occupancy: float
        ) -> float | None:
            del venue, lam_per_min, occupancy
            time.sleep(0.35)
            return 99.0

    class _SlowForecaster:
        def forecast(
            self, venue: VenueParams, history: Sequence[RollupRow], horizon_buckets: int
        ) -> list[ForecastPoint]:
            del venue, history, horizon_buckets
            time.sleep(0.35)
            return []

    register_provider(wait=_SlowWaitEstimator(), forecaster=_SlowForecaster())

    tight_settings = test_settings.model_copy(update={"analytics_timeout_ms": 60})
    app = create_app(tight_settings, clock=frozen_clock)

    async def _override_session() -> AsyncIterator[AsyncSession]:
        yield db_session

    app.dependency_overrides[get_session] = _override_session
    app.dependency_overrides[get_clock] = lambda: frozen_clock
    app.dependency_overrides[get_settings] = lambda: tight_settings

    # Verify the asyncio event loop keeps ticking smoothly while slow providers run in threads
    ticks = 0
    stop_ticking = asyncio.Event()

    async def _ticker() -> None:
        nonlocal ticks
        while not stop_ticking.is_set():
            ticks += 1
            await asyncio.sleep(0.01)

    ticker_task = asyncio.create_task(_ticker())
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            t0 = time.perf_counter()
            resp = await ac.get("/api/v1/venues/live")
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
    finally:
        stop_ticking.set()
        await ticker_task
        app.dependency_overrides.clear()

    assert resp.status_code == 200
    for venue in resp.json()["venues"]:
        assert venue["analytics"]["est_wait_minutes"] is None
        assert venue["analytics"]["forecast"] is None
    # Concurrent across all 5 venues: finishes well below 5 * 350ms and loop kept ticking
    assert elapsed_ms < 500.0
    assert ticks >= 2


@pytest.mark.asyncio
async def test_analytics_provider_outputs_cached_per_5min_bucket_and_invalidated_on_reregister(
    client: AsyncClient,
    frozen_clock: FrozenClock,
) -> None:
    """C3: Provider outputs cache per (venue_id, 5min_bucket) and clear on re-registration."""
    wait_est = _DummyWaitEstimator()
    forecaster = _DummyForecaster()
    forecast_call_count = 0
    orig_forecast = forecaster.forecast

    def _counting_forecast(
        venue: VenueParams, history: Sequence[RollupRow], horizon_buckets: int
    ) -> list[ForecastPoint]:
        nonlocal forecast_call_count
        forecast_call_count += 1
        return orig_forecast(venue, history, horizon_buckets)

    forecaster.forecast = _counting_forecast  # type: ignore[method-assign]
    register_provider(wait=wait_est, forecaster=forecaster)

    # First call populates cache for all 5 venues
    r1 = await client.get("/api/v1/venues/live")
    assert r1.status_code == 200
    assert len(wait_est.calls) == 5
    assert forecast_call_count == 5

    # Second call in the same 5-minute bucket hits cache (zero extra provider invocations)
    frozen_clock.set(frozen_clock.now_utc() + timedelta(minutes=2))
    r2 = await client.get("/api/v1/venues/live")
    assert r2.status_code == 200
    assert len(wait_est.calls) == 5
    assert forecast_call_count == 5

    # Advancing into the next 5-minute bucket recomputes for all 5 venues
    frozen_clock.set(frozen_clock.now_utc() + timedelta(minutes=5))
    r3 = await client.get("/api/v1/venues/live")
    assert r3.status_code == 200
    assert len(wait_est.calls) == 10
    assert forecast_call_count == 10

    # Re-registering providers invalidates the cache immediately even within the same bucket
    wait_est_2 = _DummyWaitEstimator()
    register_provider(wait=wait_est_2, forecaster=forecaster)
    r4 = await client.get("/api/v1/venues/live")
    assert r4.status_code == 200
    assert len(wait_est_2.calls) == 5
    assert forecast_call_count == 15
