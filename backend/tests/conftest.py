"""Pytest fixtures for backend integration and unit tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
import pytest_asyncio
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from alembic import command
from app.core.clock import FrozenClock, get_clock
from app.core.config import Settings, get_settings
from app.core.security import hash_api_key
from app.db.session import get_session
from app.main import create_app
from app.models.live_state import VenueLiveState
from app.repositories.api_client_repo import create_api_client

BACKEND_ROOT = Path(__file__).resolve().parent.parent


def _alembic_config(db_url: str) -> Config:
    cfg = Config(str(BACKEND_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(BACKEND_ROOT / "alembic"))
    cfg.set_main_option("sqlalchemy.url", db_url)
    return cfg


@pytest.fixture(scope="session")
def test_settings() -> Settings:
    """Settings configured to point at the test database."""
    base = get_settings()
    return base.model_copy(update={"database_url": base.test_database_url})


@pytest_asyncio.fixture(scope="session", autouse=True)
async def apply_test_migrations(test_settings: Settings) -> AsyncIterator[None]:
    """Ensure the test database is migrated to head before tests run."""
    cfg = _alembic_config(test_settings.database_url)
    # Run Alembic in a worker thread since alembic/env.py calls asyncio.run()
    import asyncio

    await asyncio.to_thread(command.upgrade, cfg, "head")
    yield


@pytest_asyncio.fixture(scope="session")
async def db_engine(test_settings: Settings) -> AsyncIterator[AsyncEngine]:
    """Session-scoped async SQLAlchemy engine for the test database."""
    engine = create_async_engine(test_settings.database_url, pool_pre_ping=True)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def db_session(db_engine: AsyncEngine) -> AsyncIterator[AsyncSession]:
    """Per-test AsyncSession wrapped in a rolled-back outer transaction."""
    async with db_engine.connect() as conn:
        transaction = await conn.begin()
        session = AsyncSession(
            bind=conn,
            expire_on_commit=False,
            autoflush=False,
            join_transaction_mode="create_savepoint",
        )
        try:
            yield session
        finally:
            await session.close()
            await transaction.rollback()


@pytest.fixture
def frozen_clock() -> FrozenClock:
    """Deterministic UTC clock (2026-12-25 14:30:00Z == 20:00:00+05:30 IST)."""
    return FrozenClock(datetime(2026, 12, 25, 14, 30, 0, tzinfo=UTC))


@pytest_asyncio.fixture
async def client(
    test_settings: Settings,
    db_session: AsyncSession,
    frozen_clock: FrozenClock,
) -> AsyncIterator[AsyncClient]:
    """HTTPX AsyncClient bound to the FastAPI app with overridden DB, clock, and settings."""
    # Align seeded live_state business_date with the frozen clock's local business date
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

    app = create_app(test_settings)

    async def _override_get_session() -> AsyncIterator[AsyncSession]:
        yield db_session

    app.dependency_overrides[get_session] = _override_get_session
    app.dependency_overrides[get_clock] = lambda: frozen_clock
    app.dependency_overrides[get_settings] = lambda: test_settings
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as async_client:
        yield async_client
    app.dependency_overrides.clear()


@pytest_asyncio.fixture
async def hardware_api_key(db_session: AsyncSession) -> str:
    """Provision an active hardware API key bound to esp32-door-01 / demo_doorway."""
    raw_key = "hw_test_secret_esp32_door_01"
    await create_api_client(
        db_session,
        key_hash=hash_api_key(raw_key),
        source="hardware",
        device_id="esp32-door-01",
        venue_id="demo_doorway",
        is_active=True,
    )
    return raw_key


@pytest_asyncio.fixture
async def simulator_api_key(db_session: AsyncSession) -> str:
    """Provision an active simulator API key permitted for any simulated venue."""
    raw_key = "sim_test_secret_all_simulated"
    await create_api_client(
        db_session,
        key_hash=hash_api_key(raw_key),
        source="simulator",
        device_id=None,
        venue_id=None,
        is_active=True,
    )
    return raw_key


@pytest_asyncio.fixture
async def inactive_api_key(db_session: AsyncSession) -> str:
    """Provision an inactive hardware API key for 401 testing."""
    raw_key = "hw_test_secret_inactive"
    await create_api_client(
        db_session,
        key_hash=hash_api_key(raw_key),
        source="hardware",
        device_id="esp32-door-99",
        venue_id="demo_doorway",
        is_active=False,
    )
    return raw_key
