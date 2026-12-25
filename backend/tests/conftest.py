"""Pytest fixtures for backend integration and unit tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from alembic import command
from app.core.config import Settings, get_settings
from app.db.session import get_session
from app.main import create_app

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


@pytest_asyncio.fixture
async def client(
    test_settings: Settings, db_session: AsyncSession
) -> AsyncIterator[AsyncClient]:
    """HTTPX AsyncClient bound to the FastAPI app with overridden DB session."""
    app = create_app(test_settings)

    async def _override_get_session() -> AsyncIterator[AsyncSession]:
        yield db_session

    app.dependency_overrides[get_session] = _override_get_session
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as async_client:
        yield async_client
    app.dependency_overrides.clear()
