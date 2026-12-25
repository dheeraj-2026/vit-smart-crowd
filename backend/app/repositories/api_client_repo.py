"""Repository helpers for API client authentication records."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.api_client import ApiClient


async def get_by_key_hash(session: AsyncSession, key_hash: str) -> ApiClient | None:
    """Look up an API client by its SHA-256 hex digest."""
    stmt = select(ApiClient).where(ApiClient.key_hash == key_hash)
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def touch_last_used(
    session: AsyncSession, client_id: uuid.UUID, used_at: datetime
) -> None:
    """Record the latest authentication timestamp for an API client."""
    stmt = (
        update(ApiClient)
        .where(ApiClient.id == client_id)
        .values(last_used_at=used_at)
    )
    await session.execute(stmt)


async def create_api_client(
    session: AsyncSession,
    *,
    key_hash: str,
    source: str,
    device_id: str | None = None,
    venue_id: str | None = None,
    is_active: bool = True,
) -> ApiClient:
    """Persist a new hashed API client record."""
    client = ApiClient(
        key_hash=key_hash,
        source=source,
        device_id=device_id,
        venue_id=venue_id,
        is_active=is_active,
    )
    session.add(client)
    await session.flush()
    return client
