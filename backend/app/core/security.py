"""SHA-256 API key authentication and authorization helpers."""

from __future__ import annotations

import hashlib
import secrets
from datetime import UTC, timedelta
from typing import Annotated

from fastapi import Depends, Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import Clock, get_clock
from app.db.session import get_session
from app.models.api_client import ApiClient
from app.models.venue import Venue
from app.repositories import api_client_repo

LAST_USED_THROTTLE_INTERVAL = timedelta(seconds=60)


def hash_api_key(plaintext_key: str) -> str:
    """Return the lowercase 64-character SHA-256 hex digest of an API key."""
    return hashlib.sha256(plaintext_key.encode("utf-8")).hexdigest()


def generate_api_key(prefix: str = "vsc") -> str:
    """Generate a high-entropy plaintext API key."""
    return f"{prefix}_{secrets.token_urlsafe(32)}"


async def require_api_client(
    session: Annotated[AsyncSession, Depends(get_session)],
    clock: Annotated[Clock, Depends(get_clock)],
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> ApiClient:
    """Authenticate an ingestion caller via the X-API-Key header.

    Raises 401 if the header is missing, unknown, or bound to an inactive key.
    """
    if not x_api_key or not x_api_key.strip():
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-API-Key header",
        )

    key_hash = hash_api_key(x_api_key)
    client = await api_client_repo.get_by_key_hash(session, key_hash)
    if client is None or not client.is_active:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or inactive API key",
        )

    now_utc = clock.now_utc()
    if (
        client.last_used_at is None
        or (now_utc - client.last_used_at.astimezone(UTC)) >= LAST_USED_THROTTLE_INTERVAL
    ):
        await api_client_repo.touch_last_used(
            session,
            client.id,
            now_utc,
            min_interval=LAST_USED_THROTTLE_INTERVAL,
        )
    return client


def authorize_envelope(client: ApiClient, *, source: str, device_id: str) -> None:
    """Verify that the API key permits the declared source and device_id.

    Raises 403 Forbidden on mismatch.
    """
    if client.source != source:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="API key source does not match request source",
        )
    if client.device_id is not None and client.device_id != device_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="API key is not permitted for this device_id",
        )


def is_venue_permitted(client: ApiClient, venue: Venue) -> bool:
    """Return True if the authenticated API client may post events for `venue`."""
    if client.source == "hardware":
        # Hardware keys are strictly bound to their assigned venue.
        return client.venue_id is not None and venue.id == client.venue_id

    if client.source == "simulator":
        if not venue.is_simulated:
            return False
        return client.venue_id is None or venue.id == client.venue_id

    return False


def authorize_venue(client: ApiClient, venue: Venue) -> None:
    """Enforce venue-level permission for the authenticated API client."""
    if not is_venue_permitted(client, venue):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="API key is not permitted for this venue_id",
        )
