"""Single and batch crossing-event ingestion endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import Clock, get_clock
from app.core.config import Settings, get_settings
from app.core.security import require_api_client
from app.db.session import get_session
from app.models.api_client import ApiClient
from app.schemas.ingest import (
    BatchEventRequest,
    BatchEventResponse,
    SingleEventRequest,
    SingleEventResponse,
)
from app.services import ingestion_service
from app.services.broadcaster import LiveBroadcaster, get_broadcaster

router = APIRouter(prefix="/api/v1", tags=["ingestion"])


@router.post(
    "/events",
    response_model=SingleEventResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_single_event(
    payload: SingleEventRequest,
    response: Response,
    client: Annotated[ApiClient, Depends(require_api_client)],
    session: Annotated[AsyncSession, Depends(get_session)],
    clock: Annotated[Clock, Depends(get_clock)],
    settings: Annotated[Settings, Depends(get_settings)],
    broadcaster: Annotated[LiveBroadcaster, Depends(get_broadcaster)],
    x_request_id: Annotated[str | None, Header(alias="X-Request-ID")] = None,
) -> SingleEventResponse:
    """Ingest a single crossing event (202 Accepted on new event, 200 OK on duplicate)."""
    outcome = await ingestion_service.ingest_single_event(
        session,
        client=client,
        payload=payload,
        clock=clock,
        settings=settings,
        request_id=x_request_id,
    )
    if outcome.delta_snapshots:
        server_ts = clock.now_utc()
        for snapshot, delta_cause in outcome.delta_snapshots:
            broadcaster.publish_snapshot(
                snapshot,
                cause=delta_cause,
                server_ts=server_ts,
                request_id=None if delta_cause == "midnight_reset" else x_request_id,
            )
    response.status_code = (
        status.HTTP_200_OK if outcome.is_duplicate else status.HTTP_202_ACCEPTED
    )
    return outcome.response


@router.post(
    "/events/batch",
    response_model=BatchEventResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_batch_events(
    payload: BatchEventRequest,
    client: Annotated[ApiClient, Depends(require_api_client)],
    session: Annotated[AsyncSession, Depends(get_session)],
    clock: Annotated[Clock, Depends(get_clock)],
    settings: Annotated[Settings, Depends(get_settings)],
    broadcaster: Annotated[LiveBroadcaster, Depends(get_broadcaster)],
    x_request_id: Annotated[str | None, Header(alias="X-Request-ID")] = None,
) -> BatchEventResponse:
    """Ingest a batch of up to max_batch_size (500) crossing events with partial success."""
    if len(payload.events) > settings.max_batch_size:
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail=(
                f"Batch contains {len(payload.events)} events, "
                f"exceeding maximum of {settings.max_batch_size}"
            ),
        )

    outcome = await ingestion_service.ingest_batch_events(
        session,
        client=client,
        payload=payload,
        clock=clock,
        settings=settings,
        request_id=x_request_id,
    )
    if outcome.delta_snapshots:
        server_ts = clock.now_utc()
        for snapshot, delta_cause in outcome.delta_snapshots:
            broadcaster.publish_snapshot(
                snapshot,
                cause=delta_cause,
                server_ts=server_ts,
                request_id=None if delta_cause == "midnight_reset" else x_request_id,
            )
    return outcome.response
