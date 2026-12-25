"""Public WebSocket endpoint for real-time venue occupancy updates."""

from __future__ import annotations

import asyncio
import json
from typing import Annotated

from fastapi import APIRouter, Depends, WebSocket, WebSocketDisconnect
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import Clock, get_clock
from app.core.config import Settings, get_settings
from app.db.session import get_session
from app.schemas.ws import WsHeartbeatMessage, WsSnapshotMessage
from app.services.broadcaster import LiveBroadcaster, get_broadcaster
from app.services.live_state_service import get_live_venue_items

router = APIRouter(tags=["websocket"])


@router.websocket("/ws/live")
async def ws_live(
    websocket: WebSocket,
    session: Annotated[AsyncSession, Depends(get_session)],
    clock: Annotated[Clock, Depends(get_clock)],
    settings: Annotated[Settings, Depends(get_settings)],
    broadcaster: Annotated[LiveBroadcaster, Depends(get_broadcaster)],
) -> None:
    """Stream initial snapshot, real-time venue deltas, and periodic heartbeats."""
    await websocket.accept()
    queue = broadcaster.subscribe()
    try:
        snapshot_seq = broadcaster.current_seq
        venues = await get_live_venue_items(
            session,
            now_utc=clock.now_utc(),
            analytics_timeout_ms=settings.analytics_timeout_ms,
        )
        snapshot = WsSnapshotMessage(
            seq=snapshot_seq,
            server_ts=clock.now_utc(),
            venues=venues,
        )
        await websocket.send_text(snapshot.model_dump_json())

        async def _sender() -> None:
            while True:
                try:
                    msg_seq, payload = await asyncio.wait_for(
                        queue.get(),
                        timeout=float(settings.ws_heartbeat_seconds),
                    )
                except TimeoutError:
                    heartbeat = WsHeartbeatMessage(
                        seq=broadcaster.current_seq,
                        server_ts=clock.now_utc(),
                    )
                    await websocket.send_text(heartbeat.model_dump_json())
                    continue

                if msg_seq <= snapshot_seq:
                    continue
                await websocket.send_text(payload)

        async def _receiver() -> None:
            while True:
                raw_text = await websocket.receive_text()
                try:
                    data = json.loads(raw_text)
                except json.JSONDecodeError:
                    continue
                if isinstance(data, dict) and data.get("type") == "ping":
                    # Client ping accepted; ignore all other client messages per contract
                    continue

        sender_task = asyncio.create_task(_sender())
        receiver_task = asyncio.create_task(_receiver())
        try:
            done, pending = await asyncio.wait(
                {sender_task, receiver_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for task in done:
                exc = task.exception()
                if exc is not None and not isinstance(exc, WebSocketDisconnect):
                    raise exc
        finally:
            for task in (sender_task, receiver_task):
                if not task.done():
                    task.cancel()
    except WebSocketDisconnect:
        pass
    finally:
        broadcaster.unsubscribe(queue)
