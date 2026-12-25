"""In-process asyncio WebSocket broadcaster with monotonic global sequence numbers."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection
from datetime import UTC, datetime

from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import HTTPConnection

from app.models.live_state import VenueLiveState
from app.models.venue import Venue
from app.repositories import live_state_repo
from app.schemas.ws import WsDeltaCause, WsDeltaMessage
from app.services.live_state_service import compute_display_metrics

logger = logging.getLogger(__name__)

DEFAULT_SUBSCRIBER_QUEUE_SIZE = 256


class LiveBroadcaster:
    """In-process fan-out hub for real-time venue occupancy deltas."""

    def __init__(self, *, max_queue_size: int = DEFAULT_SUBSCRIBER_QUEUE_SIZE) -> None:
        self._seq: int = 0
        self._max_queue_size = max_queue_size
        self._subscribers: set[asyncio.Queue[tuple[int, str]]] = set()

    @property
    def current_seq(self) -> int:
        """Return the latest global delta sequence number."""
        return self._seq

    @property
    def subscriber_count(self) -> int:
        """Return the number of currently connected WebSocket subscribers."""
        return len(self._subscribers)

    def subscribe(self) -> asyncio.Queue[tuple[int, str]]:
        """Register a new subscriber and return its bounded (seq, json_payload) queue."""
        queue: asyncio.Queue[tuple[int, str]] = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[tuple[int, str]]) -> None:
        """Remove a subscriber queue."""
        self._subscribers.discard(queue)

    def publish_venue_delta(
        self,
        *,
        venue: Venue,
        state: VenueLiveState,
        cause: WsDeltaCause,
        server_ts: datetime,
        request_id: str | None = None,
    ) -> WsDeltaMessage:
        """Increment global seq and fan out a delta message to all connected subscribers."""
        self._seq += 1
        seq = self._seq
        occupancy_display, utilization, venue_status = compute_display_metrics(
            float(state.kalman_occupancy),
            venue.capacity,
        )
        message = WsDeltaMessage(
            seq=seq,
            server_ts=server_ts.astimezone(UTC),
            cause=cause,
            request_id=request_id,
            venue_id=venue.id,
            is_simulated=venue.is_simulated,
            raw_occupancy=state.raw_occupancy,
            kalman_occupancy=float(state.kalman_occupancy),
            kalman_variance_p=float(state.kalman_variance_p),
            occupancy_display=occupancy_display,
            utilization=utilization,
            status=venue_status,
            last_event_ts=state.last_event_ts,
        )
        payload = message.model_dump_json()

        for queue in list(self._subscribers):
            try:
                queue.put_nowait((seq, payload))
            except asyncio.QueueFull:
                # Evict oldest unread frame so slow consumers never block ingestion
                try:
                    queue.get_nowait()
                    queue.put_nowait((seq, payload))
                except (asyncio.QueueEmpty, asyncio.QueueFull):
                    logger.warning("Dropping WS delta seq=%d for saturated subscriber", seq)

        return message

    async def publish_affected_venues(
        self,
        session: AsyncSession,
        venue_ids: Collection[str],
        *,
        cause: WsDeltaCause,
        server_ts: datetime,
        request_id: str | None = None,
    ) -> list[WsDeltaMessage]:
        """Load committed venue states and broadcast one coalesced delta per affected venue."""
        if not venue_ids:
            return []
        pairs = await live_state_repo.get_all_active_venues_with_state(
            session,
            venue_ids=venue_ids,
        )
        published: list[WsDeltaMessage] = []
        for venue, state in pairs:
            published.append(
                self.publish_venue_delta(
                    venue=venue,
                    state=state,
                    cause=cause,
                    server_ts=server_ts,
                    request_id=request_id,
                )
            )
        return published


def get_broadcaster(conn: HTTPConnection) -> LiveBroadcaster:
    """FastAPI dependency returning the app-scoped LiveBroadcaster."""
    broadcaster = getattr(conn.app.state, "broadcaster", None)
    if not isinstance(broadcaster, LiveBroadcaster):
        broadcaster = LiveBroadcaster()
        conn.app.state.broadcaster = broadcaster
    return broadcaster
