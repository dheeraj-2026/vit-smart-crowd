"""In-process asyncio WebSocket broadcaster with monotonic global sequence numbers."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection, Iterable
from dataclasses import dataclass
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


@dataclass(frozen=True)
class VenueDeltaSnapshot:
    """Immutable venue state snapshot captured under FOR UPDATE before transaction commit."""

    venue_id: str
    is_simulated: bool
    capacity: int
    raw_occupancy: int
    kalman_occupancy: float
    kalman_variance_p: float
    last_event_ts: datetime | None
    version: int

    @classmethod
    def from_models(cls, venue: Venue, state: VenueLiveState) -> VenueDeltaSnapshot:
        """Build a frozen delta snapshot from ORM models inside an active transaction."""
        return cls(
            venue_id=venue.id,
            is_simulated=venue.is_simulated,
            capacity=venue.capacity,
            raw_occupancy=state.raw_occupancy,
            kalman_occupancy=float(state.kalman_occupancy),
            kalman_variance_p=float(state.kalman_variance_p),
            last_event_ts=state.last_event_ts,
            version=state.version,
        )


class LiveBroadcaster:
    """In-process fan-out hub for real-time venue occupancy deltas."""

    def __init__(self, *, max_queue_size: int = DEFAULT_SUBSCRIBER_QUEUE_SIZE) -> None:
        self._seq: int = 0
        self._max_queue_size = max_queue_size
        self._subscribers: set[asyncio.Queue[tuple[int, str]]] = set()
        self._last_published_version: dict[str, int] = {}

    @property
    def current_seq(self) -> int:
        """Return the latest global delta sequence number."""
        return self._seq

    @property
    def subscriber_count(self) -> int:
        """Return the number of currently connected WebSocket subscribers."""
        return len(self._subscribers)

    def last_published_version(self, venue_id: str) -> int | None:
        """Return the highest state version published so far for ``venue_id``."""
        return self._last_published_version.get(venue_id)

    def subscribe(self) -> asyncio.Queue[tuple[int, str]]:
        """Register a new subscriber and return its bounded (seq, json_payload) queue."""
        queue: asyncio.Queue[tuple[int, str]] = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[tuple[int, str]]) -> None:
        """Remove a subscriber queue."""
        self._subscribers.discard(queue)

    def publish_snapshot(
        self,
        snapshot: VenueDeltaSnapshot,
        *,
        cause: WsDeltaCause,
        server_ts: datetime,
        request_id: str | None = None,
    ) -> WsDeltaMessage | None:
        """Fan out a delta message unless a newer/equal version was already published."""
        last_ver = self._last_published_version.get(snapshot.venue_id)
        if last_ver is not None and snapshot.version <= last_ver:
            logger.debug(
                "Dropping stale WS delta for venue_id=%s (version=%d <= last_published=%d)",
                snapshot.venue_id,
                snapshot.version,
                last_ver,
            )
            return None

        self._last_published_version[snapshot.venue_id] = snapshot.version
        self._seq += 1
        seq = self._seq
        occupancy_display, utilization, venue_status = compute_display_metrics(
            snapshot.kalman_occupancy,
            snapshot.capacity,
        )
        message = WsDeltaMessage(
            seq=seq,
            server_ts=server_ts.astimezone(UTC),
            cause=cause,
            request_id=request_id,
            venue_id=snapshot.venue_id,
            is_simulated=snapshot.is_simulated,
            raw_occupancy=snapshot.raw_occupancy,
            kalman_occupancy=snapshot.kalman_occupancy,
            kalman_variance_p=snapshot.kalman_variance_p,
            occupancy_display=occupancy_display,
            utilization=utilization,
            status=venue_status,
            version=snapshot.version,
            last_event_ts=snapshot.last_event_ts,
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

    def publish_snapshots(
        self,
        snapshots: Iterable[VenueDeltaSnapshot],
        *,
        cause: WsDeltaCause,
        server_ts: datetime,
        request_id: str | None = None,
    ) -> list[WsDeltaMessage]:
        """Broadcast multiple in-transaction venue snapshots, dropping any stale ones."""
        published: list[WsDeltaMessage] = []
        for snapshot in snapshots:
            msg = self.publish_snapshot(
                snapshot,
                cause=cause,
                server_ts=server_ts,
                request_id=request_id,
            )
            if msg is not None:
                published.append(msg)
        return published

    def publish_venue_delta(
        self,
        *,
        venue: Venue,
        state: VenueLiveState,
        cause: WsDeltaCause,
        server_ts: datetime,
        request_id: str | None = None,
    ) -> WsDeltaMessage | None:
        """Increment global seq and fan out a delta message from ORM models."""
        return self.publish_snapshot(
            VenueDeltaSnapshot.from_models(venue, state),
            cause=cause,
            server_ts=server_ts,
            request_id=request_id,
        )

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
        snapshots = [VenueDeltaSnapshot.from_models(venue, state) for venue, state in pairs]
        return self.publish_snapshots(
            snapshots,
            cause=cause,
            server_ts=server_ts,
            request_id=request_id,
        )


def get_broadcaster(conn: HTTPConnection) -> LiveBroadcaster:
    """FastAPI dependency returning the app-scoped LiveBroadcaster."""
    broadcaster = getattr(conn.app.state, "broadcaster", None)
    if not isinstance(broadcaster, LiveBroadcaster):
        broadcaster = LiveBroadcaster()
        conn.app.state.broadcaster = broadcaster
    return broadcaster
