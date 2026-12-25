"""Idempotent midnight auto-reset service and background scheduler."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import Clock
from app.core.config import Settings
from app.models.live_state import VenueLiveState
from app.models.venue import Venue
from app.repositories import event_repo, live_state_repo, reset_log_repo
from app.services.broadcaster import LiveBroadcaster, VenueDeltaSnapshot

logger = logging.getLogger(__name__)

DEFAULT_RETRY_INITIAL_BACKOFF_SECONDS = 5.0
DEFAULT_RETRY_MAX_BACKOFF_SECONDS = 300.0


def seconds_until_next_midnight(now_utc: datetime, tz: ZoneInfo) -> float:
    """Return the number of seconds from now_utc until the next 00:00:00 in tz."""
    now_local = now_utc.astimezone(tz)
    next_date = now_local.date() + timedelta(days=1)
    next_midnight_local = datetime.combine(next_date, time.min, tzinfo=tz)
    delta = (next_midnight_local.astimezone(UTC) - now_utc.astimezone(UTC)).total_seconds()
    return max(0.0, delta)


async def rollover_venue_state_locked(
    session: AsyncSession,
    *,
    venue: Venue,
    state: VenueLiveState,
    today_local: date,
    now_utc: datetime,
    settings: Settings,
) -> bool:
    """Roll over an already-locked VenueLiveState if its business_date is behind today_local.

    Logs the end-of-day drift idempotently into ``daily_reset_log`` and recomputes
    ``raw_occupancy`` and ``last_event_ts`` from any events already recorded at or after
    local midnight (so post-midnight or future-skew boundary events are never lost).

    Returns True if the venue state was rolled over, False if already current.
    """
    if state.business_date >= today_local:
        return False

    inserted = await reset_log_repo.insert_reset_log_idempotent(
        session,
        venue_id=venue.id,
        business_date=today_local,
        raw_before=state.raw_occupancy,
        kalman_before=float(state.kalman_occupancy),
        variance_before=float(state.kalman_variance_p),
        drift_delta_raw=state.raw_occupancy,
        drift_delta_kalman=float(state.kalman_occupancy),
        reset_at=now_utc,
    )
    if not inserted:
        # Another worker or synthetic placeholder row may exist for today_local;
        # still advance stale business_date only if not already advanced.
        logger.warning(
            "daily_reset_log already existed for venue_id=%s business_date=%s while "
            "live_state.business_date=%s; advancing live_state safely",
            venue.id,
            today_local,
            state.business_date,
        )

    venue_tz = ZoneInfo(venue.timezone)
    today_start_utc = datetime.combine(today_local, time.min, tzinfo=venue_tz).astimezone(UTC)
    recomputed_raw, recomputed_last_ts = await event_repo.get_venue_day_aggregate(
        session,
        venue_id=venue.id,
        since_utc=today_start_utc,
    )

    state.raw_occupancy = recomputed_raw
    state.kalman_occupancy = max(0.0, float(recomputed_raw))
    state.kalman_variance_p = settings.kalman_p0
    state.last_event_ts = recomputed_last_ts
    state.business_date = today_local
    state.version += 1
    state.updated_at = now_utc
    return True


async def run_midnight_reset_once(
    session: AsyncSession,
    *,
    clock: Clock,
    settings: Settings,
    broadcaster: LiveBroadcaster | None = None,
) -> list[str]:
    """Perform idempotent midnight reset for all active venues behind their local business_date.

    Locks venue_live_state rows in ascending venue_id order under FOR UPDATE,
    writes a UNIQUE(venue_id, business_date) drift log row, recomputes occupancy
    from local midnight, commits, and broadcasts cause="midnight_reset" deltas
    using snapshots captured inside the transaction.
    """
    now_utc = clock.now_utc().astimezone(UTC)
    venue_ids = await live_state_repo.get_all_active_venue_ids(session)
    if not venue_ids:
        return []

    venues = await live_state_repo.get_active_venues_by_ids(session, venue_ids)
    locked_states = await live_state_repo.lock_live_states_ordered(session, venue_ids)

    reset_venue_ids: list[str] = []
    reset_snapshots: list[VenueDeltaSnapshot] = []
    for venue_id in venue_ids:
        venue = venues.get(venue_id)
        state = locked_states.get(venue_id)
        if venue is None or state is None:
            continue

        venue_tz = ZoneInfo(venue.timezone)
        today_local = clock.today_local(venue_tz)
        rolled_over = await rollover_venue_state_locked(
            session,
            venue=venue,
            state=state,
            today_local=today_local,
            now_utc=now_utc,
            settings=settings,
        )
        if rolled_over:
            reset_venue_ids.append(venue_id)
            reset_snapshots.append(VenueDeltaSnapshot.from_models(venue, state))

    await session.commit()

    if reset_snapshots and broadcaster is not None:
        broadcaster.publish_snapshots(
            reset_snapshots,
            cause="midnight_reset",
            server_ts=now_utc,
            request_id=None,
        )

    if reset_venue_ids:
        logger.info("Midnight reset completed for venues: %s", ", ".join(reset_venue_ids))

    return reset_venue_ids


async def midnight_reset_loop(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    clock: Clock,
    settings: Settings,
    broadcaster: LiveBroadcaster,
    stop_event: asyncio.Event,
    initial_retry: bool = False,
    initial_backoff_seconds: float = DEFAULT_RETRY_INITIAL_BACKOFF_SECONDS,
    max_backoff_seconds: float = DEFAULT_RETRY_MAX_BACKOFF_SECONDS,
) -> None:
    """Background loop that sleeps until the next local midnight and executes reset.

    On transient failure (including a failed startup catch-up when ``initial_retry=True``),
    retries with exponential backoff instead of sleeping 24 hours until the next midnight.
    """
    retry_pending = initial_retry
    consecutive_failures = 1 if initial_retry else 0

    while not stop_event.is_set():
        next_midnight_wait = max(0.05, seconds_until_next_midnight(clock.now_utc(), settings.tz))
        if retry_pending:
            backoff = min(
                initial_backoff_seconds * (2 ** max(0, consecutive_failures - 1)),
                max_backoff_seconds,
            )
            wait_seconds = min(backoff, next_midnight_wait)
        else:
            wait_seconds = next_midnight_wait

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=wait_seconds)
            return
        except TimeoutError:
            pass

        try:
            async with session_factory() as session:
                await run_midnight_reset_once(
                    session,
                    clock=clock,
                    settings=settings,
                    broadcaster=broadcaster,
                )
            retry_pending = False
            consecutive_failures = 0
        except asyncio.CancelledError:
            raise
        except Exception:
            retry_pending = True
            consecutive_failures += 1
            next_backoff = min(
                initial_backoff_seconds * (2 ** (consecutive_failures - 1)),
                max_backoff_seconds,
            )
            logger.exception(
                "Midnight auto-reset iteration failed (attempt %d); retrying in %.2fs",
                consecutive_failures,
                next_backoff,
            )
