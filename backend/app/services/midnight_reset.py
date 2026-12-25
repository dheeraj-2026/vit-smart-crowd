"""Idempotent midnight auto-reset service and background scheduler."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import Clock
from app.core.config import Settings
from app.repositories import live_state_repo, reset_log_repo
from app.services.broadcaster import LiveBroadcaster

logger = logging.getLogger(__name__)


def seconds_until_next_midnight(now_utc: datetime, tz: ZoneInfo) -> float:
    """Return the number of seconds from now_utc until the next 00:00:00 in tz."""
    now_local = now_utc.astimezone(tz)
    next_date = now_local.date() + timedelta(days=1)
    next_midnight_local = datetime.combine(next_date, time.min, tzinfo=tz)
    delta = (next_midnight_local.astimezone(UTC) - now_utc.astimezone(UTC)).total_seconds()
    return max(0.0, delta)


async def run_midnight_reset_once(
    session: AsyncSession,
    *,
    clock: Clock,
    settings: Settings,
    broadcaster: LiveBroadcaster | None = None,
) -> list[str]:
    """Perform idempotent midnight reset for all active venues behind their local business_date.

    Locks venue_live_state rows in ascending venue_id order under FOR UPDATE,
    writes a UNIQUE(venue_id, business_date) drift log row, resets raw=0,
    kalman=0, P=KALMAN_P0, business_date=today_local, commits, and broadcasts
    cause="midnight_reset" deltas for each reset venue.
    """
    now_utc = clock.now_utc().astimezone(UTC)
    venue_ids = await live_state_repo.get_all_active_venue_ids(session)
    if not venue_ids:
        return []

    venues = await live_state_repo.get_active_venues_by_ids(session, venue_ids)
    locked_states = await live_state_repo.lock_live_states_ordered(session, venue_ids)

    reset_venue_ids: list[str] = []
    for venue_id in venue_ids:
        venue = venues.get(venue_id)
        state = locked_states.get(venue_id)
        if venue is None or state is None:
            continue

        venue_tz = ZoneInfo(venue.timezone)
        today_local = clock.today_local(venue_tz)
        if state.business_date >= today_local:
            continue

        inserted = await reset_log_repo.insert_reset_log_idempotent(
            session,
            venue_id=venue_id,
            business_date=today_local,
            raw_before=state.raw_occupancy,
            kalman_before=float(state.kalman_occupancy),
            variance_before=float(state.kalman_variance_p),
            drift_delta_raw=state.raw_occupancy,
            drift_delta_kalman=float(state.kalman_occupancy),
            reset_at=now_utc,
        )
        if not inserted:
            continue

        state.raw_occupancy = 0
        state.kalman_occupancy = 0.0
        state.kalman_variance_p = settings.kalman_p0
        state.business_date = today_local
        state.version += 1
        state.updated_at = now_utc
        reset_venue_ids.append(venue_id)

    await session.commit()

    if reset_venue_ids and broadcaster is not None:
        await broadcaster.publish_affected_venues(
            session,
            reset_venue_ids,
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
) -> None:
    """Background loop that sleeps until the next local midnight and executes reset."""
    while not stop_event.is_set():
        wait_seconds = max(0.05, seconds_until_next_midnight(clock.now_utc(), settings.tz))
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
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Midnight auto-reset iteration failed")
            # Brief backoff to avoid tight spin on persistent DB outage
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=5.0)
                return
            except TimeoutError:
                pass
