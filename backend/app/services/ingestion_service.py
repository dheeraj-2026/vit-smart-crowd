"""Single and batch crossing-event ingestion service (Milestone 2)."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Literal, Protocol
from zoneinfo import ZoneInfo

from fastapi import HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import Clock
from app.core.config import Settings
from app.core.security import authorize_envelope, authorize_venue, is_venue_permitted
from app.models.api_client import ApiClient
from app.models.live_state import VenueLiveState
from app.repositories import event_repo, live_state_repo, reset_log_repo
from app.schemas.ingest import (
    BatchEventRequest,
    BatchEventResponse,
    BatchRejectedItem,
    SingleEventRequest,
    SingleEventResponse,
)
from app.schemas.ws import WsDeltaCause
from app.services.broadcaster import VenueDeltaSnapshot
from app.services.live_state_service import KalmanOccupancyHook
from app.services.midnight_reset import rollover_venue_state_locked
from app.services.rollup_service import floor_5min, recompute_touched_buckets


class OccupancyStateHook(Protocol):
    """Extension hook for Milestone 3 (Kalman filtering & WebSocket notifications)."""

    def on_in_order_event(self, state: VenueLiveState, delta: int) -> None:
        """Called after raw_occupancy is updated for an in-order same-day event."""
        ...

    def on_late_same_day_batch_end(self, state: VenueLiveState, late_net_delta: int) -> None:
        """Called once per venue at the end of a transaction if late same-day events arrived."""
        ...


@dataclass(frozen=True)
class SingleIngestOutcome:
    """Result of single-event ingestion, including M3 broadcast metadata."""

    response: SingleEventResponse
    is_duplicate: bool
    affected_venue_ids: tuple[str, ...]
    cause: Literal["event", "backfill"] = "event"
    delta_snapshots: tuple[tuple[VenueDeltaSnapshot, WsDeltaCause], ...] = ()


@dataclass(frozen=True)
class BatchIngestOutcome:
    """Result of batch ingestion, including M3 broadcast metadata."""

    response: BatchEventResponse
    affected_venue_ids: tuple[str, ...]
    cause: Literal["batch", "backfill"] = "batch"
    delta_snapshots: tuple[tuple[VenueDeltaSnapshot, WsDeltaCause], ...] = ()


def validate_timestamp_window(
    event_ts: datetime,
    *,
    now_utc: datetime,
    settings: Settings,
) -> Literal["future_timestamp", "too_old"] | None:
    """Validate event_ts against [now - max_backfill_age_hours, now + max_future_skew_seconds]."""
    max_ts = now_utc + timedelta(seconds=settings.max_future_skew_seconds)
    min_ts = now_utc - timedelta(hours=settings.max_backfill_age_hours)
    if event_ts > max_ts:
        return "future_timestamp"
    if event_ts < min_ts:
        return "too_old"
    return None


def business_day_start_utc(business_date: date, venue_timezone: str) -> datetime:
    """Return the UTC timestamp corresponding to 00:00:00 of business_date in venue_timezone."""
    tz = ZoneInfo(venue_timezone)
    return datetime.combine(business_date, time.min, tzinfo=tz).astimezone(UTC)


def _direction_delta(direction: Literal["IN", "OUT"]) -> int:
    return 1 if direction == "IN" else -1


def _reset_log_date_for_prev_day_event(event_ts: datetime, venue_tz: ZoneInfo) -> date:
    """Return the daily_reset_log.business_date that closed the event's local business day."""
    return event_ts.astimezone(venue_tz).date() + timedelta(days=1)


async def ingest_single_event(
    session: AsyncSession,
    *,
    client: ApiClient,
    payload: SingleEventRequest,
    clock: Clock,
    settings: Settings,
    request_id: str | None = None,
    state_hook: OccupancyStateHook | None = None,
) -> SingleIngestOutcome:
    """Validate, lock, persist, and aggregate a single crossing event."""
    authorize_envelope(client, source=payload.source, device_id=payload.device_id)

    venues = await live_state_repo.get_active_venues_by_ids(session, [payload.venue_id])
    venue = venues.get(payload.venue_id)
    if venue is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Unknown or inactive venue_id: {payload.venue_id}",
        )

    authorize_venue(client, venue)

    now_utc = clock.now_utc()
    ts_error = validate_timestamp_window(payload.event_ts, now_utc=now_utc, settings=settings)
    if ts_error == "future_timestamp":
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                f"event_ts exceeds allowed future skew of "
                f"{settings.max_future_skew_seconds} seconds"
            ),
        )
    if ts_error == "too_old":
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                f"event_ts is older than the allowed backfill window of "
                f"{settings.max_backfill_age_hours} hours"
            ),
        )

    # Acquire FOR UPDATE lock BEFORE inserting into raw_crossing_events so is_late is
    # computed once and never requires an UPDATE (which is forbidden by append-only trigger).
    locked_states = await live_state_repo.lock_live_states_ordered(session, [venue.id])
    state = locked_states.get(venue.id)
    if state is None:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Missing venue_live_state row for venue_id: {venue.id}",
        )

    # Guard against delayed or failed midnight scheduler by rolling over stale business_date
    # atomically under the existing FOR UPDATE lock before classifying the event.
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

    bday_start = business_day_start_utc(state.business_date, venue.timezone)
    is_prev_day = payload.event_ts < bday_start
    is_late = is_prev_day or (
        state.last_event_ts is not None and payload.event_ts < state.last_event_ts
    )

    inserted = await event_repo.insert_event_idempotent(
        session,
        event_id=payload.event_id,
        venue_id=venue.id,
        device_id=payload.device_id,
        source=payload.source,
        direction=payload.direction,
        event_ts=payload.event_ts,
        seq=payload.seq,
        buffered=payload.buffered,
        is_late=is_late,
        request_id=request_id,
    )

    if not inserted:
        existing = await event_repo.get_event_by_event_id(session, payload.event_id)
        existing_late = existing.is_late if existing is not None else False
        dup_deltas: list[tuple[VenueDeltaSnapshot, WsDeltaCause]] = []
        dup_affected: list[str] = []
        if rolled_over:
            dup_deltas.append((VenueDeltaSnapshot.from_models(venue, state), "midnight_reset"))
            dup_affected.append(venue.id)
        await session.commit()
        return SingleIngestOutcome(
            response=SingleEventResponse(
                status="duplicate",
                event_id=payload.event_id,
                late=existing_late,
            ),
            is_duplicate=True,
            affected_venue_ids=tuple(dup_affected),
            delta_snapshots=tuple(dup_deltas),
        )

    hook: OccupancyStateHook = (
        state_hook if state_hook is not None else KalmanOccupancyHook(settings)
    )
    affected_venues: list[str] = []
    delta_snapshots: list[tuple[VenueDeltaSnapshot, WsDeltaCause]] = []
    cause: Literal["event", "backfill"] = "backfill" if is_late else "event"
    delta = _direction_delta(payload.direction)

    if is_prev_day:
        reset_target_date = _reset_log_date_for_prev_day_event(payload.event_ts, venue_tz)
        await reset_log_repo.increment_late_events_after_reset(
            session,
            venue_id=venue.id,
            business_date=reset_target_date,
            delta=1,
            now_utc=now_utc,
            default_variance=settings.kalman_p0,
        )
        if rolled_over:
            affected_venues.append(venue.id)
            delta_snapshots.append(
                (VenueDeltaSnapshot.from_models(venue, state), "midnight_reset")
            )
    else:
        state.raw_occupancy += delta
        if not is_late:
            state.last_event_ts = payload.event_ts
            hook.on_in_order_event(state, delta)
        else:
            hook.on_late_same_day_batch_end(state, delta)
        state.version += 1
        state.updated_at = now_utc
        affected_venues.append(venue.id)
        delta_snapshots.append((VenueDeltaSnapshot.from_models(venue, state), cause))

    bucket_start = floor_5min(payload.event_ts)
    await recompute_touched_buckets(
        session,
        {(venue.id, bucket_start)},
        now_utc=now_utc,
    )
    await session.commit()

    return SingleIngestOutcome(
        response=SingleEventResponse(
            status="accepted",
            event_id=payload.event_id,
            late=is_late,
        ),
        is_duplicate=False,
        affected_venue_ids=tuple(affected_venues),
        cause=cause,
        delta_snapshots=tuple(delta_snapshots),
    )


async def ingest_batch_events(
    session: AsyncSession,
    *,
    client: ApiClient,
    payload: BatchEventRequest,
    clock: Clock,
    settings: Settings,
    request_id: str | None = None,
    state_hook: OccupancyStateHook | None = None,
) -> BatchIngestOutcome:
    """Validate, lock in ascending venue_id order, persist, and aggregate a batch of events."""
    authorize_envelope(client, source=payload.source, device_id=payload.device_id)

    now_utc = clock.now_utc()
    all_venue_ids = {item.venue_id for item in payload.events}
    venues = await live_state_repo.get_active_venues_by_ids(session, all_venue_ids)

    rejected: list[BatchRejectedItem] = []
    valid_by_venue: dict[str, list[tuple[int, SingleEventRequest]]] = defaultdict(list)

    for idx, item in enumerate(payload.events):
        if item.source != payload.source or item.device_id != payload.device_id:
            rejected.append(
                BatchRejectedItem(
                    index=idx,
                    event_id=item.event_id,
                    reason="envelope_mismatch",
                )
            )
            continue

        venue = venues.get(item.venue_id)
        if venue is None:
            rejected.append(
                BatchRejectedItem(
                    index=idx,
                    event_id=item.event_id,
                    reason="unknown_venue",
                )
            )
            continue

        if not is_venue_permitted(client, venue):
            rejected.append(
                BatchRejectedItem(
                    index=idx,
                    event_id=item.event_id,
                    reason="venue_not_permitted",
                )
            )
            continue

        ts_error = validate_timestamp_window(item.event_ts, now_utc=now_utc, settings=settings)
        if ts_error is not None:
            rejected.append(
                BatchRejectedItem(
                    index=idx,
                    event_id=item.event_id,
                    reason=ts_error,
                )
            )
            continue

        valid_by_venue[venue.id].append((idx, item))

    accepted = 0
    duplicates = 0
    late = 0
    touched_buckets: set[tuple[str, datetime]] = set()
    affected_venues: list[str] = []
    delta_snapshots: list[tuple[VenueDeltaSnapshot, WsDeltaCause]] = []

    hook: OccupancyStateHook = (
        state_hook if state_hook is not None else KalmanOccupancyHook(settings)
    )

    if valid_by_venue:
        ordered_venue_ids = sorted(valid_by_venue.keys())
        # Acquire FOR UPDATE locks in ascending venue_id order BEFORE any raw event insert.
        locked_states = await live_state_repo.lock_live_states_ordered(session, ordered_venue_ids)

        for venue_id in ordered_venue_ids:
            venue = venues[venue_id]
            state = locked_states.get(venue_id)
            if state is None:
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail=f"Missing venue_live_state row for venue_id: {venue_id}",
                )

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

            bday_start = business_day_start_utc(state.business_date, venue.timezone)
            # Process valid items for this venue chronologically (tie-broken by seq, original index)
            sorted_items = sorted(
                valid_by_venue[venue_id],
                key=lambda pair: (
                    pair[1].event_ts,
                    pair[1].seq if pair[1].seq is not None else -1,
                    pair[0],
                ),
            )

            venue_live_updated = False
            late_same_day_net_delta = 0
            has_late_same_day = False
            venue_same_day_in_order = 0
            venue_same_day_late = 0
            prev_day_counts_by_reset_date: dict[date, int] = defaultdict(int)

            for _orig_idx, item in sorted_items:
                is_prev_day = item.event_ts < bday_start
                is_late = is_prev_day or (
                    state.last_event_ts is not None and item.event_ts < state.last_event_ts
                )

                inserted = await event_repo.insert_event_idempotent(
                    session,
                    event_id=item.event_id,
                    venue_id=venue_id,
                    device_id=item.device_id,
                    source=item.source,
                    direction=item.direction,
                    event_ts=item.event_ts,
                    seq=item.seq,
                    buffered=item.buffered,
                    is_late=is_late,
                    request_id=request_id,
                )

                if not inserted:
                    duplicates += 1
                    continue

                accepted += 1
                if is_late:
                    late += 1

                touched_buckets.add((venue_id, floor_5min(item.event_ts)))

                if is_prev_day:
                    reset_target_date = _reset_log_date_for_prev_day_event(
                        item.event_ts, venue_tz
                    )
                    prev_day_counts_by_reset_date[reset_target_date] += 1
                    continue

                delta = _direction_delta(item.direction)
                venue_live_updated = True

                if not is_late:
                    state.raw_occupancy += delta
                    state.last_event_ts = item.event_ts
                    hook.on_in_order_event(state, delta)
                    venue_same_day_in_order += 1
                else:
                    # Hold late same-day net delta aside until all in-order Kalman updates
                    # finish with R, then apply once with R_late at batch end.
                    has_late_same_day = True
                    late_same_day_net_delta += delta
                    venue_same_day_late += 1

            if has_late_same_day:
                state.raw_occupancy += late_same_day_net_delta
                hook.on_late_same_day_batch_end(state, late_same_day_net_delta)

            if venue_live_updated:
                state.version += 1
                state.updated_at = now_utc
                affected_venues.append(venue_id)
                venue_cause: WsDeltaCause = (
                    "backfill"
                    if venue_same_day_in_order == 0 and venue_same_day_late > 0
                    else "batch"
                )
                delta_snapshots.append(
                    (VenueDeltaSnapshot.from_models(venue, state), venue_cause)
                )
            elif rolled_over:
                affected_venues.append(venue_id)
                delta_snapshots.append(
                    (VenueDeltaSnapshot.from_models(venue, state), "midnight_reset")
                )

            for reset_date in sorted(prev_day_counts_by_reset_date):
                await reset_log_repo.increment_late_events_after_reset(
                    session,
                    venue_id=venue_id,
                    business_date=reset_date,
                    delta=prev_day_counts_by_reset_date[reset_date],
                    now_utc=now_utc,
                    default_variance=settings.kalman_p0,
                )

        if touched_buckets:
            await recompute_touched_buckets(session, touched_buckets, now_utc=now_utc)

    await session.commit()

    cause: Literal["batch", "backfill"] = (
        "backfill" if accepted > 0 and late == accepted else "batch"
    )
    return BatchIngestOutcome(
        response=BatchEventResponse(
            received=len(payload.events),
            accepted=accepted,
            duplicates=duplicates,
            late=late,
            rejected=rejected,
        ),
        affected_venue_ids=tuple(affected_venues),
        cause=cause,
        delta_snapshots=tuple(delta_snapshots),
    )
