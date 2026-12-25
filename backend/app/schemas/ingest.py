"""Pydantic schemas for single and batch crossing-event ingestion."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

DEVICE_ID_REGEX = r"^[a-z0-9-]{3,64}$"

EventSource = Literal["hardware", "simulator"]
CrossingDirection = Literal["IN", "OUT"]
BatchRejectionReason = Literal[
    "future_timestamp",
    "too_old",
    "unknown_venue",
    "venue_not_permitted",
    "envelope_mismatch",
]


class SingleEventRequest(BaseModel):
    """Payload for POST /api/v1/events and items in POST /api/v1/events/batch."""

    model_config = ConfigDict(extra="forbid")

    event_id: uuid.UUID
    venue_id: str = Field(min_length=1, max_length=64)
    device_id: str = Field(pattern=DEVICE_ID_REGEX)
    source: EventSource
    direction: CrossingDirection
    event_ts: datetime
    seq: int | None = Field(default=None, ge=0)
    buffered: bool = False

    @field_validator("event_ts")
    @classmethod
    def require_timezone_aware_utc(cls, value: datetime) -> datetime:
        """Reject naive timestamps and normalize offset-aware timestamps to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("event_ts must include an explicit timezone offset (RFC 3339)")
        return value.astimezone(UTC)


class SingleEventResponse(BaseModel):
    """Response payload for POST /api/v1/events."""

    status: Literal["accepted", "duplicate"]
    event_id: uuid.UUID
    late: bool


class BatchEventRequest(BaseModel):
    """Envelope payload for POST /api/v1/events/batch.

    Note: upper-bound batch size (> max_batch_size) is enforced in the router
    so it returns 413 Payload Too Large rather than 422.
    """

    model_config = ConfigDict(extra="forbid")

    device_id: str = Field(pattern=DEVICE_ID_REGEX)
    source: EventSource
    events: list[SingleEventRequest] = Field(min_length=1)


class BatchRejectedItem(BaseModel):
    """Per-item rejection detail in a batch ingestion response."""

    index: int
    event_id: uuid.UUID
    reason: BatchRejectionReason


class BatchEventResponse(BaseModel):
    """Summary response for POST /api/v1/events/batch."""

    received: int
    accepted: int
    duplicates: int
    late: int
    rejected: list[BatchRejectedItem]
