"""Append-only raw crossing event ORM model."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class RawCrossingEvent(Base):
    """Immutable append-only crossing event log."""

    __tablename__ = "raw_crossing_events"
    __table_args__ = (
        UniqueConstraint("event_id", name="uq_raw_events_event_id"),
        CheckConstraint("source IN ('hardware', 'simulator')", name="raw_source_valid"),
        CheckConstraint("direction IN ('IN', 'OUT')", name="raw_direction_valid"),
        CheckConstraint("seq IS NULL OR seq >= 0", name="raw_seq_non_negative"),
        Index("ix_raw_events_venue_ts", "venue_id", "event_ts"),
        Index("ix_raw_events_device_ts", "device_id", "event_ts"),
        Index("brin_raw_events_received", "received_at", postgresql_using="brin"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    venue_id: Mapped[str] = mapped_column(Text, ForeignKey("venues.id"), nullable=False)
    device_id: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(Text, nullable=False)
    direction: Mapped[str] = mapped_column(Text, nullable=False)
    event_ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    buffered: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="false")
    is_late: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="false")
    request_id: Mapped[str | None] = mapped_column(Text, nullable=True)
