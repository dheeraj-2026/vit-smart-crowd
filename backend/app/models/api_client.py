"""API client authentication ORM model."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    CHAR,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class ApiClient(Base):
    """Registered API key principal for hardware or simulator ingestion."""

    __tablename__ = "api_clients"
    __table_args__ = (
        CheckConstraint("source IN ('hardware', 'simulator')", name="source_valid"),
        CheckConstraint(
            "source <> 'hardware' OR (device_id IS NOT NULL AND venue_id IS NOT NULL)",
            name="hardware_requires_device_and_venue",
        ),
        Index(
            "uq_api_clients_device",
            "device_id",
            unique=True,
            postgresql_where=text("device_id IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    key_hash: Mapped[str] = mapped_column(CHAR(64), nullable=False, unique=True)
    source: Mapped[str] = mapped_column(Text, nullable=False)
    device_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    venue_id: Mapped[str | None] = mapped_column(Text, ForeignKey("venues.id"), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="true")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
