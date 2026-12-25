"""Venue ORM model."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import Boolean, CheckConstraint, DateTime, Double, Integer, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class Venue(Base):
    """Monitored VIT venue (physical hardware doorway or simulated venue)."""

    __tablename__ = "venues"
    __table_args__ = (
        CheckConstraint("id ~ '^[a-z_]{2,32}$'", name="venue_id_format"),
        CheckConstraint("capacity > 0", name="capacity_positive"),
        CheckConstraint("service_channels_c >= 1", name="service_channels_positive"),
        CheckConstraint(
            "service_rate_mu_per_min IS NULL OR service_rate_mu_per_min > 0",
            name="service_rate_positive",
        ),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    is_simulated: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="false")
    capacity: Mapped[int] = mapped_column(Integer, nullable=False)
    service_channels_c: Mapped[int] = mapped_column(Integer, nullable=False, server_default="1")
    service_rate_mu_per_min: Mapped[float | None] = mapped_column(Double, nullable=True)
    timezone: Mapped[str] = mapped_column(Text, nullable=False, server_default="Asia/Kolkata")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="true")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
