"""Live venue occupancy state ORM model."""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Date,
    DateTime,
    Double,
    ForeignKey,
    Integer,
    Text,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class VenueLiveState(Base):
    """Mutable per-venue live occupancy and 1D Kalman filter state."""

    __tablename__ = "venue_live_state"
    __table_args__ = (
        CheckConstraint("kalman_occupancy >= 0", name="kalman_non_negative"),
        CheckConstraint("kalman_variance_p > 0", name="kalman_variance_positive"),
    )

    venue_id: Mapped[str] = mapped_column(
        Text, ForeignKey("venues.id", ondelete="CASCADE"), primary_key=True
    )
    raw_occupancy: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    kalman_occupancy: Mapped[float] = mapped_column(Double, nullable=False, server_default="0")
    kalman_variance_p: Mapped[float] = mapped_column(Double, nullable=False)
    last_event_ts: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    business_date: Mapped[date] = mapped_column(Date, nullable=False)
    version: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default="0")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
