"""Midnight daily reset drift log ORM model."""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import (
    BigInteger,
    Date,
    DateTime,
    Double,
    ForeignKey,
    Identity,
    Integer,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class DailyResetLog(Base):
    """Idempotent audit log of daily midnight resets and sensor drift deltas."""

    __tablename__ = "daily_reset_log"
    __table_args__ = (UniqueConstraint("venue_id", "business_date", name="uq_reset_venue_day"),)

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    venue_id: Mapped[str] = mapped_column(Text, ForeignKey("venues.id"), nullable=False)
    business_date: Mapped[date] = mapped_column(Date, nullable=False)
    raw_before: Mapped[int] = mapped_column(Integer, nullable=False)
    kalman_before: Mapped[float] = mapped_column(Double, nullable=False)
    variance_before: Mapped[float] = mapped_column(Double, nullable=False)
    drift_delta_raw: Mapped[int] = mapped_column(Integer, nullable=False)
    drift_delta_kalman: Mapped[float] = mapped_column(Double, nullable=False)
    late_events_after_reset: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0"
    )
    reset_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
