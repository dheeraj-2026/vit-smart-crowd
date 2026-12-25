"""5-minute venue rollup ORM model."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Double,
    ForeignKey,
    Index,
    Integer,
    Text,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class Venue5MinRollup(Base):
    """Deterministic 5-minute bucket aggregation for analytics and dashboards."""

    __tablename__ = "venue_5min_rollups"
    __table_args__ = (
        CheckConstraint(
            "date_part('minute', bucket_start)::int % 5 = 0 "
            "AND date_part('second', bucket_start) = 0",
            name="bucket_5min_aligned",
        ),
        CheckConstraint("entries >= 0", name="entries_non_negative"),
        CheckConstraint("exits >= 0", name="exits_non_negative"),
        CheckConstraint("arrival_rate_lambda >= 0", name="lambda_non_negative"),
        Index("ix_rollups_bucket", "bucket_start"),
    )

    venue_id: Mapped[str] = mapped_column(Text, ForeignKey("venues.id"), primary_key=True)
    bucket_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    entries: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    exits: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    net_delta: Mapped[int] = mapped_column(Integer, nullable=False)
    arrival_rate_lambda: Mapped[float] = mapped_column(Double, nullable=False)
    event_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    recomputed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
