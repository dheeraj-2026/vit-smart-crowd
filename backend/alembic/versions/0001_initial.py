"""Initial schema: venues, api_clients, raw_crossing_events (append-only),
venue_live_state, venue_5min_rollups, daily_reset_log, and 5-venue seed.

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-25 20:15:00
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op
from app.core.config import get_settings

revision: str = "0001_initial"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SEED_VENUES: list[dict[str, object]] = [
    {
        "id": "demo_doorway",
        "name": "Demo Doorway (ESP32)",
        "is_simulated": False,
        "capacity": 50,
        "service_channels_c": 1,
        "timezone": "Asia/Kolkata",
        "is_active": True,
    },
    {
        "id": "mess",
        "name": "Main Mess",
        "is_simulated": True,
        "capacity": 600,
        "service_channels_c": 4,
        "timezone": "Asia/Kolkata",
        "is_active": True,
    },
    {
        "id": "gym",
        "name": "Fitness Center & Gym",
        "is_simulated": True,
        "capacity": 120,
        "service_channels_c": 2,
        "timezone": "Asia/Kolkata",
        "is_active": True,
    },
    {
        "id": "foodys",
        "name": "Foodys Food Court",
        "is_simulated": True,
        "capacity": 250,
        "service_channels_c": 6,
        "timezone": "Asia/Kolkata",
        "is_active": True,
    },
    {
        "id": "academic_block",
        "name": "Academic Block",
        "is_simulated": True,
        "capacity": 1000,
        "service_channels_c": 4,
        "timezone": "Asia/Kolkata",
        "is_active": True,
    },
]


def upgrade() -> None:
    op.create_table(
        "venues",
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("is_simulated", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("capacity", sa.Integer(), nullable=False),
        sa.Column("service_channels_c", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("service_rate_mu_per_min", sa.Double(), nullable=True),
        sa.Column(
            "timezone", sa.Text(), server_default=sa.text("'Asia/Kolkata'"), nullable=False
        ),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("id ~ '^[a-z_]{2,32}$'", name="ck_venues_venue_id_format"),
        sa.CheckConstraint("capacity > 0", name="ck_venues_capacity_positive"),
        sa.CheckConstraint("service_channels_c >= 1", name="ck_venues_service_channels_positive"),
        sa.CheckConstraint(
            "service_rate_mu_per_min IS NULL OR service_rate_mu_per_min > 0",
            name="ck_venues_service_rate_positive",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_venues"),
    )

    op.create_table(
        "api_clients",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("key_hash", sa.CHAR(length=64), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("device_id", sa.Text(), nullable=True),
        sa.Column("venue_id", sa.Text(), nullable=True),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("last_used_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "source IN ('hardware', 'simulator')",
            name="ck_api_clients_source_valid",
        ),
        sa.CheckConstraint(
            "source <> 'hardware' OR (device_id IS NOT NULL AND venue_id IS NOT NULL)",
            name="ck_api_clients_hardware_requires_device_and_venue",
        ),
        sa.ForeignKeyConstraint(["venue_id"], ["venues.id"], name="fk_api_clients_venue_id_venues"),
        sa.PrimaryKeyConstraint("id", name="pk_api_clients"),
        sa.UniqueConstraint("key_hash", name="uq_api_clients_key_hash"),
    )
    op.create_index(
        "uq_api_clients_device",
        "api_clients",
        ["device_id"],
        unique=True,
        postgresql_where=sa.text("device_id IS NOT NULL"),
    )

    op.create_table(
        "raw_crossing_events",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("venue_id", sa.Text(), nullable=False),
        sa.Column("device_id", sa.Text(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("direction", sa.Text(), nullable=False),
        sa.Column("event_ts", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("seq", sa.BigInteger(), nullable=True),
        sa.Column("buffered", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("is_late", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("request_id", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "source IN ('hardware', 'simulator')", name="ck_raw_crossing_events_raw_source_valid"
        ),
        sa.CheckConstraint(
            "direction IN ('IN', 'OUT')", name="ck_raw_crossing_events_raw_direction_valid"
        ),
        sa.CheckConstraint(
            "seq IS NULL OR seq >= 0", name="ck_raw_crossing_events_raw_seq_non_negative"
        ),
        sa.ForeignKeyConstraint(
            ["venue_id"], ["venues.id"], name="fk_raw_crossing_events_venue_id_venues"
        ),
        sa.PrimaryKeyConstraint("id", name="pk_raw_crossing_events"),
        sa.UniqueConstraint("event_id", name="uq_raw_events_event_id"),
    )
    op.create_index(
        "ix_raw_events_venue_ts", "raw_crossing_events", ["venue_id", "event_ts"], unique=False
    )
    op.create_index(
        "ix_raw_events_device_ts", "raw_crossing_events", ["device_id", "event_ts"], unique=False
    )
    op.create_index(
        "brin_raw_events_received",
        "raw_crossing_events",
        ["received_at"],
        unique=False,
        postgresql_using="brin",
    )

    op.execute(
        """
        CREATE OR REPLACE FUNCTION fn_raw_events_append_only()
        RETURNS TRIGGER AS $$
        BEGIN
            RAISE EXCEPTION 'raw_crossing_events is append-only; % is not permitted', TG_OP;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_raw_events_append_only
        BEFORE UPDATE OR DELETE ON raw_crossing_events
        FOR EACH ROW
        EXECUTE FUNCTION fn_raw_events_append_only();
        """
    )

    op.create_table(
        "venue_live_state",
        sa.Column("venue_id", sa.Text(), nullable=False),
        sa.Column("raw_occupancy", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("kalman_occupancy", sa.Double(), server_default=sa.text("0"), nullable=False),
        sa.Column("kalman_variance_p", sa.Double(), nullable=False),
        sa.Column("last_event_ts", sa.DateTime(timezone=True), nullable=True),
        sa.Column("business_date", sa.Date(), nullable=False),
        sa.Column("version", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("kalman_occupancy >= 0", name="ck_venue_live_state_kalman_non_negative"),
        sa.CheckConstraint(
            "kalman_variance_p > 0", name="ck_venue_live_state_kalman_variance_positive"
        ),
        sa.ForeignKeyConstraint(
            ["venue_id"],
            ["venues.id"],
            name="fk_venue_live_state_venue_id_venues",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("venue_id", name="pk_venue_live_state"),
    )

    op.create_table(
        "venue_5min_rollups",
        sa.Column("venue_id", sa.Text(), nullable=False),
        sa.Column("bucket_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("entries", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("exits", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("net_delta", sa.Integer(), nullable=False),
        sa.Column("arrival_rate_lambda", sa.Double(), nullable=False),
        sa.Column("event_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "recomputed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "date_part('minute', bucket_start)::int % 5 = 0 "
            "AND date_part('second', bucket_start) = 0",
            name="ck_venue_5min_rollups_bucket_5min_aligned",
        ),
        sa.CheckConstraint("entries >= 0", name="ck_venue_5min_rollups_entries_non_negative"),
        sa.CheckConstraint("exits >= 0", name="ck_venue_5min_rollups_exits_non_negative"),
        sa.CheckConstraint(
            "arrival_rate_lambda >= 0", name="ck_venue_5min_rollups_lambda_non_negative"
        ),
        sa.ForeignKeyConstraint(
            ["venue_id"], ["venues.id"], name="fk_venue_5min_rollups_venue_id_venues"
        ),
        sa.PrimaryKeyConstraint("venue_id", "bucket_start", name="pk_venue_5min_rollups"),
    )
    op.create_index("ix_rollups_bucket", "venue_5min_rollups", ["bucket_start"], unique=False)

    op.create_table(
        "daily_reset_log",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("venue_id", sa.Text(), nullable=False),
        sa.Column("business_date", sa.Date(), nullable=False),
        sa.Column("raw_before", sa.Integer(), nullable=False),
        sa.Column("kalman_before", sa.Double(), nullable=False),
        sa.Column("variance_before", sa.Double(), nullable=False),
        sa.Column("drift_delta_raw", sa.Integer(), nullable=False),
        sa.Column("drift_delta_kalman", sa.Double(), nullable=False),
        sa.Column(
            "late_events_after_reset",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "reset_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["venue_id"], ["venues.id"], name="fk_daily_reset_log_venue_id_venues"
        ),
        sa.PrimaryKeyConstraint("id", name="pk_daily_reset_log"),
        sa.UniqueConstraint("venue_id", "business_date", name="uq_reset_venue_day"),
    )

    # Seed 5 venues + 5 initial venue_live_state rows
    settings = get_settings()
    today_local = datetime.now(settings.tz).date()

    venues_table = sa.table(
        "venues",
        sa.column("id", sa.Text()),
        sa.column("name", sa.Text()),
        sa.column("is_simulated", sa.Boolean()),
        sa.column("capacity", sa.Integer()),
        sa.column("service_channels_c", sa.Integer()),
        sa.column("timezone", sa.Text()),
        sa.column("is_active", sa.Boolean()),
    )
    op.bulk_insert(venues_table, SEED_VENUES)

    live_state_table = sa.table(
        "venue_live_state",
        sa.column("venue_id", sa.Text()),
        sa.column("raw_occupancy", sa.Integer()),
        sa.column("kalman_occupancy", sa.Double()),
        sa.column("kalman_variance_p", sa.Double()),
        sa.column("last_event_ts", sa.DateTime(timezone=True)),
        sa.column("business_date", sa.Date()),
        sa.column("version", sa.BigInteger()),
    )
    op.bulk_insert(
        live_state_table,
        [
            {
                "venue_id": v["id"],
                "raw_occupancy": 0,
                "kalman_occupancy": 0.0,
                "kalman_variance_p": settings.kalman_p0,
                "last_event_ts": None,
                "business_date": today_local,
                "version": 0,
            }
            for v in SEED_VENUES
        ],
    )


def downgrade() -> None:
    op.drop_table("daily_reset_log")
    op.drop_index("ix_rollups_bucket", table_name="venue_5min_rollups")
    op.drop_table("venue_5min_rollups")
    op.drop_table("venue_live_state")
    op.execute("DROP TRIGGER IF EXISTS trg_raw_events_append_only ON raw_crossing_events;")
    op.execute("DROP FUNCTION IF EXISTS fn_raw_events_append_only();")
    op.drop_index("brin_raw_events_received", table_name="raw_crossing_events")
    op.drop_index("ix_raw_events_device_ts", table_name="raw_crossing_events")
    op.drop_index("ix_raw_events_venue_ts", table_name="raw_crossing_events")
    op.drop_table("raw_crossing_events")
    op.drop_index("uq_api_clients_device", table_name="api_clients")
    op.drop_table("api_clients")
    op.drop_table("venues")
