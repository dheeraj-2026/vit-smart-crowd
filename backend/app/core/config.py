"""Application configuration loaded via pydantic-settings."""

from __future__ import annotations

import json
from functools import lru_cache
from typing import Annotated
from zoneinfo import ZoneInfo

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class Settings(BaseSettings):
    """Typed environment settings for the backend service."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    database_url: str = Field(
        default="postgresql+asyncpg://crowd:crowd_dev_password@localhost:5432/crowd",
    )
    test_database_url: str = Field(
        default="postgresql+asyncpg://crowd:crowd_dev_password@localhost:5432/crowd_test",
    )

    app_env: str = Field(default="development")
    log_level: str = Field(default="INFO")
    timezone: str = Field(default="Asia/Kolkata")

    cors_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["http://localhost:3000", "http://localhost:5173"],
    )

    max_future_skew_seconds: int = Field(default=30, ge=0)
    max_backfill_age_hours: int = Field(default=72, ge=1)
    max_batch_size: int = Field(default=500, ge=1, le=5000)

    kalman_q: float = Field(default=0.5, gt=0.0)
    kalman_r: float = Field(default=2.0, gt=0.0)
    kalman_p0: float = Field(default=4.0, gt=0.0)
    kalman_late_r_multiplier: float = Field(default=4.0, ge=1.0)

    ws_heartbeat_seconds: int = Field(default=15, ge=1)
    analytics_provider: str = Field(default="")
    analytics_timeout_ms: int = Field(default=250, ge=1)

    @field_validator("cors_origins", mode="before")
    @classmethod
    def parse_cors_origins(cls, value: object) -> list[str]:
        """Accept either a JSON array or a comma-separated string."""
        if isinstance(value, list):
            return [str(v).strip() for v in value if str(v).strip()]
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                return []
            if stripped.startswith("["):
                parsed = json.loads(stripped)
                if isinstance(parsed, list):
                    return [str(v).strip() for v in parsed if str(v).strip()]
            return [part.strip() for part in stripped.split(",") if part.strip()]
        raise ValueError("CORS_ORIGINS must be a JSON list or comma-separated string")

    @property
    def tz(self) -> ZoneInfo:
        """Return the configured IANA timezone."""
        return ZoneInfo(self.timezone)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached Settings instance."""
    return Settings()
