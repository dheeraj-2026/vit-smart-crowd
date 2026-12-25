"""FastAPI application factory and lifespan hooks."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.core.clock import Clock, SystemClock
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.db.session import dispose_db, init_db
from app.routers.health import router as health_router
from app.routers.ingest import router as ingest_router
from app.routers.venues import router as venues_router
from app.routers.ws import router as ws_router
from app.services.analytics_interface import load_provider_from_spec
from app.services.broadcaster import LiveBroadcaster
from app.services.midnight_reset import midnight_reset_loop, run_midnight_reset_once

logger = logging.getLogger(__name__)


def create_app(
    settings: Settings | None = None,
    *,
    clock: Clock | None = None,
) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    cfg = settings or get_settings()
    app_clock: Clock = clock or SystemClock()
    configure_logging(cfg.log_level)

    broadcaster = LiveBroadcaster()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        _engine, session_factory = init_db(cfg)
        stop_event = asyncio.Event()

        # Load optional analytics provider plugin without touching router code
        if cfg.analytics_provider:
            try:
                load_provider_from_spec(cfg.analytics_provider)
            except Exception:
                logger.exception(
                    "Failed to load ANALYTICS_PROVIDER=%r; continuing without analytics plugin",
                    cfg.analytics_provider,
                )

        # Missed-midnight catch-up on startup
        startup_reset_ok = False
        try:
            async with session_factory() as session:
                await run_midnight_reset_once(
                    session,
                    clock=app_clock,
                    settings=cfg,
                    broadcaster=broadcaster,
                )
            startup_reset_ok = True
        except Exception:
            logger.exception(
                "Missed-midnight catch-up failed on startup; background loop will retry"
            )

        reset_task = asyncio.create_task(
            midnight_reset_loop(
                session_factory,
                clock=app_clock,
                settings=cfg,
                broadcaster=broadcaster,
                stop_event=stop_event,
                initial_retry=not startup_reset_ok,
            )
        )
        try:
            yield
        finally:
            stop_event.set()
            reset_task.cancel()
            await asyncio.gather(reset_task, return_exceptions=True)
            await dispose_db()

    application = FastAPI(
        title="VIT Smart Crowd Management Backend",
        version="0.1.0",
        lifespan=lifespan,
    )
    application.state.broadcaster = broadcaster

    if cfg.cors_origins:
        application.add_middleware(
            CORSMiddleware,
            allow_origins=cfg.cors_origins,
            allow_credentials=True,
            allow_methods=["GET", "POST", "OPTIONS"],
            allow_headers=["*"],
        )

    application.include_router(health_router)
    application.include_router(ingest_router)
    application.include_router(venues_router)
    application.include_router(ws_router)
    return application


app = create_app()
