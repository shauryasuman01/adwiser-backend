"""ADWISER backend application entry point."""

import asyncio

from app import config
from app.live import LiveManager, SnapshotCache
from app.live import router as live_router
import logging
import os
import uuid

import httpx

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.exceptions import RequestValidationError

from app.auth import AuthError, auth_error_handler

# Import all API routers.

from app.auth import router as auth_router
from app.auth import admin_router
from app.api import overview_router
from app.api import aps_router
from app.api import ap_detail_router
from app.api import clients_router
from app.api import client_detail_router
from app.history import router as client_history_router
from app.api import flows_router
from app.api import alerts_router
from app.api import events_router
from app.api import scheduler_router
from app.api import signal_router

# Database connections.

from app.db import create_pool, check_postgres

from app.db import create_client, check_influx, InfluxQueryError

# Background workers.

from app.workers import run_inventory_sync
from app.workers import run_association_sync

from app.workers import run_alert_evaluator



# -------------------------------------------------------
# Logging configuration
# -------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logging.getLogger("httpx").setLevel(
    logging.WARNING
)

logger = logging.getLogger(__name__)


# -------------------------------------------------------
# Application lifecycle
# -------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):

    logger.info("Starting ADWISER backend")

    pool = await create_pool()

    try:
        async with create_client() as client:

            await check_postgres(pool)

            try:
                await asyncio.wait_for(check_influx(client), timeout=5)
            except Exception:
                logger.warning("InfluxDB unavailable")

            app.state.pg_pool = pool
            app.state.influx_client = client

            app.state.live_cache = SnapshotCache()

            app.state.live_manager = LiveManager(
                app,
                normal_ms=config.LIVE_PUSH_INTERVAL_MS,
                fast_ms=config.LIVE_FAST_INTERVAL_MS,
                max_sockets=config.LIVE_MAX_SOCKETS_PER_USER,
                max_channels=config.LIVE_MAX_CHANNELS
            )

            stop_event = asyncio.Event()
            workers = []

            if config.ENABLE_BACKGROUND_WORKERS:

                workers = [
                    asyncio.create_task(
                        run_association_sync(
                            pool, client, stop_event
                        ),
                        name="association-sync"
                    ),
                    asyncio.create_task(
                        run_inventory_sync(
                            pool, client, stop_event,
                            interval_s=60
                        ),
                        name="inventory-sync"
                    ),
                    asyncio.create_task(
                        run_alert_evaluator(
                            pool, client, stop_event
                        ),
                        name="alert-evaluator"
                    ),
                ]

            def worker_finished(task):
                if task.cancelled() or stop_event.is_set():
                    return

                exc = task.exception()

                if exc is None:
                    logger.error(
                        "Background worker exited unexpectedly: %s",
                        task.get_name()
                    )
                else:
                    logger.error(
                        "Background worker failed: %s",
                        task.get_name(),
                        exc_info=(type(exc), exc, exc.__traceback__)
                    )

            for task in workers:
                task.add_done_callback(worker_finished)

            logger.info("ADWISER backend ready")

            try:
                yield

            finally:
                stop_event.set()

                # Stop new live computations before waiting for workers.
                # Both the database pool and HTTP client remain open until
                # all background tasks have been joined.
                try:
                    try:
                        await app.state.live_manager.close()
                    finally:
                        await app.state.live_cache.close()
                finally:
                    if workers:
                        _, pending = await asyncio.wait(
                            workers, timeout=15
                        )

                        for task in pending:
                            task.cancel()

                        await asyncio.gather(
                            *workers,
                            return_exceptions=True
                        )

    finally:
        await pool.close()
        logger.info("ADWISER backend stopped")


app = FastAPI(

    title="ADWISER Backend",

    description=(
        "ADWISER network monitoring and management API"
    ),

    version="1.0.0",

    lifespan=lifespan
)


# -------------------------------------------------------
# Register API routers
# -------------------------------------------------------

app.include_router(auth_router)

app.include_router(admin_router)

app.include_router(overview_router)

app.include_router(aps_router)

app.include_router(ap_detail_router)

app.include_router(clients_router)

app.include_router(client_detail_router)

app.include_router(client_history_router)

app.include_router(flows_router)

app.include_router(alerts_router)

app.include_router(events_router)

app.include_router(scheduler_router)

app.include_router(signal_router)
app.include_router(live_router)


# -------------------------------------------------------
# CORS configuration
# -------------------------------------------------------

allowed_origins = [

    s.strip()

    for s in os.getenv(
        'CORS_ORIGINS', ''
    ).split(',')

    if s.strip()
]


if allowed_origins:

    app.add_middleware(

        CORSMiddleware,

        allow_origins=allowed_origins,

        allow_credentials=True,

        allow_methods=[
            'GET',
            'POST',
            'PATCH',
            'DELETE'
        ],

        allow_headers=[
            'Content-Type'
        ]
    )


# -------------------------------------------------------
# Exception handling
# -------------------------------------------------------

app.add_exception_handler(
    AuthError,
    auth_error_handler
)


@app.exception_handler(RequestValidationError)
async def validation_error(
    request: Request,
    exc: RequestValidationError
):

    return JSONResponse(

        status_code=400,

        headers={
            'Cache-Control': 'no-store'
        },

        content={

            'error': {

                'code': 'INVALID_REQUEST',

                'message': 'Invalid request parameters.',

                'requestId': str(uuid.uuid4()),

                'retryable': False
            }
        }
    )


@app.exception_handler(InfluxQueryError)
@app.exception_handler(httpx.RequestError)
async def telemetry_error(request: Request, exc: Exception):
    # Do not expose SQL, telemetry identities or internal URLs to callers.
    logger.warning(
        "Telemetry query failed: %s", type(exc).__name__
    )

    return JSONResponse(
        status_code=503,
        headers={"Cache-Control": "no-store"},
        content={
            "error": {
                "code": "INFLUX_UNAVAILABLE",
                "message": "Telemetry source is unavailable.",
                "requestId": str(uuid.uuid4()),
                "retryable": True
            }
        }
    )


@app.exception_handler(Exception)
async def internal_error(
    request: Request,
    exc: Exception
):

    logger.exception(
        'Unhandled API error'
    )

    return JSONResponse(

        status_code=500,

        headers={
            'Cache-Control': 'no-store'
        },

        content={

            'error': {

                'code': 'INTERNAL_ERROR',

                'message': 'Internal server error.',

                'requestId': str(uuid.uuid4()),

                'retryable': True
            }
        }
    )


# -------------------------------------------------------
# Response caching policy
# -------------------------------------------------------

@app.middleware('http')
async def no_store(
    request: Request,
    call_next
):

    response = await call_next(request)

    if request.url.path.startswith('/api/v1'):

        response.headers[
            'Cache-Control'
        ] = 'no-store'

    return response


# -------------------------------------------------------
# Root endpoint
# -------------------------------------------------------

@app.get("/")
async def root():

    return {

        "service": "ADWISER Backend",

        "version": "1.0.0",

        "status": "running"
    }


# -------------------------------------------------------
# Health check
# -------------------------------------------------------

@app.get("/health")
async def health(request: Request):

    postgres, influx = await asyncio.gather(

        asyncio.wait_for(

            check_postgres(
                request.app.state.pg_pool
            ),

            timeout=5
        ),

        asyncio.wait_for(
            check_influx(
                request.app.state.influx_client
            ),
            timeout=5
        ),

        return_exceptions=True
    )

    postgres_ok = not isinstance(
        postgres,
        BaseException
    )

    influx_ok = not isinstance(
        influx,
        BaseException
    )

    healthy = postgres_ok and influx_ok

    return JSONResponse(

        status_code=200 if healthy else 503,

        content={

            "status": (
                "healthy"
                if healthy
                else "unhealthy"
            ),

            "postgres": (
                "connected"
                if postgres_ok
                else "unavailable"
            ),

            "influxdb": (
                "connected"
                if influx_ok
                else "unavailable"
            )
        }
    )


@app.get('/ready')
async def ready(request: Request):

    return await health(request)