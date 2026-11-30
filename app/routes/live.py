import asyncio
import logging
import time

from fastapi import (
    APIRouter,
    WebSocket,
    WebSocketDisconnect
)

from app.config import env

from app.routes.overview import build_overview

from app.services.session import (
    get_current_user,
    session_response
)

from app.middleware.auth import AuthError


router = APIRouter(
    prefix="/api/v1/adwiser",
    tags=["Live"]
)

logger = logging.getLogger(__name__)


@router.websocket("/ws/overview")
async def live_overview(ws: WebSocket):

    # Validate browser origin

    origin = ws.headers.get("origin")

    if origin not in env.WS_ALLOWED_ORIGINS:

        await ws.close(code=1008)
        return

    # WebSocket supports live range only

    if ws.query_params.get("range", "live") != "live":

        await ws.close(code=1008)
        return

    if set(ws.query_params) - {"site", "range"}:

        await ws.close(code=1008)
        return

    # Validate session before accepting connection

    user = await get_current_user(ws)

    if not user:

        await ws.close(code=1008)
        return

    await ws.accept()

    logger.info("Overview WebSocket connected")

    async def send(message):

        await asyncio.wait_for(
            ws.send_json(message),
            timeout=5
        )

    async def stream():
        last_generated_at = None

        while True:

            started = time.monotonic()

            # Revalidate existing session

            user = await get_current_user(ws)

            if not user:

                await ws.close(code=1008)
                return

            session = await session_response(
                ws.app.state.pg_pool,
                user
            )

            permissions = session["permissions"]

            # Respect user permissions

            interval = (
                1
                if "resolution.1s" in permissions
                else 5
            )

            # Cache grouped by site and permissions

            cache_key = (
                "overview",
                ws.query_params.get("site"),
                tuple(sorted(permissions))
            )

            async def builder():

                snapshot = await build_overview(
                    ws,
                    session
                )

                # Remove user-specific identity
                # before sharing the snapshot

                snapshot["meta"].pop(
                    "user",
                    None
                )

                return snapshot

            try:

                snapshot = (
                    await ws.app.state.live_cache.get(
                        cache_key,
                        interval,
                        builder
                    )
                )

                # Revalidate after computation

                current_user = (
                    await get_current_user(ws)
                )

                if not current_user:

                    await ws.close(code=1008)
                    return

                fresh_session = (
                    await session_response(
                        ws.app.state.pg_pool,
                        current_user
                    )
                )

                # Do not send outdated permissions

                if set(
                    fresh_session["permissions"]
                ) != set(permissions):

                    continue

                # Attach this connection's identity

                payload = {
                    **snapshot,
                    "meta": {
                        **snapshot["meta"],
                        "user": fresh_session["user"],
                        "permissions": (
                            fresh_session["permissions"]
                        )
                    }
                }

                generated_at = payload["meta"]["generatedAt"]

                if generated_at == last_generated_at:

                     await asyncio.sleep(0.05)
                     continue

                await send({
                    "type": "snapshot",
                    "payload": payload
                })

                last_generated_at = generated_at

            except AuthError:

                logger.warning(
                    "Overview snapshot unavailable"
                )

                await send({
                    "type": "unavailable",
                    "message": (
                        "Overview data unavailable"
                    )
                })

            except WebSocketDisconnect:

                return

            except Exception:

                logger.exception(
                    "WebSocket snapshot failed"
                )

                await send({
                    "type": "unavailable"
                })

            elapsed = time.monotonic() - started

            await asyncio.sleep(
                max(0.05, interval - elapsed)
            )

    async def receive():

        while True:

            message = await ws.receive()

            if (
                message["type"]
                == "websocket.disconnect"
            ):

                return

            # This endpoint is server-push only

            await ws.close(code=1008)
            return

    tasks = [
        asyncio.create_task(stream()),
        asyncio.create_task(receive())
    ]

    try:

        await asyncio.wait(
            tasks,
            return_when=asyncio.FIRST_COMPLETED
        )

    finally:

        for task in tasks:

            task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True
        )

        logger.info(
            "Overview WebSocket disconnected"
        )
