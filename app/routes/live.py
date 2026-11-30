import asyncio
import logging
import time
import json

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
from fastapi.responses import JSONResponse
from app.services.live_registry import canonical_path
from app.services.live_manager import Subscriber, error_message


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

    manager = ws.app.state.live_manager
    user_id = str(user["user_id"])
    if not manager.reserve(user_id):
        await _deny(ws, 429)
        return
    try:
        await ws.accept()
    except BaseException:
        manager.release(user_id)
        raise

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

        manager.release(user_id)
        logger.info(
            "Overview WebSocket disconnected"
        )


# Generalized subscription protocol; legacy /ws/overview remains available.
async def _deny(ws, status):
    if 'websocket.http.response' in ws.scope.get('extensions', {}):
        await ws.send_denial_response(JSONResponse({'error': {'code': 'LIVE_REJECTED'}}, status_code=status))
    else:
        await ws.close(code=1008)


@router.websocket('/live')
async def live_screens(ws: WebSocket):
    # Explicit allowlist avoids trusting attacker-controlled forwarded headers.
    if ws.headers.get('origin') not in env.WS_ALLOWED_ORIGINS:
        await _deny(ws, 403)
        return
    try:
        user = await asyncio.wait_for(get_current_user(ws), timeout=10)
        if user is None:
            await _deny(ws, 401)
            return
        session = await asyncio.wait_for(session_response(ws.app.state.pg_pool, user), timeout=10)
    except Exception:
        await _deny(ws, 503)
        return
    manager = ws.app.state.live_manager
    peer = Subscriber(str(user['user_id']), ws.cookies['adw_session'], tuple(sorted(session['permissions'])))
    if not manager.reserve(peer.user_id):
        await _deny(ws, 429)
        return
    reader = update = None
    clock = asyncio.get_running_loop().time
    command_times = []

    async def send(message):
        await asyncio.wait_for(ws.send_json(message), timeout=5)

    async def revalidate():
        current = await asyncio.wait_for(get_current_user(ws), timeout=10)
        if current is None or str(current['user_id']) != peer.user_id:
            return False
        fresh = await asyncio.wait_for(session_response(ws.app.state.pg_pool, current), timeout=10)
        # Force a new login when grants change: client must rebuild its own UI permissions.
        return tuple(sorted(fresh['permissions'])) == peer.permissions

    try:
        await ws.accept()
        await send({'type': 'ready', 'intervalMs': manager.normal_ms})
        reader = asyncio.create_task(ws.receive())
        update = asyncio.create_task(peer.queue.get())
        while True:
            done, _ = await asyncio.wait((reader, update), timeout=60, return_when=asyncio.FIRST_COMPLETED)
            if not done:
                if not await revalidate():
                    await ws.close(code=4401, reason='Session or permissions changed')
                    return
                continue
            if reader in done:
                event = reader.result()
                if event['type'] == 'websocket.disconnect':
                    return
                raw = event.get('text')
                if raw is None or len(raw.encode('utf-8')) > 4096:
                    await ws.close(code=1009)
                    return
                now = clock()
                command_times = [t for t in command_times if now - t < 1]
                if len(command_times) >= 10:
                    await ws.close(code=1008, reason='Too many commands')
                    return
                command_times.append(now)
                try:
                    message = json.loads(raw)
                except ValueError:
                    message = None
                if not isinstance(message, dict):
                    await send(error_message(None, 400, 'INVALID_REQUEST', 'Messages must be JSON objects.'))
                elif message.get('type') in ('subscribe', 'unsubscribe'):
                    # Drop any old in-flight queue read on navigation/unsubscribe.
                    update.cancel()
                    await asyncio.gather(update, return_exceptions=True)
                    if message['type'] == 'unsubscribe':
                        manager.leave(peer)
                    else:
                        path = canonical_path(message.get('path'))
                        if path is None:
                            manager.leave(peer)
                            await send(error_message(message.get('path') if isinstance(message.get('path'), str) else None, 400, 'INVALID_REQUEST', 'This screen has no live updates.'))
                        elif not await revalidate():
                            await ws.close(code=4401, reason='Session or permissions changed')
                            return
                        elif path.split('?')[0] == '/scheduler' and 'scheduler.view' not in peer.permissions:
                            manager.leave(peer)
                            await send(error_message(path, 403, 'FORBIDDEN', 'Insufficient permission.'))
                        elif not manager.join(peer, path):
                            await send(error_message(path, 503, 'API_UNAVAILABLE', 'Live channel limit reached.'))
                    update = asyncio.create_task(peer.queue.get())
                else:
                    await send(error_message(None, 400, 'INVALID_REQUEST', 'Unknown message type.'))
                reader = asyncio.create_task(ws.receive())
            # reader handling may have replaced update; avoid emitting an old screen.
            if update in done:
                message = update.result()
                update = asyncio.create_task(peer.queue.get())
                if message.get('type') == '_session_ended' or not await revalidate():
                    await ws.close(code=4401, reason='Session or permissions changed')
                    return
                if peer.channel and message.get('path') == peer.channel[0]:
                    await send(message)
    except WebSocketDisconnect:
        pass
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception('Live connection failed')
        try:
            await ws.close(code=1011)
        except Exception:
            pass
    finally:
        manager.leave(peer)
        manager.release(peer.user_id)
        tasks = [t for t in (reader, update) if t is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
