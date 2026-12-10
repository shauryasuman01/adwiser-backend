# === services/live_registry ===
"""Allow only known read-only Monitor routes; match the browser's URLSearchParams."""
import re
from urllib.parse import parse_qsl, quote_plus, unquote, urlsplit

BASE = '/api/v1/adwiser'
QUERY = {'site', 'range', 'from', 'to', 'version', 'runId'}
ROUTE = re.compile(r'/(?:overview|scheduler|alerts|(?:aps|clients|flows)(?:/[A-Za-z0-9._:-]{1,100})?)\Z')


def form_encode(value):
    return quote_plus(value, safe='*').replace('~', '%7E')


def canonical_path(raw):
    if not isinstance(raw, str) or len(raw) > 300 or not raw.startswith('/') or raw.startswith('//'):
        return None
    if any(ord(c) < 32 or ord(c) == 127 for c in raw) or '\\' in raw or '#' in raw:
        return None
    try:
        parts = urlsplit(raw)
        decoded = unquote(parts.path, errors='strict')
        if parts.netloc or parts.scheme or not ROUTE.fullmatch(decoded):
            return None
        if decoded.count('/') != parts.path.count('/') or any(p in ('.', '..') for p in decoded.split('/')):
            return None
        if '%' in parts.path and not re.fullmatch(r'(?:[A-Za-z0-9/._:-]|%[0-9A-Fa-f]{2})+', parts.path):
            return None
        params = parse_qsl(parts.query, keep_blank_values=True, max_num_fields=6, errors='strict')
        keys = [k for k, _ in params]
        if len(set(keys)) != len(keys) or set(keys) - QUERY:
            return None
        if {'version', 'runId'} & set(keys) and decoded != '/scheduler':
            return None
        query = '&'.join(f'{form_encode(k)}={form_encode(v)}' for k, v in sorted(params))
        return parts.path + ('?' + query if query else '')
    except (ValueError, UnicodeError):
        return None


def interval_seconds(path, permissions, normal_ms=5000, fast_ms=1000):
    params = dict(parse_qsl(urlsplit(path).query))
    if params.get('range', 'live') != 'live':
        # Historical queries are expensive and do not require one-second updates.
        return max(normal_ms / 1000, 60)

    return (fast_ms if 'resolution.1s' in permissions else normal_ms) / 1000


# === services/live_cache ===
"""Shared snapshot tasks for the legacy overview WebSocket."""

import asyncio
import logging
import time


logger = logging.getLogger(__name__)

# Shared by both legacy and generalized WebSocket routes.
# The database layer independently limits InfluxDB query concurrency.
LIVE_BUILD_SLOTS = asyncio.Semaphore(2)


def access_key(session):
    """Immutable authorization context for a live snapshot.

    Include identity and role, not merely the permission set. The optional
    siteIds field is used when site-scoped authorization is provided.
    """
    user = session.get('user') or {}
    sites = session.get('siteIds')

    return (
        str(user.get('userId')),
        user.get('role'),
        tuple(sorted(session.get('permissions') or [])),
        None if sites is None else tuple(sorted(sites))
    )


class SnapshotCache:
    """Reuse an in-flight build or a recent result for the same snapshot key."""

    def __init__(self, max_entries=128):
        self.entries = {}
        self.lock = asyncio.Lock()
        self.max_entries = max_entries

        self.cache_hits = 0
        self.cache_misses = 0
        self.build_count = 0

    async def get(self, key, interval, builder):
        async with self.lock:
            now = time.monotonic()

            # Never evict a running build or give out an expired result.
            for cache_key, (expires, task) in list(self.entries.items()):
                if task.done() and expires <= now:
                    self.entries.pop(cache_key, None)

            entry = self.entries.get(key)

            if entry is None:
                self.cache_misses += 1

                if len(self.entries) >= self.max_entries:
                    # Reclaim the oldest completed entry before rejecting work.
                    completed = [
                        (expires, cache_key)
                        for cache_key, (expires, task) in self.entries.items()
                        if task.done()
                    ]

                    if completed:
                        _, oldest = min(completed, key=lambda item: item[0])
                        self.entries.pop(oldest, None)
                    else:
                        raise RuntimeError("Live snapshot cache is full")

                self.build_count += 1

                async def build():
                    async with LIVE_BUILD_SLOTS:
                        return await builder()

                task = asyncio.create_task(
                    asyncio.wait_for(build(), timeout=60),
                    name='legacy-live-snapshot'
                )

                # Expiry is set after completion, not when a slow build starts.
                self.entries[key] = (float('inf'), task)

                def finished(done):
                    current = self.entries.get(key)

                    if done.cancelled():
                        failed = True
                    else:
                        # Observe exceptions even if all waiting clients left.
                        failed = done.exception() is not None

                    if current and current[1] is done:
                        if failed:
                            self.entries.pop(key, None)
                        else:
                            self.entries[key] = (
                                time.monotonic() + interval, done
                            )

                task.add_done_callback(finished)
            else:
                self.cache_hits += 1
                task = entry[1]

        # Disconnecting one waiter must not cancel a shared build.
        return await asyncio.shield(task)


    async def close(self):
        async with self.lock:
            tasks = [task for _, task in self.entries.values()]
            self.entries.clear()

        for task in tasks:
            if not task.done():
                task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True
        )

        logger.info(
            "Final cache statistics | builds=%d | hits=%d | misses=%d",
            self.build_count,
            self.cache_hits,
            self.cache_misses
        )


# === services/live_manager ===
"""Process-local subscription channels; existing REST routes remain authoritative."""
import asyncio
import logging
from dataclasses import dataclass, field
from typing import Optional
import httpx
pass

logger = logging.getLogger(__name__)


def error_message(path, status, code, message):
    return {'type': 'error', 'path': path, 'status': status,
            'error': {'code': code, 'message': message, 'retryable': status >= 500}}


@dataclass(eq=False)
class Subscriber:
    user_id: str
    token: str
    permissions: tuple
    authorization: tuple
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=1))
    channel: Optional[tuple] = None


@dataclass
class Channel:
    key: tuple
    path: str
    interval: float
    peers: set = field(default_factory=set)
    task: Optional[asyncio.Task] = None
    last: Optional[dict] = None
    last_at: float = 0


class LiveManager:
    def __init__(self, app, normal_ms=5000, fast_ms=1000, max_sockets=10, max_channels=128):
        self.app = app
        self.normal_ms, self.fast_ms = normal_ms, fast_ms
        self.max_sockets, self.max_channels = max_sockets, max_channels
        self.channels = {}
        self.counts = {}
        self.tasks = set()
        self.builds = 0
        self.closed = False

    def reserve(self, user_id):
        if self.closed or self.counts.get(user_id, 0) >= self.max_sockets:
            return False
        self.counts[user_id] = self.counts.get(user_id, 0) + 1
        return True

    def release(self, user_id):
        n = self.counts.get(user_id, 1) - 1
        if n > 0:
            self.counts[user_id] = n
        else:
            self.counts.pop(user_id, None)

    @staticmethod
    def offer(peer, message):
        # Keep only the newest update, but never replace a termination.
        if peer.queue.full():
            previous = peer.queue.get_nowait()
            if previous.get('type') == '_session_ended':
                peer.queue.put_nowait(previous)
                return

        peer.queue.put_nowait(message)

    def leave(self, peer):
        key, peer.channel = peer.channel, None
        while not peer.queue.empty():
            peer.queue.get_nowait()
        channel = self.channels.get(key)
        if channel:
            channel.peers.discard(peer)
            if not channel.peers:
                self.channels.pop(key, None)
                if channel.task:
                    channel.task.cancel()

    def join(self, peer, path):
        key = (path, peer.authorization)
        if peer.channel == key:
            return True
        self.leave(peer)
        if self.closed:
            return False
        channel = self.channels.get(key)
        if channel is None:
            if len(self.channels) >= self.max_channels:
                return False
            channel = Channel(key, path, interval_seconds(path, peer.permissions, self.normal_ms, self.fast_ms))
            self.channels[key] = channel
        channel.peers.add(peer)
        peer.channel = key
        if channel.task is None:
            channel.task = asyncio.create_task(self.run(channel), name='live-channel')
            self.tasks.add(channel.task)

            def finished(task):
                self.tasks.discard(task)
                if not task.cancelled():
                    exc = task.exception()
                    if exc is not None:
                        logger.error(
                            'Live channel stopped unexpectedly',
                            exc_info=(type(exc), exc, exc.__traceback__)
                        )

            channel.task.add_done_callback(finished)
        elif channel.last and asyncio.get_running_loop().time() - channel.last_at < channel.interval:
            self.offer(peer, channel.last)
        return True

    async def compute(self, channel):
        # Only peers belonging to the same user and authorization context
        # share a computation. REST routes remain authoritative.
        for peer in tuple(channel.peers):
            if peer.channel != channel.key:
                continue
            try:
                async def build():
                    async with LIVE_BUILD_SLOTS:
                        async with httpx.AsyncClient(
                            transport=httpx.ASGITransport(
                                app=self.app, raise_app_exceptions=False
                            ),
                            base_url='http://internal'
                        ) as client:
                            return await client.get(
                                BASE + channel.path,
                                headers={
                                    'cookie': f'adw_session={peer.token}',
                                    'accept': 'application/json'
                                }
                            )

                response = await asyncio.wait_for(build(), timeout=60)
                self.builds += 1
                if response.status_code == 401:
                    self.offer(peer, {'type': '_session_ended'})
                    continue
                body = response.json()
                if response.status_code != 200:
                    # Permission errors may be representative-specific; do not share them.
                    if response.status_code == 403:
                        self.offer(peer, error_message(channel.path, 403, 'FORBIDDEN', 'Insufficient permission.'))
                        continue
                    return {'type': 'error', 'path': channel.path, 'status': response.status_code,
                            'error': body.get('error') if isinstance(body, dict) else None}
                if not isinstance(body, dict) or not isinstance(body.get('meta'), dict) or 'data' not in body:
                    return error_message(channel.path, 503, 'API_UNAVAILABLE', 'Unexpected API response.')
                meta = body['meta']
                if (
                    tuple(sorted(meta.get('permissions', []))) != peer.permissions
                    or str((meta.get('user') or {}).get('userId')) != peer.user_id
                    or (meta.get('user') or {}).get('role') != peer.authorization[1]
                ):
                    self.offer(peer, {'type': '_session_ended'})
                    continue
                payload = {**body, 'meta': {k: v for k, v in meta.items() if k not in ('user', 'permissions')}}
                return {'type': 'update', 'path': channel.path, 'payload': payload, 'intervalMs': int(channel.interval * 1000)}
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception('Live screen computation failed')
                return error_message(channel.path, 503, 'API_UNAVAILABLE', 'Live update failed.')
        return None

    async def run(self, channel):
        clock = asyncio.get_running_loop().time
        try:
            while channel.peers and not self.closed:
                start = clock()
                message = await self.compute(channel)
                if message is not None:
                    if message['type'] == 'update':
                        channel.last, channel.last_at = message, clock()
                    else:
                        channel.last = None
                    for peer in tuple(channel.peers):
                        if peer.channel == channel.key:
                            self.offer(peer, message)
                # Avoid a tight retry loop when the database is overloaded.
                delay = max(1.0, channel.interval - (clock() - start))
                if message is None or message.get('type') != 'update':
                    delay = max(delay, 5.0)

                await asyncio.sleep(delay)
        finally:
            if self.channels.get(channel.key) is channel:
                self.channels.pop(channel.key, None)

    async def close(self):
        self.closed = True
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.channels.clear()
        self.counts.clear()
        logger.info('Live screen REST computations: %d', self.builds)


# === routes/live ===
import asyncio
import logging
import time
import json

from fastapi import (
    APIRouter,
    WebSocket,
    WebSocketDisconnect
)

from app import config as env

from app.api import overview

from app.auth import get_current_user, session_response

from app.auth import AuthError
from fastapi.responses import JSONResponse
pass
pass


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
                manager.fast_ms
                if "resolution.1s" in permissions
                else manager.normal_ms
            ) / 1000

            # Share only across tabs with the same authorization context.
            authorization = access_key(session)

            cache_key = (
                "overview",
                ws.query_params.get("site"),
                authorization
            )

            async def builder():

                response = await overview(ws, user)
                snapshot = json.loads(response.body)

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

                if access_key(fresh_session) != authorization:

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
    token = ws.cookies.get('adw_session')
    if not token:
        await _deny(ws, 401)
        return

    peer = Subscriber(
        str(user['user_id']),
        token,
        tuple(sorted(session['permissions'])),
        access_key(session)
    )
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
        return access_key(fresh) == peer.authorization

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