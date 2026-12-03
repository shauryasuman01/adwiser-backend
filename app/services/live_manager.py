"""Process-local subscription channels; existing REST routes remain authoritative."""
import asyncio
import logging
from dataclasses import dataclass, field
from typing import Optional
import httpx
from app.services.live_registry import BASE, interval_seconds

logger = logging.getLogger(__name__)


def error_message(path, status, code, message):
    return {'type': 'error', 'path': path, 'status': status,
            'error': {'code': code, 'message': message, 'retryable': status >= 500}}


@dataclass(eq=False)
class Subscriber:
    user_id: str
    token: str
    permissions: tuple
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
        # A slow peer gets the latest snapshot, never an unbounded backlog.
        if peer.queue.full():
            peer.queue.get_nowait()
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
        key = (path, peer.permissions)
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
            channel.task.add_done_callback(self.tasks.discard)
        elif channel.last and asyncio.get_running_loop().time() - channel.last_at < channel.interval:
            self.offer(peer, channel.last)
        return True

    async def compute(self, channel):
        # Each request gets a separate client/cookie jar; no session state is shared.
        # The representative's permissions must match the actual REST response.
        for peer in tuple(channel.peers):
            if peer.channel != channel.key:
                continue
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app, raise_app_exceptions=False), base_url='http://internal') as client:
                    response = await asyncio.wait_for(client.get(BASE + channel.path, headers={'cookie': f'adw_session={peer.token}', 'accept': 'application/json'}), timeout=60)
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
                if tuple(sorted(meta.get('permissions', []))) != channel.key[1] or str((meta.get('user') or {}).get('userId')) != peer.user_id:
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
                            # Never overwrite a queued session termination.
                            if not peer.queue.empty():
                                queued = peer.queue.get_nowait()
                                if queued.get('type') == '_session_ended':
                                    peer.queue.put_nowait(queued)
                                    continue
                            self.offer(peer, message)
                await asyncio.sleep(max(0.05, channel.interval - (clock() - start)))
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
