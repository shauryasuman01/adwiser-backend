"""Shared snapshot tasks for the legacy overview WebSocket."""

import asyncio
import logging
import time


logger = logging.getLogger(__name__)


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

            # Keep an in-flight build shareable even if its cache interval elapses.
            for cache_key, entry in list(self.entries.items()):
                expires, task = entry

                if task.done() and expires <= now:
                    self.entries.pop(cache_key)

            entry = self.entries.get(key)

            if entry is None:
                self.cache_misses += 1

                if len(self.entries) >= self.max_entries:
                    raise RuntimeError(
                        "Live snapshot cache is full"
                    )

                self.build_count += 1

                logger.info(
                    "Snapshot build #%d | hits=%d | misses=%d",
                    self.build_count,
                    self.cache_hits,
                    self.cache_misses
                )

                task = asyncio.create_task(
                    asyncio.wait_for(
                        builder(),
                        timeout=20
                    )
                )

                self.entries[key] = (now + interval, task)
            else:
                self.cache_hits += 1
                task = entry[1]

        try:
            # A disconnected caller must not cancel a build other callers share.
            return await asyncio.shield(task)
        except Exception:
            async with self.lock:
                current = self.entries.get(key)

                if current and current[1] is task:
                    self.entries.pop(key, None)

            raise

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
