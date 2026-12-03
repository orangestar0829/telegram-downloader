"""A backpressured output sink for Telethon's asynchronous file loop."""
from __future__ import annotations

from collections.abc import Callable
from contextlib import nullcontext
from pathlib import Path

from tgdl.chunk_io import ChunkWriter
from tgdl.media_idle import MediaIdle
from tgdl.temp_cleanup import prepare_staging_file, run_staging_write


class StreamWriter:
    """Own one private staged file, with at most one uncommitted network block."""

    def __init__(
        self, path: Path, idle: MediaIdle | None, *, on_restart: Callable[[], None],
    ) -> None:
        self.path = path
        self._idle = idle
        self._writer = ChunkWriter(path, retries=0)
        self._position = 0
        self._prepared = False
        self._on_restart = on_restart

    def tell(self) -> int:
        # Telethon calls this synchronously to issue its progress callback.
        return self._position

    async def _prepare(self) -> None:
        await run_staging_write(prepare_staging_file, self.path, 0, path=self.path)
        self._prepared = True

    async def write(self, block: bytes | memoryview) -> int:
        count = len(block)
        if not count:
            return 0
        # Data has arrived, so neither disk admission nor the write itself
        # should count as inactivity from Telegram.
        with self._idle.local_wait() if self._idle else nullcontext():
            if not self._prepared:
                await self._prepare()
            await self._writer.commit(self._position, memoryview(block))
            self._position += count
        return count

    async def restart(self) -> None:
        """Mirror path-mode Telethon when CDN transfer restarts at byte zero."""
        if not self._prepared:
            return
        with self._idle.local_wait() if self._idle else nullcontext():
            await self._prepare()
            self._position = 0
            self._on_restart()
