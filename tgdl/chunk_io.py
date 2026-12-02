"""Acknowledged, cancel-safe writes to non-overlapping media ranges."""
from __future__ import annotations

import asyncio
from pathlib import Path

from tgdl.temp_cleanup import run_staging_write


class ChunkWriteError(OSError):
    """A local write failed; retrying via Telegram's direct transport won't help."""


def _write_block(path: Path, offset: int, data: memoryview) -> None:
    # One independent descriptor per operation (including its close).
    # Unbuffered I/O avoids acknowledging data still in Python's write buffer.
    with path.open("r+b", buffering=0) as handle:
        handle.seek(offset)
        while data:
            count = handle.write(data)
            if count is None or not 0 < count <= len(data):
                raise OSError("Incomplete staging write")
            data = data[count:]


class ChunkWriter:
    """Only one lane per file can hold a shared volume's staging seat."""

    def __init__(self, path: Path, *, retries: int) -> None:
        self._path = path
        self._retries = retries
        self._gate = asyncio.Lock()

    async def commit(self, offset: int, data: memoryview) -> None:
        # Retain this block until the worker has written AND closed it. On
        # error the file may contain a partial prefix; overwrite from the
        # original offset without refetching or counting progress twice.
        for attempt in range(self._retries + 1):
            try:
                # Take the file gate before reserving a volume seat. The
                # async write drains active I/O on cancellation before the
                # gate is released; a canceled waiter never starts writing.
                async with self._gate:
                    await run_staging_write(
                        _write_block, self._path, offset, data, path=self._path,
                    )
                return
            except OSError as exc:
                if attempt == self._retries:
                    raise ChunkWriteError(f"Staging write failed at offset {offset}: {exc}") from exc
                await asyncio.sleep(min(2 ** attempt, 8))
