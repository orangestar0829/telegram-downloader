"""Idle deadline for a monitored media read, excluding explicit/local waits."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TypeVar

from telethon.errors import (
    FloodPremiumWaitError, FloodTestPhoneWaitError, FloodWaitError, SlowModeWaitError,
)

from tgdl.monitor_rpc import MediaFetchTimeout

MEDIA_IDLE_SECONDS = 90.0
T = TypeVar("T")
_current: ContextVar[tuple[object, MediaIdle] | None] = ContextVar("media_idle", default=None)


class MediaIdleTimeout(MediaFetchTimeout):
    """The downloader stopped an idle transfer, not a Telegram RPC error."""


class MediaIdle:
    def __init__(self, client: object, seconds: float | None = None):
        self.client = client
        self.seconds = MEDIA_IDLE_SECONDS if seconds is None else seconds
        self.loop = asyncio.get_running_loop()
        self.expired = self.loop.create_future()
        self.timer: asyncio.TimerHandle | None = None
        self.active = False
        self.in_local_wait = False
        self.server_wait_until = 0.0

    def _disarm(self) -> None:
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None

    def _expire(self) -> None:
        if self.active and not self.expired.done():
            self.expired.set_result(None)

    def _arm(self, remaining: float | None = None) -> None:
        self._disarm()
        if self.active and not self.in_local_wait and not self.expired.done():
            at = max(self.loop.time(), self.server_wait_until) + (self.seconds if remaining is None else remaining)
            self.timer = self.loop.call_at(at, self._expire)

    def server_wait(self, seconds: float) -> None:
        if self.active and seconds > 0:
            self.server_wait_until = max(self.server_wait_until, self.loop.time() + seconds)
            self._arm()

    @contextmanager
    def local_wait(self, *, progress: bool = True) -> Iterator[None]:
        # The normal Telethon path invokes this sequentially. It has already
        # delivered these bytes; a cooperative pause or pacing is not idle.
        # Duplicate / zero-byte callbacks may pause locally, but cannot buy
        # another full network deadline without delivering additional bytes.
        remaining = (None if progress or self.timer is None else
                     max(0.0, self.timer.when() - max(self.loop.time(), self.server_wait_until)))
        self.in_local_wait = True
        self._disarm()
        try:
            yield
        finally:
            self.in_local_wait = False
            self._arm(remaining)

    async def run(self, download: Awaitable[T]) -> T:
        self.active = True
        token = _current.set((self.client, self))
        self._arm()
        task = asyncio.ensure_future(download)
        try:
            await asyncio.wait((task, self.expired), return_when=asyncio.FIRST_COMPLETED)
            if task.done():
                return task.result()
            raise MediaIdleTimeout(f"等待媒体数据超过 {self.seconds:g} 秒（本地空闲超时）")
        finally:
            self.active = False
            self._disarm()
            self.expired.cancel()
            _current.reset(token)
            if not task.done():
                task.cancel()
            # Join before the caller can remove staging or release the slot.
            # Also consume a coincident exception during external cancellation.
            await asyncio.gather(task, return_exceptions=True)


def current_media_idle(client: object) -> MediaIdle | None:
    scope = _current.get()
    if scope is not None and scope[0] is client and scope[1].active:
        return scope[1]
    return None



def defer_server_wait(idle: MediaIdle, future: asyncio.Future) -> None:
    if future.cancelled():
        return
    error = future.exception()
    if isinstance(error, (FloodWaitError, FloodPremiumWaitError, SlowModeWaitError, FloodTestPhoneWaitError)):
        idle.server_wait(max(1, error.seconds))
