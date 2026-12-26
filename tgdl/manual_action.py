"""One click owns one account, even if the Tk account selector later changes."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import threading

from tgdl.accounts import DEFAULT_ACCOUNT
from tgdl.errors import TGDLInputError


@dataclass(eq=False)
class ManualAction:
    account: str
    client: object
    runtime: object
    settings: object
    # Drain and interrupt are distinct: allowing an active file to publish
    # must not allow another file to start.
    stop: threading.Event = field(default_factory=threading.Event)
    interrupted: threading.Event = field(default_factory=threading.Event)
    task: asyncio.Task | None = None
    transfer: bool = False

    def current(self, app, *, draining=False):
        if self.account == DEFAULT_ACCOUNT:
            return app.client is self.client
        runtime = self.runtime
        if (runtime is None or app._extra_runtimes.get(self.account) is not runtime
                or self.client is None or runtime.client is not self.client):
            return False
        if runtime.stop_event.is_set():
            return (draining and getattr(runtime, "_manual_drain_requested", False)
                    and (runtime.status.startswith("已连接") or runtime.status == "正在停止"))
        return runtime.status.startswith("已连接")

    async def bind(self, app):
        if self.interrupted.is_set() or getattr(app, "_closing", False):
            raise asyncio.CancelledError
        if self.account == DEFAULT_ACCOUNT:
            # Only the original account may restore via the original client path.
            if self.client is None:
                self.client = await app._ensure_client()
            if self.settings is None:
                self.settings = app.settings
        if not self.current(app) or self.client is None:
            raise TGDLInputError("当前账号的连接已改变，请恢复登录后重试")

    def cancel(self):
        self.stop.set()
        if self.interrupted.is_set():
            return
        self.interrupted.set()
        task = self.task
        if task is not None:
            def interrupt():
                if not task.done() and not getattr(task, "cancelling", lambda: 0)():
                    task.cancel()
            task.get_loop().call_soon_threadsafe(interrupt)
