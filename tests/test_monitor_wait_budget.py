"""A cached or late Telegram wait is still a wait, not lost media progress."""
import asyncio
import time
from types import SimpleNamespace

import pytest
from telethon.client import users
from telethon.errors import FloodPremiumWaitError
from telethon.sessions import MemorySession
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import InputDocumentFileLocation

from tgdl import client as client_module, monitor_flow
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_idle import current_media_idle
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.monitor_rpc import monitor_media_requests


def test_already_cached_short_wait_counts_toward_the_bounded_inline_total(monkeypatch):
    slept = []
    now = [time.monotonic()]
    wall = time.time() - now[0]
    async def no_sleep(delay):
        slept.append(delay)
        now[0] += delay
        await asyncio.sleep(0)

    monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=no_sleep))
    monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: now[0] + wall))
    monkeypatch.setattr(client_module, "asyncio", SimpleNamespace(sleep=no_sleep, Lock=asyncio.Lock))

    async def run():
        client = DiagnosticTelegramClient(MemorySession(), 123, "x", request_retries=3)
        client._tgdl_media_waits._clock = lambda: now[0]
        client._tgdl_media_waits._wall_clock = lambda: now[0] + wall
        req = GetFileRequest(InputDocumentFileLocation(1, 2, b"x", ""), 0, 4096)
        client._flood_waited_requests[req.CONSTRUCTOR_ID] = now[0] + wall + 8

        class Sender:
            def send(self, rpc, ordered=False):
                future = asyncio.get_running_loop().create_future()
                future.set_exception(FloodPremiumWaitError(rpc, capture=5))
                return future

        with monitor_media_requests(client, None), pytest.raises(FloodPremiumWaitError):
            await client._call(Sender(), req)
        # The foreign cached wait is slept once, then each raw 5s response is
        # waited out until the total would exceed the monitored budget.
        assert slept[0] == 8 and slept[1:] == pytest.approx([5] * 10)
        assert sum(slept) <= client_module.MONITOR_INLINE_WAIT_BUDGET

    asyncio.run(run())


def test_late_reply_in_chunk_respects_server_wait_without_restarting_block(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor_flow, "CHUNK_IDLE_TIMEOUT", .1)
    monkeypatch.setattr(monitor_flow, "CHUNK_RETRIES", 0)
    replies = []

    class Client:
        async def iter_download(self, *args, **kwargs):
            replies.append(True)
            await asyncio.sleep(.05)
            # DiagnosticTelegramClient's sender callback delivers a genuine
            # wait to this one block, not to a sibling lane or account.
            idle = current_media_idle(self)
            if idle is not None:
                idle.server_wait(.2)
            await asyncio.sleep(.12)
            yield b"x"

    async def run():
        flow = MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1)
        output = await monitor_flow.monitor_download_document(
            Client(), SimpleNamespace(size=1), tmp_path / "partial", flow,
        )
        assert output.read_bytes() == b"x" and len(replies) == 1

    asyncio.run(run())
