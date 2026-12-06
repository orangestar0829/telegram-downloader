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

from tgdl import monitor_flow
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_idle import current_media_idle
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.monitor_rpc import monitor_media_requests


def test_already_cached_short_wait_uses_the_one_inline_wait(monkeypatch):
    slept = []
    async def no_sleep(delay):
        slept.append(delay)
        await asyncio.sleep(0)

    monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=no_sleep))

    async def run():
        client = DiagnosticTelegramClient(MemorySession(), 123, "x", request_retries=3)
        req = GetFileRequest(InputDocumentFileLocation(1, 2, b"x", ""), 0, 4096)
        client._flood_waited_requests[req.CONSTRUCTOR_ID] = time.time() + 8

        class Sender:
            def send(self, rpc, ordered=False):
                future = asyncio.get_running_loop().create_future()
                future.set_exception(FloodPremiumWaitError(rpc, capture=5))
                return future

        with monitor_media_requests(client, None), pytest.raises(FloodPremiumWaitError):
            await client._call(Sender(), req)
        assert slept == [8]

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
