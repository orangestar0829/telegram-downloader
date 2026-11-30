import asyncio
import contextlib
from types import SimpleNamespace

import pytest
from telethon.errors import FloodPremiumWaitError, FloodWaitError

from tgdl.client import DiagnosticTelegramClient
from tgdl import downloader
from tgdl.media_idle import MediaIdle, MediaIdleTimeout, current_media_idle


def test_local_wait_can_outlast_deadline_and_only_that_download_is_cancelled():
    async def scenario():
        client = object()
        idle = MediaIdle(client, 0.05)
        entered, resume, cancelled = (asyncio.Event() for _ in range(3))

        async def download():
            assert current_media_idle(client) is idle
            with idle.local_wait():
                entered.set()
                await resume.wait()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

        task = asyncio.create_task(idle.run(download()))
        await asyncio.wait_for(entered.wait(), 1)
        assert current_media_idle(client) is None
        await asyncio.sleep(0.10)
        assert not task.done()
        resume.set()
        with pytest.raises(MediaIdleTimeout, match="本地空闲"):
            await asyncio.wait_for(task, 1)
        assert cancelled.is_set() and current_media_idle(client) is None

    asyncio.run(scenario())


def test_raw_server_wait_extends_only_the_scoped_download():
    async def scenario():
        client = DiagnosticTelegramClient(None, 1, "hash")

        class Sender:
            def send(self, request, *, ordered=False):
                future = asyncio.get_running_loop().create_future()
                future.set_exception(FloodPremiumWaitError(request=request, capture=1))
                return future

        sender = Sender()
        client._tgdl_observe_sender(sender)
        waiting = asyncio.Event()

        async def download():
            with contextlib.suppress(FloodPremiumWaitError):
                await sender.send(object())
            waiting.set()
            await asyncio.sleep(0.12)
            return "ok"

        task = asyncio.create_task(MediaIdle(client, 0.05).run(download()))
        await asyncio.wait_for(waiting.wait(), 1)
        unrelated = MediaIdle(client, 0.05)
        with pytest.raises(MediaIdleTimeout):
            await unrelated.run(asyncio.sleep(0.25))
        assert await task == "ok"

    asyncio.run(scenario())


@pytest.mark.parametrize("reply,missing", [
    (None, True), (SimpleNamespace(date=1), False), (OSError("offline"), False),
    ("hang", False),
])
def test_recheck_is_a_single_bounded_read(monkeypatch, reply, missing):
    async def scenario():
        calls, logs = [], []

        async def get(entity, ids):
            calls.append((entity, ids))
            if reply == "hang":
                await asyncio.Future()
            if isinstance(reply, BaseException):
                raise reply
            return reply

        monkeypatch.setattr(downloader, "MEDIA_RECHECK_SECONDS", 0.02)
        result = await downloader.recheck_missing_media(
            SimpleNamespace(get_messages=get), "peer", 502065, log=logs.append,
        )
        assert result is missing and calls == [("peer", 502065)]
        if reply == "hang" or isinstance(reply, BaseException):
            assert logs and "不判为消息不可读取" in logs[0]

    asyncio.run(scenario())


def test_recheck_propagates_flood_and_cancellation():
    async def scenario():
        async def get(*args, **kwargs):
            raise FloodWaitError(request=None, capture=120)

        with pytest.raises(FloodWaitError) as error:
            await downloader.recheck_missing_media(SimpleNamespace(get_messages=get), "peer", 1)
        assert error.value.seconds == 120

        entered, cleaned = asyncio.Event(), asyncio.Event()

        async def pending(*args, **kwargs):
            try:
                entered.set()
                await asyncio.Future()
            finally:
                cleaned.set()

        task = asyncio.create_task(downloader.recheck_missing_media(
            SimpleNamespace(get_messages=pending), "peer", 1,
        ))
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cleaned.is_set()

    asyncio.run(scenario())
