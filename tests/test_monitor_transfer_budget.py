"""Offline regressions for unattended, message-scoped retry accounting."""
import asyncio
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest
from telethon.errors import FloodPremiumWaitError, FloodWaitError
from telethon.sessions import MemorySession
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import InputDocumentFileLocation

from tests.test_throttle_workers import ORDINARY_JOB, setup_workers
from tgdl import history as history_module
from tgdl.client import DiagnosticTelegramClient
from tgdl.config import read_env_values, update_env
from tgdl.history import DownloadHistory
from tgdl.media_idle import MediaIdle, MediaIdleTimeout
from tgdl.monitor_rpc import monitor_media_requests


@pytest.mark.parametrize("account", ["default", "secondary"])
@pytest.mark.parametrize("failure", ["rpc_exhausted", "short_payload"])
def test_terminal_fetch_failure_stops_across_restart(tmp_path, monkeypatch, account, failure):
    app, owner, db, env, launch, stop, _ = setup_workers(account, tmp_path, monkeypatch)
    app._monitor_live_retries = 0
    update_env({**read_env_values(env), "media_retries": "0"}, env)
    clock = SimpleNamespace(now=100000.0)
    monkeypatch.setattr(history_module, "time", SimpleNamespace(time=lambda: clock.now))
    original = owner.client.get_messages
    async def metadata(entity, ids):
        msg = await original(entity, ids)
        msg.media = SimpleNamespace(document=SimpleNamespace(size=10, mime_type="video/mp4"))
        return msg
    monkeypatch.setattr(owner.client, "get_messages", metadata)
    calls = 0
    async def fetch(_target, *, file, progress_callback):
        nonlocal calls
        calls += 1
        if failure == "short_payload":
            path = Path(file)
            path.write_bytes(b"012345678")
            await progress_callback(9, 10)
            return path
        raise ValueError("Request was unsuccessful 6 time(s)")

    monkeypatch.setattr(owner.client, "download_media", fetch, raising=False)
    async def scenario():
        for n, delay in enumerate((3600, 21600, 86400, None), 1):
            with closing(DownloadHistory(db)) as ledger:
                ledger.enqueue_media([ORDINARY_JOB])
                task = launch()
                try:
                    async with asyncio.timeout(9):
                        while ledger._connection.execute(
                            "SELECT rounds FROM media_timeout_retry"
                        ).fetchall() != [(n,)]:
                            if calls >= n and not ledger.active_claims():
                                pytest.fail("exhausted fetch released with a short cooldown instead of a durable round")
                            await asyncio.sleep(.02)
                finally:
                    stop()
                    await task
                if delay is None:
                    assert ledger.stopped_media_downloads() == [ORDINARY_JOB]
                else:
                    assert ledger.try_claim(account, 100, 1, now=clock.now + delay - 1) is None
                    clock.now += delay + 1
    asyncio.run(scenario())
    with closing(DownloadHistory(db)) as ledger:
        ledger.enqueue_media([ORDINARY_JOB])
        assert not ledger.pending_for_peer(100, account_id=account, now=clock.now + 1e7)
        assert ledger.retry_stopped_media(100, 1)
        assert ledger.try_claim(account, 100, 1)


@pytest.mark.parametrize("kind", [FloodWaitError, FloodPremiumWaitError])
def test_long_flood_releases_monitor_request_without_auto_sleep(monkeypatch, kind):
    from telethon.client import users
    slept = []
    async def no_sleep(seconds):
        slept.append(seconds)
        await asyncio.sleep(0)
    monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=no_sleep))
    async def run():
        client = DiagnosticTelegramClient(MemorySession(), 123, "x", request_retries=2)
        req = GetFileRequest(InputDocumentFileLocation(1, 2, b"x", ""), 0, 4096)
        class Sender:
            def send(self, req, ordered=False):
                f = asyncio.get_running_loop().create_future()
                f.set_exception(kind(req, capture=42))
                return f
        with monitor_media_requests(client, None):
            with pytest.raises(kind) as e:
                await client._call(Sender(), req)
            assert e.value.seconds == 42 and not slept
        assert client.flood_sleep_threshold == 60
    asyncio.run(run())


def test_zero_byte_progress_does_not_renew_idle_deadline():
    async def run():
        idle = MediaIdle(object(), .025)
        async def empty():
            for _ in range(10):
                with idle.local_wait(progress=False):
                    await asyncio.sleep(0)
                await asyncio.sleep(.007)
        with pytest.raises(MediaIdleTimeout):
            await idle.run(empty())
    asyncio.run(run())
