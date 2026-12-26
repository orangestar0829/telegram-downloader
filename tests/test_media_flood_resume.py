"""A short server wait delays media requests; it never discards the file or batch."""
import asyncio
import contextlib
import io
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from telethon import errors, types
from telethon.client import users

from tests.test_media_wait_deadline import Clock, Wire, getcdn, getfile
from tests.test_parallel_native_cleanup import B, document, flow, offline
from tgdl import client as client_module, downloader
from tgdl.client import DiagnosticTelegramClient
from tgdl.monitor_rpc import monitor_media_requests

WAITS = [errors.FloodWaitError, errors.FloodPremiumWaitError]


def content(size):
    # Every 128 KiB block differs, so a misplaced block cannot go unnoticed.
    return b"".join(bytes([i % 251]) * B for i in range((size + B - 1) // B))[:size]


def message(size, mid=5):
    return types.Message(mid, types.PeerChannel(123), date=datetime.now(timezone.utc),
                         media=types.MessageMediaDocument(document=document(size)))


class Server:
    """Real client/arbiter/iterators over a synthetic sender with late replies."""

    def __init__(self, client, data, flood):
        self.data = data
        self.flood = flood
        self.sent = []
        self.floods = 0
        client._sender.send = self.send
        client._sender._tgdl_observed = False
        client._tgdl_observe_sender(client._sender)

    def send(self, req, ordered=False):
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        raw = getattr(req, "query", req)
        self.sent.append(raw)
        index = len(self.sent)

        def reply():
            if future.done():
                return
            error = self.flood(index, raw)
            if error is not None:
                self.floods += 1
                future.set_exception(error)
            else:
                future.set_result(types.upload.File(types.storage.FileUnknown(), 0,
                                                    self.data[raw.offset:raw.offset+raw.limit]))
        # Later requests of one burst answer first: completion order varies.
        loop.call_later(.004 + .002 * (index % 3), reply)
        return future


def virtual_waits(monkeypatch, client):
    """Make server waits instant while every other timer stays real."""
    clock = Clock(monkeypatch)
    clock.attach(client)
    real = asyncio.sleep

    async def sleep(delay, *args):
        if delay >= .5:
            clock.sleeps.append(delay)
            clock.now += delay
            delay = 0
        await real(delay, *args)

    patched = SimpleNamespace(**{name: getattr(asyncio, name) for name in dir(asyncio) if not name.startswith("__")})
    patched.sleep = sleep
    monkeypatch.setattr(client_module, "asyncio", patched)
    return clock


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
@pytest.mark.parametrize("kind", WAITS)
@pytest.mark.parametrize("at", [1, 3, 20], ids=["first", "cold-window", "warm-window"])
def test_one_short_flood_does_not_abort_a_chunked_file(tmp_path, monkeypatch, monitored, kind, at):
    async def run():
        client = offline(DiagnosticTelegramClient)
        virtual_waits(monkeypatch, client)
        data = content(48 * B + 777)
        server = Server(client, data, lambda i, raw: kind(raw, capture=1) if i == at else None)
        result = await asyncio.wait_for(downloader._download_one(
            client, message(len(data)), tmp_path, "test", skip_existing=False, stats=downloader.DownloadStats(),
            monitor_flow=flow(8) if monitored else None, chunk_concurrency=8), 20)
        assert result.read_bytes() == data
        assert server.floods == 1 and len(server.sent) == 50  # 49 blocks + the one repeated request.
        gate = client._tgdl_transport
        assert not gate._queue and not gate._accepted and gate._reserved == 0

    asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
def test_repeated_short_floods_under_a_rate_budget_still_finish(tmp_path, monkeypatch, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        clock = virtual_waits(monkeypatch, client)
        data = content(96 * B)
        spent = [clock.now, 0]

        def budget(index, raw):
            # Twelve blocks per server window, then everybody is told to wait.
            if clock.now - spent[0] >= 2:
                spent[:] = [clock.now, 0]
            spent[1] += 1
            return errors.FloodPremiumWaitError(raw, capture=2) if spent[1] > 12 else None

        server = Server(client, data, budget)
        result = await asyncio.wait_for(downloader._download_one(
            client, message(len(data)), tmp_path, "test", skip_existing=False, stats=downloader.DownloadStats(),
            monitor_flow=flow(8) if monitored else None, chunk_concurrency=8), 20)
        assert result.read_bytes() == data
        assert server.floods >= 5
        assert len(server.sent) == 96 + server.floods  # No block fetched twice.

    asyncio.run(run())


@pytest.mark.parametrize("kind", WAITS)
def test_one_short_flood_does_not_end_the_whole_batch(tmp_path, monkeypatch, kind):
    async def run():
        client = offline(DiagnosticTelegramClient)
        virtual_waits(monkeypatch, client)
        data = content(16 * B)
        Server(client, data, lambda i, raw: kind(raw, capture=1) if i == 3 else None)
        stats = downloader.DownloadStats()

        async def jobs():
            for i in range(5):
                yield message(len(data), 10 + i), tmp_path / "v", f"f{i}"

        with contextlib.redirect_stdout(io.StringIO()):
            saved = await asyncio.wait_for(downloader.download_many(
                client, jobs(), stats=stats, concurrency=2, chunk_concurrency=8), 30)
        assert len(saved) == 5 and stats.saved == 5 and stats.failed == 0
        assert all(path.read_bytes() == data for path in saved)

    asyncio.run(run())


@pytest.mark.parametrize("request_factory", [getfile, getcdn], ids=["native", "cdn"])
@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
def test_deadline_extended_while_sleeping_is_waited_out_before_any_send(monkeypatch, request_factory, monitored):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        wire = Wire(client)
        resume = asyncio.Event()

        async def held(delay):
            clock.sleeps.append(delay)
            await resume.wait()
            resume.clear()
            clock.now += delay

        monkeypatch.setattr(client_module, "asyncio", SimpleNamespace(sleep=held))
        with monitor_media_requests(client, None) if monitored else contextlib.nullcontext():
            sibling = asyncio.create_task(client._call(wire.sender, request_factory(B)))
            await wire.count(1)
            task = asyncio.create_task(client._call(wire.sender, request_factory()))
            await wire.count(2)
            wire.fail(1, errors.FloodWaitError, 2)
            while not clock.sleeps:
                await asyncio.sleep(0)
            # The sibling's consumer stops, but its real late reply still
            # extends the account's method deadline while we are asleep.
            sibling.cancel()
            with pytest.raises(asyncio.CancelledError):
                await sibling
            wire.fail(0, errors.FloodWaitError, 9)
            for _ in range(5):
                await asyncio.sleep(0)
            resume.set()
            while len(clock.sleeps) < 2:
                await asyncio.sleep(0)
            assert clock.sleeps == [2, 7]
            assert len(wire.requests) == 2  # Not one byte was requested early.
            resume.set()
            await wire.count(3)
            wire.succeed(2)
            assert (await asyncio.wait_for(task, 1)).bytes == b"ok"
        assert client._tgdl_transport._reserved == 0

    asyncio.run(run())


def test_endless_short_waits_are_handed_back_after_a_bounded_monitored_total(monkeypatch):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        monkeypatch.setattr(client_module, "asyncio", SimpleNamespace(sleep=clock.sleep))
        wire = Wire(client)
        start = clock.now
        with monitor_media_requests(client, None):
            task = asyncio.create_task(client._call(wire.sender, getfile()))
            served = 0
            while not task.done():
                if len(wire.requests) > served:
                    error = wire.fail(served, errors.FloodPremiumWaitError, 10)
                    served += 1
                await asyncio.sleep(0)
        with pytest.raises(errors.FloodPremiumWaitError) as raised:
            await task
        # The scheduler receives the genuine last response, not a ValueError.
        assert raised.value is error
        assert clock.now - start == client_module.MONITOR_INLINE_WAIT_BUDGET
        assert client._tgdl_transport._reserved == 0

    asyncio.run(run())


def test_waiting_request_keeps_only_its_own_place_and_can_be_stopped(monkeypatch):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        entered = asyncio.Event()

        async def forever(delay):
            entered.set()
            await asyncio.Future()

        monkeypatch.setattr(client_module, "asyncio", SimpleNamespace(sleep=forever))
        monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=forever))
        wire = Wire(client)
        task = asyncio.create_task(client._call(wire.sender, getfile()))
        await wire.count(1)
        wire.fail(0, errors.FloodWaitError, 5)
        await asyncio.wait_for(entered.wait(), 1)
        gate = client._tgdl_transport
        assert gate._reserved == gate._held == 1 and not gate._accepted and not gate._queue
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert len(wire.requests) == 1
        assert gate._reserved == gate._held == gate._bytes == 0

    asyncio.run(run())
