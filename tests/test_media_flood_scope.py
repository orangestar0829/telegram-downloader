"""A short server wait belongs to the one request that received it."""
import asyncio
import contextlib
import io
import random
from types import SimpleNamespace

import pytest
from telethon import errors, types
from telethon.client import users

from tests.test_media_flood_resume import Server, content, message, virtual_waits
from tests.test_media_transport import submit_many
from tests.test_media_wait_deadline import Wire, getcdn, getfile
from tests.test_parallel_native_cleanup import B, flow, offline
from tgdl import client as client_module, downloader
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_transport import media_transport_scope
from tgdl.monitor_flow import MonitorPause

FULL = b"x" * B
METHOD = getfile().CONSTRUCTOR_ID


class Timeline:
    """One virtual clock; sleepers wake only when the test advances it."""

    def __init__(self, monkeypatch, client):
        self.now = 1024.0
        self.sleepers = []
        patched = SimpleNamespace(**{name: getattr(asyncio, name) for name in dir(asyncio) if not name.startswith("__")})
        patched.sleep = self.sleep
        monkeypatch.setattr(client_module, "asyncio", patched)
        monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=self.sleep))
        monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: self.now))
        client._tgdl_media_waits._clock = client._tgdl_media_waits._wall_clock = lambda: self.now
        client._tgdl_transport._clock = lambda: self.now

    async def sleep(self, delay):
        if delay <= 0:
            return await asyncio.sleep(0)
        wake = asyncio.get_running_loop().create_future()
        entry = self.now + delay, wake
        self.sleepers.append(entry)
        try:
            await wake
        finally:
            self.sleepers.remove(entry)

    async def advance(self, seconds):
        self.now += seconds
        for due, wake in tuple(self.sleepers):
            if due <= self.now and not wake.done():
                wake.set_result(None)
        await settle()


async def settle():
    for _ in range(40):
        await asyncio.sleep(0)


def setup(monkeypatch):
    client = offline(DiagnosticTelegramClient)
    clock = Timeline(monkeypatch, client)
    return client, clock, Wire(client), client._tgdl_transport


def live(wire):
    return [i for i, future in enumerate(wire.pending) if not future.done()]


async def stop(*tasks):
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("kind", [errors.FloodWaitError, errors.FloodPremiumWaitError])
def test_others_continue_while_only_the_flooded_request_waits(monkeypatch, kind):
    async def run():
        client, clock, wire, gate = setup(monkeypatch)
        # A low receive rate keeps the window from growing in this test.
        task = asyncio.create_task(submit_many(client, wire, 1, 12, rate=lambda: 1.0))
        await wire.count(4)
        flooded = wire.requests[0]
        wire.fail(0, kind, 5)
        await settle()
        # The wait keeps its share of the window instead of shrinking it.
        window = gate._windows[1]
        assert window.limit == 4 and window.reserved == 4 and len(live(wire)) == 3
        assert METHOD not in client._flood_waited_requests  # Nobody else is told to wait.
        assert not client._tgdl_media_waits.has_active_wait()
        assert client._tgdl_media_waits.has_any_wait()
        for _ in range(3):
            clock.now += .05
            before = len(wire.requests)
            for i in live(wire)[:2]:
                wire.succeed(i, FULL)
            await settle()
            assert len(wire.requests) == before + 2  # Free slots are used at once.
        assert all(sent is not flooded for sent in wire.requests[1:])
        await clock.advance(5 - .15 - .001)
        assert all(sent is not flooded for sent in wire.requests[1:])
        await clock.advance(.002)
        assert sum(sent is flooded for sent in wire.requests) == 2
        assert not client._tgdl_media_waits.has_any_wait()
        while not task.done():
            for i in live(wire):
                wire.succeed(i, FULL)
            await settle()
        assert len(await task) == 12 and len(wire.requests) == 13
        assert gate._reserved == gate._bytes == window.held == 0 and not gate._accepted
    asyncio.run(run())


def test_flood_delayed_reply_earns_no_growth_but_keeps_the_others_credit(monkeypatch):
    async def run():
        client, clock, wire, gate = setup(monkeypatch)
        task = asyncio.create_task(submit_many(client, wire, 1, 40))
        await wire.count(4)
        window = gate._windows[1]
        wire.fail(0, errors.FloodWaitError, 1)
        await settle()
        for i in (1, 2, 3):
            wire.succeed(i, FULL)
            await settle()
        assert window.healthy == 3 and window.limit == 4
        await clock.advance(1)
        delayed = next(i for i in live(wire) if wire.requests[i] is wire.requests[0])
        wire.succeed(delayed, FULL)
        await settle()
        assert window.healthy == 3 and window.limit == 4
        wire.succeed(live(wire)[0], FULL)  # A normal fourth reply completes the window.
        await settle()
        assert window.limit == 6
        await stop(task)
        for i in live(wire):
            wire.succeed(i, FULL)
        await settle()
        assert gate._reserved == 0
    asyncio.run(run())


def test_continuous_floods_throttle_new_requests_by_themselves(monkeypatch):
    async def run():
        client, clock, wire, gate = setup(monkeypatch)
        first = asyncio.create_task(submit_many(client, wire, 1, 8))
        other = asyncio.create_task(submit_many(client, wire, 2, 8))
        await wire.count(4)
        for count in (3, 2, 1, 0):
            wire.fail(live(wire)[0], errors.FloodPremiumWaitError, 3)
            await settle()
            assert len(live(wire)) == count and len(wire.requests) == 4
        await clock.advance(2.9)
        assert len(wire.requests) == 4
        await clock.advance(.2)
        assert len(wire.requests) == 8 and len(live(wire)) == 4
        assert {id(r) for r in wire.requests[4:]} == {id(r) for r in wire.requests[:4]}
        assert gate._windows[1].limit == 4
        while not (first.done() and other.done()):
            for i in live(wire):
                wire.succeed(i, FULL)
            await settle()
        await asyncio.gather(first, other)
        assert len(wire.requests) == 20 and gate._reserved == 0
    asyncio.run(run())


def test_cdn_request_waits_alone_too(monkeypatch):
    async def run():
        client, clock, wire, gate = setup(monkeypatch)
        with media_transport_scope(client):
            tasks = [asyncio.create_task(client._call(wire.sender, getcdn(i * B))) for i in range(2)]
            await wire.count(2)
            wire.fail(0, errors.FloodWaitError, 4)
            await settle()
            later = asyncio.create_task(client._call(wire.sender, getcdn(2 * B)))
            await wire.count(3)
            assert gate._reserved == 3
            await clock.advance(4)
            assert len(wire.requests) == 4
            for i in live(wire):
                wire.succeed(i)
            assert [r.bytes for r in await asyncio.gather(*tasks, later)] == [b"ok"] * 3
        assert gate._reserved == 0
    asyncio.run(run())


@pytest.mark.parametrize("when", ["before-its-task-runs", "while-waiting"])
def test_stopping_a_waiting_request_returns_its_share_and_not_the_wait(monkeypatch, when):
    async def run():
        client, clock, wire, gate = setup(monkeypatch)
        task = asyncio.create_task(client._call(wire.sender, getfile()))
        await wire.count(1)
        wire.fail(0, errors.FloodWaitError, 10)
        if when == "while-waiting":
            await settle()
            assert gate._reserved == 1 and gate._windows[1].held == 1
        await stop(task)
        await settle()
        assert gate._reserved == gate._windows[1].held == 0 and not gate._accepted
        # Nobody serves this real wait any more, so everybody honors the rest.
        clock.now += 4
        after = asyncio.create_task(client._call(wire.sender, getfile(B)))
        await settle()
        assert len(wire.requests) == 1 and client._tgdl_media_waits.has_active_wait()
        await clock.advance(5.9)
        assert len(wire.requests) == 1
        await clock.advance(.2)
        assert len(wire.requests) == 2
        wire.succeed(1)
        assert (await after).bytes == b"ok" and gate._reserved == 0
    asyncio.run(run())


def test_pause_during_the_wait_frees_the_share_and_resumes_later(monkeypatch):
    async def run():
        client, clock, wire, gate = setup(monkeypatch)
        pause = MonitorPause()
        with media_transport_scope(client, pause=pause):
            task = asyncio.create_task(client._call(wire.sender, getfile()))
            await wire.count(1)
            wire.fail(0, errors.FloodWaitError, 2)
            await settle()
            pause.pause()
            await clock.advance(2)
            assert len(wire.requests) == 1 and gate._reserved == 0
            pause.resume()
            await wire.count(2)
            wire.succeed(1)
            assert (await task).bytes == b"ok"
        assert gate._reserved == 0
    asyncio.run(run())


def test_window_reduced_during_the_wait_is_respected_on_resume(monkeypatch):
    async def run():
        client, clock, wire, gate = setup(monkeypatch)
        task = asyncio.create_task(submit_many(client, wire, 1, 8))
        await wire.count(4)
        wire.fail(0, errors.FloodWaitError, 2)
        await settle()
        window = gate._windows[1]
        window.reduce(clock.now)
        assert window.limit == 2
        await clock.advance(2)
        assert len(live(wire)) == 3 and window.reserved == 3  # Its share went back.
        while not task.done():
            for i in live(wire)[:1]:
                wire.succeed(i, FULL)
            await settle()
        assert len(await task) == 8 and len(wire.requests) == 9 and gate._reserved == 0
    asyncio.run(run())


def test_wait_too_long_for_its_request_still_holds_the_account(monkeypatch):
    async def run():
        client, clock, wire, gate = setup(monkeypatch)
        client.flood_sleep_threshold = 10
        tasks = [asyncio.create_task(client._call(wire.sender, getfile(i * B))) for i in range(2)]
        await wire.count(2)
        raw = wire.fail(0, errors.FloodPremiumWaitError, 45)
        with pytest.raises(errors.FloodPremiumWaitError) as raised:
            await tasks[0]
        assert raised.value is raw and gate._windows[1].limit == 2
        with pytest.raises(errors.FloodPremiumWaitError):
            await client._call(wire.sender, getfile(2 * B))
        assert len(wire.requests) == 2 and gate._reserved == 1
        wire.succeed(1)
        await tasks[1]
    asyncio.run(run())


class Recording(Server):
    """Telethon advances one request object, so note each offset when sent."""

    def __init__(self, *args):
        self.offsets = []
        super().__init__(*args)

    def send(self, req, ordered=False):
        self.offsets.append(getattr(req, "query", req).offset)
        return super().send(req, ordered)


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
@pytest.mark.parametrize("seed", range(4))
def test_random_floods_keep_the_file_exact_and_repeat_only_flooded_blocks(tmp_path, monkeypatch, monitored, seed):
    async def run():
        rng = random.Random(seed)
        client = offline(DiagnosticTelegramClient)
        virtual_waits(monkeypatch, client)
        data = content(80 * B + 4321)
        flooded = []

        def flood(index, raw):
            if rng.random() < .15:
                flooded.append(raw.offset)
                return rng.choice([errors.FloodWaitError, errors.FloodPremiumWaitError])(raw, capture=rng.choice([1, 2, 5]))

        server = Recording(client, data, flood)
        with contextlib.redirect_stdout(io.StringIO()):
            result = await asyncio.wait_for(downloader._download_one(
                client, message(len(data)), tmp_path, "test", skip_existing=False, stats=downloader.DownloadStats(),
                monitor_flow=flow(8) if monitored else None, chunk_concurrency=8), 20)
        assert result.read_bytes() == data and flooded
        assert sorted(server.offsets) == sorted([i * B for i in range(81)] + flooded)
        gate = client._tgdl_transport
        assert gate._reserved == gate._packed == 0 and not gate._queue and not gate._accepted
    asyncio.run(run())
