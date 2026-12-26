"""The pinned Telethon retry loop cannot waive a real media wait."""
import asyncio
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from telethon import errors, functions, types
from telethon.client import users

from tests.test_parallel_native_cleanup import B, document, flow, offline
from tgdl import client as client_module, downloader
from tgdl.client import DiagnosticTelegramClient
from tgdl.monitor_rpc import monitor_media_requests, parallel_media_waits


def getfile(offset=0):
    return functions.upload.GetFileRequest(types.InputDocumentFileLocation(1, 2, b"x", ""), offset, B)


def getcdn(offset=0):
    return functions.upload.GetCdnFileRequest(b"token", offset, B)


class Clock:
    def __init__(self, monkeypatch):
        # Integral virtual origin keeps exact integer-duration assertions
        # independent of binary rounding at the runner's uptime boundary.
        self.now = 1024.0
        self.wall_base = time.time() - self.now
        self.sleeps = []
        monkeypatch.setattr(users, "time", SimpleNamespace(time=self.wall))
        monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=self.sleep))

    def wall(self):
        return self.wall_base + self.now

    def attach(self, client):
        client._tgdl_media_waits._clock = lambda: self.now
        client._tgdl_media_waits._wall_clock = self.wall

    async def sleep(self, delay):
        self.sleeps.append(delay)
        self.now += delay
        await asyncio.sleep(0)


class Wire:
    def __init__(self, client):
        self.requests = []
        self.pending = []
        self.changed = asyncio.Event()
        sender = client._sender
        sender.send = self.send
        sender._tgdl_observed = False
        client._tgdl_observe_sender(sender)
        self.sender = sender

    def send(self, req, ordered=False):
        raw = getattr(req, "query", req)
        future = asyncio.get_running_loop().create_future()
        self.requests.append(raw)
        self.pending.append(future)
        self.changed.set()
        return future

    async def count(self, count):
        while len(self.requests) < count:
            self.changed.clear()
            await asyncio.wait_for(self.changed.wait(), 1)

    def succeed(self, i, payload=b"ok"):
        request = self.requests[i]
        result = (types.upload.CdnFile(payload) if isinstance(request, functions.upload.GetCdnFileRequest) else
                  types.upload.File(types.storage.FileUnknown(), 0, payload))
        self.pending[i].set_result(result)

    def fail(self, i, kind, seconds):
        error = kind(self.requests[i], capture=seconds)
        self.pending[i].set_exception(error)
        return error


@pytest.mark.parametrize("request_factory", [getfile, getcdn], ids=["native", "cdn"])
@pytest.mark.parametrize("order", [(45, 30), (30, 45)], ids=["long-short", "short-long"])
def test_two_real_raw_waits_preserve_longest_after_native_cache_overwrite(monkeypatch, request_factory, order):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        wire = Wire(client)
        origin = clock.now
        method = request_factory().CONSTRUCTOR_ID
        with parallel_media_waits(client) as scope:
            scope._clock = lambda: clock.now
            scope._wall_clock = clock.wall
            tasks = [asyncio.create_task(client._call(wire.sender, request_factory(i*B))) for i in range(2)]
            await wire.count(2)
            for i, seconds in enumerate(order):
                kind = errors.FloodPremiumWaitError if seconds == 45 else errors.FloodWaitError
                original = wire.fail(i, kind, seconds)
                with pytest.raises(kind) as observed:
                    await tasks[i]
                assert observed.value is original
            assert scope.pending().seconds == 45
            # Real Telethon writes the last wait, rather than preserving max.
            assert round(client._flood_waited_requests[method] - clock.wall()) == order[-1]

        # Another file, no need for the parallel scope which has retired.
        clock.now = origin + 35.5
        with parallel_media_waits(client) as current:
            current._clock = lambda: clock.now
            with pytest.raises(errors.FloodPremiumWaitError) as guarded:
                await client._call(wire.sender, request_factory(2*B))
            assert guarded.value.seconds == 10
            current.observe_raised(guarded.value)
            clock.now = origin + 45
            assert current.pending() is None  # Rounding must not renew the wait.
        assert len(wire.requests) == 2 and not clock.sleeps
        assert not client._tgdl_media_waits._pending
        task = asyncio.create_task(client._call(wire.sender, request_factory(2*B)))
        await wire.count(3)
        wire.succeed(2)
        assert (await task).bytes == b"ok"
        assert method not in client._tgdl_media_waits._latest
        if request_factory is getfile:
            assert client.flood_snapshot() == {
                "FLOOD_WAIT": (1, 30), "FLOOD_PREMIUM_WAIT": (1, 45),
            }

    asyncio.run(run())


def test_unscheduled_raw_callback_is_settled_before_next_media_send(monkeypatch):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        wire = Wire(client)
        original = asyncio.create_task(client._call(wire.sender, getfile()))
        await wire.count(1)
        start = clock.now
        real = wire.fail(0, errors.FloodWaitError, 45)
        # No event-loop yield since set_exception(): neither Telethon's
        # outcome handler nor the registered raw callback has run.
        with pytest.raises(errors.FloodWaitError) as guarded:
            await client._call(wire.sender, getfile(B))
        assert guarded.value.seconds == 45 and len(wire.requests) == 1
        # The previously settled callback runs late: it is a no-op.
        clock.now += 10
        with pytest.raises(errors.FloodWaitError) as observed:
            await original
        assert observed.value is real
        method = getfile().CONSTRUCTOR_ID
        assert client._tgdl_media_waits._latest[method].until == start + 45
        assert client.flood_snapshot()["FLOOD_WAIT"] == (1, 45)
        # Telethon wrote its own wall deadline ten seconds later. The
        # original response expires at +45, not +55.
        assert round(client._flood_waited_requests[method] - clock.wall()) == 35
        clock.now = start + 45
        resumed = asyncio.create_task(client._call(wire.sender, getfile(B)))
        await wire.count(2)
        wire.succeed(1)
        assert (await resumed).bytes == b"ok"
        assert not clock.sleeps

    asyncio.run(run())


@pytest.mark.parametrize("actual_other_wait", [False, True], ids=["unknown-cache", "test-phone-wait"])
def test_unrelated_native_cache_is_not_discarded_when_our_record_expires(monkeypatch, actual_other_wait):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        wire = Wire(client)
        task = asyncio.create_task(client._call(wire.sender, getfile()))
        await wire.count(1)
        wire.fail(0, errors.FloodWaitError, 4)
        with pytest.raises(errors.FloodWaitError):
            await task
        clock.now += 4
        method = getfile().CONSTRUCTOR_ID
        if actual_other_wait:
            task = asyncio.create_task(client._call(wire.sender, getfile(B)))
            await wire.count(2)
            wire.fail(1, errors.FloodTestPhoneWaitError, 20)
            with pytest.raises(errors.FloodTestPhoneWaitError):
                await task
        else:
            # An independent native method-cache entry whose source is not
            # our prior actual raw response; retain unknown provenance.
            client._flood_waited_requests[method] = clock.wall() + 20
        with pytest.raises(errors.FloodWaitError) as unfamiliar:
            await client._call(wire.sender, getfile(B))
        assert unfamiliar.value.seconds == 20
        assert client._flood_waited_requests[method] == clock.wall() + 20
        assert len(wire.requests) == 1 + int(actual_other_wait)

    asyncio.run(run())


@pytest.mark.parametrize("early_cache", [False, True], ids=["native-retry", "native-early-pop"])
def test_native_retry_or_early_cache_pop_cannot_send_after_new_long_wait(monkeypatch, early_cache):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 10
        wire = Wire(client)
        long_task = asyncio.create_task(client._call(wire.sender, getfile(B)))
        await wire.count(1)
        sleeping, resume = asyncio.Event(), asyncio.Event()

        async def held_sleep(delay):
            clock.sleeps.append(delay)
            sleeping.set()
            await resume.wait()
            clock.now += delay

        monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=held_sleep))
        # A raw wait of our own is slept in the shared deadline loop; only a
        # foreign native cache entry still sleeps inside Telethon.
        monkeypatch.setattr(client_module, "asyncio", SimpleNamespace(sleep=held_sleep))
        if early_cache:
            # Native cached pre-check (independent of our new ledger).
            client._flood_waited_requests[getfile().CONSTRUCTOR_ID] = clock.wall() + 5
        short_task = asyncio.create_task(client._call(wire.sender, getfile()))
        if not early_cache:
            await wire.count(2)
            wire.fail(1, errors.FloodWaitError, 5)
        await asyncio.wait_for(sleeping.wait(), 1)
        raw = wire.fail(0, errors.FloodPremiumWaitError, 45)
        with pytest.raises(errors.FloodPremiumWaitError) as long:
            await long_task
        assert long.value is raw
        resume.set()
        with pytest.raises(errors.FloodPremiumWaitError) as waited:
            await asyncio.wait_for(short_task, 1)
        assert waited.value.seconds == 40
        assert len(wire.requests) == (1 if early_cache else 2)
        assert clock.sleeps == [5]
        # In the early cache case Telethon actually removed the native
        # record. The independent guard still owns the absolute wait.
        if early_cache:
            assert getfile().CONSTRUCTOR_ID not in client._flood_waited_requests
        assert client.flood_snapshot()["FLOOD_PREMIUM_WAIT"] == (1, 45)

    asyncio.run(run())


@pytest.mark.parametrize("cached", [False, True], ids=["native-inline", "guard-cached"])
def test_ordinary_short_wait_is_consumed_once_and_original_send_resumes(monkeypatch, cached):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        # Our entry guard's short sleep and Telethon's original inline sleep
        # use the same virtual clock. No production delay or network access.
        monkeypatch.setattr(client_module, "asyncio", SimpleNamespace(sleep=clock.sleep))
        client.flood_sleep_threshold = 0 if cached else 15
        wire = Wire(client)
        start = clock.now
        with monitor_media_requests(client, None):
            task = asyncio.create_task(client._call(wire.sender, getfile()))
            await wire.count(1)
            wire.fail(0, errors.FloodWaitError, 1)
            if cached:
                with pytest.raises(errors.FloodWaitError):
                    await task
                client.flood_sleep_threshold = 15
                task = asyncio.create_task(client._call(wire.sender, getfile(B)))
            await wire.count(2)
            assert clock.now == start + 1
            wire.succeed(1)
            assert (await task).bytes == b"ok"
        assert clock.sleeps == [1]
        assert client.flood_snapshot()["FLOOD_WAIT"] == (1, 1)

    asyncio.run(run())


def test_cached_wait_is_cancellable_and_does_not_spread_to_other_method_or_client(monkeypatch):
    async def run():
        clock = Clock(monkeypatch)
        client, other = [offline(DiagnosticTelegramClient) for _ in range(2)]
        for instance in (client, other):
            clock.attach(instance)
            instance.flood_sleep_threshold = 0
        wire, other_wire = Wire(client), Wire(other)
        task = asyncio.create_task(client._call(wire.sender, getfile()))
        await wire.count(1)
        wire.fail(0, errors.FloodPremiumWaitError, 10)
        with pytest.raises(errors.FloodPremiumWaitError):
            await task
        entered = asyncio.Event()

        async def held_sleep(delay):
            clock.sleeps.append(delay)
            entered.set()
            await asyncio.Future()

        monkeypatch.setattr(client_module, "asyncio", SimpleNamespace(sleep=held_sleep))
        client.flood_sleep_threshold = 15
        blocked = asyncio.create_task(client._call(wire.sender, getfile(B)))
        await asyncio.wait_for(entered.wait(), 1)
        other_task = asyncio.create_task(other._call(other_wire.sender, getfile()))
        method_task = asyncio.create_task(client._call(wire.sender, getcdn()))
        await other_wire.count(1)
        await wire.count(2)
        wire.succeed(1)
        other_wire.succeed(0)
        assert (await method_task).bytes == (await other_task).bytes == b"ok"
        blocked.cancel()
        with pytest.raises(asyncio.CancelledError):
            await blocked
        assert len(wire.requests) == 2
        assert clock.sleeps == [10]
        assert not client._tgdl_media_waits._pending
        clock.now += 10
        resumed = asyncio.create_task(client._call(wire.sender, getfile(B)))
        await wire.count(3)
        wire.succeed(2)
        assert (await resumed).bytes == b"ok"

    asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
@pytest.mark.parametrize("size", [B, 2*B+1], ids=["native-file", "parallel-file"])
def test_actual_download_paths_share_deadline_after_earlier_file_retires(tmp_path, monkeypatch, monitored, size):
    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        wire = Wire(client)
        data = b"x" * size
        tasks = [asyncio.create_task(client._call(wire.sender, getfile(i*B))) for i in range(2)]
        await wire.count(2)
        wire.fail(0, errors.FloodPremiumWaitError, 45)
        with pytest.raises(errors.FloodPremiumWaitError):
            await tasks[0]
        wire.fail(1, errors.FloodWaitError, 30)
        with pytest.raises(errors.FloodWaitError):
            await tasks[1]

        def download():
            msg = types.Message(5, types.PeerChannel(123), date=datetime.now(timezone.utc),
                                media=types.MessageMediaDocument(document=document(size)))
            controls = flow(2) if monitored else None
            return downloader._download_one(
                client, msg, tmp_path / "destination", "test", skip_existing=False,
                stats=downloader.DownloadStats(), monitor_flow=controls, chunk_concurrency=2,
            )

        clock.now += 35
        with pytest.raises(errors.FloodPremiumWaitError):
            await asyncio.wait_for(download(), 2)
        assert len(wire.requests) == 2
        assert not list((tmp_path / "destination").glob("*.mp4"))
        clock.now += 10
        resumed = asyncio.create_task(download())
        async def drive_wire():
            i = 2
            while not resumed.done():
                for j in range(i, len(wire.requests)):
                    raw = wire.requests[j]
                    wire.succeed(j, data[raw.offset:raw.offset+raw.limit])
                i = len(wire.requests)
                await asyncio.sleep(0)
        try:
            await asyncio.wait_for(drive_wire(), 2)
            result = await resumed
            assert result.read_bytes() == data
            # The ordinary pinned Telethon stream checks EOF with one empty
            # request for an exact full block; self-managed ranges do not.
            expected = 2 if size == B else (size+B-1)//B
            assert len(wire.requests) == 2 + expected
        finally:
            if not resumed.done():
                resumed.cancel()
                await asyncio.gather(resumed, return_exceptions=True)
        assert client.flood_snapshot()["FLOOD_PREMIUM_WAIT"] == (1, 45)

    asyncio.run(run())


def test_cdn_children_share_account_method_deadline_but_keep_native_cache_ownership(monkeypatch):
    async def run():
        clock = Clock(monkeypatch)
        parent, first, second, fresh, other = [offline(DiagnosticTelegramClient) for _ in range(5)]
        for client in (parent, first, second, fresh, other):
            clock.attach(client)
            client.flood_sleep_threshold = 0
        for child in (first,second,fresh):
            child._tgdl_cdn_parent = parent
        first_wire, second_wire = Wire(first), Wire(second)
        fresh_wire, parent_wire, other_wire = Wire(fresh), Wire(parent), Wire(other)
        start = clock.now
        tasks = [asyncio.create_task(first._call(first_wire.sender, getcdn())),
                 asyncio.create_task(second._call(second_wire.sender, getcdn(B)))]
        await first_wire.count(1)
        await second_wire.count(1)
        first_wire.fail(0, errors.FloodPremiumWaitError, 45)
        with pytest.raises(errors.FloodPremiumWaitError):
            await tasks[0]
        second_wire.fail(0, errors.FloodWaitError, 30)
        with pytest.raises(errors.FloodWaitError):
            await tasks[1]
        method = getcdn().CONSTRUCTOR_ID
        assert parent._tgdl_media_waits._latest[method].until == start+45
        assert parent._tgdl_media_waits._authority is first._tgdl_media_waits._authority
        assert round(first._flood_waited_requests[method] - clock.wall()) == 45
        assert round(second._flood_waited_requests[method] - clock.wall()) == 30
        assert method not in parent._flood_waited_requests and method not in fresh._flood_waited_requests
        clock.now = start + 35
        for child,wire in ((first,first_wire),(second,second_wire),(fresh,fresh_wire)):
            with pytest.raises(errors.FloodPremiumWaitError) as blocked:
                await child._call(wire.sender,getcdn(2*B))
            assert blocked.value.seconds == 10
        assert len(first_wire.requests) == len(second_wire.requests) == 1 and not fresh_wire.requests
        assert method not in fresh._flood_waited_requests
        # The other physical method and an independent account remain free.
        normal = asyncio.create_task(parent._call(parent_wire.sender,getfile()))
        separate = asyncio.create_task(other._call(other_wire.sender,getcdn()))
        await parent_wire.count(1);await other_wire.count(1)
        parent_wire.succeed(0);other_wire.succeed(0)
        assert (await normal).bytes == (await separate).bytes == b"ok"
        clock.now = start+45
        actual = asyncio.create_task(fresh._call(fresh_wire.sender,getcdn()))
        await fresh_wire.count(1)
        fresh_wire.succeed(0)
        assert (await actual).bytes == b"ok"
        assert method not in parent._tgdl_media_waits._latest
        assert not parent._tgdl_media_waits._pending
        assert parent._tgdl_transport._reserved == other._tgdl_transport._reserved == 0
    asyncio.run(run())
