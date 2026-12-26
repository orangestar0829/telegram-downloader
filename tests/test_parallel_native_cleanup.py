"""Pinned Telethon iterators: exact raw data and cancellation-safe sender returns."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from telethon import errors, functions, types
from telethon.client.downloads import _DirectDownloadIter
from telethon.client.telegrambaseclient import _ExportState
from telethon.sessions import MemorySession

from tgdl import chunked, downloader, monitor_flow
from tgdl.client import DiagnosticTelegramClient

B = chunked.REQUEST_BYTES


def document(size, dc=1):
    return types.Document(
        id=1, access_hash=2, file_reference=b"offline", date=datetime.now(timezone.utc),
        mime_type="video/mp4", size=size, dc_id=dc, attributes=[],
    )


def flow(parts):
    return monitor_flow.MonitorFlow(monitor_flow.MonitorPause(), monitor_flow.SharedSpeedLimiter(), lambda: parts)


def offline(cls):
    client = cls(MemorySession(), 1, "offline")
    client.session.set_dc(1, "192.0.2.1", 443)
    client._mb_entity_cache.set_self_user(1, False, None)
    return client


def cached_export(client):
    sender = SimpleNamespace(dc_id=4, _tgdl_observed=True)
    state = _ExportState()
    state.add_borrow()
    state.add_return()
    client._borrowed_senders[4] = state, sender
    return state


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
@pytest.mark.parametrize("external_cancel", [False, True], ids=["cdn-wait-race", "user-stop"])
def test_real_cdn_wait_race_joins_export_return(tmp_path, monitored, external_cancel):
    async def run():
        close_pending = asyncio.Event()
        redirect_seen = asyncio.Event()
        observed = errors.FloodPremiumWaitError(request=None, capture=45)
        lane_cancelled = asyncio.Event()
        requests = []
        saved = []

        class Client(DiagnosticTelegramClient):
            async def _return_exported_sender(self, sender):
                assert self._borrow_sender_lock.locked()
                close_pending.set()
                await super()._return_exported_sender(sender)

            async def _call(self, sender, request, *args, **kwargs):
                assert isinstance(request, functions.upload.GetFileRequest)
                requests.append((sender is self._sender, request.offset))
                if request.offset == 0:
                    await close_pending.wait()
                    if external_cancel:
                        await asyncio.Future()
                    redirect_seen.set()
                    return types.upload.FileCdnRedirect(1, b"cdn", b"k"*32, b"v"*32, [])
                if sender is self._sender:
                    raise errors.FileMigrateError(request, capture=4)
                # The actual borrowed sender has received an actual 45s wait.
                # Hold Telethon's borrow lock until the sibling cancels it.
                await self._borrow_sender_lock.acquire()
                raise observed

            async def download_media(self, *args, **kwargs):
                pytest.fail("must not fall back to ordinary transfer during known server wait/cancel")

        client = offline(Client)
        state = cached_export(client)
        controls = flow(2) if monitored else None
        msg = types.Message(5, types.PeerChannel(123), date=datetime.now(timezone.utc),
                            media=types.MessageMediaDocument(document=document(2*B)))
        # Observe the coordinator actually canceling a lane, without depending
        # on timing or on Task.cancelling() (introduced after Python 3.10).
        class ProbeTask(asyncio.Task):
            def cancel(self, msg=None):
                name = self.get_coro().__qualname__
                if "first_lane" in name or ".worker" in name:
                    lane_cancelled.set()
                return super().cancel(msg)

        loop = asyncio.get_running_loop()
        factory = loop.get_task_factory()
        loop.set_task_factory(lambda loop, coro, **kw: ProbeTask(coro, loop=loop, **kw))
        before = asyncio.all_tasks()
        parent = asyncio.create_task(downloader._download_one(
            client, msg, tmp_path / "destination", "test", skip_existing=False,
            stats=downloader.DownloadStats(), monitor_flow=controls, chunk_concurrency=2,
            on_saved=saved.append,
        ))
        try:
            await asyncio.wait_for(close_pending.wait(), 2)
            assert state._n == 1
            if external_cancel:
                parent.cancel("user stopped")
            else:
                await asyncio.wait_for(redirect_seen.wait(), 2)
            await asyncio.wait_for(lane_cancelled.wait(), 2)
            assert not parent.done(), "returned before the owned sender was released"
            if external_cancel:
                parent.cancel("repeated stop")
                await asyncio.sleep(0)
                assert not parent.done()
            client._borrow_sender_lock.release()
            if external_cancel:
                with pytest.raises(asyncio.CancelledError, match="user stopped"):
                    await asyncio.wait_for(parent, 2)
            else:
                with pytest.raises(errors.FloodPremiumWaitError) as raised:
                    await asyncio.wait_for(parent, 2)
                assert raised.value is observed and raised.value.seconds == 45
            assert sorted(requests) == [(False, B), (True, 0), (True, B)]
            assert state._n == 0 and not saved
            assert not list((tmp_path / "destination").glob("*.mp4"))
            if controls is not None:
                assert not controls.pause.in_transfer
            labels = ("first_lane", "extra_lane", ".worker", "next_block", "monitor_ranges", "close_chunk_stream", "_return_exported_sender")
            assert not any(any(label in task.get_coro().__qualname__ for label in labels)
                           for task in asyncio.all_tasks() - before)
        finally:
            if client._borrow_sender_lock.locked():
                client._borrow_sender_lock.release()
            if not parent.done():
                parent.cancel()
            await asyncio.gather(parent, return_exceptions=True)
            client._borrowed_senders.clear()
            loop.set_task_factory(factory)

    asyncio.run(run())


def test_cancel_implicit_short_tail_close_returns_real_cached_sender():
    async def run():
        returning = asyncio.Event()

        class Client(DiagnosticTelegramClient):
            async def _return_exported_sender(self, sender):
                returning.set()
                await super()._return_exported_sender(sender)

            async def _call(self, sender, request, *args, **kwargs):
                assert isinstance(request, functions.upload.GetFileRequest)
                assert sender.dc_id == 4
                await self._borrow_sender_lock.acquire()
                # Telethon itself closes the iterator on this short tail.
                return types.upload.File(types.storage.FileUnknown(), 0, b"tail")

        client = offline(Client)
        state = cached_export(client)
        stream = client.iter_download(document(4, dc=4), request_size=B, chunk_size=B, limit=1)
        before = asyncio.all_tasks()
        pending = asyncio.create_task(anext(stream))
        try:
            await asyncio.wait_for(returning.wait(), 2)
            assert state._n == 1
            pending.cancel("stop")
            await asyncio.sleep(0)
            pending.cancel("again")
            await asyncio.sleep(0)
            assert not pending.done()
            client._borrow_sender_lock.release()
            with pytest.raises(asyncio.CancelledError, match="stop"):
                await asyncio.wait_for(pending, 2)
            assert state._n == 0 and stream._sender is None
            assert not (asyncio.all_tasks() - before)
        finally:
            if client._borrow_sender_lock.locked():
                client._borrow_sender_lock.release()
            await asyncio.gather(pending, return_exceptions=True)
            client._borrowed_senders.clear()

    asyncio.run(run())


@pytest.mark.parametrize("monitored,blocks,parts", [(False, 10, 3), (True, 43, 4)], ids=["fixed-unequal", "monitor-unequal"])
@pytest.mark.parametrize("kind", ["valid-short", "middle-over", "full-eof-over", "short-eof-over"])
def test_real_direct_iter_rejects_malformed_raw_reply(tmp_path, monkeypatch, monitored, blocks, parts, kind):
    # The original uneven ranges select Generic iterators after the first
    # range, which can hide a B+1 raw reply by slicing to B before yielding.
    size = blocks*B - (17 if kind in ("valid-short", "short-eof-over") else 0)
    valid = (bytes(range(256)) * ((size+255)//256))[:size]
    bad_offset = (blocks-2)*B if kind == "middle-over" else (blocks-1)*B
    requests = []

    class Client(DiagnosticTelegramClient):
        def iter_download(self, *args, **kwargs):
            result = super().iter_download(*args, **kwargs)
            assert type(result) is _DirectDownloadIter
            return result

        async def _call(self, sender, request, *args, **kwargs):
            assert isinstance(request, functions.upload.GetFileRequest) and request.limit == B
            assert 0 <= request.offset < size and request.offset % B == 0
            requests.append(request.offset)
            raw = valid[request.offset:request.offset+B]
            if kind != "valid-short" and request.offset == bad_offset:
                raw += b"X"
            return types.upload.File(types.storage.FileUnknown(), 0, raw)

    async def run():
        client = offline(Client)
        dest = tmp_path / "download"
        if monitored:
            monkeypatch.setattr(monitor_flow, "CHUNK_RETRIES", 0)
            execution = monitor_flow.monitor_download_document(client, document(size), dest, flow(parts))
        else:
            execution = chunked.download_chunked(client, document(size), dest, parts=parts, retries=0)
        if kind == "valid-short":
            assert await execution == dest
            assert dest.read_bytes() == valid
            assert sorted(requests) == list(range(0, size, B))  # Rounded stream bound sent nothing beyond its range.
        else:
            with pytest.raises(chunked.ChunkDownloadStalled):
                await execution
            assert requests.count(bad_offset) == 1

    asyncio.run(run())


def test_direct_limit_alignment_at_supported_file_boundaries():
    # Up to four GiB, including retry starting at an arbitrary aligned block.
    for size in (B+1, B*10, B*43-17, 4*1024**3):
        for parts in range(1, 9):
            for start, end in chunked.byte_ranges(size, parts):
                for offset in (start, ((end-1)//B)*B):
                    limit = chunked.aligned_stream_limit(offset, end, B)
                    assert offset % limit == 0
                    assert limit >= (end-offset+B-1)//B


def test_real_exported_return_does_not_suppress_unexpected_key_error():
    async def run():
        client = offline(DiagnosticTelegramClient)
        with pytest.raises(KeyError):
            await client._return_exported_sender(SimpleNamespace(dc_id=4))

    asyncio.run(run())


def test_fixed_download_ignores_caller_previously_handled_cancellation(tmp_path):
    from tests.test_chunked import FakeClient, Document

    async def run():
        try:
            raise asyncio.CancelledError("previous operation already stopped")
        except asyncio.CancelledError:
            dest = await chunked.download_chunked(FakeClient(b"abc"), Document(3), tmp_path / "ok", parts=1)
            assert dest.read_bytes() == b"abc"

    asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
def test_real_raw_wait_before_telethon_task_resume_prevents_cdn_fallback(tmp_path, monkeypatch, monitored):
    async def run():
        sending = {}
        calls = []
        both_sent = asyncio.Event()
        observed = errors.FloodPremiumWaitError(request=None, capture=45)

        class Client(DiagnosticTelegramClient):
            async def download_media(self, *args, **kwargs):
                pytest.fail("known raw wait must prevent native CDN fallback")

        client = offline(Client)

        async def unhandled(sender, request, scope, send):
            return await send(sender, request)
        # Our own client follows a redirect itself (test_media_cdn.py). The
        # fallback remains for clients that leave it to Telethon.
        client._tgdl_media_cdn.get_file = unhandled

        def send(request, ordered=False):
            assert isinstance(request, functions.upload.GetFileRequest)
            future = asyncio.get_running_loop().create_future()
            calls.append(request.offset)
            sending[request.offset] = future, asyncio.current_task()
            if len(calls) > 2:
                future.set_result(types.upload.File(types.storage.FileUnknown(), 0, b"ok"))
            if request.offset == B:
                observed.request = request
            if len(sending) == 2:
                both_sent.set()
            return future

        # Keep the pinned client's real _call and raw send observation; only
        # replace the network wire with controlled, genuine asyncio Futures.
        client._sender.send = send
        client._sender._tgdl_observed = False
        client._tgdl_observe_sender(client._sender)

        class ProbeTask(asyncio.Task):
            def cancel(self, msg=None):
                pending = sending.get(B)
                if pending is not None:
                    raw_wait, owner = pending
                    if self is owner and not raw_wait.done():
                        # In this ordering the response has arrived, but its
                        # Telethon awaiting task is canceled before resuming
                        # to process the error or populate Telegram's cache.
                        raw_wait.set_exception(observed)
                return super().cancel(msg)

        loop = asyncio.get_running_loop()
        factory = loop.get_task_factory()
        loop.set_task_factory(lambda loop, coro, **kw: ProbeTask(coro, loop=loop, **kw))
        controls = flow(2) if monitored else None
        msg = types.Message(5, types.PeerChannel(123), date=datetime.now(timezone.utc),
                            media=types.MessageMediaDocument(document=document(2*B)))
        parent = asyncio.create_task(downloader._download_one(
            client, msg, tmp_path / "destination", "test", skip_existing=False,
            stats=downloader.DownloadStats(), monitor_flow=controls, chunk_concurrency=2,
        ))
        try:
            await asyncio.wait_for(both_sent.wait(), 2)
            sending[0][0].set_result(types.upload.FileCdnRedirect(1, b"cdn", b"k"*32, b"v"*32, []))
            with pytest.raises(errors.FloodPremiumWaitError) as raised:
                await asyncio.wait_for(parent, 2)
            assert raised.value is observed and raised.value.seconds == 45
            assert sorted(calls) == [0, B]
            assert client.flood_snapshot()["FLOOD_PREMIUM_WAIT"] == (1, 45)
            assert not list((tmp_path / "destination").glob("*.mp4"))
            # Even if a fixed bulk caller retries with another file, genuine
            # Telethon's cache must prevent a new raw send until the original
            # server deadline (the canceled _call never populated it itself).
            from telethon.client import users
            method = functions.upload.GetFileRequest.CONSTRUCTOR_ID
            due = client._flood_waited_requests[method]
            until = client._tgdl_media_waits._latest[method].until
            request = functions.upload.GetFileRequest(types.InputDocumentFileLocation(1, 2, b"x", ""), 0, B)
            monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: due-10))
            client._tgdl_media_waits._clock = lambda: until-10
            with pytest.raises(errors.FloodPremiumWaitError) as cached:
                await client._call(client._sender, request, flood_sleep_threshold=0)
            assert cached.value.seconds == 10 and sorted(calls) == [0, B]
            monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: due+1))
            client._tgdl_media_waits._clock = lambda: until+1
            assert (await client._call(client._sender, request, flood_sleep_threshold=0)).bytes == b"ok"
            assert calls.count(0) == 2 and calls.count(B) == 1
        finally:
            if not parent.done():
                parent.cancel()
            await asyncio.gather(parent, return_exceptions=True)
            loop.set_task_factory(factory)

    asyncio.run(run())


def test_parallel_raw_wait_absolute_deadline_not_extended_by_await_or_expired_inline():
    from tgdl.monitor_rpc import ParallelMediaWaits

    async def run():
        now = [100.0]
        waits = ParallelMediaWaits(object(), clock=lambda: now[0], wall_clock=lambda: now[0]+1000)
        raw = errors.FloodPremiumWaitError(request=None, capture=45)
        future = asyncio.get_running_loop().create_future()
        future.set_exception(raw)
        deadline = waits.observe_future(future)
        assert waits.pending() is raw and deadline.wall_until == 1145
        now[0] += 12.2
        # Re-observing exactly the same future may not extend its deadline.
        assert waits.observe_future(future).wall_until == 1145
        # The same wait reaches anext late, and can appear again in gather.
        waits.observe_raised(raw)
        waits.observe_raised(raw)
        remaining = waits.pending()
        assert type(remaining) is type(raw) and remaining.seconds == 33
        assert raw.seconds == 45
        now[0] = 145.01
        assert waits.pending() is None
        waited_inline = errors.FloodWaitError(request=None, capture=3)
        second = asyncio.get_running_loop().create_future()
        second.set_exception(waited_inline)
        waits.observe_future(second)
        assert waits.pending() is waited_inline
        now[0] += 3.01
        assert waits.pending() is None

    asyncio.run(run())


def test_parallel_wait_scope_isolated_between_files_clients_and_late_callbacks():
    from tgdl.monitor_rpc import current_parallel_waits, parallel_media_waits

    async def run():
        a, b = object(), object()
        pending = asyncio.get_running_loop().create_future()
        with parallel_media_waits(a) as first:
            assert current_parallel_waits(a) is first and current_parallel_waits(b) is None
            with parallel_media_waits(a) as second:
                error = errors.FloodWaitError(request=None, capture=6)
                second.observe_raised(error)
                assert second.pending() is error and first.pending() is None
            assert current_parallel_waits(a) is first and second.pending() is None
        pending.set_exception(errors.FloodPremiumWaitError(request=None, capture=45))
        first.observe_future(pending)  # Retired send-time callback may arrive late.
        assert first.pending() is None and current_parallel_waits(a) is None
        pending.exception()

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["ordinary", "cdn-own-sender", "cdn-shared-parent-sender"])
def test_raw_wait_cache_is_on_actual_sending_client_and_does_not_extend(monkeypatch, kind):
    cdn = kind != "ordinary"
    shared = kind == "cdn-shared-parent-sender"
    from telethon.client import users
    from tgdl.monitor_rpc import parallel_media_waits

    async def run():
        parent = offline(DiagnosticTelegramClient)
        sender_client = offline(DiagnosticTelegramClient) if cdn else parent
        if cdn:
            sender_client._tgdl_cdn_parent = parent
        sender_client.flood_sleep_threshold = 0
        calls = []
        request = (functions.upload.GetCdnFileRequest(b"cdn", 0, B) if cdn else
                   functions.upload.GetFileRequest(types.InputDocumentFileLocation(1, 2, b"x", ""), 0, B))
        method = request.CONSTRUCTOR_ID
        wait = errors.FloodPremiumWaitError(request, capture=45)

        def send(req, ordered=False):
            assert req.CONSTRUCTOR_ID == method
            calls.append(req)
            reply = asyncio.get_running_loop().create_future()
            if len(calls) == 1:
                reply.set_exception(wait)
            else:
                reply.set_result(types.upload.CdnFile(b"ok") if cdn else types.upload.File(types.storage.FileUnknown(), 0, b"ok"))
            return reply

        actual_sender = parent._sender if shared else sender_client._sender
        observer = parent if shared else sender_client
        actual_sender.send = send
        actual_sender._tgdl_observed = False
        observer._tgdl_observe_sender(actual_sender)
        with parallel_media_waits(parent) as waits:
            with pytest.raises(errors.FloodPremiumWaitError) as observed:
                await sender_client._call(actual_sender, request, flood_sleep_threshold=0)
            assert observed.value is wait and waits.pending() is wait
            due = sender_client._flood_waited_requests[method]
            if cdn:
                assert method not in parent._flood_waited_requests
        # Receipt retired with the file; the actual method cache remains.
        assert waits.pending() is None
        authority = sender_client._tgdl_media_waits._authority
        until = authority._latest[method].until
        monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: due-7))
        authority._clock = lambda: until-7
        with pytest.raises(errors.FloodPremiumWaitError) as remaining:
            await sender_client._call(actual_sender, request, flood_sleep_threshold=0)
        assert remaining.value.seconds == 7 and len(calls) == 1
        assert sender_client._flood_waited_requests[method] == due
        monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: due+1))
        authority._clock = lambda: until+1
        assert (await sender_client._call(actual_sender, request, flood_sleep_threshold=0)).bytes == b"ok"
        assert len(calls) == 2

    asyncio.run(run())


def test_retired_raw_callback_updates_only_real_sender_cache_not_next_file():
    from tgdl.monitor_rpc import parallel_media_waits

    async def run():
        client = offline(DiagnosticTelegramClient)
        other = offline(DiagnosticTelegramClient)
        received = asyncio.get_running_loop().create_future()
        request = functions.upload.GetFileRequest(types.InputDocumentFileLocation(1, 2, b"x", ""), 0, B)
        client._sender.send = lambda *_args, **_kwargs: received
        client._sender._tgdl_observed = False
        client._tgdl_observe_sender(client._sender)
        with parallel_media_waits(client) as old:
            assert client._sender.send(request) is received
        with parallel_media_waits(client) as new:
            received.set_exception(errors.FloodWaitError(request, capture=45))
            await asyncio.sleep(0)  # Run the exact send-time callbacks.
            assert old.pending() is None and new.pending() is None
            assert client._flood_waited_requests[request.CONSTRUCTOR_ID] > 0
            assert request.CONSTRUCTOR_ID not in other._flood_waited_requests

    asyncio.run(run())


def test_parallel_interleaved_raw_waits_do_not_renew_shorter_error_on_late_await():
    from tgdl.monitor_rpc import ParallelMediaWaits

    async def run():
        now = [100.0]
        waits = ParallelMediaWaits(object(), clock=lambda: now[0], wall_clock=lambda: now[0]+1000)
        long = errors.FloodWaitError(request=None, capture=45)
        short = errors.FloodPremiumWaitError(request=None, capture=30)
        first, second = [asyncio.get_running_loop().create_future() for _ in range(2)]
        first.set_exception(long)
        second.set_exception(short)
        waits.observe_future(first)
        waits.observe_future(second)
        now[0] = 130
        waits.observe_raised(short)
        assert waits.pending().seconds == 15
        assert type(waits.pending()) is type(long)
        now[0] = 145.01
        assert waits.pending() is None

        # The same object can belong to another actual future, a new server
        # event rather than a duplicate callback for the earlier future.
        another = asyncio.get_running_loop().create_future()
        another.set_exception(long)
        new = waits.observe_future(another)
        assert new.until == now[0] + 45
        now[0] += 5
        assert waits.observe_future(first).until == 145
        waits.observe_raised(long)
        assert waits.pending().seconds == 40

    asyncio.run(run())


def test_nested_other_client_cannot_inherit_parallel_actual_owner():
    from tgdl.client import _parallel_rpc_client
    from tgdl.monitor_rpc import parallel_media_waits

    async def run():
        first, second = offline(DiagnosticTelegramClient), offline(DiagnosticTelegramClient)
        second.flood_sleep_threshold = 0
        request = functions.upload.GetFileRequest(types.InputDocumentFileLocation(1, 2, b"x", ""), 0, B)
        wait = errors.FloodPremiumWaitError(request, capture=45)

        def send(*args, **kwargs):
            future = asyncio.get_running_loop().create_future()
            future.set_exception(wait)
            return future

        second._sender.send = send
        second._sender._tgdl_observed = False
        second._tgdl_observe_sender(second._sender)
        with parallel_media_waits(first) as scope:
            outer = _parallel_rpc_client.set(first)
            try:
                with pytest.raises(errors.FloodPremiumWaitError):
                    await second._call(second._sender, request, flood_sleep_threshold=0)
                assert scope.pending() is None
                assert request.CONSTRUCTOR_ID not in first._flood_waited_requests
                assert request.CONSTRUCTOR_ID in second._flood_waited_requests
                assert _parallel_rpc_client.get() is first
            finally:
                _parallel_rpc_client.reset(outer)

    asyncio.run(run())
