"""Offline actual-sender and technical-arbiter regression tests."""
import asyncio
import hashlib
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from telethon import functions, types

from tests.test_parallel_native_cleanup import document, offline
from tgdl import downloader
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_idle import MediaIdle
from tgdl.media_transport import (
    COLD_REQUESTS, MAX_REQUEST_BYTES, MAX_REQUESTS, REQUEST_BYTES as B,
    FileTransport, MediaTransport, media_transport_scope,
)
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter

BLOCK = b"x" * B


def request(file=1, offset=0, length=B):
    return functions.upload.GetFileRequest(types.InputDocumentFileLocation(file, 2, b"x", ""), offset, length)


class Wire:
    def __init__(self, client, dc=1, shared=None, main=False):
        self.sent = []
        self.active = []
        self.shared = [] if shared is None else shared
        self.peak = self.peak_bytes = 0
        self.sender = client._sender if main else SimpleNamespace(dc_id=dc)
        self.sender.dc_id = dc
        self.sender.send = self.send
        self.sender._tgdl_observed = False
        client._tgdl_observe_sender(self.sender)

    def send(self, req, ordered=False):
        raw = getattr(req, "query", req)
        future = asyncio.get_running_loop().create_future()
        self.sent.append((raw, future))
        self.active.append((raw.limit, future))
        self.shared.append((raw.limit, future))
        self.peak = max(self.peak, self.inflight)
        self.peak_bytes = max(self.peak_bytes, self.inflight_bytes)
        assert self.inflight <= MAX_REQUESTS
        assert self.inflight_bytes <= MAX_REQUEST_BYTES
        return future

    @property
    def inflight(self):
        return sum(not f.done() for _, f in self.shared)

    @property
    def inflight_bytes(self):
        return sum(n for n, f in self.shared if not f.done())

    def complete(self, pair):
        req, future = pair
        if not future.done():
            future.set_result(types.upload.File(types.storage.FileUnknown(), 0, b"x" * req.limit))

    def outstanding(self):
        return [(r, f) for r, f in self.sent if not f.done()]


async def eventually(condition, timeout=3):
    async def wait():
        while not condition():
            await asyncio.sleep(0)
    await asyncio.wait_for(wait(), timeout)


async def submit_many(client, wire, file, count, *, rate=lambda: 0, scope_holder=None, length=B):
    with media_transport_scope(client, rate=rate) as scope:
        if scope_holder is not None:
            scope_holder.append(scope)
        return await asyncio.gather(*(client._call(wire.sender, request(file, i*length, length)) for i in range(count)))


async def finish_all(tasks, wires):
    async def drive():
        while not all(task.done() for task in tasks):
            for wire in wires:
                for pair in wire.outstanding():
                    wire.complete(pair)
            await asyncio.sleep(0)
    await asyncio.wait_for(drive(), 3)
    await asyncio.gather(*tasks)


def test_real_sender_grows_only_after_complete_saturated_healthy_windows():
    async def run():
        client = offline(DiagnosticTelegramClient)
        now = [100.0]
        client._tgdl_transport._clock = lambda: now[0]
        wire = Wire(client)
        task = asyncio.create_task(submit_many(client, wire, 1, 100))
        try:
            for current, grown in [(4, 6), (6, 9), (9, 13), (13, 16)]:
                await eventually(lambda: len(wire.outstanding()) == current)
                assert client._tgdl_transport._windows[1].limit == current
                previous = wire.outstanding()
                now[0] += .08
                if current == 4:
                    # Mere backlog plus fewer than one full genuine window
                    # of successful replies cannot grow the cold window.
                    for pair in previous[:-1]:
                        wire.complete(pair)
                    await asyncio.sleep(0)
                    assert client._tgdl_transport._windows[1].limit == current
                    wire.complete(previous[-1])
                else:
                    for pair in previous:
                        wire.complete(pair)
                # Some replacement sends may belong to the earlier healthy
                # epoch in the staggered first wave. Do not count them as
                # proof that the new larger window is itself healthy.
                for _ in range(4):
                    for _ in range(10):
                        await asyncio.sleep(0)
                    if client._tgdl_transport._windows[1].limit == grown:
                        break
                    assert client._tgdl_transport._windows[1].limit == current
                    now[0] += .08
                    for pair in wire.outstanding():
                        wire.complete(pair)
                await eventually(lambda: client._tgdl_transport._windows[1].limit == grown)
            await eventually(lambda: len(wire.outstanding()) == 16)
            await finish_all([task], [wire])
            assert wire.peak == 16 and wire.peak_bytes == MAX_REQUEST_BYTES
            assert len(wire.sent) == 100
            assert not client._tgdl_transport._queue and client._tgdl_transport._reserved == 0
            # A fresh file on the same actual connection can reuse verified state.
            warm = asyncio.create_task(submit_many(client, wire, 2, 20))
            await eventually(lambda: len(wire.outstanding()) == 16)
            await finish_all([warm], [wire])
            assert len(wire.sent) == 120
            # Idle retention is bounded: a cold DC uses the original four.
            now[0] += 301
            cold = asyncio.create_task(submit_many(client, wire, 3, 8))
            await eventually(lambda: len(wire.outstanding()) == 4)
            await finish_all([cold], [wire])
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    asyncio.run(run())


@pytest.mark.parametrize("rate", [1024*1024, 2*1024*1024])
def test_active_rate_cap_does_not_probe_when_cold_window_already_covers_rtt(rate):
    async def run():
        client = offline(DiagnosticTelegramClient)
        now = [100.0]
        client._tgdl_transport._clock = lambda: now[0]
        wire = Wire(client)
        task = asyncio.create_task(submit_many(client, wire, 1, 36, rate=lambda: rate))
        for _ in range(9):
            await eventually(lambda: len(wire.outstanding()) == COLD_REQUESTS)
            assert client._tgdl_transport._windows[1].limit == COLD_REQUESTS
            now[0] += .08
            for pair in wire.outstanding():
                wire.complete(pair)
            await asyncio.sleep(0)
        await eventually(task.done)
        await task
        assert wire.peak == COLD_REQUESTS
    asyncio.run(run())


def test_account_max_across_multiple_dcs_and_other_account_stays_independent():
    async def run():
        a, b = offline(DiagnosticTelegramClient), offline(DiagnosticTelegramClient)
        shared = []
        wire1, wire2 = Wire(a, 1, shared), Wire(a, 2, shared)
        other = Wire(b)
        # Verified windows can be warm independently. Actual media clients
        # sharing this runtime account nevertheless share one upper bound.
        a._tgdl_transport._window(1).limit = 16
        a._tgdl_transport._window(2).limit = 16
        tasks = [asyncio.create_task(submit_many(a, wire1, 1, 40)),
                 asyncio.create_task(submit_many(a, wire2, 2, 40)),
                 asyncio.create_task(submit_many(b, other, 3, 8))]
        await eventually(lambda: wire1.inflight == 16 and other.inflight == 4)
        assert wire2.inflight == 16 and a._tgdl_transport._reserved == 16
        assert b._tgdl_transport._reserved == 4
        # Each account has its own real in-flight budget; the earlier
        # account's 16 requests cannot block the independent one.
        await finish_all(tasks, [wire1, wire2, other])
        assert len(wire1.sent) == len(wire2.sent) == 40 and len(other.sent) == 8
        assert a._tgdl_transport._reserved == b._tgdl_transport._reserved == 0
    asyncio.run(run())


def test_round_robin_preserves_bytes_for_larger_native_request_and_short_tail():
    async def run():
        client = offline(DiagnosticTelegramClient)
        gate = client._tgdl_transport
        gate._window(1).limit = 16
        wire = Wire(client)
        scopes = []
        large = asyncio.create_task(submit_many(client, wire, 1, 48, scope_holder=scopes))
        await eventually(lambda: wire.inflight == 16 and bool(gate._queue))
        # Two remaining admitted files: ordinary native 512KiB request and
        # a tiny logical range; both must receive transport while A continues.
        wide = asyncio.create_task(submit_many(client, wire, 2, 1, scope_holder=scopes, length=4*B))
        tiny = asyncio.create_task(submit_many(client, wire, 3, 1, scope_holder=scopes, length=4096))
        await eventually(lambda: len(scopes) == 3 and all(s in gate._queue for s in scopes))
        wide_at = tiny_at = None
        for completed in range(1, 8):
            pair = next((pair for pair in wire.outstanding() if pair[0].location.id == 1))
            wire.complete(pair)
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            for req, _ in wire.sent:
                if req.location.id == 2 and wide_at is None:
                    wide_at = completed
                if req.location.id == 3 and tiny_at is None:
                    tiny_at = completed
            if wide_at and tiny_at:
                break
        assert wide_at is not None and wide_at <= 5
        assert tiny_at is not None and tiny_at <= 6
        assert not large.done()
        await finish_all([large,wide,tiny],[wire])
        assert wire.peak <= 16 and wire.peak_bytes <= MAX_REQUEST_BYTES
        assert len(wire.sent) == 50
    asyncio.run(run())


def test_pause_and_cancel_queued_media_do_not_consume_permits_or_idle_time():
    async def run():
        client = offline(DiagnosticTelegramClient)
        gate = client._tgdl_transport
        wire = Wire(client)
        first = asyncio.create_task(submit_many(client, wire, 1, 4))
        await eventually(lambda: wire.inflight == 4)
        pause = MonitorPause()
        holder = []
        async def second():
            pause.register()
            try:
                with media_transport_scope(client, pause=pause) as scope:
                    holder.append(scope)
                    # Wait at the transport budget longer than the ordinary
                    # media idle deadline. This is not a slow server.
                    return await MediaIdle(client, .02).run(client._call(wire.sender, request(2)))
            finally:
                pause.unregister()
        blocked = asyncio.create_task(second())
        await eventually(lambda: holder and holder[0] in gate._queue)
        pause.pause()
        await asyncio.wait_for(pause.wait_suspended(), 1)
        await asyncio.sleep(.05)
        assert not blocked.done() and wire.inflight == gate._reserved == 4
        assert holder[0] not in gate._queue
        pause.resume()
        await eventually(lambda: holder[0] in gate._queue)
        # Cancel while waiting again; no raw request was sent for file 2.
        blocked.cancel()
        with pytest.raises(asyncio.CancelledError):
            await blocked
        assert holder[0] not in gate._queue and gate._reserved == 4
        assert len(wire.sent) == 4
        await finish_all([first],[wire])
        assert gate._reserved == 0 and not gate._queue
    asyncio.run(run())


def test_granted_but_not_sent_permit_revalidates_live_file_cap():
    async def run():
        client = offline(DiagnosticTelegramClient)
        gate = client._tgdl_transport
        wire = Wire(client)
        first = asyncio.create_task(submit_many(client, wire, 1, 4))
        await eventually(lambda: wire.inflight == 4)
        cap = [4]
        async def second():
            with media_transport_scope(client, cap=lambda: cap[0]):
                return await asyncio.gather(*(client._call(wire.sender,request(2,i*B)) for i in range(4)))
        waiting = asyncio.create_task(second())
        await eventually(lambda: bool(gate._queue))
        for pair in wire.outstanding():
            wire.complete(pair)
        # The settle callbacks grant while the previous cap is in force.
        await asyncio.sleep(0)
        cap[0] = 1
        await eventually(lambda: len([r for r, f in wire.outstanding() if r.location.id==2]) == 1)
        assert gate._reserved <= 1
        await finish_all([first, waiting], [wire])
        assert len(wire.sent) == 8
    asyncio.run(run())


def test_loss_evidence_is_not_erased_by_one_success_or_kept_after_healthy_recovery():
    async def run():
        now = [100.0]
        gate = MediaTransport(lambda: now[0])
        scope = FileTransport(object())
        sender = SimpleNamespace()
        async def once(error=None):
            def send(permit):
                permit.sending(sender)
                f = asyncio.get_running_loop().create_future()
                if error is not None:
                    f.set_exception(error)
                else:
                    f.set_result(SimpleNamespace(bytes=BLOCK))
                return f
            f = gate.send(scope, 1, B, send)
            if error is not None:
                with pytest.raises(type(error)):
                    await f
            else:
                await f
        await once(TimeoutError())
        await once()
        now[0] += 1
        await once(TimeoutError())
        assert gate._windows[1].limit == 2
        # Separate, new window with one isolated loss and sustained healthy
        # bytes clears evidence before a later unrelated failure.
        now[0] += 301
        await once(TimeoutError())
        now[0] += 8
        for _ in range(16):
            await once()
        assert gate._windows[1].last_failure is None
        await once(TimeoutError())
        assert gate._windows[1].limit == 4
    asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed","monitor"])
@pytest.mark.parametrize("size", [B-1, B+1, 1024*1024+1, 8*1024*1024+1, 16*1024*1024+1])
def test_actual_native_downloads_ignore_legacy_lane_count_and_preserve_bytes(tmp_path, monitored, size, capsys):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = (bytes(range(256))*((size+255)//256))[:size]
        wire = Wire(client, main=True)
        raw_send = wire.send
        def send(req,ordered=False):
            future = raw_send(req,ordered)
            offset = req.offset
            length = req.limit
            def reply():
                if not future.done():
                    future.set_result(types.upload.File(types.storage.FileUnknown(), 0, data[offset:offset+length]))
            asyncio.get_running_loop().call_later(.02, reply)
            return future
        wire.sender.send = send
        wire.sender._tgdl_observed = False
        client._tgdl_observe_sender(wire.sender)
        flow = None
        if monitored:
            limiter = SharedSpeedLimiter()
            governor = limiter.bind_auto_throttle(log=lambda _: None)
            governor.set_flow_ceiling(1, MAX_REQUESTS)
            governor.configure(0, True)
            flow = MonitorFlow(MonitorPause(),limiter,lambda:governor.effective_chunks)
        msg = types.Message(5,types.PeerChannel(123),date=datetime.now(timezone.utc),
                            media=types.MessageMediaDocument(document=document(size)))
        legacy_value = 4 if monitored else 2
        if not monitored:
            # The existing CLI switch still parses, but has no native cap.
            from tgdl.cli import build_parser
            args = build_parser().parse_args(["download", "-c", "123", "--chunk-concurrency", "2"])
            assert args.chunk_concurrency == legacy_value
        result = await downloader._download_one(client,msg,tmp_path,"test",skip_existing=False,
            stats=downloader.DownloadStats(), monitor_flow=flow,chunk_concurrency=legacy_value)
        assert hashlib.sha256(result.read_bytes()).digest() == hashlib.sha256(data).digest()
        assert len(wire.sent) == (size+B-1)//B
        if size == B+1:
            assert wire.peak == 2
        if size >= 8*1024*1024:
            assert wire.peak >= 6  # Must grow beyond cold/legacy caps when there is work.
        assert wire.peak_bytes <= MAX_REQUEST_BYTES
        assert not client._tgdl_transport._queue and client._tgdl_transport._reserved == 0
    asyncio.run(run())
    output = capsys.readouterr().out.splitlines()
    summaries = [line for line in output if line.startswith("[网络诊断] 原生请求窗口｜")]
    assert len(summaries) == 1
    if size >= 16*1024*1024:
        assert float(summaries[0].split("tail97_scope_exit_s=")[1].split()[0]) >= 0
        assert "tail97_scope_exit_kind=normal" in summaries[0]
    else:
        assert "tail97_scope_exit_s=" not in summaries[0]
    assert all("tail97_scope_exit_s=" not in line for line in output if line.startswith("[下载完成]"))


@pytest.mark.parametrize("slow_raw", [False, True], ids=["same-time-local-write", "slow-network"])
def test_two_sustained_slow_windows_not_same_elapsed_local_backpressure(slow_raw):
    async def run():
        client = offline(DiagnosticTelegramClient)
        now = [100.0]
        gate = client._tgdl_transport
        gate._clock = lambda: now[0]
        gate._window(1).limit = 16
        wire = Wire(client)
        if slow_raw:
            # Two full waves of true RPC responses each delayed 8.1s.
            # A third wave is waiting and cannot be counted as raw evidence.
            task = asyncio.create_task(submit_many(client,wire,1,64))
            for expected in (16,16):
                await eventually(lambda: len(wire.outstanding()) == expected)
                now[0] += 8.1
                for pair in wire.outstanding():
                    wire.complete(pair)
                for _ in range(10):
                    await asyncio.sleep(0)
            assert gate._windows[1].limit == 8
            await finish_all([task],[wire])
        else:
            # The same elapsed time is between committed blocks, with no
            # active raw Future during the simulated slow local disk.
            for i in range(2):
                now[0] += 8
                task = asyncio.create_task(submit_many(client,wire,i+1,16))
                await eventually(lambda: len(wire.outstanding()) == 16)
                now[0] += .1
                await finish_all([task],[wire])
            assert gate._windows[1].limit == 16
    asyncio.run(run())


def test_real_wait_from_previous_healthy_epoch_stops_queued_sends(monkeypatch):
    from telethon import errors
    from tests.test_media_wait_deadline import Clock

    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        gate = client._tgdl_transport
        gate._clock = lambda: clock.now
        wire = Wire(client)
        with media_transport_scope(client):
            tasks = [asyncio.create_task(client._call(wire.sender, request(1, i*B))) for i in range(24)]
            try:
                await eventually(lambda: len(wire.outstanding()) == 4)
                first = wire.outstanding()
                clock.now += .08
                for pair in first[:-1]:
                    wire.complete(pair)
                # These genuine in-flight requests were sent during the old
                # healthy epoch and remain outstanding after window growth.
                await eventually(lambda: len(wire.sent) == 7)
                old = wire.sent[4]
                first[-1][1].set_result(types.upload.File(types.storage.FileUnknown(), 0, BLOCK))
                await eventually(lambda: gate._windows[1].limit == 6)
                actual = errors.FloodPremiumWaitError(old[0], capture=45)
                old[1].set_exception(actual)
                # A late response from the pre-growth epoch is still real
                # server pressure. No new requests can use the newly free
                # permits; the queued requests see the shared deadline.
                sent_at_wait = len(wire.sent)
                await eventually(lambda: gate._windows[1].limit == 3)
                for pair in wire.outstanding():
                    wire.complete(pair)
                outcomes = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 2)
                assert any(outcome is actual for outcome in outcomes)
                assert len(wire.sent) == sent_at_wait
                assert client.flood_snapshot() == {"FLOOD_WAIT": (0, 0), "FLOOD_PREMIUM_WAIT": (1, 45)}
                assert not gate._queue and gate._reserved == 0
            finally:
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
    asyncio.run(run())


def test_actual_monitored_native_transfer_still_obeys_shared_bandwidth(tmp_path):
    import time

    async def run():
        client = offline(DiagnosticTelegramClient)
        wire = Wire(client, main=True)
        old_send = wire.send
        def send(req, ordered=False):
            future = old_send(req, ordered)
            asyncio.get_running_loop().call_later(.02, wire.complete, (req, future))
            return future
        wire.sender.send = send
        wire.sender._tgdl_observed = False
        client._tgdl_observe_sender(wire.sender)
        limiter = SharedSpeedLimiter()
        governor = limiter.bind_auto_throttle(log=lambda _: None)
        governor.set_flow_ceiling(1, MAX_REQUESTS)
        governor.configure(1024, True)
        flow = MonitorFlow(MonitorPause(), limiter, lambda: governor.effective_chunks)
        size = 1024 * 1024
        msg = types.Message(5, types.PeerChannel(123), date=datetime.now(timezone.utc),
                            media=types.MessageMediaDocument(document=document(size)))
        start = time.monotonic()
        result = await downloader._download_one(client, msg, tmp_path, "paced", skip_existing=False,
                       stats=downloader.DownloadStats(), monitor_flow=flow, chunk_concurrency=2)
        assert time.monotonic() - start >= .90
        assert result.read_bytes() == BLOCK * 8
        assert len(wire.sent) == 8 and wire.peak == COLD_REQUESTS
        assert client._tgdl_transport._windows[1].limit == COLD_REQUESTS
    asyncio.run(run())


@pytest.mark.parametrize("size", [B+1, 16*B, 130*1024*1024, 130*1024*1024+1, 1024**4+1])
def test_balanced_region_plan_stays_bounded_and_avoids_lone_tiny_tail(size):
    from tgdl.monitor_flow import WINDOW_BYTES, _balanced_regions
    nblocks = (size + B - 1) // B
    per_region, extra = _balanced_regions(size, MAX_REQUESTS)
    region_count, remainder = divmod(nblocks - extra, per_region)
    assert remainder == 0 and 0 <= extra < region_count
    assert (per_region + bool(extra))*B <= WINDOW_BYTES
    if nblocks < MAX_REQUESTS:
        assert region_count == nblocks
    else:
        assert region_count % MAX_REQUESTS == 0
    # The 130MiB case formerly scheduled 32 full regions and one 2MiB
    # region on a single remaining worker. Every final wave has work now.
    if size == 130*1024*1024:
        assert region_count == 48 and per_region == 21


class RealSenderWire:
    """Actual pinned MTProtoSender queue and RpcResult handler, no sockets."""

    def __init__(self, client, sender=None, dc=1):
        self.sender = client._sender if sender is None else sender
        self.sender._user_connected = True
        self.disconnected = False
        async def disconnect():
            self.disconnected = True
        self.sender._connection = SimpleNamespace(disconnect=disconnect, _dc_id=dc)

    def queued(self):
        return [state for state in self.sender._send_queue._deque
                if isinstance(state.request, functions.upload.GetFileRequest)]

    async def transmit(self):
        # Same real packer (including assigned msg_id) and pending collection
        # as MTProtoSender._send_loop, without performing network encryption.
        batch, _ = await self.sender._send_queue.get()
        for state in batch:
            if isinstance(state.request, functions.upload.GetFileRequest):
                self.sender._pending_state[state.msg_id] = state
        return [state for state in batch if isinstance(state.request, functions.upload.GetFileRequest)]

    async def reply(self, state, *, error=None):
        from telethon.tl.core import RpcResult
        body = None if error is not None else bytes(types.upload.File(types.storage.FileUnknown(), 0, BLOCK))
        await self.sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id, body, error)))


async def cancel_all(tasks):
    for task in tasks:
        task.cancel()
    results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 1)
    assert all(isinstance(result, asyncio.CancelledError) for result in results)


def test_actual_pending_sender_cancellation_keeps_late_flood_and_wire_budget(monkeypatch):
    from telethon import errors
    from tests.test_media_wait_deadline import Clock

    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        gate = client._tgdl_transport
        real = RealSenderWire(client)
        gate._window(1).limit = MAX_REQUESTS
        with media_transport_scope(client):
            first = [asyncio.create_task(client._call(real.sender, request(1, i*B))) for i in range(MAX_REQUESTS)]
            await eventually(lambda: len(real.queued()) == MAX_REQUESTS)
            on_wire = await real.transmit()
            assert len(on_wire) == MAX_REQUESTS and gate._reserved == MAX_REQUESTS
            await cancel_all(first)
        await eventually(lambda: all(permit.abandoned_at is not None for permit in gate._accepted.values()))
        assert len(gate._accepted) == MAX_REQUESTS and gate._bytes == MAX_REQUEST_BYTES
        assert all(not state.future.done() for state in on_wire)
        # Five cancellation waves must not overfill the real sender, even
        # though every consumer was able to exit immediately.
        for cycle in range(5):
            with media_transport_scope(client) as scope:
                more = [asyncio.create_task(client._call(real.sender, request(cycle+2, i*B))) for i in range(4)]
                await eventually(lambda: scope in gate._queue)
                await cancel_all(more)
            assert not real.queued() and len(real.sender._pending_state) == MAX_REQUESTS
            assert gate._reserved == MAX_REQUESTS and gate._bytes == MAX_REQUEST_BYTES
        start = clock.now
        await real.reply(on_wire[0], error=types.RpcError(420, "FLOOD_WAIT_45"))
        await eventually(lambda: gate._reserved == MAX_REQUESTS-1)
        assert isinstance(on_wire[0].future.exception(), errors.FloodWaitError)
        assert client.flood_snapshot() == {"FLOOD_WAIT": (1, 45), "FLOOD_PREMIUM_WAIT": (0, 0)}
        assert gate._windows[1].limit == 8
        # A later caller cannot forget the late wait just because the first
        # file's consumer/context has retired. No real new send before +45.
        clock.now = start + 44.999
        with pytest.raises(errors.FloodWaitError):
            await client._call(real.sender, request(8))
        assert not real.queued()
        for state in on_wire[1:]:
            await real.reply(state)
        await eventually(lambda: gate._reserved == 0)
        assert not real.sender._pending_state and not gate._queue and not gate._accepted
        clock.now = start + 45
        resumed = asyncio.create_task(client._call(real.sender, request(9)))
        await eventually(lambda: len(real.queued()) == 1)
        fresh = await real.transmit()
        await real.reply(fresh[0])
        assert (await resumed).bytes == BLOCK
        assert not gate._accepted
        await real.sender.disconnect()
    asyncio.run(run())


def test_real_unsent_packer_cancellation_withdraws_only_exact_media_state():
    async def run():
        client = offline(DiagnosticTelegramClient)
        gate = client._tgdl_transport
        real = RealSenderWire(client)
        unrelated = real.sender.send(functions.help.GetConfigRequest())
        with media_transport_scope(client):
            tasks = [asyncio.create_task(client._call(real.sender, request(1, i*B))) for i in range(4)]
            await eventually(lambda: len(real.queued()) == 4)
            original = real.queued()
            assert all(state.msg_id is None for state in original)
            tasks[0].cancel()
            with pytest.raises(asyncio.CancelledError):
                await tasks[0]
            await eventually(lambda: gate._reserved == 3)
            assert original[0].future.cancelled()
            assert real.queued() == original[1:]
            assert any(state.future is unrelated for state in real.sender._send_queue._deque)
            await cancel_all(tasks[1:])
            await eventually(lambda: gate._reserved == 0)
            assert not real.queued() and not gate._accepted
        # Unrelated library state is not modified by the media gate.
        assert not unrelated.done()
        state = next(s for s in real.sender._send_queue._deque if s.future is unrelated)
        real.sender._send_queue._deque.remove(state)
        unrelated.cancel()
        await real.sender.disconnect()
    asyncio.run(run())


def test_real_requeued_previously_sent_state_retained_until_terminal_disconnect():
    async def run():
        client = offline(DiagnosticTelegramClient)
        gate = client._tgdl_transport
        real = RealSenderWire(client)
        task = asyncio.create_task(client._call(real.sender, request(1)))
        await eventually(lambda: len(real.queued()) == 1)
        on_wire = await real.transmit()
        state = on_wire[0]
        # Exact queue operation used by Telethon's automatic reconnect: its
        # once-sent RequestState keeps the original assigned msg_id.
        real.sender._send_queue.extend(real.sender._pending_state.values())
        real.sender._pending_state.clear()
        await cancel_all([task])
        await eventually(lambda: gate._accepted[state.future].abandoned_at is not None)
        assert state.msg_id is not None and real.queued() == [state]
        assert not state.future.done() and gate._reserved == 1
        # Real terminal disconnect (mocked socket only) must remove the old
        # media state left by Telethon's packer and settle its raw future.
        await real.sender.disconnect()
        await eventually(lambda: gate._reserved == 0)
        assert real.disconnected and not real.queued() and state.future.cancelled()
        assert not real.sender._tgdl_native_media_futures and not gate._accepted
    asyncio.run(run())


def test_unrestartable_wire_fails_only_the_blocked_waiter_without_releasing_raw(monkeypatch):
    import tgdl.media_transport as transport
    monkeypatch.setattr(transport, "ORPHAN_GRACE_SECONDS", .03)

    async def run():
        client = offline(DiagnosticTelegramClient)
        gate = client._tgdl_transport
        real = RealSenderWire(client)
        # Normally the overdue connection is restarted (test_media_replies).
        # Here it cannot be: the real requests must not be released by guess.
        real.sender._start_reconnect = lambda error: None
        with media_transport_scope(client):
            tasks = [asyncio.create_task(client._call(real.sender,request(1,i*B))) for i in range(4)]
            await eventually(lambda: len(real.queued()) == 4)
            on_wire = await real.transmit()
            await cancel_all(tasks)
        with pytest.raises(transport.MediaTransportBusy, match="原连接结算"):
            await asyncio.wait_for(client._call(real.sender, request(2)), 1)
        assert gate._reserved == 4 and len(real.sender._pending_state) == 4
        assert all(not state.future.done() for state in on_wire) and not real.queued()
        assert not gate._queue and not real.disconnected
        await real.reply(on_wire[0])
        await eventually(lambda: gate._reserved == 3)
        # Three abandoned requests do not by themselves block a four-wide
        # window. The next real response consumes the released permit.
        task = asyncio.create_task(client._call(real.sender, request(3)))
        await eventually(lambda: len(real.queued()) == 1)
        new = await real.transmit()
        assert gate._reserved == 4
        await real.reply(new[0])
        assert (await task).bytes == BLOCK
        await real.sender.disconnect()
        await eventually(lambda: gate._reserved == 0)
        assert not gate._accepted and not real.sender._pending_state
    asyncio.run(run())


def test_initially_queued_real_request_cancellation_after_transmit_still_owns_raw():
    async def run():
        client = offline(DiagnosticTelegramClient)
        gate = client._tgdl_transport
        real = RealSenderWire(client)
        with media_transport_scope(client):
            active = [asyncio.create_task(client._call(real.sender, request(1, i*B))) for i in range(4)]
            await eventually(lambda: len(real.queued()) == 4)
            on_wire = await real.transmit()
            second = asyncio.create_task(client._call(real.sender, request(2)))
            await eventually(lambda: bool(gate._queue))
            await real.reply(on_wire[0])
            await eventually(lambda: len(real.queued()) == 1)
            transferred = (await real.transmit())[0]
            await cancel_all([second])
            assert not transferred.future.done() and gate._reserved == 4
            await real.reply(transferred)
            await eventually(lambda: gate._reserved == 3)
            for state in on_wire[1:]:
                await real.reply(state)
            await asyncio.gather(*active)
        assert gate._reserved == 0 and not gate._accepted
        await real.sender.disconnect()
    asyncio.run(run())


def test_local_idle_then_late_real_timeout_is_one_failure_not_two():
    from tgdl.media_idle import MediaIdleTimeout

    async def run():
        client = offline(DiagnosticTelegramClient)
        gate = client._tgdl_transport
        real = RealSenderWire(client)
        task = asyncio.create_task(MediaIdle(client, .03).run(client._call(real.sender, request(1))))
        await eventually(lambda: len(real.queued()) == 1)
        state = (await real.transmit())[0]
        with pytest.raises(MediaIdleTimeout):
            await task
        await eventually(lambda: gate._windows[1].last_failure is not None)
        assert gate._windows[1].limit == 4 and gate._reserved == 1
        await real.reply(state, error=types.RpcError(500, "Timeout"))
        await eventually(lambda: gate._reserved == 0)
        assert gate._windows[1].limit == 4
        assert not gate._accepted
        await real.sender.disconnect()
    asyncio.run(run())


def test_real_packer_does_not_select_tracked_media_during_known_wait(monkeypatch):
    from telethon import errors
    from tests.test_media_wait_deadline import Clock

    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        gate = client._tgdl_transport
        real = RealSenderWire(client)
        a = asyncio.create_task(client._call(real.sender, request(1)))
        b = asyncio.create_task(client._call(real.sender, request(2)))
        await eventually(lambda: len(real.queued()) == 2)
        on_wire = await real.transmit()
        state_a, state_b = on_wire
        c = asyncio.create_task(client._call(real.sender, request(3)))
        await eventually(lambda: len(real.queued()) == 1)
        state_c = real.queued()[0]
        assert state_c.msg_id is None
        start = clock.now
        await real.reply(state_a, error=types.RpcError(420, "FLOOD_WAIT_45"))
        with pytest.raises(errors.FloodWaitError):
            await a
        # Telethon's genuine library requeue shape retains the same state
        # and previously assigned msg_id. An unrelated API request and the
        # real ack generated by the FLOOD response must still be packed.
        real.sender._send_queue.append(real.sender._pending_state.pop(state_b.msg_id))
        control = real.sender.send(functions.help.GetConfigRequest())
        packer = real.sender._send_queue
        try:
            batch, _ = await asyncio.wait_for(packer.get(), 1)
            assert any(state.future is control for state in batch)
            assert state_b not in batch and state_c not in batch
            assert set(state.future for state in real.queued()) == {state_b.future, state_c.future}
            assert gate._reserved == 2 and not state_b.future.done() and not state_c.future.done()
            clock.now = start + 44.999
            waiting = asyncio.create_task(packer.get())
            await asyncio.sleep(.01)
            assert not waiting.done()
            clock.now = start + 45
            packer._ready.set()  # deterministic wake, no 45-real-second sleep
            batch, _ = await asyncio.wait_for(waiting, 1)
            assert {state.future for state in batch} == {state_b.future, state_c.future}
            for state in batch:
                real.sender._pending_state[state.msg_id] = state
                await real.reply(state)
            await asyncio.gather(b,c)
            assert gate._reserved == 0 and not gate._accepted
            assert client.flood_snapshot() == {"FLOOD_WAIT": (1, 45), "FLOOD_PREMIUM_WAIT": (0, 0)}
        finally:
            for task in (b,c):
                if not task.done():
                    task.cancel()
            await asyncio.gather(b,c,return_exceptions=True)
            control.cancel()
            await real.sender.disconnect()
    asyncio.run(run())


def test_real_packer_deferred_media_other_method_and_terminal_shutdown(monkeypatch):
    from telethon import errors
    from telethon.tl.core import RpcResult
    from tests.test_media_wait_deadline import Clock

    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        gate = client._tgdl_transport
        real = RealSenderWire(client)
        gate._window(1).limit = 8
        a = asyncio.create_task(client._call(real.sender, request(1)))
        b = asyncio.create_task(client._call(real.sender, request(2)))
        await eventually(lambda: len(real.queued()) == 2)
        state_a,state_b = await real.transmit()
        c = asyncio.create_task(client._call(real.sender, request(3)))
        await eventually(lambda: len(real.queued()) == 1)
        state_c = real.queued()[0]
        await real.reply(state_a, error=types.RpcError(420,"FLOOD_PREMIUM_WAIT_45"))
        with pytest.raises(errors.FloodPremiumWaitError):
            await a
        real.sender._send_queue.append(real.sender._pending_state.pop(state_b.msg_id))
        # The method deadline must not obstruct different genuine media
        # methods on the same sender when the existing budget allows them.
        cdn = asyncio.create_task(client._call(real.sender, functions.upload.GetCdnFileRequest(b"cdn",0,B)))
        packer = real.sender._send_queue
        await eventually(lambda: any(isinstance(state.request,functions.upload.GetCdnFileRequest) for state in packer._deque))
        batch,_ = await asyncio.wait_for(packer.get(), 1)
        assert state_b not in batch and state_c not in batch
        cdn_state = next(state for state in batch if isinstance(state.request,functions.upload.GetCdnFileRequest))
        real.sender._pending_state[cdn_state.msg_id] = cdn_state
        await real.sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(cdn_state.msg_id,bytes(types.upload.CdnFile(BLOCK)),None)))
        assert (await cdn).bytes == BLOCK
        waiting = asyncio.create_task(packer.get())
        real.sender._send_loop_handle = waiting  # same cancellable library lifecycle
        await asyncio.sleep(.01)
        assert not waiting.done()
        # A live request is retained by the blocked packer; actual terminal
        # teardown cancels that wait, settles the raw future and leaves
        # nothing to replay next time.
        await cancel_all([c])
        await eventually(lambda: gate._reserved == 1)
        assert state_c.future.cancelled() and state_b in real.queued() and not state_b.future.done()
        assert not waiting.done()
        await real.sender.disconnect()
        await eventually(lambda: gate._reserved == 0)
        assert waiting.done() and state_b.future.cancelled() and not real.queued()
        with pytest.raises(asyncio.CancelledError):
            await b
        assert real.disconnected and not gate._accepted and not real.sender._tgdl_native_media_futures
    asyncio.run(run())


def test_tracked_native_packer_retains_original_empty_wake_contract():
    async def run():
        client = offline(DiagnosticTelegramClient)
        real = RealSenderWire(client)
        task = asyncio.create_task(client._call(real.sender, request(1)))
        await eventually(lambda: len(real.queued()) == 1)
        state = (await real.transmit())[0]
        await real.reply(state)
        await task
        assert not real.sender._tgdl_native_media_futures
        packer = real.sender._send_queue
        waiting = asyncio.create_task(packer.get())
        await asyncio.sleep(0)
        assert not waiting.done()
        packer._ready.set()
        assert await asyncio.wait_for(waiting, 1) == (None,None)
        await real.sender.disconnect()
    asyncio.run(run())


def test_main_packer_is_preinstalled_before_first_get_and_other_sender_wait(monkeypatch):
    from telethon import errors
    from telethon.network.mtprotosender import MTProtoSender
    from tests.test_media_wait_deadline import Clock

    async def run():
        clock = Clock(monkeypatch)
        client = offline(DiagnosticTelegramClient)
        clock.attach(client)
        client.flood_sleep_threshold = 0
        assert client._sender._tgdl_native_ready.is_set()
        assert client._sender._connection is None
        # Every Diagnostic child (including the real _get_cdn_client
        # constructor) installs its own sender hook before connecting.
        assert offline(DiagnosticTelegramClient)._sender._tgdl_native_ready.is_set()
        main = RealSenderWire(client)
        auxiliary_sender = MTProtoSender(None,loggers=client._log)
        client._tgdl_observe_sender(auxiliary_sender)
        auxiliary = RealSenderWire(client,auxiliary_sender,dc=2)
        first_get = asyncio.create_task(main.sender._send_queue.get())
        await asyncio.sleep(0)
        aux_task = asyncio.create_task(client._call(auxiliary.sender,request(1)))
        await eventually(lambda: len(auxiliary.queued()) == 1)
        sent_aux = (await auxiliary.transmit())[0]
        # Same event-loop turn: first real main media is accepted, then a
        # different actual DC receives FLOOD before the empty getter wakes.
        start = clock.now
        target = asyncio.create_task(client._call(main.sender,request(2)))
        response = asyncio.create_task(auxiliary.reply(sent_aux,error=types.RpcError(420,"FLOOD_WAIT_45")))
        await response
        with pytest.raises(errors.FloodWaitError):
            await aux_task
        await eventually(lambda: len(main.queued()) == 1)
        await asyncio.sleep(0)
        assert not first_get.done()
        state = main.queued()[0]
        assert state.msg_id is None
        clock.now = start + 45
        main.sender._send_queue._ready.set()
        batch,_ = await asyncio.wait_for(first_get,1)
        assert batch == [state]
        main.sender._pending_state[state.msg_id] = state
        await main.reply(state)
        assert (await target).bytes == BLOCK
        await main.sender.disconnect()
        await auxiliary.sender.disconnect()
    asyncio.run(run())


def test_already_running_legacy_sender_handoff_requires_real_send_loop_and_shares_waiters():
    from telethon.network.mtprotosender import MTProtoSender

    async def run():
        client = offline(DiagnosticTelegramClient)
        sender = MTProtoSender(None,loggers=client._log)
        real = RealSenderWire(client,sender,dc=2)
        legacy_get = sender._send_queue.get
        old_left = asyncio.Event()
        advance = asyncio.Event()
        packed = []
        async def old_loop():
            assert await legacy_get() == (None,None)
            old_left.set()
            await advance.wait()
            while len(packed) < 2:
                batch,_ = await sender._send_queue.get()
                for state in batch:
                    if isinstance(state.request,functions.upload.GetFileRequest):
                        packed.append(state)
                        sender._pending_state[state.msg_id] = state
                        await real.reply(state)
                    elif not state.future.done():
                        # Only a synthetic nonmedia sentinel; prove the
                        # registration/packer flow never waits on handoff.
                        state.future.set_result("control")
        original_loop = asyncio.create_task(old_loop())
        sender._send_loop_handle = original_loop
        await asyncio.sleep(0)
        client._tgdl_observe_sender(sender)
        ready = sender._tgdl_native_ready
        await asyncio.wait_for(old_left.wait(),1)
        assert not ready.is_set()
        # A direct unrelated getter must not falsely confirm that the
        # actual sender loop switched to the new hook.
        bystander = asyncio.create_task(sender._send_queue.get())
        await asyncio.sleep(0)
        assert not ready.is_set()
        await cancel_all([bystander])
        tasks=[asyncio.create_task(client._call(sender,request(i+1))) for i in range(2)]
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not real.queued() and not ready.is_set()
        control=sender.send(functions.help.GetConfigRequest())
        assert len(sender._send_queue._deque) == 1
        advance.set()
        assert await asyncio.wait_for(control,1) == "control"
        assert all(result.bytes == BLOCK for result in await asyncio.wait_for(asyncio.gather(*tasks),1))
        await original_loop
        assert len(packed) == 2 and ready.is_set()
        assert client._tgdl_transport._reserved == 0
        await sender.disconnect()
    asyncio.run(run())


def test_handoff_timeout_and_terminal_disconnect_never_admit_media(monkeypatch):
    from telethon.network.mtprotosender import MTProtoSender
    import tgdl.media_transport as transport
    monkeypatch.setattr(transport,"SENDER_HANDOFF_SECONDS",.03)

    async def run():
        client = offline(DiagnosticTelegramClient)
        sender = MTProtoSender(None,loggers=client._log)
        real = RealSenderWire(client,sender,dc=3)
        legacy_get = sender._send_queue.get
        left = asyncio.Event()
        async def old_loop():
            assert await legacy_get() == (None,None)
            left.set()
            await asyncio.Future()  # stuck before its next get
        sender._send_loop_handle = asyncio.create_task(old_loop())
        await asyncio.sleep(0)
        client._tgdl_observe_sender(sender)
        await asyncio.wait_for(left.wait(),1)
        with pytest.raises(transport.MediaTransportBusy,match="尚未就绪"):
            await client._call(sender,request(1))
        assert not real.queued() and client._tgdl_transport._reserved == 0
        waiting = asyncio.create_task(client._call(sender,request(2)))
        await asyncio.sleep(0)
        await sender.disconnect()
        with pytest.raises(ConnectionError):
            await asyncio.wait_for(waiting,1)
        assert sender._tgdl_native_ready.is_set() and not real.queued()
        assert not sender._tgdl_native_media_futures and client._tgdl_transport._reserved == 0
    asyncio.run(run())


def test_exported_factory_installs_packer_before_original_connect(monkeypatch):
    from telethon.network.mtprotosender import MTProtoSender

    async def run():
        class ExportClient(DiagnosticTelegramClient):
            async def _get_dc(self,dc_id):
                return SimpleNamespace(id=dc_id,ip_address="192.0.2.4",port=443)
            async def __call__(self,request,*args,**kwargs):
                assert isinstance(request,functions.auth.ExportAuthorizationRequest)
                return SimpleNamespace(id=1,bytes=b"offline")
        client = offline(ExportClient)
        seen=[]
        async def connect(sender,wire):
            # Production factory must install before the library starts its
            # send loop. No actual socket, auth key or login in this test.
            assert sender._tgdl_native_ready.is_set()
            assert sender._send_loop_handle is None
            seen.append(sender)
            return True
        def send(sender,request,ordered=False):
            assert isinstance(request,functions.InvokeWithLayerRequest)
            future=asyncio.get_running_loop().create_future()
            future.set_result(None)
            return future
        monkeypatch.setattr(MTProtoSender,"connect",connect)
        monkeypatch.setattr(MTProtoSender,"send",send)
        exported=await client._create_exported_sender(4)
        assert seen == [exported]
        # Installation is idempotent; observation/borrow does not replace
        # its already active getter or create another handoff barrier.
        get=exported._send_queue.get
        client._tgdl_observe_sender(exported)
        assert exported._send_queue.get is get and exported._tgdl_native_ready.is_set()
    asyncio.run(run())


def test_real_send_loop_acks_late_ordinary_response_while_media_packer_is_deferred():
    from telethon import errors
    from telethon.tl.core import RpcResult, TLMessage

    async def run():
        client = offline(DiagnosticTelegramClient)
        client.flood_sleep_threshold = 0
        sender = client._sender
        real = RealSenderWire(client)
        packets = []
        async def wire_send(data):
            packets.append(data)
        sender._connection.send = wire_send
        # Use the true sender loop and true MessagePacker/RpcResult handler;
        # only the nonexistent network/encryption boundary is a local stub.
        sender._state.encrypt_message_data = lambda data: data
        sender._send_loop_handle = asyncio.create_task(sender._send_loop())
        a = asyncio.create_task(client._call(sender,request(1)))
        b = asyncio.create_task(client._call(sender,request(2)))
        await eventually(lambda: len(sender._pending_state) == 2)
        states={state.request.location.id:state for state in sender._pending_state.values()}
        c=asyncio.create_task(client._call(sender,request(3)))
        first_ack=4321
        response=asyncio.create_task(sender._process_message(TLMessage(first_ack,1,
                    RpcResult(states[1].msg_id,None,types.RpcError(420,"FLOOD_WAIT_45")))))
        await response
        with pytest.raises(errors.FloodWaitError):
            await a
        await eventually(lambda: any(first_ack in state.request.msg_ids for state in sender._last_acks)
                         and len(real.queued()) == 1)
        for _ in range(10):
            await asyncio.sleep(0)
        assert not c.done() and real.queued()[0].msg_id is None
        before=len(packets)
        late_ack=4325
        await sender._process_message(TLMessage(late_ack,1,RpcResult(states[2].msg_id,
                    bytes(types.upload.File(types.storage.FileUnknown(),0,BLOCK)),None)))
        assert (await b).bytes == BLOCK
        # Normal `_process_message` adds _pending_ack but no RequestState to
        # the packer; the media deferral must return the real sender loop to
        # its usual ACK handling instead of blocking control for 45s.
        try:
            await eventually(lambda:any(late_ack in state.request.msg_ids for state in sender._last_acks)
                             and len(packets)>before,timeout=.5)
            assert late_ack not in sender._pending_ack
            assert len(real.queued()) == 1 and real.queued()[0].msg_id is None
        finally:
            await cancel_all([c])
            await sender.disconnect()
    asyncio.run(run())


def test_blocked_orphans_only_recover_the_send_wires_contributing_to_the_obstruction(monkeypatch):
    from collections import deque
    from tgdl import media_transport
    async def run():
        gate = MediaTransport(clock=lambda: 100.0)
        root = object()
        other = object()
        owner = SimpleNamespace(_sender=root)
        old_scope = FileTransport(owner, active=False)
        blocked_scope = FileTransport(owner)
        # One old main-DC request has no bearing on the four requests that
        # fill another actual DC's cold window. Insertion order deliberately
        # places the main request first.
        expired = []
        for sender, dc in [(root, 1)] + [(other, 2)] * COLD_REQUESTS:
            p = media_transport._Permit(gate, old_scope, dc, B, gate._window(dc))
            p.raw = asyncio.get_running_loop().create_future()
            p.abandoned_at = 0.0
            p.sender = sender
            p.packed = True
            gate._accepted[p.raw] = p
            expired.append(p)
        waiter = media_transport._Waiter(blocked_scope, 2, B, asyncio.get_running_loop().create_future())
        gate._queue[blocked_scope] = deque([waiter])
        restarted = []
        class Watch:
            def __init__(self, sender):
                self.sender = sender
            def restart(self, lost, *, blocked_orphans=False):
                assert blocked_orphans
                assert all(p.sender is self.sender for p in lost)
                restarted.append(self.sender)
                return True
        monkeypatch.setattr(media_transport, "reply_watch", Watch)
        gate._fail_blocked_orphans()
        assert restarted == [other] and not waiter.future.done()
    asyncio.run(run())
