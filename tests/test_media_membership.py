"""Actual pinned Telegram self/media RPCs with synthetic identities and bytes."""
import asyncio
import hashlib
import struct
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from telethon import errors, functions, types
from telethon.tl.core import RpcResult
from telethon.network import MTProtoSender

from tests.test_media_transport import eventually, request
from tests.test_parallel_native_cleanup import document, offline
from tgdl import downloader
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_assist import unwrap_rpc
from tgdl.media_membership import MEMBERSHIP_TTL
from tgdl.media_transport import (REQUEST_BYTES as B, MAX_REQUESTS, MAX_REQUEST_BYTES,
                                  PREMIUM_MAX_REQUESTS, PREMIUM_MAX_REQUEST_BYTES,
                                  media_transport_scope)
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter

BLOCK = b"m" * B


def user(user_id=1, premium=True, **flags):
    values = dict(is_self=True, access_hash=3, premium=premium, first_name="Offline")
    values.update(flags)
    if values.get("bot"):
        values["bot_info_version"] = 1
    return types.User(user_id, **values)


def vector(*users):
    return struct.pack("<Ii", 0x1cb5c415, len(users)) + b"".join(map(bytes, users))


class Pipe:
    """The real native MessagePacker and result decoder, no dial/socket."""
    def __init__(self, client, sender=None, dc=1):
        self.client = client
        self.sender = client._sender if sender is None else sender
        client._tgdl_observe_sender(self.sender)  # install before starting synthetic send loop
        self.sender.auth_key.key = bytes((i+dc) % 256 for i in range(256))
        self.sender._user_connected = True
        self.sender._connection = SimpleNamespace(_dc_id=dc)
        self.sender.dc_id = dc
        self.sender._send_loop_handle = asyncio.current_task()
        self.active = {}
        self.all = []
        self.peak = self.peak_bytes = 0

    async def pack(self):
        if not self.sender._send_queue._deque:
            return []
        batch, _ = await self.sender._send_queue.get()
        for state in batch or ():
            raw = unwrap_rpc(state.request)
            if not isinstance(raw, (functions.users.GetUsersRequest, functions.upload.GetFileRequest,
                                    functions.upload.GetCdnFileRequest)):
                assert type(raw).__name__=="MsgsAck"
                continue
            self.sender._pending_state[state.msg_id] = state
            self.active[state.msg_id] = state, raw
            self.all.append(raw)
        self.peak = max(self.peak, len(self.media))
        self.peak_bytes = max(self.peak_bytes, self.media_bytes)
        return batch or []

    @property
    def media(self):
        return [(state, raw) for state, raw in self.active.values()
                if isinstance(raw, (functions.upload.GetFileRequest, functions.upload.GetCdnFileRequest))]

    @property
    def media_bytes(self):
        return sum(raw.limit for _, raw in self.media)

    @property
    def identities(self):
        return [(state, raw) for state, raw in self.active.values()
                if isinstance(raw, functions.users.GetUsersRequest)]

    async def result(self, state, *, users=None, error=None, data=None):
        _, raw = self.active.pop(state.msg_id)
        if error is not None:
            body = b""
        elif users is not None:
            body = vector(*users)
        elif isinstance(raw, functions.upload.GetCdnFileRequest):
            body = bytes(types.upload.CdnFile(data if data is not None else b"m"*raw.limit))
        else:
            body = bytes(types.upload.File(types.storage.FileUnknown(), 0,
                                          data if data is not None else b"m"*raw.limit))
        await self.sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id, body, error)))

    async def send_self(self):
        req = functions.users.GetUsersRequest([types.InputUserSelf()])
        task = asyncio.create_task(self.client._call(self.sender, req, flood_sleep_threshold=0))
        await eventually(lambda: any(isinstance(unwrap_rpc(state.request),functions.users.GetUsersRequest)
                                     for state in self.sender._send_queue._deque))
        await self.pack()
        state, _ = self.identities[-1]
        return task, state

    async def prove(self, value):
        task, state = await self.send_self()
        await self.result(state, users=[value])
        # A completed raw response itself must be visible immediately,
        # before the real _call consumer or done callback is scheduled.
        await task

    async def pump(self, cycles=10):
        for _ in range(cycles):
            await asyncio.sleep(0)
            if self.sender._send_queue._deque:
                await self.pack()


def client_and_wire(user_id=1, cls=DiagnosticTelegramClient):
    client = offline(cls)
    client._mb_entity_cache.set_self_user(user_id,False,None)
    client._tgdl_media_assist.enabled = False
    client._authorized = True
    return client, Pipe(client)


@pytest.mark.parametrize("flags", [
    {"min": True}, {"deleted": True}, {"bot": True}, {"is_self": False},
])
def test_full_server_self_only(flags):
    async def run():
        client, wire = client_and_wire()
        await wire.prove(user(**flags))
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await wire.prove(user(user_id=2))
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        task, state = await wire.send_self()
        await wire.result(state, users=[user(), user()])
        await task
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await wire.prove(user())
        assert client._tgdl_transport.native_capacity() == PREMIUM_MAX_REQUESTS
        await wire.prove(user(premium=False))
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
    asyncio.run(run())


def test_real_get_me_initial_self_and_two_distinct_accounts_no_cache_upgrade():
    async def run():
        a, wa = client_and_wire()
        b, wb = client_and_wire(2)
        # get_me(input_peer=True) only reads Telethon's local cache.
        a._mb_entity_cache.set_self_user(1,False,12)
        assert (await a.get_me(input_peer=True)).user_id == 1
        assert wa.identities == [] and a._tgdl_transport.native_capacity() == MAX_REQUESTS
        task = asyncio.create_task(a.get_me())
        await eventually(lambda: bool(wa.sender._send_queue._deque))
        await wa.pack()
        await wa.result(wa.identities[0][0], users=[user()])
        assert a._tgdl_transport.native_capacity() == PREMIUM_MAX_REQUESTS
        assert (await task).premium
        await wb.prove(user(2, False))
        assert b._tgdl_transport.native_capacity() == MAX_REQUESTS
        # A different actual sender returning self is not an identity witness.
        exported = Pipe(b, MTProtoSender(None,loggers=b._log),dc=4)
        t, state = await exported.send_self()
        await exported.result(state, users=[user(2, True)])
        await t
        assert b._tgdl_transport.native_capacity() == MAX_REQUESTS
        child, wc = client_and_wire(2)
        child._tgdl_cdn_parent = b
        t, state = await wc.send_self()
        await wc.result(state, users=[user(2, True)])
        await t
        assert b._tgdl_transport.native_capacity() == MAX_REQUESTS
        assert child._tgdl_transport.native_capacity() == MAX_REQUESTS
    asyncio.run(run())


def test_authoritative_profile_order_late_expired_response_and_new_generation():
    async def run():
        client, wire = client_and_wire()
        clock = [20.]
        client._tgdl_media_membership._clock = lambda: clock[0]
        older, first = await wire.send_self()
        newer, second = await wire.send_self()
        await wire.result(second, users=[user(premium=False)])
        await newer
        await wire.result(first, users=[user()])
        await older
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await wire.prove(user())
        assert client._tgdl_transport.native_capacity() == PREMIUM_MAX_REQUESTS
        older, first = await wire.send_self()
        # The real preprocessor only acts on explicit, matching self events.
        await client._preprocess_updates([types.UpdateUser(1)],[user(premium=False)],[])
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await wire.result(first, users=[user()])
        await older
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await client._preprocess_updates([types.UpdateUser(2)],[user()],[])
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await client._preprocess_updates([types.UpdateUser(1)],[user()],[])
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        # A delayed positive natural vector can never grant paid capacity.
        # Require a real current self RPC, and do not extend TTL on a
        # subsequent positive natural event.
        await wire.prove(user())
        assert client._tgdl_transport.native_capacity() == PREMIUM_MAX_REQUESTS
        clock[0] += MEMBERSHIP_TTL - 1
        await client._preprocess_updates([types.UpdateUser(1)],[user()],[])
        clock[0] += 1
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await wire.prove(user())
        await client._preprocess_updates([types.UpdateUser(1)],[],[])
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        _, pending = await wire.send_self()
        clock[0] += MEMBERSHIP_TTL
        await wire.result(pending, users=[user()])
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await wire.prove(user())
        assert client._tgdl_transport.native_capacity() == PREMIUM_MAX_REQUESTS
        delayed, pending = await wire.send_self()
        # Synthetic new loop object: old real raw belongs to the retired
        # generation even if the same previously authorized key is reused.
        new_loop = asyncio.create_task(asyncio.sleep(100))
        wire.sender._send_loop_handle = new_loop
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await wire.result(pending, users=[user()])
        await delayed
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        await wire.prove(user())
        assert client._tgdl_transport.native_capacity() == PREMIUM_MAX_REQUESTS
        clock[0] += MEMBERSHIP_TTL
        assert client._tgdl_transport.native_capacity() == MAX_REQUESTS
        new_loop.cancel()
        await asyncio.gather(new_loop, return_exceptions=True)
    asyncio.run(run())


async def fill_media(client, pipe, count, scopes, *, rate=lambda:0, size=B, summary=False):
    with media_transport_scope(client, rate=rate, summary=summary,
                               remaining=lambda: 64*1024*1024) as scope:
        scopes.append(scope)
        return await asyncio.gather(*(client._call(pipe.sender, request(1,i*size,size)) for i in range(count)))


def test_actual_premium_window_grows_and_24_accepted_drains_before_ordinary_reopens():
    async def run():
        client, wire = client_and_wire()
        await wire.prove(user())
        gate=client._tgdl_transport
        scopes=[]
        download=asyncio.create_task(fill_media(client,wire,192,scopes))
        try:
            for current, grown in [(4,6),(6,9),(9,13),(13,16),(16,20),(20,24)]:
                await wire.pump(60)
                assert len(wire.media)==current
                assert gate._windows[1].limit==current
                for state,_ in wire.media:
                    await wire.result(state)
                await wire.pump(60)
                assert gate._windows[1].limit==grown
            assert len(wire.media)==24 and wire.media_bytes==24*B
            assert scopes[0].logical_cap==32
            accepted = len(wire.all)
            # A real GetUsers response with premium=False must be visible
            # before the subsequent media admission even if its done callback
            # has not yet had an event-loop turn.
            t, state = await wire.send_self()
            await wire.result(state,users=[user(premium=False)])
            assert gate.native_capacity()==16
            assert len(wire.media)==24 and gate._reserved==24 and gate._bytes==24*B
            await t
            await wire.pump(20)
            assert len(wire.all)==accepted+1
            initial = list(wire.media)
            for i,(state,_) in enumerate(initial[:9],1):
                await wire.result(state)
                await wire.pump(25)
                expected = 24-i if i<=8 else 16
                assert len(wire.media)==expected
                assert gate._reserved==expected and gate._bytes==expected*B
                assert len(wire.all)==accepted+1+int(i==9)
            while not download.done():
                for state,_ in wire.media:
                    await wire.result(state)
                await wire.pump()
            await download
            assert gate._reserved==0 and gate._bytes==0 and wire.peak==24
            assert scopes[0].logical_cap==32  # old layout unchanged
            with media_transport_scope(client) as new:
                assert new.logical_cap==16
        finally:
            if not download.done():
                download.cancel()
                await asyncio.gather(download,return_exceptions=True)
    asyncio.run(run())


def test_premium_multiple_dcs_cdn_share_total_bytes_and_independent_ordinary():
    async def run():
        client, main=client_and_wire()
        await main.prove(user())
        gate=client._tgdl_transport
        exp=Pipe(client, MTProtoSender(None,loggers=client._log),dc=4)
        cdn, child=client_and_wire()
        cdn._tgdl_cdn_parent=client
        child.sender.dc_id=7
        other, independent=client_and_wire(2)
        await independent.prove(user(2,False))
        # Existing warm windows are independent of the global budget.
        for dc in (1,4,7):
            gate._window(dc).limit=32
        gate._sync_capacity()
        for dc in (1,4,7):gate._window(dc).limit=32
        async def drive_cdn():
            with media_transport_scope(client):
                return await asyncio.gather(*(cdn._call(child.sender,functions.upload.GetCdnFileRequest(b"token",i*B,B))
                                              for i in range(24)))
        tasks=[asyncio.create_task(fill_media(client,main,24,[])),
               asyncio.create_task(fill_media(client,exp,24,[],size=4*B)),
               asyncio.create_task(drive_cdn()),
               asyncio.create_task(fill_media(other,independent,24,[]))]
        peaks=(0,0)
        try:
            for _ in range(200):
                for wire in (main,exp,child,independent):
                    await wire.pump(2)
                count=sum(len(wire.media) for wire in (main,exp,child))
                size=sum(wire.media_bytes for wire in (main,exp,child))
                peaks=max(peaks[0],count),max(peaks[1],size)
                assert count<=32 and size<=PREMIUM_MAX_REQUEST_BYTES
                assert len(independent.media)<=16 and independent.media_bytes<=MAX_REQUEST_BYTES
                for wire in (main,exp,child,independent):
                    # Mix large native requests with 128KiB across DCs.
                    for state,_ in wire.media[:2]:
                        await wire.result(state)
                if all(t.done() for t in tasks):break
            await asyncio.gather(*tasks)
            assert peaks[1]==PREMIUM_MAX_REQUEST_BYTES
            assert len([r for r in child.all if isinstance(r,functions.upload.GetCdnFileRequest)])==24
            assert gate._reserved==0
        finally:
            for t in tasks:
                if not t.done():t.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
    asyncio.run(run())


@pytest.mark.parametrize("premium", [False,True])
@pytest.mark.parametrize("monitored", [False,True])
def test_actual_download_one_member_capacity_and_integrity(tmp_path, premium, monitored):
    async def run():
        client, wire=client_and_wire()
        await wire.prove(user(premium=premium))
        # Establish a real healthy warm window with no local disk timing
        # dependency, then prove the production file actually uses it. The
        # separate 130MiB alternating A/B measures cold growth explicitly.
        cap=32 if premium else 16
        prime=asyncio.create_task(fill_media(client,wire,256,[]))
        for _ in range(80):
            await wire.pump(50)
            for state,_ in wire.media:await wire.result(state)
            if prime.done():break
        await asyncio.wait_for(prime,3)
        assert client._tgdl_transport._windows[1].limit==cap
        wire.all.clear();wire.peak=wire.peak_bytes=0
        size=40*1024*1024+17
        payload=(BLOCK*((size+B-1)//B))[:size]
        doc=document(size)
        message=types.Message(1,types.PeerChannel(123),date=datetime.now(timezone.utc),
                              media=types.MessageMediaDocument(document=doc))
        flow=MonitorFlow(MonitorPause(),SharedSpeedLimiter(),lambda:1) if monitored else None
        # Old file count / per-file options must not silently constrain the
        # ordinary or member automatic raw window; real library iterators
        # and native staging publish the same exact bytes.
        task=asyncio.create_task(downloader._download_one(client,message,tmp_path,"media",skip_existing=False,
              stats=downloader.DownloadStats(),chunk_concurrency=2, monitor_flow=flow))
        # Withhold replies until every logical lane has requested its
        # first block. This makes the limit assertion independent of clock
        # or Windows vs Linux writer throughput.
        async def first_window():
            while len(wire.media)<cap:
                await wire.pump(10)
                await asyncio.sleep(.001)
        await asyncio.wait_for(first_window(),5)
        assert len(wire.media)==cap and wire.media_bytes==cap*B
        async def drive():
            while not task.done():
                await wire.pump(5)
                for state,raw in wire.media:
                    await wire.result(state,data=payload[raw.offset:raw.offset+raw.limit])
                await asyncio.sleep(.001)
        await asyncio.wait_for(drive(),10)
        path=await task
        assert path is not None
        assert hashlib.sha256(path.read_bytes()).digest()==hashlib.sha256(payload).digest()
        assert wire.peak == cap
        assert wire.peak_bytes == wire.peak * B
        assert wire.peak_bytes <= (PREMIUM_MAX_REQUEST_BYTES if premium else MAX_REQUEST_BYTES)
        assert len([r for r in wire.all if isinstance(r,functions.upload.GetFileRequest)])==(size+B-1)//B
    asyncio.run(run())


@pytest.mark.parametrize("premium", [False,True])
@pytest.mark.parametrize("monitored", [False,True])
def test_slow_writer_buffer_is_bounded_for_current_profile(tmp_path, monkeypatch, premium, monitored):
    from tgdl.chunk_io import ChunkWriter
    async def run():
        client, wire=client_and_wire()
        await wire.prove(user(premium=premium))
        cap=32 if premium else 16
        gate=client._tgdl_transport
        gate._sync_capacity()
        gate._window(1).limit=cap
        allow=asyncio.Event()
        entered=[]
        original=ChunkWriter.commit
        async def commit(writer,offset,data):
            if not allow.is_set():
                entered.append(offset)
                await allow.wait()
            return await original(writer,offset,data)
        monkeypatch.setattr(ChunkWriter,"commit",commit)
        size=16*1024*1024+1
        msg=types.Message(1,types.PeerChannel(1),date=datetime.now(timezone.utc),
                          media=types.MessageMediaDocument(document=document(size)))
        flow=MonitorFlow(MonitorPause(),SharedSpeedLimiter(),lambda:2) if monitored else None
        task=asyncio.create_task(downloader._download_one(client,msg,tmp_path,"slow",skip_existing=False,
                                  stats=downloader.DownloadStats(),monitor_flow=flow))
        try:
            for _ in range(80):
                await wire.pump(10)
                for state,raw in wire.media:await wire.result(state,data=BLOCK[:min(raw.limit,size-raw.offset)])
                if len(entered)==cap:break
                await asyncio.sleep(.002)
            assert len(entered)==cap and len(set(entered))==cap
            before=len(wire.all)
            for _ in range(10):
                await wire.pump(10);await asyncio.sleep(.001)
            assert len(wire.all)==before and gate._reserved==0
            assert gate._windows[1].limit==cap, "Slow local writes are not network damage"
            allow.set()
            for _ in range(200):
                await wire.pump(10)
                for state,raw in wire.media:await wire.result(state,data=BLOCK[:min(raw.limit,size-raw.offset)])
                if task.done():break
                await asyncio.sleep(.002)
            result=await asyncio.wait_for(task,5)
            assert result.read_bytes()==b"m"*size
        finally:
            allow.set()
            if not task.done():task.cancel();await asyncio.gather(task,return_exceptions=True)
    asyncio.run(run())


def test_self_authorization_failure_stays_unknown_until_standard_self_proof():
    async def run():
        client, wire=client_and_wire()
        await wire.prove(user())
        task,state=await wire.send_self()
        await wire.result(state,error=types.RpcError(401,"AUTH_KEY_UNREGISTERED"))
        assert client._tgdl_transport.native_capacity()==16
        with pytest.raises(errors.AuthKeyUnregisteredError):await task
        assert client._tgdl_media_membership._verified is None and not wire.identities
        await wire.prove(user())
        assert client._tgdl_transport.native_capacity()==32
    asyncio.run(run())


def test_both_monitor_entrypoints_shared_native_policy_old_values_only_external():
    async def run():
        for user_id,paid,workers,old,rate in [(1,False,2,2,1024),(2,True,3,4,2048)]:
            client,wire=client_and_wire(user_id)
            await wire.prove(user(user_id,paid))
            limiter=SharedSpeedLimiter()
            governor=limiter.bind_auto_throttle(log=lambda _:None)
            # Shared policy called by the main Tk dispatch and extra-account
            # monitor runtime. Actual external backend still gets old cap.
            governor.set_transport_ceiling(workers,old,client)
            governor.configure(rate,True)
            assert governor.effective_workers==workers
            assert governor.effective_chunks==(32 if paid else 16)
            assert limiter.bytes_per_second==rate*1024
            flow=MonitorFlow(MonitorPause(),limiter,lambda:governor.effective_chunks,lambda:old)
            assert flow.external_chunks()==old
            # Same old settings with a custom/external client stay legacy.
            governor.set_transport_ceiling(workers,old,object())
            assert governor.effective_chunks==old and governor.effective_workers==workers
    asyncio.run(run())


def test_intervening_true_downgrade_reupgrade_cannot_reuse_old_32_health():
    async def run():
        client,wire=client_and_wire()
        await wire.prove(user())
        gate=client._tgdl_transport
        gate._sync_capacity()
        state=gate._window(1)
        state.limit=32
        state.healthy=31;state.failure_healthy_bytes=2*B
        state.saturated=True
        before=state.epoch
        # Both actual raw identity responses arrive before any media gate
        # callback. Same cap at the end is not evidence of uninterrupted
        # member eligibility.
        first,a=await wire.send_self()
        second,b=await wire.send_self()
        await wire.result(a,users=[user(premium=False)])
        await wire.result(b,users=[user()])
        await first;await second
        assert gate.native_capacity()==32
        gate._sync_capacity()
        assert state.limit==16 and state.epoch>before and not state.saturated
        assert state.healthy==state.failure_healthy_bytes==0
    asyncio.run(run())


def test_valid_premium_still_respects_real_rate_cap_and_flood_deadline():
    async def run():
        client,wire=client_and_wire()
        client.flood_sleep_threshold=0
        await wire.prove(user())
        clock=[0.]
        gate=client._tgdl_transport
        gate._clock=lambda:clock[0]
        task=asyncio.create_task(fill_media(client,wire,36,[],rate=lambda:1024*1024))
        for _ in range(9):
            await wire.pump(30)
            assert len(wire.media)==4
            clock[0]+=.08
            for state,_ in wire.media:await wire.result(state)
        await task
        assert wire.peak==4 and gate.native_capacity()==32
        transfer=asyncio.create_task(client._call(wire.sender,request(),flood_sleep_threshold=0))
        await wire.pump(20)
        await wire.result(wire.media[0][0],error=types.RpcError(420,"FLOOD_PREMIUM_WAIT_45"))
        with pytest.raises(errors.FloodPremiumWaitError):await transfer
        before=len(wire.all)
        with pytest.raises(errors.FloodPremiumWaitError):
            await client._call(wire.sender,request(),flood_sleep_threshold=0)
        assert len(wire.all)==before and gate.native_capacity()==32
        assert gate._windows[1].limit==2 and client._tgdl_media_waits.has_active_wait()
    asyncio.run(run())


def test_explicit_main_auth_failure_retires_member_before_raw_callback_but_isolates_other_keys():
    async def run():
        client,wire=client_and_wire()
        independent,iwire=client_and_wire(2)
        await wire.prove(user())
        await iwire.prove(user(2))
        client.flood_sleep_threshold=0
        gate=client._tgdl_transport
        assert gate.native_capacity()==32
        async def fail(pipe,code,message,exception):
            task=asyncio.create_task(client._call(pipe.sender,request(),flood_sleep_threshold=0))
            await pipe.pump(40)
            assert pipe.media
            await pipe.result(pipe.media[0][0],error=types.RpcError(code,message))
            with pytest.raises(exception):await task
        await fail(wire,400,"FILE_REFERENCE_EXPIRED",errors.FileReferenceExpiredError)
        assert gate.native_capacity()==32
        export=Pipe(client,MTProtoSender(None,loggers=client._log),dc=4)
        await fail(export,401,"AUTH_KEY_UNREGISTERED",errors.AuthKeyUnregisteredError)
        assert gate.native_capacity()==32
        # Old media raw failure must not revoke newer, independently
        # confirmed current root transport generation evidence.
        previous=asyncio.create_task(client._call(wire.sender,request(),flood_sleep_threshold=0))
        await wire.pump(40)
        old_state=wire.media[0][0]
        generation=asyncio.create_task(asyncio.sleep(30))
        wire.sender._send_loop_handle=generation
        await wire.prove(user())
        await wire.result(old_state,error=types.RpcError(406,"AUTH_KEY_DUPLICATED"))
        assert gate.native_capacity()==32
        with pytest.raises(errors.AuthKeyDuplicatedError):await previous
        live=asyncio.create_task(client._call(wire.sender,request(),flood_sleep_threshold=0))
        await wire.pump(40)
        await wire.result(wire.media[0][0],error=types.RpcError(406,"AUTH_KEY_DUPLICATED"))
        # Actual raw is complete, the awaiting consumer/callback has not
        # run yet. Membership only is invalidated, original RPC preserved.
        assert not live.done()
        assert gate.native_capacity()==16
        assert client._tgdl_media_membership._verified is None
        assert independent._tgdl_transport.native_capacity()==32
        with pytest.raises(errors.AuthKeyDuplicatedError):await live
        generation.cancel();await asyncio.gather(generation,return_exceptions=True)
    asyncio.run(run())


def test_member_downgrade_count_below_16_still_waits_for_actual_2mib_byte_budget():
    async def run():
        client,wire=client_and_wire()
        await wire.prove(user())
        gate=client._tgdl_transport
        gate._sync_capacity()
        gate._window(1).limit=32  # previously healthy paid window
        task=asyncio.create_task(fill_media(client,wire,18,[],size=4*B))
        await wire.pump(50)
        assert len(wire.media)==8 and gate._bytes==PREMIUM_MAX_REQUEST_BYTES
        await wire.prove(user(premium=False))
        before=len(wire.all)
        assert gate.native_capacity()==16
        media=list(wire.media)
        for i,(state,_) in enumerate(media[:5],1):
            await wire.result(state)
            await wire.pump(30)
            expected=8-i if i<=4 else 4
            assert len(wire.media)==expected and gate._bytes==expected*4*B
            assert len(wire.all)==before+int(i==5)
        while not task.done():
            for state,_ in wire.media:await wire.result(state)
            await wire.pump()
        await task
        assert gate._reserved==0 and gate._bytes==0
    asyncio.run(run())


@pytest.mark.parametrize("count,amount,expected",[(24,B,16),(8,4*B,4)])
def test_true_packer_first_submission_rechecks_downgrade_before_self_callback(count,amount,expected):
    async def run():
        client,wire=client_and_wire()
        await wire.prove(user())
        gate=client._tgdl_transport
        gate._sync_capacity();gate._window(1).limit=32
        check,state=await wire.send_self()
        download=asyncio.create_task(fill_media(client,wire,count,[],size=amount))
        await eventually(lambda: gate._reserved==count)
        assert not wire.media and gate._packed==gate._packed_bytes==0
        await wire.result(state,users=[user(premium=False)])
        assert not check.done()
        # BEFORE the normal self await or callbacks run, the real packer
        # selects only the new 16/2MiB first-send eligibility.
        await wire.pack()
        assert len(wire.media)==expected and wire.media_bytes==MAX_REQUEST_BYTES
        assert gate._packed==expected and gate._packed_bytes==MAX_REQUEST_BYTES
        assert gate._reserved==count
        await check
        # Once these genuine packed requests settle, the original deferred
        # states resume without an invented error or a second application
        # download attempt.
        while not download.done():
            for state,_ in wire.media:
                await wire.result(state)
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            if wire.sender._send_queue._deque:
                await asyncio.wait_for(wire.pack(),2)
            assert len(wire.media)<=expected and wire.media_bytes<=MAX_REQUEST_BYTES
        await download
        assert gate._packed==gate._packed_bytes==gate._reserved==gate._bytes==0
        assert len([r for r in wire.all if isinstance(r,functions.upload.GetFileRequest)])==count
    asyncio.run(run())


def test_first_pack_account_count_bytes_across_two_real_dcs_and_downgrade():
    async def run():
        client,main=client_and_wire()
        await main.prove(user())
        other=Pipe(client,MTProtoSender(None,loggers=client._log),dc=4)
        gate=client._tgdl_transport;gate._sync_capacity()
        gate._window(1).limit=gate._window(4).limit=32
        check,state=await main.send_self()
        a=asyncio.create_task(fill_media(client,main,12,[]))
        b=asyncio.create_task(fill_media(client,other,12,[]))
        await eventually(lambda:gate._reserved==24)
        await main.result(state,users=[user(premium=False)])
        await main.pack()
        await other.pack()
        assert len(main.media)+len(other.media)==16
        assert main.media_bytes+other.media_bytes==2*1024*1024
        assert gate._packed==16 and gate._packed_bytes==MAX_REQUEST_BYTES
        await check
        # Only DC1 receives replies. DC4's real waiting packer wakes when
        # shared account bytes are genuinely returned by a different sender.
        blocked=asyncio.create_task(other.sender._send_queue.get())
        await asyncio.sleep(0)
        assert not blocked.done()
        await main.result(main.media[0][0])
        batch,_=await asyncio.wait_for(blocked,2)
        assert len(batch)==1 and gate._packed==16
        for state in batch:
            raw=unwrap_rpc(state.request)
            other.sender._pending_state[state.msg_id]=state
            other.active[state.msg_id]=state,raw;other.all.append(raw)
        while not (a.done() and b.done()):
            for wire in (main,other):
                for state,_ in wire.media:await wire.result(state)
            await asyncio.sleep(0);await asyncio.sleep(0)
            for wire in (main,other):
                if wire.sender._send_queue._deque:await asyncio.wait_for(wire.pack(),2)
            assert len(main.media)+len(other.media)<=16
            assert gate._packed_bytes<=MAX_REQUEST_BYTES
        await asyncio.gather(a,b)
        assert gate._packed==gate._packed_bytes==0
    asyncio.run(run())


def test_complete_contradictory_self_id_revokes_old_verification():
    async def run():
        client,wire=client_and_wire()
        await wire.prove(user())
        await wire.prove(user(user_id=2))
        member=client._tgdl_media_membership
        assert client._self_id==1 and client._tgdl_transport.native_capacity()==16
        assert member._verified is None and member._proof is None
        await client._preprocess_updates([types.UpdateUser(1)],[user()],[])
        assert client._tgdl_transport.native_capacity()==16 and not wire.identities
        await wire.prove(user(user_id=1))
        assert client._tgdl_transport.native_capacity()==32
    asyncio.run(run())


def test_downgrade_deferred_first_pack_cancel_preserves_actual_packed_raw_only():
    async def run():
        client,wire=client_and_wire()
        await wire.prove(user())
        gate=client._tgdl_transport
        gate._sync_capacity();gate._window(1).limit=32
        check,state=await wire.send_self()
        task=asyncio.create_task(fill_media(client,wire,24,[]))
        await eventually(lambda:gate._reserved==24)
        await wire.result(state,users=[user(premium=False)])
        await wire.pack();await check
        assert gate._reserved==24 and gate._packed==16
        # Enter the real packer's deferred queue, then cancel the file. Only
        # the eight never-packed requests can be physically removed.
        blocked=asyncio.create_task(wire.sender._send_queue.get())
        await asyncio.sleep(0)
        assert not blocked.done()
        raw=[s.future for s,_ in wire.media]
        task.cancel();await asyncio.gather(task,return_exceptions=True)
        await eventually(lambda:gate._reserved==16)
        assert gate._packed==16 and all(not f.done() for f in raw)
        assert not any(isinstance(unwrap_rpc(s.request),functions.upload.GetFileRequest)
                       for s in wire.sender._send_queue._deque)
        await asyncio.wait_for(blocked,2)
        for state,_ in wire.media:await wire.result(state)
        await eventually(lambda:gate._reserved==0)
        assert gate._packed==gate._packed_bytes==gate._bytes==0
    asyncio.run(run())




def test_expired_paid_proof_never_generates_control_rpc_even_with_healthy_saturated_long_run():
    async def run():
        client,wire=client_and_wire()
        member=client._tgdl_media_membership
        now=[5.]
        member._clock=lambda:now[0]
        await wire.prove(user())
        gate=client._tgdl_transport
        assert gate.native_capacity()==32
        now[0]+=MEMBERSHIP_TTL
        assert gate.native_capacity()==16
        scope_holder=[]
        task=asyncio.create_task(fill_media(client,wire,512,scope_holder,summary=True))
        for _ in range(100):
            await wire.pump(50)
            assert not wire.identities
            for state,_ in wire.media:
                await wire.result(state)
            if task.done():break
        await asyncio.wait_for(task,3)
        assert wire.peak==16 and wire.peak_bytes==MAX_REQUEST_BYTES
        assert len([req for req in wire.all if isinstance(req,functions.users.GetUsersRequest)])==1
        assert len([req for req in wire.all if isinstance(req,functions.upload.GetFileRequest)])==512
        assert scope_holder[0].logical_cap==16 and gate.native_capacity()==16
        # The ordinary application's existing get_me call, not a downloader
        # timer/health event, can naturally restore real member capacity.
        me=asyncio.create_task(client.get_me())
        await eventually(lambda:bool(wire.sender._send_queue._deque))
        await wire.pack()
        await wire.result(wire.identities[0][0],users=[user()])
        assert (await me).premium and gate.native_capacity()==32
        assert scope_holder[0].logical_cap==16
        with media_transport_scope(client) as new:
            assert new.logical_cap==32
    asyncio.run(run())


@pytest.mark.parametrize("diagnostic",[False,True])
def test_passive_observation_keeps_standard_ordered_control_and_native_flood(diagnostic):
    from telethon import TelegramClient
    async def run():
        client=offline(DiagnosticTelegramClient if diagnostic else TelegramClient)
        client._authorized=True
        sender=client._sender
        sender.auth_key.key=bytes(range(256))
        sender._user_connected=True
        sender._connection=SimpleNamespace(_dc_id=1)
        sender._send_loop_handle=asyncio.current_task()
        client.flood_sleep_threshold=0
        # No downloader-owned control method gate/queue hook beyond the
        # existing media-only wrapper. Ordered native batch remains exact.
        reqs=[functions.users.GetUsersRequest([types.InputUserSelf()]),functions.PingRequest(ping_id=9)]
        task=asyncio.create_task(client._call(sender,reqs,ordered=True,flood_sleep_threshold=0))
        await eventually(lambda:len(sender._send_queue._deque)>=2)
        head,tail=list(sender._send_queue._deque)
        assert tail.after is head
        batch,_=await sender._send_queue.get()
        assert batch==[head,tail] and head.msg_id is not None and tail.msg_id is not None
        for state in batch:sender._pending_state[state.msg_id]=state
        await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(head.msg_id,vector(user()),None)))
        await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(tail.msg_id,bytes(types.Pong(tail.msg_id,9)),None)))
        response=await task
        assert response[0][0].premium
        if diagnostic:
            assert client._tgdl_transport.native_capacity()==32
            assert not hasattr(sender,"_tgdl_optional_self_probes")
            assert not hasattr(sender,"_tgdl_self_method_waits")
        # A normal actual GetUsers wait is left to the real Telethon _call
        # exactly like the original ordinary control path; no separate
        # method ledger, mirror, synthesized media wait, or extra RPC.
        method=functions.users.GetUsersRequest.CONSTRUCTOR_ID
        task=asyncio.create_task(client._call(sender,functions.users.GetUsersRequest([types.InputUserSelf()]),
                                              flood_sleep_threshold=0))
        await eventually(lambda:any(isinstance(unwrap_rpc(s.request),functions.users.GetUsersRequest)
                                    for s in sender._send_queue._deque))
        batch,_=await sender._send_queue.get()
        state=next(s for s in batch if isinstance(unwrap_rpc(s.request),functions.users.GetUsersRequest))
        sender._pending_state[state.msg_id]=state
        await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,b"",types.RpcError(420,"FLOOD_WAIT_75"))))
        with pytest.raises(errors.FloodWaitError) as raw:await task
        assert raw.value.seconds==75 and client._flood_waited_requests[method]>0
        with pytest.raises(errors.FloodWaitError):await client._call(sender,reqs[0],flood_sleep_threshold=0)
        if diagnostic:
            assert client._tgdl_transport.native_capacity()==16
            assert not client._tgdl_media_waits.has_active_wait()
        # A control Ping is unrelated to the native actual GetUsers wait.
        ping=sender.send(functions.PingRequest(ping_id=10))
        batch,_=await sender._send_queue.get()
        assert any(state.future is ping for state in batch or ())
        ping.cancel()
    asyncio.run(run())


def test_standard_get_me_can_initially_bind_real_id_without_inventing_paid_cache():
    async def run():
        client,wire=client_and_wire()
        client._mb_entity_cache.set_self_user(None,False,None)
        task=asyncio.create_task(client.get_me())
        await eventually(lambda:bool(wire.sender._send_queue._deque))
        await wire.pack()
        await wire.result(wire.identities[0][0],users=[user()])
        # The passive raw observation cannot grant capacity while the
        # actual application's self identity remains unknown.
        assert client._self_id is None and client._tgdl_transport.native_capacity()==16
        result=await task
        assert result.id==client._self_id==1 and client._tgdl_transport.native_capacity()==32
    asyncio.run(run())


@pytest.mark.parametrize("packed",[False,True])
def test_passive_native_control_cancellation_matches_unmodified_library(packed):
    from telethon import TelegramClient
    async def run(cls):
        client=offline(cls)
        sender=client._sender
        sender.auth_key.key=bytes(range(256))
        sender._user_connected=True
        sender._connection=SimpleNamespace(_dc_id=1)
        sender._send_loop_handle=asyncio.current_task()
        task=asyncio.create_task(client._call(sender,functions.users.GetUsersRequest([types.InputUserSelf()])))
        await eventually(lambda:bool(sender._send_queue._deque))
        state=sender._send_queue._deque[0]
        if packed:
            batch,_=await sender._send_queue.get()
            assert batch==[state]
            sender._pending_state[state.msg_id]=state
        task.cancel();await asyncio.gather(task,return_exceptions=True)
        await asyncio.sleep(0)
        snapshot=(state.future.cancelled(),state in sender._send_queue._deque,
                  any(item is state for item in sender._pending_state.values()))
        if packed:
            # Observe the original native BadMsg behavior, without changing
            # normal control cancellation or inventing an app wait.
            await sender._handle_bad_notification(SimpleNamespace(
                obj=types.BadMsgNotification(state.msg_id,0,16),msg_id=state.msg_id+4))
        queued=state in sender._send_queue._deque
        if queued:
            batch,_=await asyncio.wait_for(sender._send_queue.get(),1)
            selected=state in (batch or ())
        else:
            selected=False
        return snapshot,queued,selected
    async def compare():
        baseline=await run(TelegramClient)
        passive=await run(DiagnosticTelegramClient)
        assert passive==baseline
    asyncio.run(compare())


@pytest.mark.parametrize("complete_negative",[False,True])
def test_initial_matching_negative_self_update_fences_earlier_standard_self_raw(complete_negative):
    async def run():
        client,wire=client_and_wire()
        member=client._tgdl_media_membership
        assert client._self_id==1 and member._verified is None
        initial,state=await wire.send_self()
        assert state.msg_id is not None
        await client._preprocess_updates([types.UpdateUser(1)],
                                         [user(premium=False)] if complete_negative else [],[])
        await wire.result(state,users=[user()])
        assert client._tgdl_transport.native_capacity()==16
        await initial
        # A positive natural vector cannot undo the fence, even though
        # current self ID is known. A subsequent standard RPC can.
        await client._preprocess_updates([types.UpdateUser(1)],[user()],[])
        assert client._tgdl_transport.native_capacity()==16
        await wire.prove(user())
        assert client._tgdl_transport.native_capacity()==32
    asyncio.run(run())
