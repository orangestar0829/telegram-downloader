"""Official media-only auxiliary candidate: actual pinned sender/packer, no network."""
import asyncio
import hashlib
import inspect
import math
import struct
from copy import copy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from weakref import ref

import pytest
from telethon import errors, functions, types
from telethon.crypto import AuthKey
from telethon.tl.alltlobjects import LAYER
from telethon.tl.core import RpcResult

from tests.test_media_transport import eventually, request
from tests.test_parallel_native_cleanup import document, offline
from tgdl import downloader, media_assist
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_assist import MediaAssist, _AuthorizedMediaSender, verified_endpoint, unwrap_rpc
from tgdl.media_transport import REQUEST_BYTES as B, MAX_REQUESTS, MAX_REQUEST_BYTES, media_transport_scope
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter


def config(options, *, expires=None, date=None):
    now = datetime.now(timezone.utc)
    values = dict(date=date or now,expires=expires or now+timedelta(hours=1),test_mode=False,
                  this_dc=1,dc_options=options,dc_txt_domain_name="offline",me_url_prefix="offline")
    for name,param in inspect.signature(types.Config).parameters.items():
        if param.default is inspect.Parameter.empty and name not in values:
            values[name]=1
    return types.Config(**values)


def endpoints():
    return [types.DcOption(1,"192.0.2.1",443), types.DcOption(1,"192.0.2.2",443,media_only=True)]


def test_endpoint_requires_fresh_unambiguous_same_dc_media_only_transport():
    options=endpoints()
    now=datetime.now(timezone.utc).timestamp()
    assert verified_endpoint(config(options),dc=1,ipv6=False,now=now) is not options[0]
    for bad in (
        options[:1], [types.DcOption(2,"192.0.2.2",443,media_only=True)],
        [types.DcOption(1,"192.0.2.2",443,media_only=True,cdn=True)],
        [types.DcOption(1,"192.0.2.2",443,media_only=True,tcpo_only=True)],
        [types.DcOption(1,"192.0.2.2",443,media_only=True,secret=b"offline")],
        [types.DcOption(1,"2001:db8::1",443,ipv6=True,media_only=True)],
        [types.DcOption(1,"not-an-ip",443,media_only=True)],
        options+[types.DcOption(1,"192.0.2.2",443)],
    ):
        assert verified_endpoint(config(bad),dc=1,ipv6=False,now=now) is None
    assert verified_endpoint(config(options,expires=datetime.now(timezone.utc)-timedelta(seconds=1)),dc=1,ipv6=False,now=now) is None
    ipv6=types.DcOption(1,"2001:db8::2",443,ipv6=True,media_only=True)
    same_address=types.DcOption(1,"2001:0db8:0000:0000:0000:0000:0000:0002",443,ipv6=True)
    assert verified_endpoint(config([ipv6,same_address]),dc=1,ipv6=True,now=now) is None


class PackedWire:
    """True Telethon MessagePacker plus RpcResult, synthetic socket/latency."""
    def __init__(self, client, payloads, cfg, *, rtt=.004, hold_initial=.0,
                 flood_auxiliary=False, auth_auxiliary=False, hol=False,
                 primary_ip="192.0.2.1", expected_aux_ip="192.0.2.2", enable_assist=True, premium=False):
        client._tgdl_media_assist.enabled=enable_assist
        self.client=client; self.payloads=payloads;self.cfg=cfg;self.rtt=rtt
        self.expected_aux_ip = expected_aux_ip
        self.premium=premium
        self.max_requests=32 if premium else 16
        self.hold_initial=hold_initial;self.flood_auxiliary=flood_auxiliary;self.auth_auxiliary=auth_auxiliary; self.hol=hol
        self.links=[];self.active={};self.counts={};self.peak=self.peak_bytes=0
        self.first_layers=[];self.first_waiting=set();self.first_done=set()  # Extra senders.
        self.aux_connects=0;self.cfg_requests=0;self.verified_primary_bytes=0
        self.started_after=None;self.closed_links=[];self.callbacks=[]
        # This is a synthetic key in an isolated MemorySession, never a user
        # session. Test the library independent key-holder constructor.
        client._sender.auth_key.key = bytes(range(256))
        wire=client._connection(primary_ip,443,1,loggers=client._log,proxy=client._proxy,local_addr=client._local_addr)
        self.attach(client._sender,wire,aux=False)

    def attach(self,sender,wire,*,aux):
        sender._user_connected=True;sender._connection=wire;wire._connected=True
        async def disconnect():
            wire._connected=False
            self.closed_links.append(sender)
            # Nothing is in flight on a closed socket.
            for key in [key for key in self.active if key[0] is sender]:del self.active[key]
        wire.disconnect=disconnect
        task=asyncio.create_task(self.drive(sender,aux))
        sender._send_loop_handle=task
        self.links.append(sender)

    async def aux_connect(self,sender,wire):
        self.aux_connects+=1
        assert sum(link.is_connected() for link in self.links)<=7
        assert sender.auth_key and sender.auth_key is not self.client._sender.auth_key
        assert sender.auth_key.key_id==self.client._sender.auth_key.key_id
        assert sender._updates_queue is None and sender._auth_key_callback is None and not sender._auto_reconnect
        assert sender._tgdl_native_ready.is_set() and wire._ip==self.expected_aux_ip and wire._dc_id==1
        assert wire._proxy==self.client._proxy and wire._local_addr==self.client._local_addr
        self.started_after=self.verified_primary_bytes
        self.attach(sender,wire,aux=True)
        return True

    async def config_reply(self):
        # Exercise original connect-style nested Config response capture;
        # the auxiliary manager never issues any GetConfig/probe itself.
        init=copy(self.client._init_request)
        init.query=functions.help.GetConfigRequest()
        response=await self.client._sender.send(functions.InvokeWithLayerRequest(LAYER,init))
        assert isinstance(response,types.Config)
        if self.client._tgdl_media_assist.enabled and not self.client._tgdl_media_assist._config_conflict:
            assert self.client._tgdl_media_assist.config is response

    async def drive(self,sender,aux):
        last_due=0.0
        loop=asyncio.get_running_loop()
        while True:
            batch,_=await sender._send_queue.get()
            for state in batch or ():
                raw=unwrap_rpc(state.request)
                if isinstance(raw,functions.users.GetUsersRequest):
                    assert not aux and len(raw.id)==1 and isinstance(raw.id[0],types.InputUserSelf)
                    sender._pending_state[state.msg_id]=state
                    body=struct.pack("<Ii",0x1cb5c415,1)+bytes(types.User(1,is_self=True,access_hash=3,premium=self.premium))
                    await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,body,None)))
                    continue
                if isinstance(raw,functions.help.GetConfigRequest):
                    assert not aux
                    self.cfg_requests+=1
                    sender._pending_state[state.msg_id]=state
                    await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,bytes(self.cfg),None)))
                    continue
                if not isinstance(raw,functions.upload.GetFileRequest):
                    # Native protocol ACKs are legitimate; no business/API
                    # request should be made on the dedicated connection.
                    assert isinstance(raw,types.MsgsAck) if hasattr(types,"MsgsAck") else \
                        type(raw).__name__=="MsgsAck"
                    continue
                if aux and sender not in self.first_done:
                    assert sender not in self.first_waiting
                    assert isinstance(state.request,functions.InvokeWithLayerRequest)
                    assert isinstance(state.request.query,functions.InitConnectionRequest)
                    self.first_layers.append(state.request)
                    self.first_waiting.add(sender)
                key=(sender,state.msg_id)
                sender._pending_state[state.msg_id]=state
                self.active[key]=raw.limit
                self.counts[sender]=self.counts.get(sender,0)+1
                self.peak=max(self.peak,len(self.active));self.peak_bytes=max(self.peak_bytes,sum(self.active.values()))
                allowed=self.max_requests+16*sum(link.is_connected() for link in self.links[1:])
                assert len(self.active)<=allowed and sum(self.active.values())<=allowed*B
                now=loop.time(); due=now+self.rtt
                if aux and sender not in self.first_done:
                    due+=self.hold_initial
                if self.hol:
                    # Same delayed logical blocks in both 1/2 connection
                    # tests; only a single stream's ordered delivery stalls.
                    if raw.offset//B % 97 == 32:
                        due += self.rtt*5
                    due=max(due,last_due)
                    last_due=due
                self.callbacks.append(loop.call_at(due,self.schedule,sender,state,raw,aux))

    def schedule(self,sender,state,raw,aux):
        asyncio.create_task(self.reply(sender,state,raw,aux))

    async def reply(self,sender,state,raw,aux):
        self.active.pop((sender,state.msg_id),None)
        if state.future.done():
            return
        if aux and sender not in self.first_done:
            self.first_done.add(sender);self.first_waiting.discard(sender)
            if self.flood_auxiliary or self.auth_auxiliary:
                error=(types.RpcError(420,"FLOOD_WAIT_45") if self.flood_auxiliary else
                       types.RpcError(406,"AUTH_KEY_DUPLICATED") if self.auth_auxiliary=="shared" else
                       types.RpcError(401,"USER_DEACTIVATED_BAN") if self.auth_auxiliary=="ban" else
                       types.RpcError(401,"AUTH_KEY_UNREGISTERED"))
                await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,None,error)))
                return
        data=self.payloads[raw.location.id][raw.offset:raw.offset+raw.limit]
        if not aux:
            self.verified_primary_bytes+=len(data)
        await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,bytes(types.upload.File(types.storage.FileUnknown(),0,data)),None)))

    async def close(self):
        await self.client._tgdl_media_assist.close()
        for sender in tuple(self.links):
            await sender.disconnect()
        for callback in self.callbacks:
            callback.cancel()


def make_message(size,id):
    doc=document(size)
    doc.id=id
    return types.Message(id,types.PeerChannel(123),date=datetime.now(timezone.utc),media=types.MessageMediaDocument(document=doc))


@pytest.mark.parametrize("monitored",[False,True])
@pytest.mark.parametrize("multiple",[False,True])
def test_real_download_engine_adds_connections_while_healthy(tmp_path,monkeypatch,monitored,multiple):
    async def run():
        client=offline(DiagnosticTelegramClient)
        sizes=[40*1024*1024+1,40*1024*1024+2] if multiple else [130*1024*1024+1]
        data={i+1:(bytes(range(256))*((n+255)//256))[:n] for i,n in enumerate(sizes)}
        wire=PackedWire(client,data,config(endpoints()),rtt=.04,hold_initial=.05)
        async def fake_connect(sender,connection):
            return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",fake_connect)
        init_original=client._init_request.query
        await wire.config_reply()
        limiter=SharedSpeedLimiter()
        governor=limiter.bind_auto_throttle(log=lambda _:None)
        governor.set_transport_ceiling(2,1,client)  # As both monitor entry points do.
        governor.configure(0,True)
        async def one(i,n):
            flow=MonitorFlow(MonitorPause(),limiter,lambda:governor.effective_chunks) if monitored else None
            target=tmp_path/str(i)
            return await downloader._download_one(client,make_message(n,i),target,"sample",skip_existing=False,
                        stats=downloader.DownloadStats(),monitor_flow=flow,chunk_concurrency=2)
        try:
            results=await asyncio.wait_for(asyncio.gather(*(one(i,n) for i,n in enumerate(sizes,1))),15)
            assert wire.aux_connects>=2 and wire.started_after>0
            assert len(wire.first_layers)==wire.aux_connects and wire.cfg_requests==1
            assert client._init_request.query is init_original
            assert sum(wire.counts.values()) == sum(math.ceil(n/B) for n in sizes)
            # The wire itself checks the bound of the open connections.
            assert wire.peak>MAX_REQUESTS and wire.peak_bytes>MAX_REQUEST_BYTES
            assert all(wire.counts[link]>1 for link in wire.links)
            for i,result in enumerate(results,1):
                assert hashlib.sha256(result.read_bytes()).digest()==hashlib.sha256(data[i]).digest()
            assert not wire.active and client._tgdl_transport._reserved==0
        finally:
            await wire.close()
    asyncio.run(run())


def test_missing_verified_endpoint_and_rate_never_start_auxiliary(monkeypatch):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()[:1]))
        async def forbidden(*args,**kwargs):
            pytest.fail("unverified/actively limited transfer must not open extra connection")
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",forbidden)
        await wire.config_reply()
        warm(client)
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
            # Even if a later original Config includes a media-only option,
            # a deliberate rate cap cannot make it eligible.
            wire.cfg=config(endpoints(),date=wire.cfg.date+timedelta(seconds=1));await wire.config_reply()
            warm(client)
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024,rate=lambda:1024*1024):
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
            assert len(wire.links)==1 and not client._tgdl_media_assist.members
        finally:
            await wire.close()
    asyncio.run(run())


def warm(client,primary=None,dc=1):
    """Set already established health for isolated lifecycle-only tests."""
    gate=client._tgdl_transport
    state=gate._window(dc);state.limit=MAX_REQUESTS
    pool=client._tgdl_media_assist._pool(primary or client._sender,dc)
    if pool is not None:
        for route in pool.routes.routes.values():
            route.successes=pool.routes._cohort_target();route.last_activity=gate._clock()
    return state


def newest(manager):
    return manager.members[-1] if manager.members else None


def opened(manager):
    return bool(manager.members) and all(a.setup is None for a in manager.members)


def test_first_flood_of_an_extra_connection_is_reported_and_keeps_the_connection(monkeypatch):
    from tests.test_media_wait_deadline import Clock
    async def run():
        clock=Clock(monkeypatch)
        client=offline(DiagnosticTelegramClient);client.flood_sleep_threshold=0
        clock.attach(client)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),rtt=.005,flood_auxiliary=True)
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                await eventually(lambda:opened(manager))
                extra=newest(manager);start=clock.now
                with pytest.raises(errors.FloodWaitError):
                    await client._call(client._sender,request(1))
                assert wire.counts=={client._sender:1,extra.sender:1}  # Not replayed on main.
                assert client.flood_snapshot()["FLOOD_WAIT"]==(1,45)
                clock.now=start+44.999
                with pytest.raises(errors.FloodWaitError):
                    await client._call(client._sender,request(1))
                assert sum(wire.counts.values())==2
                clock.now=start+45
                # A server wait says nothing about the connection itself.
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                assert extra.ready and wire.counts[extra.sender]==2 and wire.aux_connects==1
        finally:
            await wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("cancel",[False,True])
def test_media_endpoint_that_refuses_the_key_leaves_the_file_to_the_original_connection(monkeypatch,cancel):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),rtt=.005,hold_initial=.03,auth_auxiliary=True)
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                extra=newest(manager)
                task=asyncio.create_task(client._call(client._sender,request(1)))
                await eventually(lambda:extra.sender in wire.first_waiting)
                raw=next(iter(extra.sender._tgdl_native_media_futures))
                if cancel:
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):await task
                else:
                    assert (await task).bytes==b"x"*B
                await eventually(lambda:not manager.members)
                assert isinstance(raw.exception(),errors.AuthKeyUnregisteredError)
                assert manager.fatal is None and not manager.authorization_invalid
                warm(client)
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                await asyncio.sleep(.02)
                assert wire.aux_connects==1 and wire.counts[extra.sender]==1  # Never asked again.
                assert client._sender.is_connected() and client._tgdl_transport._reserved==0
        finally:
            await wire.close()
    asyncio.run(run())


def test_healthy_idle_retires_then_needs_new_evidence_and_cooldown(monkeypatch):
    now=[100.0]
    monkeypatch.setattr(media_assist,"IDLE_SECONDS",.03)
    async def run():
        client=offline(DiagnosticTelegramClient)
        client._tgdl_transport._clock=lambda:now[0]
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),rtt=.001)
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                await client._call(client._sender,request(1))
                first=newest(manager);assert first.ready
                await eventually(lambda:not manager.members)
                assert not first.sender.is_connected() and client._sender.is_connected()
                monkeypatch.setattr(media_assist,"IDLE_SECONDS",60.0)
                pool=manager._pools[1].routes
                assert len(pool.routes)==1 and pool.retry_after==116
                now[0]=115.9;warm(client)
                await client._call(client._sender,request(1))
                assert wire.aux_connects==1
                now[0]=116
                for route in pool.routes.values():route.successes-=2
                await client._call(client._sender,request(1))
                assert wire.aux_connects==1  # The cooldown alone is not enough.
                warm(client)
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                assert wire.aux_connects==2
                await client._call(client._sender,request(1));assert newest(manager).ready
        finally:
            await wire.close()
    asyncio.run(run())


def test_own_partial_connection_cancel_closes_only_extra_writer(monkeypatch):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()))
        entered=asyncio.Event();closed=asyncio.Event();seen=[]
        class Writer:
            def is_closing(self):return closed.is_set()
            def close(self):closed.set()
            async def wait_closed(self):pass
        async def connect(sender,connection):
            seen.append(sender)
            sender._connection=connection
            connection._writer=Writer()  # _connected is still false
            entered.set()
            await asyncio.Future()
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await asyncio.wait_for(entered.wait(),1)
                await client._tgdl_media_assist.close()
                assert closed.is_set() and len(seen)==1 and seen[0]._connection is None
                assert client._sender.is_connected() and client._tgdl_transport._reserved==0
        finally:
            await wire.close()
    asyncio.run(run())


def test_auxiliary_retire_waits_for_real_cancelled_consumer_raw(monkeypatch):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),rtt=.005,hold_initial=.08)
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                a=newest(manager)
                task=asyncio.create_task(client._call(client._sender,request(1)))
                await eventually(lambda:wire.first_waiting)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):await task
                assert not a.retiring
                manager._drain(a,"test retirement request")
                assert a.close_task is None and a.sender.is_connected()
                assert client._tgdl_transport._reserved==1
                await eventually(lambda:newest(manager) is None)
                assert not a.sender.is_connected() and client._sender.is_connected()
                assert client._tgdl_transport._reserved==0 and wire.aux_connects==1
        finally:
            await wire.close()
    asyncio.run(run())


def test_auxiliary_slow_writer_retains_bounded_per_file_blocks(tmp_path,monkeypatch):
    from tgdl.chunk_io import ChunkWriter
    async def run():
        size=40*1024*1024+1
        client=offline(DiagnosticTelegramClient)
        payload=(bytes(range(256))*((size+255)//256))[:size]
        wire=PackedWire(client,{1:payload},config(endpoints()),rtt=.04)
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply()
        # This test isolates bounded pending-write blocks after a legal
        # two-route trial. A 40MiB cold transfer is not guaranteed to supply
        # 16MiB of continuously saturated health before its remaining-data
        # threshold. Natural cold activation is verified separately by the
        # 130MiB / two 40MiB actual download-engine cases above.
        warm(client)
        manager=client._tgdl_media_assist
        with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
            assert (await client._call(client._sender,request(1))).bytes==payload[:B]
            await eventually(lambda:opened(manager))
            assert (await client._call(client._sender,request(1))).bytes==payload[:B]
            assert newest(manager).ready and len(newest(manager).pool.routes.routes)==2
            auxiliary=newest(manager).sender
            warm_aux_count=wire.counts[auxiliary]
            assert warm_aux_count==1 and wire.first_done and wire.aux_connects==1
        hold=asyncio.Event();release=asyncio.Event()
        original=ChunkWriter.commit
        async def commit(writer,offset,block):
            if wire.first_done and not release.is_set():
                hold.set()
                await release.wait()
            return await original(writer,offset,block)
        monkeypatch.setattr(ChunkWriter,"commit",commit)
        task=asyncio.create_task(downloader._download_one(client,make_message(size,1),tmp_path,"slow",
                    skip_existing=False,stats=downloader.DownloadStats(),chunk_concurrency=2))
        try:
            await asyncio.wait_for(hold.wait(),10)
            before=sum(wire.counts.values())
            await asyncio.sleep(.2)
            # A completed raw releases network budget; each logical worker
            # still owns at most one block awaiting its write. No refill of
            # local buffers while those workers are stopped.
            assert sum(wire.counts.values())-before<=client._tgdl_transport.request_capacity()
            await asyncio.sleep(.2)
            assert not wire.active and client._tgdl_transport._reserved==0
            release.set()
            result=await asyncio.wait_for(task,10)
            assert hashlib.sha256(result.read_bytes()).digest()==hashlib.sha256(payload).digest()
            assert wire.counts[auxiliary]>warm_aux_count  # Actual file data, not just the first reply.
        finally:
            release.set()
            if not task.done():task.cancel();await asyncio.gather(task,return_exceptions=True)
            await wire.close()
    asyncio.run(run())


def test_primary_keeps_serving_while_auxiliary_connection_setup_is_pending(monkeypatch):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),rtt=.003)
        entered=asyncio.Event();allow=asyncio.Event()
        async def connect(sender,connection):
            entered.set()
            await allow.wait()
            return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                await asyncio.wait_for(entered.wait(),1)
                assert not newest(manager).sender.is_connected()
                for _ in range(3):
                    assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                assert wire.counts[client._sender]==4 and not newest(manager).retiring
                allow.set()
                await eventually(lambda:opened(manager))
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                assert wire.aux_connects==1 and newest(manager).ready
        finally:
            allow.set();await wire.close()
    asyncio.run(run())


def test_primary_generation_end_closes_only_extras_and_resends_their_requests(monkeypatch):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),hold_initial=.1)
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                a=newest(manager)
                task=asyncio.create_task(client._call(client._sender,request(1)))
                await eventually(lambda:a.sender in wire.first_waiting)
                raw=next(iter(a.sender._tgdl_native_media_futures))
                # A real existing sender task reaches a terminal generation
                # (simulating its native reconnect) and is replaced.
                old_pool=manager._pools[1]
                old=client._sender._send_loop_handle
                old.cancel();await asyncio.gather(old,return_exceptions=True)
                client._sender._send_loop_handle=asyncio.create_task(wire.drive(client._sender,False))
                assert (await asyncio.wait_for(task,1)).bytes==b"x"*B
                assert isinstance(raw.exception(),ConnectionError)
                await eventually(lambda:not manager.members)
                new_pool=manager._pools[1]
                assert new_pool.primary is old_pool.primary and new_pool is not old_pool
                assert new_pool.trace.token != old_pool.trace.token
                assert new_pool.primary_trace.token != old_pool.primary_trace.token
                assert a.sender in wire.closed_links and client._sender not in wire.closed_links
                assert wire.counts[client._sender]==2 and wire.aux_connects==1
                assert client._sender.is_connected() and client._tgdl_transport._reserved==0
        finally:
            await wire.close()
    asyncio.run(run())


def test_stale_health_and_changed_proxy_never_open_a_new_media_socket(monkeypatch):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()))
        async def forbidden(*args,**kwargs):pytest.fail("stale generation or changed proxy may not try a new line")
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",forbidden)
        await wire.config_reply();warm(client)
        try:
            old=client._sender._send_loop_handle
            old.cancel();await asyncio.gather(old,return_exceptions=True)
            client._sender._send_loop_handle=asyncio.create_task(wire.drive(client._sender,False))
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                assert not client._tgdl_media_assist.members
                # Even new health evidence must not reuse a now-stale proxy
                # configuration or create a direct route instead.
                warm(client)
                client._proxy=("socks5","127.0.0.1",1)
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                assert not client._tgdl_media_assist.members
        finally:
            await wire.close()
    asyncio.run(run())


def test_auxiliary_connection_failure_keeps_primary_and_does_not_repeat(monkeypatch):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()))
        attempts=[]
        async def fail(sender,connection):
            attempts.append(connection._ip)
            sender._connection=connection
            raise ConnectionError("offline connection rejected")
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",fail)
        await wire.config_reply();warm(client)
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                await eventually(lambda:attempts and not client._tgdl_media_assist.members)
                for _ in range(3):
                    warm(client)
                    assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                assert attempts==["192.0.2.2"] and client._sender.is_connected()
        finally:
            await wire.close()
    asyncio.run(run())


def test_ipv6_verified_media_endpoint_preserves_proxy_and_local_binding(monkeypatch):
    async def run():
        client=offline(DiagnosticTelegramClient)
        client._use_ipv6=True
        client._proxy=("socks5","192.0.2.200",1080)
        client._local_addr=("2001:db8::5",0)
        eps=[types.DcOption(1,"2001:db8::1",443,ipv6=True),
             types.DcOption(1,"2001:db8::2",443,ipv6=True,media_only=True)]
        wire=PackedWire(client,{1:b"x"*B},config(eps),primary_ip="2001:db8::1",expected_aux_ip="2001:db8::2")
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        try:
            # Even if the only advertisement uses a different textual form
            # for the current main address, never parallelize that endpoint.
            wire.cfg=config([types.DcOption(1,"2001:0db8:0:0:0:0:0:1",443,ipv6=True,media_only=True)],date=wire.cfg.date+timedelta(seconds=1))
            await wire.config_reply()
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                assert not client._tgdl_media_assist.members
                wire.cfg=config(eps,date=wire.cfg.date+timedelta(seconds=1));await wire.config_reply();warm(client)
                await client._call(client._sender,request(1))
                manager=client._tgdl_media_assist
                await eventually(lambda:opened(manager))
                await client._call(client._sender,request(1))
                assert newest(manager).ready and wire.aux_connects==1
        finally:
            await wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("expires",[False,True],ids=["withdrawn","expired"])
def test_config_refresh_or_expiry_stops_new_dispatch_to_old_endpoint(monkeypatch,expires):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()))
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                await client._call(client._sender,request(1))
                a=newest(manager)
                assert a.ready and wire.counts[a.sender]>0
                before=wire.counts[a.sender]
                if expires:
                    manager.config.expires=datetime.now(timezone.utc)-timedelta(seconds=1)
                else:
                    wire.cfg=config(endpoints()[:1],date=wire.cfg.date+timedelta(seconds=1));await wire.config_reply()
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                await eventually(lambda:newest(manager) is None)
                assert wire.counts[a.sender]==before and wire.aux_connects==1 and client._sender.is_connected()
        finally:
            await wire.close()
    asyncio.run(run())


def test_shared_auth_loss_stops_already_queued_main_and_cdn_after_aux_cancel(monkeypatch):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),hold_initial=.08,auth_auxiliary="shared")
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();state=warm(client)
        manager=client._tgdl_media_assist
        child=offline(DiagnosticTelegramClient); child._tgdl_cdn_parent=client
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                a=newest(manager)
                task=asyncio.create_task(client._call(client._sender,request(1)))
                await eventually(lambda:wire.first_waiting)
                raw=next(iter(a.sender._tgdl_native_media_futures))
                task.cancel()
                with pytest.raises(asyncio.CancelledError):await task
                state.limit=1
                queued=asyncio.create_task(client._call(client._sender,request(1)))
                queued_cdn=asyncio.create_task(child._call(child._sender,functions.upload.GetCdnFileRequest(b"x",0,B)))
                await eventually(lambda:len(client._tgdl_transport._queue)>0)
                answers=await asyncio.gather(queued,queued_cdn,return_exceptions=True)
                assert isinstance(raw.exception(),errors.AuthKeyDuplicatedError)
                assert sum(a is raw.exception() for a in answers)==1
                assert sum(isinstance(a,MediaAuthorizationUnavailable) for a in answers)==1
                assert sum(wire.counts.values())==2
                await eventually(lambda:newest(manager) is None)
                assert manager.authorization_invalid and manager.fatal is None and client._tgdl_monitor_recovery_disabled
                assert client._sender.is_connected() and client._tgdl_transport._reserved==0
                with pytest.raises(MediaAuthorizationUnavailable):
                    await client._call(client._sender,request(1))
                with pytest.raises(MediaAuthorizationUnavailable):
                    await child._call(child._sender,functions.upload.GetCdnFileRequest(b"x",0,B))
        finally:
            await wire.close()
            await child._tgdl_media_assist.close()
    asyncio.run(run())


@pytest.mark.parametrize("replay",[False,True],ids=["never-packed","native-requeued"])
def test_shared_auth_loss_stops_already_accepted_main_packer_states_without_losing_raw(monkeypatch,replay):
    from tgdl.media_transport import MediaAuthorizationUnavailable

    class ManualMainWire(PackedWire):
        async def drive(self,sender,aux):
            if aux:
                await super().drive(sender,aux)
            else:
                await asyncio.Future()  # test drives real main packer explicitly

        async def respond_main(self,body):
            batch,_=await self.client._sender._send_queue.get()
            state,=batch
            self.client._sender._pending_state[state.msg_id]=state
            await self.client._sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,bytes(body),None)))

    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=ManualMainWire(client,{1:b"x"*B},config(endpoints()),hold_initial=.08,auth_auxiliary="shared")
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        main=client._sender
        manager=client._tgdl_media_assist
        config_task=asyncio.create_task(wire.config_reply())
        await eventually(lambda:bool(main._send_queue._deque))
        await wire.respond_main(wire.cfg);await config_task;warm(client)
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                first=asyncio.create_task(client._call(main,request(1)))
                await eventually(lambda:bool(main._send_queue._deque))
                await wire.respond_main(types.upload.File(types.storage.FileUnknown(),0,b"x"*B))
                await first
                await eventually(lambda:opened(manager))
                a=newest(manager)
                consumed=asyncio.create_task(client._call(main,request(1)))
                await eventually(lambda:wire.first_waiting)
                raw=next(iter(a.sender._tgdl_native_media_futures))
                consumed.cancel()
                with pytest.raises(asyncio.CancelledError):await consumed
                other=asyncio.create_task(client._call(main,request(1)))
                await eventually(lambda:bool(main._tgdl_native_media_futures))
                pending=next(iter(main._tgdl_native_media_futures))
                if replay:
                    batch,_=await main._send_queue.get()
                    state,=batch
                    assert state.future is pending and state.msg_id is not None
                    main._pending_state[state.msg_id]=state
                    # Exact native MTProtoSender bad-msg path puts that
                    # previously packed state back into MessagePacker.
                    notice=types.BadMsgNotification(state.msg_id,0,16)
                    await main._handle_bad_notification(SimpleNamespace(obj=notice,msg_id=state.msg_id))
                    assert pending in [s.future for s in main._send_queue._deque]
                await eventually(lambda:manager.authorization_invalid)
                control=main.send(functions.PingRequest(1))
                batch,_=await main._send_queue.get()
                # Only the genuine control request may still be selected.
                assert [state.future for state in batch]==[control]
                await eventually(other.done)
                with pytest.raises(errors.AuthKeyDuplicatedError) as denied:await other
                assert denied.value is raw.exception() and client._tgdl_monitor_recovery_disabled
                control.cancel()
                if replay:
                    assert not pending.done() and pending in main._tgdl_native_media_futures
                    assert client._tgdl_transport._reserved==1
                    # No previously packed state is faked as complete merely
                    # to free the permit. Actual sender termination settles.
                    await main.disconnect()
                    assert pending.done()
                else:
                    assert pending.done() and isinstance(pending.exception(),MediaAuthorizationUnavailable)
                    await eventually(lambda:client._tgdl_transport._reserved==0)
                with pytest.raises(MediaAuthorizationUnavailable):await client._call(main,request(1))
        finally:
            await wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("setting,enabled",[(None,True),("",True),("1",True),("0",False),("false",False),("off",False)])
def test_extra_connections_are_on_unless_switched_off(monkeypatch,setting,enabled):
    if setting is None:monkeypatch.delenv(media_assist.EXPERIMENT_ENV,raising=False)
    else:monkeypatch.setenv(media_assist.EXPERIMENT_ENV,setting)
    async def run():
        assert offline(DiagnosticTelegramClient)._tgdl_media_assist.enabled is enabled
    asyncio.run(run())


@pytest.mark.parametrize("setting",["0","false"])
def test_switched_off_has_no_assist_config_or_routes(monkeypatch,setting):
    monkeypatch.setenv(media_assist.EXPERIMENT_ENV,setting)
    async def run():
        client=offline(DiagnosticTelegramClient)
        assert not client._tgdl_media_assist.enabled
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),enable_assist=False)
        async def forbidden(*args):pytest.fail("disabled experiment dialed an extra connection")
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",forbidden)
        def health_probe(*args):pytest.fail("disabled experiment did unnecessary health work")
        monkeypatch.setattr(client._tgdl_transport,"wants_route",health_probe)
        monkeypatch.setattr(client._tgdl_media_assist,"observe_native_authorization",health_probe)
        await wire.config_reply()
        assert client._tgdl_media_assist.config is None
        assert client._tgdl_media_assist._config_source is None
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert (await client._call(client._sender,request(1))).bytes==b"x"*B
            assert wire.aux_connects==0
        finally:
            await wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("same_second",[False,True])
def test_actual_out_of_order_config_cannot_resurrect_withdrawn_endpoint(monkeypatch,same_second):
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()[:1]))
        await wire.config_reply()
        manager=client._tgdl_media_assist
        main=client._sender
        date=manager.config.date+timedelta(seconds=1)
        now=manager.config.date
        # Exact actual sender/RequestState/RpcResult, manually reorder
        # Config replies using a temporary synthetic drive replacement.
        original_handle_config=wire.cfg
        raw1=main.send(functions.help.GetConfigRequest())
        raw2=main.send(functions.help.GetConfigRequest())
        # Pause before giving control to the current normal driver; both
        # native raw Futures are already queued with their observer callbacks.
        batch,_=await main._send_queue.get()
        assert len(batch)==2
        for state in batch:main._pending_state[state.msg_id]=state
        older=config(endpoints(),date=date if same_second else now)
        newer=config(endpoints()[:1],date=date)
        await main._handle_rpc_result(SimpleNamespace(obj=RpcResult(batch[1].msg_id,bytes(newer),None)))
        # The exact raw Future is done, but its callback has not run.
        assert manager._endpoint(main,1) is None
        await main._handle_rpc_result(SimpleNamespace(obj=RpcResult(batch[0].msg_id,bytes(older),None)))
        assert manager._endpoint(main,1) is None
        assert raw1.done() and raw2.done()
        assert manager._endpoint(main,1) is None
        if same_second:assert manager._config_conflict
        else:assert manager.config.date==newer.date
        try:
            warm(client)
            async def forbidden(*args):pytest.fail("withdrawn endpoint was resurrected")
            monkeypatch.setattr(_AuthorizedMediaSender,"connect",forbidden)
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert (await client._call(main,request(1))).bytes==b"x"*B
                assert not manager.members
        finally:
            wire.cfg=original_handle_config
            await wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("cancel",[False,True])
def test_retired_own_auxiliary_abandonment_has_bounded_actual_terminal_cleanup(monkeypatch,cancel):
    async def run():
        monkeypatch.setattr(media_assist,"DRAIN_GRACE_SECONDS",.025)
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),hold_initial=.15)
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                a=newest(manager)
                task=asyncio.create_task(client._call(client._sender,request(1)))
                await eventually(lambda:wire.first_waiting)
                raw=next(iter(a.sender._tgdl_native_media_futures))
                if cancel:
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):await task
                    manager._drain(a,"test retirement request")
                    assert not raw.done()
                    await eventually(lambda:newest(manager) is None)
                    assert raw.done() and isinstance(raw.exception(),ConnectionError)
                    assert a.sender in wire.closed_links and client._tgdl_transport._reserved==0
                else:
                    manager._drain(a,"test retirement request")
                    await asyncio.sleep(.07)
                    assert not task.done() and not raw.done() and a.sender.is_connected()
                    assert (await task).bytes==b"x"*B
                    await eventually(lambda:newest(manager) is None)
                assert client._sender.is_connected() and client._sender not in wire.closed_links
        finally:
            await wire.close()
    asyncio.run(run())

@pytest.mark.parametrize("real",[False,True])
def test_confirmed_auth_terminal_does_not_repeat_ordinary_file_retry(monkeypatch,tmp_path,real):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    async def run():
        client=offline(DiagnosticTelegramClient)
        client._sender.auth_key.key=bytes(range(256))
        client._tgdl_media_assist._invalid_context=client._tgdl_media_assist._owner_context()
        error=errors.AuthKeyDuplicatedError(request(1)) if real else MediaAuthorizationUnavailable()
        attempts=[]
        async def fail(*args,**kwargs):
            attempts.append(1)
            raise error
        monkeypatch.setattr(downloader,"_download_one",fail)
        with pytest.raises(type(error)) as seen:
            await downloader._download_with_retry(client,make_message(B,1),tmp_path,"test",
                downloader.DownloadStats(),skip_existing=True,retries=2)
        assert seen.value is error and attempts==[1]
    asyncio.run(run())


@pytest.mark.parametrize("cancel",[False,True])
def test_primary_real_shared_auth_stops_auxiliary_and_all_later_media(monkeypatch,cancel):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    class PrimaryAuthWire(PackedWire):
        fail_primary=False
        async def reply(self,sender,state,raw,aux):
            if self.fail_primary and not aux:
                self.fail_primary=False
                self.active.pop((sender,state.msg_id),None)
                await asyncio.sleep(.04)
                await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(
                    state.msg_id,None,types.RpcError(406,"AUTH_KEY_DUPLICATED"))))
                return
            await super().reply(sender,state,raw,aux)
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PrimaryAuthWire(client,{1:b"x"*B},config(endpoints()))
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                await client._call(client._sender,request(1));assert newest(manager).ready
                wire.fail_primary=True
                task=asyncio.create_task(client._call(client._sender,request(1)))
                await eventually(lambda:bool(client._sender._tgdl_native_media_futures))
                raw=next(iter(client._sender._tgdl_native_media_futures))
                if cancel:
                    await eventually(lambda:bool(client._sender._pending_state))
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):await task
                    await eventually(lambda:manager.authorization_invalid)
                    with pytest.raises(errors.AuthKeyDuplicatedError) as denied:
                        await client._call(client._sender,request(1))
                else:
                    with pytest.raises(errors.AuthKeyDuplicatedError) as denied:await task
                assert denied.value is raw.exception()
                await eventually(lambda:newest(manager) is None)
                assert manager.authorization_invalid and manager.fatal is None
                with pytest.raises(MediaAuthorizationUnavailable):
                    await client._call(client._sender,request(1))
                assert sum(wire.counts.values())==3 and client._sender.is_connected()
        finally:
            await wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("account_lost",[False,True],ids=["other-cdn-key","account-ban"])
def test_cdn_real_auth_key_distinguished_from_definite_account_revocation(monkeypatch,account_lost):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()))
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        child=offline(DiagnosticTelegramClient);child._tgdl_cdn_parent=client
        child._sender._user_connected=True
        req=functions.upload.GetCdnFileRequest(b"cdn",0,B)
        kind=errors.UserDeactivatedBanError if account_lost else errors.AuthKeyDuplicatedError
        rpc=types.RpcError(401,"USER_DEACTIVATED_BAN") if account_lost else types.RpcError(406,"AUTH_KEY_DUPLICATED")
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                await client._call(client._sender,request(1));assert newest(manager).ready
                task=asyncio.create_task(child._call(child._sender,req))
                await eventually(lambda:bool(child._sender._send_queue._deque))
                batch,_=await child._sender._send_queue.get()
                state,=batch
                child._sender._pending_state[state.msg_id]=state
                await child._sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,None,rpc)))
                # True raw completed, before any scheduled callback can run.
                assert manager.media_authorization_blocked() is account_lost
                with pytest.raises(kind) as denied:await task
                assert denied.value is state.future.exception()
                await eventually(lambda:newest(manager) is None)
                if account_lost:
                    with pytest.raises(MediaAuthorizationUnavailable):
                        await client._call(client._sender,request(1))
                    assert sum(wire.counts.values())==2
                else:
                    assert not manager.authorization_invalid and manager.fatal is None
                    assert (await client._call(client._sender,request(1))).bytes==b"x"*B
                    assert sum(wire.counts.values())==3
        finally:
            await child._sender.disconnect()
            await wire.close()
    asyncio.run(run())


def test_auxiliary_real_user_deactivated_ban_is_definite_shared_terminal(monkeypatch):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=PackedWire(client,{1:b"x"*B},config(endpoints()),auth_auxiliary="ban")
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        await wire.config_reply();warm(client)
        manager=client._tgdl_media_assist
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                await client._call(client._sender,request(1))
                await eventually(lambda:opened(manager))
                with pytest.raises(errors.UserDeactivatedBanError):
                    await client._call(client._sender,request(1))
                assert manager.authorization_invalid
                with pytest.raises(MediaAuthorizationUnavailable):
                    await client._call(client._sender,request(1))
                assert sum(wire.counts.values())==2
        finally:
            await wire.close()
    asyncio.run(run())

def test_primary_real_406_before_callback_stops_both_nonempty_native_packers(monkeypatch):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    class Manual(PackedWire):
        async def drive(self,sender,aux):
            await asyncio.Future()  # drive both actual packers explicitly
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=Manual(client,{1:b"x"*B},config(endpoints()))
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        main=client._sender;manager=client._tgdl_media_assist
        file=types.upload.File(types.storage.FileUnknown(),0,b"x"*B)
        async def take(sender):
            await eventually(lambda:bool(sender._send_queue._deque))
            batch,_=await sender._send_queue.get()
            state,=batch
            sender._pending_state[state.msg_id]=state
            return state
        async def reply(sender,state,result):
            await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,bytes(result),None)))
        first=asyncio.create_task(wire.config_reply())
        await reply(main,await take(main),wire.cfg)
        await first;warm(client)
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                first=asyncio.create_task(client._call(main,request(1)))
                await reply(main,await take(main),file);await first
                await eventually(lambda:opened(manager))
                aux=newest(manager).sender
                second=asyncio.create_task(client._call(main,request(1)))
                await reply(aux,await take(aux),file);await second
                assert newest(manager).ready
                revoked=asyncio.create_task(client._call(main,request(1)))
                revoked_state=await take(main)
                # With one primary raw in flight, next transfers queue on
                # aux, then main; neither is yet selected by its real packer.
                a_task=asyncio.create_task(client._call(main,request(1)))
                await eventually(lambda:bool(aux._send_queue._deque))
                m_task=asyncio.create_task(client._call(main,request(1)))
                await eventually(lambda:bool(main._send_queue._deque))
                await main._handle_rpc_result(SimpleNamespace(obj=RpcResult(
                    revoked_state.msg_id,None,types.RpcError(406,"AUTH_KEY_DUPLICATED"))))
                assert revoked_state.future.done() and not manager.authorization_invalid
                # No callback turn, no artificial explicit guard call:
                # these are the exact real MessagePacker selection points.
                main_batch,_=await main._send_queue.get()
                aux_batch,_=await aux._send_queue.get()
                assert not any(isinstance(unwrap_rpc(s.request),functions.upload.GetFileRequest)
                               for s in (main_batch or [])+(aux_batch or []))
                outcomes=await asyncio.gather(revoked,a_task,m_task,return_exceptions=True)
                assert outcomes[0] is revoked_state.future.exception()
                assert all(isinstance(x,MediaAuthorizationUnavailable) for x in outcomes[1:])
                assert manager.authorization_invalid and manager.fatal is None
                await eventually(lambda:newest(manager) is None)
                assert client._tgdl_transport._reserved==0
        finally:
            await wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("scenario",["late","before","same-key-other-sender","rotated-key"])
def test_actual_old_exported_raw_authorization_is_dynamically_related_to_current_assist(monkeypatch,scenario):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    from telethon.network.mtprotosender import MTProtoSender
    class Manual(PackedWire):
        async def drive(self,sender,aux):
            await asyncio.Future()
    async def run():
        client=offline(DiagnosticTelegramClient)
        cfg=config(endpoints()+[types.DcOption(2,"192.0.2.3",443),
                                types.DcOption(2,"192.0.2.4",443,media_only=True)])
        wire=Manual(client,{1:b"x"*B},cfg)
        main=client._sender; manager=client._tgdl_media_assist
        exported=MTProtoSender(AuthKey(bytes([2])*256),loggers=client._log);exported.dc_id=2
        # Synthetic provider supplies this existing authorized exported sender.
        exported._tgdl_native_route_owner=ref(client)
        client._tgdl_observe_sender(exported)
        wire.attach(exported,client._connection("192.0.2.3",443,2,loggers=client._log),aux=False)
        source=exported
        if scenario=="same-key-other-sender":
            source=MTProtoSender(AuthKey(exported.auth_key),loggers=client._log);source.dc_id=3
            assert source is not exported and source.auth_key is not exported.auth_key
            assert source.auth_key.key_id==exported.auth_key.key_id
            source._tgdl_native_route_owner=ref(client)
            client._tgdl_observe_sender(source)
            wire.attach(source,client._connection("192.0.2.5",443,3,loggers=client._log),aux=False)
        async def connect(sender,connection):
            assert sender.auth_key.key_id==exported.auth_key.key_id
            assert sender.auth_key is not exported.auth_key
            wire.aux_connects+=1
            wire.attach(sender,connection,aux=True)
            return True
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        async def take(sender):
            while True:
                await eventually(lambda:bool(sender._send_queue._deque))
                batch,_=await sender._send_queue.get()
                states=[s for s in batch or () if isinstance(unwrap_rpc(s.request),
                         (functions.upload.GetFileRequest,functions.help.GetConfigRequest))]
                if not states:
                    continue
                state,=states
                sender._pending_state[state.msg_id]=state
                return state
        async def reply(sender,state,result):
            await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(state.msg_id,bytes(result),None)))
        async def revoke(sender,state):
            await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(
                state.msg_id,None,types.RpcError(406,"AUTH_KEY_DUPLICATED"))))
        file=types.upload.File(types.storage.FileUnknown(),0,b"x"*B)
        cfg_task=asyncio.create_task(wire.config_reply())
        await reply(main,await take(main),cfg);await cfg_task
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                old=asyncio.create_task(client._call(source,request(1)))
                old_state=await take(source)
                assert newest(manager) is None
                captured=manager._raw_auth_observations[old_state.future][3]
                assert captured.key_id==source.auth_key.key_id and captured.dc==source.dc_id
                if scenario=="before":
                    await revoke(source,old_state)
                    with pytest.raises(errors.AuthKeyDuplicatedError) as error:await old
                    assert error.value is old_state.future.exception() and not manager.authorization_invalid
                if scenario=="rotated-key":
                    exported.auth_key.key=bytes([3])*256
                    assert captured.key_id!=exported.auth_key.key_id
                # Same DC real saturation evidence now qualifies a helper.
                gate=client._tgdl_transport
                warm(client,exported,2)
                if scenario=="before":
                    with pytest.raises(MediaAuthorizationUnavailable):
                        await client._call(exported,request(1))
                    assert newest(manager) is None and not manager.authorization_invalid
                    root_task=asyncio.create_task(client._call(main,request(1)))
                    await reply(main,await take(main),file);await root_task
                    return
                trigger=asyncio.create_task(client._call(exported,request(1)))
                await reply(exported,await take(exported),file);await trigger
                await eventually(lambda:opened(manager))
                a=newest(manager);aux=a.sender
                first=asyncio.create_task(client._call(exported,request(1)))
                await reply(aux,await take(aux),file);await first
                assert a.ready
                # For a different source sender, force one active exported
                # media state so the normal balanced selection chooses aux.
                filler=None
                if source is not exported:
                    filler=asyncio.create_task(client._call(exported,request(1)))
                    filler_state=await take(exported)
                pending=asyncio.create_task(client._call(exported,request(1)))
                await eventually(lambda:bool(aux._send_queue._deque))
                await revoke(source,old_state)
                assert old_state.future.done() and not manager.authorization_invalid
                batch,_=await aux._send_queue.get()
                if scenario=="rotated-key":
                    # Old-invalid identity must not freeze the new one.
                    new_state,=batch
                    assert isinstance(unwrap_rpc(new_state.request),functions.upload.GetFileRequest)
                    aux._pending_state[new_state.msg_id]=new_state
                    await reply(aux,new_state,file)
                    assert (await pending).bytes==b"x"*B
                    with pytest.raises(errors.AuthKeyDuplicatedError) as error:await old
                    assert error.value is old_state.future.exception()
                    assert not manager.authorization_invalid
                    next_task=asyncio.create_task(client._call(exported,request(1)))
                    await reply(exported,await take(exported),file);await next_task
                else:
                    assert not any(isinstance(unwrap_rpc(s.request),functions.upload.GetFileRequest) for s in batch or ())
                    results=await asyncio.gather(old,pending,return_exceptions=True)
                    assert results[0] is old_state.future.exception()
                    assert isinstance(results[1],MediaAuthorizationUnavailable)
                    assert manager.authorization_invalid
                    if filler is not None:
                        await reply(exported,filler_state,file);await filler
                await eventually(lambda:newest(manager) is None)
        finally:
            await wire.close()
    asyncio.run(asyncio.wait_for(run(),10))


@pytest.mark.parametrize("changed_account",[False,True])
def test_cancelled_old_identity_auth_error_cannot_poison_new_owner_credential(monkeypatch,changed_account):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    class Manual(PackedWire):
        async def drive(self,sender,aux):
            await asyncio.Future()
    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=Manual(client,{1:b"x"*B},config(endpoints()[:1]))
        main=client._sender; manager=client._tgdl_media_assist
        async def take():
            while True:
                await eventually(lambda:bool(main._send_queue._deque))
                batch,_=await main._send_queue.get()
                states=[s for s in batch or () if isinstance(unwrap_rpc(s.request),functions.upload.GetFileRequest)]
                if not states:
                    continue
                state,=states
                main._pending_state[state.msg_id]=state
                return state
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                old=asyncio.create_task(client._call(main,request(1)))
                state=await take()
                old.cancel()
                with pytest.raises(asyncio.CancelledError):await old
                main.auth_key.key=bytes([3])*256
                if changed_account:
                    client._mb_entity_cache.set_self_user(987654321,False,None)
                await main._handle_rpc_result(SimpleNamespace(obj=RpcResult(
                    state.msg_id,None,types.RpcError(406,"AUTH_KEY_DUPLICATED"))))
                next_task=asyncio.create_task(client._call(main,request(1)))
                new=await take()
                await main._handle_rpc_result(SimpleNamespace(obj=RpcResult(new.msg_id,
                    bytes(types.upload.File(types.storage.FileUnknown(),0,b"x"*B)),None)))
                assert (await next_task).bytes==b"x"*B
                assert isinstance(state.future.exception(),errors.AuthKeyDuplicatedError)
                assert manager.fatal is None and not manager.authorization_invalid
                assert not client._tgdl_monitor_recovery_disabled
        finally:
            await wire.close()
    asyncio.run(asyncio.wait_for(run(),10))


def test_real_authorization_identity_capacity_never_reopens_this_instance_after_root_rotation(monkeypatch):
    from telethon.network.mtprotosender import MTProtoSender
    from tgdl.media_transport import MediaAuthorizationCapacityUnavailable

    class Manual(PackedWire):
        async def drive(self,sender,aux):
            await asyncio.Future()  # drive true packer and RPC responses below

    async def run():
        client=offline(DiagnosticTelegramClient)
        wire=Manual(client,{1:b"x"*B},config(endpoints()[:1]))
        manager=client._tgdl_media_assist
        main=client._sender
        other=None

        def exported(code):
            sender=MTProtoSender(AuthKey(bytes([code])*256),loggers=client._log)
            sender.dc_id=2
            client._tgdl_observe_sender(sender)
            wire.attach(sender,client._connection("192.0.2.3",443,2,loggers=client._log),aux=False)
            return sender

        async def media_batch(sender,n=1):
            await eventually(lambda:sum(isinstance(unwrap_rpc(x.request),functions.upload.GetFileRequest)
                                         for x in sender._send_queue._deque)>=n)
            batch,_=await sender._send_queue.get()
            media=[x for x in batch or () if isinstance(unwrap_rpc(x.request),functions.upload.GetFileRequest)]
            assert len(media)==n
            for state in media:
                sender._pending_state[state.msg_id]=state
            return media

        async def revoke(sender,state):
            await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(
                state.msg_id,None,types.RpcError(406,"AUTH_KEY_DUPLICATED"))))

        try:
            cap=media_assist.MAX_REVOKED_IDENTITIES
            assert cap==64
            # Two true concurrent raw 406 responses for the same identity
            # describe one known fact, not two entries in the safety record.
            sender=exported(1)
            tasks=[asyncio.create_task(client._call(sender,request(1))) for _ in range(2)]
            states=await media_batch(sender,2)
            for state in states:
                await revoke(sender,state)
            outcomes=await asyncio.gather(*tasks,return_exceptions=True)
            assert set(outcomes)=={s.future.exception() for s in states}
            assert len(manager._revoked_keys)==1
            for code in range(2,cap+1):
                sender=exported(code)
                task=asyncio.create_task(client._call(sender,request(1)))
                state,=await media_batch(sender)
                await revoke(sender,state)
                with pytest.raises(errors.AuthKeyDuplicatedError) as denied:
                    await task
                assert denied.value is state.future.exception()
            assert len(manager._revoked_keys)==cap
            assert not manager._identity_capacity_exhausted and not manager.authorization_invalid

            # The genuine 65th refusal is deliberately received with both
            # a never-packed and a previously packed/requeued permit alive.
            overflow=exported(cap+1)
            actual=asyncio.create_task(client._call(overflow,request(1)))
            actual_state,=await media_batch(overflow)
            never=exported(cap+2)
            never_task=asyncio.create_task(client._call(never,request(1)))
            await eventually(lambda:bool(never._tgdl_native_media_futures))
            replay=exported(cap+3)
            replay_task=asyncio.create_task(client._call(replay,request(1)))
            replay_state,=await media_batch(replay)
            await replay._handle_bad_notification(SimpleNamespace(
                obj=types.BadMsgNotification(replay_state.msg_id,0,16),
                msg_id=replay_state.msg_id))

            await revoke(overflow,actual_state)
            assert actual_state.future.done() and not manager._identity_capacity_exhausted
            # Real packer invokes the priority guard before the scheduled
            # completion callback, stops media but keeps control eligible.
            never_batch,_=await never._send_queue.get()
            assert not never_batch
            control=replay.send(functions.PingRequest(1))
            replay_batch,_=await replay._send_queue.get()
            assert [s.future for s in replay_batch]==[control]
            control.cancel()
            with pytest.raises(errors.AuthKeyDuplicatedError) as denied:
                await actual
            assert denied.value is actual_state.future.exception()
            for task in (never_task,replay_task):
                with pytest.raises(MediaAuthorizationCapacityUnavailable,match="本实例媒体授权身份保护记录已满"):
                    await task
            assert not replay_state.future.done()
            assert len(manager._revoked_keys)==cap and manager._identity_capacity_exhausted
            assert not manager.authorization_invalid and not client._tgdl_monitor_recovery_disabled

            # A different root authorization in *this same client* cannot
            # make the unrecorded 65th rejected exported identity safe.
            main.auth_key.key=bytes([250])*256
            for sender in (overflow,main):
                with pytest.raises(MediaAuthorizationCapacityUnavailable):
                    await client._call(sender,request(1))
                assert not any(isinstance(unwrap_rpc(x.request),functions.upload.GetFileRequest)
                               for x in sender._send_queue._deque)
            main_control=main.send(functions.PingRequest(2))
            batch,_=await main._send_queue.get()
            assert [x.future for x in batch]==[main_control]
            main_control.cancel()

            # A separately created different account instance, with its
            # own normal media and control path, is not at capacity.
            second=offline(DiagnosticTelegramClient)
            second._mb_entity_cache.set_self_user(987654321,False,None)
            other=Manual(second,{1:b"x"*B},config(endpoints()[:1]))
            task=asyncio.create_task(second._call(second._sender,request(1)))
            state,=await media_batch(second._sender)
            await second._sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(
                state.msg_id,bytes(types.upload.File(types.storage.FileUnknown(),0,b"x"*B)),None)))
            assert (await task).bytes==b"x"*B
            independent_control=second._sender.send(functions.PingRequest(3))
            batch,_=await second._sender._send_queue.get()
            assert [x.future for x in batch]==[independent_control]
            independent_control.cancel()
            assert not second._tgdl_media_assist._identity_capacity_exhausted
        finally:
            if other is not None:await other.close()
            await wire.close()
    asyncio.run(asyncio.wait_for(run(),15))


def test_verified_member_adds_connections_to_its_own_4mib_budget(tmp_path,monkeypatch):
    async def run():
        size=80*1024*1024
        client=offline(DiagnosticTelegramClient)
        payload=b"p"*size
        wire=PackedWire(client,{1:payload},config(endpoints()),rtt=.08,premium=True)
        async def connect(sender,connection):return await wire.aux_connect(sender,connection)
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",connect)
        try:
            assert (await client.get_me()).premium
            assert client._tgdl_transport.native_capacity()==32
            await wire.config_reply()
            result=await asyncio.wait_for(downloader._download_one(client,make_message(size,1),tmp_path,"paid",
                         skip_existing=False,stats=downloader.DownloadStats(),chunk_concurrency=4),15)
            assert hashlib.sha256(result.read_bytes()).digest()==hashlib.sha256(payload).digest()
            assert wire.aux_connects>=1 and len(wire.counts)==wire.aux_connects+1 and all(wire.counts.values())
            assert wire.peak>32 and wire.peak_bytes==wire.peak*B
        finally:
            await wire.close()
    asyncio.run(run())


def test_bare_observed_sender_cannot_trigger_official_media_provider(monkeypatch):
    from telethon.network.mtprotosender import MTProtoSender
    async def run():
        client=offline(DiagnosticTelegramClient)
        payload=b"x"*B
        wire=PackedWire(client,{1:payload},config(endpoints()))
        naked=MTProtoSender(AuthKey(bytes([7])*256),loggers=client._log);naked.dc_id=1
        client._tgdl_observe_sender(naked)
        wire.attach(naked,client._connection("192.0.2.1",443,1,loggers=client._log),aux=False)
        async def forbidden(*args,**kwargs):
            pytest.fail("observation alone must not authorize a new auxiliary sender")
        monkeypatch.setattr(_AuthorizedMediaSender,"connect",forbidden)
        await wire.config_reply()
        warm(client)
        try:
            with media_transport_scope(client,summary=True,remaining=lambda:32*1024*1024):
                assert not hasattr(naked,"_tgdl_native_route_owner")
                assert (await client._call(naked,request(1))).bytes==payload
                assert not hasattr(naked,"_tgdl_native_route_owner")
                assert not client._tgdl_media_assist.members
                assert wire.aux_connects==0
        finally:
            await wire.close()
    asyncio.run(run())
