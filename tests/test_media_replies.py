"""Lost replies restart their connection and return the budget; slow ones do not."""
import asyncio
import contextlib
import io

import pytest
from telethon import errors, functions, types
from telethon.crypto import AuthKey
from telethon.tl.core import RpcResult, TLMessage

from tests.test_media_flood_resume import content, message
from tests.test_media_transport import cancel_all, eventually, request
from tests.test_parallel_native_cleanup import B, flow, offline
from tgdl import downloader, media_replies, media_transport
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_transport import media_transport_scope


class Link:
    """In-memory connection below the real send/receive/reconnect loops."""

    _dc_id = 1

    def __init__(self, sender, answer):
        self.sender = sender
        self.answer = answer  # (index, request) -> delay in seconds, None = lost
        self.connects = 0
        self.sent = []
        self.control_sent = []
        self.inbox = asyncio.Queue()
        self.seen = set()
        self._connected = False
        sender.auth_key.key = bytes(range(256))
        sender._state.encrypt_message_data = lambda data: data
        sender._state.decrypt_message_data = lambda body: body
        sender._delay = 0

    async def connect(self, timeout=None):
        self.connects += 1
        self._connected = True
        self.inbox = asyncio.Queue()
        self.seen = set()

    async def disconnect(self):
        self._connected = False

    async def recv(self):
        return await self.inbox.get()

    async def send(self, data):
        inbox = self.inbox  # A reply belongs to the connection it was sent on.
        for msg_id, state in tuple(self.sender._pending_state.items()):
            if msg_id in self.seen:
                continue
            self.seen.add(msg_id)
            raw = state.request
            if not isinstance(raw, functions.upload.GetFileRequest):
                self.control_sent.append((self.connects, msg_id, raw))
                continue
            self.sent.append(raw)
            delay = self.answer(len(self.sent), raw)
            if delay is not None:
                asyncio.get_running_loop().call_later(delay, self.reply, inbox, msg_id, raw)

    def reply(self, inbox, msg_id, raw):
        body = bytes(types.upload.File(types.storage.FileUnknown(), 0, self.data[raw.offset:raw.offset+raw.limit]))
        inbox.put_nowait(TLMessage(len(self.sent) * 4 + 1, 1, RpcResult(msg_id, body, None)))


@pytest.fixture
def quick(monkeypatch):
    monkeypatch.setattr(media_replies, "LOST_REPLY_SECONDS", .25)
    monkeypatch.setattr(media_replies, "MAX_LOST_REPLY_SECONDS", 1.0)
    monkeypatch.setattr(media_replies, "OVERTAKEN_SECONDS", .1)
    monkeypatch.setattr(media_replies, "RECHECK_SECONDS", .02)
    monkeypatch.setattr(media_transport, "ORPHAN_GRACE_SECONDS", .1)


@contextlib.asynccontextmanager
async def linked(answer, data=None):
    client = offline(DiagnosticTelegramClient)

    async def no_catch_up():
        pass

    client._sender._auto_reconnect_callback = no_catch_up
    link = Link(client._sender, answer)
    link.data = content(64 * B) if data is None else data
    await client._sender.connect(link)
    try:
        yield client, link
    finally:
        await client._sender.disconnect()
        await eventually(lambda: client._tgdl_transport._reserved == 0)
        assert not client._tgdl_transport._accepted


async def save(client, size, tmp_path, monitored, mid=5):
    with contextlib.redirect_stdout(io.StringIO()):
        return await asyncio.wait_for(downloader._download_one(
            client, message(size, mid), tmp_path, f"file-{mid}", skip_existing=False,
            stats=downloader.DownloadStats(), monitor_flow=flow(8) if monitored else None,
            chunk_concurrency=8), 20)


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
@pytest.mark.parametrize("lost", [1, 4, 8, 16])
def test_lost_replies_are_requested_again_and_later_files_continue(tmp_path, quick, monitored, lost):
    async def run():
        data = content(64 * B)
        dropped = []

        def answer(index, raw):
            if index > 20 and len(dropped) < lost:
                dropped.append(raw.offset)
                return None
            return .004 + .002 * (index % 3)

        async with linked(answer, data) as (client, link):
            gate = client._tgdl_transport
            for mid in (5, 6, 7):
                saved = await save(client, len(data), tmp_path, monitored, mid)
                assert saved.read_bytes() == data
            assert len(dropped) == lost
            assert 2 <= link.connects <= 4  # The first connection and few restarts.
            assert gate._reserved == 0 and not gate._queue and not gate._accepted
            assert client._sender.is_connected()

    asyncio.run(run())


def test_slow_link_that_keeps_answering_is_never_restarted(quick):
    async def run():
        # Every reply takes longer than the lost-reply limit, but they arrive
        # steadily and in order: bandwidth is low, nothing is lost.
        due = [0.0]

        def answer(index, raw):
            now = asyncio.get_running_loop().time()
            due[0] = max(due[0], now) + .09
            return due[0] - now

        async with linked(answer) as (client, link):
            client._tgdl_transport._window(1).limit = 4
            with media_transport_scope(client):
                results = await asyncio.wait_for(asyncio.gather(*(
                    client._call(client._sender, request(1, i * B)) for i in range(12))), 10)
            assert all(result.bytes == link.data[i*B:(i+1)*B] for i, result in enumerate(results))
            assert link.connects == 1 and len(link.sent) == 12

    asyncio.run(run())


def test_one_overtaken_reply_restarts_although_others_flow(quick):
    async def run():
        async with linked(lambda index, raw: None if index == 1 else .01) as (client, link):
            with media_transport_scope(client):
                first = asyncio.create_task(client._call(client._sender, request(1)))
                await eventually(lambda: len(link.sent) == 1)
                offset = 1
                while not first.done():
                    await asyncio.wait_for(client._call(client._sender, request(1, offset * B)), 3)
                    offset = offset % 60 + 1
                    await asyncio.sleep(.01)
            assert (await first).bytes == link.data[:B]
            assert link.connects == 2

    asyncio.run(run())


def test_user_stop_alone_does_not_restart_the_shared_connection(quick):
    async def run():
        async with linked(lambda index, raw: .15) as (client, link):
            with media_transport_scope(client):
                tasks = [asyncio.create_task(client._call(client._sender, request(1, i * B))) for i in range(4)]
                await eventually(lambda: len(link.sent) == 4)
                await cancel_all(tasks)
            await asyncio.sleep(.2)  # Real late replies return the whole budget.
            assert client._tgdl_transport._reserved == 0 and link.connects == 1

    asyncio.run(run())


def test_abandoned_requests_blocking_new_work_restart_and_free_the_budget(quick):
    async def run():
        async with linked(lambda index, raw: None if index <= 4 else .005) as (client, link):
            gate = client._tgdl_transport
            with media_transport_scope(client):
                tasks = [asyncio.create_task(client._call(client._sender, request(1, i * B))) for i in range(4)]
                await eventually(lambda: len(link.sent) == 4)
                await cancel_all(tasks)
            assert gate._reserved == 4
            result = await asyncio.wait_for(client._call(client._sender, request(2, 9 * B)), 3)
            assert result.bytes == link.data[9*B:10*B]
            assert link.connects == 2
            # The abandoned requests are dropped, not downloaded again.
            assert [raw.offset for raw in link.sent[4:]] == [9 * B]
            await eventually(lambda: gate._reserved == 0)

    asyncio.run(run())


def test_server_wait_in_the_queue_is_not_a_lost_reply(quick):
    async def run():
        async with linked(lambda index, raw: .005) as (client, link):
            ledger = client._tgdl_media_waits
            raw = request(9)
            future = asyncio.get_running_loop().create_future()
            ledger.watch(raw, future, None)
            future.set_exception(errors.FloodWaitError(raw, capture=1))
            started = asyncio.get_running_loop().time()
            result = await asyncio.wait_for(client._call(client._sender, request(1)), 5)
            assert result.bytes == link.data[:B]
            assert asyncio.get_running_loop().time() - started >= .9
            assert link.connects == 1

    asyncio.run(run())


def test_repeated_losses_restart_less_often_and_recover(quick):
    async def run():
        healthy = [False]
        async with linked(lambda index, raw: .005 if healthy[0] else None) as (client, link):
            watch = client._sender._tgdl_reply_watch
            task = asyncio.create_task(client._call(client._sender, request(1)))
            await eventually(lambda: len(link.sent) == 3, 5)  # Sent and lost on three connections.
            assert watch.timeout == 1.0  # .25 -> .5 -> bounded maximum
            healthy[0] = True
            assert (await asyncio.wait_for(task, 5)).bytes == link.data[:B]
            assert link.connects == 4 and client._tgdl_transport._reserved == 0
            watch._restarted -= 10
            await client._call(client._sender, request(1, B))
            assert watch.timeout == media_replies.LOST_REPLY_SECONDS

    asyncio.run(run())


def test_lost_abandoned_requests_do_not_restart_until_new_work_really_blocks(quick):
    async def run():
        async with linked(lambda index, raw: None if index <= 4 else .005) as (client, link):
            with media_transport_scope(client):
                tasks = [asyncio.create_task(client._call(client._sender, request(1, i * B))) for i in range(4)]
                await eventually(lambda: len(link.sent) == 4)
                await cancel_all(tasks)
            await asyncio.sleep(.4)  # More than the watchdog deadline.
            assert link.connects == 1
            assert client._tgdl_transport._reserved == 4 and not client._tgdl_transport._queue
            result = await asyncio.wait_for(client._call(client._sender, request(1, 9 * B)), 3)
            assert result.bytes == link.data[9 * B:10 * B] and link.connects == 2
    asyncio.run(run())


@pytest.mark.parametrize("cancel_control", [False, True])
def test_lost_media_does_not_replay_pending_control_rpc(quick, cancel_control):
    async def run():
        async with linked(lambda index, raw: None if index == 1 else .005) as (client, link):
            sender = client._sender
            control = sender.send(functions.messages.GetHistoryRequest(types.InputPeerSelf(), 0, None, 0, 1, 0, 0, 0))
            await eventually(lambda: any(state.future is control for state in sender._pending_state.values()))
            mid = next(key for key,state in sender._pending_state.items() if state.future is control)
            if cancel_control:
                control.cancel()  # The actual control RPC may still be outstanding.
            download = asyncio.create_task(client._call(sender, request(1)))
            await eventually(lambda: len(link.sent) == 1)
            await asyncio.sleep(.4)
            assert link.connects == 1 and mid in sender._pending_state and not download.done()
            # A real control response removes its pending state. Only then may
            # the media-only loss trigger recovery on the shared wire.
            response = bytes(types.messages.Messages([], [], [], []))
            link.inbox.put_nowait(TLMessage(17, 1, RpcResult(mid, response, None)))
            if not cancel_control:
                await asyncio.wait_for(control, 1)
            assert (await asyncio.wait_for(download, 3)).bytes == link.data[:B]
            assert link.connects == 2 and mid not in sender._pending_state
    asyncio.run(run())


@pytest.mark.parametrize("wait", [False, True])
def test_real_control_terminal_or_flood_response_vetoes_media_reconnect(quick, wait):
    async def run():
        async with linked(lambda index, raw: None if index == 1 else .005) as (client, link):
            sender = client._sender
            control = sender.send(functions.messages.GetHistoryRequest(types.InputPeerSelf(), 0, None, 0, 1, 0, 0, 0))
            await eventually(lambda: any(state.future is control for state in sender._pending_state.values()))
            mid = next(key for key,state in sender._pending_state.items() if state.future is control)
            download = asyncio.create_task(client._call(sender, request(1)))
            await eventually(lambda: len(link.sent) == 1)
            result = types.RpcError(420, "FLOOD_WAIT_1") if wait else types.RpcError(401, "SESSION_REVOKED")
            link.inbox.put_nowait(TLMessage(17, 1, RpcResult(mid, None, result)))
            with pytest.raises(errors.FloodWaitError if wait else errors.SessionRevokedError):
                await asyncio.wait_for(control, 1)
            await asyncio.sleep(.4)
            assert link.connects == 1 and mid not in sender._pending_state and not download.done()
            if wait:
                # Absolute deadline expires; no false permanent veto.
                assert (await asyncio.wait_for(download, 3)).bytes == link.data[:B]
                assert link.connects == 2
            else:
                download.cancel()
                await asyncio.gather(download, return_exceptions=True)
    asyncio.run(run())


def test_late_real_authorization_failure_during_watchdog_close_prevents_new_dial(quick):
    from tgdl.media_transport import MediaAuthorizationUnavailable
    async def run():
        async with linked(lambda index, raw: None) as (client, link):
            sender = client._sender
            close_started, allow_close = asyncio.Event(), asyncio.Event()
            original_disconnect = link.disconnect
            async def held_close():
                close_started.set()
                await allow_close.wait()
                await original_disconnect()
            link.disconnect = held_close
            try:
                with media_transport_scope(client):
                    one = asyncio.create_task(client._call(sender, request(1)))
                    two = asyncio.create_task(client._call(sender, request(1, B)))
                    await eventually(lambda: len(link.sent) == 2)
                    await asyncio.wait_for(close_started.wait(), 2)
                    mid = next(mid for mid, state in sender._pending_state.items()
                               if state.request.offset == B)
                    link.inbox.put_nowait(TLMessage(17, 1, RpcResult(mid, None,
                        types.RpcError(401, "SESSION_REVOKED"))))
                    with pytest.raises(errors.SessionRevokedError):
                        await asyncio.wait_for(two, 1)
                    assert client._tgdl_media_assist.authorization_invalid and link.connects == 1
                    allow_close.set()
                    with pytest.raises(MediaAuthorizationUnavailable):
                        await asyncio.wait_for(one, 3)
                    assert link.connects == 1 and len(link.sent) == 2
                    await eventually(lambda: not sender.is_connected() and not client._tgdl_transport._reserved)
                    if sender._disconnected.done():
                        sender._disconnected.exception()
            finally:
                allow_close.set()
    asyncio.run(run())


def test_control_call_native_inline_wait_keeps_media_watchdog_quiet(quick):
    async def run():
        async with linked(lambda index, raw: None if index == 1 else .005) as (client, link):
            sender = client._sender
            client.flood_sleep_threshold = 60
            raw = functions.messages.GetHistoryRequest(types.InputPeerSelf(), 0, None, 0, 1, 0, 0, 0)
            control = asyncio.create_task(client._call(sender, raw))
            await eventually(lambda: any(state.request is raw for state in sender._pending_state.values()))
            mid = next(key for key, state in sender._pending_state.items() if state.request is raw)
            download = asyncio.create_task(client._call(sender, request(1)))
            await eventually(lambda: len(link.sent) == 1)
            link.inbox.put_nowait(TLMessage(17, 1, RpcResult(mid, None, types.RpcError(420, "FLOOD_WAIT_1"))))
            await asyncio.sleep(.4)
            assert not control.done() and link.connects == 1 and not download.done()
            await eventually(lambda: any(state.request is raw and key != mid
                                          for key,state in sender._pending_state.items()), 2)
            fresh = next(key for key,state in sender._pending_state.items() if state.request is raw)
            response = bytes(types.messages.Messages([],[],[],[]))
            link.inbox.put_nowait(TLMessage(21, 1, RpcResult(fresh,response,None)))
            assert isinstance(await asyncio.wait_for(control, 1), types.messages.Messages)
            assert (await asyncio.wait_for(download, 3)).bytes == link.data[:B]
            assert link.connects == 2
    asyncio.run(run())


def control_request():
    return functions.messages.GetHistoryRequest(types.InputPeerSelf(), 0, None, 0, 1, 0, 0, 0)


async def actual_control(link, raw, connection=None):
    await eventually(lambda:any(item is raw and (connection is None or wire == connection)
                                for wire,mid,item in link.control_sent))
    return next(mid for wire,mid,item in reversed(link.control_sent)
                if item is raw and (connection is None or wire == connection))


@pytest.mark.parametrize("wait",[False,True])
def test_actual_cancelled_control_late_raw_error_is_not_lost(quick,monkeypatch,wait):
    from types import SimpleNamespace
    clock=SimpleNamespace(now=1024.)
    import time
    monkeypatch.setattr(media_replies,"time",SimpleNamespace(monotonic=lambda:clock.now,time=time.time))
    async def run():
        async with linked(lambda index,raw:None if index==1 else .005) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            req=control_request()
            control=sender.send(req)
            old=await actual_control(link,req,1)
            control.cancel()
            download=asyncio.create_task(client._call(sender,request(1)))
            await eventually(lambda:len(link.sent)==1)
            link.inbox.put_nowait(TLMessage(17,1,RpcResult(old,None,
                types.RpcError(420,"FLOOD_WAIT_45") if wait else types.RpcError(401,"SESSION_REVOKED"))))
            await eventually(lambda:old not in sender._pending_state)
            assert control.cancelled() and watch._control_facts_blocking()
            assert not client._flood_waited_requests  # no synthetic native cache
            await asyncio.sleep(.4)
            assert link.connects==1 and len(link.sent)==1 and not download.done()
            if wait:
                assert set(watch._control_waits.values())=={1069.}
                clock.now=1068.999
                await asyncio.sleep(.08)
                assert link.connects==1 and not download.done()
                clock.now=1069.
                assert (await asyncio.wait_for(download,3)).bytes==link.data[:B]
                assert link.connects==2 and len(link.sent)==2
            else:
                assert watch._credential(watch._source()) in watch._control_terminal
                await cancel_all([download])
    asyncio.run(run())


def test_natural_repack_updates_actual_control_msg_id_and_source(quick):
    async def run():
        async with linked(lambda index,raw:None if index==1 else .005) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            req=control_request()
            control=sender.send(req)
            old=await actual_control(link,req,1)
            observed=watch._control_pending[control]
            old_source=observed.source
            sender._start_reconnect(ConnectionError("ordinary offline transport loss"))
            new=await actual_control(link,req,2)
            actual=watch._control_pending[control]
            assert old!=new and actual.msg_id==new and actual.source!=old_source
            # The old message's late result must not be credited to the
            # actual state re-packed on the new wire.
            link.inbox.put_nowait(TLMessage(17,1,RpcResult(old,None,types.RpcError(401,"SESSION_REVOKED"))))
            await asyncio.sleep(.02)
            assert not control.done() and not watch._control_facts_blocking()
            link.inbox.put_nowait(TLMessage(21,1,RpcResult(new,None,types.RpcError(401,"SESSION_REVOKED"))))
            with pytest.raises(errors.SessionRevokedError):
                await control
            assert watch._control_facts_blocking()
            download=asyncio.create_task(client._call(sender,request(1)))
            await eventually(lambda:len(link.sent)==1)
            await asyncio.sleep(.4)
            assert link.connects==2 and len(link.sent)==1 and not download.done()
            await cancel_all([download])
    asyncio.run(run())


@pytest.mark.parametrize("wait",[False,True])
def test_real_control_fact_survives_same_key_natural_reconnect_but_not_other_account(quick,monkeypatch,wait):
    from types import SimpleNamespace
    import time
    clock=SimpleNamespace(now=1024.)
    monkeypatch.setattr(media_replies,"time",SimpleNamespace(monotonic=lambda:clock.now,time=time.time))
    async def run():
        async with linked(lambda index,raw:None if index==1 else .005) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            req=control_request()
            control=sender.send(req)
            old=await actual_control(link,req,1)
            link.inbox.put_nowait(TLMessage(17,1,RpcResult(old,None,
                types.RpcError(420,"FLOOD_WAIT_45") if wait else types.RpcError(401,"SESSION_REVOKED"))))
            with pytest.raises(errors.FloodWaitError if wait else errors.SessionRevokedError):
                await control
            credential=watch._credential(watch._source())
            source=watch._source()
            sender._start_reconnect(ConnectionError("ordinary offline loss"))
            await eventually(lambda:link.connects==2 and not watch.restarting())
            assert watch._source()!=source and watch._credential(watch._source())==credential
            assert watch._control_facts_blocking()
            download=asyncio.create_task(client._call(sender,request(1)))
            await eventually(lambda:len(link.sent)==1)
            await asyncio.sleep(.4)
            assert link.connects==2 and len(link.sent)==1 and not download.done()
            async with linked(lambda index,raw:.005) as (other,other_link):
                result=await other._call(other._sender,request(1))
                assert result.bytes==other_link.data[:B]
                assert not other._sender._tgdl_reply_watch._control_facts_blocking()
            if wait:
                clock.now=1069.
                assert (await asyncio.wait_for(download,3)).bytes==link.data[:B]
                assert link.connects==3
            else:
                await cancel_all([download])
                # A real distinct credential does not inherit stale key
                # facts in this watcher. Do not claim the old key recovered.
                sender.auth_key.key=bytes((i+3)%256 for i in range(256))
                sender._start_reconnect(ConnectionError("offline new credential transport"))
                await eventually(lambda:link.connects==3 and not watch.restarting())
                assert watch._credential(watch._source())!=credential
                assert not watch._control_facts_blocking()
    asyncio.run(run())


def test_new_nonidempotent_control_during_local_close_is_packed_only_on_new_wire(quick):
    async def run():
        async with linked(lambda index,raw:None if index==1 else .005) as (client,link):
            sender=client._sender
            started,release=asyncio.Event(),asyncio.Event()
            original_disconnect=link.disconnect
            async def held():
                started.set()
                await release.wait()
                return await original_disconnect()
            link.disconnect=held
            try:
                download=asyncio.create_task(client._call(sender,request(1)))
                await asyncio.wait_for(started.wait(),2)
                req=functions.messages.GetBotCallbackAnswerRequest(types.InputPeerSelf(),5,data=b"offline")
                control=asyncio.create_task(client._call(sender,req))
                await eventually(lambda:any(s.request is req for s in sender._send_queue._deque))
                await asyncio.sleep(.05)
                assert not any(item is req for _,_,item in link.control_sent)
                assert link.connects==1
                release.set()
                msg=await actual_control(link,req,2)
                assert [(n,mid) for n,mid,item in link.control_sent if item is req]==[(2,msg)]
                link.inbox.put_nowait(TLMessage(17,1,RpcResult(msg,bytes(types.messages.BotCallbackAnswer(0)),None)))
                assert isinstance(await asyncio.wait_for(control,1),types.messages.BotCallbackAnswer)
                assert (await asyncio.wait_for(download,2)).bytes==link.data[:B]
                assert link.connects==2
            finally:
                release.set()
    asyncio.run(run())


def test_late_actual_control_wait_vetoes_local_dial_and_only_its_unsent_control_settles(quick):
    from telethon.network import MTProtoSender
    async def run():
        async with linked(lambda index,raw:None) as (client,link):
            sender=client._sender
            started,release=asyncio.Event(),asyncio.Event()
            original_disconnect=link.disconnect
            async def held():
                started.set()
                await release.wait()
                return await original_disconnect()
            link.disconnect=held
            other=MTProtoSender(None,loggers=client._log)
            other_link=Link(other,lambda *_:None)
            other_link.data=link.data
            client._tgdl_observe_sender(other)
            await other.connect(other_link)
            client.flood_sleep_threshold=0
            try:
                download=asyncio.create_task(client._call(sender,request(1)))
                await asyncio.wait_for(started.wait(),2)
                new=functions.messages.GetBotCallbackAnswerRequest(types.InputPeerSelf(),5,data=b"offline")
                queued_control=asyncio.create_task(client._call(sender,new))
                await eventually(lambda:any(s.request is new for s in sender._send_queue._deque))
                assert not any(item is new for _,_,item in link.control_sent)
                raw=control_request()
                late=asyncio.create_task(client._call(other,raw))
                msg=await actual_control(other_link,raw,1)
                other_link.inbox.put_nowait(TLMessage(17,1,RpcResult(msg,None,types.RpcError(420,"FLOOD_WAIT_45"))))
                with pytest.raises(errors.FloodWaitError):
                    await late
                assert client._flood_waited_requests[raw.CONSTRUCTOR_ID]>media_replies.time.time()+40
                release.set()
                with pytest.raises(media_replies.MediaRecoveryVeto):
                    await asyncio.wait_for(download,2)
                with pytest.raises(media_replies.MediaRecoveryVeto):
                    await asyncio.wait_for(queued_control,1)
                await eventually(lambda:not sender.is_connected() and not client._tgdl_transport._reserved)
                assert link.connects==1 and len(link.sent)==1
                assert not any(s.request is new for s in sender._send_queue._deque)
                assert not any(item is new for _,_,item in link.control_sent)
                assert other.is_connected()
                if sender._disconnected.done():
                    sender._disconnected.exception()
            finally:
                release.set()
                await other.disconnect()
    asyncio.run(run())


def test_unconfirmed_cancelled_control_needs_new_verified_root_generation(quick):
    from tests.test_media_membership import vector,user
    async def run():
        async with linked(lambda index,raw:.005) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            raw=control_request()
            control=sender.send(raw)
            await actual_control(link,raw,1)
            control.cancel()
            await asyncio.sleep(0)
            assert watch._control_facts_blocking()
            await sender.disconnect()  # Actual terminal; old response absent.
            await sender.connect(link)
            assert link.connects==2 and watch._control_facts_blocking()
            req=functions.users.GetUsersRequest([types.InputUserSelf()])
            proof=asyncio.create_task(client._call(sender,req))
            msg=await actual_control(link,req,2)
            link.inbox.put_nowait(TLMessage(17,1,RpcResult(msg,vector(user(1,False)),None)))
            await proof
            assert client._tgdl_media_membership.verified_current_identity()
            assert not watch._control_facts_blocking()
    asyncio.run(run())


CONTROL_ANSWERS={
    "success":(bytes(types.messages.Messages([],[],[],[])),None),
    "rejected":(None,types.RpcError(400,"CHAT_ID_INVALID")),
    "malformed":(b"bad",None),
    "internal":(None,types.RpcError(500,"RPC_CALL_FAIL")),
    "timeout":(None,types.RpcError(-503,"Timeout")),
    "wait":(None,types.RpcError(420,"FLOOD_WAIT_45")),
    "other wait":(None,types.RpcError(420,"TAKEOUT_INIT_DELAY_45")),
    "wait without a time":(None,types.RpcError(420,"FLOOD_WAIT")),
    "frozen":(None,types.RpcError(420,"FROZEN_METHOD_INVALID")),
    "revoked":(None,types.RpcError(401,"SESSION_REVOKED")),
}


@pytest.mark.parametrize("reconnects",[1,2])
@pytest.mark.parametrize("kind",CONTROL_ANSWERS)
def test_answer_to_resent_cancelled_control_also_settles_its_earlier_copies(quick,kind,reconnects):
    async def run():
        async with linked(lambda index,raw:None if index==2 else .005) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            req=control_request()
            control=sender.send(req)
            await actual_control(link,req,1)
            control.cancel()
            await asyncio.sleep(0)
            for wire in range(2,reconnects+2):
                sender._start_reconnect(ConnectionError("ordinary offline transport loss"))
                msg=await actual_control(link,req,wire)
                await eventually(lambda:not watch.restarting())
                assert watch._control_facts_blocking()  # Sent again is not answered.
            link.inbox.put_nowait(TLMessage(17,1,RpcResult(msg,*CONTROL_ANSWERS[kind])))
            await eventually(lambda:msg not in sender._pending_state)
            settled=kind in ("success","rejected","frozen")
            assert watch._control_facts_blocking() is not settled
            # A real wait or lost login is known now, no longer uncertain.
            assert bool(watch._control_unknown) is (kind in ("malformed","internal","timeout","wait without a time"))
            assert bool(watch._control_waits) is (kind in ("wait","other wait"))
            assert (await client._call(sender,request(1))).bytes==link.data[:B]
            lost=asyncio.create_task(client._call(sender,request(1,B)))
            await eventually(lambda:len(link.sent)==2)
            if settled:
                assert (await asyncio.wait_for(lost,3)).bytes==link.data[B:2*B]
                assert link.connects==reconnects+2
            else:
                await asyncio.sleep(.4)
                assert link.connects==reconnects+1 and not lost.done()
                await cancel_all([lost])
    asyncio.run(run())


def test_answer_under_another_credential_does_not_settle_the_earlier_copy(quick):
    async def run():
        async with linked(lambda index,raw:.005) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            req=control_request()
            control=sender.send(req)
            await actual_control(link,req,1)
            control.cancel()
            await asyncio.sleep(0)
            former=watch._credential(watch._source())
            sender.auth_key.key=bytes((i+3)%256 for i in range(256))
            sender._start_reconnect(ConnectionError("offline new credential transport"))
            msg=await actual_control(link,req,2)
            assert watch._credential(watch._source())!=former
            link.inbox.put_nowait(TLMessage(17,1,RpcResult(msg,*CONTROL_ANSWERS["success"])))
            await eventually(lambda:msg not in sender._pending_state)
            assert not watch._control_facts_blocking()
            assert [watch._credential(old) for old in watch._control_unknown.values()]==[former]
    asyncio.run(run())


def test_actual_cancelled_control_malformed_result_does_not_claim_success(quick):
    async def run():
        async with linked(lambda index,raw:None) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            req=control_request()
            control=sender.send(req)
            msg=await actual_control(link,req,1)
            control.cancel()
            link.inbox.put_nowait(TLMessage(17,1,RpcResult(msg,b"bad",None)))
            await eventually(lambda:msg not in sender._pending_state)
            assert control.cancelled() and watch._control_facts_blocking()
            download=asyncio.create_task(client._call(sender,request(1)))
            await eventually(lambda:len(link.sent)==1)
            await asyncio.sleep(.4)
            assert link.connects==1 and len(link.sent)==1 and not download.done()
            await cancel_all([download])
    asyncio.run(run())


def test_local_evidence_capacity_veto_settles_every_exact_new_control(quick,monkeypatch):
    monkeypatch.setattr(media_replies,"_MAX_CONTROL_EVIDENCE",1)
    async def run():
        async with linked(lambda index,raw:None) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            started,release=asyncio.Event(),asyncio.Event()
            original_disconnect=link.disconnect
            async def held():
                started.set()
                await release.wait()
                return await original_disconnect()
            link.disconnect=held
            try:
                download=asyncio.create_task(client._call(sender,request(1)))
                await asyncio.wait_for(started.wait(),2)
                controls=[functions.messages.GetBotCallbackAnswerRequest(
                    types.InputPeerSelf(),i,data=b"offline") for i in range(3)]
                accepted=[sender.send(req) for req in controls]
                assert len(watch._control_pending)==1 and watch._control_unavailable
                assert all(raw in watch._local_controls for raw in accepted)
                await asyncio.sleep(.05)
                assert not any(item is req for _,_,item in link.control_sent for req in controls)
                assert all(not raw.done() for raw in accepted)
                release.set()
                with pytest.raises(media_replies.MediaRecoveryVeto) as got:
                    await asyncio.wait_for(download,2)
                result=await asyncio.wait_for(asyncio.gather(*accepted,return_exceptions=True),1)
                assert all(error is got.value for error in result)
                assert link.connects==1 and len(link.sent)==1
                assert not any(state.future in accepted for state in sender._send_queue._deque)
                assert not any(item is req for _,_,item in link.control_sent for req in controls)
                assert not sender.is_connected()
                if sender._disconnected.done():
                    sender._disconnected.exception()
            finally:
                release.set()
    asyncio.run(run())


def test_failed_local_dial_native_terminal_settles_exact_new_control(quick):
    async def run():
        async with linked(lambda index,raw:None) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            started,release=asyncio.Event(),asyncio.Event()
            original_disconnect=link.disconnect
            attempts=[]
            sender._retries=1
            async def held():
                started.set()
                await release.wait()
                return await original_disconnect()
            async def cannot_connect(timeout=None):
                attempts.append(timeout)
                raise ConnectionError("offline replacement dial failed")
            link.disconnect=held
            link.connect=cannot_connect
            try:
                download=asyncio.create_task(client._call(sender,request(1)))
                await asyncio.wait_for(started.wait(),2)
                terminal=sender._disconnected
                old_source=watch._local_source
                epoch=watch._local_epoch
                req=functions.messages.GetBotCallbackAnswerRequest(types.InputPeerSelf(),5,data=b"offline")
                control=sender.send(req)
                await asyncio.sleep(.03)
                assert control in watch._local_controls and watch._local_epoch is epoch
                assert not terminal.done() and watch._source()==old_source
                assert not any(item is req for _,_,item in link.control_sent)
                assert next(s for s in sender._send_queue._deque if s.future is control).msg_id is None
                release.set()
                with pytest.raises(ConnectionError):
                    await asyncio.wait_for(download,3)
                with pytest.raises(ConnectionError) as rejected:
                    await asyncio.wait_for(asyncio.shield(control),2)
                assert terminal.done() and terminal.exception() is rejected.value
                assert sender._connection is None and not sender._user_connected
                assert len(attempts)==2 and link.connects==1 and len(link.sent)==1
                assert not any(s.future is control for s in sender._send_queue._deque)
                assert not any(item is req for _,_,item in link.control_sent)
                await eventually(lambda:watch._local_task is None and not client._tgdl_transport._reserved)
                assert watch._local_epoch is None and not watch._local_controls
            finally:
                release.set()
    asyncio.run(run())


def test_stop_cancels_local_recovery_then_only_actual_terminal_settles_its_control(quick):
    async def run():
        async with linked(lambda index,raw:None) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            local_close,terminal_close,release=asyncio.Event(),asyncio.Event(),asyncio.Event()
            original_disconnect=link.disconnect
            closes=0
            async def held():
                nonlocal closes
                closes+=1
                if closes==1:
                    local_close.set()
                    await asyncio.Future()  # Real user stop cancels this close.
                terminal_close.set()
                await release.wait()
                return await original_disconnect()
            link.disconnect=held
            try:
                download=asyncio.create_task(client._call(sender,request(1)))
                await asyncio.wait_for(local_close.wait(),2)
                terminal=sender._disconnected
                local_task=watch._local_task
                epoch=watch._local_epoch
                req=functions.messages.GetBotCallbackAnswerRequest(types.InputPeerSelf(),5,data=b"offline")
                control=sender.send(req)
                await asyncio.sleep(.03)
                assert any(s.future is control and s.msg_id is None for s in sender._send_queue._deque)
                assert not any(item is req for _,_,item in link.control_sent)
                stop=asyncio.create_task(sender.disconnect())
                await asyncio.wait_for(terminal_close.wait(),2)
                assert local_task.cancelled() and watch._local_task is None
                assert watch._local_epoch is epoch and control in watch._local_controls
                assert not terminal.done() and not control.done()
                # A cancelled recovery task is not a terminal proof.
                release.set()
                await asyncio.wait_for(stop,2)
                assert terminal.done() and terminal.exception() is None
                with pytest.raises(ConnectionError,match="控制请求尚未发出"):
                    await asyncio.wait_for(asyncio.shield(control),1)
                await asyncio.gather(download,return_exceptions=True)
                assert not any(s.future is control for s in sender._send_queue._deque)
                assert not any(item is req for _,_,item in link.control_sent)
                assert link.connects==1 and len(link.sent)==1
                assert watch._local_epoch is None and not watch._local_controls
                assert not sender.is_connected() and not client._tgdl_transport._reserved
            finally:
                release.set()
    asyncio.run(run())


def test_ordinary_native_terminal_does_not_consume_an_unrelated_unsent_control(quick):
    async def run():
        async with linked(lambda index,raw:.005) as (client,link):
            sender=client._sender
            watch=sender._tgdl_reply_watch
            raw=control_request()
            future=sender.send(raw)
            # No watchdog election. The ordinary native terminal retains
            # its original unsent queue contract.
            assert watch._local_epoch is None
            await sender.disconnect()
            assert not future.done()
            assert any(s.future is future and s.msg_id is None for s in sender._send_queue._deque)
            assert not any(item is raw for _,_,item in link.control_sent)
            future.cancel()
    asyncio.run(run())
