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
            if msg_id in self.seen or not isinstance(state.request, functions.upload.GetFileRequest):
                continue
            self.seen.add(msg_id)
            raw = state.request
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
