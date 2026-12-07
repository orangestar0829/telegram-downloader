import asyncio
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace as NS

import pytest
from telethon.errors import FileReferenceExpiredError
from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetRepliesRequest
from telethon.tl.types import (Channel, Document, Message, MessageFwdHeader, MessageMediaDocument,
                               MessageReplies, MessageReplyHeader, PeerChannel)

from tgdl.errors import TGDLInputError
from tgdl.history import DownloadHistory
from tgdl.downloader import _comment_folder
from tgdl.link_download import save_link
from tgdl.message_links import MAX_MESSAGE_ID, LinkRequest, parse_message_link, resolve_link
from tgdl.slots import SlotCoordinator, make_plan

NOW = datetime(2026, 1, 2, tzinfo=timezone.utc)
DIRECT = "https://t.me/c/333/19"
PARENT = "https://t.me/test_channel/8?single"
COMMENT = "https://t.me/test_channel/8?single&comment=19"


@pytest.mark.parametrize("bad", [
    "http://t.me/foo/1", "https://t.me.evil/foo/1", "https://t.me@evil/foo/1",
    "https://evil@t.me/foo/1", "https://t.me:443/foo/1", "https://t.me/+invite",
    "t.me/joinchat/123", "t.me/test_channel", "t.me/test_channel/8/19",
    "t.me/test_channel/8?thread=19", "t.me/test_channel/0", "t.me/test_channel/-2",
    "t.me/test_channel/2147483648", "t.me/test_channel/8?comment=0",
    "t.me/test_channel/8?comment=19&comment=20", "t.me/test_channel/8?single=x",
    "t.me/test_channel/8#19", "t.me/c/0/19", "file:///foo", "t.me/test%2fchannel/8",
])
def test_reject_bad_links(bad):
    with pytest.raises(TGDLInputError):
        parse_message_link(bad)


class FakeClient:
    def __init__(self):
        self.source = Channel(222, "source", None, NOW, broadcast=True)
        self.group = Channel(333, "discussion", None, NOW, megagroup=True)
        self.post = Message(8, PeerChannel(222), NOW, "post",
                            replies=MessageReplies(9, 1, comments=True, channel_id=333))
        self.root = Message(12, PeerChannel(333), NOW, "root",
                            fwd_from=MessageFwdHeader(NOW, from_id=PeerChannel(222), channel_post=8))
        self.reply = Message(19, PeerChannel(333), NOW, "reply", media=MessageMediaDocument(
            document=Document(100, 1, b"ref", NOW, "video/mp4", 4, 1, [])),
            reply_to=MessageReplyHeader(reply_to_msg_id=12))
        self.direct_group = False
        self.calls = []
        self.media_calls = []
        self.expire = False
        self.change_on_refresh = False

    async def get_entity(self, key):
        self.calls.append(("entity", key))
        if key == "@test_channel":
            return self.source
        if key == PeerChannel(333) and self.direct_group:
            return self.group
        raise ValueError("channel not accessible")

    async def get_messages(self, entity, ids):
        self.calls.append(("message", entity.id, ids))
        assert entity is self.source or self.direct_group
        return self.post if entity is self.source else self.reply

    async def __call__(self, request):
        self.calls.append(request)
        if isinstance(request, GetDiscussionMessageRequest):
            assert request.peer is self.source and request.msg_id == 8
            return NS(messages=[self.post, self.root], chats=[self.source, self.group])
        assert isinstance(request, GetRepliesRequest) and request.peer is self.group
        assert request.msg_id == 12 and request.limit == 1
        return NS(messages=[self.reply])

    async def download_media(self, target, *, file, progress_callback):
        self.media_calls.append(target)
        if self.expire:
            self.expire = False
            if self.change_on_refresh:
                self.reply = Message(self.reply.id, self.reply.peer_id, NOW, "different", media=MessageMediaDocument(
                    document=Document(101, 1, b"newref", NOW, "video/mp4", 4, 1, [])))
            raise FileReferenceExpiredError(request=None)
        Path(file).write_bytes(b"1234")
        return str(file)


@pytest.mark.parametrize("url,parent", [(COMMENT, ""), (DIRECT, PARENT)])
def test_comment_via_original_only(url, parent):
    c = FakeClient()
    resolved = asyncio.run(resolve_link(c, LinkRequest.parse(url, parent)))
    assert resolved.comment and resolved.peer == 333 and resolved.message.id == 19
    assert resolved.channel is c.source
    req = c.calls[-1]
    assert (req.offset_id, req.min_id, req.max_id) == (20, 18, 20)
    assert not any(t[1] == PeerChannel(333) for t in c.calls if isinstance(t, tuple))


def test_direct_message_uses_only_accessible_peer():
    c = FakeClient()
    with pytest.raises(TGDLInputError, match="补充频道原帖"):
        asyncio.run(resolve_link(c, LinkRequest.parse(DIRECT)))
    c.direct_group = True
    direct = asyncio.run(resolve_link(c, LinkRequest.parse(DIRECT)))
    assert not direct.comment and direct.channel is c.group and direct.message.id == 19


@pytest.mark.parametrize("invalid", ["group", "post", "root", "reply", "thread", "wrong_peer", "protected"])
def test_comment_scope_must_match(invalid):
    c = FakeClient()
    url = DIRECT
    if invalid == "group": url = "t.me/c/777/19"
    if invalid == "post": c.root.fwd_from.channel_post = 99
    if invalid == "root": c.root.fwd_from.from_id = PeerChannel(444)
    if invalid == "reply": c.reply.id = 18
    if invalid == "thread": c.reply.reply_to.reply_to_top_id = 99
    if invalid == "wrong_peer": c.reply.peer_id = PeerChannel(999)
    if invalid == "protected": c.group.noforwards = True
    with pytest.raises(TGDLInputError):
        asyncio.run(resolve_link(c, LinkRequest.parse(url, PARENT)))


def test_max_reply_id_does_not_overflow_telegram_int():
    c = FakeClient()
    c.reply.id = MAX_MESSAGE_ID
    asyncio.run(resolve_link(c, LinkRequest.parse(f"t.me/test_channel/8?comment={MAX_MESSAGE_ID}")))
    req = c.calls[-1]
    assert req.offset_id == req.max_id == 0
    assert req.min_id == MAX_MESSAGE_ID - 1


@pytest.mark.parametrize("outcome", ["fresh", "refresh", "changed", "held", "filtered"])
def test_native_download_hash_scope_and_history(tmp_path, monkeypatch, outcome):
    import tgdl.link_download as ld
    path = tmp_path / "history.sqlite3"
    monkeypatch.setattr(ld, "DownloadHistory", lambda: DownloadHistory(path))
    c = FakeClient()
    c.expire = outcome in ("refresh", "changed")
    c.change_on_refresh = outcome == "changed"
    settings = NS(download_dir=tmp_path / "files", temp_download_dir=None, media_concurrency=2,
                  chunk_concurrency=1, media_retries=0)
    slots = SlotCoordinator()
    request = LinkRequest.parse(DIRECT, PARENT)
    if outcome == "held":
        with closing(DownloadHistory(path)) as h:
            h.hold_monitor_file(333, 19, allow_unqueued=True)
    def run(client):
        return asyncio.run(save_link(client, request, account="B", settings=settings,
                                     kinds={"photo"} if outcome == "filtered" else {"video"},
                                     slots=slots, on_saved=lambda text: None,
                                     on_progress=lambda *args: None))
    if outcome in ("changed", "filtered"):
        with pytest.raises(TGDLInputError):
            run(c)
    else:
        status = run(c)
        if outcome == "held": assert "暂停" in status
        else:
            assert "已保存" in status
            assert "已下载过" in run(c)
    ok = outcome in ("fresh", "refresh")
    files = list((tmp_path / "files").rglob("*.mp4"))
    if ok:
        assert files[0].relative_to(settings.download_dir).as_posix() == "source/评论/333/videos/20260102_19.mp4"
        assert files[0].read_bytes() == b"1234"
    assert len(files) == int(ok)
    with closing(DownloadHistory(path)) as h:
        assert h.contains(333, 19) == ok and not h.contains(222, 19)
        assert h.pending_count() == 0 and not h.active_claims()
        if outcome == "held": assert h.monitor_file_hold(333, 19) == "cancelled"
    assert len(c.media_calls) == {"fresh":1,"refresh":2,"changed":1,"held":0,"filtered":0}[outcome]
    assert all(isinstance(m, MessageMediaDocument) for m in c.media_calls)
    assert slots.base_in_use("B") == 0


def test_unqueued_claim_neither_requeues_nor_bypasses_cooldown(tmp_path):
    with closing(DownloadHistory(tmp_path / "test.db")) as h:
        assert not h.try_claim("A", 333, 19, now=100)
        tok = h.try_claim("A", 333, 19, manual_link=True, now=100)
        assert tok and not h.try_claim("B", 333, 19, manual_link=True, now=100)
        h.release_claim("A", 333, 19, token=tok)
        assert h.pending_count() == 0
        with h._connection:
            h._connection.execute("INSERT INTO media_timeout_retry(peer_id,message_id,rounds,retry_after,"
                                  "fallback_from,fallback_until) VALUES(333,19,1,400,'B',200)")
        assert not h.try_claim("A", 333, 19, now=101, manual_link=True)


def test_waiting_account_does_not_block_other_account_or_live_lane():
    s = SlotCoordinator()
    s.configure(make_plan([("A", 2, [{"mode":"realtime","peer_id":50}]), ("B", 1, [])]))
    s.wait_manual("A", True)
    assert not s.acquire("A", 2, file_key=(333, 19), scheduled_monitor=True)
    assert s.acquire("B", 1, file_key=(333, 21), scheduled_monitor=True)
    assert s.acquire("A", 2, 50, file_key=(50, 10))
    assert s.acquire("A", 2, file_key=(333, 19))


def test_comments_refuse_linked_directory(tmp_path):
    external = tmp_path / "other"
    external.mkdir()
    source = tmp_path / "src"
    source.mkdir()
    try:
        (source / "评论").symlink_to(external, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks unavailable")
    with pytest.raises(TGDLInputError, match="目录联接"):
        _comment_folder(source,333,"videos")


def test_cancel_during_sqlite_open_or_acquire_does_not_block_loop_or_leak(tmp_path, monkeypatch):
    import sqlite3
    import threading
    import tgdl.link_download as ld
    db = tmp_path / "locked.sqlite"
    settings = NS(download_dir=tmp_path/"out", temp_download_dir=None, media_concurrency=2,
                  media_retries=0, chunk_concurrency=1)
    entered, opened, held, drop = (threading.Event() for _ in range(4))

    class Delayed(DownloadHistory):
        def __init__(self):
            entered.set()
            super().__init__(db)
            opened.set()
        def try_claim(self, *args, **kwargs):
            token = super().try_claim(*args, **kwargs)
            assert token
            held.set()
            assert drop.wait(2)
            return token

    with closing(DownloadHistory(db)):
        pass
    monkeypatch.setattr(ld, "DownloadHistory", Delayed)
    async def run():
        client, slots = FakeClient(), SlotCoordinator()
        with closing(sqlite3.connect(db)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            job = asyncio.create_task(save_link(client, LinkRequest.parse(COMMENT), account="B",
                settings=settings, kinds={"video"}, slots=slots, on_progress=None, on_saved=lambda s:None))
            assert await asyncio.to_thread(entered.wait,1)
            # The shared event loop can still dispatch other coroutines while SQLite waits.
            await asyncio.sleep(.03)
            assert not opened.is_set()
            writer.rollback()
            assert await asyncio.to_thread(held.wait,1)
            job.cancel()
            await asyncio.sleep(.02)
            assert not job.done()
            drop.set()
            with pytest.raises(asyncio.CancelledError):
                await job
        assert not client.media_calls and slots.base_in_use("B") == 0
        with closing(DownloadHistory(db)) as h:
            assert not h.active_claims() and not h.contains(333,19)
    asyncio.run(run())


@pytest.mark.parametrize("error", ["FloodWaitError","FloodPremiumWaitError"])
def test_known_server_wait_ends_manual_link_without_fast_retry(tmp_path, monkeypatch, error):
    from telethon import errors
    import tgdl.link_download as ld
    db=tmp_path/"hist.db"
    monkeypatch.setattr(ld,"DownloadHistory",lambda: DownloadHistory(db))
    c=FakeClient()
    calls=[]
    async def waiting(target, **kwargs):
        calls.append(target)
        raise getattr(errors,error)(request=None,capture=120)
    c.download_media=waiting
    with pytest.raises(getattr(errors,error)) as caught:
        asyncio.run(save_link(c,LinkRequest.parse(COMMENT),account="B",
            settings=NS(download_dir=tmp_path/"out",temp_download_dir=None,media_concurrency=1,
                        media_retries=2,chunk_concurrency=1),kinds={"video"},slots=SlotCoordinator(),
            on_saved=lambda s:None,on_progress=None))
    assert caught.value.seconds==120 and len(calls)==1
    with closing(DownloadHistory(db)) as h:
        assert not h.active_claims() and not h.contains(333,19) and not h.pending_count()


@pytest.mark.parametrize("chunk", [False,True])
def test_graceful_stop_during_staging_never_starts_media(tmp_path, monkeypatch, chunk):
    import tgdl.link_download as ld
    from tgdl import chunked, downloader
    from contextlib import asynccontextmanager
    db = tmp_path / "history.db"
    monkeypatch.setattr(ld, "DownloadHistory", lambda: DownloadHistory(db))
    stopped=False
    c=FakeClient()
    if chunk:
        c.reply.media.document.size=100*1024*1024
        c.iter_download=lambda *a,**k: pytest.fail("should not start any chunk")
        original=chunked.run_staging_write
        async def prepare(*args,**kwargs):
            nonlocal stopped
            result=await original(*args,**kwargs)
            if args[0] is chunked.prepare_staging_file:
                stopped=True
            return result
        monkeypatch.setattr(chunked,"run_staging_write",prepare)
    else:
        original=downloader._owned_staging
        @asynccontextmanager
        async def stage(*args,**kwargs):
            nonlocal stopped
            async with original(*args,**kwargs) as v:
                stopped=True
                yield v
        monkeypatch.setattr(downloader,"_owned_staging",stage)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(save_link(c,LinkRequest.parse(COMMENT),account="B",
            settings=NS(download_dir=tmp_path/"out",temp_download_dir=None,media_concurrency=2,
                        media_retries=2,chunk_concurrency=2),kinds={"video"},slots=SlotCoordinator(),
            stopping=lambda: stopped,on_saved=lambda s:None,on_progress=None))
    assert not c.media_calls and not list((tmp_path/"out").rglob("*.mp4"))
    with closing(DownloadHistory(db)) as h:
        assert not h.active_claims() and not h.contains(333,19)


@pytest.mark.parametrize("existing", [False, True])
def test_lease_heartbeat_during_own_final_commit_is_not_external_loss(tmp_path, monkeypatch, existing):
    import threading
    import tgdl.link_download as ld
    db = tmp_path / "race.sqlite"
    saved, renewed, resume = (threading.Event() for _ in range(3))
    class Delayed(DownloadHistory):
        def __init__(self):
            super().__init__(db)

        def commit_published(self, *args, **kwargs):
            result = super().commit_published(*args, **kwargs)
            if result[0] == "finished":
                saved.set()
                assert resume.wait(3)
            return result

        def finish_claimed_publication(self, *args, **kwargs):
            matched, result = super().finish_claimed_publication(*args, **kwargs)
            if matched and result:
                saved.set()
                assert resume.wait(3)
            return matched, result

        def renew_claim(self, *args, **kwargs):
            result = super().renew_claim(*args, **kwargs)
            if not result and saved.is_set():
                renewed.set()
            return result

    monkeypatch.setattr(ld, "DownloadHistory", Delayed)
    monkeypatch.setattr(ld, "_CLAIM_RENEW_SECONDS", .01)
    out = tmp_path / "out"
    async def run():
        client, slots = FakeClient(), SlotCoordinator()
        if existing:
            source = await ld.monitor_download_folder(out, "source", client.source, account_id="B")
            file = source / "评论/333/videos/20260102_19.mp4"
            file.parent.mkdir(parents=True)
            file.write_bytes(b"1234")
        task = asyncio.create_task(save_link(client, LinkRequest.parse(COMMENT), account="B",
            settings=NS(download_dir=out, temp_download_dir=None, media_concurrency=2,
                        media_retries=0, chunk_concurrency=1), kinds={"video"}, slots=slots,
            on_saved=lambda s: None, on_progress=None))
        try:
            assert await asyncio.to_thread(saved.wait, 2)
            assert await asyncio.to_thread(renewed.wait, 2)
            await asyncio.sleep(.02)
            assert not task.done()
        finally:
            resume.set()
        msg = await task
        assert ("跳过" if existing else "已保存") in msg
        assert len(client.media_calls) == (0 if existing else 1)
        with closing(DownloadHistory(db)) as history:
            assert history.contains(333,19) and not history.active_claims()
        assert len(list(out.rglob("*.mp4"))) == 1 and slots.base_in_use("B") == 0
    asyncio.run(run())


def test_other_owner_revoking_lease_still_interrupts_manual_transfer(tmp_path, monkeypatch):
    import tgdl.link_download as ld
    db = tmp_path / "revoked.sqlite"
    monkeypatch.setattr(ld, "_CLAIM_RENEW_SECONDS", .02)
    monkeypatch.setattr(ld, "DownloadHistory", lambda: DownloadHistory(db))
    async def run():
        client = FakeClient()
        running = asyncio.Event()
        async def blocked(*args, **kwargs):
            running.set()
            await asyncio.Event().wait()
        client.download_media = blocked
        task = asyncio.create_task(save_link(client, LinkRequest.parse(COMMENT), account="B",
            settings=NS(download_dir=tmp_path/"out", temp_download_dir=None, media_concurrency=1,
                        media_retries=0, chunk_concurrency=1), kinds={"video"}, slots=SlotCoordinator(),
            on_saved=lambda s:None, on_progress=None))
        await asyncio.wait_for(running.wait(), 2)
        with closing(DownloadHistory(db)) as other:
            other.hold_monitor_file(333,19,allow_unqueued=True)
        with pytest.raises(ld.DownloadLeaseLost):
            await asyncio.wait_for(task, 2)
        assert not list((tmp_path/"out").rglob("*.mp4"))
    asyncio.run(run())
