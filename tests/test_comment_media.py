"""Telegram objects + real SQLite, with no network or logged-in Telegram session."""
import asyncio
import sqlite3
import threading
from datetime import datetime, timezone
from types import SimpleNamespace as NS

import pytest
from telethon.errors import ChannelPrivateError, FloodWaitError
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetRepliesRequest
from telethon.tl.types import (
    Channel, ChatPhotoEmpty, Document, DocumentAttributeAnimated, DocumentAttributeVideo,
    Message, MessageFwdHeader, MessageMediaDocument, MessageMediaPhoto, MessageReplyHeader,
    PeerChannel,
)

from tgdl import comment_media as cm, monitor
from tgdl.history import DownloadHistory, PendingMedia

SOURCE, GROUP = 111, 222
T = 1660000000


def dt(t):
    return datetime.fromtimestamp(t, timezone.utc)


def message(mid, *, reply=None, top=None, reply_peer=None, forward=None, post=None,
            kind="photo", ts=None, peer=GROUP):
    date = dt(ts if ts is not None else T + mid)
    if kind == "photo":
        media = MessageMediaPhoto()
    elif kind:
        doc = Document(1, 1, b"", date, "video/mp4", 5, 1, [
            DocumentAttributeVideo(2, 1, 1) if kind == "video" else DocumentAttributeAnimated(),
        ])
        media = MessageMediaDocument(document=doc)
    else:
        media = None
    return Message(id=mid, peer_id=PeerChannel(peer), date=date, message="", media=media,
                   reply_to=MessageReplyHeader(reply_to_msg_id=reply, reply_to_top_id=top,
                       reply_to_peer_id=PeerChannel(reply_peer) if reply_peer else None) if reply else None,
                   fwd_from=MessageFwdHeader(date, from_id=PeerChannel(forward),
                                             channel_post=post) if forward else None)


class Server:
    def __init__(self):
        self.src = Channel(SOURCE, "Broadcast", ChatPhotoEmpty(), dt(T), broadcast=True)
        self.group = Channel(GROUP, "Discussion", ChatPhotoEmpty(), dt(T), megagroup=True)
        self.link = GROUP
        self.msgs = {
            2: message(2, forward=SOURCE, post=888, kind=None),
            3: message(3, forward=SOURCE, post=889, kind=None),
            5: message(5, reply=2, kind=None),
            6: message(6, reply=2),
            7: message(7, reply=6, top=2, kind="video"),
            8: message(8, reply=6, top=2, kind="animation"),
            9: message(9),
            10: message(10, reply=3, kind=None),
        }
        self.posts = {888: message(888, peer=SOURCE, ts=T-100)}
        self.roots = {888: 2, 889: 3}
        self.calls = []
        self.windows = []
        self.fail = None
        self.private_roots = set()
        self.discussions = {}
        self.reply_pages = {}
        self.page_cap = None

    async def get_entity(self, target):
        assert isinstance(target, PeerChannel) and target.channel_id == SOURCE
        return self.src

    async def __call__(self, req):
        self.calls.append(req)
        if isinstance(req, GetFullChannelRequest):
            return NS(full_chat=NS(linked_chat_id=self.link), chats=[self.src])
        if isinstance(req, GetDiscussionMessageRequest):
            if self.fail:
                raise self.fail
            if req.msg_id in self.discussions:
                return self.discussions[req.msg_id]
            return NS(messages=[self.msgs[3 if req.msg_id == 888 else 2], self.msgs[self.roots[req.msg_id]]],
                      chats=[self.group])
        assert isinstance(req, GetRepliesRequest)
        if req.msg_id in self.private_roots:
            raise ChannelPrivateError(request=req)
        assert req.peer is self.group
        if req.msg_id in self.reply_pages:
            return NS(messages=self.reply_pages[req.msg_id])
        rows = [m for m in self.msgs.values() if m.reply_to and
                (m.reply_to.reply_to_top_id or m.reply_to.reply_to_msg_id) == req.msg_id
                and (not req.offset_id or m.id < req.offset_id)]
        page = sorted(rows, key=lambda m: m.id, reverse=True)[:min(req.limit, self.page_cap or req.limit)]
        return NS(messages=[m for m in page if req.min_id < m.id < (req.max_id or 2**31)])

    async def get_messages(self, group, ids):
        raise AssertionError("comment must not use direct group lookup")

    async def iter_messages(self, source, *, limit, reverse=False, min_id=0, max_id=0):
        assert source is self.src
        self.windows.append((limit, reverse, min_id, max_id))
        for msg in sorted(self.posts.values(), key=lambda x: x.id, reverse=not reverse):
            if msg.id > min_id and (not max_id or msg.id < max_id) and limit > 0:
                yield msg
                limit -= 1


def source_row(**kw):
    return {"target": "@channel", "peer_id": SOURCE, "enabled": True, "mode": "realtime",
            "include_comments": True, "comments_epoch": "first", "comments_since": T+6,
            "types": "photo,video,animation", "minutes": 5, "direction": "oldest", **kw}


@pytest.fixture
def local_history(monkeypatch, tmp_path):
    path = tmp_path / "ledger.sqlite"
    monkeypatch.setattr(cm, "DownloadHistory", lambda: DownloadHistory(path))
    ledger = DownloadHistory(path)
    yield ledger
    ledger.close()


def scan(server, row, account="default", **opts):
    lane = cm.monitor_rows([row])[1]
    return asyncio.run(cm.scan_comments(server, item=lane, bind=lambda *_: None,
        types=set(row["types"].split(",")), account_id=account, **opts))


def pending(db, account="default", epoch="first", limit=100, types="photo,video,animation"):
    route = cm.route_key({"comments_epoch": epoch, "types": types}, account, SOURCE)
    return [item.message_id for item in db.pending_for_peer(
        GROUP, account_id=account, comment_route=route, limit=limit)]


def drain(server, row, **kwargs):
    results = []
    for _ in range(25):
        stats = scan(server, row, **kwargs)
        results.append(stats)
        if not stats.more_pending:
            return results
    raise AssertionError("scan did not finish")


@pytest.mark.parametrize(("types", "expected"), [
    ("photo", [6]), ("video", [7]), ("animation", [8]),
    ("photo,video,animation", [8, 7, 6]),
])
def test_full_history_without_group_membership(local_history, types, expected):
    server = Server()
    results = drain(server, source_row(types=types))
    assert sum(r.queued for r in results) == len(expected)
    assert pending(local_history, types=types) == expected
    assert any(isinstance(r, GetRepliesRequest) and r.msg_id == 2 for r in server.calls)
    assert local_history.scan_state(SOURCE)[:3] == local_history.scan_state(GROUP)[:3] == (0, 0, 0)


def test_short_pages_restart_and_late_reply_on_old_post(local_history, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(cm.time, "time", lambda: clock[0])
    server, row = Server(), source_row()
    server.page_cap = 2
    assert scan(server, row, match_limit=1).more_pending
    drain(server, row, match_limit=3)
    assert pending(local_history) == [8, 7, 6]
    server.msgs[20] = message(20, reply=2)
    assert not scan(server, row).queued
    clock[0] += 301
    assert sum(r.queued for r in drain(server, row)) == 1
    assert pending(local_history) == [8, 7, 6, 20]


def test_private_thread_does_not_block_other_posts_or_move_floor(local_history, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(cm.time, "time", lambda: clock[0])
    server, row = Server(), source_row()
    server.posts[889] = message(889, peer=SOURCE)
    server.msgs[30] = message(30, reply=3)
    server.private_roots.add(2)
    drain(server, row)
    assert pending(local_history) == [30]
    server.private_roots.clear()
    clock[0] += 301
    drain(server, row)
    assert pending(local_history) == [30, 8, 7, 6]


@pytest.mark.parametrize("failure", ["missing_group", "multiple_roots", "invalid_page"])
def test_invalid_thread_preserves_checkpoint_and_allows_other_posts(local_history, monkeypatch, failure):
    clock = [0]
    monkeypatch.setattr(cm.time, "time", lambda: clock[0])
    server, row = Server(), source_row()
    assert scan(server, row, match_limit=1).more_pending
    assert pending(local_history) == [8]
    lane = cm.monitor_rows([row])[1]
    lane["source_peer"] = SOURCE
    state = f"{cm.route_key(lane, 'default', SOURCE)}/group/{GROUP}"
    checkpoint = local_history.due_comment_thread(state, clock[0])
    assert checkpoint == (888, 0, 8, 8)

    server.posts[889] = message(889, peer=SOURCE)
    server.msgs[30] = message(30, reply=3)
    if failure == "missing_group":
        server.discussions[888] = NS(messages=[server.msgs[2]], chats=[server.src])
    elif failure == "multiple_roots":
        duplicate = message(4, forward=SOURCE, post=888, kind=None)
        server.discussions[888] = NS(messages=[server.msgs[2], duplicate], chats=[server.group])
    else:
        # The server repeated the prior page boundary instead of moving backwards.
        server.reply_pages[2] = [server.msgs[8]]

    assert scan(server, row, match_limit=1).more_pending
    assert local_history.due_comment_thread(state, clock[0]) == (889, 0, 0, 0)
    assert sum(r.queued for r in drain(server, row, match_limit=1)) == 1
    assert pending(local_history) == [8, 30]
    assert local_history.due_comment_thread(state, clock[0]) is None
    assert local_history.due_comment_thread(state, clock[0] + 300) == checkpoint

    if failure != "invalid_page":
        attempts = len(server.calls)
        with pytest.raises(cm._InvalidCommentThread):
            asyncio.run(cm.transfer_comment(server, local_history, lane, "default", GROUP, 8))
        assert not any(isinstance(r, GetRepliesRequest) for r in server.calls[attempts:])

    server.discussions.clear()
    server.reply_pages.clear()
    clock[0] += 301
    assert sum(r.queued for r in drain(server, row, match_limit=1)) == 2
    assert pending(local_history) == [8, 30, 7, 6]
    source, reply = asyncio.run(cm.transfer_comment(server, local_history, lane, "default", GROUP, 8))
    assert source is server.src and reply is server.msgs[8]


def test_transient_error_and_pause_do_not_drop_work(local_history):
    server, row = Server(), source_row()
    server.fail = FloodWaitError(request=None, capture=42)
    with pytest.raises(FloodWaitError):
        scan(server, row)
    assert not pending(local_history)
    assert scan(server, row, should_pause=lambda: True).scan_paused
    server.fail = ValueError("unrelated lookup error")
    with pytest.raises(ValueError, match="unrelated lookup error"):
        scan(server, row)
    server.fail = None
    assert sum(r.queued for r in drain(server, row)) == 3


def test_dedup_and_route_filter_for_accounts(local_history):
    db = local_history
    noise = [PendingMedia(GROUP, i, "@discussion", "Discussion", "photo", str(i)) for i in range(30, 60)]
    db.enqueue_media(noise + [PendingMedia(GROUP, 6, "@discussion", "Discussion", "photo", "6")])
    server, row = Server(), source_row()
    assert sum(r.queued for r in drain(server, row)) == 2
    assert not sum(r.queued for r in drain(server, row, account="other"))
    assert pending(db, "other", limit=1) == [6] and pending(db, limit=1) == [6]
    assert not pending(db, "third") and not pending(db, epoch="again")
    token = db.try_claim("default", GROUP, 6)
    assert token and not db.try_claim("other", GROUP, 6)
    assert db.mark_claim_saved("default", GROUP, 6, "photo", "file.jpg", token=token)
    assert pending(db, "other") == [8, 7]
    assert not db._connection.execute("SELECT 1 FROM comment_routes WHERE message_id=6").fetchone()


def test_saved_ui_switch_is_additive_per_enrollment(tmp_path):
    from tgdl import gui
    from tests.test_monitor_types_ui import app_with_channels, Var
    row = source_row(mode="scheduled", types="photo")
    for key in ("include_comments", "comments_epoch", "comments_since"):
        row.pop(key)
    app = app_with_channels([row])
    app.monitor_comments = Var(False)
    app._account_registry = gui.AccountRegistry(tmp_path)
    path = app._account_registry.monitor_path("default")
    monitor.save_channels(app._monitored, path)
    app._monitor_selection_changed()
    assert not app.monitor_comments.get()
    app.monitor_comments.set(True)
    app._monitor_update()
    original, comments = cm.monitor_rows(monitor.load_channels(path))
    assert original["target"] == "@channel" and comments["target"] != original["target"]
    assert original["types"] == comments["types"] == "photo"
    assert comments["expected_source"] == SOURCE and comments["peer_id"] is None
    app.monitor_comments.set(False)
    app._monitor_update()
    off, = cm.monitor_rows(monitor.load_channels(path))
    assert "include_comments" not in off and off["enabled"]
    app.monitor_comments.set(True)
    app._monitor_update()
    assert cm.monitor_rows(monitor.load_channels(path))[1]["target"] != comments["target"]
    live = source_row()
    lanes = cm.monitor_rows([live])
    assert lanes[0] is live
    assert monitor.next_due_channel(lanes, {}, 0, 0) == lanes[1]
    assert not monitor.next_due_channel(cm.monitor_rows([source_row(enabled=False)]), {}, 0, 0)


@pytest.mark.parametrize("with_tdln", [False, True])
@pytest.mark.parametrize("group_realtime", [False, True])
def test_primary_dispatch_additive_same_numeric_id_and_no_unrouted_files(tmp_path, monkeypatch, with_tdln, group_realtime):
    from tests.test_monitor_worker import create_app
    from tgdl import downloader, gui
    from pathlib import Path

    app, dbpath = create_app(tmp_path, monkeypatch)
    server, row = Server(), source_row(mode="scheduled", types="photo")
    async def session(_settings):
        return ((11, 22), "primary") if with_tdln else None

    monkeypatch.setattr(gui, "session_key", session)
    primary = message(6, peer=SOURCE)
    app.client = server
    app._monitored = [row]
    if group_realtime:
        from tgdl.slots import SlotCoordinator, make_plan
        app._slots = SlotCoordinator()
        app._slots.configure(make_plan([("default", 2, [row]), ("observer", 1, [
            {"target": "@discussion", "peer_id": GROUP, "mode": "realtime"}])]))
    lane = cm.monitor_rows([row])[1]
    app._comment_bindings = {lane["target"]: (SOURCE, GROUP)}
    monkeypatch.setattr(cm, "DownloadHistory", lambda: DownloadHistory(dbpath))
    monkeypatch.setattr(downloader, "Message", Message)
    monkeypatch.setattr(downloader, "classify_message", lambda m: "photo" if m.photo or
                        isinstance(m.media, MessageMediaPhoto) else None)
    async def resolve(client, target):
        assert target == row["target"]
        return server.src
    monkeypatch.setattr(gui, "resolve_channel", resolve)
    group_read = server.get_messages
    async def get(entity, ids):
        return primary if entity is server.src else await group_read(entity, ids)
    server.get_messages = get
    assert sum(r.queued for r in drain(server, row)) == 1
    db = DownloadHistory(dbpath)
    try:
        db.enqueue_media([PendingMedia(SOURCE, 6, row["target"], "Source", "photo", "6"),
                          PendingMedia(GROUP, 9, "@discussion", "Group", "photo", "9")])
        seen = []
        async def download(_client, msg, folder, base, stats, *, history, peer_id, **kw):
            seen.append((peer_id, msg.id))
            if peer_id == GROUP:
                assert "scheduled_tdln_settings" not in kw and callable(kw["refresh_message"])
                assert kw["progress_source"] == "Broadcast（评论）"
                assert folder.parent.name == str(GROUP) and folder.parent.parent.name == "评论"
            else:
                assert ("scheduled_tdln_settings" in kw) == with_tdln and "refresh_message" not in kw
                assert "progress_source" not in kw and "评论" not in folder.parts
            assert history.mark_claim_saved(kw["account_id"], peer_id, msg.id, "photo", Path(base),
                                           token=kw["claim_token"])
            kw["on_claim_committed"]()
            if len(seen) == 2:
                app._monitor_download_stop.set()
            return Path(base)
        monkeypatch.setattr(downloader, "_download_with_retry", download)
        asyncio.run(asyncio.wait_for(app._monitor_download_worker(2, 0, 1), 5))
        assert sorted(seen) == [(SOURCE, 6), (GROUP, 6)]
        assert db.pending_count() == 1
    finally:
        db.close()


@pytest.mark.parametrize("with_tdln", [False, True])
@pytest.mark.parametrize("group_realtime", [False, True])
def test_secondary_uses_ordinary_slot_and_current_account_group(tmp_path, monkeypatch, with_tdln, group_realtime):
    from pathlib import Path
    from tests.test_multi_runtime import create_runtime
    from tgdl import multi_runtime
    from tgdl.accounts import AccountRegistry
    from tgdl.config import update_env
    from tgdl.slots import make_plan

    registry = AccountRegistry(tmp_path)
    runtime = create_runtime(registry, "other", "@channel", True)
    row = source_row(types="photo", realtime_epoch="live")
    monitor.save_channels([row], registry.monitor_path("other"))
    async def session(_settings):
        return ((11, 22), "secondary") if with_tdln else None

    monkeypatch.setattr(multi_runtime, "session_key", session)
    server = runtime.client = Server()
    path = registry.root / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(cm, "DownloadHistory", lambda: DownloadHistory(path))
    seen = []
    async def download(client, msg, folder, base, stats, *, history, peer_id, **kw):
        assert client is server and kw["account_id"] == "other"
        assert kw["progress_source"] == "Broadcast（评论）"
        assert "scheduled_tdln_settings" not in kw and callable(kw["refresh_message"])
        seen.append((peer_id, msg.id))
        assert history.mark_claim_saved("other", peer_id, msg.id, "photo", Path(base),
                                       token=kw["claim_token"])
        kw["on_claim_committed"]()
        return Path(base)
    monkeypatch.setattr(multi_runtime, "_download_with_retry", download)
    settings = NS(download_dir=tmp_path, temp_download_dir=None, media_speed_kib=0,
                  media_concurrency=2, media_retries=0, chunk_concurrency=1)
    update_env({"media_concurrency": "2"}, registry.env_path("other"))
    async def run():
        observers = [("observer", 1, [{"target": "@discussion", "peer_id": GROUP,
                                       "mode": "realtime"}])] if group_realtime else []
        runtime._slots.configure(make_plan([("other", 1, [row]), *observers]))
        scan_task = asyncio.create_task(runtime._scan_loop())
        worker = asyncio.create_task(runtime._download_loop(settings))
        try:
            await asyncio.sleep(.15)
            assert not server.windows and not seen
            runtime._slots.configure(make_plan([("other", 2, [row]), *observers]))
            async def wait():
                while not seen:
                    await asyncio.sleep(.02)
            await asyncio.wait_for(wait(), 5)
        finally:
            runtime.stop()
            await asyncio.wait_for(asyncio.gather(scan_task, worker), 4)
    asyncio.run(run())
    assert seen == [(GROUP, 6)]


def test_reopen_older_queued_comment_after_newer_reply_arrives(local_history):
    server, row = Server(), source_row()
    drain(server, row)
    assert 6 in pending(local_history)
    lane = cm.monitor_rows([row])[1]
    lane["source_peer"] = SOURCE
    server.msgs[30] = message(30, reply=2)

    def reopen():
        return asyncio.run(cm.transfer_comment(server, local_history, lane, "default", GROUP, 6))[1]

    assert reopen() is server.msgs[6]
    del server.msgs[6]
    assert reopen() is None  # Neither the older nor the newer neighbor can substitute.


def test_link_change_fails_closed_before_transfer(local_history):
    server, row = Server(), source_row()
    drain(server, row)
    lane = cm.monitor_rows([row])[1]
    lane["source_peer"] = SOURCE
    assert asyncio.run(cm.transfer_comment(server, local_history, lane, "default", GROUP, 6))[1].id == 6
    server.link = None
    with pytest.raises(ValueError, match="没有关联"):
        asyncio.run(cm.transfer_comment(server, local_history, lane, "default", GROUP, 6))


def test_comment_reference_refresh_only_retries_same_media(monkeypatch, tmp_path):
    from tgdl import downloader
    from telethon.errors import FileReferenceExpiredError

    original = message(7, kind="video")
    refreshed = message(7, kind="video")
    refreshed.media.document.file_reference = b"fresh"
    calls = []

    async def attempt(_client, msg, *_args, **_kwargs):
        calls.append(msg.media.document.file_reference)
        if len(calls) == 1:
            raise FileReferenceExpiredError(request=None)
        return tmp_path / "verified.mp4"

    monkeypatch.setattr(downloader, "_download_one", attempt)

    async def run(updated):
        async def refresh():
            return updated
        stats = downloader.DownloadStats()
        result = await downloader._download_with_retry(
            None, original, tmp_path, "file", stats,
            skip_existing=True, retries=0, refresh_message=refresh,
        )
        return result, stats.failed

    assert asyncio.run(run(refreshed)) == (tmp_path / "verified.mp4", 0)
    assert calls == [b"", b"fresh"]
    calls.clear()
    refreshed.media.document.id = original.media.document.id + 1
    assert asyncio.run(run(refreshed)) == (None, 1)
    assert calls == [b""]


def test_comment_progress_source_uses_bound_source_not_shared_group_row():
    lane = cm.monitor_rows([source_row(name="旧频道名称")])[1]
    assert cm.progress_source(NS(title="示例频道【严】选"), lane) == "示例频道【严】选（评论）"
    assert cm.progress_source(NS(title=" "), lane) == "旧频道名称（评论）"
    assert cm.progress_source(NS(), cm.monitor_rows([source_row()])[1]) is None


@pytest.mark.parametrize("source", ["示例频道【严】选（评论）", None])
@pytest.mark.parametrize("before_transfer", [True, False])
def test_progress_preserves_keys_bytes_rates_and_failure_label(monkeypatch, tmp_path, source, before_transfer):
    from tgdl import downloader

    base = "20260402_100"
    key = f"{GROUP}:100:{base}"
    folder = tmp_path / "原频道" / "评论" / str(GROUP) / "videos"
    events = []
    async def one(_client, _msg, dest_dir, filename, **kw):
        assert (dest_dir, filename, kw["peer_id"]) == (folder, base, GROUP)
        if not before_transfer:
            kw["on_progress"](key, f"{GROUP} / {base}", 7, 90, "下载中", 28.5)
        raise OSError("offline simulated failure")

    monkeypatch.setattr(downloader, "_download_one", one)
    asyncio.run(downloader._download_with_retry(
        None, message(100), folder, base, downloader.DownloadStats(), retries=0,
        skip_existing=True, peer_id=GROUP, on_progress=lambda *args: events.append(args),
        progress_source=source,
    ))
    label = f"{source or GROUP} / {base}"
    assert events == ([(key, label, 0, 0, "失败")] if before_transfer else [
        (key, label, 7, 90, "下载中", 28.5), (key, label, 7, 90, "失败"),
    ])


def test_comment_flood_wait_is_not_shortened():
    assert cm.scan_retry_delay(FloodWaitError(request=None, capture=900)) == 900


def test_private_or_protected_reply_is_not_dispatched(local_history):
    server, row = Server(), source_row()
    drain(server, row)
    lane = cm.monitor_rows([row])[1]
    lane["source_peer"] = SOURCE

    def load():
        return asyncio.run(cm.transfer_comment(server, local_history, lane, "default", GROUP, 6))[1]

    server.private_roots.add(2)
    assert load() is None
    server.private_roots.clear()
    server.msgs[6].noforwards = True
    assert load() is None


def test_comment_provenance_survives_restart_then_direct_observation(local_history):
    from contextlib import closing
    from telethon import utils

    server, row = Server(), source_row()
    drain(server, row)
    with closing(DownloadHistory(local_history.path)) as db:
        target = str(utils.get_peer_id(server.group))
        assert not db.pending_for_peer(GROUP, account_id="default")
        assert not db.pending_for_target(target, account_id="other")
        assert pending(db) == [8, 7, 6]
        db.start_realtime("other", GROUP, "test", 1, promote_before=8, kinds=frozenset({"photo", "video"}))
        assert not db.pending_for_peer(GROUP, account_id="other", realtime=True)

        # The same message is observed through independent group scan and push routes.
        direct = PendingMedia(GROUP, 6, "@group", "Discussion", "photo", "direct")
        db.commit_scan_batch(GROUP, [direct], completed=6, upper=0, cursor=0,
                             direction="oldest", media_types="photo")
        assert db.pending_for_target("@group", account_id="other") == [direct]
        db.commit_realtime("other", GROUP, "test", 7, [
            PendingMedia(GROUP, 7, "@group", "Discussion", "video", "7"),
        ])
        assert [j.message_id for j in db.pending_for_peer(GROUP, account_id="other", realtime=True)] == [7]
        assert pending(db) == [8, 7, 6]
        # An explicit authorized link and automatic monitoring share just one claim.
        token = db.try_claim("other", GROUP, 6, manual_link=True)
        assert token and not db.try_claim("default", GROUP, 6)
        assert db.mark_claim_saved("other", GROUP, 6, "photo", "linked.jpg", token=token)
        assert 6 not in pending(db) and not db.pending_for_target("@group", account_id="default",
                                                                 kinds={"photo"})


def test_comment_provenance_migrates_existing_queue(tmp_path):
    import sqlite3
    from contextlib import closing

    path = tmp_path / "old.sqlite"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE pending_media(peer_id INTEGER, message_id INTEGER, target TEXT, title TEXT,
                kind TEXT, base TEXT, PRIMARY KEY(peer_id,message_id));
            CREATE TABLE comment_routes(peer_id INTEGER,message_id INTEGER,route TEXT,post_id INTEGER,
                PRIMARY KEY(peer_id,message_id,route));
            INSERT INTO pending_media VALUES(222,6,'@group','S','photo','6'),(222,10,'@group','D','video','10');
            INSERT INTO comment_routes VALUES(222,6,'existing',888);
        """)
    with closing(DownloadHistory(path)) as db:
        assert [j.message_id for j in db.pending_for_peer(GROUP, account_id="other")] == [10]
        assert [j.message_id for j in db.pending_for_peer(GROUP, account_id="default",
                                                          comment_route="existing")] == [6]
        assert db.pending_count() == 2


def test_comments_never_take_tdln_turn_when_same_key_has_two_routes():
    from tgdl.slots import SlotCoordinator, make_plan
    from tgdl.tdln_turns import TdlnChannelTurns
    session = ((11, 22), "test")
    slots = SlotCoordinator()
    slots.configure(make_plan([("other", 2, []), ("default", 2, [])]))
    assert slots.acquire("other", 2, file_key=(999, 2), scheduled_monitor=True,
                         tdln_session=session, tdln_group=object())
    job = PendingMedia(GROUP, 6, "@group", "Discussion", "photo", "6")
    direct = {"target": "@group"}
    comment = {"comment_parent": "@source"}
    history = NS(is_media_alternate=lambda *_: False)
    for first, second in [(comment, direct), (direct, comment)]:
        assert TdlnChannelTurns().candidates(
            [(first, [job]), (second, [job])], slots, object(), session, history, set(),
        ) == [(comment, job)]


@pytest.mark.parametrize("component", ["评论", "222", "photos"])
def test_comment_path_refuses_windows_reparse_at_each_level(tmp_path, monkeypatch, component):
    import stat
    from pathlib import Path
    from tgdl.downloader import comment_download_folder
    from tgdl.errors import TGDLInputError

    path = tmp_path / "评论" / "222" / "photos"
    path.mkdir(parents=True)
    assert asyncio.run(comment_download_folder(tmp_path, GROUP, "photos")) == path
    junction = next(p for p in (path, *path.parents) if p.name == component)
    original = Path.lstat
    monkeypatch.setattr(Path, "lstat", lambda p: (
        NS(st_mode=stat.S_IFDIR, st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
        if p == junction else original(p)
    ))
    with pytest.raises(TGDLInputError, match="目录联接"):
        asyncio.run(comment_download_folder(tmp_path, GROUP, "photos"))


def test_foreign_thread_reply_is_neither_queued_nor_refreshed(local_history):
    from tgdl.errors import TGDLInputError
    server, row = Server(), source_row()
    server.reply_pages[2] = [message(6, reply=3)]
    drain(server, row)
    assert pending(local_history) == []

    server.reply_pages.clear()
    valid = PendingMedia(GROUP, 6, "@group", "Source", "photo", "6")
    lane = cm.monitor_rows([row])[1]
    lane["source_peer"] = SOURCE
    route = cm.route_key(lane, "default", SOURCE)
    local_history.commit_comment_page(route, 888, [valid], state="test", completed=6, upper=0, offset=0, due=0)
    server.reply_pages[2] = [message(6, reply=3)]
    with pytest.raises(TGDLInputError, match="原帖"):
        asyncio.run(cm.transfer_comment(server, local_history, lane, "default", GROUP, 6))

@pytest.mark.parametrize("cancel", [False, True], ids=["resume", "cancel"])
def test_locked_comment_db_does_not_stall_other_tasks_or_leak(tmp_path, monkeypatch, cancel):
    db = tmp_path / "history.sqlite3"
    DownloadHistory(db).close()
    server = Server()
    lane = cm.monitor_rows([source_row(types="photo")])[1]

    async def run():
        loop = asyncio.get_running_loop()
        owner = threading.get_ident()
        entered, closed = asyncio.Event(), []
        with sqlite3.connect(db) as blocker:
            blocker.execute("BEGIN IMMEDIATE")

            class History(DownloadHistory):
                def __init__(self):
                    assert threading.get_ident() != owner
                    loop.call_soon_threadsafe(entered.set)
                    super().__init__(db)  # Wait for the real competing SQLite writer.

                def close(self):
                    assert threading.get_ident() != owner
                    super().close()
                    closed.append(True)

            monkeypatch.setattr(cm, "DownloadHistory", History)
            scan_task = asyncio.create_task(cm.scan_comments(
                server, item=lane, bind=lambda *_: None, types={"photo"}))
            try:
                # This coroutine (like another download) still runs while SQLite is busy.
                await asyncio.wait_for(entered.wait(), 2)
                assert not scan_task.done()
                if cancel:
                    scan_task.cancel()
                    await asyncio.sleep(0)
            finally:
                blocker.rollback()
            if cancel:
                with pytest.raises(asyncio.CancelledError):
                    await scan_task
                assert not server.windows  # No discovery after cancelling during open.
            else:
                assert (await scan_task).queued == 1
            assert closed == [True]

    asyncio.run(run())


def test_comment_history_operations_do_not_run_on_shared_loop(tmp_path, monkeypatch):
    db = tmp_path / "history.sqlite3"
    owner = threading.get_ident()
    methods = {"comment_discovery", "register_comment_posts", "due_comment_thread",
               "contains", "commit_comment_page", "comment_parent_post", "close"}
    seen = set()

    class History(DownloadHistory):
        def __getattribute__(self, name):
            value = super().__getattribute__(name)
            if name not in methods:
                return value

            def checked(*args, **kwargs):
                assert threading.get_ident() != owner, name
                seen.add(name)
                return value(*args, **kwargs)
            return checked

    server, row = Server(), source_row(types="photo")
    monkeypatch.setattr(cm, "DownloadHistory", lambda: History(db))
    assert scan(server, row).queued == 1
    lane = cm.monitor_rows([row])[1]
    lane["source_peer"] = SOURCE
    history = History(db)
    try:
        assert asyncio.run(cm.transfer_comment(server, history, lane, "default", GROUP, 6))[1].id == 6
    finally:
        DownloadHistory.close(history)
    assert methods <= seen

def test_comment_uses_only_ordinary_capacity_with_realtime_discussion_group():
    from tgdl.slots import SlotCoordinator, make_plan

    slots = SlotCoordinator()
    group = {"target": "@discussion", "mode": "realtime", "peer_id": GROUP}
    key = GROUP, 6
    slots.configure(make_plan([("account", 1, [group])]))
    def ordinary(**kwargs):
        return slots.acquire("account", 2, file_key=key, scheduled_monitor=True, **kwargs)
    assert ordinary(scheduled_comment=True) is None  # Never take the live reservation.
    slots.configure(make_plan([("account", 2, [group])]))
    assert ordinary() is None  # Direct group admission is still reserved.
    for other in ({"tdln_session": (None, "wrong")}, {"tdln_group": object()},
                  {"realtime_item": group}, {"borrow": True}, {"extra": True},
                  {"peer_id": GROUP}):
        assert ordinary(scheduled_comment=True, **other) is None
    assert slots.acquire("account", 2, file_key=key, scheduled_comment=True) is None
    assert slots.acquire("account", 2, scheduled_monitor=True, scheduled_comment=True) is None
    token = ordinary(scheduled_comment=True)
    assert token and slots.suspend_scheduled(token)
    assert slots.acquire("account", 2, GROUP, file_key=key, realtime_item=group) is None
    resumed = ordinary()
    assert resumed and slots.suspend_scheduled(resumed)
    drained = slots.resume_for_stop("account", 2, key)
    assert drained
    # An unrelated push still gets its own reservation while the comment drains.
    push = slots.acquire("account", 2, GROUP, file_key=(GROUP, 7), realtime_item=group)
    assert push
    slots.release(drained)
    slots.release(push)


def test_preview_only_comment_page_advances_then_new_attachment_is_discovered(local_history, monkeypatch):
    from threading import Event
    from telethon.tl.types import MessageMediaWebPage, WebPage
    from tgdl import preview_policy
    monkeypatch.setattr(preview_policy, "_ENABLED", Event())
    preview_policy._publish(True)
    clock = [1000]
    monkeypatch.setattr(cm.time, "time", lambda: clock[0])
    server = Server()
    media = server.msgs[7].media
    server.msgs[7].media = MessageMediaWebPage(WebPage(1, "https://example.org", "example.org", 1,
                                                       document=media.document))
    row = source_row(types="video")
    assert not sum(r.queued for r in drain(server, row))
    assert pending(local_history, types="video") == []
    # Turning off is not a rewind; an already-scanned comment can be fetched explicitly.
    clock[0] += 301
    server.msgs[12] = message(12, reply=2, kind="video", forward=777)
    assert sum(r.queued for r in drain(server, row)) == 1
    assert pending(local_history, types="video") == [12]


def numbered_posts(server, *posts):
    """Create arbitrary sparse original IDs and one verifiable reply per post."""
    ids = {}
    for post in posts:
        root = len(server.roots) * 10 + 40  # Separate discussion ID space.
        reply = root + 1
        server.roots[post] = root
        server.posts[post] = message(post, peer=SOURCE)
        server.msgs[root] = message(root, forward=SOURCE, post=post, kind=None)
        server.msgs[reply] = message(reply, reply=root)
        server.discussions[post] = NS(messages=[server.msgs[root]], chats=[server.group])
        ids[post] = reply
    return ids


@pytest.mark.parametrize(("direction", "first"), [("newest", 599), ("oldest", 13)])
def test_comment_lane_follows_original_order(local_history, direction, first):
    server = Server()
    server.posts.clear()
    ids = numbered_posts(server, 13, 297, 599)
    row = source_row(direction=direction, types="photo")
    lane = cm.monitor_rows([row])[1]
    assert (lane["mode"], lane["direction"]) == ("scheduled", direction)
    stats = scan(server, row, slice_size=2)
    assert stats.queued == 1 and stats.more_pending
    assert pending(local_history, types="photo") == [ids[first]]
    assert [req.msg_id for req in server.calls if isinstance(req, GetDiscussionMessageRequest)] == [first]
    assert server.windows == [(2, direction == "oldest", 0, 0)]
    drain(server, row, slice_size=2)
    assert set(pending(local_history, types="photo")) == set(ids.values())


def test_newest_migrates_old_db_without_losing_existing_thread_or_download(tmp_path, monkeypatch):
    from contextlib import closing

    path = tmp_path/"shipped.sqlite"
    server = Server()
    server.posts.clear()
    ids = numbered_posts(server, 10, 20, 75, 115, 200)
    row = source_row(direction="newest", types="photo")
    lane = cm.monitor_rows([row])[1]
    route = cm.route_key(lane, "default", SOURCE)
    state = f"{route}/group/{GROUP}"
    with closing(sqlite3.connect(path)) as old:
        old.executescript("""
            CREATE TABLE comment_discovery(route TEXT PRIMARY KEY, discovered INTEGER NOT NULL);
            CREATE TABLE comment_threads(route TEXT NOT NULL, post_id INTEGER NOT NULL,
                completed INTEGER NOT NULL DEFAULT 0, upper_id INTEGER NOT NULL DEFAULT 0,
                offset_id INTEGER NOT NULL DEFAULT 0, due REAL NOT NULL DEFAULT 0,
                PRIMARY KEY(route,post_id));
        """)
        old.execute("INSERT INTO comment_discovery VALUES (?,20)", (state,))
        old.execute("INSERT INTO comment_threads VALUES(?,10,205,0,0,3800)", (state,))
        old.execute("INSERT INTO comment_threads VALUES(?,20,0,0,0,0)", (state,))
        old.commit()
    monkeypatch.setattr(cm, "DownloadHistory", lambda: DownloadHistory(path))
    monkeypatch.setattr(cm.time, "time", lambda: 1000)
    with closing(DownloadHistory(path)) as db:
        db.mark_saved(GROUP, ids[10], "photo", tmp_path/"already.jpg")
        assert scan(server, row, slice_size=1).queued == 1
        assert pending(db, types="photo") == [ids[200]]
        assert server.windows[-1] == (1, False, 20, 0)
        current = db.comment_discovery(state)
        assert (current.discovered, current.historical_before, current.latest) == (20, 200, 200)
    # Reopen the persisted ledger and finish all incomplete history.
    drain(server, row, slice_size=1)
    with closing(DownloadHistory(path)) as db:
        assert set(pending(db, types="photo")) == set(ids.values()) - {ids[10]}
        assert db.contains(GROUP, ids[10])
        assert db.comment_discovery(state).discovered == 200
        assert db._connection.execute(
            "SELECT completed,upper_id,offset_id,due FROM comment_threads WHERE route=? AND post_id=10",
            (state,),
        ).fetchone() == (205, 0, 0, 3800)


def test_direction_change_during_two_gaps_finds_all_sparse_and_new_posts(local_history):
    server = Server()
    server.posts.clear()
    original = numbered_posts(server, 7, 48, 113, 480, 990)
    row = source_row(direction="newest", types="photo")
    lane = cm.monitor_rows([row])[1]
    state = f"{cm.route_key(lane, 'default', SOURCE)}/group/{GROUP}"
    assert scan(server, row, slice_size=1).queued
    # Page 990 is committed; the peer deletes it. The exclusive boundary is
    # still usable, and a wave arriving during this backlog stays separate.
    del server.posts[990]
    arrivals = numbered_posts(server, 1001, 1204, 1238)
    scan(server, row, slice_size=1)  # bounded historical page
    scan(server, row, slice_size=1)  # newer wave, newest post first
    assert server.windows[-1] == (1, False, 990, 0)
    current = local_history.comment_discovery(state)
    assert (current.historical_before, current.live_upper) == (480, 1238)
    # Switch direction with both windows still open, restart after every slice,
    # and switch back. Eventually every pending reply has a real source route.
    oldest = {**row, "direction": "oldest"}
    scan(server, oldest, slice_size=1)
    assert local_history.comment_discovery(state).discovered == 7
    scan(server, oldest, slice_size=1)
    assert server.windows[-1] == (1, True, 7, 480)
    current = local_history.comment_discovery(state)
    assert (current.discovered, current.latest, current.live_upper) == (48, 990, 1238)
    # Once the older gap is closed, switching to oldest-first also resumes
    # the still-open recent gap from its low edge, not from a reset cursor.
    while local_history.comment_discovery(state).historical_before:
        scan(server, oldest, slice_size=1)
    scan(server, oldest, slice_size=1)
    current = local_history.comment_discovery(state)
    assert (current.latest, current.live_upper) == (1001, 1238)
    drain(server, row, slice_size=2)
    assert set(pending(local_history, types="photo")) == set(original.values()) | set(arrivals.values())
    current = local_history.comment_discovery(state)
    assert (current.discovered, current.historical_before, current.live_upper) == (1238, 0, 0)


def test_newest_maximum_message_id_and_short_source_pages(local_history):
    server = Server()
    server.posts.clear()
    upper = cm.MAX_MESSAGE_ID
    ids = numbered_posts(server, 1, 2000, upper)
    iter_messages = server.iter_messages
    async def shortened(*args, **kwargs):
        # A server may return fewer results than the requested limit.
        async for msg in iter_messages(*args, **{**kwargs, "limit": 1}):
            yield msg
    server.iter_messages = shortened
    row = source_row(direction="newest", types="photo")
    drain(server, row)
    assert set(pending(local_history, types="photo")) == set(ids.values())
    assert not any(low == upper or before > upper for _, _, low, before in server.windows)
    assert not scan(server, {**row, "direction": "oldest"}).more_pending


def test_newest_fairness_with_continuous_posts_keeps_old_waiters_and_late_replies(local_history, monkeypatch):
    server = Server()
    server.posts.clear()
    clock = [1000]
    monkeypatch.setattr(cm.time, "time", lambda: clock[0])
    row = source_row(direction="newest", types="photo")
    initial = numbered_posts(server, 11, 12, 13, 14, 15)
    scan(server, row, slice_size=5)
    scan(server, row, slice_size=5)
    seen = [req.msg_id for req in server.calls if isinstance(req, GetDiscussionMessageRequest)]
    assert seen == [15, 14]
    # Drain the initial page, then introduce an old waiter and a late reply
    # while registering substantially more posts than one thread page per slice.
    drain(server, row, slice_size=5)
    clock[0] += 301
    old_waiter = numbered_posts(server, 25, 30)[25]
    server.msgs[2901] = message(2901, reply=server.roots[15])
    for step in range(28):
        numbered_posts(server, *range(100 + step * 5, 105 + step * 5))
        scan(server, row, slice_size=5)
        clock[0] += 1
    found = set(pending(local_history, types="photo"))
    assert old_waiter in found and 2901 in found
    assert found - set(initial.values()) - {old_waiter, 2901}  # New threads also get a turn.


def test_cancelled_discovery_page_does_not_move_either_frontier(local_history):
    server = Server()
    server.posts.clear()
    numbered_posts(server, 21, 30, 72, 100)
    row = source_row(direction="newest")
    lane = cm.monitor_rows([row])[1]
    state = f"{cm.route_key(lane, 'default', SOURCE)}/group/{GROUP}"
    stop = threading.Event()
    enumerated = server.iter_messages
    async def interrupted(*args, **kwargs):
        async for msg in enumerated(*args, **kwargs):
            stop.set()
            yield msg
    server.iter_messages = interrupted
    current = local_history.comment_discovery(state)
    assert scan(server, row, stop_event=stop).scan_paused
    assert local_history.comment_discovery(state) == current
    server.iter_messages = enumerated
    assert scan(server, row, slice_size=1).queued == 1
    assert local_history.comment_discovery(state).latest == 100



def test_newest_peeks_above_large_frozen_wave_without_skipping_it(local_history):
    server = Server()
    server.posts.clear()
    numbered_posts(server, 10)
    row = source_row(direction="newest", types="photo")
    lane = cm.monitor_rows([row])[1]
    state = f"{cm.route_key(lane, 'default', SOURCE)}/group/{GROUP}"
    scan(server, row, slice_size=1)  # Establish initial bound.
    after = numbered_posts(server, *range(1000, 1060))
    for _ in range(3):
        scan(server, row, slice_size=1)
    live = local_history.comment_discovery(state)
    assert live.live_upper == 1059 and live.live_before > live.latest + 1
    # While in oldest mode and working on this multi-page wave, brand-new posts
    # may arrive above the frozen upper bound. Newest mode should surface them
    # again promptly, rather than when the old wave is completely exhausted.
    oldest = {**row, "direction": "oldest"}
    scan(server, oldest, slice_size=1)
    final = numbered_posts(server, 1400, 2000)
    assert final[2000] not in pending(local_history, types="photo")
    for _ in range(4):
        scan(server, row, slice_size=1)
        if final[2000] in pending(local_history, types="photo"):
            break
    else:
        pytest.fail("newest head was not scanned while processing the older wave")
    current = local_history.comment_discovery(state)
    assert current.live_upper == 1059  # Peek is not evidence of contiguous coverage.
    assert current.discovered < 1059
    for _ in range(180):
        if not scan(server, row, slice_size=20).more_pending:
            break
    else:
        pytest.fail("bounded head peeks prevented finishing normal waves")
    found = set(pending(local_history, types="photo", limit=200))
    assert found >= set(after.values()) | set(final.values())
    assert local_history.comment_discovery(state).discovered == 2000
