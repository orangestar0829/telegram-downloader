"""Telegram objects + real SQLite, with no network or logged-in Telegram session."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace as NS

import pytest
from telethon.errors import FloodWaitError
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import GetDiscussionMessageRequest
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
            3: message(3, forward=SOURCE, post=888),  # manually forwarded copy of post
            4: message(4, forward=777, post=888),  # a different channel, same post number
            5: message(5, reply=2),  # pre-enrollment
            6: message(6, reply=2),  # same second as enrollment
            7: message(7, reply=6, top=2, kind="video"),
            8: message(8, reply=6, top=2, kind="animation"),
            9: message(9),
            10: message(10, reply=3),
            11: message(11, reply=4),
            12: message(12, reply=2, reply_peer=777),
            13: message(13, reply=9),
        }
        self.calls = []
        self.windows = []
        self.canonical = self.msgs[2]
        self.fail = None

    async def get_entity(self, target):
        assert isinstance(target, PeerChannel) and target.channel_id in (SOURCE, GROUP)
        return self.src if target.channel_id == SOURCE else self.group

    async def __call__(self, req):
        self.calls.append(req)
        if isinstance(req, GetFullChannelRequest):
            return NS(full_chat=NS(linked_chat_id=self.link), chats=[self.src, self.group])
        assert isinstance(req, GetDiscussionMessageRequest) and req.msg_id == 888
        if self.fail:
            raise self.fail
        return NS(messages=[self.msgs[8], self.canonical])

    async def get_messages(self, group, ids):
        assert group is self.group
        return self.msgs.get(ids)

    async def iter_messages(self, group, *, limit, reverse=False, min_id=0, max_id=2**31,
                            offset_date=None):
        assert group is self.group
        self.windows.append((limit, reverse, min_id, max_id, offset_date))
        rows = (m for m in self.msgs.values() if min_id < m.id < max_id
                and (not offset_date or m.date < offset_date))
        for msg in sorted(rows, key=lambda x: x.id, reverse=not reverse)[:limit]:
            yield msg


def source_row(**kw):
    return {"target": "@channel", "peer_id": SOURCE, "enabled": True, "mode": "realtime",
            "include_comments": True, "comments_epoch": "first", "comments_since": T+6,
            "types": "photo,video,animation", "minutes": 5, **kw}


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


def pending(db, account="default", epoch="first", limit=100):
    route = cm.route_key({"comments_epoch": epoch}, account, SOURCE)
    return [item.message_id for item in db.pending_for_peer(
        GROUP, account_id=account, comment_route=route, limit=limit)]


@pytest.mark.parametrize(("types", "expected"), [
    ("photo", [6]), ("video", [7]), ("animation", [8]), ("photo,video,animation", [6, 7, 8]),
])
def test_old_post_new_direct_and_nested_comments_only(local_history, types, expected):
    server, row = Server(), source_row(types=types)
    result = scan(server, row)
    assert result.queued == len(expected) and not result.more_pending
    assert pending(local_history) == expected
    assert [r.msg_id for r in server.calls if isinstance(r, GetDiscussionMessageRequest)].count(888) <= 2
    assert local_history.scan_state(SOURCE)[:3] == (0, 0, 0)
    assert local_history.scan_state(GROUP)[:3] == (0, 0, 0)
    assert scan(server, row).scanned_messages == 0
    server.msgs[20] = message(20, reply=2, kind=types.split(",")[0])
    assert scan(server, row).queued == 1


def test_no_mirror_ordinary_chat_or_cross_peer_root_and_restart(local_history):
    server, row = Server(), source_row()
    server.canonical = message(2, peer=999)  # same root number in wrong peer
    assert scan(server, row).queued == 0
    server.canonical = server.msgs[2]
    server.msgs[14] = message(14, reply=2)
    server.msgs[18] = message(18, reply=2)
    server.msgs[20] = message(20, reply=2)
    # Each call opens a new SQLite connection; quota and page boundary survive restart.
    assert scan(server, row, slice_size=2, match_limit=1).more_pending
    assert scan(server, row, slice_size=2, match_limit=1).more_pending
    assert not scan(server, row, slice_size=2, match_limit=1).more_pending
    assert pending(local_history) == [14, 18, 20]


def test_transient_error_pause_and_deleted_root_do_not_lose_valid_work(local_history):
    server, row = Server(), source_row()
    server.fail = FloodWaitError(request=None, capture=42)
    with pytest.raises(FloodWaitError):
        scan(server, row)
    assert not pending(local_history)
    assert local_history.scan_state(GROUP, account_id=cm.route_key(row, "default", SOURCE))[0] == 0
    server.fail = None
    assert scan(server, row, should_pause=lambda: True).scan_paused
    server.msgs[15] = message(15, reply=1)
    assert scan(server, row).queued == 3


def test_dedup_and_route_filter_before_limit_and_after_reenrollment(local_history):
    db = local_history
    noise = [PendingMedia(GROUP, i, "@discussion", "Discussion", "photo", str(i)) for i in range(30, 60)]
    db.enqueue_media(noise + [PendingMedia(GROUP, 6, "@discussion", "Discussion", "photo", "6")])
    server, row = Server(), source_row()
    assert scan(server, row).queued == 2  # #6 existed from independently monitoring the group
    assert scan(server, row, "other").queued == 0
    assert pending(db, "other", limit=1) == [6] and pending(db, limit=1) == [6]
    assert not pending(db, "third") and not pending(db, epoch="again")
    token = db.try_claim("default", GROUP, 6)
    assert token and not db.try_claim("other", GROUP, 6)
    assert db.mark_claim_saved("default", GROUP, 6, "photo", "file.jpg", token=token)
    assert pending(db, "other") == [7, 8]
    assert not db._connection.execute("SELECT 1 FROM comment_routes WHERE message_id=6").fetchone()
    assert not scan(server, source_row(comments_epoch="again", comments_since=T+100)).queued
    assert not pending(db, epoch="again")


def test_legacy_enrollment_starts_at_tail_and_no_private_group_join(local_history):
    server, row = Server(), source_row(comments_since=None)
    assert scan(server, row).queued == 0
    server.msgs[30] = message(30, reply=2)
    assert scan(server, row).queued == 1
    server.link = None
    with pytest.raises(ValueError, match="没有关联"):
        scan(server, row)
    assert all(isinstance(req, (GetFullChannelRequest, GetDiscussionMessageRequest)) for req in server.calls)


def test_saved_ui_switch_is_additive_per_enrollment(tmp_path, monkeypatch):
    from tgdl import gui
    from tests.test_monitor_types_ui import app_with_channels, Var
    row = source_row(mode="scheduled", types="photo")
    for key in ("include_comments", "comments_epoch", "comments_since"):
        row.pop(key)
    app = app_with_channels([row])
    app.monitor_comments = Var(False)
    path = tmp_path / "monitored.json"
    monkeypatch.setattr(gui, "save_channels", lambda items: monitor.save_channels(items, path))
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


def test_primary_dispatch_additive_same_numeric_id_and_no_unrouted_files(tmp_path, monkeypatch):
    from tests.test_monitor_worker import create_app
    from tgdl import downloader, gui
    from pathlib import Path

    app, dbpath = create_app(tmp_path, monkeypatch)
    server, row = Server(), source_row(mode="scheduled", types="photo")
    primary = message(6, peer=SOURCE)
    app.client = server
    app._monitored = [row]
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
    assert scan(server, row).queued == 1
    db = DownloadHistory(dbpath)
    try:
        db.enqueue_media([PendingMedia(SOURCE, 6, row["target"], "Source", "photo", "6"),
                          PendingMedia(GROUP, 9, "@discussion", "Group", "photo", "9")])
        seen = []
        async def download(_client, msg, folder, base, stats, *, history, peer_id, **kw):
            seen.append((peer_id, msg.id))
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


def test_secondary_uses_ordinary_slot_and_current_account_group(tmp_path, monkeypatch):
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
    server = runtime.client = Server()
    path = registry.root / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(cm, "DownloadHistory", lambda: DownloadHistory(path))
    seen = []
    async def download(client, msg, folder, base, stats, *, history, peer_id, **kw):
        assert client is server and kw["account_id"] == "other"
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
        runtime._slots.configure(make_plan([("other", 1, [row])]))
        scan_task = asyncio.create_task(runtime._scan_loop())
        worker = asyncio.create_task(runtime._download_loop(settings))
        try:
            await asyncio.sleep(.15)
            assert not server.windows and not seen
            runtime._slots.configure(make_plan([("other", 2, [row])]))
            async def wait():
                while not seen:
                    await asyncio.sleep(.02)
            await asyncio.wait_for(wait(), 5)
        finally:
            runtime.stop()
            await asyncio.wait_for(asyncio.gather(scan_task, worker), 4)
    asyncio.run(run())
    assert seen == [(GROUP, 6)]


def test_link_change_fails_closed_before_transfer(local_history):
    server, row = Server(), source_row()
    scan(server, row)
    lane = cm.monitor_rows([row])[1]
    lane["source_peer"] = SOURCE
    assert asyncio.run(cm.transfer_group(server, lane, GROUP)) is server.group
    server.link = None
    with pytest.raises(ValueError, match="没有关联"):
        asyncio.run(cm.transfer_group(server, lane, GROUP))
