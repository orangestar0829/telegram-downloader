"""No real Telegram client, user settings, session, account or media."""
import asyncio
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import threading

import pytest

from tests.bot_fixtures import DEMO, make
from telethon import types as tl

from tgdl import cache_budget, chunked, bot_queue as queue, temp_cleanup
from tgdl.config import Settings
from tgdl.bot_scan import BotError, Folder, Manifest, item_from_message
from tgdl.slots import SlotCoordinator, make_plan

_NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
_FOLDER = Folder(2, "../../unsafe-folder", 2, 3)
_HANDLE = "@fixture_queue_bot"


def _msg(mid, media_id=None, *, group=None, text="private-caption", bot=777, ext="mp4", size=4):
    doc = tl.Document(media_id or mid, 1, b"private-reference", _NOW, "video/mp4", size, 2,
                      [tl.DocumentAttributeFilename(f"../../unsafe-name.{ext}")])
    return tl.Message(mid, tl.PeerUser(bot), _NOW, text, grouped_id=group,
                      media=tl.MessageMediaDocument(document=doc))


@pytest.mark.parametrize("kind", ["known-ad", "keyword", "metadata", "edited"])
def test_queue_fails_closed_on_old_or_edited_manifest_entries(kind):
    original = _msg(8)
    if kind == "known-ad":
        original = _msg(8, text="【示例】赞助通知\n推广合集\n【赞助领取示例】")
    elif kind == "keyword":
        original = _msg(8, text="测试关键词")
    item = item_from_message(_FOLDER, original)
    current = original
    if kind == "metadata":
        current.paid_message_stars = 5
    elif kind == "edited":
        current = _msg(8, text="广告预告：解锁更多，请先验证。")
    with pytest.raises(BotError):
        queue._verify(current, 777, item, ("测试关键词", "赞助"))


class Session:
    def __init__(self, root):
        self.settings = Settings(42, "secret-hash", None, root / "output", media_retries=0)
        self.me = 123
        self.bot = tl.User(777, username=_HANDLE[1:], bot=True, first_name="示例测试bot")
        self.slots = SlotCoordinator()
        self.payload = b"data"
        self.fetches = []
        self.transfers = []
        self.messages = {}

    def ticket(self, *messages, account="a", select=None, **paths):
        self.messages = {m.id: m for m in messages}
        items = tuple(item_from_message(_FOLDER, m) for m in messages)
        return queue.prepare_download(
            Manifest(self.bot.id, items, 0, (_FOLDER,), len(items),
                     album_members=tuple(i for i in items if i.grouped_id is not None)),
            items if select is None else tuple(items[i] for i in select),
            account_id=account, user_id=self.me, bot_username=_HANDLE, keywords=("赞助",),
            output_dir=self.settings.download_dir, **paths,
        )

    async def get_me(self):
        return SimpleNamespace(id=self.me)

    async def get_entity(self, handle):
        assert handle == _HANDLE
        return self.bot

    async def get_messages(self, bot, *, ids):
        assert bot is self.bot
        self.fetches.append(ids)
        return [self.messages.get(mid) for mid in ids] if isinstance(ids, list) else self.messages.get(ids)

    async def download_media(self, media, *, file, progress_callback):
        assert self.slots.base_in_use(self.account) == 1
        self.transfers.append(media.document.id)
        Path(file).write_bytes(self.payload)
        progress_callback(len(self.payload), len(self.payload))
        return file

    def run(self, ticket, **kwargs):
        self.account = ticket.account_id
        return asyncio.run(queue.download_confirmed(
            self, self.settings, ticket, account_id=self.account, slots=self.slots, **kwargs,
        ))


@pytest.fixture
def session(tmp_path, monkeypatch):
    monkeypatch.setattr(queue, "data_dir", lambda: tmp_path / "state")
    monkeypatch.setattr(queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 4))
    return Session(tmp_path)


def test_explicit_subset_native_publish_and_restart_after_backup(session, tmp_path):
    ticket = session.ticket(_msg(8, 300), _msg(9, 400), select=[1])
    assert not list(tmp_path.iterdir()) and session.fetches == []
    assert session.run(ticket) == queue.DownloadReport(1, 0, 0, 0)
    assert session.fetches == [9] and session.transfers == [400]
    dest = session.settings.download_dir / "Bot/777/3-2/videos/video_400.mp4"
    assert dest.read_bytes() == b"data"
    dest.unlink()  # Backup removed a successfully published source file.
    relaunched = Session(tmp_path)
    assert relaunched.run(ticket) == queue.DownloadReport(0, 1, 0, 0)
    assert relaunched.run(relaunched.ticket(_msg(99, 400))) == queue.DownloadReport(0, 1, 0, 0)
    assert relaunched.fetches == relaunched.transfers == []
    db, = (tmp_path / "state/bots/history").glob("downloads-*.sqlite3")
    with closing(queue.sqlite3.connect(db)) as connection:
        assert connection.execute("""SELECT account_id, source_kind, source_id, peer_id, message_id,
            bot_media_id, saved_bytes, engine FROM download_completion_events""").fetchall() == [
                ("a", "bot", 777, 777, 9, 400, 4, "native_direct")]
    for secret in (b"private-reference", b"private-caption", b"unsafe-name", b"unsafe-folder", b"secret-hash"):
        assert secret not in db.read_bytes()


def test_no_auto_enqueue_and_identity_fence(session, tmp_path):
    ticket = session.ticket(_msg(8), _msg(9), select=[0])
    for forged in (replace(ticket, selected_items=ticket.manifest.items),
                   replace(ticket, keywords=("changed",)), replace(ticket, user_id=11),
                   replace(ticket, output_dir=tmp_path), replace(ticket, account_id="another"),
                   replace(ticket, manifest=replace(ticket.manifest, filtered=5))):
        with pytest.raises(BotError):
            session.run(forged)
    session.me = 456
    with pytest.raises(BotError):
        session.run(ticket)
    session.me = 123
    session.bot.id = 888
    with pytest.raises(BotError):
        session.run(ticket)
    with pytest.raises(BotError):
        session.ticket(_msg(8), select=[])
    with pytest.raises(BotError):
        session.ticket(_msg(8, size=0))
    assert session.fetches == [] and not (tmp_path / "state/bots/history").exists() and not session.settings.download_dir.exists()


def test_separate_scopes_and_never_clobber_same_sized_file(session, tmp_path):
    dest = session.settings.download_dir / "Bot/777/3-2/videos/video_8.mp4"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"xxxx")
    assert session.run(session.ticket(_msg(8))).downloaded == 1
    assert dest.read_bytes() == b"xxxx"
    assert (dest.parent / "video_8_1.mp4").read_bytes() == b"data"
    assert session.run(session.ticket(_msg(8), account="b")).downloaded == 1
    session.me = 124
    assert session.run(session.ticket(_msg(8))).downloaded == 1
    session.bot.id = 778
    assert session.run(session.ticket(_msg(8, bot=778))).downloaded == 1
    assert len(list((tmp_path / "state/bots/history").glob("downloads-*.sqlite3"))) == 4


@pytest.mark.parametrize("replacement", [
    None, _msg(9), _msg(8, bot=444), _msg(8, 222), _msg(8, size=8),
    _msg(8, group=5), _msg(8, text="赞助"), _msg(8, text="请先支付"), _msg(8, ext="exe"),
])
def test_recheck_changed_attachments_without_menu_replay(session, replacement):
    ticket = session.ticket(_msg(8))
    session.messages[8] = replacement
    report = session.run(ticket)
    assert report.failed == report.remaining == 1 and report.error
    assert session.transfers == [] and session.slots.base_in_use("a") == 0
    assert not session.settings.download_dir.exists()


def test_read_album_caption_again_even_if_only_first_member_selected(session):
    ticket = session.ticket(_msg(8, group=42), _msg(9, group=42), select=[0])
    session.messages[9] = _msg(9, group=42, text="赞助")
    assert session.run(ticket).remaining == 1
    assert session.fetches == [[8, 9]] and session.transfers == []


def test_exact_free_space_floor_per_file_and_explicit_resume(session, monkeypatch, tmp_path):
    ticket = session.ticket(_msg(8), _msg(9))
    floor = queue.MIN_FREE_BYTES
    monkeypatch.setattr(queue.shutil, "disk_usage",
                        lambda _: SimpleNamespace(free=floor + (3 if session.transfers else 4)))
    report = session.run(ticket)
    assert report.remaining == report.downloaded == 1 and "10 GiB" in report.error
    assert not report.failed and session.transfers == [8]
    relaunched = Session(tmp_path)
    with closing(queue._Journal(ticket)) as ledger:
        assert ledger.saved(777, ticket.selected_items[0])
        assert not ledger.saved(777, ticket.selected_items[1])
    assert relaunched.transfers == []
    monkeypatch.setattr(queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=floor + 4))
    relaunched.messages = session.messages
    assert relaunched.run(ticket) == queue.DownloadReport(1, 1, 0, 0)
    assert relaunched.transfers == [9]


def test_no_realtime_borrowing_and_cancel_while_waiting(session):
    ticket = session.ticket(_msg(8))
    lane = {"mode": "realtime", "peer_id": 99}
    session.slots.configure(make_plan([("a", 1, [lane])]))
    report = session.run(ticket)
    assert "普通" in report.error and report.remaining == 1 and not report.failed
    assert session.fetches == [] and session.slots.base_in_use("a") == 0
    session.slots.configure(make_plan([("a", 2, [lane])]))
    occupied = session.slots.acquire("a", 2, file_key=(99, 555))
    assert occupied is not None
    notifications = []
    try:
        with pytest.raises(asyncio.CancelledError):
            session.run(ticket, progress=notifications.append,
                        cancelled=lambda: any("正在等待" in p for p in notifications))
        assert not session.transfers and session.slots.base_in_use("a") == 1
        assert session.slots.available("a", 2, 99)
    finally:
        session.slots.release(occupied)
    assert session.run(ticket).downloaded == 1


def test_cancel_transfer_then_resend_only_one_journal_entry(session, monkeypatch):
    ticket = session.ticket(_msg(8, 123))
    with monkeypatch.context() as patch:
        async def interrupt(*args, **kwargs):
            raise asyncio.CancelledError
        patch.setattr(session, "download_media", interrupt)
        with pytest.raises(asyncio.CancelledError):
            session.run(ticket)
    with closing(queue._Journal(ticket)) as ledger:
        assert ledger.active_claims() == [] and not ledger.saved(777, ticket.selected_items[0])
    assert session.slots.base_in_use("a") == 0
    assert session.run(session.ticket(_msg(99, 123))).downloaded == 1
    with closing(queue._Journal(ticket)) as ledger:
        assert ledger._connection.execute("SELECT media_id,message_id FROM bot_queue").fetchall() == [(123, 99)]


def test_crash_between_verified_publication_and_ledger_commit(session, tmp_path):
    ticket = session.ticket(_msg(8))
    dest = tmp_path / "published.mp4"
    dest.write_bytes(b"data")
    with closing(queue._Journal(ticket)) as ledger, ledger._connection as db:
        ledger.enqueue(ticket)
        db.execute("INSERT INTO realtime_publication VALUES (777,8,?,'a','videos',?,?)",
                   ("f" * 32, str(dest), ledger._file_identity(dest)))
    assert session.run(ticket) == queue.DownloadReport(0, 1, 0, 0)
    assert session.fetches == session.transfers == []
    with closing(queue._Journal(ticket)) as ledger:
        assert ledger.contains(777, 8) and ledger.publication_intent(777, 8) is None


def test_failed_validation_cannot_publish_or_silently_consume_item(session):
    ticket = session.ticket(_msg(8))
    session.payload = b"bad"
    assert session.run(ticket).remaining == 1
    assert not (session.settings.download_dir / "Bot/777/3-2/videos/video_8.mp4").exists()
    session.payload = b"data"
    assert session.run(ticket).downloaded == 1


def test_linked_download_subdirectory_rejected(session, tmp_path):
    session.settings.download_dir.mkdir()
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    try:
        (session.settings.download_dir / "Bot").symlink_to(elsewhere, target_is_directory=True)
    except OSError:
        pytest.skip("Creating a symbolic link requires extra permissions on this host")
    report = session.run(session.ticket(_msg(8)))
    assert report.remaining == 1 and "链接" in report.error
    assert not list(elsewhere.iterdir()) and not session.transfers


def test_atomic_enqueue_rolls_back_new_rows_on_identity_collision(session):
    ticket = session.ticket(_msg(8))
    assert session.run(ticket).downloaded == 1
    collision = session.ticket(_msg(9), _msg(8, 444))
    assert session.run(collision).remaining == 2
    with closing(queue._Journal(ticket)) as ledger:
        assert ledger._connection.execute("SELECT message_id FROM bot_queue").fetchall() == [(8,)]
    assert session.transfers == [8]


@pytest.mark.parametrize("changed", ["赞助", "unrelated edit"])
def test_duplicate_payload_album_member_cannot_hide_caption_change(session, changed):
    # 9 repeats a payload sent earlier in the dialogue, and is neither
    # downloadable a second time nor selected, but still owns this caption.
    rows = [_msg(7, 300), _msg(8, 400, group=101), _msg(9, 300, group=101)]
    all_items = tuple(item_from_message(_FOLDER, msg) for msg in rows)
    manifest = Manifest(777, all_items[:2], 0, (_FOLDER,), 3, 0, all_items[1:])
    options = dict(account_id="a", user_id=123, bot_username=_HANDLE,
                   keywords=("赞助",), output_dir=session.settings.download_dir)
    choice = (all_items[1],)
    for proof in ((), all_items[1:2], (all_items[1], all_items[1])):
        with pytest.raises(BotError):
            queue.prepare_download(replace(manifest, album_members=proof), choice, **options)
    ticket = queue.prepare_download(manifest, choice, **options)
    with pytest.raises(BotError):
        altered = replace(all_items[2], message_id=99)
        session.run(replace(ticket, manifest=replace(manifest, album_members=(all_items[1], altered))))
    session.messages = {8: rows[1], 9: _msg(9, 300, group=101, text=changed)}
    assert session.run(ticket).remaining == 1
    assert session.fetches == [[8, 9]] and session.transfers == []


def _ssd(session, monkeypatch):
    root = session.settings.download_dir.parent / "ssd"
    session.settings = replace(session.settings, temp_download_dir=root, chunk_concurrency=2)
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(chunked, "MIN_CHUNKED_BYTES", 1)
    async def stream(document, **kwargs):
        assert session.slots.base_in_use("a") == 1
        session.transfers.append(document.id)
        yield b"data"
    monkeypatch.setattr(session, "iter_download", stream, raising=False)


@pytest.mark.parametrize("change", ["disk", "sponsor", "lanes", "drain", "login", "hard_cancel"])
def test_cache_probe_never_holds_a_slot_or_trusts_stale_state(session, monkeypatch, change):
    _ssd(session, monkeypatch)
    ticket = session.ticket(_msg(8, group=88), _msg(9, group=88), select=[0])
    entered, release = threading.Event(), threading.Event()
    drain, cancel = threading.Event(), threading.Event()
    def probe(*_):
        entered.set()
        assert release.wait(5)
        return queue.MIN_FREE_BYTES + 4, 0

    monkeypatch.setattr(cache_budget._CacheBudget, "_measure", staticmethod(probe))

    async def run():
        session.account = "a"
        task = asyncio.create_task(queue.download_confirmed(
            session, session.settings, ticket, account_id="a", slots=session.slots,
            cancelled=drain.is_set, interrupted=cancel.is_set,
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            assert session.slots.base_in_use("a") == 0
            if change in ("drain", "hard_cancel"):
                (drain if change == "drain" else cancel).set()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 2)  # disk worker has not returned
                return
            if change == "disk":
                monkeypatch.setattr(queue.shutil, "disk_usage", lambda path: SimpleNamespace(
                    free=queue.MIN_FREE_BYTES + (4 if path.name == "ssd" else 3)))
            if change == "sponsor":
                session.messages[9] = _msg(9, group=88, text="赞助")
            if change == "lanes":
                session.slots.configure(make_plan([("a", 1, [{"mode": "realtime", "peer_id": 1}])]))
            if change == "login":
                session.me = 456
            release.set()
            report = await asyncio.wait_for(task, 3)
            assert report.error and report.remaining == 1
            if change == "sponsor":
                assert session.fetches == [[8, 9], [8, 9]]
            if change == "disk":
                assert "10 GiB" in report.error
        finally:
            release.set()
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    asyncio.run(run())
    assert not session.transfers and session.slots.base_in_use("a") == 0
    assert not list(session.settings.download_dir.rglob("*.mp4"))
    assert all(b.active_bytes == 0 and not b._waiters for b in cache_budget._budgets.values())


def test_full_ssd_yields_without_preempting_native_waiters_or_falling_back(session, monkeypatch):
    _ssd(session, monkeypatch)
    monkeypatch.setattr(cache_budget._CacheBudget, "_measure",
                        staticmethod(lambda *_: (queue.MIN_FREE_BYTES + 3, 0)))
    report = session.run(session.ticket(_msg(8)))
    assert report.remaining == 1 and "SSD" in report.error and not report.failed
    assert not session.transfers and session.slots.base_in_use("a") == 0
    assert all(b.active_bytes == 0 and not b._waiters for b in cache_budget._budgets.values())


def test_ssd_chunk_uses_exact_floor_without_double_counting_its_own_reservation(session, monkeypatch):
    _ssd(session, monkeypatch)
    assert session.run(session.ticket(_msg(8))) == queue.DownloadReport(1, 0, 0, 0)
    assert session.transfers == [8]


@pytest.mark.parametrize("action", ["drain", "interrupt", "disk"])
def test_fresh_physical_retry_respects_drain_and_new_disk_floor(session, monkeypatch, action):
    session.settings = replace(session.settings, media_retries=1)
    ticket = session.ticket(_msg(8))
    original, first = session.download_media, True
    async def retry(*args, **kwargs):
        nonlocal first
        if first:
            first = False
            if action == "disk":
                monkeypatch.setattr(queue.shutil, "disk_usage",
                                    lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 3))
            raise OSError("synthetic interruption")
        return await original(*args, **kwargs)
    monkeypatch.setattr(session, "download_media", retry)
    if action == "interrupt":
        with pytest.raises(asyncio.CancelledError):
            session.run(ticket, interrupted=lambda: not first)
        assert not session.transfers
    elif action == "drain":
        assert session.run(ticket, cancelled=lambda: not first).downloaded == 1
        assert session.transfers == [8]
    else:
        report = session.run(ticket)
        assert report.remaining == 1 and "10 GiB" in report.error and not session.transfers
    assert session.slots.base_in_use("a") == 0


def test_next_file_cannot_read_another_login(session, monkeypatch):
    original = session.download_media
    async def switch(*args, **kwargs):
        result = await original(*args, **kwargs)
        session.me = 999
        return result
    monkeypatch.setattr(session, "download_media", switch)
    report = session.run(session.ticket(_msg(8), _msg(9)))
    assert report.remaining == report.downloaded == 1 and "身份" in report.error
    assert session.fetches == session.transfers == [8]


@pytest.mark.parametrize("legacy", [False, True])
def test_only_exact_owned_bot_cache_cleanup_and_live_markers(tmp_path, legacy):
    base = tmp_path / "downloads"
    leaf = base / "Bot/777/1-2/videos"
    cache = leaf / ".tgdl-cache"
    stale = cache / "tgdl-publish-ab123456"
    active = cache / "tgdl-ab123457"
    raw = cache / "tgdl-ab123458"
    bad = cache / "tgdl-invalid"
    # Any save path layout below Bot/ is ours, including names from a rules file.
    layouts = (base / "Bot/示例 Bot/城市夜景/.tgdl-cache/tgdl-z", base / "Bot/not-bot/.tgdl-cache/tgdl-y",
               base / "Bot/777/2-a/videos/.tgdl-cache/tgdl-x")
    excluded = (leaf / "tgdl-ab123459", base / "Bot/a/b/c/d/e/.tgdl-cache/tgdl-w",
                base / "other/777/2-1/videos/.tgdl-cache/tgdl-z")
    for path in (stale, active, raw, bad, *layouts, *excluded):
        path.mkdir(parents=True)
        (path / "data.mp4").write_bytes(b"keep")
    (leaf / "video_123.mp4").write_bytes(b"keep")
    (bad / temp_cleanup.MARKER).write_text("invalid", encoding="utf-8")
    for path in (stale, *layouts, *excluded):
        with temp_cleanup.own_temporary(path):
            pass
    with temp_cleanup.own_temporary(active):
        result = temp_cleanup.inspect_cleanup(None, base, include_old_layout=legacy, approved_legacy={raw})
        assert not result.failed and not result.legacy
        assert result.deleted == 1 + len(layouts) and result.active == 1
        assert not stale.exists() and not any(p.exists() for p in layouts)
        assert (leaf / "video_123.mp4").read_bytes() == b"keep"
        assert all((p / "data.mp4").read_bytes() == b"keep" for p in (active, raw, bad, *excluded))


@pytest.mark.parametrize("component", ["Bot", "777", "3-1", "photos", ".tgdl-cache", "tgdl-orphan"])
def test_cleanup_never_follows_linked_bot_descendants(tmp_path, component):
    parts = ["Bot", "777", "3-1", "photos", ".tgdl-cache", "tgdl-orphan"]
    cut = parts.index(component)
    base = tmp_path / "downloads"
    parent = base.joinpath(*parts[:cut])
    parent.mkdir(parents=True)
    external = tmp_path / "elsewhere"
    stage = external.joinpath(*parts[cut + 1:])
    stage.mkdir(parents=True)
    with temp_cleanup.own_temporary(stage):
        (stage / "data.mp4").write_bytes(b"external")
    try:
        (parent / component).symlink_to(external, target_is_directory=True)
    except OSError:
        pytest.skip("Directory symlinks unavailable on this host")
    assert not temp_cleanup.inspect_cleanup(None, base).deleted
    assert (stage / "data.mp4").read_bytes() == b"external"


def test_cleanup_rejects_a_reparse_folder_before_discovery(tmp_path, monkeypatch):
    base = tmp_path / "downloads"
    folder = base / "Bot/777/3-1"
    stage = folder / "photos/.tgdl-cache/tgdl-test"
    stage.mkdir(parents=True)
    with temp_cleanup.own_temporary(stage):
        (stage / "data.jpg").write_bytes(b"keep")
    real = temp_cleanup.is_link_or_reparse_point
    monkeypatch.setattr(temp_cleanup, "is_link_or_reparse_point", lambda p: p == folder or real(p))
    assert not temp_cleanup.inspect_cleanup(None, base).deleted and stage.exists()


@pytest.mark.parametrize("action", ["disk", "drain"])
def test_whole_file_fallback_rechecks_after_removing_old_stage(session, monkeypatch, action):
    from tgdl import downloader

    _ssd(session, monkeypatch)
    started = False
    async def stalled(client, document, path, *, before_request, **kwargs):
        nonlocal started
        before_request()
        started = True
        path.write_bytes(b"data")
        if action == "disk":
            monkeypatch.setattr(queue.shutil, "disk_usage",
                                lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 3))
        raise chunked.ChunkDownloadStalled("synthetic")

    monkeypatch.setattr(downloader, "download_chunked", stalled)
    report = session.run(session.ticket(_msg(8)), cancelled=lambda: started)
    if action == "disk":
        assert report.remaining == 1 and not session.transfers
    else:
        assert report.downloaded == 1 and session.transfers == [8]


def test_immediate_cancel_while_media_is_returning_does_not_publish(session):
    with pytest.raises(asyncio.CancelledError):
        session.run(session.ticket(_msg(8)), interrupted=lambda: bool(session.transfers))
    assert not list(session.settings.download_dir.rglob("video_*.mp4"))
    assert not session.slots.base_in_use("a")


@pytest.mark.parametrize("change", ["live", "limit", "removed"])
def test_plan_shrinks_during_owned_staging_before_first_rpc(session, monkeypatch, change):
    from tgdl import downloader

    slots = session.slots
    slots.configure(make_plan([("a", 2, []), ("b", 1, [])]))
    existing = slots.acquire("a", 2, file_key=(10, 11), scheduled_monitor=True)
    other = slots.acquire("b", 1, file_key=(20, 21))
    assert existing is not None and other is not None
    ticket = session.ticket(_msg(8))
    original = downloader._owned_staging
    lane = {"mode": "realtime", "peer_id": 909}

    @asynccontextmanager
    async def change_after_admission(*args, **kwargs):
        async with original(*args, **kwargs) as temp:
            assert slots.base_in_use("a") == 2
            accounts = [("b", 1, [])]
            if change != "removed":
                accounts.append(("a", 2, [lane]) if change == "live" else ("a", 1, []))
            slots.configure(make_plan(accounts))
            if change != "removed":
                assert slots.ordinary_capacity("a", 2) == 1
            yield temp

    async def unexpected(media, **kwargs):
        session.transfers.append(media.document.id)
        raise AssertionError("must not make any media request")

    with monkeypatch.context() as patch:
        patch.setattr(downloader, "_owned_staging", change_after_admission)
        patch.setattr(session, "download_media", unexpected)
        report = session.run(ticket)
    assert "重新确认" in report.error and report.remaining == 1 and not report.failed
    assert not session.transfers and not list(session.settings.download_dir.rglob("video_*.mp4"))
    assert slots.base_in_use("a") == slots.base_in_use("b") == 1
    assert slots.file_available((0, 8)) and not slots.file_available((10, 11))
    if change == "live":
        assert slots.available("a", 2, 909)
    with closing(queue._Journal(ticket)) as ledger:
        assert ledger.active_claims() == [] and not ledger.saved(777, ticket.selected_items[0])
    slots.release(existing)
    slots.release(other)
    slots.configure(make_plan([("a", 2, [lane])]))
    assert session.run(ticket).downloaded == 1 and session.transfers == [8]


def test_begin_ordinary_checks_token_ownership_borrow_and_draining_base():
    slots = SlotCoordinator()
    live = {"mode": "realtime", "peer_id": 101}
    slots.configure(make_plan([("a", 3, [live]), ("b", 2, [])]))
    dedicated = slots.acquire("a", 3, 101, file_key=(101, 1))
    borrowed = slots.acquire("a", 3, 101, borrow=True, file_key=(101, 2))
    token = slots.acquire("a", 3, file_key=(0, 8))
    other = slots.acquire("b", 2, file_key=(0, 9))
    assert all((dedicated, borrowed, token, other))

    def start(t=token, owner="a", key=(0, 8), workers=3):
        return slots.begin_manual_transport(t, owner, workers, file_key=key)

    assert start() and not start(owner="b") and not start(key=(0, 9))
    assert not start(borrowed, key=(101, 2)) and not start(dedicated, key=(101, 1))
    assert not start(workers=2)
    assert not slots.available("b", 2, file_key=(0, 8))
    slots.configure(make_plan([("a", 3, [live, dict(live, peer_id=102)]), ("b", 2, [])]))
    assert not start()  # borrowed + manual now exceed the single remaining ordinary seat
    slots.release(borrowed)
    assert start()
    slots.configure(make_plan([("a", 1, []), ("b", 2, [])]))
    assert not start()  # an old dedicated lane is still draining against the base limit
    slots.release(dedicated)
    assert start()
    slots.release(token)
    assert not start() and slots.available("b", 2, file_key=(0, 8))
    slots.release(other)


@pytest.mark.parametrize("fallback", [True, False])
def test_started_chunk_can_drain_but_fresh_fallback_must_revalidate(session, monkeypatch, fallback):
    from tgdl import downloader

    _ssd(session, monkeypatch)
    slots = session.slots
    slots.configure(make_plan([("a", 2, [])]))
    existing = slots.acquire("a", 2, file_key=(20, 30), scheduled_monitor=True)
    assert existing is not None
    async def chunks(client, document, output, *, before_request, **kwargs):
        before_request()
        output.write_bytes(b"data")
        slots.configure(make_plan([("a", 2, [{"mode": "realtime", "peer_id": 909}])]))
        before_request()  # a subsequent chunk of the same started attempt
        if fallback:
            raise chunked.ChunkDownloadStalled("synthetic")
        return output

    async def direct(media, **kwargs):
        session.transfers.append(media.document.id)
        raise AssertionError("fallback must not start")

    monkeypatch.setattr(downloader, "download_chunked", chunks)
    monkeypatch.setattr(session, "download_media", direct)
    report = session.run(session.ticket(_msg(8)))
    if fallback:
        assert "重新确认" in report.error and report.remaining == 1 and not report.failed
    else:
        assert report.downloaded == 1 and not report.error
    assert not session.transfers and slots.base_in_use("a") == 1
    assert slots.available("a", 2, 909)
    slots.release(existing)


def _planned(session, *messages, folder=Folder(2, "城市: 夜景?", 2, 3), template=None, **kwargs):
    items = tuple(item_from_message(folder, m) for m in messages)
    rules = DEMO if template is None else make(save_path=template)
    paths = queue.plan_paths(rules.save_path, items, bot_id=777, bot_name="示例 Bot")
    session.messages = {m.id: m for m in messages}
    return queue.prepare_download(
        Manifest(777, items, 0, (folder,), len(items)), items, account_id="a", user_id=session.me,
        bot_username=_HANDLE, keywords=("赞助",), output_dir=session.settings.download_dir,
        paths=paths, **kwargs)


def test_save_path_is_frozen_at_consent_with_safe_folder_names(session, tmp_path):
    ticket = _planned(session, _msg(8, 300))
    assert ticket.paths == ((("Bot", "示例 Bot", "城市 夜景"), "20260101_300"),)
    assert queue.naming_hints(ticket)[0][1] == "20260101_300"
    assert session.run(ticket).downloaded == 1
    assert (session.settings.download_dir / "Bot/示例 Bot/城市 夜景/20260101_300.mp4").read_bytes() == b"data"


def test_custom_template_and_v3_round_trip_through_the_queue_payload(session):
    ticket = _planned(session, _msg(8, 300), template="Bot/{bot_id}/{kind_dir}/{kind}-{media_id}")
    assert ticket.paths == ((("Bot", "777", "videos"), "video-300"),)
    batch = SimpleNamespace(payload=queue.pack_ticket(ticket), source=queue.SOURCE_KEY, account="a", count=1)
    restored = queue.unpack_ticket(batch)
    assert restored.paths == ticket.paths and restored.history == ""


@pytest.mark.parametrize("paths", [
    ((("..", "x"), "20260101_300"),), ((("Bot", "a/b"), "20260101_300"),),
    ((("Bot",), "../300"),), ((("Bot",), "no-media-id"),), ((("Other",), "20260101_300"),),
])
def test_forged_frozen_paths_are_rejected(session, paths):
    items = (item_from_message(_FOLDER, _msg(8, 300)),)
    with pytest.raises(BotError):
        queue.prepare_download(Manifest(777, items, 0, (_FOLDER,), 1), items, account_id="a", user_id=123,
                               bot_username=_HANDLE, keywords=(), output_dir=session.settings.download_dir,
                               paths=paths)


def test_v2_ticket_keeps_its_original_layout_and_old_plugin_history(session):
    ticket = session.ticket(_msg(8, 300))
    raw = queue.pack_ticket(ticket)
    raw.update(version=2, plugin={"plugin_id": "demo", "plugin_version": "1.0.0", "default_bot_id": "777",
                                  "rule_schema_version": 1, "digest": "0" * 64})
    del raw["history"], raw["paths"]
    restored = queue.unpack_ticket(SimpleNamespace(payload=raw, source=queue.SOURCE_KEY, account="a", count=1))
    assert restored.history == "demo" and restored.paths == ()
    assert queue.naming_hints(restored) != queue.naming_hints(ticket)
    assert session.run(restored).downloaded == 1
    assert (session.settings.download_dir / "Bot/777/3-2/videos/20260101_300.mp4").exists() or \
        (session.settings.download_dir / "Bot/777/3-2/videos/video_300.mp4").exists()
    assert queue.downloaded_media("a", 123, 777, "demo") == {("video", 300)}
    assert queue.downloaded_media("a", 123, 777) == frozenset()


def test_records_and_batches_from_before_the_rename_stay_in_use(session, tmp_path):
    first = session.ticket(_msg(8, 300))
    assert session.run(first).downloaded == 1
    new, = (tmp_path / "state/bots/history").glob("downloads-*.sqlite3")
    legacy = tmp_path / "state/miaomiao" / new.name
    legacy.parent.mkdir(parents=True)
    new.rename(legacy)  # As an existing installation keeps it.
    for sidecar in new.parent.glob(new.name + "-*"):
        sidecar.unlink()
    assert queue.downloaded_media("a", 123, 777) == {("video", 300)}
    assert session.run(session.ticket(_msg(9, 300))).skipped == 1
    assert not (tmp_path / "state/bots/history" / new.name).exists()
    old_batch = SimpleNamespace(payload=queue.pack_ticket(first), source="miaomiao", account="a", count=1)
    assert [i.media_id for i in queue.unpack_ticket(old_batch).selected_items] == [300]
    assert queue.SOURCE_KEY == "bot" and "miaomiao" in queue.SOURCE_KEYS


def test_queued_media_reads_only_unfinished_batches_of_this_login_and_bot(session, tmp_path):
    from tgdl.manual_queue import ManualQueue

    store = ManualQueue(tmp_path / "q.sqlite3")
    ticket = session.ticket(_msg(8, 300), _msg(9, 400))
    batch = store.accept(queue.SOURCE_KEY, "a", "Bot", queue.pack_ticket(ticket), 2, hints=queue.naming_hints(ticket))
    assert queue.queued_media(store, "a", 123, 777) == {("video", 300), ("video", 400)}
    assert queue.queued_media(store, "a", 124, 777) == frozenset()  # Another login.
    assert queue.queued_media(store, "a", 123, 778) == frozenset()  # Another Bot.
    assert queue.queued_media(store, "b", 123, 777) == frozenset()  # Another account.
    store.completed(batch, 0)
    assert queue.queued_media(store, "a", 123, 777) == {("video", 400)}
    legacy = store.accept(queue.LEGACY_SOURCE_KEY, "a", "Bot", queue.pack_ticket(session.ticket(_msg(10, 500))), 1)
    assert ("video", 500) in queue.queued_media(store, "a", 123, 777)
    store.cancel(batch.key, "a")
    store.cancel(legacy.key, "a")
    assert queue.queued_media(store, "a", 123, 777) == frozenset()
    assert queue.queued_media(ManualQueue(tmp_path / "missing.sqlite3"), "a", 123, 777) == frozenset()


def test_bot_confirmed_native_transfer_does_not_inherit_legacy_lane_count(session, tmp_path, monkeypatch):
    from tests.test_parallel_native_cleanup import offline
    from tgdl.client import DiagnosticTelegramClient
    from tgdl.media_transport import MAX_REQUESTS, REQUEST_BYTES, MAX_REQUEST_BYTES

    payload = bytes(range(256)) * (8 * 1024 * 1024 // 256)
    size = len(payload)
    monkeypatch.setattr(queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + size))
    session.settings = replace(session.settings, chunk_concurrency=2, media_concurrency=2)
    ticket = session.ticket(_msg(8, 400, size=size))
    client = offline(DiagnosticTelegramClient)
    client.session.set_dc(2, "192.0.2.1", 443)
    client._mb_entity_cache.set_self_user(session.me, False, None)
    client.get_me, client.get_entity, client.get_messages = session.get_me, session.get_entity, session.get_messages
    peak = requests = 0
    pending = set()

    def send(req, ordered=False):
        nonlocal peak, requests
        assert req.limit == REQUEST_BYTES
        assert session.slots.base_in_use(ticket.account_id) == 1
        offset = req.offset
        future = asyncio.get_running_loop().create_future()
        pending.add(future)
        requests += 1
        peak = max(peak, len(pending))
        assert len(pending) <= MAX_REQUESTS and len(pending) * REQUEST_BYTES <= MAX_REQUEST_BYTES
        def reply():
            pending.discard(future)
            if not future.done():
                future.set_result(tl.upload.File(tl.storage.FileUnknown(), 0, payload[offset:offset+REQUEST_BYTES]))
        asyncio.get_running_loop().call_later(.02, reply)
        return future

    client._sender.send = send
    client._sender._tgdl_observed = False
    client._tgdl_observe_sender(client._sender)

    async def run():
        report = await queue.download_confirmed(
            client, session.settings, ticket, account_id=ticket.account_id, slots=session.slots,
        )
        assert report.downloaded == 1 and not report.error
    asyncio.run(run())
    assert peak > 4 and requests == size // REQUEST_BYTES and not pending
    assert (session.settings.download_dir / "Bot/777/3-2/videos/video_400.mp4").read_bytes() == payload
