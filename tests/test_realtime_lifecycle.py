"""An offline cutover/restart test with the real GUI monitor and download ledger."""
import asyncio
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from tests.stage_progress import Stage
from telethon import events
from telethon.tl.types import (
    Channel, ChatPhotoEmpty, Message, MessageMediaPhoto, PeerChannel, Photo, PhotoSize,
)

from tgdl import gui
from tgdl.accounts import AccountRegistry
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor import configure_monitor_mode, load_channels, save_channels
from tgdl.realtime_runtime import RealtimeDispatch
from tgdl.slots import SlotCoordinator, make_plan
from tgdl.temp_cleanup import CACHE_DIR


PEER = 84563
TARGET = "@joined_test"
ACCOUNT = "default"
GROUP = Channel(PEER, "Joined test", ChatPhotoEmpty(), None, broadcast=True)


def published_photos(root):
    return [p for p in root.rglob("*.jpg") if CACHE_DIR not in p.relative_to(root).parts]


def payload(mid):
    return f"test-media-{mid}".encode()


def post(mid):
    now = datetime.now(timezone.utc)
    return Message(
        id=mid, peer_id=PeerChannel(PEER), date=now, message="",
        media=MessageMediaPhoto(photo=Photo(
            mid, 1, b"fake", now, [PhotoSize("x", 10, 10, len(payload(mid)))], 1,
        )),
    )


class OfflineTelegram:
    """Fake only Telegram transport; use production ingestion/file publishing."""
    def __init__(self, server, *, hold_catchup=False):
        self.server = server
        self.handlers = set()
        self.reconnect_handlers = set()
        self.disconnected = asyncio.get_running_loop().create_future()
        self.catchup_entered = asyncio.Event()
        self.release_catchup = asyncio.Event()
        if not hold_catchup:
            self.release_catchup.set()
        self.history_windows = []
        self.tail_reads = 0
        self.downloads = []
        self.lookups = []

    def add_event_handler(self, handler, builder):
        assert isinstance(builder, events.NewMessage)
        self.handlers.add(handler)

    def remove_event_handler(self, handler):
        self.handlers.remove(handler)

    def add_reconnect_callback(self, handler):
        self.reconnect_handlers.add(handler)

    def remove_reconnect_callback(self, handler):
        self.reconnect_handlers.remove(handler)

    async def get_entity(self, identity):
        assert isinstance(identity, PeerChannel)
        assert identity.channel_id == PEER
        return GROUP

    async def iter_messages(self, entity, *, limit=None, reverse=False, min_id=0, max_id=0):
        assert entity is GROUP
        if limit == 1:
            self.tail_reads += 1
        else:
            assert reverse and max_id
            self.history_windows.append((min_id, max_id))
            self.catchup_entered.set()
            await self.release_catchup.wait()
        ids = sorted(
            (mid for mid in self.server if min_id < mid and (not max_id or mid < max_id)),
            reverse=not reverse,
        )
        for mid in ids[:limit]:
            yield self.server[mid]

    async def get_messages(self, entity, *, ids):
        assert entity is GROUP
        self.lookups.append(ids)
        return self.server.get(ids)

    async def download_media(self, message, *, file, progress_callback):
        self.downloads.append(message.id)
        out = Path(file)
        assert out.suffix == ".jpg"
        data = payload(message.id)
        out.write_bytes(data)
        await progress_callback(len(data), len(data))
        return str(out)

    async def push(self, mid):
        for handler in tuple(self.handlers):
            await handler(SimpleNamespace(message=self.server[mid]))



class OfflineMediaProgress:
    """Observe real path writes and committed push receipts without changing admission."""

    def __init__(self, monkeypatch, client, history, epoch):
        self.history = history
        self.pushes = {}
        download_media = OfflineTelegram.download_media
        commit_realtime = DownloadHistory.commit_realtime
        commit_published = DownloadHistory.commit_published

        async def download(actual, message, *, file, progress_callback):
            tracked = self.pushes.get(message.id) if actual is client else None
            if tracked is not None:
                assert isinstance(file, (str, Path))
                tracked.started.reached()
            result = await download_media(actual, message, file=file, progress_callback=progress_callback)
            if tracked is not None:
                tracked.written.reached()
            return result

        def ingested(ledger, account, peer, actual_epoch, completed, items, **kwargs):
            result = commit_realtime(ledger, account, peer, actual_epoch, completed, items, **kwargs)
            if (ledger.path == history.path and account == ACCOUNT and peer == PEER
                    and actual_epoch == epoch and result[1] is not None):
                observed = kwargs.get("observed")
                for item in items:
                    mid = item.message_id
                    tracked = self.pushes.get(mid)
                    if (tracked is not None and item.peer_id == peer and observed is not None
                            and mid in observed and 0 < mid <= completed):
                        # The actual committed transaction includes this exact
                        # observed push even if a gap holds its cursor behind.
                        tracked.ingested.reached()
            return result

        def committed(ledger, job, account, *args, **kwargs):
            result = commit_published(ledger, job, account, *args, **kwargs)
            if (ledger.path == history.path and account == ACCOUNT and job.peer_id == PEER
                    and result[0] == "finished" and result[1] is not None and result[1][1]):
                tracked = self.pushes.get(job.message_id)
                if tracked is not None:
                    tracked.published.reached()
            return result

        monkeypatch.setattr(OfflineTelegram, "download_media", download)
        monkeypatch.setattr(DownloadHistory, "commit_realtime", ingested)
        monkeypatch.setattr(DownloadHistory, "commit_published", committed)

    def track(self, mid):
        if mid not in self.pushes:
            self.pushes[mid] = SimpleNamespace(
                pushed=time.monotonic(),
                ingested=Stage(f"{mid}: durable ingestion"),
                started=Stage(f"{mid}: path transfer start"),
                written=Stage(f"{mid}: path write and progress"),
                published=Stage(f"{mid}: durable publication"),
            )

    async def wait_saved(self, mid, *, ready_at=None):
        tracked = self.pushes[mid]

        async def transfer():
            started = await tracked.started.after(tracked.pushed if ready_at is None else ready_at)
            return await tracked.written.after(started)

        # These two real branches may overlap. A gap-held push can commit
        # durably before the authoritative cursor, and a held transfer may
        # have been ingested long before its deliberately released slot.
        tasks = (asyncio.create_task(tracked.ingested.after(tracked.pushed)),
                 asyncio.create_task(transfer()))
        try:
            ingested, written = await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        published = await tracked.published.after(max(ingested, written))
        assert self.history.contains(PEER, mid)
        return published

def make_app(tmp_path, client, rows):
    app = object.__new__(gui._App)
    app.client = client
    app.settings = SimpleNamespace(
        download_dir=tmp_path / "files", temp_download_dir=None,
    )
    app._account_registry = AccountRegistry(tmp_path)
    app._download_future = None
    app._monitor_active = True
    app._monitor_download_stop = threading.Event()
    app._monitor_scan_stop = threading.Event()
    app._realtime_ready = RealtimeDispatch()
    app._monitored = rows
    app._slots = SlotCoordinator()
    app._slots.configure(make_plan([(ACCOUNT, 1, rows)]))
    app._monitor_progress_state = lambda *_: None
    app._update_download_progress = lambda *_: None
    app._log_download = lambda *_: None
    app._log = lambda *_: None

    async def ensure_existing_client():
        return app.client

    app._ensure_client = ensure_existing_client
    return app


async def eventually(condition, seconds=4):
    async def wait_until_true():
        while not condition():
            await asyncio.sleep(0.02)
    await asyncio.wait_for(wait_until_true(), timeout=seconds)


@contextmanager
def fresh_admission(monkeypatch, ready, *ids, enabled=True):
    """Order just the intended real push reads before their competing writer.

    These cases require a fresh transfer. A timeout reading SQLite correctly
    transfers ownership to the durable queue, a separate case tested below.
    """
    if not enabled:
        yield
        return

    from tgdl import realtime_runtime

    service = ready.service
    key = service.history.path, service.account_id, PEER
    commit = service._commit
    read = realtime_runtime.read_ledger
    expected = set(ids)
    outstanding = set(ids)
    approved, observed_ids = set(), set()
    reads_done = asyncio.Event()

    async def observe(operation, *args):
        if (operation is not DownloadHistory.realtime_push_admission or
                args[:3] != key or args[3] not in expected):
            return await read(operation, *args)
        mid = args[3]
        try:
            result = await read(operation, *args)
            if result[0]:
                approved.add(mid)
            return result
        finally:
            outstanding.discard(mid)
            if not outstanding:
                reads_done.set()  # Real failures must still reach the durable queue.

    async def ordered_commit(sub, completed, items, *, observed=None):
        if sub.config.peer == PEER and observed and expected.intersection(observed):
            observed_ids.update(observed)
            await reads_done.wait()  # Before dispatching a writer or taking any lock.
        return await commit(sub, completed, items, observed=observed)

    with monkeypatch.context() as scope:
        scope.setattr(realtime_runtime, "read_ledger", observe)
        scope.setattr(service, "_commit", ordered_commit)
        try:
            yield
            assert approved == expected
            assert observed_ids == expected
        except asyncio.TimeoutError:
            print("fresh admission timeout:", expected, "approved:", approved, "observed:", observed_ids)
            raise
        finally:
            reads_done.set()  # The caller's original timeout bounds this scope.


async def stop_monitor(app, worker):
    app._monitor_active = False
    app._monitor_scan_stop.set()
    app._monitor_download_stop.set()
    await asyncio.wait_for(worker, timeout=4)
    assert app._realtime_ready.service is None
    assert not app.client.handlers
    assert not app.client.reconnect_handlers


def test_gui_realtime_cutover_and_restart_use_existing_cursor_and_ledger(tmp_path, monkeypatch):
    db_path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db_path))
    monitor_path = AccountRegistry(tmp_path).monitor_path(ACCOUNT)
    scheduled = {
        "target": TARGET, "peer_id": PEER, "enabled": True, "types": "photo",
        "mode": "scheduled", "minutes": 5,
    }
    save_channels([scheduled], monitor_path)

    async def scenario(history):
        # A scheduled scan completed through 50 but still has older work
        # queued. Posts 51 and 52 have not yet been seen by the downloader.
        history.mark_saved(PEER, 50, "photos", Path("already-backed-up.jpg"))
        history.commit_scan_batch(
            PEER, [PendingMedia(PEER, 49, TARGET, GROUP.title, "photo", "queued_before_switch")],
            completed=50, upper=0, cursor=0, direction="newest", media_types="photo",
        )
        # Apply the same mode conversion as the GUI and persist its epoch.
        previous, = load_channels(monitor_path)
        live = dict(previous)
        configure_monitor_mode(live, previous, "realtime", [])
        save_channels([live], monitor_path)
        epoch = live["realtime_epoch"]
        server = {mid: post(mid) for mid in (1, 49, 50, 51, 52)}
        logs = []
        first = OfflineTelegram(server, hold_catchup=True)
        app = make_app(tmp_path, first, load_channels(monitor_path))
        app._log = logs.append
        worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            await asyncio.wait_for(first.catchup_entered.wait(), timeout=3)
            assert first.history_windows == [(50, 53)]
            assert len(first.handlers) == 1
            # Duplicate 51 in both history and new-message, a newer live 53
            # beyond this history window, and a duplicate live delivery.
            server[53] = post(53)
            try:
                with fresh_admission(monkeypatch, app._realtime_ready, 51, 53):
                    await first.push(51)
                    await first.push(53)
                    await first.push(53)
                    await eventually(lambda: history.contains(PEER, 51) and history.contains(PEER, 53))
            except asyncio.TimeoutError:
                print("fresh cutover timeout:",
                      "downloads:", first.downloads, "lookups:", first.lookups,
                      "windows:", first.history_windows, "worker done:", worker.done(),
                      "logs:", logs[-5:])
                try:
                    print("cursor:", history.realtime_cursor(ACCOUNT, PEER, epoch),
                          "pending:", [p.message_id for p in history.pending_for_peer(
                              PEER, account_id=ACCOUNT, realtime=True, limit=10,
                          )])
                except sqlite3.Error as exc:
                    print("ledger snapshot unavailable:", exc)
                raise
            # Extra lanes run in parallel; preflight I/O may finish in either order.
            assert sorted(first.downloads) == [51, 53]
            assert not first.lookups, "fresh push must not reread the message by ID"
            assert history.realtime_cursor(ACCOUNT, PEER, epoch) == 51
            first.release_catchup.set()
            await eventually(lambda: history.contains(PEER, 49) and history.contains(PEER, 52))
            assert sorted(first.downloads) == [49, 51, 52, 53]
            # The durable checkpoint may remain at 52 because 53 arrived
            # outside this authoritative history window. Its media ledger
            # still suppresses a duplicate if restart rereads the post.
            checkpoint = history.realtime_cursor(ACCOUNT, PEER, epoch)
            assert checkpoint in (52, 53)
        finally:
            first.release_catchup.set()
            await stop_monitor(app, worker)

        # Fresh dispatcher/client/coordinator, same persisted configuration
        # and ledger. Add messages while no event handler is listening.
        server[54], server[55] = post(54), post(55)
        second = OfflineTelegram(server)
        restarted = make_app(tmp_path, second, load_channels(monitor_path))
        worker = asyncio.create_task(restarted._monitor_download_worker(1, 0, 1))
        try:
            await eventually(lambda: history.contains(PEER, 55))
            assert second.history_windows == [(checkpoint, 56)]
            assert second.downloads == [54, 55]
            # Once caught up, a new post starts via push, with no additional
            # history request or whole-channel replay.
            server[56] = post(56)
            with fresh_admission(monkeypatch, restarted._realtime_ready, 56):
                await second.push(56)
                await second.push(56)
                await eventually(lambda: history.contains(PEER, 56))
            assert second.downloads == [54, 55, 56]
            assert second.lookups == [54, 55]
            assert second.tail_reads == 1
            assert second.history_windows == [(checkpoint, 56)]

            # Telethon can auto-reconnect without replacing the client or
            # resolving its disconnected future. Exercise that hook too.
            assert len(second.reconnect_handlers) == 1
            server[57], server[58] = post(57), post(58)
            second.release_catchup.clear()
            for reconnect in tuple(second.reconnect_handlers):
                reconnect()
            progress = OfflineMediaProgress(monkeypatch, second, history, epoch)
            progress.track(58)
            await second.push(58)
            # Revalidated push 58 must not wait for the history window.
            await progress.wait_saved(58)
            assert not history.contains(PEER, 57)
            second.release_catchup.set()
            await eventually(lambda: history.contains(PEER, 57))
            assert second.downloads == [54, 55, 56, 58, 57]
            assert second.lookups == [54, 55, 57]
            assert second.history_windows == [(checkpoint, 56), (56, 59)]
        finally:
            await stop_monitor(restarted, worker)

        assert history.realtime_cursor(ACCOUNT, PEER, epoch) == 58
        assert not history.contains(PEER, 1)
        assert history.pending_count() == 0
        assert not history.active_claims()
        files = {p.read_bytes() for p in published_photos(tmp_path / "files")}
        assert files == {payload(mid) for mid in (49, 51, 52, 53, 54, 55, 56, 57, 58)}

    history = DownloadHistory(db_path)
    try:
        asyncio.run(scenario(history))
    finally:
        history.close()


def test_busy_fresh_admission_defers_to_the_durable_queue(tmp_path, monkeypatch):
    from tgdl.realtime import RealtimeMonitor

    path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))
    admission = DownloadHistory.realtime_push_admission
    busy = []

    def locked_admission(db, account, peer, mid):
        with closing(sqlite3.connect(db)) as blocker:
            blocker.execute("BEGIN EXCLUSIVE")
            try:
                return admission(db, account, peer, mid)
            except sqlite3.OperationalError as exc:
                blocker.rollback()
                busy.append((mid, exc))
                raise

    monkeypatch.setattr(DownloadHistory, "realtime_push_admission", staticmethod(locked_admission))

    async def run(ledger):
        client = OfflineTelegram({1: post(1), 2: post(2)}, hold_catchup=True)
        row = {"target": TARGET, "peer_id": PEER, "mode": "realtime",
               "types": "photo", "realtime_epoch": "busy"}
        ledger.start_realtime(ACCOUNT, PEER, "busy", 1)
        app = make_app(tmp_path, client, [row])
        worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            await asyncio.wait_for(client.catchup_entered.wait(), timeout=3)
            await client.push(2)
            await eventually(lambda: busy and ledger.pending_count() == 1)
            (mid, error), = busy
            assert mid == 2 and RealtimeMonitor._sqlite_busy(error)
            assert not client.downloads and not ledger.contains(PEER, 2)
            client.release_catchup.set()
            await eventually(lambda: ledger.contains(PEER, 2))
            assert client.lookups == client.downloads == [2]
            assert ledger.pending_count() == 0
        finally:
            client.release_catchup.set()
            await stop_monitor(app, worker)

    with closing(DownloadHistory(path)) as ledger:
        asyncio.run(run(ledger))


def test_live_bytes_reach_cache_while_sqlite_enqueue_is_blocked(tmp_path, monkeypatch):
    from tgdl.temp_cleanup import CACHE_DIR

    path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))
    entered, resume = threading.Event(), threading.Event()
    commit = DownloadHistory.commit_realtime

    def delayed(self, account, peer, epoch, completed, items, *, observed=None, **options):
        if observed is not None:
            entered.set()
            assert resume.wait(5)
        return commit(self, account, peer, epoch, completed, items, observed=observed, **options)

    monkeypatch.setattr(DownloadHistory, "commit_realtime", delayed)

    async def run():
        client = OfflineTelegram({1: post(1)})
        row = {"target": TARGET, "peer_id": PEER, "mode": "realtime",
               "types": "photo", "realtime_epoch": "cache"}
        app = make_app(tmp_path, client, [row])
        worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        ledger = DownloadHistory(path)
        ledger.start_realtime(ACCOUNT, PEER, "cache", 1)
        try:
            await eventually(lambda: PEER in app._realtime_ready)
            client.server[2] = post(2)
            await client.push(2)
            await eventually(lambda: entered.is_set() and client.downloads == [2])
            root = app.settings.download_dir
            assert any(p.read_bytes() == payload(2) for p in (root / CACHE_DIR).rglob("*.jpg"))
            assert not ledger.contains(PEER, 2)
            assert not client.lookups
            resume.set()
            await eventually(lambda: ledger.contains(PEER, 2))
            await eventually(lambda: not list((root / CACHE_DIR).rglob("*.jpg")))
        finally:
            resume.set()
            await stop_monitor(app, worker)
            ledger.close()
    asyncio.run(run())


def test_two_accounts_can_concurrently_download_one_push_but_publish_once(tmp_path):
    from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
    from tgdl.realtime_runtime import FreshPush, transfer_push
    from tgdl.temp_cleanup import CACHE_DIR

    async def run():
        path = tmp_path / "history.sqlite3"
        root = tmp_path / "files"
        ledger = DownloadHistory(path)
        job = PendingMedia(PEER, 99, TARGET, "Joined test", "photo", "20261201_99")
        row = {"target": TARGET, "peer_id": PEER, "mode": "realtime",
               "types": "photo", "realtime_epoch": "race"}
        slots = SlotCoordinator()
        slots.configure(make_plan([("a", 1, [row]), ("b", 1, [row])]))
        both_staged = asyncio.Event()
        release_a, release_b = asyncio.Event(), asyncio.Event()
        staged = []
        progress = {"a": [], "b": []}

        class Held(OfflineTelegram):
            def __init__(self, gate):
                super().__init__({})
                self.gate = gate

            async def download_media(self, message, **kwargs):
                path = await super().download_media(message, **kwargs)
                staged.append(Path(path))
                if len(staged) == 2:
                    both_staged.set()
                await self.gate.wait()
                return path

        tasks = []
        try:
            for account, release in (("a", release_a), ("b", release_b)):
                ledger.start_realtime(account, PEER, "race", 98)
                ledger.commit_realtime(account, PEER, "race", 99, [job])
                durable = asyncio.Event()
                durable.set()
                push = FreshPush(row, job, post(99), GROUP, 0, asyncio.get_running_loop().time(), durable)
                tasks.append(asyncio.create_task(transfer_push(
                    push, ready=SimpleNamespace(valid=lambda _: True), slots=slots,
                    client=Held(release), account=account, path=path, root=root,
                    flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                    on_saved=lambda *_: None, log=lambda *_: None,
                    on_progress=lambda *event, owner=account: progress[owner].append(event),
                )))
            await asyncio.wait_for(both_staged.wait(), 3)
            assert len({p.parent for p in staged}) == 2
            assert all(CACHE_DIR in p.parts for p in staged)
            assert not ledger.contains(PEER, 99)
            release_b.set()
            await asyncio.wait_for(tasks[1], 3)
            assert ledger.contains(PEER, 99)
            release_a.set()
            await asyncio.wait_for(tasks[0], 3)
            files = published_photos(root)
            assert len(files) == 1 and files[0].read_bytes() == payload(99)
            assert ledger._connection.execute("""SELECT account_id, source_kind, source_id, peer_id,
                message_id, saved_bytes FROM download_completion_events""").fetchall() == [
                    ("b", "realtime", PEER, PEER, 99, len(payload(99)))]
            assert [progress[a][-1][4] for a in ("a", "b")] == ["已跳过", "完成"]
            for events in progress.values():
                assert {e[0] for e in events} == {f"{PEER}:99:{job.base}"}
                assert {e[1] for e in events} == {f"{job.title} / {job.base}"}
            await eventually(lambda: not list((root / CACHE_DIR).rglob("*.jpg")))
        finally:
            release_a.set()
            release_b.set()
            await asyncio.gather(*tasks, return_exceptions=True)
            ledger.close()
    asyncio.run(run())


def test_fresh_expired_reference_falls_back_to_durable_lookup(tmp_path, monkeypatch):
    from telethon.errors import FileReferenceExpiredError

    path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))

    class Expired(OfflineTelegram):
        failures = 0

        async def download_media(self, message, **kwargs):
            if message.id == 2 and not self.lookups:
                self.failures += 1
                raise FileReferenceExpiredError(request=None)
            return await super().download_media(message, **kwargs)

    async def run():
        client = Expired({1: post(1)})
        row = {"target": TARGET, "peer_id": PEER, "mode": "realtime",
               "types": "photo", "realtime_epoch": "ref"}
        app = make_app(tmp_path, client, [row])
        ledger = DownloadHistory(path)
        ledger.start_realtime(ACCOUNT, PEER, "ref", 1)
        worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            await eventually(lambda: PEER in app._realtime_ready)
            client.server[2] = post(2)
            with fresh_admission(monkeypatch, app._realtime_ready, 2):
                await client.push(2)
                await eventually(lambda: ledger.contains(PEER, 2))
            assert client.failures == 1
            assert client.lookups == [2]
            assert client.downloads == [2]
        finally:
            await stop_monitor(app, worker)
            ledger.close()

    asyncio.run(run())


def test_publication_survives_failed_db_commit_across_account_roots(tmp_path, monkeypatch):
    from tgdl.downloader import _publish_noclobber
    import pytest

    db = tmp_path / "history.sqlite3"
    job = PendingMedia(PEER, 99, TARGET, "test", "photo", "img")
    staged_a, staged_b = tmp_path / "cache-a", tmp_path / "cache-b"
    staged_a.write_bytes(b"media")
    staged_b.write_bytes(b"media")
    first, second = tmp_path / "a" / "img.jpg", tmp_path / "b" / "img.jpg"
    first.parent.mkdir()
    second.parent.mkdir()
    history = DownloadHistory(db)
    for account in ("a", "b"):
        history.start_realtime(account, PEER, "epoch", 98)
        history.commit_realtime(account, PEER, "epoch", 99, [job])
    real_record = history._record_saved_locked

    def cannot_commit(*args):
        real_record(*args)
        raise sqlite3.OperationalError("simulated failure before commit")

    monkeypatch.setattr(history, "_record_saved_locked", cannot_commit)
    try:
        with pytest.raises(sqlite3.OperationalError):
            history.publish_realtime_media(
                job, "a", "epoch", "photos", 5, staged_a, lambda: first, _publish_noclobber,
            )
        assert first.read_bytes() == b"media"
        assert not history.contains(PEER, 99)
    finally:
        history.close()
    staged_a.unlink(missing_ok=True)

    history = DownloadHistory(db)
    try:
        assert history.publish_realtime_media(
            job, "b", "epoch", "photos", 5, staged_b, lambda: second, _publish_noclobber,
        ) == (first, False)
        assert history.contains(PEER, 99)
        assert not second.exists()
        first.unlink()  # User moved the completed file out for archiving.
        assert history.publish_realtime_media(
            job, "b", "epoch", "photos", 5, staged_b, lambda: second, _publish_noclobber,
        ) == (first, False)
        assert not second.exists()
    finally:
        history.close()


def test_publication_does_not_adopt_unrelated_same_size_file(tmp_path):
    from tgdl.downloader import _publish_noclobber
    import pytest

    history = DownloadHistory(tmp_path / "history.sqlite3")
    job = PendingMedia(PEER, 99, TARGET, "test", "photo", "img")
    first, second, source = [tmp_path / name for name in ("a.jpg", "b.jpg", "cache")]
    source.write_bytes(b"media")
    try:
        for account in ("a", "b"):
            history.start_realtime(account, PEER, "epoch", 98)
        def occupy_destination(_, dest):
            dest.write_bytes(b"other")
            raise FileExistsError(dest)
        with pytest.raises(FileExistsError):
            history.publish_realtime_media(
                job, "a", "epoch", "photos", 5, source, lambda: first, occupy_destination,
            )
        assert history.publish_realtime_media(
            job, "b", "epoch", "photos", 5, source, lambda: second, _publish_noclobber,
        ) == (second, True)
        assert first.read_bytes() == b"other"
        assert second.read_bytes() == b"media"
    finally:
        history.close()
