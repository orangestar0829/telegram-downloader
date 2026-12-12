import asyncio, sqlite3, time, threading
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
import pytest
from telethon.errors import FloodWaitError
from tgdl import gui, multi_runtime, monitor_flow, downloader
from tgdl.accounts import AccountRegistry
from tgdl.config import update_env
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor import configure_monitor_mode, save_channels
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.realtime_runtime import FreshPush, transfer_push
from tgdl.slots import SlotCoordinator, make_plan
from tests.test_realtime_lifecycle import (
    PEER,
    TARGET,
    GROUP,
    post,
    OfflineTelegram,
    ACCOUNT,
    make_app,
    eventually,
    published_photos,
    stop_monitor,
)
from tests.test_throttle_workers import setup_workers, LIVE_JOB


def row(peer=PEER):
    return dict(
        peer_id=peer,
        target=f"@p{peer}",
        enabled=True,
        minutes=5,
        types="photo",
        mode="realtime",
        realtime_epoch="epoch",
    )


def test_server_wait_and_late_duplicate(tmp_path, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr("tgdl.history.time.time", lambda: now[0])
    db = tmp_path / "ledger"
    job = PendingMedia(PEER, 99, TARGET, "test", "photo", "img")

    def expiration():
        with closing(sqlite3.connect(db)) as con:
            return con.execute("select retry_after from account_attempt_backoff").fetchone()[0]

    async def scenario():
        slots = SlotCoordinator()
        item = row()
        slots.configure(make_plan([("a", 1, [item])]))
        calls = []

        class Client(OfflineTelegram):
            async def download_media(self, message, **opts):
                calls.append(message.id)
                if message.id == 99:
                    raise FloodWaitError(request=None, capture=180)
                return await super().download_media(message, **opts)

        async def send(mid):
            j = PendingMedia(PEER, mid, TARGET, "test", "photo", "img")
            d = asyncio.Event()
            d.set()
            push = FreshPush(item, j, post(mid), GROUP, 0, 0, d)
            await transfer_push(
                push,
                ready=SimpleNamespace(valid=lambda _: True),
                slots=slots,
                client=Client({}),
                account="a",
                path=db,
                root=tmp_path / "media",
                flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                on_saved=lambda *_: None,
                on_progress=lambda *_: None,
                log=lambda *_: None,
            )

        with closing(DownloadHistory(db)) as h:
            h.start_realtime("a", PEER, "epoch", 98)
            h.commit_realtime("a", PEER, "epoch", 99, [job])
            await send(99)
            first = expiration()
            now[0] += 1
            assert h.try_claim("a", PEER, 99) is None
            await send(99)
            assert calls == [99]
            h.defer_realtime_push("a", PEER, 99, 60)
            assert (first, expiration()) == (1180, 1180)
            assert h.mark_saved(PEER, 100, "photos", tmp_path / "archived.jpg")
            await send(100)
            assert calls == [99]
            assert not list((tmp_path / "media").rglob("*.jpg"))

            stopped = PendingMedia(PEER, 101, TARGET, "test", "photo", "101")
            h.commit_realtime("a", PEER, "epoch", 101, [stopped])
            for round_number in range(1, 5):
                token = h.try_claim("a", PEER, 101)
                result = h.finish_media_timeout("a", PEER, 101, token=token)
                assert result.rounds == round_number
                await send(101)
                assert calls == [99]
                if result.delay_seconds is not None:
                    now[0] += result.delay_seconds + 1
            assert [job.message_id for job in h.stopped_media_downloads()] == [101]
            assert h.retry_stopped_media(PEER, 101)
            await send(101)
            assert calls == [99, 101]
            assert h.contains(PEER, 101)

    asyncio.run(scenario())


@pytest.mark.parametrize("account", ["default", "secondary"])
@pytest.mark.parametrize("channel_ready", [True, False])
def test_committed_file_is_recovered_before_telegram(tmp_path, monkeypatch, account, channel_ready):
    app, owner, db, env, launch, stop, _ = setup_workers(
        account, tmp_path, monkeypatch, include_live=True
    )
    client = owner.client
    if not channel_ready:
        owner._realtime_ready = set()

    async def missing(_entity, ids):
        polls.append(ids)
        return None

    client.get_messages = missing
    polls = []
    peer = LIVE_JOB.peer_id
    mid = LIVE_JOB.message_id
    live = next(
        r
        for r in (app._monitored if account == "default" else owner._channels())
        if r["peer_id"] == peer
    )
    live["realtime_epoch"] = "epoch"
    slots = owner._slots
    slots.configure(make_plan([(account, 2, [live])]))
    staged = tmp_path / "stage"
    staged.write_bytes(b"photo")
    final = tmp_path / "complete.mp4"
    with closing(DownloadHistory(db)) as h:
        h.start_realtime(account, peer, "epoch", mid - 1)
        h.commit_realtime(account, peer, "epoch", mid, [LIVE_JOB])

        def interrupt(src, dst):
            downloader._publish_noclobber(src, dst)
            raise sqlite3.OperationalError("interrupted before commit")

        with pytest.raises(sqlite3.OperationalError):
            h.publish_realtime_media(
                LIVE_JOB, account, "epoch", "videos", 5, staged, lambda: final, interrupt
            )
        assert not h.contains(peer, mid)

    async def scenario():
        app.loop = SimpleNamespace(loop=asyncio.get_running_loop())
        task = launch()
        try:
            for _ in range(100):
                with closing(DownloadHistory(db)) as h:
                    if h.contains(peer, mid):
                        break
                if task.done():
                    task.result()
                await asyncio.sleep(0.02)
            assert not polls
        finally:
            stop()
            await asyncio.wait_for(task, 4)

    asyncio.run(scenario())
    with closing(DownloadHistory(db)) as h:
        assert h.contains(peer, mid)
        assert final.read_bytes() == b"photo"


def test_config_cross_account_effects(tmp_path, monkeypatch):
    app = object.__new__(gui._App)
    app._account_registry = reg = AccountRegistry(tmp_path)
    second = reg.add("test")
    update_env({"media_concurrency": "1"}, reg.env_path(second.id))
    rows = [row(i) for i in range(1, 4)]
    save_channels(rows, reg.monitor_path(second.id))
    assert len(app._slot_plan().streams[second.id]) == 3
    app._selected_view_account = lambda: second.id
    for edit in ([{**rows[0], "enabled": False}, *rows[1:]], rows[1:]):
        save_channels(rows, reg.monitor_path(second.id))
        app._save_visible_monitors(edit, edit=app._visible_monitor_edit())
        assert len(app._slots.streams(second.id)) == 2
        with pytest.raises(ValueError, match="需要 3 个"):
            app._save_visible_monitors(rows, edit=app._visible_monitor_edit())
    update_env({"realtime_extra_slots": "9"}, reg.env_path(second.id))
    save_channels([row(8)], reg.monitor_path("default"))
    for account in (None, "default"):
        plan = app._slot_plan(account)
        assert plan.extras[second.id] == 0 and plan.extras["default"] == 3
        assert len(plan.streams["default"]) == 1


@pytest.mark.parametrize("account", ["default", "secondary"])
def test_extra_permit_does_not_stall_durable_job(tmp_path, monkeypatch, account):
    app, owner, db, env, launch, stop, module = setup_workers(
        account, tmp_path, monkeypatch, include_live=True
    )
    hooks = gui if account == "default" else multi_runtime
    slots = owner._slots
    with closing(DownloadHistory(db)) as h:
        h.start_realtime(account, 200, "epoch", 10)
        h.commit_realtime(account, 200, "epoch", 11, [LIVE_JOB])

        async def run():
            gate = asyncio.Event()
            phase = asyncio.Event()
            fetch = asyncio.Event()
            registered = app._monitored if account == "default" else owner._channels()
            fake_live = next(r for r in registered if r["peer_id"] == 200)
            slots.configure(make_plan([(account, 2, [fake_live])]))

            class Governor(monitor_flow.MonitorAutoThrottle):
                @property
                def effective_workers(self):
                    return 1

            monkeypatch.setattr(monitor_flow, "MonitorAutoThrottle", Governor)
            key = (200, 12)
            granted = False

            def next_push(*_):
                nonlocal granted
                if granted:
                    return
                base = slots.acquire(account, 1, 200, file_key=(200, 13))
                assert base
                extra = slots.acquire(account, 1, 200, file_key=key, extra=True)
                slots.release(base)
                assert extra and slots.available(account, 1, 200, file_key=(200, 11))
                granted = True
                return (
                    key,
                    extra,
                    SimpleNamespace(
                        job=PendingMedia(200, 12, "@live", "live", "video", "12"), item=fake_live
                    ),
                )

            async def held(*_, **__):
                phase.set()
                await gate.wait()

            async def fetch_message(_entity, ids):
                if ids == 11:
                    fetch.set()
                return None

            owner.client.get_messages = fetch_message
            monkeypatch.setattr(hooks, "start_fresh", next_push)
            monkeypatch.setattr(hooks, "transfer_push", held)
            app.loop = SimpleNamespace(loop=asyncio.get_running_loop())
            task = launch()
            try:
                await asyncio.wait_for(phase.wait(), 2)
                await asyncio.wait_for(fetch.wait(), 2)
                assert not gate.is_set()
            finally:
                gate.set()
                stop()
                await asyncio.wait_for(task, 4)

        asyncio.run(run())


def test_switch_replays_image_instead_of_advancing_on_stale_writer(tmp_path, monkeypatch):
    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))
    started, released, written = threading.Event(), threading.Event(), threading.Event()
    original = DownloadHistory.commit_realtime

    def commit(self, account, peer, epoch, completed, items, *, observed=None, **options):
        if completed == 2 and observed == {2} and not items:
            started.set()
            assert released.wait(5)
            result = original(
                self, account, peer, epoch, completed, items, observed=observed, **options
            )
            written.set()
            return result
        return original(self, account, peer, epoch, completed, items, observed=observed, **options)

    monkeypatch.setattr(DownloadHistory, "commit_realtime", commit)

    async def run():
        old = {**row(), "target": TARGET, "types": "video"}
        new = {**old, "types": "photo"}
        configure_monitor_mode(new, old, "realtime", [])
        assert new["realtime_epoch"] == old["realtime_epoch"]
        c = OfflineTelegram({1: post(1)})
        app = make_app(tmp_path, c, [old])
        with closing(DownloadHistory(db)) as h:
            h.start_realtime(ACCOUNT, PEER, "epoch", 1)
            task = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
            try:
                await eventually(lambda: PEER in app._realtime_ready)
                c.server[2] = post(2)
                await c.push(2)
                assert await asyncio.to_thread(started.wait, 3)
                app._monitored = [new]
                app._slots.configure(make_plan([(ACCOUNT, 1, [new])]))
                assert PEER not in app._realtime_ready
                released.set()
                assert await asyncio.to_thread(written.wait, 3)
                await eventually(lambda: PEER in app._realtime_ready)
                await eventually(lambda: h.contains(PEER, 2))
                c.server[3] = post(3)
                await c.push(3)
                await eventually(lambda: h.contains(PEER, 3))
                assert c.downloads == [2, 3]
            finally:
                released.set()
                await stop_monitor(app, task)

    asyncio.run(run())


def test_graceful_stop_publishes_complete_staged_file(tmp_path, monkeypatch):
    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    entering, release = threading.Event(), threading.Event()
    original = DownloadHistory.commit_realtime

    def commit(self, account, peer, epoch, completed, items, *, observed=None, **options):
        if completed == 2:
            entering.set()
            assert release.wait(6)
        return original(self, account, peer, epoch, completed, items, observed=observed, **options)

    monkeypatch.setattr(DownloadHistory, "commit_realtime", commit)

    async def run():
        r = {**row(), "target": TARGET}
        staged = []

        class Client(OfflineTelegram):
            async def download_media(self, message, **opts):
                path = await super().download_media(message, **opts)
                staged.append(Path(path))
                return path

        c = Client({1: post(1)})
        app = make_app(tmp_path, c, [r])
        app._monitor_job = None
        app._monitor_refresh = lambda: None
        with closing(DownloadHistory(db)) as h:
            h.start_realtime(ACCOUNT, PEER, "epoch", 1)
            worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
            await eventually(lambda: PEER in app._realtime_ready)
            c.server[2] = post(2)
            await c.push(2)
            try:
                await eventually(
                    lambda: entering.is_set() and len(staged) == 1 and staged[0].is_file()
                )
                before = time.monotonic()
                app._stop_primary_monitor()
                await eventually(lambda: not c.handlers)
                c.server[3] = post(3)
                await c.push(3)
                release.set()
                await asyncio.wait_for(worker, 26)
                elapsed = time.monotonic() - before
                ids = [x.message_id for x in h.pending_for_target(TARGET)]
                assert elapsed < 5 and not ids
                assert h.contains(PEER, 2)
                assert len(published_photos(app.settings.download_dir)) == 1
                await eventually(lambda: not staged[0].exists())
                assert c.downloads == [2]
            finally:
                release.set()
                if not worker.done():
                    await stop_monitor(app, worker)

    asyncio.run(run())


def test_local_recovery_never_adopts_wrong_file_or_interrupts_live_claim(tmp_path):
    stage, final = tmp_path / "stage", tmp_path / "final.jpg"
    stage.write_bytes(b"photo")
    job = PendingMedia(PEER, 123, TARGET, "test", "photo", "123")
    with closing(DownloadHistory(tmp_path / "ledger")) as h:
        h.start_realtime("a", PEER, "epoch", 122)
        h.commit_realtime("a", PEER, "epoch", 123, [job])

        def interrupt(src, dst):
            downloader._publish_noclobber(src, dst)
            raise sqlite3.OperationalError("interrupted before commit")

        with pytest.raises(sqlite3.OperationalError):
            h.publish_realtime_media(job, "a", "epoch", "photos", 5, stage, lambda: final, interrupt)

        token = h.try_claim("a", PEER, 123)
        assert token is not None
        assert not h.recover_local_realtime_publications()
        assert h.has_live_claim(PEER, 123)
        h.release_claim("a", PEER, 123, token=token)
        final.write_bytes(b"incomplete replacement")
        assert not h.recover_local_realtime_publications()
        assert not h.contains(PEER, 123)
        assert final.read_bytes() == b"incomplete replacement"


@pytest.mark.parametrize("replace_intent", [False, True])
def test_slow_local_recovery_does_not_block_unrelated_enqueue(tmp_path, monkeypatch, replace_intent):
    from concurrent.futures import ThreadPoolExecutor

    with closing(DownloadHistory(tmp_path / "ledger")) as recovery, closing(
        DownloadHistory(tmp_path / "ledger", busy_timeout_ms=25)
    ) as other:
        stage, final = tmp_path / "stage", tmp_path / "final.jpg"
        stage.write_bytes(b"photo")
        job = PendingMedia(PEER, 123, TARGET, "test", "photo", "123")
        recovery.start_realtime("a", PEER, "epoch", 122)
        recovery.commit_realtime("a", PEER, "epoch", 123, [job])
        other.start_realtime("b", PEER + 1, "other", 0)

        def interrupt(src, dst):
            downloader._publish_noclobber(src, dst)
            raise sqlite3.OperationalError("interrupted before commit")

        with pytest.raises(sqlite3.OperationalError):
            recovery.publish_realtime_media(job, "a", "epoch", "photos", 5, stage, lambda: final, interrupt)

        actual = recovery._file_identity
        probing, release = threading.Event(), threading.Event()

        def slow(path):
            probing.set()
            assert release.wait(5)
            return actual(path)

        monkeypatch.setattr(recovery, "_file_identity", slow)
        unrelated = PendingMedia(PEER + 1, 1, "@other", "other", "photo", "1")
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(recovery.recover_local_realtime_publications)
            try:
                assert probing.wait(5)
                assert other.commit_realtime("b", PEER + 1, "other", 1, [unrelated]) == (1, 1)
                assert other.pending_for_peer(PEER + 1, account_id="b") == [unrelated]
                if replace_intent:
                    with closing(sqlite3.connect(tmp_path / "ledger", timeout=0.025)) as db, db:
                        db.execute("UPDATE realtime_publication SET token='different' WHERE peer_id=?", (PEER,))
            finally:
                release.set()
            assert result.result(timeout=5) == ([] if replace_intent else [(PEER, 123)])
        assert other.contains(PEER, 123) is not replace_intent


@pytest.mark.parametrize("missing", [False, True])
def test_first_push_media_timeout_uses_durable_recheck(tmp_path, missing):
    from tgdl.monitor_rpc import MediaFetchTimeout

    async def run():
        path = tmp_path / "ledger"
        slots = SlotCoordinator()
        item = row()
        slots.configure(make_plan([(account, 1, [item]) for account in ("a", "b")]))
        durable = asyncio.Event()
        both = asyncio.Event()
        sends, checks, logs = [], [], []

        class Stalled:
            async def download_media(self, message, **kwargs):
                sends.append(message.id)
                if missing or len(sends) == 2:
                    both.set()
                await asyncio.wait_for(both.wait(), 5)
                raise MediaFetchTimeout("offline")

            async def get_messages(self, entity, ids):
                checks.append(ids)
                return None if missing else post(ids)

        job = PendingMedia(PEER, 99, TARGET, "test", "photo", "99")
        push = FreshPush(item, job, post(99), GROUP, 0, time.monotonic(), durable)

        async def attempt(account):
            await transfer_push(
                push, ready=SimpleNamespace(valid=lambda _: True), slots=slots, client=Stalled(),
                account=account, path=path, root=tmp_path / "media",
                flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                on_saved=lambda *_: None, on_progress=lambda *_: None, log=logs.append,
            )

        with closing(DownloadHistory(path)) as h:
            for account in ("a", "b"):
                h.start_realtime(account, PEER, "epoch", 98)
                h.commit_realtime(account, PEER, "epoch", 99, [job])
            durable.set()
            if missing:
                await attempt("a")
            else:
                await asyncio.gather(attempt("a"), attempt("b"))
            count = 1 if missing else 2
            assert sends == [99] * count and checks == [99] * count

            with closing(sqlite3.connect(path)) as db:
                rounds = db.execute("SELECT rounds, fallback_from FROM media_timeout_retry").fetchall()
                misses = db.execute("SELECT misses FROM account_unreadable_media").fetchall()
            if missing:
                assert rounds == [] and misses == [(1,)]
                blocked = "a"
            else:
                assert len(rounds) == 1 and rounds[0][0] == 1 and misses == []
                blocked = rounds[0][1]
            await attempt(blocked)
            assert sends == [99] * count
            assert h.try_claim(blocked, PEER, 99) is None
            assert not h.active_claims()

    asyncio.run(run())


@pytest.mark.parametrize("account", ["default", "secondary"])
@pytest.mark.parametrize("sweep", [True, False])
def test_slow_recovery_does_not_block_unrelated_download(tmp_path, monkeypatch, account, sweep):
    from tests.test_throttle_workers import ORDINARY_JOB

    app, owner, path, env, launch, stop, mod = setup_workers(
        account, tmp_path, monkeypatch, include_live=True,
    )
    entered, release = threading.Event(), threading.Event()
    calls = []
    with closing(DownloadHistory(path)) as h:
        h.enqueue_media([ORDINARY_JOB])
        if not sweep:
            item = (app._monitored if account == "default" else owner._channels())[-1]
            item["realtime_epoch"] = "epoch"
            owner._slots.configure(make_plan([(account, 2, [item])]))
            h.start_realtime(account, LIVE_JOB.peer_id, "epoch", LIVE_JOB.message_id - 1)
            h.commit_realtime(account, LIVE_JOB.peer_id, "epoch", LIVE_JOB.message_id, [LIVE_JOB])
            stage, final = tmp_path / "stage", tmp_path / "final.mp4"
            stage.write_bytes(b"video")

            def interrupt(src, dst):
                downloader._publish_noclobber(src, dst)
                raise sqlite3.OperationalError("interrupted before commit")

            with pytest.raises(sqlite3.OperationalError):
                h.publish_realtime_media(
                    LIVE_JOB, account, "epoch", "videos", 5, stage, lambda: final, interrupt,
                )

    if sweep:
        # Simulate an intent whose disk remains unavailable, but no lookup of
        # that intent is required for the ordinary queued download.
        monkeypatch.setattr(DownloadHistory, "publication_intents",
                            lambda self: [(200, 50, "intent", str(tmp_path / "offline"), "id", "videos", account)])

        def hold_sweep(self, intent):
            entered.set()
            assert release.wait(5)
            return None

        monkeypatch.setattr(DownloadHistory, "_verify_local_intent", hold_sweep)
    else:
        # Isolate the claimed path; the independent batch path is tested separately.
        monkeypatch.setattr(DownloadHistory, "publication_intents", lambda self: [])
        original = DownloadHistory._file_identity

        def hold_stat(path):
            if path == final:
                entered.set()
                assert release.wait(5)
            return original(path)
        monkeypatch.setattr(DownloadHistory, "_file_identity", staticmethod(hold_stat))

    async def run():
        downloaded = asyncio.Event()

        async def download(client, message, *args, **kwargs):
            calls.append(message.id)
            downloaded.set()

        monkeypatch.setattr(mod, "_download_with_retry", download)
        task = launch()
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            with closing(DownloadHistory(path, busy_timeout_ms=100)) as queue:
                queue.start_realtime("other", PEER + 1, "other", 0)
                assert queue.commit_realtime("other", PEER + 1, "other", 1, []) == (0, 1)
            await asyncio.wait_for(downloaded.wait(), 3)
            assert calls == [ORDINARY_JOB.message_id]
        finally:
            release.set()
            stop()
            await asyncio.wait_for(task, 5)

    asyncio.run(run())


@pytest.mark.parametrize("outcome", ["saved", "ordinary_error", "timeout"])
@pytest.mark.parametrize("b_finishes_first", [False, True])
def test_push_timeout_survives_another_accounts_durable_lease(tmp_path, outcome, b_finishes_first):
    from tgdl.realtime_runtime import finish_push_timeout

    async def run():
        path = tmp_path / "ledger"
        slots = SlotCoordinator()
        item = row()
        slots.configure(make_plan([("a", 1, [item])]))
        durable = asyncio.Event()
        durable.set()
        began, recheck = asyncio.Event(), asyncio.Event()
        logs = []

        class Client:
            async def get_messages(self, entity, ids):
                began.set()
                await recheck.wait()
                return post(ids)

        job = PendingMedia(PEER, 99, TARGET, "test", "photo", "99")
        push = FreshPush(item, job, post(99), GROUP, 0, time.monotonic(), durable)

        with closing(DownloadHistory(path)) as h:
            h.start_realtime("a", PEER, "epoch", 98)
            h.commit_realtime("a", PEER, "epoch", 99, [job])
            token = h.try_claim("b", PEER, 99)
            assert token and h.begin_media_transfer("b", PEER, 99, token=token)
            task = asyncio.create_task(
                finish_push_timeout(push, slots, Client(), "a", path, time.time(), logs.append)
            )

            def finish_b():
                if outcome == "saved":
                    assert h.mark_claim_saved("b", PEER, 99, "photos", tmp_path / "done.jpg", token=token)
                elif outcome == "ordinary_error":
                    assert h.release_claim("b", PEER, 99, token=token, cooldown=60)
                else:
                    assert h.finish_media_timeout("b", PEER, 99, token=token).rounds == 1

            try:
                await asyncio.wait_for(began.wait(), 3)
                if b_finishes_first:
                    finish_b()
                recheck.set()
                await asyncio.wait_for(task, 3)
                if not b_finishes_first:
                    assert h.has_live_claim(PEER, 99)
                    assert h.begin_media_transfer("b", PEER, 99, token=token)
                    finish_b()
            finally:
                recheck.set()
                await asyncio.gather(task, return_exceptions=True)
            with closing(sqlite3.connect(path)) as db:
                retry = db.execute("SELECT rounds FROM media_timeout_retry").fetchall()
            if outcome == "saved":
                assert retry == [] and h.contains(PEER, 99)
            else:
                assert retry == [(1,)] and not h.contains(PEER, 99)
                assert not DownloadHistory.may_start_realtime_push(path, "a", PEER, 99, 5)
                assert h.try_claim("a", PEER, 99) is None

    asyncio.run(run())
