"""Each monitor attempt owns only its individual SQLite lease token."""

import asyncio
import threading
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from telethon.tl.types import Channel, ChatPhotoEmpty

from tgdl import downloader, gui, history as history_module, multi_runtime
from tgdl.accounts import Account, AccountRegistry
from tgdl.history import DownloadHistory, PendingMedia


def monitor_worker(account_id, tmp_path, monkeypatch, db, dispatch=None, *,
                   ssd=None, slots=None, progress=None, saved=None):
    class Client:
        async def get_messages(self, _entity, ids):
            now = datetime.now(timezone.utc)
            if ssd is None:
                return SimpleNamespace(id=ids, date=now)
            from telethon.tl.types import Document, DocumentAttributeFilename, MessageMediaDocument
            media = MessageMediaDocument(document=Document(
                ids, 1, b"ref", now, "video/mp4", len(_HANDOFF_PAYLOAD), 1,
                [DocumentAttributeFilename("test.mp4")],
            ))
            return SimpleNamespace(id=ids, date=now, media=media)

        def iter_download(self, *_args, **_kwargs):
            raise AssertionError("the offline transport should be injected")

    async def resolve(_client, _target):
        return Channel(123, "Shared", ChatPhotoEmpty(), None, megagroup=True)

    settings = SimpleNamespace(
        download_dir=tmp_path, temp_download_dir=ssd,
        media_speed_kib=0, media_concurrency=1, media_retries=0, chunk_concurrency=1,
    )
    channels = [
        {"target": "@shared", "peer_id": 123, "enabled": True, "types": "video"},
    ]
    if account_id == "default":
        app = object.__new__(gui._App)
        app.client = Client()
        app.settings = settings
        app._monitored = channels
        app._download_future = None
        app._monitor_download_stop = threading.Event()
        if dispatch is not None:
            app._realtime_ready = dispatch
        app._monitor_progress_state = lambda *_: None
        app._update_download_progress = progress or (lambda *_: None)
        app._log_download = saved or (lambda *_: None)
        if slots is not None:
            app._slots = slots

        async def ready():
            pass

        app._ensure_client = ready
        monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))
        monkeypatch.setattr(gui, "resolve_channel", resolve)
        return gui, downloader, app._monitor_download_worker(1, 0, 1), app._monitor_download_stop.set

    runtime = multi_runtime.AccountMonitorRuntime(
        Account(account_id, "Secondary"), AccountRegistry(tmp_path),
        ask=None, on_log=lambda *_: None, on_saved=(lambda _, line: saved(line)) if saved else (lambda *_: None),
        on_progress=progress or (lambda *_: None),
    )
    runtime.client = Client()
    if slots is not None:
        runtime._slots = slots
    if dispatch is not None:
        runtime._realtime_ready = dispatch
    assert runtime.start_monitoring()
    runtime.peer_by_target["@shared"] = 123
    monkeypatch.setattr(runtime, "_channels", lambda: channels)
    monkeypatch.setattr(multi_runtime, "resolve_channel", resolve)
    monkeypatch.setattr(multi_runtime, "classify_message", lambda _: "video")
    monkeypatch.setattr(multi_runtime, "read_env_values", lambda _: {
        "media_concurrency": "1", "media_retries": "0",
        "chunk_concurrency": "1", "media_speed_kib": "0",
    })
    return multi_runtime, multi_runtime, runtime._download_loop(settings), runtime.stop


@pytest.mark.parametrize("account_id", ["default", "other"])
@pytest.mark.parametrize("already_committed", [False, True])
def test_monitor_heartbeat_distinguishes_lost_lease_from_committed_cleanup(
    tmp_path, monkeypatch, account_id, already_committed,
):
    db = tmp_path / "tgdl_download_history.sqlite3"
    module, download_module, worker_coro, stop = monitor_worker(account_id, tmp_path, monkeypatch, db)
    clock = SimpleNamespace(now=0)
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(history_module, "time", SimpleNamespace(time=lambda: 1000 + clock.now))
    history = DownloadHistory(db)
    history.enqueue_media([PendingMedia(123, 1, "@shared", "shared", "video", "1")])
    first_started, first_cancelled, first_release, second_saved = [asyncio.Event() for _ in range(4)]
    tokens = {}
    heartbeat = asyncio.Event()
    renew = DownloadHistory.renew_claim

    def observe_renew(self, owner, peer, mid, *, token, **kwargs):
        if mid == 1:
            heartbeat.set()
        return renew(self, owner, peer, mid, token=token, **kwargs)

    monkeypatch.setattr(DownloadHistory, "renew_claim", observe_renew)

    async def download(_client, message, _folder, base, stats, *,
                       peer_id, history, claim_token, on_claim_committed, **_):
        tokens[message.id] = claim_token
        if message.id == 1:
            if already_committed:
                assert history.mark_claim_saved(
                    account_id, peer_id, message.id, "video", Path(base), token=claim_token
                )
                on_claim_committed()
            first_started.set()
            try:
                await first_release.wait()  # emulate an async resource teardown after committing
            except asyncio.CancelledError:
                first_cancelled.set()
                raise
            return Path(base)

        assert history.mark_claim_saved(
            account_id, peer_id, message.id, "video", Path(base), token=claim_token
        )
        on_claim_committed()
        second_saved.set()
        return Path(base)

    monkeypatch.setattr(download_module, "_download_with_retry", download)

    async def scenario():
        worker = asyncio.create_task(worker_coro)
        try:
            await asyncio.wait_for(first_started.wait(), 3)
            clock.now = 601
            if already_committed:
                assert history.contains(123, 1)
                # Observe that the worker has cycled through the heartbeat
                # while the already-committed transfer is still in teardown.
                seen_heartbeat_check = asyncio.Event()
                now_tick = module.time.monotonic

                def monitor_now():
                    seen_heartbeat_check.set()
                    return now_tick()

                monkeypatch.setattr(module.time, "monotonic", monitor_now)
                await asyncio.wait_for(seen_heartbeat_check.wait(), 3)
                assert not heartbeat.is_set()
                assert not first_cancelled.is_set()
                first_release.set()
            else:
                # This simulates another process acquiring the same job with
                # the same account identifier while the old worker was stalled.
                replacement = history.try_claim(account_id, 123, 1)
                assert replacement is not None and replacement != tokens[1]
                await asyncio.wait_for(first_cancelled.wait(), 3)
                assert heartbeat.is_set()
                assert history.owns_claim(account_id, 123, 1, token=replacement)
                assert not history.contains(123, 1)

            history.enqueue_media([PendingMedia(123, 2, "@shared", "shared", "video", "2")])
            await asyncio.wait_for(second_saved.wait(), 3)
            assert not worker.done()
            assert history.contains(123, 2)
            if not already_committed:
                assert history.owns_claim(account_id, 123, 1, token=replacement)
        finally:
            first_release.set()
            stop()
            await asyncio.wait_for(worker, 4)

    try:
        asyncio.run(scenario())
    finally:
        history.close()


@pytest.mark.parametrize("account_id", ["default", "other"])
def test_final_media_timeout_releases_slot_and_other_job_runs(tmp_path, monkeypatch, account_id):
    db = tmp_path / "tgdl_download_history.sqlite3"
    _, download_module, worker_coro, stop = monitor_worker(account_id, tmp_path, monkeypatch, db)
    history = DownloadHistory(db)
    jobs = [PendingMedia(123, mid, "@shared", "shared", "video", str(mid)) for mid in (1, 2)]
    history.enqueue_media(jobs)
    seen = []

    async def download(_client, message, _folder, base, stats, *,
                       peer_id, history, claim_token, on_claim_committed, **_):
        seen.append(message.id)
        if message.id == 1:
            stats.failed += 1
            stats.media_timeout = True
            return None
        assert history.mark_claim_saved(
            account_id, peer_id, message.id, "video", Path(base), token=claim_token
        )
        on_claim_committed()
        stop()
        return Path(base)

    monkeypatch.setattr(download_module, "_download_with_retry", download)
    try:
        asyncio.run(asyncio.wait_for(worker_coro, 10))
        assert seen == [1, 2]
        assert history.contains(123, 2)
        assert not history.has_live_claim(123, 1)
        assert history.pending_for_peer(123, account_id=account_id) == []
        assert history.pending_for_peer(123, account_id="eligible-alternate") == [jobs[0]]
    finally:
        history.close()


@pytest.mark.parametrize("account_id", ["default", "other"])
def test_ordinary_completion_wakes_next_file_without_polling(tmp_path, monkeypatch, account_id):
    from tgdl.realtime_runtime import RealtimeDispatch

    class WithoutPoll(RealtimeDispatch):
        def __init__(self):
            super().__init__()
            self.waiting = asyncio.Event()

        async def wait(self, _delay):
            self.waiting.set()
            await self.queued.wait()
            self.queued.clear()

    async def scenario():
        dispatch = WithoutPoll()
        db = tmp_path / "tgdl_download_history.sqlite3"
        _, module, run, stop = monitor_worker(account_id, tmp_path, monkeypatch, db, dispatch)
        first_started, release_first, second_started = [asyncio.Event() for _ in range(3)]
        history = DownloadHistory(db)
        history.enqueue_media([
            PendingMedia(123, mid, "@shared", "shared", "video", str(mid)) for mid in (1, 2)
        ])
        history.close()

        async def download(_client, message, _folder, base, stats, *,
                           peer_id, history, claim_token, on_claim_committed, **_):
            if message.id == 1:
                first_started.set()
                await release_first.wait()
            else:
                second_started.set()
                stop()
            assert history.mark_claim_saved(
                account_id, peer_id, message.id, "video", Path(base), token=claim_token
            )
            on_claim_committed()
            return Path(base)

        monkeypatch.setattr(module, "_download_with_retry", download)
        worker = asyncio.create_task(run)
        try:
            await asyncio.wait_for(first_started.wait(), 2)
            await asyncio.wait_for(dispatch.waiting.wait(), 2)
            assert not second_started.is_set()
            history = DownloadHistory(db)
            try:
                assert not history.has_live_claim(123, 2)
            finally:
                history.close()
            release_first.set()
            await asyncio.wait_for(second_started.wait(), 2)
            await asyncio.wait_for(worker, 2)
        finally:
            if not worker.done():
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)

    asyncio.run(scenario())


_HANDOFF_PAYLOAD = b"verified local media"


@pytest.mark.parametrize("account_id", ["default", "other"])
@pytest.mark.parametrize("outcome", ["success", "recover-copy", "cancel", "ledger-failure", "late-cancel", "progress-error"])
def test_cross_volume_handoff_keeps_file_fence_and_ssd_bytes(
    tmp_path, monkeypatch, account_id, outcome,
):
    from tgdl import cache_budget
    from tgdl.realtime_runtime import LocalPublicationRecovery, RealtimeDispatch
    from tgdl.slots import SlotCoordinator
    from tests.test_async_media_staging import wait

    async def scenario():
        db = tmp_path / "tgdl_download_history.sqlite3"
        history = DownloadHistory(db)
        history.enqueue_media([
            PendingMedia(123, mid, "@shared", "shared", "video", str(mid)) for mid in (1, 2)
        ])
        slots = SlotCoordinator()
        ssd = tmp_path / "ssd"
        entered, release = threading.Event(), threading.Event()
        first_copy_paths, network, states, completions = [], [], [], []
        second = asyncio.Event()
        commit_published = DownloadHistory.commit_published
        real_link = downloader._publish_noclobber
        linked, release_link = threading.Event(), threading.Event()
        injected_failures = []

        def link(source, target):
            real_link(source, target)
            if outcome == "late-cancel" and target.name == "1.mp4":
                linked.set()
                assert release_link.wait(5)


        def commit(self, job, *args, **kwargs):
            if job.message_id == 1 and outcome == "ledger-failure" and not injected_failures:
                import sqlite3
                injected_failures.append(job.message_id)
                raise sqlite3.OperationalError("injected post-link transaction failure")
            return commit_published(self, job, *args, **kwargs)

        monkeypatch.setattr(DownloadHistory, "commit_published", commit)
        monkeypatch.setattr(downloader, "_publish_noclobber", link)
        monkeypatch.setenv("TGDL_PREVIEW_SSD_PUBLISH_HANDOFF", "1")
        monkeypatch.setattr(cache_budget, "_budgets", {})
        monkeypatch.setattr(cache_budget._CacheBudget, "_measure",
                            staticmethod(lambda *_: (100 * cache_budget.GIB, 0)))
        monkeypatch.setattr(downloader, "chunkable_document", lambda target, _: target.media.document)

        async def different_volume(*_, **__):
            return False

        async def transport(_client, doc, output, _flow, *, on_bytes, before_request, reference=None):
            before_request()
            network.append(doc.id)
            output.write_bytes(_HANDOFF_PAYLOAD)
            on_bytes(len(_HANDOFF_PAYLOAD))
            if doc.id == 2:
                second.set()
            return output

        real_copy = downloader._copy_staged_media

        def copy(src, dest, stop):
            if not first_copy_paths or src == first_copy_paths[0]:
                first_copy_paths.append(src)
                if len(first_copy_paths) == 1:
                    entered.set()
                    assert release.wait(5)
                    if outcome == "recover-copy":
                        dest.write_bytes(b"partial")
                        raise OSError("injected short copy")
            real_copy(src, dest, stop)

        monkeypatch.setattr(downloader, "monitor_download_document", transport)
        monkeypatch.setattr(downloader, "same_volume", different_volume)
        monkeypatch.setattr(downloader, "_copy_staged_media", copy)
        progress_failures = []

        def progress(*args):
            states.append(args)
            if outcome == "progress-error" and args[0].split(":")[-2] == "1" and args[4] == "正在保存":
                if len([x for x in states if x[0] == args[0] and x[4] == "正在保存"]) == 2:
                    progress_failures.append(1)
                    raise RuntimeError("injected inability to render save state")

        _, _, run, stop = monitor_worker(
            account_id, tmp_path, monkeypatch, db, RealtimeDispatch(),
            ssd=ssd, slots=slots, progress=progress, saved=completions.append,
        )
        worker = asyncio.create_task(run)
        try:
            await wait(entered)
            await asyncio.wait_for(second.wait(), 2)
            assert network == [1, 2]
            assert not first_copy_paths[0].is_symlink()
            assert first_copy_paths[0].read_bytes() == _HANDOFF_PAYLOAD
            assert sum(budget.active_bytes for budget in cache_budget._budgets.values()) >= len(_HANDOFF_PAYLOAD)
            assert not history.contains(123, 1)
            assert history.has_live_claim(123, 1)
            assert not slots.file_available((123, 1))
            assert slots.acquire("another", 1, file_key=(123, 1)) is None
            assert all(l.find(" 1.mp4 ") == -1 for l in completions)
            assert any(row[4] == "正在保存" and row[2] == row[3] == len(_HANDOFF_PAYLOAD) for row in states)
            if outcome == "cancel":
                worker.cancel()
                await asyncio.sleep(0)
                await asyncio.sleep(0)
            release.set()
            if outcome == "cancel":
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(worker, 3)
                assert not history.contains(123, 1)
                assert not list(tmp_path.rglob("1.mp4"))
            elif outcome == "late-cancel":
                await wait(linked)
                files = list(tmp_path.rglob("1.mp4"))
                assert len(files) == 1 and files[0].read_bytes() == _HANDOFF_PAYLOAD
                assert not history.contains(123, 1)
                assert not any("[下载完成] 1.mp4 " in line for line in completions)
                worker.cancel()
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                assert not slots.file_available((123, 1))
                release_link.set()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(worker, 3)
                assert history.contains(123, 1)
                assert history.publication_intent(123, 1) is None
                assert len(list(tmp_path.rglob("1.mp4"))) == 1
                assert len([line for line in completions if "[下载完成] 1.mp4 " in line]) == 1
                assert not list(ssd.rglob("data.mp4"))
            else:
                recovery = LocalPublicationRecovery()
                try:
                    if outcome == "ledger-failure":
                        async def published_without_record():
                            while not (injected_failures and slots.file_available((123, 1))):
                                await asyncio.sleep(0.01)
                        await asyncio.wait_for(published_without_record(), 3)
                        assert not history.contains(123, 1)
                        assert history.publication_intent(123, 1) is not None
                        assert not any("[下载完成] 1.mp4 " in line for line in completions)
                        assert len(list(tmp_path.rglob("1.mp4"))) == 1
                        await recovery._check(history, lambda *_: None)

                    async def committed():
                        while not (history.contains(123, 1) and history.contains(123, 2)):
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(committed(), 3)
                finally:
                    recovery.stop()
                stop()
                await asyncio.wait_for(worker, 3)
                files = list(tmp_path.rglob("1.mp4"))
                assert len(files) == 1 and files[0].read_bytes() == _HANDOFF_PAYLOAD
                assert len([line for line in completions if "[下载完成] 1.mp4 " in line]) == (
                    0 if outcome == "ledger-failure" else 1
                )
                assert history.publication_intent(123, 1) is None
                assert len(first_copy_paths) == (2 if outcome == "recover-copy" else 1)
            assert network.count(1) == 1
            assert len(progress_failures) == int(outcome == "progress-error")
            assert slots.file_available((123, 1))
            assert slots.base_in_use(account_id) == 0
            assert not history.has_live_claim(123, 1)
        finally:
            release.set()
            release_link.set()
            if not worker.done():
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
            history.close()

    asyncio.run(scenario())


def test_saving_slot_prevents_duplicate_and_caps_early_release():
    from tgdl.slots import SlotCoordinator

    slots = SlotCoordinator()
    first = slots.acquire("a", 1, file_key=(123, 1), scheduled_monitor=True)
    assert slots.handoff_scheduled_publication(first)
    assert not slots.file_available((123, 1))
    assert slots.base_in_use("a") == 0
    assert slots.acquire("b", 1, file_key=(123, 1), scheduled_monitor=True) is None
    second = slots.acquire("a", 1, file_key=(123, 2), scheduled_monitor=True)
    assert second is not None
    assert not slots.handoff_scheduled_publication(second)
    assert slots.base_in_use("a") == 1
    slots.release(first)
    assert slots.file_available((123, 1))
    assert slots.handoff_scheduled_publication(second)
    slots.release(first)  # stale completion can't clear the next file's fence.
    assert not slots.file_available((123, 2))
    slots.release(second)
    assert slots.file_available((123, 2))



def test_preview_serializes_two_target_volumes_and_detaches_waiter_only_at_copy_start(
    tmp_path, monkeypatch,
):
    from tgdl.slots import SlotCoordinator
    from tests.test_async_media_staging import wait

    slots = SlotCoordinator()
    target_a, target_b = tmp_path / "disk-a", tmp_path / "disk-b"
    target_a.mkdir()
    target_b.mkdir()
    entered_a, release_a, entered_b, release_b = [threading.Event() for _ in range(4)]
    payloads = b"first", b"second"
    real_copy, real_lock = downloader._copy_staged_media, downloader._copy_lock

    def copy(source, destination, stop):
        if source.name == "first.mp4":
            entered_a.set()
            assert release_a.wait(5)
        else:
            entered_b.set()
            assert release_b.wait(5)
        real_copy(source, destination, stop)

    async def scenario():
        waiting_b = asyncio.Event()
        attempts = 0

        def observed_lock(device):
            nonlocal attempts
            if device is downloader._SSD_PREVIEW_PUBLICATION_LANE:
                attempts += 1
                if attempts == 2:
                    waiting_b.set()
            return real_lock(device)

        async def cross_volume(*_args, **_kwargs):
            return False

        monkeypatch.setattr(downloader, "same_volume", cross_volume)
        monkeypatch.setattr(downloader, "_volume_identity", lambda folder: folder.name)
        monkeypatch.setattr(downloader, "_copy_staged_media", copy)
        monkeypatch.setattr(downloader, "_copy_lock", observed_lock)
        parts = []
        for mid, (folder, payload) in enumerate(zip((target_a, target_b), payloads), 1):
            source = tmp_path / ("first.mp4" if mid == 1 else "second.mp4")
            source.write_bytes(payload)
            permit = slots.acquire("a", 2, file_key=(123, mid), scheduled_monitor=True)
            assert permit is not None
            parts.append((source, folder, payload, permit))

        async def save(part):
            source, folder, payload, permit = part
            async def read_result(path):
                return path.read_bytes()
            def start_turn(release_turn):
                return slots.handoff_scheduled_publication(permit, release_turn=release_turn)
            try:
                return await downloader._publish_on_destination(
                    source, folder, len(payload), ".mp4", read_result,
                    require_current=lambda: None, committed=lambda: False, ssd_source=True,
                    on_ssd_handoff=start_turn,
                )
            finally:
                slots.release(permit)

        a = asyncio.create_task(save(parts[0]))
        b = None
        try:
            await wait(entered_a)
            b = asyncio.create_task(save(parts[1]))
            await asyncio.wait_for(waiting_b.wait(), 2)
            assert not entered_b.is_set()
            assert slots.base_in_use("a") == 1
            assert not slots.file_available((123, 1))
            release_a.set()
            await wait(entered_b)
            assert slots.base_in_use("a") == 0
            assert slots.file_available((123, 1))
            assert not slots.file_available((123, 2))
            release_b.set()
            assert tuple(await asyncio.gather(a, b)) == payloads
            assert slots.file_available((123, 2))
        finally:
            release_a.set()
            release_b.set()
            await asyncio.gather(a, *([b] if b is not None else []), return_exceptions=True)

    asyncio.run(scenario())



def test_stale_release_cannot_unlock_successors_ssd_turn_after_handoff_callback_raises(tmp_path, monkeypatch):
    from tgdl.slots import SlotCoordinator

    async def cross_volume(*_args, **_kwargs):
        return False

    async def scenario():
        monkeypatch.setattr(downloader, "same_volume", cross_volume)
        folder = tmp_path / "destination"
        folder.mkdir()
        source = tmp_path / "source.mp4"
        source.write_bytes(b"complete")
        slots = SlotCoordinator()
        old = slots.acquire("a", 1, file_key=(123, 1), scheduled_monitor=True)
        gate = downloader._copy_lock(downloader._SSD_PREVIEW_PUBLICATION_LANE)

        def after_conversion(release_turn):
            assert slots.handoff_scheduled_publication(old, release_turn=release_turn)
            raise RuntimeError("after ownership conversion")

        async def unexpected(_):
            raise AssertionError("a failed admission cannot publish")

        with pytest.raises(RuntimeError, match="after ownership conversion"):
            await downloader._publish_on_destination(
                source, folder, 8, ".mp4", unexpected, require_current=lambda: None,
                committed=lambda: False, ssd_source=True, on_ssd_handoff=after_conversion,
            )
        assert not slots.file_available((123, 1))
        await asyncio.wait_for(gate.acquire(), 1)  # An unrelated successor has obtained the released turn.
        try:
            slots.release(old)
            await asyncio.sleep(0)  # Let the old permit's completion callback run.
            assert gate.locked()
            assert slots.file_available((123, 1))
        finally:
            if gate.locked():
                gate.release()

    asyncio.run(scenario())


@pytest.mark.parametrize("account_id", ["default", "other"])
@pytest.mark.parametrize("change", ["none", "index-rebound", "already-covered"])
def test_prepared_folder_skips_full_binding_scan_only_for_the_same_eligible_binding(
    tmp_path, monkeypatch, account_id, change,
):
    import sqlite3
    from tgdl.realtime_runtime import RealtimeDispatch

    async def scenario():
        db = tmp_path / "tgdl_download_history.sqlite3"
        history = DownloadHistory(db)
        mids = (1, 2, 3) if change == "already-covered" else (1, 2)
        history.enqueue_media([
            PendingMedia(123, mid, "@shared", "shared", "video", str(mid)) for mid in mids
        ])
        original = downloader.peer_download_folder
        initial = original(
            tmp_path, "Shared", Channel(123, "Shared", ChatPhotoEmpty(), None, megagroup=True),
            account_id=account_id,
        )
        index_path = tmp_path / downloader._FOLDER_INDEX
        old_stat, real_stat = index_path.stat(), Path.stat
        if change == "index-rebound":
            # Prove a change cannot evade checks merely because the view of
            # the SQLite file's device/identity/timestamps/size is unchanged.
            monkeypatch.setattr(Path, "stat",
                                lambda p, *a, **kw: old_stat if p == index_path else real_stat(p, *a, **kw))
        binding_probes, index_sql, observed = [], [], []
        connect = sqlite3.connect

        def traced_connect(database, *args, **kwargs):
            db = connect(database, *args, **kwargs)
            if downloader._FOLDER_INDEX in str(database):
                db.set_trace_callback(index_sql.append)
            return db

        monkeypatch.setattr(sqlite3, "connect", traced_connect)

        def counted(*args, **kwargs):
            binding_probes.append(kwargs.get("create", True))
            return original(*args, **kwargs)

        monkeypatch.setattr(downloader, "peer_download_folder", counted)
        _, module, run, stop = monitor_worker(
            account_id, tmp_path, monkeypatch, db, RealtimeDispatch(),
        )

        async def download(_client, message, folder, base, _stats, *,
                           peer_id, history, claim_token, on_claim_committed, **_):
            observed.append((message.id, folder.parent))
            if message.id == 1:
                assert not history.has_live_claim(123, 2)
                if change == "index-rebound":
                    (tmp_path / "rebound").mkdir()
                    with sqlite3.connect(tmp_path / downloader._FOLDER_INDEX) as index:
                        index.execute("UPDATE folders SET relative_path='rebound'")
                if change == "already-covered":
                    history.mark_saved(123, 2, "video", tmp_path / "other.mp4")
            else:
                stop()
            assert history.mark_claim_saved(
                account_id, peer_id, message.id, "video", Path(base), token=claim_token
            )
            on_claim_committed()
            return Path(base)

        monkeypatch.setattr(module, "_download_with_retry", download)
        try:
            await asyncio.wait_for(run, 4)
            assert observed[0] == (1, initial)
            if change == "none":
                assert observed[1] == (2, initial)
                assert binding_probes == [False]
            elif change == "index-rebound":
                assert observed[1] == (2, tmp_path / "rebound")
                assert binding_probes == [False, False]
            else:
                assert observed[1] == (3, initial)
                assert binding_probes == [False, False]
            whole = [sql for sql in index_sql if sql == "SELECT peer_key, relative_path FROM folders"]
            keyed = [sql for sql in index_sql if sql.startswith("SELECT relative_path FROM folders WHERE peer_key=")]
            assert len(whole) == (1 if change == "none" else 2)
            assert len(keyed) == (0 if change == "already-covered" else 1)
        finally:
            history.close()

    asyncio.run(scenario())


def test_after_uncertain_handoff_callback_failure_network_is_not_retried(tmp_path, monkeypatch):
    calls = []

    async def attempt(*_args, on_ssd_handoff, **_kwargs):
        calls.append(1)
        on_ssd_handoff(lambda: None)

    def callback(_release_turn):
        raise RuntimeError("handoff did not report whether it converted the network permit")

    monkeypatch.setattr(downloader, "_download_one", attempt)
    stats = downloader.DownloadStats()
    result = asyncio.run(downloader._download_with_retry(
        object(), SimpleNamespace(id=1), tmp_path, "1", stats,
        skip_existing=False, retries=1, on_ssd_handoff=callback,
    ))
    assert result is None
    assert calls == [1] and stats.failed == 1
