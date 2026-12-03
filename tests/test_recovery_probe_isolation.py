"""Background verification must not borrow workers needed by live media."""
import asyncio
import threading
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgdl import disk_probe, realtime_runtime
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.realtime_runtime import FreshPush, LocalPublicationRecovery, recover_claimed, transfer_push
from tgdl.slots import SlotCoordinator, make_plan
from tests.test_independent_publication_recovery import pending, wait_until
from tests.test_realtime_lifecycle import PEER, TARGET, GROUP, OfflineTelegram, payload, post, published_photos
from tests.test_realtime_release_regressions import row


def test_two_stalled_recoveries_dont_block_published_fresh_push(tmp_path, monkeypatch):
    db = tmp_path / "ledger"
    media = tmp_path / "healthy-volume"
    # Old paths and the SQLite ledger share their lexical disk key; the new
    # media lives elsewhere. Only the two old marker opens actually stall.
    def volume(path):
        return "healthy" if media in (Path(path), *Path(path).parents) else "ledger"

    monkeypatch.setattr(realtime_runtime, "disk_volume_key", volume)
    monkeypatch.setattr(disk_probe, "_volume", volume)
    job = PendingMedia(PEER, 99, TARGET, "test", "photo", "img")
    item = row()
    slots = SlotCoordinator()
    slots.configure(make_plan([("a", 1, [item])]))
    release = threading.Event()

    with closing(DownloadHistory(db)) as history:
        history.start_realtime("a", PEER, "epoch", 98)
        history.commit_realtime("a", PEER, "epoch", 99, [job])
        entries = [pending(history, mid, tmp_path / f"old{mid}.mp4") for mid in (1, 2)]
        markers = {history._publisher_marker(entry[0]): threading.Event() for entry in entries}
        original = Path.open

        def stalled(path, *args, **kwargs):
            if path in markers:
                markers[path].set()
                assert release.wait(10)
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", stalled)

        async def run():
            recovery = LocalPublicationRecovery()
            logs, owner_tasks = [], []
            try:
                recovery.kick(history, logs.append)
                await asyncio.wait_for(wait_until(lambda: all(e.is_set() for e in markers.values())), 2)
                # A different foreground publisher can still inspect its owner
                # marker on the ledger volume without waiting behind the sweep.
                other = pending(history, 3, media / "old-complete.mp4")
                assert not await asyncio.wait_for(realtime_runtime.publication_is_active(history, other), 2)
                # The reverse is also true: old foreground ownership checks
                # must not monopolize media or SQLite reads on their volume.
                for mid in (4, 5):
                    intent = pending(history, mid, media / f"live-{mid}.mp4")
                    markers[history._publisher_marker(intent[0])] = threading.Event()
                    owner_tasks.append(asyncio.create_task(realtime_runtime.publication_is_active(history, intent)))
                await asyncio.wait_for(wait_until(lambda: all(e.is_set() for e in markers.values())), 2)
                assert await asyncio.wait_for(disk_probe.read_disk(Path.is_file, db), 2)
                durable = asyncio.Event()
                durable.set()
                push = FreshPush(item, job, post(99), GROUP, 0, time.monotonic(), durable)
                await asyncio.wait_for(transfer_push(
                    push, ready=SimpleNamespace(valid=lambda _: True), slots=slots,
                    client=OfflineTelegram({}), account="a", path=db, root=media,
                    flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                    on_saved=logs.append, on_progress=lambda *_: None, log=logs.append,
                ), 2)
                assert history.contains(PEER, 99), logs
                assert [p.read_bytes() for p in published_photos(media)] == [payload(99)]
                assert all(history.publication_intent(mid, 1) for mid in (1, 2))
                release.set()
                await asyncio.wait_for(wait_until(lambda: all(history.contains(mid, 1) for mid in (1, 2))), 2)
            finally:
                recovery.stop()
                release.set()
                await asyncio.gather(*owner_tasks)

        asyncio.run(run())


def test_canceled_recoveries_keep_their_budget_and_can_be_rejoined(monkeypatch):
    # Tiny total keeps the test small. Three unrelated stalled volumes fill
    # all recovery capacity; eight reserved seats remain for media/SSD/owner/ledger/claim.
    monkeypatch.setattr(disk_probe, "_TOTAL", 11)
    monkeypatch.setattr(disk_probe, "_volume", lambda path: path)
    release = threading.Event()
    entered = [threading.Event() for _ in range(4)]
    starts = [0] * 4

    def probe(i):
        starts[i] += 1
        entered[i].set()
        assert release.wait(10)
        return i

    def read(i):
        return disk_probe.read_recovery_disk(probe, i, path=i, dedupe=i)

    async def run():
        original = [asyncio.create_task(read(i)) for i in range(3)]
        try:
            await asyncio.wait_for(wait_until(lambda: all(e.is_set() for e in entered[:3])), 2)
            for task in original:
                task.cancel()
            await asyncio.gather(*original, return_exceptions=True)
            extra = asyncio.create_task(read(3))
            # Other classes can still start on the *same* volume. Neither
            # canceling all waiters nor a recovery restart frees physical slots.
            for read_live in (disk_probe.read_disk, disk_probe.read_ssd, disk_probe.read_ledger):
                assert await asyncio.wait_for(read_live(str, 0), 2) == "0"
            assert not entered[3].is_set()
            extra.cancel()
            await asyncio.gather(extra, return_exceptions=True)
            joined = asyncio.gather(*(read(i) for i in range(3)))
            await asyncio.sleep(0)
            release.set()
            assert await asyncio.wait_for(joined, 2) == [0, 1, 2]
            assert starts == [1, 1, 1, 0]
            assert await asyncio.wait_for(read(3), 2) == 3
        finally:
            release.set()

    asyncio.run(run())


def test_slow_new_owner_marker_open_does_not_hold_event_loop(tmp_path, monkeypatch):
    import uuid

    slow_token = uuid.UUID(int=7)
    db = tmp_path / "ledger"
    folder = tmp_path / "media"
    folder.mkdir()
    current_uuid4 = uuid.uuid4
    next_token = iter((slow_token,))
    monkeypatch.setattr(realtime_runtime, "uuid", SimpleNamespace(
        uuid4=lambda: next(next_token, None) or current_uuid4()))
    entered, release, stalled = threading.Event(), threading.Event(), threading.Event()
    main_thread = threading.get_ident()
    original = Path.open

    with closing(DownloadHistory(db)) as history:
        for peer in (17, 18):
            history.start_realtime("a", peer, "epoch", 0)
        marker = history._publisher_marker(slow_token.hex)

        def open_marker(path, *args, **kwargs):
            if path == marker and args == ("xb+",):
                entered.set()
                # Fail immediately on the old synchronous call site rather
                # than sleeping with the test's own event loop blocked.
                if threading.get_ident() == main_thread:
                    stalled.set()
                    raise OSError("synchronous owner marker open blocked the event loop")
                assert release.wait(5)
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", open_marker)

        async def publish(peer):
            job = PendingMedia(peer, 1, "@test", "test", "video", f"video{peer}")
            source = tmp_path / f"stage{peer}"
            data = bytes([peer]) * 100
            source.write_bytes(data)
            saved, created = await realtime_runtime.publish_staged(
                history, job, "a", "videos", source, len(data), folder, ".mp4",
                current=lambda: True, epoch="epoch",
            )
            assert created and saved.read_bytes() == data

        async def run():
            task = asyncio.create_task(publish(17))
            try:
                await asyncio.wait_for(wait_until(entered.is_set), 2)
                assert not stalled.is_set()
                await asyncio.wait_for(publish(18), 2)
                assert history.contains(18, 1)
                assert not history.contains(17, 1)
                release.set()
                await asyncio.wait_for(task, 2)
                assert history.contains(17, 1)
                await asyncio.wait_for(wait_until(lambda: not marker.exists()), 2)
            finally:
                release.set()
                await asyncio.gather(task, return_exceptions=True)

        asyncio.run(run())



def test_claimed_recovery_has_space_when_background_volumes_exhaust_budget(tmp_path, monkeypatch):
    db = tmp_path / "ledger"
    # Simulate five separate stalled disks, not a global SQLite fault.
    # The healthy sixth disk must remain usable while a live slot is held.
    monkeypatch.setattr(disk_probe, "_volume", lambda path: Path(path).parent)
    monkeypatch.setattr(realtime_runtime, "disk_volume_key", lambda path: Path(path).parent)
    release = threading.Event()
    started = {i: threading.Event() for i in range(10)}

    with closing(DownloadHistory(db)) as history:
        for i in started:
            pending(history, 100 + i, tmp_path / f"stalled-{i // 2}" / f"{i}.mp4")
        verify = history._verify_local_intent

        def blocked_verify(intent):
            path = Path(intent[1])
            if path.parent.name.startswith("stalled-"):
                started[int(path.stem)].set()
                assert release.wait(10)
            return verify(intent)

        monkeypatch.setattr(history, "_verify_local_intent", blocked_verify)

        async def run():
            recovery = LocalPublicationRecovery()
            try:
                recovery.kick(history, lambda line: None)
                await asyncio.wait_for(wait_until(lambda: sum(e.is_set() for e in started.values()) >= 8), 2)
                # Let the final queued old entry run its first admission check.
                await asyncio.sleep(0)
                # Introduced only after the sweep filled its workers. The
                # exact intent's file and owner marker remain independently reachable.
                healthy = tmp_path / "healthy" / "complete.mp4"
                pending(history, PEER, healthy)
                history.enqueue_media([PendingMedia(PEER, 1, TARGET, "test", "video", "complete")])
                token = history.try_claim("a", PEER, 1)
                assert token
                assert await asyncio.wait_for(recover_claimed(history, "a", PEER, 1, token=token), 2) == healthy
                assert history.contains(PEER, 1)
                assert history.publication_intent(PEER, 1) is None
                assert not release.is_set() and not any(history.contains(100 + i, 1) for i in started)
            finally:
                recovery.stop()
                release.set()

        asyncio.run(run())


@pytest.mark.parametrize("cancel_while", ["enter", "exit"])
def test_publication_owner_releases_marker_after_double_cancel(tmp_path, monkeypatch, cancel_while):
    db = tmp_path / "ledger"
    token = "1" * 32
    entered, release = threading.Event(), threading.Event()
    main_thread = threading.get_ident()
    from tgdl import history as history_module

    open_path, unlock = Path.open, history_module.unlock_file
    with closing(DownloadHistory(db)) as history:
        marker = history._publisher_marker(token)

        def wait():
            assert threading.get_ident() != main_thread
            entered.set()
            assert release.wait(10)

        def open_marker(path, *args, **kwargs):
            if cancel_while == "enter" and path == marker and args == ("xb+",):
                wait()
            return open_path(path, *args, **kwargs)

        def unlock_marker(handle):
            if cancel_while == "exit" and Path(handle.name) == marker:
                wait()
            return unlock(handle)

        monkeypatch.setattr(Path, "open", open_marker)
        monkeypatch.setattr(history_module, "unlock_file", unlock_marker)

        async def own_marker():
            async with realtime_runtime._owned_publication(history, token):
                assert cancel_while == "exit"
                assert history.publication_active((token,), reap=False)

        async def run():
            task = asyncio.create_task(own_marker())
            try:
                await asyncio.wait_for(wait_until(entered.is_set), 2)
                task.cancel()
                await asyncio.sleep(0)
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done()
                release.set()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 2)
                await asyncio.wait_for(wait_until(lambda: not marker.exists()), 2)
            finally:
                release.set()
                await asyncio.gather(task, return_exceptions=True)

        asyncio.run(run())


def test_publication_owner_cleanup_error_does_not_replace_success_or_primary(tmp_path, monkeypatch, caplog):
    db = tmp_path / "ledger"
    tokens = tuple(i * 32 for i in "123")
    with closing(DownloadHistory(db)) as history:
        markers = [history._publisher_marker(token) for token in tokens]
        unlink, open_path = Path.unlink, Path.open

        def unlink_marker(path, *args, **kwargs):
            if path in markers[:2]:
                raise OSError("injected cleanup failure")
            return unlink(path, *args, **kwargs)

        def open_marker(path, *args, **kwargs):
            if path == markers[2]:
                raise OSError("injected acquisition failure")
            return open_path(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", unlink_marker)
        monkeypatch.setattr(Path, "open", open_marker)

        async def run():
            async with realtime_runtime._owned_publication(history, tokens[0]):
                pass
            with pytest.raises(RuntimeError, match="primary"):
                async with realtime_runtime._owned_publication(history, tokens[1]):
                    raise RuntimeError("primary")
            with pytest.raises(OSError, match="injected acquisition failure"):
                async with realtime_runtime._owned_publication(history, tokens[2]):
                    pytest.fail("publication started without its owner marker")
            assert all(marker.exists() for marker in markers[:2])
            assert not any(history.publication_active((token,), reap=False) for token in tokens[:2])
            assert not markers[2].exists()
            await asyncio.wait_for(wait_until(
                lambda: caplog.text.count("Could not clean up the publication owner marker") == 2
            ), 2)

        asyncio.run(run())


@pytest.mark.parametrize("first", ["sweep", "claim"])
def test_exact_claim_and_sweep_share_one_marker_check(tmp_path, monkeypatch, first):
    db = tmp_path / "ledger"
    entered, release = threading.Event(), threading.Event()
    checked = []
    with closing(DownloadHistory(db)) as history:
        media = tmp_path / "complete.mp4"
        intent = pending(history, PEER, media)
        history.enqueue_media([PendingMedia(PEER, 1, TARGET, "test", "video", "complete")])
        verify = history._probe_inactive_publication

        def blocked_probe(entry):
            checked.append(entry)
            entered.set()
            assert release.wait(10)
            return verify(entry)

        monkeypatch.setattr(history, "_probe_inactive_publication", blocked_probe)

        async def run():
            recovery = LocalPublicationRecovery()

            def claim():
                token = history.try_claim("a", PEER, 1)
                assert token
                return asyncio.create_task(recover_claimed(history, "a", PEER, 1, token=token))

            task = None
            try:
                if first == "sweep":
                    recovery.kick(history, lambda line: None)
                else:
                    task = claim()
                await asyncio.wait_for(wait_until(entered.is_set), 2)
                if first == "sweep":
                    task = claim()
                else:
                    recovery.kick(history, lambda line: None)
                await recovery._task
                await asyncio.sleep(0)  # Both consumers have reached probe admission.
                release.set()
                assert await asyncio.wait_for(task, 2) == media
                workers = [worker for state in recovery._volumes.values() for worker in state.workers]
                await asyncio.wait_for(asyncio.gather(*workers), 2)
                assert checked == [intent]
                assert history.contains(PEER, 1) and history.publication_intent(PEER, 1) is None
            finally:
                recovery.stop()
                release.set()
                if task is not None:
                    await asyncio.gather(task, return_exceptions=True)

        asyncio.run(run())


def test_saturated_new_marker_opens_cannot_hold_existing_marker_open(tmp_path, monkeypatch):
    db = tmp_path / "ledger"
    active = "a" * 32
    release = threading.Event()
    with closing(DownloadHistory(db)) as history:
        opened = {history._publisher_marker(f"{i:032x}"): threading.Event() for i in range(4)}
        original = Path.open

        def blocked_open(path, *args, **kwargs):
            if path in opened and args == ("xb+",):
                opened[path].set()
                assert release.wait(10)
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", blocked_open)

        async def run():
            has_lock = asyncio.Event()

            async def hold():
                async with realtime_runtime._owned_publication(history, active):
                    has_lock.set()
                    await asyncio.Future()

            async def open_and_close(path):
                async with realtime_runtime._owned_publication(history, path.name):
                    pass

            owner = asyncio.create_task(hold())
            others = []
            try:
                await asyncio.wait_for(has_lock.wait(), 2)
                others = [asyncio.create_task(open_and_close(path)) for path in opened]
                await asyncio.wait_for(wait_until(lambda: all(e.is_set() for e in opened.values())), 2)
                owner.cancel()
                done, _ = await asyncio.wait([owner], timeout=2)
                assert owner in done and owner.cancelled()
                assert not history.publication_active((active,), reap=False)
                await asyncio.wait_for(wait_until(lambda: not history._publisher_marker(active).exists()), 2)
                assert not any(task.done() for task in others) and not release.is_set()
            finally:
                release.set()
                owner.cancel()
                await asyncio.gather(owner, *others, return_exceptions=True)

        asyncio.run(run())
