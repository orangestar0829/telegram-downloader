"""A published monitor file need not hold a slot for recursive cache deletion."""

import asyncio
from contextlib import closing, contextmanager
import shutil
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

from tgdl import cache_budget, downloader, temp_cleanup
from tgdl.history import DownloadHistory, PendingMedia
from tests.test_async_media_staging import wait
from tests.test_download_integrity import BASE, COMPLETE, Client, PEER, message


async def wait_for_reclamation(path):
    async def drained():
        key = temp_cleanup.disk_volume_key(path)
        while True:
            with temp_cleanup._RECLAIM_LOCK:
                if key not in temp_cleanup._RECLAIM_QUEUES:
                    return
            await asyncio.sleep(0.005)

    await asyncio.wait_for(drained(), 2)


@pytest.mark.parametrize(
    "mode", ["unreserved", "ssd-reservation", "cancel-committed", "cancel-uncommitted"],
)
def test_completed_claim_releases_slot_before_slow_stage_delete(tmp_path, monkeypatch, mode):
    ssd = mode == "ssd-reservation"
    uncommitted = mode == "cancel-uncommitted"
    holds_slot = ssd or uncommitted
    entered, release, removed = threading.Event(), threading.Event(), threading.Event()
    marker_released, allow_marker_exit = threading.Event(), threading.Event()
    real_rmtree = shutil.rmtree
    real_reclaim = temp_cleanup._remove_released_stage
    first_dir = tmp_path / "first"
    second_dir = tmp_path / "second"
    temp_ssd_dir = tmp_path / "ssd" if ssd else None
    staged_root = (temp_ssd_dir or first_dir) / temp_cleanup.CACHE_DIR

    if mode == "cancel-committed":
        real_owner = downloader.own_temporary

        @contextmanager
        def delayed_owner_exit(path, **kwargs):
            with real_owner(path, **kwargs):
                yield
            if path.parent == staged_root:
                marker_released.set()
                assert allow_marker_exit.wait(5)

        monkeypatch.setattr(downloader, "own_temporary", delayed_owner_exit)

    class ChunkClient(Client):
        def iter_download(self):
            raise AssertionError("test replaces chunk transfer")

    if ssd:
        monkeypatch.setattr(cache_budget, "_budgets", {})
        monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * cache_budget.GIB))
        monkeypatch.setattr(downloader, "chunkable_document", lambda target, _: target.media.document)

        async def finished_chunk(client, doc, output, **kwargs):
            output.write_bytes(COMPLETE)
            return output

        monkeypatch.setattr(downloader, "download_chunked", finished_chunk)

    def slow_delete(remove, path, *args, **kwargs):
        path = Path(path)
        if path.parent != staged_root:
            return remove(path, *args, **kwargs)
        # The transfer's own ownership handle must be closed before slow
        # removal starts, regardless of which executor now owns that deletion.
        with (path / temp_cleanup.MARKER).open("r+b") as marker:
            assert temp_cleanup._lock(marker)
            temp_cleanup._unlock(marker)
        entered.set()
        assert release.wait(5)
        result = remove(path, *args, **kwargs)
        removed.set()
        return result

    monkeypatch.setattr(shutil, "rmtree", lambda p, *a, **k: slow_delete(real_rmtree, p, *a, **k))
    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", lambda p, **k: slow_delete(real_reclaim, p, **k))

    async def run():
        msg = message()
        transport_started = asyncio.Event()
        first_committed = asyncio.Event()

        class PausedClient(Client):
            async def download_media(self, *args, **kwargs):
                transport_started.set()
                await asyncio.Event().wait()

        with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
            slots = asyncio.Semaphore(1)
            jobs = [PendingMedia(peer, msg.id, str(peer), str(peer), "video", BASE)
                    for peer in (PEER, PEER + 1)]
            ledger.enqueue_media(jobs)

            async def save(peer, folder):
                async with slots:
                    token = ledger.try_claim("a", peer, msg.id)
                    assert token is not None
                    client = Client()
                    if peer == PEER:
                        if ssd:
                            client = ChunkClient()
                        elif uncommitted:
                            client = PausedClient()
                    return await downloader._download_one(
                        client,
                        msg, folder, BASE, skip_existing=False, stats=downloader.DownloadStats(),
                        history=ledger, peer_id=peer, account_id="a", claim_token=token,
                        on_claim_committed=(first_committed.set
                                            if mode == "unreserved" and peer == PEER else None),
                        temp_download_dir=temp_ssd_dir if peer == PEER else None,
                    )

            a = asyncio.create_task(save(PEER, first_dir))
            b = None
            try:
                if mode == "unreserved":
                    # A cold disk may take longer to publish than to start
                    # cleanup. Observe the real commit before timing deletion;
                    # do not wait for the transfer to finish or release its slot.
                    try:
                        await asyncio.wait_for(first_committed.wait(), 4)
                    except asyncio.TimeoutError:
                        print("first publication timed out:", "done:", a.done(),
                              "saved:", ledger.contains(PEER, msg.id), "cleanup:", entered.is_set())
                        raise
                elif uncommitted:
                    await asyncio.wait_for(transport_started.wait(), 2)
                    a.cancel()
                elif mode == "cancel-committed":
                    await wait(marker_released)
                    assert ledger.contains(PEER, msg.id) and not a.done()
                    a.cancel()
                    allow_marker_exit.set()
                await wait(entered)
                assert ledger.contains(PEER, msg.id) is not uncommitted
                b = asyncio.create_task(save(PEER + 1, second_dir))
                if ssd:
                    # On the SSD path the slot and bytes remain reserved
                    # until cleanup actually finishes.
                    await asyncio.sleep(0)
                    budget, = cache_budget._budgets.values()
                    assert budget.active_bytes == len(COMPLETE)
                if holds_slot:
                    await asyncio.sleep(0)
                    assert not a.done() and not b.done()
                    release.set()
                result = await asyncio.wait_for(b, 1)
                assert result.read_bytes() == COMPLETE
                assert ledger.contains(PEER + 1, msg.id)
                assert removed.is_set() == holds_slot
                if mode == "unreserved":
                    assert a.done()
                    first = a.result()
                    assert first.parent == first_dir and first.read_bytes() == COMPLETE
                if mode.startswith("cancel"):
                    assert a.cancelled()
                if ssd:
                    assert budget.active_bytes == 0
            finally:
                release.set()
                allow_marker_exit.set()
                if not a.done() and not entered.is_set():
                    a.cancel()
                await asyncio.gather(*(task for task in (a, b) if task is not None),
                                     return_exceptions=True)
                if entered.is_set():
                    await wait(removed)
                await wait_for_reclamation(staged_root)
                if mode == "unreserved" and not first_committed.is_set() and not a.cancelled():
                    # A failed save can enter cleanup before signalling a commit.
                    # Don't let gather hide its error behind a timeout.
                    a.result()

    asyncio.run(run())


def test_stalled_reclaimer_keeps_bounded_backlog_and_replays_marked_overflow(tmp_path, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    real_remove = temp_cleanup._remove_released_stage
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_PENDING_PER_VOLUME", 1)
    root = temp_cleanup.temporary_root(tmp_path, create=True)
    paths = [root / f"tgdl-test-{i}" for i in range(3)]
    for path in paths:
        path.mkdir()
        with temp_cleanup.own_temporary(path, reclaimable=True):
            pass

    def blocked_remove(path, **kwargs):
        if path == paths[0]:
            entered.set()
            assert release.wait(5)
        return real_remove(path, **kwargs)

    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", blocked_remove)
    assert temp_cleanup.enqueue_staging_reclamation(paths[0])
    try:
        assert entered.wait(2)
        assert temp_cleanup.enqueue_staging_reclamation(paths[1])
        assert temp_cleanup.enqueue_staging_reclamation(paths[2])
        assert (paths[2] / temp_cleanup.MARKER).is_file()
    finally:
        release.set()

        asyncio.run(wait_for_reclamation(root))
    assert not any(path.exists() for path in paths)


def test_reclaim_does_not_follow_directory_links(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    payload = outside / "keep.txt"
    payload.write_text("untouched")
    path = tmp_path / "stage"
    path.mkdir()
    link = path / "child"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except (NotImplementedError, OSError):
        pytest.skip("directory symlink not available")
    with temp_cleanup.own_temporary(path):
        pass
    temp_cleanup._remove_released_stage(link)
    temp_cleanup._remove_released_stage(path)
    assert not path.exists() and payload.read_text() == "untouched"


def test_failed_background_unlink_keeps_valid_marker_for_next_cleanup(tmp_path, monkeypatch):
    root = temp_cleanup.temporary_root(tmp_path, create=True)
    stage = root / "tgdl-live-stage"
    stage.mkdir()
    with temp_cleanup.own_temporary(stage):
        pass
    data = stage / "payload.mp4"
    data.write_bytes(COMPLETE)
    unlink = Path.unlink

    def sharing_violation(path, *args, **kwargs):
        if path == data:
            raise PermissionError("simulated Windows sharing violation")
        return unlink(path, *args, **kwargs)

    with monkeypatch.context() as patches:
        patches.setattr(Path, "unlink", sharing_violation)
        assert temp_cleanup.enqueue_staging_reclamation(stage)
        asyncio.run(wait_for_reclamation(root))

    marker = stage / temp_cleanup.MARKER
    with marker.open("rb") as handle:
        assert temp_cleanup._valid_marker(handle)
    assert data.read_bytes() == COMPLETE
    assert temp_cleanup.inspect_cleanup(None, tmp_path).deleted == 1
    assert not stage.exists()
