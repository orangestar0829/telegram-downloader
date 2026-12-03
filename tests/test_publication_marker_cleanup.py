"""Deleting a released owner marker isn't part of a live download."""
import asyncio
import threading
import uuid
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

from tgdl import realtime_runtime
from tgdl.history import DownloadHistory, PendingMedia
from tests.test_independent_publication_recovery import wait_until


def test_slow_marker_unlink_cannot_hold_next_download_slot(tmp_path, monkeypatch):
    db = tmp_path / "ledger"
    folder = tmp_path / "media"
    folder.mkdir()
    slow = uuid.UUID(int=7)
    real_uuid4 = uuid.uuid4
    next_token = iter((slow,))
    monkeypatch.setattr(realtime_runtime, "uuid", SimpleNamespace(
        uuid4=lambda: next(next_token, None) or real_uuid4()))
    entering, release, deleted = (threading.Event() for _ in range(3))
    unlink = Path.unlink

    with closing(DownloadHistory(db)) as ledger:
        ledger.start_realtime("a", 17, "epoch", 0)
        marker = ledger._publisher_marker(slow.hex)

        def unlink_marker(path, *args, **kwargs):
            if path != marker:
                return unlink(path, *args, **kwargs)
            entering.set()
            assert release.wait(8)
            result = unlink(path, *args, **kwargs)
            deleted.set()
            return result

        monkeypatch.setattr(Path, "unlink", unlink_marker)

        async def run():
            slot = asyncio.Semaphore(1)

            async def download(mid):
                async with slot:
                    job = PendingMedia(17, mid, "@test", "test", "video", f"video{mid}")
                    source = tmp_path / f"stage{mid}"
                    data = bytes([mid]) * 100
                    source.write_bytes(data)
                    file, created = await realtime_runtime.publish_staged(
                        ledger, job, "a", "videos", source, len(data), folder, ".mp4",
                        current=lambda: True, epoch="epoch",
                    )
                    assert created and file.read_bytes() == data

            first = asyncio.create_task(download(1))
            try:
                await asyncio.wait_for(wait_until(entering.is_set), 2)
                assert ledger.contains(17, 1)
                # No remover is permitted to hold the owner lock while blocked.
                assert not ledger.publication_active((slow.hex,), reap=False)
                await asyncio.wait_for(download(2), 2)
                assert ledger.contains(17, 2) and marker.exists() and not release.is_set()
                assert first.done()
            finally:
                release.set()
                await asyncio.gather(first, return_exceptions=True)
                await asyncio.wait_for(wait_until(deleted.is_set), 2)

        asyncio.run(run())
        assert not marker.exists()


def test_retired_marker_queue_stays_bounded_while_every_deleter_is_stalled(tmp_path, monkeypatch):
    from tgdl import history, publication_marker

    cleanup = publication_marker._MarkerCleanup(capacity=2, workers=2)
    monkeypatch.setattr(history, "defer_marker_removal", cleanup.submit)
    with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
        tokens = [f"{i:032x}" for i in range(6)]
        markers = [ledger._publisher_marker(t) for t in tokens]
        entering = [threading.Event(), threading.Event()]
        release = threading.Event()
        unlink = Path.unlink

        def delete(path, *args, **kwargs):
            if path in markers[:2]:
                entering[markers.index(path)].set()
                assert release.wait(8)
            return unlink(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", delete)

        async def run():
            async def hold(token):
                async with realtime_runtime._owned_publication(ledger, token):
                    pass

            try:
                for token in tokens[:2]:
                    await asyncio.wait_for(hold(token), 2)
                await asyncio.wait_for(wait_until(lambda: all(e.is_set() for e in entering)), 2)
                for token in tokens[2:]:
                    await asyncio.wait_for(hold(token), 2)
                with cleanup._ready:
                    assert len(cleanup._pending) == 2
                assert all(p.exists() for p in markers)
                assert not any(ledger.publication_active((t,), reap=False) for t in tokens)
            finally:
                release.set()
            await asyncio.wait_for(wait_until(lambda: all(not p.exists() for p in markers[:4])), 2)
            assert [p.exists() for p in markers] == [False] * 4 + [True] * 2

        asyncio.run(run())


def test_claim_recovers_existing_media_without_waiting_for_old_marker_delete(tmp_path, monkeypatch):
    from tests.test_independent_publication_recovery import pending

    with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
        target = tmp_path / "complete.mp4"
        intent = pending(ledger, 17, target)
        marker = ledger._publisher_marker(intent[0])
        marker.parent.mkdir()
        marker.write_bytes(b"0")  # Crash left a marker without a live owner.
        ledger.enqueue_media([PendingMedia(17, 1, "@test", "test", "video", "complete")])
        claim = ledger.try_claim("a", 17, 1)
        assert claim
        unlink = Path.unlink
        entering, release, removed = (threading.Event() for _ in range(3))

        def delete(path, *args, **kwargs):
            if path != marker:
                return unlink(path, *args, **kwargs)
            entering.set()
            assert release.wait(8)
            result = unlink(path, *args, **kwargs)
            removed.set()
            return result

        monkeypatch.setattr(Path, "unlink", delete)

        async def run():
            try:
                result = await asyncio.wait_for(realtime_runtime.recover_claimed(ledger, "a", 17, 1, token=claim), 2)
                assert result == target and ledger.contains(17, 1)
                await asyncio.wait_for(wait_until(entering.is_set), 2)
                assert marker.exists()
            finally:
                release.set()
                await asyncio.wait_for(wait_until(removed.is_set), 2)

        asyncio.run(run())


def test_deferred_delete_skips_replaced_marker_and_failed_exclusive_create(tmp_path, monkeypatch):
    import pytest
    from tgdl import history, publication_marker

    deferred = []
    monkeypatch.setattr(history, "defer_marker_removal", lambda *args: deferred.append(args))
    with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
        token = "f" * 32
        marker = ledger._publisher_marker(token)
        with ledger.publication_owner(token, defer_remove=True):
            with pytest.raises(FileExistsError):
                with ledger.publication_owner(token, defer_remove=True):
                    pytest.fail("exclusive creation must reject an existing owner's marker")
            assert deferred == [] and ledger.publication_active((token,), reap=False)

        assert len(deferred) == 1
        # Simulate an out-of-protocol replacement, keeping the original inode
        # alive to ensure the filesystem cannot recycle it between creations.
        marker.rename(marker.with_name("discarded-original"))
        with ledger.publication_owner(token, defer_remove=True):
            publication_marker._remove_released_marker(*deferred[0])
            assert marker.exists() and ledger.publication_active((token,), reap=False)

        publication_marker._remove_released_marker(*deferred[1])
        assert not marker.exists()
