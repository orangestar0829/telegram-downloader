"""The final OS operation owns its stage, never the shared SQLite writer or event loop."""
import asyncio
from contextlib import closing
import threading

import pytest

from tgdl import downloader
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.realtime_runtime import publish_staged
from tests.test_independent_publication_recovery import wait_until


@pytest.mark.parametrize("claimed", [True, False], ids=["scheduled", "push"])
def test_blocked_final_link_allows_other_queue_and_publish(tmp_path, monkeypatch, claimed):
    db = tmp_path / "ledger"
    work = PendingMedia(123, 1, "@a", "a", "photo", "a")
    other = PendingMedia(456, 2, "@b", "b", "photo", "b")
    media = tmp_path / "media"
    cache = tmp_path / "ready"
    media.mkdir()
    cache.write_bytes(b"complete")
    entered, resume = threading.Event(), threading.Event()
    original = downloader._publish_noclobber

    def disk_stall(source, dest):
        if dest == media / "a.jpg":
            entered.set()
            assert resume.wait(5)
        return original(source, dest)

    monkeypatch.setattr(downloader, "_publish_noclobber", disk_stall)

    async def run():
        with closing(DownloadHistory(db)) as h, closing(DownloadHistory(db, busy_timeout_ms=25)) as h2:
            h.start_realtime("a", 123, "e", 0)
            h.commit_realtime("a", 123, "e", 1, [work])
            token = h.try_claim("a", 123, 1) if claimed else None
            current = lambda: True
            task = asyncio.create_task(publish_staged(
                h, work, "a", "photos", cache, 8, media, ".jpg",
                current=current, epoch=None if claimed else "e", claim_token=token,
            ))
            try:
                assert await asyncio.to_thread(entered.wait, 2)
                assert not h.contains(123, 1) and not h2.contains(123, 1)
                intent = h2.publication_intent(123, 1)
                assert intent and h2.publication_active(intent)
                h2.enqueue_media([other])  # No busy timeout in the other account.
                claim = h2.try_claim("b", 456, 2)
                assert claim
                result = await asyncio.wait_for(publish_staged(
                    h2, other, "b", "photos", cache, 8, media, ".jpg",
                    current=current, claim_token=claim,
                ), 1)
                assert result == (media / "b.jpg", True)
                assert h.contains(456, 2) and not task.done()
                # Do not discard a stage from underneath the already-issued OS call.
                task.cancel()
                await asyncio.sleep(.01)
                assert not task.done()
                task.cancel()
                await asyncio.sleep(.01)
                assert not task.done() and h2.publication_active(intent)
            finally:
                resume.set()
                await asyncio.gather(task, return_exceptions=True)
            assert (media / "a.jpg").read_bytes() == b"complete"
            assert h2.contains(123, 1) or h2.recover_local_realtime_publications() == [(123, 1)]
            assert not h2.publication_active(intent, reap=False)
            # The owner is already unlocked, but deletion runs independently.
            await asyncio.wait_for(wait_until(
                lambda: not any((tmp_path / ".ledger.publishing").iterdir())
            ), 2)

    asyncio.run(run())


def test_replaced_claim_cannot_commit_and_winner_recovers_file(tmp_path, monkeypatch):
    db = tmp_path / "ledger"
    cache = tmp_path / "cache"
    cache.write_bytes(b"complete")
    dest = tmp_path / "same.jpg"
    job = PendingMedia(1, 1, "@a", "a", "photo", "same")
    entered, resume = threading.Event(), threading.Event()
    original = downloader._publish_noclobber

    def stall(src, target):
        entered.set()
        assert resume.wait(5)
        original(src, target)

    monkeypatch.setattr(downloader, "_publish_noclobber", stall)

    async def run():
        with closing(DownloadHistory(db)) as h, closing(DownloadHistory(db)) as other:
            h.enqueue_media([job])
            first = h.try_claim("a", 1, 1)
            task = asyncio.create_task(publish_staged(
                h, job, "a", "photos", cache, 8, tmp_path, ".jpg",
                current=lambda: True, claim_token=first,
            ))
            try:
                assert await asyncio.to_thread(entered.wait, 2)
                assert other.release_claim("a", 1, 1, token=first)
                second = other.try_claim("b", 1, 1)
                assert second
                # A different connection/process cannot replace the active intent
                # even for its own root, with a fully staged copy.
                other.start_realtime("b", 1, "e", 0)
                second_output = tmp_path / "other.jpg"
                assert other.publish_realtime_media(
                    job, "b", "e", "photos", 8, cache, lambda: second_output, original,
                ) is None
                assert not second_output.exists()
            finally:
                resume.set()
                result, = await asyncio.gather(task, return_exceptions=True)
            assert isinstance(result, downloader.DownloadLeaseLost)
            assert other.owns_claim("b", 1, 1, token=second)
            assert not other.contains(1, 1) and dest.read_bytes() == b"complete"
            assert other.recover_claimed_realtime_media("b", 1, 1, token=second) == dest
            assert other.contains(1, 1) and other.active_claims() == []
            assert other._connection.execute("SELECT account_id FROM downloaded_media").fetchone() == ("a",)

    asyncio.run(run())


def test_inode_less_volume_can_save_and_recover_without_trusting_size_alone(tmp_path, monkeypatch):
    from pathlib import Path
    from types import SimpleNamespace

    actual = Path.lstat
    src = tmp_path / "cached"
    dest = tmp_path / "photo.jpg"
    src.write_bytes(b"abcd")
    dest.write_bytes(b"efgh")

    def no_file_id(path):
        st = actual(path)
        if path not in (src, dest):
            return st
        return SimpleNamespace(st_mode=st.st_mode, st_ino=0, st_dev=st.st_dev, st_size=st.st_size,
                               st_mtime_ns=st.st_mtime_ns)

    monkeypatch.setattr(Path, "lstat", no_file_id)
    db = tmp_path / "db"
    with closing(DownloadHistory(db)) as h:
        identity = h.publication_source_identity(src, 4)
        assert identity.startswith("sha256:")
        intent = ("token", str(dest), identity, "photos", "a")
        assert h._verify_local_intent(intent) is None
        dest.unlink()
        job = PendingMedia(3, 8, "@chat", "chat", "photo", "photo")
        h.enqueue_media([job])
        token = h.try_claim("a", 3, 8)
        path, created = asyncio.run(publish_staged(
            h, job, "a", "photos", src, 4, tmp_path, ".jpg", current=lambda: True, claim_token=token,
        ))
        assert created and path == dest and h.contains(3, 8)
        assert h._verify_local_intent(intent) == dest
