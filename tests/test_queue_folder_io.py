"""A slow destination lookup must not stall the shared monitor event loop."""
import asyncio
import threading
from contextlib import closing

import pytest

from tgdl import downloader
from tgdl.history import DownloadHistory
from tests.test_throttle_workers import LIVE_JOB, ORDINARY_JOB, setup_workers


@pytest.mark.parametrize("account_id", ["default", "secondary"])
@pytest.mark.parametrize("stall_at", ["lookup", "first_binding"])
def test_stalled_folder_allows_other_transfer_and_cancel(tmp_path, monkeypatch, account_id, stall_at):
    _, _, db, _, launch, _, module = setup_workers(account_id, tmp_path, monkeypatch, include_live=True)
    entered, release, returned = threading.Event(), threading.Event(), threading.Event()
    actual_folder = downloader.peer_download_folder

    def slow_folder(root, title, entity, **kwargs):
        if title == "@old" and kwargs.get("create", True) == (stall_at == "first_binding"):
            entered.set()
            try:
                assert release.wait(6)
                return actual_folder(root, title, entity, **kwargs)
            finally:
                returned.set()
        return actual_folder(root, title, entity, **kwargs)

    async def run(ledger):
        downloaded = asyncio.Event()

        async def download(_client, message, folder, _base, _stats, *, history, peer_id,
                           claim_token, on_claim_committed, **kwargs):
            assert message.id == LIVE_JOB.message_id
            assert history.mark_claim_saved(account_id, peer_id, message.id, "video", folder / "sample.mp4",
                                            token=claim_token)
            on_claim_committed()
            downloaded.set()
            return folder / "sample.mp4"

        monkeypatch.setattr(downloader, "peer_download_folder", slow_folder)
        monkeypatch.setattr(module, "_download_with_retry", download)
        worker = launch()
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            # The second transfer didn't even exist when the first disk call hung.
            ledger.start_realtime(account_id, 200, "epoch", 10)
            assert ledger.commit_realtime(account_id, 200, "epoch", 11, [LIVE_JOB]) == (1, 11)
            await asyncio.wait_for(downloaded.wait(), 2)
            worker.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(worker, 1)
            assert not returned.is_set()
            assert not ledger.active_claims()
            assert not ledger.contains(ORDINARY_JOB.peer_id, ORDINARY_JOB.message_id)
            assert ledger.contains(LIVE_JOB.peer_id, LIVE_JOB.message_id)
        finally:
            release.set()
            if not worker.done():
                worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
            if entered.is_set():
                assert await asyncio.to_thread(returned.wait, 2)

    with closing(DownloadHistory(db)) as ledger:
        ledger.enqueue_media([ORDINARY_JOB])
        asyncio.run(run(ledger))


@pytest.mark.parametrize("stall_at", ["mkdir", "cache-root"])
def test_cancel_during_folder_setup_never_starts_transfer(tmp_path, monkeypatch, stall_at):
    from pathlib import Path
    from types import SimpleNamespace
    from tests.test_download_lease_fence import FakeClient, PAYLOAD

    folder = tmp_path / "videos"
    entered, release, returned = threading.Event(), threading.Event(), threading.Event()
    original_mkdir = Path.mkdir
    blocked = folder if stall_at == "mkdir" else downloader.temporary_root(folder)

    def mkdir(path, *args, **kwargs):
        if path == blocked:
            entered.set()
            try:
                assert release.wait(5)
                return original_mkdir(path, *args, **kwargs)
            finally:
                returned.set()
        return original_mkdir(path, *args, **kwargs)

    monkeypatch.setattr(Path, "mkdir", mkdir)
    client = FakeClient()
    msg = SimpleNamespace(id=1, media=SimpleNamespace(
        document=SimpleNamespace(size=len(PAYLOAD), mime_type="video/mp4")
    ))

    async def run():
        task = asyncio.create_task(downloader._download_one(
            client, msg, folder, "file", skip_existing=False, stats=downloader.DownloadStats(),
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 1)
            assert not returned.is_set()
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
            if entered.is_set():
                assert await asyncio.to_thread(returned.wait, 2)
    asyncio.run(run())
    assert client.calls == 0
    assert not list(tmp_path.rglob("*.mp4"))


def test_cancelled_first_binding_is_shared_by_a_second_account(tmp_path, monkeypatch):
    from telethon.tl.types import PeerChannel

    entered, release = threading.Event(), threading.Event()
    registrations = []
    original = downloader.peer_download_folder

    def folder(*args, **kwargs):
        if kwargs.get("create", True):
            registrations.append(kwargs["account_id"])
            entered.set()
            assert release.wait(5)
        return original(*args, **kwargs)

    monkeypatch.setattr(downloader, "peer_download_folder", folder)

    async def run():
        peer = PeerChannel(100)
        waiting = asyncio.Queue()
        setup = downloader.setup_disk_folder

        async def waiting_setup(*args, **kwargs):
            waiting.put_nowait(None)
            return await setup(*args, **kwargs)

        monkeypatch.setattr(downloader, "setup_disk_folder", waiting_setup)
        first = asyncio.create_task(downloader.monitor_download_folder(tmp_path, "shared", peer, account_id="A"))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            await asyncio.wait_for(waiting.get(), 2)
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(first, 1)
            second = asyncio.create_task(downloader.monitor_download_folder(tmp_path, "shared", peer, account_id="B"))
            # B must reuse the pending assignment rather than launching a new writer.
            await asyncio.wait_for(waiting.get(), 2)
            release.set()
            result = await asyncio.wait_for(second, 2)
            assert result == tmp_path / "shared"
            assert result.is_dir() and registrations == ["A"]
        finally:
            release.set()
            await asyncio.gather(first, return_exceptions=True)

    asyncio.run(run())
