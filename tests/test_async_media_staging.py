"""Offline slow-media-volume and staging ownership regressions."""
from unittest.mock import AsyncMock
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path

import pytest

from tgdl import downloader, monitor_flow, temp_cleanup
from tgdl.history import DownloadHistory
from tests.test_download_integrity import BASE, COMPLETE, PEER, Client, message


async def wait(event):
    async def poll():
        while not event.is_set():
            await asyncio.sleep(0.005)
    await asyncio.wait_for(poll(), 2)


@pytest.mark.parametrize("where", ["initial", "cross_volume", "preallocate"])
def test_other_channel_completes_during_blocked_staging(tmp_path, monkeypatch, where):
    path_a, path_b = tmp_path / "A", tmp_path / "B"
    entered, release = threading.Event(), threading.Event()
    real_owner, real_open = downloader.own_temporary, Path.open

    def block():
        entered.set()
        assert release.wait(5), "staging blocked the event loop"

    @contextmanager
    def slow_owner(path, **kwargs):
        with real_owner(path, **kwargs):
            stage = "cross_volume" if path.name.startswith("tgdl-publish-") else "initial"
            if path_a in path.parents and where == stage:
                block()
            yield

    def slow_open(path, mode="r", *args, **kwargs):
        if where == "preallocate" and path_a in path.parents and path.name == "data.mp4" and mode == "wb":
            block()
        return real_open(path, mode, *args, **kwargs)

    class ChunkClient(Client):
        def iter_download(self, *args, **kwargs):
            raise AssertionError("canceled preparation cannot start network I/O")

    monkeypatch.setattr(downloader, "own_temporary", slow_owner)
    monkeypatch.setattr(Path, "open", slow_open)
    monkeypatch.setattr(downloader, "same_volume",
                        AsyncMock(side_effect=lambda src, dst, **kw: dst != path_a or where != "cross_volume"))

    async def run():
        stats = downloader.DownloadStats()
        client, msg, flow = Client(), message(), None
        if where == "preallocate":
            client, msg = ChunkClient(), message(size=16 * 1024**2)
            flow = monitor_flow.MonitorFlow(
                monitor_flow.MonitorPause(), monitor_flow.SharedSpeedLimiter(), lambda: 2,
            )
        a = asyncio.create_task(downloader._download_one(
            client, msg, path_a, BASE, skip_existing=False, stats=stats, monitor_flow=flow,
        ))
        try:
            await wait(entered)
            a.cancel()
            result = await asyncio.wait_for(downloader._download_one(
                Client(), message(), path_b, BASE, skip_existing=False, stats=downloader.DownloadStats(),
            ), 2)
            assert result.read_bytes() == COMPLETE and not a.done()
            a.cancel()
            await asyncio.sleep(0)
            assert list(path_a.rglob(temp_cleanup.MARKER))
        finally:
            release.set()
            outcome, = await asyncio.gather(a, return_exceptions=True)
        assert isinstance(outcome, asyncio.CancelledError)
        assert stats.saved == 0 and not list((path_a / temp_cleanup.CACHE_DIR).iterdir())
        assert not (path_a / f"{BASE}.mp4").exists()

    asyncio.run(run())


def test_cancel_queued_save_cleans_stage_while_default_executor_is_occupied(tmp_path, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    queued = asyncio.Event()
    actual = downloader.finish_file_write

    def block():
        entered.set()
        assert release.wait(5)

    async def track(write, *args, **kwargs):
        if write is downloader._publish_media:
            queued.set()
        return await actual(write, *args, **kwargs)

    monkeypatch.setattr(downloader, "finish_file_write", track)
    path = tmp_path / "media"

    async def run():
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        busy = loop.run_in_executor(None, block)
        task = asyncio.create_task(downloader._download_one(
            Client(), message(), path, BASE, skip_existing=False, stats=downloader.DownloadStats(),
        ))
        try:
            await wait(entered)
            await asyncio.wait_for(queued.wait(), 2)
            task.cancel()
            done, _ = await asyncio.wait({task}, timeout=2)
            assert task in done and task.cancelled()
            assert not list((path / temp_cleanup.CACHE_DIR).iterdir())
        finally:
            release.set()
            await asyncio.gather(busy, task, return_exceptions=True)
        assert not (path / f"{BASE}.mp4").exists()

    asyncio.run(run())


def test_shared_cache_root_does_not_require_draining_on_cancel(tmp_path, monkeypatch):
    actual = downloader.temporary_root
    entered, release, returned = threading.Event(), threading.Event(), threading.Event()

    def slow_root(path, *, create=False):
        entered.set()
        try:
            assert release.wait(5)
            return actual(path, create=create)
        finally:
            returned.set()

    monkeypatch.setattr(downloader, "temporary_root", slow_root)

    async def run():
        client = Client()
        task = asyncio.create_task(downloader._download_one(
            client, message(), tmp_path, BASE, skip_existing=False, stats=downloader.DownloadStats(),
        ))
        try:
            await wait(entered)
            task.cancel()
            done, _ = await asyncio.wait({task}, timeout=1)
            assert task in done and task.cancelled() and not returned.is_set()
            assert client.calls == 0
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
            await wait(returned)
    asyncio.run(run())
    assert not list((tmp_path / temp_cleanup.CACHE_DIR).iterdir())


def test_single_busy_volume_cannot_occupy_every_staging_worker(tmp_path, monkeypatch):
    slow, healthy = tmp_path / "slow", tmp_path / "healthy"
    monkeypatch.setattr(temp_cleanup, "disk_volume_key", lambda path: path.name)
    entered, release = threading.Event(), threading.Event()
    lock = threading.Lock()
    active = 0
    cleaned = []

    def block():
        nonlocal active
        with lock:
            active += 1
            if active == temp_cleanup._STAGING_PER_VOLUME:
                entered.set()
        assert release.wait(5)

    async def run():
        pending = [asyncio.create_task(temp_cleanup.run_staging_write(block, path=slow)) for _ in range(8)]
        cleanup = asyncio.create_task(temp_cleanup.run_staging_write(
            lambda: cleaned.append(True), path=slow, must_run=True,
        ))
        try:
            await wait(entered)
            cleanup.cancel()
            await asyncio.sleep(0)
            cleanup.cancel()
            assert await asyncio.wait_for(temp_cleanup.run_staging_write(
                lambda: "ok", path=healthy,
            ), 2) == "ok"
            assert active == temp_cleanup._STAGING_PER_VOLUME and not cleaned
            queued = pending[temp_cleanup._STAGING_PER_VOLUME:]
            for task in queued:
                task.cancel()
            done, _ = await asyncio.wait(queued, timeout=1)
            assert len(done) == len(queued)
        finally:
            release.set()
            await asyncio.gather(*pending, cleanup, return_exceptions=True)
        assert cleanup.cancelled() and cleaned == [True]

    asyncio.run(run())


@pytest.mark.parametrize("cross_volume", [False, True])
def test_commit_and_success_log_precede_cancelled_stage_cleanup(tmp_path, monkeypatch, cross_volume):
    actual = downloader.own_temporary
    path = tmp_path / "media"
    entered, release = threading.Event(), threading.Event()

    @contextmanager
    def owner(directory, **kwargs):
        with actual(directory, **kwargs):
            yield
            if directory.name.startswith("tgdl-publish-") == cross_volume:
                entered.set()
                assert release.wait(5)

    monkeypatch.setattr(downloader, "own_temporary", owner)
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=not cross_volume))

    async def run():
        stats, logs = downloader.DownloadStats(), []
        with closing(DownloadHistory(tmp_path / "history")) as db:
            task = asyncio.create_task(downloader._download_one(
                Client(), message(), path, BASE, skip_existing=False, stats=stats,
                history=db, peer_id=PEER, on_saved=logs.append,
            ))
            try:
                await wait(entered)
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done() and db.contains(PEER, message().id)
                assert stats.saved == 1 and len(logs) == 1 and "[下载完成]" in logs[0]
            finally:
                release.set()
                outcome, = await asyncio.gather(task, return_exceptions=True)
            assert isinstance(outcome, asyncio.CancelledError)
        assert (path / f"{BASE}.mp4").read_bytes() == COMPLETE

    asyncio.run(run())
