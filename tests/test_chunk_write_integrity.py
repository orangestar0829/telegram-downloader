"""Check file contents and publication, not just preallocated length."""
import asyncio
import threading
from contextlib import closing
from pathlib import Path

import pytest

from tgdl import chunked, downloader, monitor_flow, temp_cleanup
from tgdl.history import DownloadHistory
from tests.test_chunked import FakeClient
from tests.test_download_integrity import BASE, PEER, message


def flow(monitored):
    if monitored:
        return monitor_flow.MonitorFlow(
            monitor_flow.MonitorPause(), monitor_flow.SharedSpeedLimiter(), lambda: 1,
        )


def patch_output(monkeypatch, folder, wrapper):
    original = Path.open

    def open_file(path, mode="r", *args, **kwargs):
        handle = original(path, mode, *args, **kwargs)
        if mode == "r+b" and path.name == "data.mp4" and folder in path.parents:
            return wrapper(handle)
        return handle

    monkeypatch.setattr(Path, "open", open_file)


class Wrapped:
    def __init__(self, handle):
        self.handle = handle

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.handle.close()

    def seek(self, pos):
        return self.handle.seek(pos)


@pytest.mark.parametrize("monitored", [False, True], ids=["manual", "monitor"])
@pytest.mark.parametrize("persistent", [False, True], ids=["retry", "permanent"])
def test_partial_block_and_close_error_never_publish_holes(
    tmp_path, monkeypatch, monitored, persistent,
):
    # Force small offline documents through real downloader publication/history.
    monkeypatch.setattr(chunked, "MIN_CHUNKED_BYTES", 1)
    size = chunked.REQUEST_BYTES
    data = b"A" * size + b"x" * 17
    folder = tmp_path / "media"
    fault_at = size if monitored else 0
    fault_count = 0

    class BadClose(Wrapped):
        failed = False

        def write(self, buf):
            nonlocal fault_count
            if self.handle.tell() == fault_at and (not fault_count or persistent):
                fault_count += 1
                self.failed = True
                # Simulate an accepted buffered write whose flush later fails:
                # only a prefix actually made it to the preallocated file.
                self.handle.write(buf[:3])
                return len(buf)
            # Short positive writes are valid on unbuffered file handles.
            return self.handle.write(buf[:max(1, len(buf) // 2)])

        def __exit__(self, *exc):
            super().__exit__(*exc)
            if self.failed:
                raise OSError("injected flush/close failure")

    patch_output(monkeypatch, folder, BadClose)
    with closing(DownloadHistory(tmp_path / "state.sqlite3")) as history:
        stats = downloader.DownloadStats()
        logs = []
        run = downloader._download_one(
            FakeClient(data), message(len(data)), folder, BASE, chunk_concurrency=2,
            monitor_flow=flow(monitored), skip_existing=True, stats=stats,
            history=history, peer_id=PEER, on_saved=logs.append,
        )
        if persistent:
            with pytest.raises(OSError, match="injected flush/close failure"):
                asyncio.run(run)
            assert fault_count >= 1 and stats.saved == 0 and not logs
            assert not history.contains(PEER, 12) and not list(folder.glob("*.mp4"))
        else:
            out = asyncio.run(run)
            assert fault_count == 1 and out.read_bytes() == data
            assert stats.saved == len(logs) == 1 and history.contains(PEER, 12)


@pytest.mark.parametrize("monitored", [False, True], ids=["manual", "monitor"])
def test_stalled_write_allows_other_download_and_drains_before_cleanup(
    tmp_path, monkeypatch, monitored,
):
    monkeypatch.setattr(chunked, "MIN_CHUNKED_BYTES", 1)
    slow, fast = tmp_path / "slow", tmp_path / "fast"
    entered, release = threading.Event(), threading.Event()
    data = b"some nonzero bytes"

    class Slow(Wrapped):
        def write(self, buf):
            entered.set()
            assert release.wait(4), "blocked write froze the download loop"
            return self.handle.write(buf)

    patch_output(monkeypatch, slow, Slow)
    with closing(DownloadHistory(tmp_path / "state.sqlite3")) as history:
        async def run():
            a = asyncio.create_task(downloader._download_one(
                FakeClient(data), message(len(data)), slow, BASE, chunk_concurrency=2,
                monitor_flow=flow(monitored), skip_existing=True, stats=downloader.DownloadStats(),
                history=history, peer_id=PEER,
            ))
            try:
                assert await asyncio.to_thread(entered.wait, 2)
                a.cancel()
                saved = await asyncio.wait_for(downloader._download_one(
                    FakeClient(data), message(len(data)), fast, BASE, chunk_concurrency=2,
                    monitor_flow=flow(monitored), skip_existing=True, stats=downloader.DownloadStats(),
                ), 2)
                assert saved.read_bytes() == data
                a.cancel()
                await asyncio.sleep(0.03)
                assert not a.done() and list(slow.rglob(temp_cleanup.MARKER))
            finally:
                release.set()
                result, = await asyncio.gather(a, return_exceptions=True)
            assert isinstance(result, asyncio.CancelledError)
            assert not list((slow / temp_cleanup.CACHE_DIR).iterdir())
            assert not list(slow.glob("*.mp4")) and not history.contains(PEER, 12)

        asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True], ids=["manual", "monitor"])
def test_one_file_cannot_fill_all_staging_seats_on_its_volume(tmp_path, monkeypatch, monitored):
    monkeypatch.setattr(chunked, "MIN_CHUNKED_BYTES", 1)
    monkeypatch.setattr(monitor_flow, "WINDOW_BYTES", chunked.REQUEST_BYTES)
    # Force the same lexical volume even when the test runner uses unusual mounts.
    monkeypatch.setattr(temp_cleanup, "disk_volume_key", lambda path: "test-volume")
    slow, fast = tmp_path / "slow", tmp_path / "fast"
    entered, release = threading.Event(), threading.Event()
    data = b"s" * (2 * chunked.REQUEST_BYTES)

    class Slow(Wrapped):
        def write(self, buf):
            entered.set()
            assert release.wait(5)
            return self.handle.write(buf)

    patch_output(monkeypatch, slow, Slow)

    async def run():
        ready, starts = asyncio.Event(), set()

        class TwoReadyLanes:
            def iter_download(self, doc, *, offset, limit, **kwargs):
                async def blocks():
                    starts.add(offset)
                    if len(starts) == 2:
                        ready.set()
                    assert limit == 1
                    end = offset + chunked.REQUEST_BYTES
                    yield data[offset:end]
                return blocks()

        slow_flow = monitor_flow.MonitorFlow(
            monitor_flow.MonitorPause(), monitor_flow.SharedSpeedLimiter(), lambda: 2,
        ) if monitored else None
        a = asyncio.create_task(downloader._download_one(
            TwoReadyLanes(), message(len(data)), slow, BASE, chunk_concurrency=2,
            monitor_flow=slow_flow, skip_existing=True, stats=downloader.DownloadStats(),
        ))
        try:
            # Both network lanes get their first block, even while the first
            # writer is stuck. The second lane must not reserve another seat.
            await asyncio.wait_for(ready.wait(), 2)
            assert await asyncio.to_thread(entered.wait, 2)
            fast_data = b"healthy media"
            saved = await asyncio.wait_for(downloader._download_one(
                FakeClient(fast_data), message(len(fast_data)), fast, BASE, chunk_concurrency=2,
                monitor_flow=flow(monitored), skip_existing=True, stats=downloader.DownloadStats(),
            ), 2)
            assert saved.read_bytes() == fast_data
            assert not a.done()
        finally:
            a.cancel()
            release.set()
            outcome, = await asyncio.gather(a, return_exceptions=True)
        assert isinstance(outcome, asyncio.CancelledError)

    asyncio.run(run())
