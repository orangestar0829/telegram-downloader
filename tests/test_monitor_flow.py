"""Cooperative pause, aggregate speed limits, and live chunk lanes."""

import asyncio
import time
from types import SimpleNamespace

from tgdl import monitor_flow


def test_pause_acknowledges_only_after_registered_lane_stops():
    async def scenario():
        pause = monitor_flow.MonitorPause()
        started = asyncio.Event()
        transferred = []

        async def transfer():
            pause.register()
            try:
                started.set()
                for i in range(4):
                    await pause.checkpoint()
                    transferred.append(i)
                    await asyncio.sleep(0.04)
            finally:
                pause.unregister()

        worker = asyncio.create_task(transfer())
        await started.wait()
        pause.pause()
        await asyncio.wait_for(pause.wait_suspended(), 2)
        before = len(transferred)
        assert pause.suspended
        await asyncio.sleep(0.15)
        assert len(transferred) == before
        pause.resume()
        await asyncio.wait_for(worker, 3)
        assert transferred == [0, 1, 2, 3]

    asyncio.run(scenario())


def test_aggregate_speed_limit_is_shared():
    async def scenario():
        limiter = monitor_flow.SharedSpeedLimiter(1024 * 1024)
        start = time.monotonic()
        await asyncio.gather(
            limiter.consume(512 * 1024),
            limiter.consume(512 * 1024),
        )
        assert time.monotonic() - start >= 0.88
        limiter.bytes_per_second = 0
        await asyncio.wait_for(limiter.consume(512 * 1024), 0.5)

    asyncio.run(scenario())


def test_speed_limit_change_wakes_existing_download_quickly():
    async def scenario():
        limiter = monitor_flow.SharedSpeedLimiter(1024)
        task = asyncio.create_task(limiter.consume(monitor_flow.REQUEST_BYTES))
        await asyncio.sleep(0.1)
        assert not task.done()
        limiter.bytes_per_second = 0
        await asyncio.wait_for(task, 0.5)

    asyncio.run(scenario())


def test_document_dynamic_lanes_and_pause(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor_flow, "WINDOW_BYTES", monitor_flow.REQUEST_BYTES * 2)
    # Pin this regression's original forced window layout, not the new planner.
    monkeypatch.setattr(monitor_flow, "_window_span", lambda _: monitor_flow.WINDOW_BYTES)
    size = monitor_flow.REQUEST_BYTES * 8
    document = SimpleNamespace(size=size)

    class Client:
        def __init__(self):
            self.starts = []

        def iter_download(self, doc, *, offset, limit, **kwargs):
            self.starts.append(offset)

            async def blocks():
                for number in range(limit):
                    await asyncio.sleep(0.02)
                    yield bytes([(offset // monitor_flow.REQUEST_BYTES + number) % 256]) * monitor_flow.REQUEST_BYTES
            return blocks()

    async def scenario():
        client = Client()
        pause = monitor_flow.MonitorPause()
        limiter = monitor_flow.SharedSpeedLimiter(0)
        active_lanes = 1
        flow = monitor_flow.MonitorFlow(pause, limiter, lambda: active_lanes)
        completed = []
        download = asyncio.create_task(monitor_flow.monitor_download_document(
            client, document, tmp_path / "download.bin", flow,
            on_bytes=completed.append,
        ))
        await asyncio.sleep(0.03)
        active_lanes = 2
        for _ in range(30):
            if len(client.starts) >= 2:
                break
            await asyncio.sleep(0.02)
        assert len(client.starts) >= 2, "increasing lanes should start another window"
        pause.pause()
        await asyncio.wait_for(pause.wait_suspended(), 3)
        before = len(completed)
        await asyncio.sleep(0.1)
        assert len(completed) == before, "paused workers must stop writing"
        pause.resume()
        path = await asyncio.wait_for(download, 4)
        assert path.stat().st_size == size
        assert sum(completed) == size
        content = path.read_bytes()
        for index in range(8):
            start = index * monitor_flow.REQUEST_BYTES
            assert content[start:start + 8] == bytes([index]) * 8

    asyncio.run(scenario())


def test_reducing_lanes_hands_unfinished_range_to_active_lane(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor_flow, "WINDOW_BYTES", monitor_flow.REQUEST_BYTES * 4)
    # Pin this regression's original forced window layout, not the new planner.
    monkeypatch.setattr(monitor_flow, "_window_span", lambda _: monitor_flow.WINDOW_BYTES)
    size = monitor_flow.REQUEST_BYTES * 8
    first_window = monitor_flow.WINDOW_BYTES
    document = SimpleNamespace(size=size)

    class Client:
        def __init__(self):
            self.starts = []

        def iter_download(self, doc, *, offset, limit, **kwargs):
            self.starts.append(offset)

            async def blocks():
                for i in range(limit):
                    await asyncio.sleep(0.05)
                    index = offset // monitor_flow.REQUEST_BYTES + i
                    yield bytes([index]) * monitor_flow.REQUEST_BYTES

            return blocks()

    async def scenario():
        client = Client()
        lanes = 2
        flow = monitor_flow.MonitorFlow(
            monitor_flow.MonitorPause(),
            monitor_flow.SharedSpeedLimiter(0),
            lambda: lanes,
        )
        written = []
        task = asyncio.create_task(monitor_flow.monitor_download_document(
            client, document, tmp_path / "lanes.bin", flow,
            on_bytes=written.append,
        ))
        for _ in range(30):
            if len(client.starts) >= 2:
                break
            await asyncio.sleep(0.01)
        assert {0, first_window}.issubset(set(client.starts))
        lanes = 1
        path = await asyncio.wait_for(task, 5)
        assert any(first_window < offset < size for offset in client.starts), (
            "the first lane must receive the remaining part of a yielded window"
        )
        assert sum(written) == size
        content = path.read_bytes()
        for i in range(8):
            start = i * monitor_flow.REQUEST_BYTES
            assert content[start:start + 16] == bytes([i]) * 16

    asyncio.run(scenario())


def test_window_timeout_retries_from_last_committed_offset(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor_flow, "WINDOW_BYTES", monitor_flow.REQUEST_BYTES * 2)
    # Pin this regression's original forced window layout, not the new planner.
    monkeypatch.setattr(monitor_flow, "_window_span", lambda _: monitor_flow.WINDOW_BYTES)
    monkeypatch.setattr(monitor_flow, "CHUNK_IDLE_TIMEOUT", 0.04)
    monkeypatch.setattr(monitor_flow, "CHUNK_RETRIES", 1)
    document = SimpleNamespace(size=2 * monitor_flow.REQUEST_BYTES)

    class Client:
        def __init__(self):
            self.starts = []

        def iter_download(self, doc, *, offset, limit, **kwargs):
            self.starts.append(offset)

            async def blocks():
                if len(self.starts) == 1:
                    yield b"A" * monitor_flow.REQUEST_BYTES
                    await asyncio.sleep(0.1)  # Fail after one safely written block.
                else:
                    yield b"B" * monitor_flow.REQUEST_BYTES
            return blocks()

    async def scenario():
        client = Client()
        flow = monitor_flow.MonitorFlow(
            monitor_flow.MonitorPause(),
            monitor_flow.SharedSpeedLimiter(0),
            lambda: 1,
        )
        written = []
        path = await asyncio.wait_for(
            monitor_flow.monitor_download_document(
                client, document, tmp_path / "retry.bin", flow,
                on_bytes=written.append,
            ),
            timeout=4,
        )
        assert client.starts == [0, monitor_flow.REQUEST_BYTES]
        assert sum(written) == document.size
        content = path.read_bytes()
        assert content[:8] == b"A" * 8
        assert content[-8:] == b"B" * 8

    asyncio.run(scenario())


def test_last_ineligible_lane_can_return_work_after_fast_lane_finishes(tmp_path, monkeypatch):
    block = monitor_flow.REQUEST_BYTES
    monkeypatch.setattr(monitor_flow, "WINDOW_BYTES", block * 2)
    # Pin this regression's original forced window layout, not the new planner.
    monkeypatch.setattr(monitor_flow, "_window_span", lambda _: monitor_flow.WINDOW_BYTES)
    slow_offset = monitor_flow.WINDOW_BYTES

    async def scenario():
        allow_slow = asyncio.Event()
        slow_started = asyncio.Event()
        fast_finished = asyncio.Event()
        lane_count = 2
        total = 0
        starts = []

        class Client:
            def iter_download(self, document, *, offset, limit, **kwargs):
                starts.append(offset)

                async def blocks():
                    if offset == 0:
                        await slow_started.wait()
                    if offset == slow_offset:
                        slow_started.set()
                        await allow_slow.wait()
                    for i in range(limit):
                        yield bytes([offset // block + i]) * block
                return blocks()

        def received(count):
            nonlocal total
            total += count
            if total == slow_offset:
                fast_finished.set()

        document = SimpleNamespace(size=4 * block)
        flow = monitor_flow.MonitorFlow(
            monitor_flow.MonitorPause(), monitor_flow.SharedSpeedLimiter(0), lambda: lane_count,
        )
        task = asyncio.create_task(monitor_flow.monitor_download_document(
            Client(), document, tmp_path / "dynamic.bin", flow, on_bytes=received,
        ))
        try:
            await asyncio.wait_for(fast_finished.wait(), timeout=2)
            await asyncio.sleep(0.02)  # Allow the fast lane to try exiting its loop.
            lane_count = 1
            allow_slow.set()
            output = await asyncio.wait_for(task, timeout=2)
            assert starts == [0, slow_offset, slow_offset + block]
            assert total == document.size
            assert output.read_bytes() == b"".join(bytes([i]) * block for i in range(4))
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())


def test_expired_backup_window_does_not_create_telethon_iter_or_retry(tmp_path, monkeypatch):
    from datetime import datetime, timezone

    import pytest
    from telethon import TelegramClient
    from telethon.sessions import MemorySession
    from telethon.tl.types import Document

    from tgdl.downloader import DownloadLeaseLost, DownloadStats, _download_with_retry
    from tgdl.history import DownloadHistory, PendingMedia

    async def scenario():
        client = TelegramClient(MemorySession(), 1, "offline")
        original = client.iter_download
        streams = []
        checks = []

        def observe(*args, **kwargs):
            stream = original(*args, **kwargs)
            streams.append(stream)
            return stream

        monkeypatch.setattr(client, "iter_download", observe)
        document = Document(
            id=9, access_hash=2, file_reference=b"test", date=datetime.now(timezone.utc),
            mime_type="video/mp4", size=32 * 1024 * 1024, dc_id=2, attributes=[],
        )
        msg = SimpleNamespace(id=7, media=SimpleNamespace(document=document))
        history = DownloadHistory(tmp_path / "test.sqlite3")
        try:
            history.enqueue_media([PendingMedia(101, 7, "@x", "x", "video", "7")])
            token = history.try_claim("a", 101, 7)
            assert token

            def expired(*args, **kwargs):
                checks.append(True)
                return False

            monkeypatch.setattr(history, "begin_media_transfer", expired)
            stats = DownloadStats()
            with pytest.raises(DownloadLeaseLost, match="cannot start media transfer"):
                await _download_with_retry(
                    client, msg, tmp_path / "download", "7", stats, skip_existing=False,
                    retries=1, history=history, peer_id=101, account_id="a", claim_token=token,
                    monitor_flow=monitor_flow.MonitorFlow(
                        monitor_flow.MonitorPause(), monitor_flow.SharedSpeedLimiter(), lambda: 1,
                    ),
                )
            assert checks == [True] and streams == []
            assert stats.failed == 0 and not stats.media_timeout
        finally:
            history.close()

    asyncio.run(scenario())


def test_cancel_during_real_telethon_sender_initialization_preserves_cancel(tmp_path, monkeypatch):
    from datetime import datetime, timezone

    import pytest
    from telethon import TelegramClient
    from telethon.sessions import MemorySession
    from telethon.tl.types import Document

    async def scenario():
        client = TelegramClient(MemorySession(), 1, "offline")
        entered = asyncio.Event()

        async def borrow(_dc):
            entered.set()
            await asyncio.Future()

        monkeypatch.setattr(client, "_borrow_exported_sender", borrow)
        document = Document(
            id=9, access_hash=2, file_reference=b"test", date=datetime.now(timezone.utc),
            mime_type="video/mp4", size=4096, dc_id=2, attributes=[],
        )
        flow = monitor_flow.MonitorFlow(
            monitor_flow.MonitorPause(), monitor_flow.SharedSpeedLimiter(), lambda: 1,
        )
        task = asyncio.create_task(
            monitor_flow.monitor_download_document(client, document, tmp_path / "partial.mp4", flow)
        )
        try:
            await asyncio.wait_for(entered.wait(), 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())
