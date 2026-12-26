"""Deterministic coverage for the monitor's bounded, client-local lane policy."""
import asyncio
import gc
import time
from types import SimpleNamespace
from weakref import ref

import pytest

from tgdl import monitor_flow
from tgdl.download_window import DownloadWindows, LaneWindow
from tgdl.media_idle import current_media_idle
from tgdl.monitor_rpc import MediaFetchTimeout


def test_loss_feedback_and_recovery_use_only_current_samples():
    window = LaneWindow()
    assert window.limit is None and window.effective(4) == 4
    assert window.effective(8) == 8
    for _ in range(4):
        assert not window.success(0, 4, 0.1, 1, 512*1024)
    assert window.limit is None
    assert not window.stall(0, 4, 2)
    assert window.stall(0, 4, 3)
    assert window.limit == 2
    assert not window.stall(0, 4, 4)  # Old completion from pre-loss window.
    for _ in range(5):
        assert not window.success(1, 4, 0.1, 4, 512*1024)
    assert not window.success(1, 4, 9, 12, 512*1024)  # Slow read is not healthy evidence.
    assert window.success(1, 4, 0.1, 12, 512*1024)
    assert window.limit == 3
    for _ in range(8):
        assert not window.success(2, 2, 0.01, 15, 512*1024)  # Manual cap.
    assert window.effective(2) == 2
    assert window.limit == 3


def test_feedback_respects_current_manual_and_governor_ceiling():
    window = LaneWindow()
    assert window.effective(1) == 1
    assert not window.stall(0, 1, 1)
    assert not window.stall(0, 1, 2)
    assert window.limit is None
    assert window.effective(8) == 8  # A temporary floor did not create another one.
    assert not window.stall(1, 8, 3)
    assert window.stall(1, 6, 4)
    assert window.limit == 3
    assert window.effective(2) == 2
    assert window.effective(6) == 3


def test_recovery_needs_same_healthy_bytes_with_128_kib_requests():
    window = LaneWindow()
    window.stall(0, 8, 1)
    assert window.stall(0, 8, 2)
    assert window.limit == 4
    for _ in range(15):
        assert not window.success(1, 8, 0.1, 11, 128*1024)
    assert window.limit == 4
    assert window.success(1, 8, 0.1, 11, 128*1024)
    assert window.limit == 5


def test_feedback_never_pins_clients_or_crosses_dc_generation_idle_or_lru():
    class Client:
        pass

    tick = [0]
    pool = DownloadWindows(lambda: tick[0])
    first, second = Client(), Client()
    original = pool.get(first, 1, 0)
    assert pool.get(first, 1, 0) is original
    assert pool.get(second, 1, 0) is not original
    assert pool.get(first, 2, 0) is not original
    assert pool.get(first, 1, 1) is not original
    current = pool.get(first, 1, 1)
    tick[0] = 301
    assert pool.get(first, 1, 1) is not current
    current = pool.get(first, 1, 1)
    for dc in range(2, 11):
        pool.get(second, dc, 1)
    assert pool.get(first, 1, 1) is not current
    gone = ref(first)
    del first
    gc.collect()
    assert gone() is None


@pytest.mark.parametrize("governed,server_wait", [(True, False), (True, True), (False, False)])
def test_monitor_uses_only_healthy_network_bytes(tmp_path, monkeypatch, governed, server_wait):
    """Same client/endpoint, two fresh simulated files. No real Telegram traffic."""
    B = monitor_flow.REQUEST_BYTES
    monkeypatch.setattr(monitor_flow, "WINDOW_BYTES", B)
    starts = []

    class Client:
        def iter_download(self, doc, *, offset, **kw):
            async def blocks():
                starts.append(offset)
                if server_wait:
                    current_media_idle(self).server_wait(1)
                await asyncio.sleep(0)
                yield bytes([offset // B]) * B
            return blocks()

    async def run():
        limiter = monitor_flow.SharedSpeedLimiter()
        policy = limiter.bind_auto_throttle(log=lambda _: None)
        policy.configure(0, governed)
        doc = SimpleNamespace(size=B * 64, dc_id=2)
        client = Client()
        flow = monitor_flow.MonitorFlow(monitor_flow.MonitorPause(), limiter, lambda: 4)
        settled = limiter.download_windows.get(client, 2, policy.generation)
        # Set up a prior, cooled-off loss: unthrottled clients now start at
        # the normal ceiling, so prove that *recovery* ignores server sleeps.
        old = time.monotonic() - 20
        settled.stall(0, 4, old - 1)
        assert settled.stall(0, 4, old)
        for index in range(2):
            target = tmp_path / str(index)
            await monitor_flow.monitor_download_document(client, doc, target, flow)
            assert target.read_bytes() == b"".join(bytes([n]) * B for n in range(64))
        assert sorted(starts) == sorted([n * B for n in range(64)] * 2)
        assert settled.limit == (4 if governed and not server_wait else 2)

    asyncio.run(run())


def test_monitor_stalls_cut_lanes_but_preserve_all_bytes(tmp_path, monkeypatch):
    B = monitor_flow.REQUEST_BYTES
    monkeypatch.setattr(monitor_flow, "WINDOW_BYTES", B)
    errors = 0
    class Client:
        def iter_download(self, doc, *, offset, **kw):
            async def blocks():
                nonlocal errors
                if errors < 2:
                    errors += 1
                    raise ConnectionResetError("offline")
                yield bytes([offset // B]) * B
            return blocks()

    async def run():
        limiter = monitor_flow.SharedSpeedLimiter()
        policy = limiter.bind_auto_throttle(log=lambda _: None)
        policy.configure(0, True)
        doc = SimpleNamespace(size=B*8, dc_id=1)
        client = Client()
        flow = monitor_flow.MonitorFlow(monitor_flow.MonitorPause(), limiter, lambda: 4)
        window = limiter.download_windows.get(client, 1, policy.generation)
        target = await monitor_flow.monitor_download_document(client, doc, tmp_path / "stalls", flow)
        assert errors == 2 and window.limit == 2
        assert target.read_bytes() == b"".join(bytes([i])*B for i in range(8))

    asyncio.run(run())


@pytest.mark.parametrize("size,ceiling", [
    (16*1024**2, 4), (16*1024**2, 8), (32*1024**2, 8),
    (monitor_flow.REQUEST_BYTES+1, 8), (4*monitor_flow.REQUEST_BYTES, 4),
    (7*monitor_flow.REQUEST_BYTES-1, 8), (9*monitor_flow.REQUEST_BYTES, 8),
])
def test_fresh_monitor_uses_full_existing_ceiling(tmp_path, size, ceiling):
    B = monitor_flow.REQUEST_BYTES
    blocks = (size + B - 1) // B
    required = min(ceiling, blocks)

    async def run():
        started = set()
        all_started = asyncio.Event()
        release = asyncio.Event()
        requests = []

        class Client:
            def iter_download(self, doc, *, offset, limit, chunk_size, request_size, **kw):
                assert chunk_size == request_size == 128*1024
                async def blocks():
                    started.add(offset)
                    if len(started) == required:
                        all_started.set()
                    await release.wait()
                    for i in range(limit):
                        position = offset + i*B
                        requests.append(position)
                        yield bytes([position//B]) * min(B, size-position)
                return blocks()

        limiter = monitor_flow.SharedSpeedLimiter()
        policy = limiter.bind_auto_throttle(log=lambda _: None)
        policy.set_flow_ceiling(1, ceiling)
        policy.configure(0, True)
        flow = monitor_flow.MonitorFlow(monitor_flow.MonitorPause(), limiter, lambda: policy.effective_chunks)
        client = Client()
        file = tmp_path / "cold"
        task = asyncio.create_task(monitor_flow.monitor_download_document(
            client, SimpleNamespace(size=size, dc_id=2), file, flow,
        ))
        try:
            # No block may complete before the physically possible lanes begin.
            await asyncio.wait_for(all_started.wait(), 3)
            assert started == {n * monitor_flow._window_span(size) for n in range(required)}
        finally:
            release.set()
            await task
        assert sorted(requests) == [i*B for i in range(blocks)]
        assert file.read_bytes() == b"".join(bytes([i])*min(B, size-i*B) for i in range(blocks))
        assert limiter.download_windows.get(client, 2, policy.generation).limit is None

    asyncio.run(run())


def test_real_exhausted_rpc_timeout_feedback_preserves_file_retry_boundary(tmp_path, monkeypatch):
    B = monitor_flow.REQUEST_BYTES
    monkeypatch.setattr(monitor_flow, "WINDOW_BYTES", B)
    real, delays = asyncio.sleep, []

    async def sleep(delay):
        delays.append(delay)
        await real(0)
    names = {name: getattr(asyncio, name) for name in dir(asyncio) if not name.startswith("__")}
    monkeypatch.setattr(monitor_flow, "asyncio", SimpleNamespace(**{**names, "sleep": sleep}))

    async def run():
        class Client:
            def __init__(self):
                self.timeout = None
                self.requests = []
            def iter_download(self, doc, *, offset, **kw):
                async def blocks():
                    self.requests.append(offset)
                    if self.timeout is not None:
                        if offset == 0:
                            raise self.timeout
                        await asyncio.Future()  # Cancellation must join sibling lanes.
                    yield bytes([offset // B]) * B
                return blocks()

        limiter = monitor_flow.SharedSpeedLimiter()
        policy = limiter.bind_auto_throttle(log=lambda _: None)
        policy.set_flow_ceiling(1, 4)
        policy.configure(0, True)
        flow = monitor_flow.MonitorFlow(monitor_flow.MonitorPause(), limiter, lambda: policy.effective_chunks)
        client = Client()
        doc = SimpleNamespace(size=B*8, dc_id=1)
        window = limiter.download_windows.get(client, 1, policy.generation)
        for index in range(2):
            # Telethon's exhausted RPC is normalized to this ValueError subclass
            # by DiagnosticTelegramClient._call. The block is asked for again in
            # place; then its exact type and identity reach the file retry policy.
            client.timeout = MediaFetchTimeout("Telegram 取文件请求超时")
            client.timeout.__cause__ = ValueError("Request was unsuccessful 6 time(s)")
            client.requests.clear()
            delays.clear()
            with pytest.raises(MediaFetchTimeout) as raised:
                await monitor_flow.monitor_download_document(client, doc, tmp_path / str(index), flow)
            assert raised.value is client.timeout
            assert client.requests.count(0) == 1 + monitor_flow.CHUNK_RETRIES and delays == [1, 2]
            assert window.limit == (2 if index == 0 else 1)  # Every second timeout halves it.
        client.timeout = None
        client.requests.clear()
        file = await monitor_flow.monitor_download_document(client, doc, tmp_path / "healthy", flow)
        assert sorted(client.requests) == [n*B for n in range(8)]
        assert file.read_bytes() == b"".join(bytes([i])*B for i in range(8))
        assert window.limit == 1  # Immediate recovery does not bypass cooling.

    asyncio.run(run())
