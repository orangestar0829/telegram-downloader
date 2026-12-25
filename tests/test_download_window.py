"""Deterministic coverage for the monitor's bounded, client-local lane policy."""
import asyncio
import gc
from types import SimpleNamespace
from weakref import ref

import pytest

from tgdl import monitor_flow
from tgdl.download_window import DownloadWindows, LaneWindow
from tgdl.media_idle import current_media_idle


def test_loss_feedback_and_recovery_use_only_current_samples():
    window = LaneWindow()
    for _ in range(4):
        window.success(0, 4, 0.1, 1)
    assert window.limit == 3
    assert not window.stall(0, 2)  # Old completion from the previous window.
    assert not window.stall(1, 2)
    assert window.limit == 3
    assert window.stall(1, 3)
    assert window.limit == 1
    for _ in range(5):
        assert not window.success(2, 4, 0.1, 4)
    assert not window.success(2, 4, 9, 12)  # Slow read is not healthy evidence.
    assert window.success(2, 4, 0.1, 12)
    assert window.limit == 2
    for _ in range(8):
        assert not window.success(3, 2, 0.01, 15)  # Manual cap.
    assert window.limit == 2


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
        doc = SimpleNamespace(size=B * 12, dc_id=2)
        client = Client()
        flow = monitor_flow.MonitorFlow(monitor_flow.MonitorPause(), limiter, lambda: 4)
        settled = limiter.download_windows.get(client, 2, policy.generation)
        for index in range(2):
            target = tmp_path / str(index)
            await monitor_flow.monitor_download_document(client, doc, target, flow)
            assert target.read_bytes() == b"".join(bytes([n]) * B for n in range(12))
        assert sorted(starts) == sorted([n * B for n in range(12)] * 2)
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
        assert errors == 2 and window.limit == 1
        assert target.read_bytes() == b"".join(bytes([i])*B for i in range(8))

    asyncio.run(run())
