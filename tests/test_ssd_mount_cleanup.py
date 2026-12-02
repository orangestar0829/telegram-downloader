"""Startup/manual cleanup of the SSD's private cache on a Windows folder mount."""
import asyncio
import threading

import pytest

from tgdl import cache_budget, temp_cleanup
from tests.test_configured_volume_mount_root import _MOUNT, simulate_mounts


def _released(parent, name):
    stage = parent / name
    stage.mkdir()
    with temp_cleanup.own_temporary(stage):
        (stage / "data.mp4").write_bytes(b"staged data")
    return stage


@pytest.mark.parametrize("manual", [False, True], ids=["startup", "manual"])
def test_ssd_folder_mount_cleanup_preserves_boundaries(tmp_path, monkeypatch, manual):
    ssd = tmp_path / "MountedSSD"
    cache = temp_cleanup.temporary_root(ssd, create=True)
    abandoned = _released(cache, "tgdl-finished")
    outside = _released(ssd, "tgdl-outside-cache")
    nested = _released(cache, "tgdl-linked")
    active = cache / "tgdl-active"
    active.mkdir()
    legacy = cache / "tgdl-abcdef12"
    legacy.mkdir()
    (legacy / "data.mp4").write_bytes(b"legacy")
    simulate_mounts(monkeypatch, tags={ssd: _MOUNT, nested: _MOUNT}, registered=[ssd, nested])

    with temp_cleanup.own_temporary(active):
        result = temp_cleanup.inspect_cleanup(ssd, None, include_old_layout=manual)

    assert (result.deleted, result.active, result.failed) == (1, 1, [])
    assert not abandoned.exists()
    assert all(folder.exists() for folder in (outside, active, nested, legacy))
    assert result.legacy == ([legacy] if manual else [])


@pytest.mark.parametrize("untrusted", ["ssd", "cache"])
def test_no_ssd_cleanup_through_junction_or_nested_cache_mount(tmp_path, monkeypatch, untrusted):
    ssd = tmp_path / "MountedSSD"
    cache = temp_cleanup.temporary_root(ssd, create=True)
    stage = _released(cache, "tgdl-retained")
    tags, registered = ({ssd: _MOUNT}, []) if untrusted == "ssd" else (
        {ssd: _MOUNT, cache: _MOUNT}, [ssd, cache])
    simulate_mounts(monkeypatch, tags=tags, registered=registered)
    result = temp_cleanup.inspect_cleanup(ssd, None)
    assert result.deleted == 0
    if untrusted == "ssd":
        assert len(result.failed) == 1 and "真实目录" in result.failed[0]
    else:
        assert not result.failed
    assert (stage / "data.mp4").read_bytes() == b"staged data"


def test_cleaning_ssd_mount_releases_budget_waiter(tmp_path, monkeypatch):
    ssd = tmp_path / "MountedSSD"
    cache = temp_cleanup.temporary_root(ssd, create=True)
    _released(cache, "tgdl-abandoned")
    simulate_mounts(monkeypatch, tags={ssd: _MOUNT}, registered=[ssd])
    budget = cache_budget._CacheBudget(capacity=10, reserve=0)
    probed = threading.Event()
    original = budget._measure

    def measure(*args):
        free, orphan = original(*args)
        if orphan > budget.capacity:
            probed.set()
        return free, orphan

    monkeypatch.setattr(budget, "_measure", measure)
    monkeypatch.setattr(cache_budget, "SPACE_POLL_SECONDS", 0.01)

    async def run():
        waiter = asyncio.create_task(budget.acquire(ssd, 10))
        try:
            assert await asyncio.to_thread(probed.wait, 3) and not waiter.done()
            assert temp_cleanup.inspect_cleanup(ssd, None, include_old_layout=False).deleted == 1
            await asyncio.wait_for(waiter, 3)
            assert budget.active_bytes == 10
            await budget.release(10)
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)

    asyncio.run(run())
