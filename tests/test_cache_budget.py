"""SSD staging budget concurrency and cancellation tests."""
import asyncio
from types import SimpleNamespace

import pytest

from tgdl import cache_budget


def test_capacity_queues_then_releases(tmp_path, monkeypatch):
    budget = cache_budget._CacheBudget(capacity=10, reserve=5)
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=1000))

    async def run():
        await budget.acquire(tmp_path, 7)
        waiting = asyncio.create_task(budget.acquire(tmp_path, 6))
        await asyncio.sleep(0.02)
        assert not waiting.done()
        assert budget.active_bytes == 7
        await budget.release(7)
        await asyncio.wait_for(waiting, timeout=1)
        assert budget.active_bytes == 6
        await budget.release(6)
        assert budget.active_bytes == 0

    asyncio.run(run())


def test_waiter_cancel_does_not_consume_capacity(tmp_path, monkeypatch):
    budget = cache_budget._CacheBudget(capacity=10, reserve=5)
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=1000))

    async def run():
        await budget.acquire(tmp_path, 8)
        first = asyncio.create_task(budget.acquire(tmp_path, 4))
        second = asyncio.create_task(budget.acquire(tmp_path, 3))
        await asyncio.sleep(0.02)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        await budget.release(8)
        await asyncio.wait_for(second, timeout=1)
        assert budget.active_bytes == 3
        await budget.release(3)
        assert budget.active_bytes == 0

    asyncio.run(run())


def test_disk_reserve_waits_for_external_space(tmp_path, monkeypatch):
    budget = cache_budget._CacheBudget(capacity=20, reserve=10)
    free = [12]
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=free[0]))
    monkeypatch.setattr(cache_budget, "SPACE_POLL_SECONDS", 0.02)

    async def run():
        waiting = asyncio.create_task(budget.acquire(tmp_path, 6))
        await asyncio.sleep(0.04)
        assert not waiting.done()
        assert budget.active_bytes == 0
        free[0] = 20
        await asyncio.wait_for(waiting, timeout=1)
        assert budget.active_bytes == 6
        await budget.release(6)

    asyncio.run(run())


def test_oversized_file_fails_without_queue(tmp_path):
    budget = cache_budget._CacheBudget(capacity=20, reserve=10)

    async def run():
        with pytest.raises(cache_budget.CacheFileTooLarge, match="超过 SSD 缓存上限"):
            await budget.acquire(tmp_path, 21)
        assert budget.active_bytes == 0

    asyncio.run(run())


def test_reservation_releases_after_exception(tmp_path, monkeypatch):
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=10**12))
    cache_budget._budgets.clear()

    async def run():
        with pytest.raises(RuntimeError, match="simulated"):
            async with cache_budget.staging_reservation(tmp_path, 100):
                raise RuntimeError("simulated")
        budget = cache_budget._budgets[cache_budget._volume_key(tmp_path)]
        assert budget.active_bytes == 0

    asyncio.run(run())
    cache_budget._budgets.clear()


def test_orphaned_temp_file_counts_against_capacity(tmp_path, monkeypatch):
    budget = cache_budget._CacheBudget(capacity=10, reserve=0)
    orphan = cache_budget.temporary_root(tmp_path, create=True) / "tgdl-abc123_a"
    orphan.mkdir()
    (orphan / "data.mp4").write_bytes(b"x" * 9)
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=100))
    monkeypatch.setattr(cache_budget, "SPACE_POLL_SECONDS", 0.01)

    async def run():
        task = asyncio.create_task(budget.acquire(tmp_path, 2))
        await asyncio.sleep(0.03)
        assert not task.done()
        (orphan / "data.mp4").unlink()
        orphan.rmdir()
        await asyncio.wait_for(task, timeout=1)
        assert budget.active_bytes == 2
        await budget.release(2)

    asyncio.run(run())


def test_lease_untracks_only_its_own_directory(tmp_path, monkeypatch):
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=10**12))
    cache_budget._budgets.clear()

    async def run():
        async with cache_budget.staging_reservation(tmp_path, 10) as lease1:
            async with cache_budget.staging_reservation(tmp_path, 10) as lease2:
                first = tmp_path / "tgdl-first"
                second = tmp_path / "tgdl-second"
                first.mkdir()
                second.mkdir()
                lease1.track(first)
                lease2.track(second)
                budget = lease1.budget
                assert first.resolve() in budget._owned_directories
                assert second.resolve() in budget._owned_directories
            assert first.resolve() in budget._owned_directories
            assert second.resolve() not in budget._owned_directories
        assert not budget._owned_directories
        assert budget.active_bytes == 0

    asyncio.run(run())
    cache_budget._budgets.clear()

def test_regular_media_under_staging_root_does_not_consume_cache(tmp_path, monkeypatch):
    budget = cache_budget._CacheBudget(capacity=10, reserve=0)
    for relative in ("tgdl-by-peer/123/videos", "tgdl-news/videos", "tgdl-abcdefgh/videos"):
        folder = tmp_path / relative
        folder.mkdir(parents=True)
        (folder / "video.mp4").write_bytes(b"x" * 17)
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=100))

    async def run():
        await asyncio.wait_for(budget.acquire(tmp_path, 2), timeout=1)
        assert budget.active_bytes == 2
        await budget.release(2)

    asyncio.run(run())


def test_dedicated_cache_orphans_count_against_ssd_budget(tmp_path):
    from tgdl.temp_cleanup import own_temporary, temporary_root

    orphan = temporary_root(tmp_path, create=True) / "tgdl-orphan"
    orphan.mkdir()
    with own_temporary(orphan):
        (orphan / "pending.mp4").write_bytes(b"12345")
    budget = cache_budget._CacheBudget()
    budget._scan_roots.add(orphan.parent.resolve())
    assert budget._orphan_bytes(budget._scan_roots, budget._owned_directories) >= 5
    budget._owned_directories.add(orphan.resolve())
    assert budget._orphan_bytes(budget._scan_roots, budget._owned_directories) == 0


@pytest.mark.parametrize("slow", ["free-space", "orphan-scan"])
def test_stalled_ssd_probe_allows_release_and_cancel(tmp_path, monkeypatch, slow):
    import threading
    budget = cache_budget._CacheBudget(capacity=50, reserve=0)
    entered, release, returned = threading.Event(), threading.Event(), threading.Event()
    def stall():
        entered.set()
        try:
            assert release.wait(5)
        finally:
            returned.set()

    async def run():
        await budget.acquire(tmp_path, 4)
        if slow == "free-space":
            def usage(_dir):
                stall()
                return SimpleNamespace(free=100)
            monkeypatch.setattr(cache_budget.shutil, "disk_usage", usage)
        else:
            def orphans(_roots, _owned):
                stall()
                return 0
            monkeypatch.setattr(cache_budget._CacheBudget, "_orphan_bytes", staticmethod(orphans))
        head = asyncio.create_task(budget.acquire(tmp_path, 5))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            await asyncio.wait_for(budget.release(4), 1)
            head.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(head, 1)
            assert not returned.is_set() and not budget._waiters and budget.active_bytes == 0
        finally:
            release.set()
            await asyncio.gather(head, return_exceptions=True)
            if entered.is_set():
                assert await asyncio.to_thread(returned.wait, 2)
    asyncio.run(run())


def test_budget_rechecks_orphans_if_ownership_changes_during_probe(tmp_path, monkeypatch):
    import threading
    budget = cache_budget._CacheBudget(capacity=10, reserve=0)
    orphan = tmp_path / "tgdl-abandoned"
    entered, release, rechecked = threading.Event(), threading.Event(), threading.Event()
    seen = []

    def measure(_directory, roots, owned):
        seen.append(owned)
        if orphan in owned:
            entered.set()
            assert release.wait(5)
            return 100, 0
        rechecked.set()
        return 100, 9

    monkeypatch.setattr(budget, "_measure", measure)

    async def run():
        lease = cache_budget._Reservation(budget, tmp_path, tmp_path, "volume")
        lease.track(orphan)
        task = asyncio.create_task(budget.acquire(tmp_path, 2))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            # Its reservation ends without deleting the file; its 9 bytes now
            # count as orphaned and the old exclusion must not grant more space.
            lease.untrack()
            release.set()
            assert await asyncio.to_thread(rechecked.wait, 2)
            assert seen == [frozenset({orphan}), frozenset()]
            assert not task.done() and budget.active_bytes == 0
        finally:
            release.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    asyncio.run(run())


def test_separate_devices_do_not_share_stalled_budget_fifo(tmp_path, monkeypatch):
    import threading
    from types import SimpleNamespace

    broken, healthy = tmp_path / "bad", tmp_path / "good"
    entered, release = threading.Event(), threading.Event()
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(cache_budget, "_volume_key", lambda path: path.name)

    def disk_usage(path):
        if path == broken:
            entered.set()
            assert release.wait(5)
        return SimpleNamespace(free=100 * cache_budget.GIB)

    monkeypatch.setattr(cache_budget.shutil, "disk_usage", disk_usage)

    async def reserve(directory):
        async with cache_budget.staging_reservation(directory, 1):
            return True

    async def scenario():
        stuck = asyncio.create_task(reserve(broken))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            assert await asyncio.wait_for(reserve(healthy), 2)
            assert not stuck.done()
            stuck.cancel()
            await asyncio.gather(stuck, return_exceptions=True)
        finally:
            release.set()
            if not stuck.done():
                stuck.cancel()
                await asyncio.gather(stuck, return_exceptions=True)

    asyncio.run(scenario())
