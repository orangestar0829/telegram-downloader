"""Mount-volume isolation reaches consumers above the read-probe pool."""
import asyncio
import shutil
import stat
import threading
from contextlib import closing
from pathlib import Path, PureWindowsPath
from types import SimpleNamespace

import pytest

from tgdl import cache_budget, disk_probe, downloader, realtime_runtime, temp_cleanup
from tgdl.history import DownloadHistory
from tests.test_async_media_staging import wait
from tests.test_download_integrity import BASE, COMPLETE, Client, message
from tests.test_independent_publication_recovery import wait_until


class WinPath(PureWindowsPath):
    def absolute(self):
        assert self.is_absolute()
        return self


def test_cache_size_excludes_windows_reparse_descendants(tmp_path, monkeypatch):
    private = tmp_path / "owned"
    private.mkdir()
    mount = private / "junction"
    mount.mkdir()
    (mount / "outside.bin").write_bytes(b"x" * 4096)
    (private / "local.bin").write_bytes(b"local")
    shortcut = private / "shortcut"
    shortcut.write_bytes(b"x" * 2048)
    stat_path = Path.lstat

    def lstat(path):
        if path in (mount, shortcut):
            info = stat_path(path)
            return SimpleNamespace(st_mode=info.st_mode, st_size=info.st_size,
                                   st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
        return stat_path(path)

    monkeypatch.setattr(Path, "lstat", lstat)
    assert temp_cleanup._size(private) == len(b"local")


def test_reparse_owner_marker_is_neither_cleaned_nor_charged(tmp_path, monkeypatch):
    cache = temp_cleanup.temporary_root(tmp_path, create=True)
    stage = cache / "tgdl-stage"
    stage.mkdir()
    with temp_cleanup.own_temporary(stage):
        (stage / "data.mp4").write_bytes(b"payload")
    owner = stage / temp_cleanup.MARKER
    is_link = temp_cleanup.is_link_or_reparse_point
    monkeypatch.setattr(temp_cleanup, "is_link_or_reparse_point", lambda p: p == owner or is_link(p))
    assert temp_cleanup.staging_orphan_bytes(stage) == 0
    assert temp_cleanup.inspect_cleanup(tmp_path, None, include_old_layout=False).deleted == 0
    assert (stage / "data.mp4").read_bytes() == b"payload"


def test_resolved_ssd_mount_does_not_charge_unmanaged_volume_root_siblings(tmp_path, monkeypatch):
    # A registered folder mount can resolve to a different spelling (e.g.
    # a drive letter). That cannot make manual cleanup scan the disk root.
    mount, volume = tmp_path / "folder-mount", tmp_path / "drive-root"
    mount.mkdir()
    volume.mkdir()
    legacy = volume / "tgdl-abcdefgh"
    legacy.mkdir()
    (legacy / "data.mp4").write_bytes(b"x" * 5000)
    measured = threading.Event()
    real_resolve = Path.resolve
    real_link_check = cache_budget.is_link_or_reparse_point

    class SmallBudget(cache_budget._CacheBudget):
        def __init__(self):
            super().__init__(capacity=4096, reserve=0)

        @staticmethod
        def _measure(directory, roots, owned):
            if volume in roots:
                measured.set()
            return shutil.disk_usage(directory).free, SmallBudget._orphan_bytes(roots, owned)

    monkeypatch.setattr(Path, "resolve", lambda p, *a, **kw: volume if p == mount else real_resolve(p, *a, **kw))
    monkeypatch.setattr(cache_budget, "is_link_or_reparse_point", lambda p: p == mount or real_link_check(p))
    monkeypatch.setattr(cache_budget, "_volume_key", lambda _: "local-volume")
    monkeypatch.setattr(cache_budget, "_CacheBudget", SmallBudget)
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100_000))

    async def reserve(path):
        async with cache_budget.staging_reservation(path, 100) as lease:
            return lease.budget.active_bytes

    async def run():
        assert await asyncio.wait_for(reserve(mount), 2) == 100
        assert (legacy / "data.mp4").stat().st_size == 5000
        # Explicitly selecting the plain directory continues to count the
        # recognized, manually cleanable legacy layout as before.
        plain = asyncio.create_task(reserve(volume))
        try:
            await wait(measured)
            assert not plain.done()
        finally:
            plain.cancel()
            with pytest.raises(asyncio.CancelledError):
                await plain

    asyncio.run(run())


@pytest.fixture
def mounts(monkeypatch):
    # Running this test against the original tree should exercise its actual
    # drive-letter bucketing, not silently substitute the desired behavior.
    try:
        from tgdl import mount_lanes
    except ImportError:
        return
    monkeypatch.setattr(mount_lanes, "_cache", mount_lanes.MountLaneCache(lambda: [
        (r"C:\SlowMount", "slow-guid"), (r"C:\SlowAlias", "slow-guid"),
        (r"C:\FastMount", "fast-guid"), ("C:\\", "system-guid"),
    ]))


def test_two_stalled_stage_writes_do_not_block_healthy_target_mount(mounts):
    slow, alias, fast = map(WinPath, (r"C:\SlowMount", r"C:\SlowAlias", r"C:\FastMount"))
    entered = [threading.Event(), threading.Event(), threading.Event()]
    release = threading.Event()

    def block(event):
        event.set()
        assert release.wait(8)

    async def run():
        tasks = [
            asyncio.create_task(temp_cleanup.run_staging_write(block, entered[0], path=slow / "a")),
            asyncio.create_task(temp_cleanup.run_staging_write(block, entered[1], path=alias / "b")),
        ]
        try:
            for event in entered[:2]:
                await wait(event)
            tasks.append(asyncio.create_task(
                temp_cleanup.run_staging_write(block, entered[2], path=slow / "c"),
            ))
            result = await asyncio.wait_for(
                temp_cleanup.run_staging_write(lambda: b"done", path=fast / "d"), 2,
            )
            assert result == b"done" and not any(task.done() for task in tasks)
            assert not entered[2].is_set(), "the two aliases must still share a quota"
        finally:
            release.set()
            await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(run())


def test_ordinary_download_saves_and_records_while_same_letter_target_probes_stall(
        mounts, tmp_path, monkeypatch):
    slow, fast = tmp_path / "SlowMount", tmp_path / "FastMount"
    occupied = [slow / "one", slow / "two"]
    entered = [threading.Event(), threading.Event()]
    release = threading.Event()
    real_mkdir, classify = Path.mkdir, disk_probe._volume

    def classify_test_path(path):
        # Use real payload files on this runner but look up their
        # corresponding Windows path through the actual scheduler.
        path = Path(path)
        if path.is_relative_to(tmp_path):
            return classify(WinPath("C:/") / WinPath(*path.relative_to(tmp_path).parts))
        return classify(path)

    def mkdir(path, *args, **kwargs):
        if path in occupied:
            entered[occupied.index(path)].set()
            assert release.wait(8)
        return real_mkdir(path, *args, **kwargs)

    monkeypatch.setattr(disk_probe, "_volume", classify_test_path)
    monkeypatch.setattr(temp_cleanup, "disk_volume_key", classify_test_path)
    monkeypatch.setattr(Path, "mkdir", mkdir)

    async def run():
        await disk_probe.prime_disk_volume(WinPath("C:/"))
        with closing(DownloadHistory(tmp_path / "history")) as ledger:
            def save(folder, peer):
                return asyncio.create_task(downloader._download_one(
                    Client(), message(), folder, BASE, skip_existing=False,
                    stats=downloader.DownloadStats(), history=ledger, peer_id=peer,
                ))

            a, b = (save(folder, peer) for folder, peer in zip(occupied, (1, 2)))
            try:
                for event in entered:
                    await wait(event)
                final = await asyncio.wait_for(save(fast, 3), 2)
                assert final.read_bytes() == COMPLETE and ledger.contains(3, message().id)
                assert not a.done() and not b.done()
            finally:
                release.set()
                await asyncio.gather(a, b)

    asyncio.run(run())


def test_mount_refresh_counts_already_admitted_writes_against_same_volume(monkeypatch):
    from tgdl import mount_lanes

    slow, alias, fast = map(WinPath, (r"C:\SlowMount", r"D:\Alias", r"C:\FastMount"))
    discovered, release = threading.Event(), threading.Event()
    started = [threading.Event() for _ in range(3)]

    def enumerate_mounts():
        assert discovered.wait(8)
        return [(slow, "shared-guid"), (alias, "shared-guid"), (fast, "fast-guid")]

    monkeypatch.setattr(mount_lanes, "_cache", mount_lanes.MountLaneCache(enumerate_mounts, cold_wait=0))

    def block(event):
        event.set()
        assert release.wait(8)

    async def run():
        def write(path, event):
            return asyncio.create_task(temp_cleanup.run_staging_write(block, event, path=path))

        tasks = [write(slow / "a", started[0]), write(alias / "b", started[1])]
        try:
            for event in started[:2]:
                await wait(event)
            discovered.set()
            await asyncio.wait_for(wait_until(lambda: disk_probe._volume(fast) == "fast-guid"), 2)
            tasks.append(write(slow / "c", started[2]))
            await asyncio.wait_for(
                temp_cleanup.run_staging_write(lambda: None, path=fast / "d"), 2,
            )
            assert not started[2].is_set() and all(not task.done() for task in tasks)
        finally:
            discovered.set()
            release.set()
            await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(run())


def test_blocked_background_cleanup_does_not_delay_another_target_mount(mounts, monkeypatch):
    slow, fast = map(WinPath, (r"C:\SlowMount", r"C:\FastMount"))
    slow = slow / temp_cleanup.CACHE_DIR / "tgdl-slow"
    fast = fast / temp_cleanup.CACHE_DIR / "tgdl-fast"
    started, release, slow_done, fast_done = [threading.Event() for _ in range(4)]
    if hasattr(disk_probe, "prime_disk_volume"):
        asyncio.run(disk_probe.prime_disk_volume(slow))

    def remove(path, **_):
        if path == slow:
            started.set()
            assert release.wait(8)
            slow_done.set()
        elif path == fast:
            fast_done.set()
        return True

    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", remove)
    assert temp_cleanup.enqueue_staging_reclamation(slow)
    try:
        assert started.wait(2)
        assert temp_cleanup.enqueue_staging_reclamation(fast)
        assert fast_done.wait(2) and not slow_done.is_set()
    finally:
        release.set()
        assert slow_done.wait(2) and fast_done.wait(2)


def test_recovery_sweep_keeps_other_mounts_independent(mounts, monkeypatch):
    slow, alias, fast = map(WinPath, (r"C:\SlowMount", r"C:\SlowAlias", r"C:\FastMount"))
    entries = [(1, i, f"token-{i}", path / "media.mp4", "", "", "")
               for i, path in enumerate((slow, alias, fast))]
    history = SimpleNamespace(path=WinPath(r"C:\ledger.db"), publication_intents=lambda: entries)
    started = set()

    async def run():
        release = asyncio.Event()

        async def probe(_ledger, intent):
            started.add(intent[0])
            if intent[0] != "token-2":
                await release.wait()
            return None

        monkeypatch.setattr(realtime_runtime, "_probe_recoverable", probe)
        sweep = realtime_runtime.LocalPublicationRecovery()
        try:
            await sweep._check(history, pytest.fail)
            await asyncio.wait_for(wait_until(lambda: len(started) == 3), 2)
            assert started == {"token-0", "token-1", "token-2"}
        finally:
            release.set()
            sweep.stop()

    asyncio.run(run())


@pytest.mark.parametrize("must_run", [False, True])
def test_cancel_during_mount_prime_preserves_mandatory_cleanup(tmp_path, monkeypatch, must_run):
    ran = threading.Event()

    async def run():
        pending = asyncio.Event()

        async def prime(_):
            pending.set()
            await asyncio.Future()

        monkeypatch.setattr(temp_cleanup, "prime_disk_volume", prime)
        task = asyncio.create_task(temp_cleanup.run_staging_write(
            ran.set, path=tmp_path / "stage", must_run=must_run,
        ))
        await asyncio.wait_for(pending.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        assert ran.is_set() is must_run

    asyncio.run(run())


def test_refresh_does_not_duplicate_inflight_recovery(monkeypatch):
    entry = (1, 2, "token-a", r"C:\NewMount\media.mp4", "", "", "")
    history = SimpleNamespace(path=WinPath(r"C:\ledger.db"), publication_intents=lambda: [entry])
    volumes = iter(["old-drive-key", "fresh-guid"])
    monkeypatch.setattr(realtime_runtime, "disk_volume_key", lambda _: next(volumes))

    async def run():
        release, entered = asyncio.Event(), asyncio.Event()
        calls = []

        async def probe(_history, intent):
            calls.append(intent)
            entered.set()
            await release.wait()
            return None

        monkeypatch.setattr(realtime_runtime, "_probe_recoverable", probe)
        sweep = realtime_runtime.LocalPublicationRecovery()
        try:
            await sweep._check(history, pytest.fail)
            await asyncio.wait_for(entered.wait(), 2)
            await sweep._check(history, pytest.fail)
            await asyncio.sleep(0)
            assert calls == [entry[2:]]
        finally:
            release.set()
            sweep.stop()

    asyncio.run(run())
