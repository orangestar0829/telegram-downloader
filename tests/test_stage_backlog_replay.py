"""Overflow from a stalled reclaimer must be retried without a new download."""
import asyncio
import threading
import tempfile
from contextlib import contextmanager
from pathlib import Path

from tgdl import downloader, temp_cleanup
from tests.test_completed_stage_reclamation import wait_for_reclamation


def test_stage_overflow_replays_only_released_eligible_directories(tmp_path, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    actual = temp_cleanup._remove_released_stage
    slow = []
    def remove(path, **kwargs):
        if path in slow:
            entered.set()
            assert release.wait(8)
        return actual(path, **kwargs)
    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", remove)

    async def save(root, *, block=False):
        async with downloader._owned_staging(root, "tgdl-test-", defer_delete=lambda: True) as p:
            (p / "data.bin").write_bytes(b"cache")
            if block:
                slow.append(p)
            return p

    async def run():
        roots = [tmp_path / d for d in ("A", "B", "C")]
        first = await save(roots[0], block=True)
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            # A single full fast queue and overflow on two other channel roots.
            queued = [await save(roots[0]) for _ in range(16)]
            missed = [await save(roots[1]), await save(roots[2]), await save(roots[1])]
            assert all(p.is_dir() for p in missed)
            # Positive markers and similar names alone do not make a reserved
            # or another process's stage eligible for this process's replay.
            reserved = missed[0].parent / "tgdl-unreserved-looking"
            reserved.mkdir()
            with temp_cleanup.own_temporary(reserved):
                pass
            unmarked = missed[0].parent / (missed[0].name + "-unmarked")
            unmarked.mkdir()
            async with downloader._owned_staging(roots[1], "tgdl-test-", defer_delete=lambda: True) as live:
                (live / "active.bin").write_bytes(b"active")
                release.set()
                async def done():
                    while any(p.exists() for p in [first, *queued, *missed]):
                        await asyncio.sleep(0.005)
                await asyncio.wait_for(done(), 2)
                assert (live / "active.bin").read_bytes() == b"active"
                assert (reserved / temp_cleanup.MARKER).is_file() and unmarked.is_dir()
        finally:
            release.set()
            await wait_for_reclamation(first)
    asyncio.run(run())


def test_another_volume_recovers_without_a_later_download_and_root_hints_are_capped(tmp_path, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_VOLUMES", 1)
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_ROOT_LIMIT", 2)
    monkeypatch.setattr(temp_cleanup, "disk_volume_key", lambda p: p.relative_to(tmp_path).parts[0])
    paths = []
    for drive in ("drive-a", "drive-b", "drive-c", "drive-d"):
        root = temp_cleanup.temporary_root(tmp_path / drive, create=True)
        p = root / "tgdl-test"
        p.mkdir()
        with temp_cleanup.own_temporary(p, reclaimable=True):
            pass
        paths.append(p)
    original = temp_cleanup._remove_released_stage
    def remove(path, **kwargs):
        if path == paths[0]:
            entered.set()
            assert release.wait(8)
        return original(path, **kwargs)
    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", remove)

    async def run():
        try:
            assert temp_cleanup.enqueue_staging_reclamation(paths[0])
            assert await asyncio.to_thread(entered.wait, 2)
            assert temp_cleanup.enqueue_staging_reclamation(paths[1])
            assert temp_cleanup.enqueue_staging_reclamation(paths[2])
            # Not another cache from the same root, but a third distinct
            # blocked root: explicitly leave a valid signed marker at the cap.
            assert not temp_cleanup.enqueue_staging_reclamation(paths[3])
            with temp_cleanup._RECLAIM_LOCK:
                assert len(temp_cleanup._RECLAIM_QUEUES) == 1
                assert len(temp_cleanup._RECLAIM_DIRTY) == 2
        finally:
            release.set()
            async def quiescent():
                while True:
                    with temp_cleanup._RECLAIM_LOCK:
                        if not temp_cleanup._RECLAIM_QUEUES:
                            break
                    await asyncio.sleep(0.005)
            await asyncio.wait_for(quiescent(), 2)
        assert all(not p.exists() for p in paths[:3])
        with (paths[3] / temp_cleanup.MARKER).open("rb") as m:
            assert temp_cleanup._valid_marker(m)
    asyncio.run(run())


def test_overflow_while_snapshot_scan_in_progress_schedules_another_pass(tmp_path, monkeypatch):
    entered, resume = threading.Event(), threading.Event()
    listed, finish = threading.Event(), threading.Event()
    real_remove, real_scan = temp_cleanup._remove_released_stage, temp_cleanup.os.scandir
    root = temp_cleanup.temporary_root(tmp_path, create=True)
    slow, late = [], []
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_PENDING_PER_VOLUME", 0)
    def make():
        p = Path(tempfile.mkdtemp(prefix="tgdl-", dir=root))
        with temp_cleanup.own_temporary(p, reclaimable=True):
            pass
        return p
    def remove(p, **kwargs):
        if p in slow:
            entered.set()
            assert resume.wait(8)
        return real_remove(p, **kwargs)
    @contextmanager
    def scandir(path):
        with real_scan(path) as entries:
            if path == root and not listed.is_set():
                entries = tuple(entries)
                listed.set()
                assert finish.wait(8)
            yield entries
    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", remove)
    monkeypatch.setattr(temp_cleanup.os, "scandir", scandir)
    slow.append(make())
    try:
        assert temp_cleanup.enqueue_staging_reclamation(slow[0])
        assert entered.wait(2)
        late.append(make())
        assert temp_cleanup.enqueue_staging_reclamation(late[0])
        resume.set()
        assert listed.wait(2)
        late.append(make())
        assert temp_cleanup.enqueue_staging_reclamation(late[1])
    finally:
        resume.set()
        finish.set()
        asyncio.run(wait_for_reclamation(root))
    assert not any(p.exists() for p in late)


def test_transient_scan_and_delete_errors_replay_without_blocking_other_roots(tmp_path, monkeypatch):
    import errno
    entered, release = threading.Event(), threading.Event()
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_PENDING_PER_VOLUME", 0)
    # Delayed retry must not make the healthy cache root wait for this timer.
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_RETRY_DELAYS", (0.15, 0.02))
    def stage(name):
        root = temp_cleanup.temporary_root(tmp_path / name, create=True)
        path = root / "tgdl-test"
        path.mkdir()
        (path / "payload").write_bytes(b"data")
        with temp_cleanup.own_temporary(path, reclaimable=True):
            pass
        return path
    first, flaky, good = (stage(n) for n in ("first", "flaky", "good"))
    actual = temp_cleanup._remove_released_stage
    scan = temp_cleanup.os.scandir
    scans, unlinks, good_before_retry = [], [], []
    def remove(path, **kw):
        if path == first:
            entered.set()
            assert release.wait(8)
        if path == flaky and not unlinks:
            unlinks.append(path)
            raise PermissionError("temporarily sharing a payload")
        if path == good:
            good_before_retry.append(not unlinks)
        return actual(path, **kw)
    def flaky_scan(path):
        if path == flaky.parent:
            scans.append(path)
            if len(scans) == 1:
                raise OSError(errno.EIO, "transient directory enumeration")
        return scan(path)
    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", remove)
    monkeypatch.setattr(temp_cleanup.os, "scandir", flaky_scan)
    try:
        assert temp_cleanup.enqueue_staging_reclamation(first)
        assert entered.wait(2)
        assert temp_cleanup.enqueue_staging_reclamation(flaky)
        assert temp_cleanup.enqueue_staging_reclamation(good)
    finally:
        release.set()
        asyncio.run(wait_for_reclamation(first))
    assert good_before_retry == [True]
    assert len(scans) >= 3 and unlinks == [flaky]
    assert not any(p.exists() for p in (first, flaky, good))


def test_permanent_scan_failure_is_bounded_and_keeps_recoverable_marker(tmp_path, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_PENDING_PER_VOLUME", 0)
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_RETRY_DELAYS", (0.01, 0.01))
    root = temp_cleanup.temporary_root(tmp_path, create=True)
    stages = [root / f"tgdl-{i}" for i in range(2)]
    for stage in stages:
        stage.mkdir()
        with temp_cleanup.own_temporary(stage, reclaimable=True):
            pass
    original = temp_cleanup._remove_released_stage
    actual_scan = temp_cleanup.os.scandir
    calls = []
    def remove(path, **kw):
        if path == stages[0]:
            entered.set()
            assert release.wait(8)
        return original(path, **kw)
    def fail(path):
        if path == root:
            calls.append(path)
            raise PermissionError("permanently unavailable")
        return actual_scan(path)
    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", remove)
    monkeypatch.setattr(temp_cleanup.os, "scandir", fail)
    try:
        assert temp_cleanup.enqueue_staging_reclamation(stages[0])
        assert entered.wait(2)
        assert temp_cleanup.enqueue_staging_reclamation(stages[1])
    finally:
        release.set()
        asyncio.run(wait_for_reclamation(root))
    assert len(calls) == 3
    assert not stages[0].exists() and (stages[1] / temp_cleanup.MARKER).exists()


def test_front_of_queue_sharing_violation_retried_off_slot(tmp_path, monkeypatch):
    root = temp_cleanup.temporary_root(tmp_path, create=True)
    path = root / "tgdl-test"
    path.mkdir()
    media = path / "data.mp4"
    media.write_bytes(b"media")
    with temp_cleanup.own_temporary(path, reclaimable=True):
        pass
    original, tries = Path.unlink, []
    def unlink(p, *args, **kwargs):
        if p == media:
            tries.append(p)
            if len(tries) == 1:
                raise PermissionError("sharing violation on exact path")
        return original(p, *args, **kwargs)
    monkeypatch.setattr(Path, "unlink", unlink)
    assert temp_cleanup.enqueue_staging_reclamation(path)
    asyncio.run(wait_for_reclamation(root))
    assert tries == [media, media] and not path.exists()


def test_new_overflow_during_last_failed_scan_gets_a_fresh_retry_budget(tmp_path, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    last_old_try, new_generation = threading.Event(), threading.Event()
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_PENDING_PER_VOLUME", 0)
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_RETRY_DELAYS", (0.005,))
    root = temp_cleanup.temporary_root(tmp_path, create=True)
    def create(name):
        p = root / f"tgdl-{name}"
        p.mkdir()
        with temp_cleanup.own_temporary(p, reclaimable=True):
            pass
        return p
    stages = [create("exact"), create("old")]
    original, actual_scan = temp_cleanup._remove_released_stage, temp_cleanup.os.scandir
    calls = []
    def rm(p, **kwargs):
        if p == stages[0]:
            entered.set()
            assert release.wait(5)
        return original(p, **kwargs)
    def scan(p):
        if p == root:
            calls.append(p)
            if len(calls) == 2:
                last_old_try.set()
                assert new_generation.wait(5)
            if len(calls) <= 3:
                raise OSError("temporary enumeration error")
        return actual_scan(p)
    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", rm)
    monkeypatch.setattr(temp_cleanup.os, "scandir", scan)
    try:
        assert temp_cleanup.enqueue_staging_reclamation(stages[0])
        assert entered.wait(2)
        assert temp_cleanup.enqueue_staging_reclamation(stages[1])
        release.set()
        assert last_old_try.wait(2)
        stages.append(create("new"))
        assert temp_cleanup.enqueue_staging_reclamation(stages[2])
    finally:
        release.set()
        new_generation.set()
        asyncio.run(wait_for_reclamation(root))
    assert len(calls) >= 4
    assert not any(p.exists() for p in stages)


def test_cache_root_briefly_absent_is_retried_not_confused_with_unsafe_link(tmp_path, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_PENDING_PER_VOLUME", 0)
    monkeypatch.setattr(temp_cleanup, "_RECLAIM_RETRY_DELAYS", (0.005, 0.005))
    roots = [temp_cleanup.temporary_root(tmp_path / name, create=True) for name in ("a", "b")]
    paths = [root / "tgdl-temp" for root in roots]
    for path in paths:
        path.mkdir()
        with temp_cleanup.own_temporary(path, reclaimable=True):
            pass
    actual, lstat, is_dir = temp_cleanup._remove_released_stage, Path.lstat, Path.is_dir
    probes = []
    def rm(path, **kwargs):
        if path == paths[0]:
            entered.set()
            assert release.wait(5)
        return actual(path, **kwargs)
    def probe(path, *args, **kwargs):
        if path == roots[1]:
            probes.append(path)
            if len(probes) == 1:
                raise FileNotFoundError("cache temporarily unmounted")
        return lstat(path, *args, **kwargs)
    def check_dir(path):
        if path == roots[1] and len(probes) <= 1:
            return False  # pathlib.is_dir() on an unavailable mount
        return is_dir(path)
    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", rm)
    monkeypatch.setattr(Path, "lstat", probe)
    monkeypatch.setattr(Path, "is_dir", check_dir)
    try:
        assert temp_cleanup.enqueue_staging_reclamation(paths[0])
        assert entered.wait(2)
        assert temp_cleanup.enqueue_staging_reclamation(paths[1])
    finally:
        release.set()
        asyncio.run(wait_for_reclamation(roots[0]))
    assert len(probes) >= 2 and not paths[1].exists()
