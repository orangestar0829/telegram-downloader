"""Admission uses system mount aliases, not the drive letter or target I/O."""
import asyncio
import os
import threading
from contextlib import closing
from pathlib import Path, PureWindowsPath as W

import pytest

from tgdl import disk_probe, downloader, mount_lanes
from tgdl.history import DownloadHistory
from tests.test_download_integrity import BASE, COMPLETE, PEER, Client, message

SLOW, FAST, ALIAS = map(W, ("C:/SlowMount", "C:/FastMount", "E:/"))
SLOW_ID = r"\\?\Volume{00000000-0000-0000-0000-000000000010}"
MOUNTS = [(W("C:/"), "system"), (SLOW, SLOW_ID), (ALIAS, SLOW_ID),
          (FAST, "fast"), (SLOW / "nested", "nested")]


def install(monkeypatch, load=lambda: MOUNTS, **options):
    cache = mount_lanes.MountLaneCache(load, **options)
    monkeypatch.setattr(mount_lanes, "_cache", cache)
    return cache


async def until(predicate):
    async def wait():
        while not predicate():
            await asyncio.sleep(.01)
    await asyncio.wait_for(wait(), 2)


def test_longest_registered_local_mount_with_path_boundaries(monkeypatch):
    install(monkeypatch)
    asyncio.run(disk_probe.prime_disk_volume(SLOW))
    volume = disk_probe._volume
    assert volume(SLOW) == volume(ALIAS / "dir/file") == volume(W(SLOW_ID) / "file")
    assert volume(W("//?/C:/SLOWmount/deep/File")) == volume(W("//./C:/slowmount/file")) == volume(SLOW)
    assert volume(SLOW / "NeStEd/deep/file") == "nested"
    assert volume(SLOW / "nested-again") == SLOW_ID.lower()
    assert volume(W("C:/SlowMount-Backup/file")) == "system"
    assert volume(W("Z:/not-mapped/file")) == "z:"
    assert volume(W("//?/UNC/HOST/SHARE/photos")) == volume(W("//host/share/docs")) == r"\\host\share"
    assert volume(W("//host/another")) != volume(W("//host/share"))


def test_other_target_mount_can_publish_and_record_while_two_reads_stall(tmp_path, monkeypatch):
    install(monkeypatch)
    release = threading.Event()
    entered = [threading.Event(), threading.Event()]

    def blocked(path, index):
        entered[index].set()
        assert release.wait(8)

    # The tempdir stores real bytes on every OS. Only the *scheduler path* of
    # its real media probes is translated to the simulated Windows topology.
    read = downloader.read_disk

    async def on_fast_mount(fn, *args, path=None, **kwargs):
        target = Path(path if path is not None else args[0])
        return await read(fn, *args, path=FAST / target.relative_to(tmp_path), **kwargs)

    monkeypatch.setattr(downloader, "read_disk", on_fast_mount)

    async def run():
        waits = [asyncio.create_task(disk_probe.read_disk(blocked, root / str(i), i))
                 for i, root in enumerate((SLOW, ALIAS))]
        try:
            await until(lambda: all(signal.is_set() for signal in entered))
            # Both spellings use the slow GUID. An unrelated mount under C:
            # must reach not just admission but verified media + SQLite history.
            stats = downloader.DownloadStats()
            with closing(DownloadHistory(tmp_path / "history")) as history:
                saved = await asyncio.wait_for(downloader._download_one(
                    Client(), message(), tmp_path / "media", BASE, skip_existing=True,
                    stats=stats, history=history, peer_id=PEER), 2)
                assert saved.read_bytes() == COMPLETE and stats.saved == 1
                assert history.contains(PEER, message().id)
            assert all(not task.done() for task in waits)
        finally:
            release.set()
            await asyncio.gather(*waits, return_exceptions=True)

    asyncio.run(run())


def test_slow_cold_enumeration_does_not_block_or_duplicate_inflight_work(monkeypatch):
    allow_map, release_workers = threading.Event(), threading.Event()
    map_thread, starts = [], []
    waiter_tasks = []
    loop_thread = threading.get_ident()

    def enumerate_mounts():
        map_thread.append(threading.get_ident())
        assert allow_map.wait(8)
        return MOUNTS

    install(monkeypatch, enumerate_mounts, cold_wait=.03)

    def held(path):
        starts.append(path)
        assert release_workers.wait(8)
        return path

    async def run():
        def spawn(coro):
            task = asyncio.create_task(coro)
            waiter_tasks.append(task)
            return task

        p, q = SLOW / "1", SLOW / "2"
        # Work still starts on a cold lexical fallback after the bounded wait;
        # two C: probes must not consume executor/admission seats for discovery.
        a = spawn(disk_probe.read_disk(held, p, dedupe="first"))
        spawn(disk_probe.read_disk(held, q))
        try:
            await until(lambda: len(starts) == 2)
            assert len(map_thread) == 1 and map_thread[0] != loop_thread
            assert not allow_map.is_set()
            a.cancel()
            with pytest.raises(asyncio.CancelledError):
                await a
            queued = spawn(disk_probe.read_disk(str, FAST / "new"))
            # Let it enter capacity waiting while still on the fallback.
            await asyncio.sleep(.06)
            assert not queued.done()
            allow_map.set()
            assert await asyncio.wait_for(queued, 2) == str(FAST / "new")
            # The old workers are still charged to the newly learned GUID.
            third = spawn(disk_probe.read_disk(held, ALIAS / "3"))
            same = spawn(disk_probe.read_disk(held, p, dedupe="first"))
            alias = spawn(disk_probe.read_disk(held, ALIAS / "1", dedupe="first"))
            await asyncio.sleep(.08)
            assert not third.done() and set(starts) == {p, q}
            assert len(map_thread) == 1
            third.cancel()
            release_workers.set()
            assert await same == await alias == p
            assert set(starts) == {p, q} and len(starts) == 2
        finally:
            allow_map.set()
            release_workers.set()
            await asyncio.gather(*waiter_tasks, return_exceptions=True)

    asyncio.run(run())


def test_failed_refresh_preserves_last_known_aliases(monkeypatch):
    attempts = []

    def load():
        attempts.append(1)
        if len(attempts) > 1:
            raise OSError("mount manager unavailable")
        return MOUNTS

    cache = install(monkeypatch, load, refresh_seconds=.02)

    async def run():
        await disk_probe.prime_disk_volume(SLOW)
        expected = disk_probe._volume(SLOW)
        await asyncio.sleep(.04)
        assert disk_probe._volume(SLOW) == expected  # uses stale map immediately
        await until(lambda: len(attempts) == 2 and not cache._running)
        assert expected == SLOW_ID.lower() == disk_probe._volume(SLOW)

    asyncio.run(run())


def test_partial_volume_refresh_prefers_fresh_reassignments_and_uses_one_view(monkeypatch):
    current = list(MOUNTS)
    cache = install(monkeypatch, lambda: current)
    asyncio.run(disk_probe.prime_disk_volume(SLOW))
    old = SLOW_ID.lower()
    current[:] = [(None, old), (W("C:/"), "system"), (ALIAS, "new-owner")]
    with disk_probe.disk_volume_view(SLOW):
        assert disk_probe._volume(ALIAS) == old
        cache._refresh()  # A snapshot published between candidate and existing seats.
        assert disk_probe._volume(ALIAS) == disk_probe._volume(SLOW) == old
        assert disk_probe._volume(FAST) == "fast"
    assert disk_probe._volume(SLOW) == old     # unreadable GUID kept, not reassigned
    assert disk_probe._volume(ALIAS) == "new-owner"  # fresh assignment wins
    assert disk_probe._volume(FAST) == "system"      # confirmed removal not resurrected


@pytest.mark.skipif(os.name != "nt", reason="native Windows mount manager")
def test_native_registered_drive_matches_volume_identity(tmp_path, monkeypatch):
    from tgdl.windows_volume import windows_volume_aliases, windows_volume_guid

    expected = windows_volume_guid(tmp_path)
    if not expected and str(tmp_path).startswith("\\\\"):
        pytest.skip("SMB host does not publish local mount GUIDs")
    assert expected
    # The native enumerator, not a drive-specific mock, supplies this snapshot.
    aliases = windows_volume_aliases()
    install(monkeypatch, lambda: aliases)
    asyncio.run(disk_probe.prime_disk_volume(tmp_path))
    assert disk_probe._volume(tmp_path) == expected.rstrip("\\")
