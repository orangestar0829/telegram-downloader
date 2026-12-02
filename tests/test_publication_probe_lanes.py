"""Keep source and target probes independent and enforce Windows SSD budgets."""
import asyncio
import os
import shutil
import threading
from contextlib import closing
from pathlib import Path, PureWindowsPath
from types import SimpleNamespace

import pytest

from tgdl import cache_budget, disk_probe, downloader, temp_cleanup
from tgdl.history import DownloadHistory, PendingMedia
from tests.test_async_media_staging import wait
from tests.test_download_integrity import COMPLETE, PEER, Client, message


@pytest.mark.parametrize("stalled", [
    "source-volume", "source-size", "source-identity", "reservation", "target-volume",
])
def test_two_stalled_path_probes_do_not_block_an_independent_save(tmp_path, monkeypatch, stalled):
    ssd, slow_target, healthy = (tmp_path / n for n in ("cache", "save", "healthy"))
    stalled_dirs = [slow_target / str(i) for i in range(2)]
    entered = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    blocked_paths = set()

    def stall(path):
        with lock:
            blocked_paths.add(path)
            if len(blocked_paths) == 2:
                entered.set()
        assert release.wait(10)

    def guid(path):
        if stalled == "source-volume" and ssd in path.parents:
            stall(path)
        if stalled == "target-volume" and path in stalled_dirs:
            stall(path)
        return "SSD" if ssd in path.parents and stalled != "source-identity" else "destination"

    # An actual filesystem probe must not be used to choose a worker. For the
    # source tests, the *only* key known before admission is C: for all paths.
    # For the reverse case, the two hung target metadata checks are on another
    # lexical drive; they must not occupy the common source SSD's seats.
    monkeypatch.setattr(disk_probe, "_volume",
                        lambda path: "d:" if stalled == "target-volume" and
                        slow_target in (Path(path), *Path(path).parents) else "c:")
    monkeypatch.setattr(downloader, "os", SimpleNamespace(**(vars(downloader.os) | {"name": "nt"})))
    monkeypatch.setattr(downloader, "_windows_volume_guid", guid)
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * cache_budget.GIB))
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(downloader, "chunkable_document", lambda msg, _: msg.media.document)
    real_size = downloader._regular_media_size
    identity = cache_budget._staging_identity
    source_identity = DownloadHistory.publication_source_identity

    def size(path):
        if stalled == "source-size" and ssd in path.parents:
            stall(path)
        return real_size(path)

    def identify_cache(root):
        if stalled == "reservation" and root.parent == ssd:
            stall(root)
        return identity(root)

    def identify_source(history, path, expected):
        if stalled == "source-identity" and ssd in path.parents:
            stall(path)
        return source_identity(history, path, expected)

    monkeypatch.setattr(downloader, "_regular_media_size", size)
    monkeypatch.setattr(cache_budget, "_staging_identity", identify_cache)
    monkeypatch.setattr(DownloadHistory, "publication_source_identity", identify_source)

    class ChunkClient(Client):
        def iter_download(self):
            raise AssertionError("offline chunk transport is replaced")

    async def write_chunk(client, doc, output, **kw):
        client.calls += 1
        output.write_bytes(COMPLETE)
        return output

    monkeypatch.setattr(downloader, "download_chunked", write_chunk)

    async def run():
        with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
            def save(i, target, cache=None):
                msg = message()
                msg.id = 50 + i
                client = ChunkClient() if cache is not None else Client()
                base = f"video-{i}"
                ledger.enqueue_media([PendingMedia(PEER, msg.id, "t", "t", "video", base)])
                token = ledger.try_claim("a", PEER, msg.id)
                return client, asyncio.create_task(downloader._download_one(
                    client, msg, target, base, skip_existing=False, stats=downloader.DownloadStats(),
                    history=ledger, peer_id=PEER, account_id="a", claim_token=token, temp_download_dir=cache,
                ))

            downloads = [save(i, target, ssd / str(i)) for i, target in enumerate(stalled_dirs)]
            try:
                await wait(entered)
                # In the reverse case the healthy job also uses this SSD.
                client, other = save(2, healthy, ssd / "2" if stalled == "target-volume" else None)
                downloads.append((client, other))
                path = await asyncio.wait_for(other, 2)
                assert path.read_bytes() == COMPLETE and client.calls == 1
                assert ledger.contains(PEER, 52)
                assert all(not task.done() for _, task in downloads[:2]) and not release.is_set()
                assert not any(ledger.contains(PEER, i) for i in (50, 51))
            finally:
                release.set()
                outcomes = await asyncio.gather(*(task for _, task in downloads), return_exceptions=True)
            assert all(isinstance(path, Path) and path.read_bytes() == COMPLETE for path in outcomes)
            assert all(client.calls == 1 for client, _ in downloads)
            assert all(ledger.contains(PEER, i) for i in (50, 51, 52))

    asyncio.run(run())


def test_volume_reservations_follow_windows_mounts_and_aliases(tmp_path, monkeypatch):
    first, mounted, alias = map(PureWindowsPath, ("C:/cache", "C:/media/cache", "D:/alias"))
    share = PureWindowsPath("//nas/media/cache")
    ids = {first: "volume-a", mounted: "volume-b", alias: "volume-a"}
    monkeypatch.setattr(cache_budget, "os", SimpleNamespace(name="nt", path=cache_budget.os.path))
    monkeypatch.setattr(cache_budget, "windows_volume_guid", ids.get, raising=False)
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(cache_budget, "SPACE_POLL_SECONDS", 0.01)
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * cache_budget.GIB))
    # Translate only the host's physical path to its test Win32 mount; keep
    # the core FIFOs, 20 GiB budgets, real cache directories and releases.
    drive_of = {"one": first, "mounted": mounted, "alias": alias, "unc": share}
    key_for = cache_budget._volume_key
    monkeypatch.setattr(cache_budget, "_volume_key", lambda path: key_for(drive_of[path.name]))

    async def lease(name, acquired, release):
        async with cache_budget.staging_reservation(tmp_path / name, 15 * cache_budget.GIB):
            acquired.set()
            await release.wait()

    async def run():
        pending, releases = [], []

        def start(name):
            acquired, release = asyncio.Event(), asyncio.Event()
            pending.append(asyncio.create_task(lease(name, acquired, release)))
            releases.append(release)
            return acquired

        try:
            await asyncio.wait_for(start("one").wait(), 2)
            same = start("alias")
            await asyncio.wait_for(start("mounted").wait(), 2)
            assert not same.is_set(), "another drive letter must not receive a second allowance"
            releases[0].set()
            await asyncio.wait_for(same.wait(), 2)
            await asyncio.wait_for(start("unc").wait(), 2)
            assert not pending[1].done() and not pending[2].done()
        finally:
            for release in releases:
                release.set()
            await asyncio.gather(*pending)

    asyncio.run(run())
    assert key_for(share) == key_for(share.parent / "second")
    assert key_for(share) != key_for(PureWindowsPath("//nas/other/cache"))


def test_windows_unsupported_ids_do_not_confuse_device_prefixes_with_network_shares(monkeypatch):
    monkeypatch.setattr(cache_budget, "os", SimpleNamespace(name="nt"))
    monkeypatch.setattr(cache_budget, "windows_volume_guid", lambda _: None)

    def key(raw):
        return cache_budget._volume_key(PureWindowsPath(raw))

    for local in ("C:/cache", "//?/C:/cache", "//./C:/cache",
                  "//?/Volume{eaf94c88-c9e2-4cf0-bf6a-d4065317680c}/cache"):
        with pytest.raises(OSError, match="无法确认 SSD 缓存目录"):
            key(local)
    share = key("//NaS/share/cache")
    assert share == key("//?/UNC/nas/share/other") == key("//./UNC/nas/share/other")


@pytest.mark.parametrize("known_first", [True, False], ids=["known-to-unknown", "unknown-to-known"])
def test_unconfirmed_local_volume_cannot_open_a_second_budget(tmp_path, monkeypatch, known_first):
    first, alias = tmp_path / "cache", tmp_path / "alias"
    ids = {first.name if known_first else alias.name: "volume-a"}
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(cache_budget, "os", SimpleNamespace(name="nt", path=cache_budget.os.path))
    monkeypatch.setattr(cache_budget, "windows_volume_guid", lambda path: ids.get(path.name))
    monkeypatch.setattr(cache_budget, "_VOLUME_RETRY_DELAYS", (), raising=False)
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100))
    measured = threading.Event()
    unit = 1024

    # Small actual files instead of writes that could allocate gigabytes on CI.
    class SmallBudget(cache_budget._CacheBudget):
        def __init__(self, **kwargs):
            super().__init__(capacity=20 * unit, reserve=10 * unit, **kwargs)

        @staticmethod
        def _measure(directory, roots, owned):
            if directory.name == alias.name:
                measured.set()
            return 100 * unit, SmallBudget._orphan_bytes(roots, owned)

    monkeypatch.setattr(cache_budget, "_CacheBudget", SmallBudget)

    async def reserve(directory, size):
        async with cache_budget.staging_reservation(directory, size):
            return True

    async def run():
        if not known_first:
            with pytest.raises(OSError, match="无法确认 SSD 缓存目录"):
                await reserve(first, 15 * unit)
            assert not cache_budget._budgets
            assert not (first / temp_cleanup.CACHE_DIR).exists()
            assert await reserve(alias, 12 * unit)
            return

        async with cache_budget.staging_reservation(first, 15 * unit) as lease:
            # Same physical disk, but a retained stage (not a live reservation)
            # is left in the original cache root with a valid owner marker.
            stage = temp_cleanup.temporary_root(first, create=True) / "tgdl-test"
            stage.mkdir()
            with temp_cleanup.own_temporary(stage):
                lease.track(stage)
                (stage / "data.mp4").write_bytes(b"x" * (15 * unit))
        budget = lease.budget
        assert budget.active_bytes == 0 and 15 * unit <= budget._orphan_bytes(budget._scan_roots, set()) < budget.capacity
        with pytest.raises(OSError, match="无法确认 SSD 缓存目录"):
            await reserve(alias, 12 * unit)
        assert tuple(cache_budget._budgets.values()) == (budget,)

        # Once the real GUID is visible for the alias, it correctly sees the
        # original root's 15-unit orphan and cannot reserve another 12 units.
        ids[alias.name] = "volume-a"
        pending = asyncio.create_task(reserve(alias, 12 * unit))
        try:
            await wait(measured)
            assert not pending.done() and budget.active_bytes == 0
        finally:
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending

    asyncio.run(run())


def test_ssd_reservation_rechecks_missing_guid_but_propagates_real_probe_errors(tmp_path, monkeypatch):
    volumes = iter([None, None, "volume-a", PermissionError("genuine denial")])
    probes = []
    mark = threading.get_ident()

    def guid(path):
        assert threading.get_ident() != mark
        result = next(volumes)
        probes.append(path)
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(cache_budget, "os", SimpleNamespace(name="nt", path=cache_budget.os.path))
    monkeypatch.setattr(cache_budget, "windows_volume_guid", guid)
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * cache_budget.GIB))

    async def run():
        async with cache_budget.staging_reservation(tmp_path, 1) as lease:
            assert lease.budget.active_bytes == 1
        assert probes == [tmp_path.resolve()] * 3
        with pytest.raises(PermissionError, match="genuine denial"):
            async with cache_budget.staging_reservation(tmp_path, 1):
                pytest.fail("real access denial cannot acquire a budget")
        assert probes == [tmp_path.resolve()] * 4

    asyncio.run(run())


def test_unidentified_ssd_never_downloads_or_falls_back_to_ordinary_destination(tmp_path, monkeypatch):
    monkeypatch.setattr(cache_budget, "os", SimpleNamespace(name="nt", path=cache_budget.os.path))
    monkeypatch.setattr(cache_budget, "windows_volume_guid", lambda _: None)
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(downloader, "chunkable_document", lambda msg, _: msg.media.document)
    ssd, destination = tmp_path / "unknown-ssd", tmp_path / "downloads"

    class ChunkClient(Client):
        def iter_download(self):
            raise AssertionError("unknown SSD must not begin chunk transport")

    async def should_not_fetch(*_args, **_kwargs):
        pytest.fail("unknown SSD must not begin chunk transport")

    monkeypatch.setattr(downloader, "download_chunked", should_not_fetch)

    async def run():
        client, normal = ChunkClient(), Client()
        with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
            ssd_task = asyncio.create_task(downloader._download_one(
                client, message(), destination, "ssd", skip_existing=False, stats=downloader.DownloadStats(),
                history=ledger, peer_id=PEER, temp_download_dir=ssd,
            ))
            ordinary = await asyncio.wait_for(downloader._download_one(
                normal, message(), destination, "normal", skip_existing=False,
                stats=downloader.DownloadStats(), history=ledger, peer_id=PEER + 1,
            ), 2)
            with pytest.raises(OSError, match="无法确认 SSD 缓存目录"):
                await ssd_task
            assert ordinary.read_bytes() == COMPLETE and normal.calls == 1 and client.calls == 0
            assert not cache_budget._budgets and not (ssd / temp_cleanup.CACHE_DIR).exists()
            assert not (destination / "ssd.mp4").exists() and not ledger.contains(PEER, message().id)
            assert ledger.contains(PEER + 1, message().id)

    asyncio.run(run())


@pytest.mark.skipif(os.name != "nt", reason="requires native Win32 volume APIs")
def test_ssd_key_matches_the_native_extended_guid_path(tmp_path):
    import ctypes

    from tgdl import windows_volume

    directory = tmp_path.resolve()
    guid = windows_volume.windows_volume_guid(directory)
    name = directory.as_posix().casefold()
    unc = name.startswith(("//?/unc/", "//./unc/")) or (
        name.startswith("//") and not name.startswith(("//?/", "//./"))
    )
    if guid is None and unc:
        pytest.skip("network runner temp does not expose a local volume GUID")
    assert guid
    path_for, _ = windows_volume._volume_api()
    mount = ctypes.create_unicode_buffer(32768)
    assert path_for(str(directory), mount, len(mount))
    by_guid = Path(guid) / directory.relative_to(Path(mount.value))
    assert by_guid.samefile(directory)
    # Inspect the GUID spelling itself rather than letting Path.resolve
    # canonicalize it back to a drive letter before the native probe.
    assert cache_budget._volume_key(by_guid) == cache_budget._volume_key(directory)
