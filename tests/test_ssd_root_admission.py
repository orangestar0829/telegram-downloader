"""SSD admission must never write a cache that our configured cleaner cannot enter."""
import asyncio
import os
import subprocess
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgdl import cache_budget, downloader, temp_cleanup
from tgdl.history import DownloadHistory
from tests.test_configured_volume_mount_root import _MOUNT, simulate_mounts
from tests.test_download_integrity import COMPLETE, Client, message


@pytest.mark.parametrize("nested", [False, True], ids=["junction", "missing-child-of-junction"])
def test_invalid_ssd_rejected_before_capacity_or_transport(tmp_path, monkeypatch, capsys, nested):
    alias = tmp_path / "junction"
    alias.mkdir()
    configured = alias / "not-created" if nested else alias
    simulate_mounts(monkeypatch, tags={alias: _MOUNT}, registered=[])
    # Exercise the Windows ancestor policy on POSIX too, without changing pathlib.
    monkeypatch.setattr(temp_cleanup, "os", SimpleNamespace(**(vars(os) | {"name": "nt"})))
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(cache_budget, "_volume_key", lambda _: "full-volume")
    monkeypatch.setattr(cache_budget._CacheBudget, "_measure", staticmethod(lambda *_: (0, 0)))
    monkeypatch.setattr(downloader, "chunkable_document", lambda msg, _: msg.media.document)
    progress = []

    class ChunkClient(Client):
        def iter_download(self):
            pytest.fail("invalid cache root must not start media transport")

    async def run():
        client = ChunkClient()
        stats = downloader.DownloadStats()
        with closing(DownloadHistory(tmp_path / "ledger")) as history:
            result = await asyncio.wait_for(downloader._download_with_retry(
                client, message(), tmp_path / "dst", "video", stats, skip_existing=False,
                retries=3, history=history, peer_id=1, temp_download_dir=configured,
                on_progress=lambda *args: progress.append(args[-1])), 2)
            assert result is None and stats.failed == 1 and client.calls == 0
            assert not history.contains(1, message().id)
        assert not cache_budget._budgets and not list(alias.iterdir())
        assert "重试等待" not in progress and progress[-1] == "失败"
        assert "真实目录" in capsys.readouterr().out

    asyncio.run(run())


@pytest.mark.parametrize("manual", [False, True])
def test_invalid_ssd_reports_reason_without_preventing_other_cleanup(tmp_path, monkeypatch, manual):
    bad, downloads = tmp_path / "junction", tmp_path / "downloads"
    def abandoned(parent):
        stage = temp_cleanup.temporary_root(parent, create=True) / "tgdl-abandoned"
        stage.mkdir()
        with temp_cleanup.own_temporary(stage):
            (stage / "data").write_bytes(b"old")
        return stage

    retained, released = abandoned(bad), abandoned(downloads)
    simulate_mounts(monkeypatch, tags={bad: _MOUNT}, registered=[])
    result = temp_cleanup.inspect_cleanup(bad, downloads, include_old_layout=manual)
    assert result.deleted == 1 and not released.exists() and retained.is_dir()
    assert len(result.failed) == 1 and str(bad) in result.failed[0] and "真实目录" in result.failed[0]


@pytest.mark.skipif(os.name != "nt", reason="native Windows directory junction")
@pytest.mark.parametrize("nested", [False, True])
def test_native_junction_is_rejected_without_touching_target(tmp_path, monkeypatch, nested):
    target, junction = tmp_path / "real", tmp_path / "junction"
    target.mkdir()
    subprocess.run(["cmd.exe", "/d", "/c", "mklink", "/J", str(junction), str(target)],
                   check=True, capture_output=True, timeout=10)
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * cache_budget.GIB))
    try:
        async def run():
            with pytest.raises(OSError, match="真实目录"):
                async with cache_budget.staging_reservation(junction / "child" if nested else junction, 1):
                    pytest.fail("ordinary Windows junction opened a reservation")
            assert not cache_budget._budgets and not list(target.iterdir())
            # Pointing the setting at the actual directory admits new work,
            # and a real abandoned owned stage can be cleaned normally.
            async with cache_budget.staging_reservation(target, 1) as lease:
                stage = lease.prepare_cache() / "tgdl-abandoned"
                stage.mkdir()
                with temp_cleanup.own_temporary(stage):
                    (stage / "data").write_bytes(COMPLETE)
            assert temp_cleanup.inspect_cleanup(junction, None).deleted == 0 and stage.exists()
            assert temp_cleanup.inspect_cleanup(target, None).deleted == 1 and not stage.exists()
        asyncio.run(asyncio.wait_for(run(), 3))
    finally:
        junction.rmdir()


@pytest.mark.parametrize("retarget", [True, False], ids=["became-junction", "still-registered-mount"])
def test_ssd_identity_after_budget_wait_precedes_any_cache_write(tmp_path, monkeypatch, retarget):
    import threading
    from unittest.mock import AsyncMock

    ssd, destination = tmp_path / "mount", tmp_path / "dest"
    ssd.mkdir()
    registered = [ssd]
    simulate_mounts(monkeypatch, tags={ssd: _MOUNT}, registered=registered)
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(cache_budget, "_volume_key", lambda _: "ssd")
    mon = threading.Event()
    space = threading.Event()

    def measure(*_):
        mon.set()
        return ((100 * cache_budget.GIB) if space.is_set() else 0), 0
    monkeypatch.setattr(cache_budget._CacheBudget, "_measure", staticmethod(measure))
    monkeypatch.setattr(cache_budget, "SPACE_POLL_SECONDS", .01)
    monkeypatch.setattr(downloader, "chunkable_document", lambda msg, _: msg.media.document)
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=True))

    class ChunkClient(Client):
        def iter_download(self):
            pytest.fail("test uses offline transport")

    async def transfer(client, doc, output, **kw):
        client.calls += 1
        output.write_bytes(COMPLETE)
        return output
    monkeypatch.setattr(downloader, "download_chunked", transfer)

    async def run():
        stats, client = downloader.DownloadStats(), ChunkClient()
        with closing(DownloadHistory(tmp_path / "ledger")) as history:
            task = asyncio.create_task(downloader._download_with_retry(
                client, message(), destination, "video", stats, skip_existing=False,
                retries=0, history=history, peer_id=1, temp_download_dir=ssd))
            try:
                assert await asyncio.to_thread(mon.wait, 2) and not task.done()
                if retarget:
                    registered.clear()
                space.set()
                path = await asyncio.wait_for(task, 2)
                assert history.contains(1, message().id) is not retarget
                if retarget:
                    assert path is None and client.calls == 0 and not list(ssd.iterdir())
                else:
                    assert path.read_bytes() == COMPLETE and client.calls == 1
                assert cache_budget._budgets["ssd"].active_bytes == 0
            finally:
                space.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["junction", "registered", "file"])
def test_invalid_private_cache_rejected_before_capacity_wait(tmp_path, monkeypatch, kind):
    directory = tmp_path / "regular-ssd"
    directory.mkdir()
    cache = directory / temp_cleanup.CACHE_DIR
    if kind == "file":
        cache.write_bytes(b"preserve")
    else:
        cache.mkdir()
        (cache / "untouched").write_bytes(b"preserve")
        simulate_mounts(monkeypatch, tags={cache: _MOUNT}, registered=[cache] if kind == "registered" else [])
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(cache_budget, "_volume_key", lambda _: "volume")
    monkeypatch.setattr(cache_budget._CacheBudget, "_measure", staticmethod(lambda *_: (0, 0)))

    async def run():
        with pytest.raises(OSError, match="专用缓存目录"):
            async with cache_budget.staging_reservation(directory, 1):
                pytest.fail("linked or occupied private cache entered the budget queue")
    asyncio.run(asyncio.wait_for(run(), .8))
    assert not cache_budget._budgets
    assert (cache if kind == "file" else cache / "untouched").read_bytes() == b"preserve"
