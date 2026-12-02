"""The target-side copy does not belong to the source SSD reservation."""
from unittest.mock import AsyncMock
import asyncio
import shutil
import threading
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgdl import cache_budget, downloader, temp_cleanup
from tgdl.history import DownloadHistory, PendingMedia
from tests.test_async_media_staging import wait
from tests.test_download_integrity import BASE, COMPLETE, PEER, Client, message


@pytest.mark.parametrize("claimed", [False, True], ids=["manual", "claimed"])
def test_committed_cross_volume_copy_releases_slot_after_ssd_cleanup(tmp_path, monkeypatch, claimed):
    ssd, target, healthy = (tmp_path / x for x in ("ssd", "target", "healthy"))
    target_busy, allow_target, target_removed = (threading.Event() for _ in range(3))
    source_busy, allow_source = threading.Event(), threading.Event()
    cache = temp_cleanup.CACHE_DIR
    real_reclaim, real_rmtree = temp_cleanup._remove_released_stage, shutil.rmtree

    def intercept(remove, path, *args, **kwargs):
        stage = Path(path)
        if stage.parent == target / cache:
            target_busy.set()
            assert allow_target.wait(8)
            result = remove(path, *args, **kwargs)
            target_removed.set()
            return result
        if stage.parent == ssd / cache:
            source_busy.set()
            assert allow_source.wait(8)
        return remove(path, *args, **kwargs)

    monkeypatch.setattr(temp_cleanup, "_remove_released_stage", lambda path: intercept(real_reclaim, path))
    monkeypatch.setattr(shutil, "rmtree", lambda *a, **k: intercept(real_rmtree, *a, **k))
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * cache_budget.GIB))
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(side_effect=lambda src, dst, **kw: dst != target))
    monkeypatch.setattr(downloader, "chunkable_document", lambda target, _: target.media.document)

    class ChunkClient(Client):
        def iter_download(self):
            raise AssertionError("chunk transport is replaced")

    async def write_chunk(client, doc, output, **kwargs):
        output.write_bytes(COMPLETE)
        return output

    monkeypatch.setattr(downloader, "download_chunked", write_chunk)

    async def run():
        msg = message()
        slot = asyncio.Semaphore(1)
        with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
            claims = {}
            if claimed:
                history.enqueue_media([PendingMedia(PEER, msg.id, "target", "target", "video", BASE)])
                claims = dict(account_id="a", claim_token=history.try_claim("a", PEER, msg.id))

            async def save(client, directory, peer, **kwargs):
                async with slot:
                    return await downloader._download_one(
                        client, msg, directory, BASE, skip_existing=False, stats=downloader.DownloadStats(),
                        history=history, peer_id=peer, **kwargs,
                    )

            first = asyncio.create_task(save(ChunkClient(), target, PEER, temp_download_dir=ssd, **claims))
            second = None
            try:
                await wait(target_busy)
                assert history.contains(PEER, msg.id)
                assert (target / f"{BASE}.mp4").read_bytes() == COMPLETE
                second = asyncio.create_task(save(Client(), healthy, PEER + 1))
                await wait(source_busy)
                budget, = cache_budget._budgets.values()
                assert budget.active_bytes == len(COMPLETE) and slot.locked()
                allow_source.set()
                result = await asyncio.wait_for(second, 2)
                assert result.read_bytes() == COMPLETE and history.contains(PEER + 1, msg.id)
                assert first.done() and budget.active_bytes == 0
                assert not list((ssd / cache).iterdir()) and not target_removed.is_set()
            finally:
                allow_target.set()
                allow_source.set()
                await asyncio.gather(*(t for t in (first, second) if t is not None), return_exceptions=True)
                if target_busy.is_set():
                    await wait(target_removed)

    asyncio.run(run())


@pytest.mark.parametrize("windows", [False, True], ids=["posix-device", "windows-guid"])
def test_cross_volume_copy_is_serialized_by_destination_volume(tmp_path, monkeypatch, windows):
    from contextlib import asynccontextmanager
    import os

    slow, same, other = (tmp_path / name for name in ("slow", "second-on-slow-device", "other"))
    entered, release = threading.Event(), threading.Event()
    same_staged = asyncio.Event()
    copy, staging, actual_stat = downloader._copy_staged_media, downloader._owned_staging, Path.stat

    # Distinct paths may identify the same disk. Only replace the volume
    # metadata; stage setup, copy, validation and publication are real.
    devices = {slow: 10001, same: 10001, other: 10002}
    if windows:
        monkeypatch.setattr(downloader, "os", SimpleNamespace(**(vars(os) | {"name": "nt"})))
        monkeypatch.setattr(downloader, "_windows_volume_guid", lambda path: f"volume:{devices[path]}")
    else:
        monkeypatch.setattr(downloader, "os", SimpleNamespace(**(vars(os) | {"name": "posix"})))

    class DeviceStat:
        def __init__(self, info, device):
            self.info = info
            self.st_dev = device

        def __getattr__(self, name):
            return getattr(self.info, name)

    def stat(path, *args, **kwargs):
        info = actual_stat(path, *args, **kwargs)
        # Preserve native Windows reparse flags while simulating cloned serials.
        return DeviceStat(info, 10001 if windows else devices[path]) if path in devices else info

    def copy_with_block(source, target, stop):
        destination = target.parents[2]
        if destination == slow:
            entered.set()
            assert release.wait(8)
        if destination == same:
            assert release.is_set(), "two copies overlapped on the same destination device"
        return copy(source, target, stop)

    @asynccontextmanager
    async def observe_staged(parent, prefix, **kwargs):
        async with staging(parent, prefix, **kwargs) as path:
            if parent == same and prefix == "tgdl-publish-":
                same_staged.set()
            yield path

    monkeypatch.setattr(Path, "stat", stat)
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=False))
    monkeypatch.setattr(downloader, "_copy_staged_media", copy_with_block)
    monkeypatch.setattr(downloader, "_owned_staging", observe_staged)

    async def run():
        def save(folder):
            return asyncio.create_task(downloader._download_one(
                Client(), message(), folder, BASE, skip_existing=False, stats=downloader.DownloadStats(),
            ))

        a, b, c = save(slow), None, None
        try:
            await wait(entered)
            b = save(same)
            await asyncio.wait_for(same_staged.wait(), 2)
            c = save(other)
            result = await asyncio.wait_for(c, 2)
            assert result.read_bytes() == COMPLETE and not a.done() and not b.done()
        finally:
            release.set()
            results = await asyncio.gather(*(t for t in (a, b, c) if t is not None), return_exceptions=True)
        assert all(isinstance(path, Path) and path.read_bytes() == COMPLETE for path in results)

    asyncio.run(run())
