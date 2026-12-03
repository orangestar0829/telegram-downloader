"""A save completing on an SSD cache must not occupy a different volume's staging workers."""
import asyncio
import shutil
import threading
from pathlib import Path
from types import SimpleNamespace

from tgdl import cache_budget, downloader, temp_cleanup
from tests.test_async_media_staging import wait
from tests.test_download_integrity import BASE, COMPLETE, Client, message


def test_many_ssd_stalls_leave_two_foreground_staging_workers(tmp_path, monkeypatch):
    monkeypatch.setattr(temp_cleanup, "disk_volume_key", lambda path: path.name)
    limit = temp_cleanup._SSD_STAGING_LIMIT
    ssd_entered = [threading.Event() for _ in range(limit + 2)]
    foreground_entered = [threading.Event(), threading.Event()]
    release = threading.Event()

    def block(entered):
        entered.set()
        assert release.wait(8)

    async def scenario():
        pending = [asyncio.create_task(temp_cleanup.run_staging_write(
            block, entered, path=tmp_path / str(index), ssd_stage=True,
        )) for index, entered in enumerate(ssd_entered)]
        try:
            for entered in ssd_entered[:limit]:
                await wait(entered)
            pending.extend(asyncio.create_task(temp_cleanup.run_staging_write(
                block, entered, path=tmp_path / "foreground",
            )) for entered in foreground_entered)
            for entered in foreground_entered:
                await wait(entered)
            assert not any(entered.is_set() for entered in ssd_entered[limit:])
        finally:
            release.set()
            await asyncio.gather(*pending, return_exceptions=True)

    asyncio.run(scenario())


def test_blocked_ssd_stage_cleanup_does_not_delay_ordinary_same_letter_save(tmp_path, monkeypatch):
    ssd, first, second, ordinary = [tmp_path / name for name in ("ssd", "a", "b", "ordinary")]
    entered = [threading.Event(), threading.Event()]
    release = threading.Event()
    cleanup_lock = threading.Lock()
    cleanup_count = 0
    real_rmtree = shutil.rmtree

    def slow_cleanup(path, *args, **kwargs):
        nonlocal cleanup_count
        if Path(path).parent == ssd / temp_cleanup.CACHE_DIR:
            with cleanup_lock:
                entered[cleanup_count].set()
                cleanup_count += 1
            assert release.wait(8)
        return real_rmtree(path, *args, **kwargs)

    async def write_chunk(client, doc, output, **kwargs):
        output.write_bytes(COMPLETE)
        return output

    monkeypatch.setattr(shutil, "rmtree", slow_cleanup)
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * cache_budget.GIB))
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(downloader, "chunkable_document", lambda target, _: target.media.document)
    monkeypatch.setattr(downloader, "download_chunked", write_chunk)
    # Even different mounted volumes can share the same lexical drive key.
    monkeypatch.setattr(temp_cleanup, "disk_volume_key", lambda _: "c:")

    class ChunkClient(Client):
        def iter_download(self):
            raise AssertionError("chunk transport is replaced")

    async def scenario():
        async def save(client, folder, **kwargs):
            return await downloader._download_one(
                client, message(), folder, BASE, skip_existing=False,
                stats=downloader.DownloadStats(), **kwargs,
            )

        busy = [asyncio.create_task(save(ChunkClient(), folder, temp_download_dir=ssd))
                for folder in (first, second)]
        ordinary_task = None
        client = Client()
        try:
            for event in entered:
                await wait(event)
            assert all((path / f"{BASE}.mp4").read_bytes() == COMPLETE for path in (first, second))
            ordinary_task = asyncio.create_task(save(client, ordinary))
            result = await asyncio.wait_for(ordinary_task, 2)
            assert result.read_bytes() == COMPLETE and client.calls == 1
            assert all(not task.done() for task in busy)
        finally:
            release.set()
            await asyncio.gather(*busy, *([ordinary_task] if ordinary_task is not None else []),
                                 return_exceptions=True)

    asyncio.run(scenario())
