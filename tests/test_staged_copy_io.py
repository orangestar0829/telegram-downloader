"""Actual media writes may need to drain without blocking the download loop."""
from unittest.mock import AsyncMock
import asyncio
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_download_lease_fence import BASE, MESSAGE, PAYLOAD, PEER, FakeClient, work
from tgdl import downloader


def test_stalled_cross_volume_copy_does_not_block_worker_loop(work, monkeypatch):
    history, other, folder, _, token, _ = work
    entered, release = threading.Event(), threading.Event()
    open_file = Path.open

    def stalled_open(path, mode="r", *args, **kwargs):
        if path.name == "data.mp4" and mode == "xb":
            entered.set()
            assert release.wait(5)
        return open_file(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", stalled_open)
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=False))
    message = SimpleNamespace(
        id=MESSAGE,
        media=SimpleNamespace(document=SimpleNamespace(size=len(PAYLOAD), mime_type="video/mp4")),
    )

    async def scenario():
        task = asyncio.create_task(downloader._download_with_retry(
            FakeClient(), message, folder, BASE, downloader.DownloadStats(),
            skip_existing=False, retries=0, history=history, peer_id=PEER,
            account_id="A", claim_token=token,
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            tick = asyncio.Event()
            asyncio.get_running_loop().call_soon(tick.set)
            await asyncio.wait_for(tick.wait(), 1)
            assert not task.done() and not release.is_set()
            task.cancel()
            await asyncio.sleep(0.02)
            assert not task.done()
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 3)
        assert not other.contains(PEER, MESSAGE)
        assert not list(folder.glob("*.mp4"))

    asyncio.run(scenario())
