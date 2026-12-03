"""Visible progress ends with the task, even on a handoff or early retry exit."""
import asyncio
from types import SimpleNamespace

import pytest
from telethon.errors import FileReferenceExpiredError

from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.realtime_runtime import FreshPush, transfer_push
from tgdl.slots import SlotCoordinator, make_plan
from tests.test_realtime_lifecycle import ACCOUNT, GROUP, PEER, TARGET, OfflineTelegram, payload, post


def test_expired_push_retires_existing_progress_even_without_durable_transfer(tmp_path):
    class Expired(OfflineTelegram):
        async def download_media(self, message, *, file, progress_callback):
            await progress_callback(2, 17)
            raise FileReferenceExpiredError(request=None)

    async def run():
        job = PendingMedia(PEER, 99, TARGET, GROUP.title, "photo", "20261201_99")
        path = tmp_path / "history.sqlite3"
        row = {"target": TARGET, "peer_id": PEER, "mode": "realtime",
               "types": "photo", "realtime_epoch": "epoch"}
        ledger = DownloadHistory(path)
        try:
            ledger.start_realtime(ACCOUNT, PEER, "epoch", 98)
            ledger.commit_realtime(ACCOUNT, PEER, "epoch", 99, [job])
            slots = SlotCoordinator()
            slots.configure(make_plan([(ACCOUNT, 1, [row])]))
            durable = asyncio.Event()
            durable.set()
            push = FreshPush(row, job, post(99), GROUP, 0, asyncio.get_running_loop().time(), durable)
            ready = SimpleNamespace(valid=lambda _: True, queued=asyncio.Event())
            events = []

            async def download():
                await transfer_push(
                    push, ready=ready, slots=slots, client=Expired({}), account=ACCOUNT, path=path,
                    root=tmp_path / "files", flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                    on_saved=lambda _: None, on_progress=lambda *e: events.append(e), log=lambda _: None,
                )

            await download()
            assert ready.queued.is_set()
            assert events[-1][-1] == "等待刷新引用"
            assert events[-1][:4] == (f"{PEER}:99:{job.base}", f"{job.title} / {job.base}", 2, 17)
            assert not ledger.contains(PEER, 99)
            # A push already resolved at preflight never opens (or revives) a progress row.
            target = tmp_path / "winner.jpg"
            target.write_bytes(payload(99))
            ledger.mark_saved(PEER, 99, "photos", target)
            events.clear()
            ready.queued.clear()
            await download()
            assert not events and not ready.queued.is_set()
        finally:
            ledger.close()
    asyncio.run(run())


@pytest.mark.parametrize("outcome", ["dedup", "existing_file", "cancel"])
def test_retry_wait_exits_with_terminal_progress(tmp_path, outcome):
    from tgdl.downloader import DownloadStats, _download_with_retry

    class FailOnce:
        def __init__(self):
            self.calls = 0

        async def download_media(self, target, *, file, progress_callback):
            self.calls += 1
            raise OSError("connection lost")

    async def run():
        history = DownloadHistory(tmp_path / "history.sqlite3")
        try:
            waiting = asyncio.Event()
            events = []

            def progress(*event):
                events.append(event)
                if event[-1] == "重试等待":
                    waiting.set()

            client = FailOnce()
            stats = DownloadStats()
            folder = tmp_path / "channel" / "photos"

            async def download():
                return await _download_with_retry(
                    client, post(99), folder, "photo99", stats, skip_existing=True, retries=1,
                    history=history, peer_id=PEER, on_progress=progress,
                )

            task = asyncio.create_task(download())
            try:
                await asyncio.wait_for(waiting.wait(), 3)
                if outcome == "cancel":
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                    assert events[-1][-1] == "已取消"
                else:
                    if outcome == "existing_file":
                        (folder / "photo99.jpg").write_bytes(payload(99))
                    else:
                        winner = tmp_path / "winner.jpg"
                        winner.write_bytes(payload(99))
                        history.mark_saved(PEER, 99, "photos", winner)
                    assert await asyncio.wait_for(task, 3) is None
                    assert events[-1][-1] == "已跳过"
                    assert stats.skipped == 1
                    events.clear()
                    assert await download() is None
                    assert events == []  # no row for pre-existing results on first entry
                assert client.calls == 1
            finally:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        finally:
            history.close()

    asyncio.run(run())
