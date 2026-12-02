"""A started push may drain through pause; removal/edit permanently fences it."""
import asyncio
import time
from contextlib import closing
from types import SimpleNamespace

import pytest

from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.realtime_runtime import FreshPush, transfer_push
from tgdl.slots import SlotCoordinator, make_plan
from tests.test_realtime_lifecycle import GROUP, PEER, TARGET, OfflineTelegram, payload, post
from tests.test_realtime_release_regressions import row


@pytest.mark.parametrize("change", ["pause", "resume", "remove-readd", "edit-undo", "cancel"])
def test_unacknowledged_started_push_fences_and_cursor(tmp_path, change):
    item = row()
    job = PendingMedia(PEER, 99, TARGET, GROUP.title, "photo", "media")
    db = tmp_path / "ledger"
    slots = SlotCoordinator()

    def configure(rows):
        slots.configure(make_plan([("a", 1, rows)]))

    async def scenario():
        entered, finish = asyncio.Event(), asyncio.Event()

        class Slow(OfflineTelegram):
            async def download_media(self, msg, **options):
                entered.set()
                await finish.wait()
                return await super().download_media(msg, **options)

        client = Slow({})
        configure([item])
        push = FreshPush(item, job, post(99), GROUP, 1, time.monotonic(), asyncio.Event())
        with closing(DownloadHistory(db)) as history:
            history.start_realtime("a", PEER, "epoch", 95)
            task = asyncio.create_task(transfer_push(
                push, ready=SimpleNamespace(valid=lambda _: True), slots=slots, client=client,
                account="a", path=db, root=tmp_path / "files",
                flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                on_saved=lambda _: None, on_progress=lambda *_: None, log=lambda _: None,
            ))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                configure([{**item, "enabled": False}])
                if change == "remove-readd":
                    configure([])
                elif change == "edit-undo":
                    configure([{**item, "types": "video", "enabled": False}])
                if change in ("remove-readd", "edit-undo", "resume"):
                    configure([item])
                if change == "cancel":
                    task.cancel()
                finish.set()
                if change == "cancel":
                    with pytest.raises(asyncio.CancelledError):
                        await task
                else:
                    await asyncio.wait_for(task, 2)
                success = change in ("pause", "resume")
                assert history.contains(PEER, 99) == success
                files = list((tmp_path / "files").rglob("media.jpg"))
                assert [p.read_bytes() for p in files] == ([payload(99)] if success else [])
                assert history.realtime_cursor("a", PEER, "epoch") == 95
                assert not history.pending_for_target(TARGET)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    asyncio.run(scenario())


@pytest.mark.parametrize("resumed", [False, True], ids=["still-paused", "resumed"])
def test_transport_timeout_uses_durable_retry_even_after_channel_pause(tmp_path, monkeypatch, resumed):
    from tgdl import downloader

    async def scenario():
        item = row()
        job = PendingMedia(PEER, 99, TARGET, GROUP.title, "photo", "media")
        db = tmp_path / "ledger"
        slots = SlotCoordinator()
        slots.configure(make_plan([("a", 1, [item])]))
        active, finish = asyncio.Event(), asyncio.Event()
        reads = []

        async def offline_transport(client, message, dest, base, stats, **kwargs):
            active.set()
            await finish.wait()
            stats.failed = 1
            stats.media_timeout = True

        async def recheck(*args, **kwargs):
            reads.append(args[2])
            return False

        monkeypatch.setattr(downloader, "_download_with_retry", offline_transport)
        monkeypatch.setattr(downloader, "recheck_missing_media", recheck)
        push = FreshPush(item, job, post(99), GROUP, 1, time.monotonic(), asyncio.Event())

        with closing(DownloadHistory(db)) as history:
            history.start_realtime("a", PEER, "epoch", 95)
            transfer = asyncio.create_task(transfer_push(
                push, ready=SimpleNamespace(valid=lambda _: True), slots=slots, client=OfflineTelegram({}),
                account="a", path=db, root=tmp_path / "files", flow=None,
                on_saved=lambda _: None, on_progress=lambda *_: None, log=lambda _: None,
            ))
            try:
                await asyncio.wait_for(active.wait(), 2)
                slots.configure(make_plan([("a", 1, [{**item, "enabled": False}])]))
                if resumed:
                    slots.configure(make_plan([("a", 1, [item])]))
                finish.set()
                await asyncio.wait_for(transfer, 2)
                retry = history._connection.execute(
                    "SELECT rounds,retry_after FROM media_timeout_retry WHERE peer_id=? AND message_id=?",
                    (PEER, 99),
                ).fetchone()
                assert retry and retry[0] == 1 and retry[1] - time.time() > 3500
                assert reads == ([99] if resumed else [])
                assert history.realtime_cursor("a", PEER, "epoch") == 95
            finally:
                transfer.cancel()
                await asyncio.gather(transfer, return_exceptions=True)

    asyncio.run(scenario())
