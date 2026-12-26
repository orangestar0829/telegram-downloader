"""Exercise a channel pause while the GUI monitor is transferring a video."""
import asyncio
import threading
from contextlib import closing
from pathlib import Path

import pytest
from telethon.tl.types import Message

from tests.test_download_integrity import message
from tests.test_realtime_lifecycle import (
    ACCOUNT, PEER, TARGET, OfflineTelegram, eventually, fresh_admission, make_app, payload, post, stop_monitor,
)
from tgdl import gui
from tgdl.history import DownloadHistory
from tgdl.slots import make_plan
from tgdl.temp_cleanup import CACHE_DIR


def video(mid):
    template = post(mid)
    return Message(id=mid, peer_id=template.peer_id, date=template.date,
                   message="", media=message(size=len(payload(mid))).media)


@pytest.mark.parametrize("action", ["pause", "pause_pending", "stop", "cancel", "remove"])
def test_channel_controls_during_realtime_video(tmp_path, monkeypatch, action):
    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))
    first_enqueue = threading.Event()
    release_enqueue = threading.Event()
    if action == "pause_pending":
        commit = DownloadHistory.commit_realtime

        def delay_ingest(self, account, peer, epoch, completed, items, *, observed=None, **options):
            if observed and 2 in observed and not first_enqueue.is_set():
                first_enqueue.set()
                assert release_enqueue.wait(5)
            return commit(self, account, peer, epoch, completed, items, observed=observed, **options)

        monkeypatch.setattr(DownloadHistory, "commit_realtime", delay_ingest)

    async def run():
        half_written, finish = asyncio.Event(), asyncio.Event()

        class HeldVideo(OfflineTelegram):
            async def download_media(self, item, *, file, progress_callback):
                self.downloads.append(item.id)
                path = Path(file)
                assert path.suffix == ".mp4"
                data = payload(item.id)
                midpoint = len(data) // 2
                with path.open("wb") as stream:
                    stream.write(data[:midpoint])
                    stream.flush()
                    await progress_callback(midpoint, len(data))
                    if item.id == 2:
                        half_written.set()
                        await finish.wait()
                    stream.write(data[midpoint:])
                    await progress_callback(len(data), len(data))
                return str(path)

        client = HeldVideo({1: video(1)})
        live = {"target": TARGET, "peer_id": PEER, "mode": "realtime", "enabled": True,
                "types": "video", "realtime_epoch": "pause-test"}
        app = make_app(tmp_path, client, [live])
        app._selected_view_account = lambda: ACCOUNT
        app._monitor_job = None
        app._monitor_refresh = lambda: None
        app._stop_download = threading.Event()

        def set_enabled(enabled):
            app._monitored = [dict(live, enabled=enabled)]
            app._slots.configure(make_plan([(ACCOUNT, 1, app._monitored)]))

        with closing(DownloadHistory(db)) as ledger:
            ledger.start_realtime(ACCOUNT, PEER, "pause-test", 1)
            worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
            app._monitor_download_future = worker
            try:
                await eventually(lambda: PEER in app._realtime_ready)
                client.server[2] = video(2)
                with fresh_admission(monkeypatch, app._realtime_ready, 2, enabled=action != "pause_pending"):
                    await client.push(2)
                    await asyncio.wait_for(half_written.wait(), 3)
                if action == "pause_pending":
                    assert await asyncio.to_thread(first_enqueue.wait, 3)
                    assert ledger.realtime_cursor(ACCOUNT, PEER, "pause-test") == 1
                else:
                    await eventually(lambda: ledger.realtime_cursor(ACCOUNT, PEER, "pause-test") == 2)
                if action == "cancel":
                    await eventually(lambda: getattr(app, "_monitor_total_transfers", 0) > 0)
                    app._cancel_current_download()
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(worker, 3)
                elif action == "stop":
                    app._stop_primary_monitor()
                elif action == "remove":
                    app._monitored = []
                    app._slots.configure(make_plan([(ACCOUNT, 1, [])]))
                else:
                    set_enabled(False)

                release_enqueue.set()
                client.server[3] = video(3)
                await client.push(3)
                finish.set()
                await eventually(lambda: app._slots.base_in_use(ACCOUNT) == 0)
                assert client.downloads == [2] and not ledger.contains(PEER, 3)

                if action in ("pause", "pause_pending", "stop"):
                    assert ledger.contains(PEER, 2)
                else:
                    assert not ledger.contains(PEER, 2)
                files = {p.read_bytes() for p in app.settings.download_dir.rglob("*.mp4")
                         if CACHE_DIR not in p.parts}
                assert files == ({payload(2)} if action in ("pause", "pause_pending", "stop") else set())

                if action in ("pause", "pause_pending"):
                    set_enabled(True)
                    await eventually(lambda: ledger.contains(PEER, 3))
                    assert client.downloads == [2, 3]
                    assert client.lookups == [3]  # Catch-up, not new work while paused.
            finally:
                release_enqueue.set()
                finish.set()
                if not worker.cancelled():
                    await stop_monitor(app, worker)

    asyncio.run(run())
