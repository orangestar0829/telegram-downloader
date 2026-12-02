"""A draining real-time transfer must not hold up other scheduled files."""
import asyncio
from contextlib import closing

from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER, TARGET, OfflineTelegram, eventually, make_app, post, stop_monitor,
)
from tgdl import gui
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.slots import make_plan


def test_primary_scheduled_worker_skips_file_draining_on_secondary_account(tmp_path, monkeypatch):
    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))

    async def run():
        class Client(OfflineTelegram):
            async def get_entity(self, identity):
                if identity == TARGET.lstrip("@"):
                    return GROUP
                return await super().get_entity(identity)

        other = "secondary"
        scheduled = dict(target=TARGET, peer_id=PEER, mode="scheduled",
                         enabled=True, types="photo", minutes=5)
        live = dict(scheduled, mode="realtime", realtime_epoch="other-epoch")
        client = Client({i: post(i) for i in (2, 3)})
        app = make_app(tmp_path, client, [scheduled])
        slots = app._slots

        def configure(other_row):
            slots.configure(make_plan([(ACCOUNT, 1, [scheduled]), (other, 1, [other_row])]))

        configure(live)
        key = (PEER, 2)
        permit = slots.acquire(other, 1, PEER, file_key=key, realtime_item=live)
        watch = slots.watch_push(other, live)
        assert permit is not None and watch is not None and slots.begin_push_transport(watch)
        configure(scheduled)
        assert watch.current() and not slots.file_available(key)

        with closing(DownloadHistory(db)) as history:
            jobs = [PendingMedia(PEER, mid, TARGET, GROUP.title, "photo", f"post{mid}") for mid in (2, 3)]
            history.commit_scan_batch(PEER, jobs, completed=3, upper=0, cursor=0,
                                      direction="newest", media_types="photo")
            worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
            try:
                await eventually(lambda: history.contains(PEER, 3))
                assert client.downloads == [3]
                assert not slots.file_available(key)
            finally:
                try:
                    await stop_monitor(app, worker)
                finally:
                    slots.finish_push(watch)
                    slots.release(permit)

    asyncio.run(run())
