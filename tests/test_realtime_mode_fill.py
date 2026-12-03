"""Scheduled transfers drain without holding a whole channel's realtime lane."""
import asyncio
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_realtime_channel_pause import video
from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER, TARGET, OfflineTelegram, eventually, make_app, payload, stop_monitor,
)
from tgdl import gui, multi_runtime
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor import load_channels, save_channels
from tgdl.realtime_runtime import supervise
from tgdl.slots import make_plan
from tgdl.temp_cleanup import CACHE_DIR


@pytest.mark.parametrize(("delivery", "workers", "extra", "secondary"), [
    ("fresh_push", 2, 0, False),
    ("catch_up", 2, 0, False),
    ("fresh_push", 1, 1, False),
    ("fresh_push", 1, 1, True),
])
def test_switch_to_realtime_uses_free_slot_while_old_video_drains(
    tmp_path, monkeypatch, delivery, workers, extra, secondary,
):
    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))

    async def run():
        old_in_flight, finish_old = asyncio.Event(), asyncio.Event()

        class Client(OfflineTelegram):
            async def get_entity(self, identity):
                if identity == TARGET.lstrip("@"):
                    return GROUP
                return await super().get_entity(identity)

            async def download_media(self, message, *, file, progress_callback):
                self.downloads.append(message.id)
                data = payload(message.id)
                with Path(file).open("wb") as out:
                    out.write(data[:4])
                    await progress_callback(4, len(data))
                    if message.id == 2:
                        old_in_flight.set()
                        await finish_old.wait()
                    out.write(data[4:])
                    await progress_callback(len(data), len(data))
                return str(file)

        client = Client({2: video(2)})
        scheduled = dict(target=TARGET, peer_id=PEER, mode="scheduled",
                         enabled=True, types="video", minutes=5)
        app = make_app(tmp_path, client, [scheduled])
        registry = app._account_registry
        account = registry.add("secondary") if secondary else None
        owner = account.id if secondary else ACCOUNT
        monitor_path = registry.monitor_path(owner)
        save_channels([scheduled], monitor_path)
        if secondary:
            app._view_account_id, app._view_monitored = owner, [scheduled]
            app._monitored = []
            account_runtime = multi_runtime.AccountMonitorRuntime(
                account, registry, ask=None, on_log=lambda *_: None, on_saved=lambda *_: None,
                on_progress=lambda *_: None, slots=app._slots,
            )
            app._extra_runtimes = {owner: account_runtime}
            account_runtime.client = client
            assert account_runtime.start_monitoring()
            account_runtime.peer_by_target[TARGET] = PEER
        else:
            monkeypatch.setattr(gui, "save_channels", lambda rows: save_channels(rows, monitor_path))
        app._slots.configure(make_plan([(owner, workers, [scheduled])], extras={owner: extra}))
        app._monitor_selected_index = lambda: 0
        app._monitor_form_mode = lambda: "realtime"
        app._monitor_types_string = lambda: "video"
        app.monitor_direction_var = SimpleNamespace(get=lambda: "")
        app._monitor_batch_used, app._monitor_totals, app._monitor_next = {}, {}, {}
        app._monitor_refresh = lambda: None
        # The plan reads the saved account budget, as the GUI does.
        read_env = gui.read_env_values
        def env(path):
            return dict(read_env(path), media_concurrency=str(workers), realtime_extra_slots=str(extra))

        monkeypatch.setattr(gui, "read_env_values", env)
        monkeypatch.setattr(multi_runtime, "read_env_values", env)
        with closing(DownloadHistory(db)) as history:
            history.commit_scan_batch(
                PEER, [PendingMedia(PEER, 2, TARGET, GROUP.title, "video", "before_switch")],
                completed=2, upper=0, cursor=0, direction="newest", media_types="video",
                account_id=owner,
            )
            if secondary:
                ready = account_runtime._realtime_ready
                watcher = asyncio.create_task(supervise(
                    account_id=owner, slots=app._slots, ready=ready, get_client=lambda: client,
                    active=lambda: account_runtime.monitoring, finished=account_runtime.stop_event.is_set,
                    path=db, log=lambda _: None,
                ))
                settings = SimpleNamespace(
                    download_dir=app.settings.download_dir, temp_download_dir=None,
                    media_concurrency=workers, media_retries=0, chunk_concurrency=1, media_speed_kib=0,
                )
                worker = asyncio.create_task(account_runtime._download_loop(settings))
            else:
                ready = app._realtime_ready
                worker = asyncio.create_task(app._monitor_download_worker(workers, 0, 1))
            try:
                await asyncio.wait_for(old_in_flight.wait(), 3)
                if delivery == "catch_up":
                    client.server[3] = video(3)
                app._monitor_update()
                assert load_channels(monitor_path)[0]["mode"] == "realtime"
                await eventually(lambda: PEER in ready)
                await client.push(2)  # Same-file duplicate must not launch.
                if delivery == "fresh_push":
                    client.server[3] = video(3)
                    await client.push(3)
                await eventually(lambda: history.contains(PEER, 3))
                assert not history.contains(PEER, 2)
                assert app._slots.base_in_use(owner) <= workers
                assert client.downloads == [2, 3]
                assert client.lookups == ([2] if delivery == "fresh_push" else [2, 3])
                finish_old.set()
                await eventually(lambda: history.contains(PEER, 2))
                assert client.downloads == [2, 3]
                contents = [file.read_bytes() for file in app.settings.download_dir.rglob("*.mp4")
                            if CACHE_DIR not in file.parts]
                assert sorted(contents) == [payload(2), payload(3)]
            finally:
                finish_old.set()
                if secondary:
                    account_runtime.stop()
                    try:
                        await asyncio.wait_for(worker, 4)
                    finally:
                        watcher.cancel()
                        await asyncio.gather(watcher, return_exceptions=True)
                else:
                    await stop_monitor(app, worker)

    asyncio.run(run())


def test_realtime_cutover_wins_race_with_releasing_scheduled_permit(tmp_path, monkeypatch):
    """Publish a GUI edit after the worker's old snapshot but before it yields."""
    from telethon.tl.types import Channel, ChatPhotoEmpty
    from tgdl.monitor_flow import MonitorPause

    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))

    async def run():
        old_started, pause_requested, changed, finish_old = (asyncio.Event() for _ in range(4))
        old_pause = None
        actual_pause = MonitorPause.pause

        def record_pause(control):
            nonlocal old_pause
            actual_pause(control)
            if not changed.is_set():
                old_pause = control
                pause_requested.set()

        monkeypatch.setattr(MonitorPause, "pause", record_pause)
        other_peer, other_target = PEER + 1, "@priority"
        other_entity = Channel(other_peer, "priority", ChatPhotoEmpty(), None, broadcast=True)

        class Client(OfflineTelegram):
            async def get_entity(self, identity):
                if identity in (other_target, other_target.lstrip("@")):
                    return other_entity
                return GROUP

            async def get_messages(self, entity, *, ids):
                self.lookups.append(ids)
                return self.server[ids]

            async def download_media(self, message, *, file, progress_callback):
                self.downloads.append(message.id)
                data = payload(message.id)
                with Path(file).open("wb") as out:
                    out.write(data[:4])
                    await progress_callback(4, len(data))
                    if message.id == 2 and self.downloads.count(2) == 1:
                        old_started.set()
                        await pause_requested.wait()
                        out.write(data[4:8])
                        await progress_callback(8, len(data))
                        await finish_old.wait()
                        out.write(data[8:])
                    else:
                        out.write(data[4:])
                    await progress_callback(len(data), len(data))
                return file

        low = dict(target=TARGET, peer_id=PEER, mode="scheduled", enabled=True,
                   priority=0, types="video", minutes=5)
        high = dict(low, target=other_target, peer_id=other_peer, priority=50)
        client = Client({2: video(2), 42: video(42)})
        app = make_app(tmp_path, client, [low, high])
        config = app._account_registry.monitor_path(ACCOUNT)
        save_channels([low, high], config)
        monkeypatch.setattr(gui, "save_channels", lambda rows: save_channels(rows, config))
        app._slots.configure(make_plan([(ACCOUNT, 1, [low, high])], extras={ACCOUNT: 0}))
        read_env = gui.read_env_values
        monkeypatch.setattr(gui, "read_env_values", lambda path: dict(
            read_env(path), media_concurrency="1", realtime_extra_slots="0",
        ))
        app._monitor_selected_index = lambda: 0
        app._monitor_form_mode = lambda: "realtime"
        app._monitor_types_string = lambda: "video"
        app.monitor_direction_var = SimpleNamespace(get=lambda: "")
        app._monitor_batch_used, app._monitor_totals, app._monitor_next = {}, {}, {}
        app._monitor_refresh = lambda: None
        snapshot_reserved = app._slots.reserved_peers

        def publish_cutover_after_snapshot():
            snapshot = snapshot_reserved()
            if old_pause is not None and old_pause.safely_suspended and not changed.is_set():
                assert app._slots.base_in_use(ACCOUNT) == 1 and PEER not in snapshot
                app._monitor_update()
                assert load_channels(config)[0]["mode"] == "realtime"
                changed.set()
            return snapshot

        monkeypatch.setattr(app._slots, "reserved_peers", publish_cutover_after_snapshot)
        with closing(DownloadHistory(db)) as history:
            history.commit_scan_batch(
                PEER, [PendingMedia(PEER, 2, TARGET, GROUP.title, "video", "old")],
                completed=2, upper=0, cursor=0, direction="newest", media_types="video",
            )
            worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
            try:
                await asyncio.wait_for(old_started.wait(), 3)
                history.enqueue_media([
                    PendingMedia(other_peer, 42, other_target, "priority", "video", "higher"),
                ])
                await asyncio.wait_for(changed.wait(), 3)
                finish_old.set()
                await eventually(lambda: history.contains(PEER, 2))
                assert client.downloads.count(2) == 1, client.downloads
                assert any(file.read_bytes() == payload(2)
                           for file in app.settings.download_dir.rglob("*.mp4")
                           if CACHE_DIR not in file.parts)
            finally:
                finish_old.set()
                pause_requested.set()
                await stop_monitor(app, worker)

    asyncio.run(run())
