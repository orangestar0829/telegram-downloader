"""Offline realtime-to-scheduled handoff through GUI configuration and file history."""
import asyncio
import threading
from contextlib import asynccontextmanager, closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_realtime_channel_pause import video
from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER, TARGET, OfflineTelegram, eventually, make_app, payload, stop_monitor,
)
from tgdl import chunked, downloader, gui, monitor_flow
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor import load_channels, save_channels
from tgdl.temp_cleanup import CACHE_DIR


@pytest.mark.parametrize("at", [
    "half_written", "before_ingest", "before_transport", "durable_queue",
    "direct_dispatch", "chunk_dispatch",
])
def test_change_mode_with_video_in_flight(tmp_path, monkeypatch, at):
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))
    ingest, release_ingest = threading.Event(), threading.Event()
    if at == "before_ingest":
        commit = DownloadHistory.commit_realtime

        def delayed(self, *args, observed=None, **kwargs):
            if observed and 2 in observed and not ingest.is_set():
                ingest.set()
                assert release_ingest.wait(5)
            return commit(self, *args, observed=observed, **kwargs)

        monkeypatch.setattr(DownloadHistory, "commit_realtime", delayed)

    async def run():
        reached, resume = asyncio.Event(), asyncio.Event()
        at_dispatch = at in ("direct_dispatch", "chunk_dispatch")
        dispatch_scheduled = False

        def change_mode():
            app._monitor_update()
            reached.set()

        def queue_mode_change():
            nonlocal dispatch_scheduled
            if not dispatch_scheduled:
                dispatch_scheduled = True
                asyncio.get_running_loop().call_soon(change_mode)
        if at == "before_transport":
            staging = downloader._owned_staging

            @asynccontextmanager
            async def delayed_staging(parent, prefix, **kwargs):
                async with staging(parent, prefix, **kwargs) as directory:
                    if prefix.startswith("tgdl-live-"):
                        reached.set()
                        await resume.wait()
                    yield directory

            monkeypatch.setattr(downloader, "_owned_staging", delayed_staging)

        class Client(OfflineTelegram):
            async def get_entity(self, identity):
                if identity == TARGET.lstrip("@"):  # The scheduled resolution path.
                    return GROUP
                return await super().get_entity(identity)

            async def download_media(self, item, *, file, progress_callback):
                self.downloads.append(item.id)
                data = payload(item.id)
                half = len(data) // 2
                with Path(file).open("wb") as out:
                    out.write(data[:half])
                    out.flush()
                    await progress_callback(half, len(data))
                    if item.id == 2 and at in ("half_written", "before_ingest", "durable_queue"):
                        reached.set()
                        await resume.wait()
                    out.write(data[half:])
                    await progress_callback(len(data), len(data))
                return str(file)

        if at == "chunk_dispatch":
            monkeypatch.setattr(chunked, "MIN_CHUNKED_BYTES", 1)

            class ChunkClient(Client):
                async def iter_download(self, document, *, offset, **kwargs):
                    self.downloads.append(document.id)
                    yield payload(document.id)[offset:]

            class ChildTimeout:
                def __getattr__(self, name):
                    return getattr(asyncio, name)

                async def wait_for(self, awaitable, timeout):
                    queue_mode_change()
                    # Python 3.10's wait_for runs anext in a separate task.
                    # Exercise that same scheduling boundary on all versions.
                    return await asyncio.wait_for(asyncio.ensure_future(awaitable), timeout)

            monkeypatch.setattr(monitor_flow, "asyncio", ChildTimeout())
            client = ChunkClient({1: video(1)})
        else:
            client = Client({1: video(1)})
        live = dict(target=TARGET, peer_id=PEER, mode="realtime", enabled=True,
                    types="video", minutes=5, realtime_epoch="mode-test")
        app = make_app(tmp_path, client, [live])
        monitor_path = app._account_registry.monitor_path(ACCOUNT)
        save_channels([live], monitor_path)
        monkeypatch.setattr(gui, "save_channels", lambda rows: save_channels(rows, monitor_path))
        # Only the Tk widgets are faked. Use the real save, plan refresh, scheduler and ledger.
        app._monitor_selected_index = lambda: 0
        app._monitor_form_mode = lambda: "scheduled"
        app._monitor_form_values = lambda: (5, 0, 100)
        app._monitor_types_string = lambda: "video"
        app.monitor_direction_var = SimpleNamespace(get=lambda: "")
        app._monitor_batch_used, app._monitor_totals, app._monitor_next = {}, {}, {}
        app._monitor_refresh = lambda: None
        if at == "direct_dispatch":
            def progress(_key, _label, _done, _total, state):
                if state == "等待媒体数据":
                    # The idle watcher has not yet started its transport task.
                    queue_mode_change()

            app._update_download_progress = progress

        def job(i):
            return PendingMedia(PEER, i, TARGET, GROUP.title, "video", f"post_{i}")

        with closing(DownloadHistory(path)) as history:
            history.start_realtime(ACCOUNT, PEER, "mode-test", 1)
            worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
            try:
                await eventually(lambda: PEER in app._realtime_ready)
                client.server[2] = video(2)
                client.server[2].media.document.id = 2
                if at == "durable_queue":
                    history.commit_realtime(ACCOUNT, PEER, "mode-test", 2, [job(2)], observed={2})
                else:
                    await client.push(2)
                await asyncio.wait_for(reached.wait(), 3)
                if at == "before_ingest":
                    assert await asyncio.to_thread(ingest.wait, 3)
                    assert history.realtime_cursor(ACCOUNT, PEER, "mode-test") == 1
                elif not at_dispatch:
                    await eventually(lambda: history.realtime_cursor(ACCOUNT, PEER, "mode-test") == 2)
                if not at_dispatch:
                    app._monitor_update()
                assert load_channels(monitor_path)[0]["mode"] == "scheduled"
                assert not app._slots.owns(ACCOUNT, PEER)
                app._refresh_slot_plan()  # Re-read persisted scheduled row (no realtime epoch).
                client.server[3] = video(3)
                client.server[3].media.document.id = 3
                await client.push(3)
                if not at_dispatch:
                    assert not app._slots.file_available((PEER, 2))
                # An ordinary scan encounters both the draining ID and the next post.
                history.commit_scan_batch(PEER, [job(2), job(3)], completed=3, upper=0,
                                          cursor=0, direction="newest", media_types="video")
                resume.set()
                await eventually(lambda: history.contains(PEER, 2) and history.contains(PEER, 3))
                assert client.downloads.count(2) == 1
                assert client.downloads.count(3) == 1
                assert client.lookups.count(2) == int(at_dispatch or at in ("before_transport", "durable_queue"))
                assert client.lookups.count(3) == 1
                files = [p.read_bytes() for p in app.settings.download_dir.rglob("*.mp4")
                         if CACHE_DIR not in p.parts]
                assert sorted(files) == sorted([payload(2), payload(3)])
            finally:
                release_ingest.set()
                resume.set()
                await stop_monitor(app, worker)
    asyncio.run(run())


@pytest.mark.parametrize("change", ["types", "target", "peer", "account", "remove", "new_epoch"])
def test_handoff_cannot_revive_after_a_different_subscription(change):
    from tgdl.slots import SlotCoordinator, make_plan

    slots = SlotCoordinator()
    live = dict(mode="realtime", peer_id=PEER, target=TARGET,
                types="video,photo", realtime_epoch="original")
    scheduled = dict(mode="scheduled", peer_id=PEER, target=TARGET, types="photo, video")

    def configure(rows, owner=ACCOUNT):
        slots.configure(make_plan([(owner, 2, rows)]))

    configure([live])
    watch = slots.watch_push(ACCOUNT, live)
    assert slots.begin_push_transport(watch)
    configure([scheduled])
    assert watch.current() and not slots.matches(ACCOUNT, live)
    assert slots.watch_push(ACCOUNT, live) is None
    if change == "new_epoch":
        configure([dict(live, realtime_epoch="new")])
    elif change == "remove":
        configure([])
    elif change == "account":
        configure([scheduled], owner="secondary")
    else:
        field, value = {"types": ("types", "photo"), "target": ("target", "@other"),
                        "peer": ("peer_id", PEER + 1)}[change]
        configure([dict(scheduled, **{field: value})])
    configure([scheduled])
    configure([live])
    assert not watch.current()


def test_existing_duplicate_scheduled_row_does_not_turn_deletion_into_a_handoff():
    from tgdl.slots import SlotCoordinator, make_plan

    slots = SlotCoordinator()
    live = dict(mode="realtime", peer_id=PEER, target=TARGET, types="video", realtime_epoch="x")
    scheduled = dict(mode="scheduled", peer_id=PEER, target=TARGET, types="video")
    slots.configure(make_plan([(ACCOUNT, 2, [live, scheduled])]))
    watch = slots.watch_push(ACCOUNT, live)
    assert slots.begin_push_transport(watch)
    slots.configure(make_plan([(ACCOUNT, 2, [scheduled])]))
    assert not watch.current()
