"""Resizing a mixed live/scheduled account must not discard an in-flight file."""
import asyncio
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_realtime_channel_pause import video
from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER, TARGET, OfflineTelegram, eventually, make_app, payload,
)
from tgdl import gui, multi_runtime
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor import save_channels
from tgdl.monitor_flow import MonitorPause
from tgdl.slots import make_plan
from tgdl.temp_cleanup import CACHE_DIR


@pytest.mark.parametrize("secondary", [False, True], ids=["primary", "secondary"])
@pytest.mark.parametrize("action", ["raise", "raise_after_earlier_edits", "stop", "cancel"])
def test_mixed_account_lowered_limit_parks_partial_without_a_base_slot(
    tmp_path, monkeypatch, secondary, action,
):
    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))

    async def run():
        started, pausing, yielded = (asyncio.Event() for _ in range(3))
        resumed, published = asyncio.Event(), asyncio.Event()
        loop = asyncio.get_running_loop()
        limit = 2
        partial = None

        commit = DownloadHistory.commit_published

        def observe_commit(db, job, *args, **kwargs):
            result = commit(db, job, *args, **kwargs)
            if (job.peer_id, job.message_id) == (PEER, 2) and result[1] is not None:
                loop.call_soon_threadsafe(published.set)
            return result

        monkeypatch.setattr(DownloadHistory, "commit_published", observe_commit)

        class Client(OfflineTelegram):
            async def get_entity(self, identity):
                return GROUP

            async def download_media(self, message, *, file, progress_callback):
                nonlocal partial
                self.downloads.append(message.id)
                data = payload(message.id)
                partial = Path(file)
                with partial.open("wb") as out:
                    out.write(data[:4])
                    out.flush()
                    await progress_callback(4, len(data))
                    started.set()
                    await pausing.wait()
                    await progress_callback(4, len(data))  # real byte checkpoint
                    resumed.set()
                    out.write(data[4:])
                    await progress_callback(len(data), len(data))
                return str(file)

        pause = MonitorPause.pause

        def signal_pause(control):
            pause(control)
            pausing.set()

        monkeypatch.setattr(MonitorPause, "pause", signal_pause)
        scheduled = dict(target=TARGET, peer_id=PEER, mode="scheduled", enabled=True, types="video")
        live = dict(scheduled, target="@live", peer_id=PEER + 1, mode="realtime")
        rows = [scheduled, live]
        client = Client({2: video(2)})
        app = make_app(tmp_path, client, rows)
        slots = app._slots
        release = slots.suspend_scheduled

        def record_yield(token):
            result = release(token)
            if result:
                yielded.set()
            return result

        monkeypatch.setattr(slots, "suspend_scheduled", record_yield)
        registry = app._account_registry
        account = registry.add("secondary") if secondary else None
        owner = account.id if secondary else ACCOUNT
        save_channels(rows, registry.monitor_path(owner))
        if secondary:
            runtime = multi_runtime.AccountMonitorRuntime(
                account, registry, ask=None, on_log=lambda *_: None, on_saved=lambda *_: None,
                on_progress=lambda *_: None, slots=slots,
            )
            runtime.client = client
            assert runtime.start_monitoring()
            runtime.peer_by_target[TARGET] = PEER
            read_env = multi_runtime.read_env_values
            monkeypatch.setattr(multi_runtime, "read_env_values", lambda path: dict(
                read_env(path), media_concurrency=str(limit),
            ))

        def resize(n):
            nonlocal limit
            limit = n
            app._monitor_live_concurrency = n
            slots.configure(make_plan([(owner, n, rows)], extras={owner: 0}))
            if secondary and getattr(runtime, "_monitor_throttle", None) is not None:
                runtime._monitor_throttle.set_flow_ceiling(n, 1)

        previously_smaller = action == "raise_after_earlier_edits"
        if previously_smaller:
            live["enabled"] = False
            save_channels(rows, registry.monitor_path(owner))
        resize(1 if previously_smaller else 2)
        with closing(DownloadHistory(db)) as history:
            history.enqueue_media([PendingMedia(PEER, 2, TARGET, GROUP.title, "video", "old")])
            if secondary:
                settings = SimpleNamespace(download_dir=app.settings.download_dir, temp_download_dir=None,
                                           media_concurrency=2, media_retries=0, chunk_concurrency=1,
                                           media_speed_kib=0)
                worker = asyncio.create_task(runtime._download_loop(settings))
            else:
                worker = asyncio.create_task(app._monitor_download_dispatch(2, 0, 1))
            try:
                await asyncio.wait_for(started.wait(), 4)
                if previously_smaller:
                    # The scheduled file started under a different ceiling.
                    # Even if the worker misses all three edits between polls,
                    # the last ordinary lane vanished on the final budget cut.
                    resize(2)
                    live["enabled"] = True
                    save_channels(rows, registry.monitor_path(owner))
                    resize(2)
                resize(1)
                await asyncio.wait_for(yielded.wait(), 4)
                assert slots.base_in_use(owner) == 0
                assert not slots.available(owner, 2, file_key=(PEER, 3))
                live_slot = slots.acquire(owner, 2, PEER + 1, file_key=(PEER + 1, 4), realtime_item=live)
                assert live_slot is not None
                # The worker parked the transfer at its byte checkpoint, not as a new job.
                await eventually(lambda: not history.active_claims() or (
                    (runtime.running_count if secondary else app._monitor_active_transfers) == 0
                    and (runtime.active_count if secondary else app._monitor_total_transfers) == 1
                ))
                assert history.active_claims() and partial.read_bytes() == payload(2)[:4]
                assert not slots.file_available((PEER, 2), resuming="other")
                if action != "stop":
                    slots.release(live_slot)
                if action in ("raise", "raise_after_earlier_edits"):
                    resize(2)
                    assert slots.ordinary_capacity(owner, 2) == 1
                    if secondary:
                        assert runtime._monitor_throttle.effective_workers == 2
                    # Observe the original transfer returning from its paused
                    # checkpoint, then verify the independent disk/DB commit.
                    # Each keeps the four-second watchdog; neither trusts a
                    # parked or merely linked temporary file as completion.
                    await asyncio.wait_for(resumed.wait(), 4)
                    await asyncio.wait_for(published.wait(), 4)
                    assert history.contains(PEER, 2)
                elif action == "cancel":
                    if secondary:
                        runtime.cancel_transfers()
                        await eventually(lambda: not history.active_claims())
                    else:
                        worker.cancel()
                else:
                    # A normal stop promises to finish started files. Wait behind
                    # a real occupied base permit; let only the already-held key drain.
                    attempted = asyncio.Event()
                    resume_for_stop = slots.resume_for_stop

                    def observe_stop(*args):
                        permit = resume_for_stop(*args)
                        if permit is None:
                            attempted.set()
                        return permit

                    monkeypatch.setattr(slots, "resume_for_stop", observe_stop)
                    if secondary:
                        runtime.stop_monitoring()
                    else:
                        app._monitor_download_stop.set()
                    try:
                        await asyncio.wait_for(attempted.wait(), 4)
                        assert not history.contains(PEER, 2)
                        assert slots.base_in_use(owner) == 1
                    finally:
                        slots.release(live_slot)
                    await eventually(lambda: history.contains(PEER, 2))
                if action != "cancel":
                    files = [p for p in app.settings.download_dir.rglob("*.mp4") if CACHE_DIR not in p.parts]
                    assert [p.read_bytes() for p in files] == [payload(2)]
                assert client.downloads == [2]
            finally:
                pausing.set()
                if secondary:
                    runtime.stop()
                else:
                    app._monitor_download_stop.set()
                # Only the explicitly cancelled primary dispatcher may finish via cancellation.
                if action == "cancel" and not secondary:
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(worker, 4)
                else:
                    await asyncio.wait_for(worker, 4)
            assert not history.active_claims()
            assert slots.file_available((PEER, 2))
            if action == "cancel":
                assert not history.contains(PEER, 2)
                assert [j.message_id for j in history.pending_for_peer(PEER, account_id=owner)] == [2]

    asyncio.run(run())


def test_stop_drain_is_only_for_its_original_account_and_file():
    from tgdl.slots import SlotCoordinator

    slots = SlotCoordinator()
    live = dict(target="@live", peer_id=100, mode="realtime", enabled=True)
    old = (200, 2)
    slots.configure(make_plan([("a", 2, [live]), ("b", 1, [])]))
    running = slots.acquire("a", 2, file_key=old, scheduled_monitor=True)
    assert running is not None
    slots.configure(make_plan([("a", 1, [live]), ("b", 1, [])]))
    assert slots.suspend_scheduled(running)
    assert slots.resume_for_stop("b", 8, old) is None
    assert slots.resume_for_stop("a", 8, (200, 3)) is None

    # A mode change or new live owner for the actual file is not a resize.
    other_live = dict(live, target="@new-owner", peer_id=old[0])
    slots.configure(make_plan([("a", 1, [live]), ("b", 1, [other_live])]))
    assert slots.resume_for_stop("a", 8, old) is None
    slots.configure(make_plan([("a", 1, [live]), ("b", 1, [])]))
    restored = slots.resume_for_stop("a", 8, old)
    assert restored is not None and slots.base_in_use("a") == 1
    assert slots.resume_for_stop("a", 8, old) is None
    slots.release(restored)



def test_why_the_last_ordinary_lane_disappeared_survives_unrelated_edits():
    from tgdl.slots import SlotCoordinator

    slots = SlotCoordinator()
    rows = [dict(target="@r1", peer_id=100, mode="realtime", enabled=True),
            dict(target="@r2", peer_id=101, mode="realtime", enabled=True)]

    def edit(limit, reservations, other_limit=1):
        slots.configure(make_plan([("a", limit, rows[:reservations]), ("b", other_limit, [])]))

    # A cap cut which leaves capacity, followed by adding a reservation, is
    # a real lane removal regardless of how long the file has been running.
    edit(3, 0)
    edit(1, 0)
    edit(1, 1)
    assert slots.scheduled_lane_removed("a", 3)
    edit(1, 1, other_limit=2)
    assert slots.scheduled_lane_removed("a", 3)
    # A later reduction *to* zero allows parking across unrelated plan rebuilds.
    edit(2, 1)
    edit(1, 1)
    edit(1, 1, other_limit=4)
    assert not slots.scheduled_lane_removed("a", 3)
    edit(2, 2)
    assert slots.scheduled_lane_removed("a", 3)
