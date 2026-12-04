"""Local stop signalling, GUI dispatch and tdln reaping regression."""
import asyncio
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgdl import gui
from tgdl.file_controls import MonitorFileTasks
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.slots import SlotCoordinator


def test_hold_stops_exact_file_for_both_accounts_and_blocks_resume_until_reaped():
    async def scenario():
        tasks = MonitorFileTasks()
        key, other = (7, 19), (7, 20)
        started = [asyncio.Event() for _ in range(3)]
        cleaning = [asyncio.Event() for _ in range(2)]
        release = asyncio.Event()

        async def child(i):
            started[i].set()
            try:
                await asyncio.Future()
            finally:
                if i < 2:
                    cleaning[i].set()
                    await release.wait()

        running = [asyncio.create_task(child(i)) for i in range(3)]
        tasks.track(key, "default", running[0])
        tasks.track(key, "B", running[1])
        tasks.track(other, "B", running[2])
        try:
            await asyncio.gather(*(event.wait() for event in started))
            tasks.hold(key)
            await asyncio.gather(*(event.wait() for event in cleaning))
            assert not tasks.allow_resume(key)
            assert not running[2].done()
            release.set()
            await asyncio.gather(*running[:2], return_exceptions=True)
            assert tasks.allow_resume(key)
            assert tasks.running(other, "B") and not tasks.running(key)
        finally:
            release.set()
            running[2].cancel()
            await asyncio.gather(*running, return_exceptions=True)

    asyncio.run(asyncio.wait_for(scenario(), 3))


def test_late_registration_cannot_start_after_file_hold():
    async def scenario():
        tasks = MonitorFileTasks()
        key = (7, 19)
        tasks.hold(key)

        async def child():
            pytest.fail("an already held file must not enter its coroutine")

        running = asyncio.create_task(child())
        tasks.track(key, "default", running)
        with pytest.raises(asyncio.CancelledError):
            await running
        assert tasks.allow_resume(key)

    asyncio.run(scenario())


def test_gui_continue_does_not_clear_hold_before_old_file_finishes(monkeypatch, tmp_path):
    db = tmp_path / "history.sqlite3"
    key = (42, 7)
    with closing(DownloadHistory(db)) as history:
        history.enqueue_media([PendingMedia(*key, "group", "Group", "video", "7")])
        assert history.try_claim("default", *key)

    monkeypatch.setattr(gui, "DownloadHistory", lambda **kwargs: DownloadHistory(db, **kwargs))
    async def scenario():
        started, draining, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def child():
            started.set()
            try:
                await asyncio.Future()
            finally:
                draining.set()
                await release.wait()

        child_task = asyncio.create_task(child())
        app = object.__new__(gui._App)
        app._slots = SlotCoordinator()
        app._slots.file_tasks.track(key, "default", child_task)
        app.root = None
        app.progress_tree = SimpleNamespace(
            selection=lambda: ("42:7:video",), exists=lambda key: False,
        )
        app._selected_view_account = lambda: "default"
        app._log_account = lambda *_args: None
        notices = []
        app.messagebox = SimpleNamespace(showinfo=lambda *args, **kw: notices.append(args))
        try:
            await started.wait()
            app._control_monitor_file("paused")
            await draining.wait()
            with closing(DownloadHistory(db)) as history:
                assert history.monitor_file_hold(*key) == "paused"
                assert history.try_claim("B", *key) is None
            app._control_monitor_file("resume")
            assert "等待旧下载进程退出" in notices[-1][1]
            release.set()
            await asyncio.gather(child_task, return_exceptions=True)
            app._control_monitor_file("resume")
            with closing(DownloadHistory(db)) as history:
                assert history.monitor_file_hold(*key) is None
                assert history.try_claim("B", *key)
        finally:
            release.set()
            if not child_task.done():
                child_task.cancel()
            await asyncio.gather(child_task, return_exceptions=True)

    asyncio.run(asyncio.wait_for(scenario(), 3))


def test_individual_tdln_cancel_retains_exact_seed_bytes_for_continue(monkeypatch, tmp_path):
    from tgdl import tdln_backend as tdln
    from tests.test_tdln_backend import DATA, USER, Client, fixture

    settings, flow, msg, job = fixture(tmp_path)
    registry = MonitorFileTasks()
    part = job.payload.with_name(job.payload.name + ".part")
    stage_started = None
    attempts = []

    async def shim(exe, args, env, **kwargs):
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER}]
        assert "--continue" in args
        dest = Path(args[args.index("-d") + 1]) / args[args.index("--template") + 1]
        assert dest == job.payload
        attempts.append(dest)
        if len(attempts) == 1:
            part.write_bytes(DATA[:10])
            stage_started.set()
            await asyncio.Future()
        assert part.read_bytes() == DATA[:10]
        dest.write_bytes(part.read_bytes() + DATA[10:])
        part.unlink()
        return True, {"completed": [{"destination": str(dest), "total_bytes": len(DATA), "resumed_bytes": 10}]}

    async def scenario():
        nonlocal stage_started
        stage_started = asyncio.Event()
        async def download():
            async with job.staging(lambda: False):
                return await job.download(Client(), msg, flow, lambda: None, lambda *_: None)
        key = (job.peer, job.mid)
        first = asyncio.create_task(download())
        registry.track(key, "default", first)
        try:
            await stage_started.wait()
            registry.hold(key)
            with pytest.raises(asyncio.CancelledError):
                await first
            assert registry.allow_resume(key)
            assert part.read_bytes() == DATA[:10]
            assert await download() == (job.payload, 10)
            assert job.payload.read_bytes() == DATA and attempts == [job.payload, job.payload]
        finally:
            if not first.done():
                first.cancel()
            await asyncio.gather(first, return_exceptions=True)

    monkeypatch.setattr(tdln, "_run", shim)
    asyncio.run(asyncio.wait_for(scenario(), 4))
