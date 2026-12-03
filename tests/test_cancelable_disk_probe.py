"""Only the coroutine that owns a lease can turn a slow disk probe into a write."""

import asyncio
import sqlite3
import sys
import threading
from contextlib import closing
from pathlib import PureWindowsPath
from subprocess import run
from types import SimpleNamespace

import pytest

from tgdl import downloader, gui
from tgdl.history import DownloadHistory, PendingMedia
from tests.test_throttle_workers import setup_workers, LIVE_JOB
from tests.test_download_lease_fence import (
    work,
    FakeClient,
    PEER,
    MESSAGE,
    BASE,
    PAYLOAD,
)


def test_old_file_revalidation_leaves_other_channels_writable_and_is_cancellable(
    work, monkeypatch
):
    history, other, folder, clock, token, db = work
    existing = folder / f"{BASE}.mp4"
    existing.write_bytes(PAYLOAD)
    actual = downloader._regular_media_size
    entered, unblock, returned = threading.Event(), threading.Event(), threading.Event()
    calls = 0

    def slow(path):
        nonlocal calls
        if path == existing:
            calls += 1
            if calls == 2:
                entered.set()
                try:
                    assert unblock.wait(5)
                    return actual(path)
                finally:
                    returned.set()
        return actual(path)

    monkeypatch.setattr(downloader, "_regular_media_size", slow)
    remote = PendingMedia(199, 1, "@other", "other", "photo", "1")
    other.start_realtime("b", 199, "epoch", 0)
    client = FakeClient()
    msg = SimpleNamespace(
        id=MESSAGE,
        media=SimpleNamespace(
            document=SimpleNamespace(size=len(PAYLOAD), mime_type="video/mp4"),
        ),
    )

    async def task_body():
        try:
            await downloader._download_with_retry(
                client,
                msg,
                folder,
                BASE,
                downloader.DownloadStats(),
                skip_existing=True,
                retries=0,
                history=history,
                peer_id=PEER,
                account_id="A",
                claim_token=token,
            )
        finally:
            history.release_claim("A", PEER, MESSAGE, token=token)

    async def scenario():
        task = asyncio.create_task(task_body())
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            assert other.commit_realtime("b", 199, "epoch", 1, [remote]) == (1, 1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 1)
            assert not returned.is_set() and not other.has_live_claim(PEER, MESSAGE)
            assert client.calls == 0
        finally:
            unblock.set()
            if not task.done():
                await asyncio.gather(task, return_exceptions=True)
        assert await asyncio.to_thread(returned.wait, 3)
        assert not other.contains(PEER, MESSAGE)
        assert existing.read_bytes() == PAYLOAD

    asyncio.run(scenario())


def test_cancel_and_close_releases_real_dispatch_worker_during_local_probe(
    tmp_path, monkeypatch
):
    app, owner, path, env, launch, stop, mod = setup_workers(
        "default",
        tmp_path,
        monkeypatch,
        include_live=True,
    )
    item = app._monitored[-1]
    item["realtime_epoch"] = "epoch"
    from tgdl.slots import make_plan

    owner._slots.configure(make_plan([("default", 2, [item])]))
    peer, mid = LIVE_JOB.peer_id, LIVE_JOB.message_id
    stage, final = tmp_path / "stage", tmp_path / "done.mp4"
    stage.write_bytes(b"video")
    with closing(DownloadHistory(path)) as h:
        h.start_realtime("default", peer, "epoch", mid - 1)
        h.commit_realtime("default", peer, "epoch", mid, [LIVE_JOB])

        def interrupted(src, dst):
            downloader._publish_noclobber(src, dst)
            raise sqlite3.OperationalError("interruption")

        with pytest.raises(sqlite3.OperationalError):
            h.publish_realtime_media(
                LIVE_JOB,
                "default",
                "epoch",
                "videos",
                5,
                stage,
                lambda: final,
                interrupted,
            )

    monkeypatch.setattr(DownloadHistory, "publication_intents", lambda self: [])
    original = DownloadHistory._file_identity
    entered, release, finished = threading.Event(), threading.Event(), threading.Event()

    def slow(candidate):
        if candidate == final:
            entered.set()
            try:
                assert release.wait(5)
            finally:
                finished.set()
        return original(candidate)

    monkeypatch.setattr(DownloadHistory, "_file_identity", staticmethod(slow))

    async def scenario():
        running = asyncio.get_running_loop()
        closed = asyncio.Event()
        destroyed = []

        class Root:
            def state(self):
                return "zoomed"

            def after(self, _delay, callback):
                running.call_soon(callback)

            def destroy(self):
                destroyed.append(True)
                closed.set()

        app.root = Root()
        app.loop = SimpleNamespace(
            submit=lambda coro: asyncio.create_task(coro), stop=lambda: None
        )
        app._telethon_diag_uninstall = lambda: None
        app._stdout, app._stderr = sys.stdout, sys.stderr
        app._closing = False
        app._monitor_active = False
        app._stop_download = threading.Event()
        app._monitor_scan_future = None
        app._download_task = None
        app.client.disconnect = lambda: asyncio.sleep(0)
        app._log = lambda *args: None
        app.messagebox = SimpleNamespace(askyesnocancel=lambda *args: False)
        task = launch()
        app._monitor_download_future = task
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            app._monitor_total_transfers = 1
            app._on_close()
            await asyncio.wait_for(closed.wait(), 2)
            assert not finished.is_set() and destroyed == [True]
            with closing(DownloadHistory(path)) as history:
                assert not history.has_live_claim(peer, mid)
                assert not history.contains(peer, mid)
            assert owner._slots.base_in_use("default") == 0
        finally:
            release.set()
            stop()
            await asyncio.gather(task, return_exceptions=True)
        assert await asyncio.to_thread(finished.wait, 3)

    asyncio.run(scenario())


def test_canceled_probe_does_not_keep_python_process_alive():
    script = """
import asyncio, threading
from tgdl.disk_probe import read_disk

async def main():
    disc = threading.Event()
    forever = threading.Event()
    def stalled():
        disc.set()
        forever.wait()
    task = asyncio.create_task(read_disk(stalled, path="probe"))
    while not disc.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    print('exiting')

asyncio.run(main())
"""
    result = run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )
    assert "exiting" in result.stdout


def test_cancel_restart_on_stalled_mount_does_not_starve_healthy_volume():
    from tgdl.disk_probe import read_disk

    entered, release = threading.Event(), threading.Event()
    calls = []
    broken = PureWindowsPath("E:/stalled/old")
    second = PureWindowsPath("E:/stalled/next")
    healthy = PureWindowsPath("F:/healthy/new")

    def slow(path):
        calls.append(path)
        if len(calls) == 2:
            entered.set()
        assert release.wait(5)
        return "done"

    async def scenario():
        pending = [
            asyncio.create_task(read_disk(slow, path)) for path in (broken, second)
        ]
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for _ in range(5):
                task = asyncio.create_task(read_disk(slow, broken))
                await asyncio.sleep(0)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            result = await asyncio.wait_for(read_disk(lambda path: path, healthy), 1)
            assert result == healthy
            assert sorted(calls) == sorted([broken, second])
        finally:
            release.set()

    asyncio.run(scenario())


def test_late_publication_recovery_does_not_block_async_download_loop(
    work, monkeypatch
):
    import time

    history, other, folder, clock, token, db = work
    old = folder / "old.mp4"
    old.write_bytes(PAYLOAD)
    identity = history._file_identity(old)
    stalled, release = threading.Event(), threading.Event()
    checked = asyncio.Event()
    actual = history._verify_local_intent

    def verify(intent):
        if intent[1] == str(old):
            stalled.set()
            assert release.wait(5)
        return actual(intent)

    monkeypatch.setattr(history, "_verify_local_intent", verify)

    def remember_old_completion():
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute(
                "INSERT INTO realtime_publication VALUES (?,?,?,?,?,?,?)",
                (PEER, MESSAGE, "old", "B", "videos", str(old), identity),
            )

    msg = SimpleNamespace(
        id=MESSAGE,
        media=SimpleNamespace(
            document=SimpleNamespace(size=len(PAYLOAD), mime_type="video/mp4"),
        ),
    )

    async def scenario():
        task = asyncio.create_task(
            downloader._download_with_retry(
                FakeClient(remember_old_completion),
                msg,
                folder,
                BASE,
                downloader.DownloadStats(),
                skip_existing=True,
                retries=0,
                history=history,
                peer_id=PEER,
                account_id="A",
                claim_token=token,
            )
        )
        try:
            start = time.monotonic()
            assert await asyncio.wait_for(asyncio.to_thread(stalled.wait, 1), 2)
            asyncio.get_running_loop().call_soon(checked.set)
            await asyncio.wait_for(checked.wait(), 1)
            assert time.monotonic() - start < 4 and not task.done()
        finally:
            release.set()
            assert await asyncio.wait_for(task, 3) is None
        assert other.contains(PEER, MESSAGE)

    asyncio.run(scenario())
