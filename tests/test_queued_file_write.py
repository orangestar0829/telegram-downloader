"""Cancellation may discard queued media writes, but never abandon an active writer."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import threading

import pytest

from tgdl.disk_probe import finish_file_write


@pytest.mark.parametrize("claimed", [True, False], ids=["scheduled", "push"])
def test_cancel_queued_publication_does_not_link_or_record(tmp_path, monkeypatch, claimed):
    from tgdl.history import DownloadHistory, PendingMedia
    from tgdl.realtime_runtime import publish_staged

    async def run():
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        unblock = threading.Event()
        blocker = loop.run_in_executor(None, unblock.wait, 5)
        submitted = asyncio.Event()
        dispatch = loop.run_in_executor

        def track_submission(executor, func, *args):
            future = dispatch(executor, func, *args)
            # Only media publication uses the saturated default executor;
            # owner-marker setup and release have their own worker pools.
            if executor is None:
                submitted.set()
            return future

        monkeypatch.setattr(loop, "run_in_executor", track_submission)
        cache = tmp_path / "staged"
        cache.write_bytes(b"complete")
        job = PendingMedia(23, 1, "@a", "a", "photo", "photo")
        with closing(DownloadHistory(tmp_path / "ledger")) as history:
            history.start_realtime("a", 23, "epoch", 0)
            history.commit_realtime("a", 23, "epoch", 1, [job])
            token = history.try_claim("a", 23, 1) if claimed else None
            committed = []
            task = asyncio.create_task(publish_staged(
                history, job, "a", "photos", cache, 8, tmp_path, ".jpg", current=lambda: True,
                epoch=None if claimed else "epoch", claim_token=token,
                on_commit=lambda: committed.append(True),
            ))
            try:
                await asyncio.wait_for(submitted.wait(), 2)
                assert history.publication_intent(23, 1)
                task.cancel()
                done, _ = await asyncio.wait([task], timeout=0.5)
            finally:
                unblock.set()
                await blocker
                await asyncio.gather(task, return_exceptions=True)
                # Drain anything still in the one-worker pool before checking for late writes.
                await dispatch(None, lambda: None)
            assert not (tmp_path / "photo.jpg").exists()
            assert not history.contains(23, 1) and not committed
            assert history.recover_local_realtime_publications() == []
            assert done == {task} and task.cancelled()

    asyncio.run(run())


def test_queued_mandatory_cleanup_drains_despite_repeat_cancel():
    async def run():
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        unblock = threading.Event()
        blocker = loop.run_in_executor(None, unblock.wait, 5)
        events = []
        task = asyncio.create_task(finish_file_write(
            lambda: events.append("cleaned"), must_run=True,
            on_cancel=lambda: events.append("cancel"), on_result=lambda _: events.append("done"),
        ))
        try:
            await asyncio.sleep(0)
            for _ in range(2):
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done()
            assert events == ["cancel"]
        finally:
            unblock.set()
            await blocker
            await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled() and events == ["cancel", "cleaned", "done"]

    asyncio.run(run())


def test_worker_released_in_same_turn_after_cancel_cannot_write():
    # Do not yield the event loop between cancel() and the worker queue draining:
    # a guard set only when the coroutine resumes leaves this race open.
    async def run():
        with ThreadPoolExecutor(max_workers=1) as pool:
            unblock = threading.Event()
            pool.submit(unblock.wait, 5)
            events = []
            task = asyncio.create_task(finish_file_write(
                lambda: events.append("wrote"), on_result=lambda _: events.append("committed"),
                executor=pool,
            ))
            try:
                await asyncio.sleep(0)
                task.cancel()
            finally:
                unblock.set()
            pool.submit(lambda: None).result(timeout=2)
            await asyncio.gather(task, return_exceptions=True)
            assert task.cancelled() and events == []

    asyncio.run(run())
