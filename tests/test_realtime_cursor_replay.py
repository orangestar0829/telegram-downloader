"""A durable cursor is not proof of download or a permit to replay arbitrary history."""
import asyncio
import threading
import time
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace

import pytest

from tests.test_realtime_lifecycle import (
    ACCOUNT, PEER, TARGET, OfflineTelegram, eventually, make_app, payload, post,
    published_photos, stop_monitor,
)
from tests.test_realtime_push_dispatch import LIVE, job
from tests.test_realtime_reconnect_dispatch import deliver, reconnect
from tgdl import gui, multi_runtime
from tgdl.accounts import Account, AccountRegistry
from tgdl.history import DownloadHistory
from tgdl.realtime_runtime import supervise
from tgdl.slots import SlotCoordinator, make_plan


@asynccontextmanager
async def worker(tmp_path, monkeypatch, history, client, owner, slots):
    history.start_realtime(owner, PEER, "live", 4)
    if owner == ACCOUNT:
        monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(history.path))
        app = make_app(tmp_path, client, [LIVE])
        app._slots = slots
        task = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            yield app._realtime_ready
        finally:
            await stop_monitor(app, task)
        return

    runtime = multi_runtime.AccountMonitorRuntime(
        Account(owner, owner), AccountRegistry(tmp_path), ask=None, slots=slots,
        on_log=lambda *_: None, on_saved=lambda *_: None, on_progress=lambda *_: None,
    )
    runtime.client = client
    assert runtime.start_monitoring()
    runtime.peer_by_target[TARGET] = PEER
    settings = SimpleNamespace(
        download_dir=tmp_path / "files", temp_download_dir=None, media_speed_kib=0,
        media_concurrency=1, media_retries=0, chunk_concurrency=1,
    )
    monkeypatch.setattr(runtime, "_channels", lambda: [LIVE])
    monkeypatch.setattr(multi_runtime, "read_env_values", lambda _: vars(settings))
    watcher = asyncio.create_task(supervise(
        account_id=owner, slots=slots, ready=runtime._realtime_ready, get_client=lambda: client,
        active=lambda: runtime.monitoring, finished=runtime.stop_event.is_set,
        path=history.path, log=lambda _: None,
    ))
    task = asyncio.create_task(runtime._download_loop(settings))
    try:
        yield runtime._realtime_ready
    finally:
        runtime.stop()
        runtime._realtime_ready.queued.set()
        try:
            await asyncio.wait_for(task, 4)
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)


@pytest.mark.parametrize(("owner", "timing"), [
    (ACCOUNT, "revalidating"), ("secondary", "revalidating"),
    (ACCOUNT, "verified"), ("secondary", "writer_returning"),
])
def test_reconnect_replays_committed_but_unfinished_push_only_under_claim(
    tmp_path, monkeypatch, owner, timing,
):
    async def run(history):
        observed = []

        class Client(OfflineTelegram):
            async def download_media(self, message, **kwargs):
                observed.append((message, [row[:3] for row in history.active_claims()]))
                return await super().download_media(message, **kwargs)

        slots = SlotCoordinator()
        slots.configure(make_plan([(owner, 1, [LIVE])], extras={owner: 0}))
        # Hold the only lane until the original live push has moved the cursor.
        permit = slots.acquire(owner, 1, PEER, file_key=(PEER, 99), realtime_item=LIVE)
        assert permit is not None
        client = Client({})
        async with worker(tmp_path, monkeypatch, history, client, owner, slots) as ready:
            await eventually(lambda: PEER in ready)
            release = threading.Event()
            if timing == "writer_returning":
                commit = ready.service.history.commit_realtime

                def hold_return(*args, **kwargs):
                    result = commit(*args, **kwargs)
                    assert release.wait(8)  # SQLite committed; loop-local cursor still 4.
                    return result

                monkeypatch.setattr(ready.service.history, "commit_realtime", hold_return)
            try:
                await deliver(client, post(5))
                original = ready.fresh[PEER, 5]
                await eventually(lambda: history.realtime_cursor(owner, PEER, "live") == 5)
                if timing == "writer_returning":
                    assert not original.durable.is_set()
                else:
                    await asyncio.wait_for(original.durable.wait(), 3)
                assert history.pending_count() == 1 and not client.downloads
                reconnect(client)
                if timing == "verified":
                    await eventually(lambda: PEER in ready)
                replacement = post(5)
                await deliver(client, replacement)
                await eventually(lambda: PEER in ready)
            finally:
                release.set()
            await asyncio.wait_for(original.durable.wait(), 3)
            assert not ready.candidates()
            slots.release(permit)
            ready.queued.set()
            await eventually(lambda: history.contains(PEER, 5) or client.lookups)
            assert not client.lookups, "The fresh replay must beat a guaranteed-empty reread"
            assert client.downloads == [5]
            assert observed[0][0] is replacement and observed[0][1] == [(PEER, 5, owner)]
            assert not history.active_claims() and not history.pending_count()
            assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]

    with closing(DownloadHistory(tmp_path / "tgdl_download_history.sqlite3")) as history:
        asyncio.run(run(history))


def test_cursor_replay_cannot_reopen_saved_files_history_or_account_backoff(tmp_path, monkeypatch):
    async def run(history):
        loop = asyncio.get_running_loop()
        published = asyncio.Event()
        wire = asyncio.Event()
        commit = DownloadHistory.commit_published

        def observe_commit(db, job, *args, **kwargs):
            result = commit(db, job, *args, **kwargs)
            if (job.peer_id, job.message_id) == (PEER, 7) and result[1] is not None:
                loop.call_soon_threadsafe(published.set)
            return result

        monkeypatch.setattr(DownloadHistory, "commit_published", observe_commit)

        class Client(OfflineTelegram):
            async def download_media(self, message, **kwargs):
                if message.id == 7:
                    wire.set()
                return await super().download_media(message, **kwargs)

        slots = SlotCoordinator()
        slots.configure(make_plan([(ACCOUNT, 1, [LIVE])], extras={ACCOUNT: 0}))
        permit = slots.acquire(ACCOUNT, 1, PEER, file_key=(PEER, 99), realtime_item=LIVE)
        assert permit is not None
        client = Client({})
        async with worker(tmp_path, monkeypatch, history, client, ACCOUNT, slots) as ready:
            await eventually(lambda: PEER in ready)
            await deliver(client, post(5))
            await deliver(client, post(6))
            await asyncio.wait_for(ready.fresh[PEER, 6].durable.wait(), 3)
            assert history.realtime_cursor(ACCOUNT, PEER, "live") == 6
            # The completed file has since left the local filesystem.
            assert history.mark_saved(PEER, 5, "photo", tmp_path / "moved.jpg")
            token = history.try_claim(ACCOUNT, PEER, 6)
            assert token is not None
            assert history.finish_unreadable_claim(ACCOUNT, PEER, 6, token=token).delay_seconds == 3600
            previous_context = ready.lookup_context(PEER)
            reconnect(client)
            for mid in (3, 5, 6):  # Before enrollment, already saved, real one-hour cooldown.
                await deliver(client, post(mid))
            await eventually(lambda: PEER in ready and ready.lookup_context(PEER) is not previous_context)
            assert not ready.candidates()
            assert ready.current_push((PEER, 3)) is None
            # Have the scheduler actually claim a different item, not just sit idle.
            history.start_realtime("other", PEER, "live", 6)
            history.commit_realtime("other", PEER, "live", 7, [job(7)])
            client.server[7] = post(7)
            slots.release(permit)
            ready.queued.set()
            # Wait for both the wire and the actual publication commit rather
            # than giving reconnect, scheduling and disk one polling budget.
            await asyncio.wait_for(wire.wait(), 4)
            await asyncio.wait_for(published.wait(), 4)
            assert history.contains(PEER, 7)
            assert client.downloads == client.lookups == [7]
            assert history.contains(PEER, 5) and history.pending_count() == 1
            assert not history.pending_for_peer(PEER, account_id=ACCOUNT)
            assert [p.message_id for p in history.pending_for_peer(
                PEER, account_id=ACCOUNT, now=time.time() + 3700,
            )] == [6]

    with closing(DownloadHistory(tmp_path / "tgdl_download_history.sqlite3")) as history:
        asyncio.run(run(history))
