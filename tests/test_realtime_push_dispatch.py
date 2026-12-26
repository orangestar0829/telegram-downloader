"""Push/queue collisions with the real slot coordinator and offline Telegram."""
import asyncio
import sqlite3
import time
from contextlib import closing
from types import SimpleNamespace

import pytest
from telethon.errors import FloodWaitError

from tests.stage_progress import Stage
from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER, TARGET, OfflineMediaProgress, OfflineTelegram, eventually,
    make_app, payload, post, published_photos, stop_monitor,
)
from tgdl import gui, realtime_runtime
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.realtime import RealtimeMonitor
from tgdl.realtime_burst import RealtimeBurst
from tgdl.realtime_runtime import RealtimeDispatch, resolve_realtime_message, start_fresh
from tgdl.slots import SlotCoordinator, make_plan


LIVE = dict(target=TARGET, peer_id=PEER, mode="realtime", types="photo", realtime_epoch="live")


def job(mid):
    return PendingMedia(PEER, mid, TARGET, GROUP.title, "photo", str(mid))


def dispatch(*ids):
    ready = RealtimeDispatch()
    ready.service = SimpleNamespace(ready_peers={PEER}, valid_push=lambda *_: True)
    for mid in ids:
        ready.push(LIVE, job(mid), post(mid), GROUP, 0, asyncio.Event())
    return ready


def test_two_accounts_cover_unstarted_files_before_racing():
    slots = SlotCoordinator()
    slots.configure(make_plan([(a, 1, [LIVE]) for a in ("a", "b")], extras={"a": 1, "b": 2}))
    first, second = dispatch(1, 2, 3, 4), dispatch(1, 2, 3, 4)
    assert [start_fresh(first, slots, "a", 1, {})[0] for _ in range(2)] == [(PEER, 1), (PEER, 2)]
    # Once every file has a transport, the last extra lane can still race.
    assert [start_fresh(second, slots, "b", 1, {})[0] for _ in range(3)] == [
        (PEER, 3), (PEER, 4), (PEER, 1),
    ]


def test_fresh_borrow_honors_ordinary_return_turn_and_manual_permit():
    slots = SlotCoordinator()
    slots.configure(make_plan([(ACCOUNT, 2, [LIVE])], extras={ACCOUNT: 0}))
    burst, ready = RealtimeBurst(), dispatch(1, 2)
    assert start_fresh(ready, slots, ACCOUNT, 2, {}, burst)[0] == (PEER, 1)
    manual = slots.acquire(ACCOUNT, 2, file_key=(PEER + 1, 3))
    assert manual and start_fresh(ready, slots, ACCOUNT, 2, {}, burst) is None
    slots.release(manual)
    for mid in range(3):
        burst.borrowed.add((PEER, mid))
        burst.finished((PEER, mid))
    assert burst.ordinary_turn and start_fresh(ready, slots, ACCOUNT, 2, {}, burst) is None
    burst.no_ordinary_demand()
    assert start_fresh(ready, slots, ACCOUNT, 2, {}, burst)[0] == (PEER, 2)
    assert burst.borrowed == {(PEER, 2)}


@pytest.mark.parametrize("workers", [1, 3])
def test_fifth_photo_uses_idle_or_just_released_slot_without_reread(tmp_path, monkeypatch, workers):
    path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))

    async def run(history):
        started = set()
        release = asyncio.Event()
        waiting = asyncio.Event()

        class Held(OfflineTelegram):
            async def download_media(self, message, **kwargs):
                started.add(message.id)
                if message.id <= 4:
                    await release.wait()
                return await super().download_media(message, **kwargs)

        client = Held({})
        app = make_app(tmp_path, client, [LIVE])
        app._slots.configure(make_plan([(ACCOUNT, workers, [LIVE])], extras={ACCOUNT: 3}))
        ready = app._realtime_ready
        progress = OfflineMediaProgress(monkeypatch, client, history, "live")
        tokens = {}
        releases = {mid: Stage(f"{mid}: actual slot release") for mid in range(1, 5)}
        acquire = SlotCoordinator.acquire
        release_slot = SlotCoordinator.release

        def acquired(slots, *args, **kwargs):
            token = acquire(slots, *args, **kwargs)
            if slots is app._slots and token is not None:
                with slots._lock:
                    permit = slots._active.get(token)
                if (permit is not None and permit.account == ACCOUNT
                        and permit.key is not None and permit.key[0] == PEER):
                    mid = permit.key[1]
                    if mid in releases:
                        assert mid not in tokens
                        tokens[mid] = token
            return token

        def released(slots, token):
            with slots._lock:
                permit = slots._active.get(token)
            result = release_slot(slots, token)
            if (slots is app._slots and permit is not None and permit.account == ACCOUNT
                    and permit.key is not None and permit.key[0] == PEER
                    and tokens.get(permit.key[1]) is token):
                with slots._lock:
                    assert token not in slots._active
                releases[permit.key[1]].reached()
            return result

        monkeypatch.setattr(SlotCoordinator, "acquire", acquired)
        monkeypatch.setattr(SlotCoordinator, "release", released)
        read = realtime_runtime.read_ledger

        async def read_when_unlocked(operation, *args):
            # On a slow disk another commit can outlast the push's short read
            # timeout. The durable queue then has to reread the photo by ID,
            # which test_busy_fresh_admission_defers_to_the_durable_queue covers.
            # Here every push must stay on the fast path to test its slots.
            while True:
                try:
                    return await read(operation, *args)
                except sqlite3.OperationalError as exc:
                    if (operation is not DownloadHistory.realtime_push_admission
                            or not RealtimeMonitor._sqlite_busy(exc)):
                        raise
                await asyncio.sleep(0.01)  # The stage limits still bound a stuck ledger.

        monkeypatch.setattr(realtime_runtime, "read_ledger", read_when_unlocked)

        async def prior_finished(mid, released_at):
            published = await progress.wait_saved(mid, ready_at=released_at)
            return await releases[mid].after(published)

        async def finish_previous(released_at):
            tasks = [asyncio.create_task(prior_finished(mid, released_at)) for mid in releases]
            try:
                return min(await asyncio.gather(*tasks))
            finally:
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        async def signals_only(delay):
            # Disable polling: completion itself must wake the next transfer.
            if not ready.queued.is_set() and history.realtime_cursor(ACCOUNT, PEER, "live") == 5:
                waiting.set()
            await ready.queued.wait()
            ready.queued.clear()

        monkeypatch.setattr(ready, "wait", signals_only)
        history.start_realtime(ACCOUNT, PEER, "live", 0)
        worker = asyncio.create_task(app._monitor_download_worker(workers, 0, 1))
        try:
            await eventually(lambda: PEER in ready)
            for mid in range(1, 6):
                client.server[mid] = post(mid)
                progress.track(mid)
                await client.push(mid)
                del client.server[mid]  # History can no longer supply the message.
            await eventually(lambda: started.issuperset({1, 2, 3, 4}))
            if workers == 1:
                await asyncio.wait_for(waiting.wait(), 3)
                assert 5 not in started
                with app._slots._lock:
                    held = [app._slots._active[tokens[mid]] for mid in releases]
                    assert sum(permit.extra for permit in held) == 3
                released_at = time.monotonic()
                release.set()
                # Measure the real preceding files through publication and
                # release of their exact occupied slots; no artificial wake.
                first_free = await finish_previous(released_at)
                await progress.wait_saved(5, ready_at=first_free)
            else:
                # This worker plan has an idle slot, so 5 must finish before
                # any of the four deliberately held photos is released.
                await progress.wait_saved(5)
            assert not client.lookups
            if workers != 1:
                released_at = time.monotonic()
                release.set()
                await finish_previous(released_at)
            assert all(history.contains(PEER, mid) for mid in range(1, 6))
            assert sorted(client.downloads) == [1, 2, 3, 4, 5]
            assert {p.read_bytes() for p in published_photos(tmp_path)} == {payload(i) for i in range(1, 6)}
        finally:
            release.set()
            ready.queued.set()
            await stop_monitor(app, worker)

    with closing(DownloadHistory(path)) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("reply", ["blocked", "empty", "flood"])
def test_local_push_arriving_during_shared_job_lookup(reply):
    async def run():
        slots = SlotCoordinator()
        slots.configure(make_plan([("secondary", 1, [LIVE])]))
        ready = dispatch()
        message = post(5)
        stopped = asyncio.Event()

        class Late(OfflineTelegram):
            async def get_messages(self, entity, *, ids):
                ready.push(LIVE, job(ids), message, entity, 0, asyncio.Event())
                if reply == "flood":
                    raise FloodWaitError(request=None, capture=90)
                if reply == "blocked":
                    try:
                        await asyncio.Future()
                    finally:
                        stopped.set()
                return None

        read = resolve_realtime_message(Late({}), LIVE, job(5), ready, slots, "secondary")
        if reply == "flood":
            with pytest.raises(FloodWaitError):
                await read
        else:
            assert await asyncio.wait_for(read, 2) == (GROUP, message)
            assert not ready.fresh
            assert stopped.is_set() == (reply == "blocked")
        assert not ready.lookups

    asyncio.run(run())
