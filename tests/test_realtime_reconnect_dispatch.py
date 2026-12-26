"""Offline regressions for account-local pushes crossing a reconnect or lookup teardown."""
import asyncio
import gc
import threading
import time
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace

import pytest
from telethon.errors import ChannelPrivateError, FloodWaitError

from tests.test_realtime_lifecycle import (
    ACCOUNT, PEER, OfflineTelegram, eventually, fresh_admission, make_app, payload, post,
    published_photos, stop_monitor,
)
from tests.test_realtime_push_dispatch import LIVE, job
from tgdl import gui, multi_runtime, realtime, realtime_runtime
from tgdl.accounts import Account, AccountRegistry
from tgdl.history import DownloadHistory
from tgdl.monitor_flow import SharedSpeedLimiter
from tgdl.realtime_runtime import RealtimeDispatch, resolve_realtime_message
from tgdl.slots import SlotCoordinator, make_plan


def reconnect(client):
    callback, = client.reconnect_handlers
    callback()


async def deliver(client, message):
    """The push is the only readable copy: history and ID lookup stay empty."""
    client.server[message.id] = message
    await client.push(message.id)
    del client.server[message.id]


def coordinator(account):
    slots = SlotCoordinator()
    slots.configure(make_plan([(account, 1, [LIVE])]))
    return slots


@asynccontextmanager
async def listening(client, history, account=ACCOUNT):
    history.start_realtime(account, PEER, "live", 4)
    ready = RealtimeDispatch()
    service = ready.service = realtime.RealtimeMonitor(
        client, history, account, log=lambda _: None, on_push=ready.push,
        write_guard=coordinator(account).realtime_write_guard,
    )
    service.update([LIVE])
    try:
        await eventually(lambda: PEER in ready)
        yield ready
    finally:
        await service.close()


def queue_from_other_account(history):
    history.start_realtime("other", PEER, "live", 4)
    history.commit_realtime("other", PEER, "live", 5, [job(5)])


class Reconnecting(OfflineTelegram):
    def __init__(self):
        super().__init__({})
        self.revalidated = asyncio.Event()

    async def get_entity(self, identity):
        if self.lookups:
            await self.revalidated.wait()
        return await super().get_entity(identity)

    async def get_messages(self, entity, *, ids):
        self.lookups.append(ids)
        reconnect(self)
        await deliver(self, post(ids))
        return None  # Old request finishes while the replacement channel is unverified.


def test_gui_releases_stale_empty_lookup_then_publishes_deferred_push(tmp_path, monkeypatch):
    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))

    async def run(history):
        history.start_realtime(ACCOUNT, PEER, "live", 4)
        queue_from_other_account(history)
        client = Reconnecting()
        app = make_app(tmp_path, client, [LIVE])
        ready = app._realtime_ready
        worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            await eventually(lambda: client.lookups and not history.active_claims())
            assert PEER not in ready and not client.downloads
            assert history.pending_for_peer(PEER, account_id=ACCOUNT, realtime=True) == [job(5)]
            with fresh_admission(monkeypatch, ready, 5):
                client.revalidated.set()
                await eventually(lambda: history.contains(PEER, 5))
            assert client.lookups == client.downloads == [5]
            assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]
            assert history.pending_count() == 0
        finally:
            client.revalidated.set()
            await stop_monitor(app, worker)

    with closing(DownloadHistory(db)) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("interrupted", [True, False])
def test_secondary_only_backs_off_a_current_empty_reply(tmp_path, interrupted):
    async def run(history):
        client = Reconnecting() if interrupted else OfflineTelegram({})
        owner = "secondary"
        runtime = multi_runtime.AccountMonitorRuntime(
            Account(owner, owner), AccountRegistry(tmp_path), ask=None,
            on_log=lambda *_: None, on_saved=lambda *_: None, on_progress=lambda *_: None,
            slots=coordinator(owner),
        )
        runtime.client = client
        async with listening(client, history, owner) as ready:
            runtime._realtime_ready = ready
            queue_from_other_account(history)
            token = history.try_claim(owner, PEER, 5)
            assert token is not None
            await asyncio.wait_for(runtime._transfer(
                history, LIVE, job(5), None, SharedSpeedLimiter(), 0, 1, token,
            ), 3)
            assert not history.active_claims() and not history.contains(PEER, 5)
            assert history.pending_for_peer(PEER, account_id=ACCOUNT) == [job(5)]
            if interrupted:
                assert history.pending_for_peer(PEER, account_id=owner) == [job(5)]
            else:
                now = time.time()
                assert not history.pending_for_peer(PEER, account_id=owner, now=now + 3500)
                assert history.pending_for_peer(PEER, account_id=owner, now=now + 3700) == [job(5)]

    with closing(DownloadHistory(tmp_path / "secondary.db")) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("committed", [False, True])
def test_redelivered_same_id_is_not_suppressed_by_old_generation(tmp_path, committed):
    async def run(history):
        client = OfflineTelegram({})
        async with listening(client, history) as ready:
            # Leave a hole at 5 so even a committed 6 has not passed the cursor.
            key = PEER, 6
            await deliver(client, post(6))
            old = ready.fresh.pop(key)
            if committed:
                await asyncio.wait_for(old.durable.wait(), 3)
            reconnect(client)
            replacement = post(6)
            await deliver(client, replacement)
            await deliver(client, replacement)
            assert not ready.candidates()
            await eventually(lambda: PEER in ready)
            pushes = ready.candidates()
            assert len(pushes) == 1 and pushes[0].message is replacement
            assert not ready.valid(old)
            await asyncio.wait_for(old.durable.wait(), 3)
            await asyncio.wait_for(pushes[0].durable.wait(), 3)
            ready.fresh.pop(key)
            await deliver(client, replacement)  # Duplicate in the same generation.
            assert not ready.candidates()
            assert history.realtime_cursor(ACCOUNT, PEER, "live") == 4
            assert history.pending_count() == 1

    with closing(DownloadHistory(tmp_path / "redelivery.db")) as history:
        asyncio.run(run(history))


def test_revalidation_before_old_writer_returns_restarts_flush(tmp_path, monkeypatch):
    async def run(history):
        loop = asyncio.get_running_loop()
        entered, release = asyncio.Event(), threading.Event()
        commit = history.commit_realtime

        def held_commit(*args, **kwargs):
            # Block before entering SQLite, not inside a DB or coordinator lock.
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(8)
            return commit(*args, **kwargs)

        monkeypatch.setattr(history, "commit_realtime", held_commit)
        client = OfflineTelegram({})
        async with listening(client, history) as ready:
            try:
                await deliver(client, post(5))
                first = ready.fresh.pop((PEER, 5))
                await asyncio.wait_for(entered.wait(), 3)
                reconnect(client)
                await deliver(client, post(6))
                await eventually(lambda: PEER in ready)
                second = ready.current_push((PEER, 6))
                assert second is not None and not second.durable.is_set()
            finally:
                release.set()  # The old write must fail its generation guard.
            await eventually(lambda: first.durable.is_set() and second.durable.is_set())
            assert history.realtime_cursor(ACCOUNT, PEER, "live") == 6
            assert [p.message_id for p in history.pending_for_peer(
                PEER, account_id=ACCOUNT, realtime=True,
            )] == [5, 6]

    with closing(DownloadHistory(tmp_path / "blocked.db")) as history:
        asyncio.run(run(history))


def test_deferred_push_expires_without_losing_durable_work(tmp_path, monkeypatch):
    async def run(history):
        client = OfflineTelegram({})
        async with listening(client, history) as ready:
            reconnect(client)
            await deliver(client, post(5))
            future = time.monotonic() + realtime.FRESH_PUSH_SECONDS + 1
            monkeypatch.setattr(realtime, "time", SimpleNamespace(monotonic=lambda: future))
            await eventually(lambda: PEER in ready and history.realtime_cursor(ACCOUNT, PEER, "live") == 5)
            assert not ready.candidates()
            assert [item.message_id for item in history.pending_for_peer(
                PEER, account_id=ACCOUNT, realtime=True,
            )] == [5]

    with closing(DownloadHistory(tmp_path / "expiry.db")) as history:
        asyncio.run(run(history))


def test_cancelled_lookup_cleanup_cannot_return_a_now_stale_push(tmp_path):
    async def run(history):
        class Client(OfflineTelegram):
            async def get_messages(self, entity, *, ids):
                await deliver(self, post(ids))
                try:
                    await asyncio.Future()
                finally:
                    reconnect(self)

        client = Client({})
        async with listening(client, history) as ready:
            try:
                await asyncio.wait_for(resolve_realtime_message(
                    client, LIVE, job(5), ready, coordinator(ACCOUNT), ACCOUNT,
                ), 3)
            except realtime_runtime.RealtimeLookupInvalidated:
                pass
            else:
                pytest.fail("A push invalidated while draining the request escaped the resolver")
            assert not ready.lookups

    with closing(DownloadHistory(tmp_path / "teardown.db")) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("action", ["normal", "reconnect", "cancel"])
@pytest.mark.parametrize("error", [ChannelPrivateError, FloodWaitError])
def test_completed_rpc_error_wins_or_is_retrieved_on_owner_cancel(tmp_path, error, action):
    unhandled = []

    async def run(history):
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _, ctx: unhandled.append(ctx["message"]))

        class Client(OfflineTelegram):
            async def get_messages(self, entity, *, ids):
                await deliver(self, post(ids))
                if action == "cancel":
                    owner.cancel()
                elif action == "reconnect":
                    reconnect(self)
                raise error(request=None)

        client = Client({})
        async with listening(client, history) as ready:
            owner = asyncio.create_task(resolve_realtime_message(
                client, LIVE, job(5), ready, coordinator(ACCOUNT), ACCOUNT,
            ))
            with pytest.raises(asyncio.CancelledError if action == "cancel" else error):
                await owner
            assert not ready.lookups

    with closing(DownloadHistory(tmp_path / "errors.db")) as history:
        asyncio.run(run(history))
    gc.collect()  # Collect exception/traceback cycles while the handler still records warnings.
    assert not unhandled
