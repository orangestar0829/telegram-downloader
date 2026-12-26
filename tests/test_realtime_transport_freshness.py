"""The 30-second push window selects work; it is not a transfer lease."""
import asyncio
import time
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace

import pytest

from tests.test_realtime_cursor_replay import worker
from tests.test_realtime_lifecycle import (
    ACCOUNT, PEER, OfflineTelegram, eventually, fresh_admission, payload, post, published_photos,
)
from tests.test_realtime_push_dispatch import LIVE, dispatch
from tests.test_realtime_reconnect_dispatch import (
    coordinator, deliver, queue_from_other_account, reconnect,
)
from tgdl import downloader, realtime, realtime_runtime
from tgdl.history import DownloadHistory
from tgdl.realtime_burst import RealtimeBurst
from tgdl.slots import make_plan


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("claimed", [False, True], ids=["fast", "claimed"])
@pytest.mark.parametrize("reconnected", [False, True], ids=["slow-stage", "reconnect"])
def test_selected_push_at_first_media_request(tmp_path, monkeypatch, owner, claimed, reconnected):
    async def run(history):
        # Advance only the push clock. Real SQLite lease times and asyncio deadlines stay intact.
        now = 100.0
        clock = SimpleNamespace(monotonic=lambda: now, time=time.time)
        monkeypatch.setattr(realtime, "time", clock)
        monkeypatch.setattr(realtime_runtime, "time", clock)
        staged, release = asyncio.Event(), asyncio.Event()
        staging = downloader._owned_staging

        @asynccontextmanager
        async def delayed_staging(*args, **kwargs):
            async with staging(*args, **kwargs) as directory:
                staged.set()
                await release.wait()
                yield directory

        monkeypatch.setattr(downloader, "_owned_staging", delayed_staging)
        original, replacement = post(5), post(5)
        requests = []

        class Client(OfflineTelegram):
            async def get_messages(self, entity, *, ids):
                # An existing SQLite claim can pick up its own push during an empty lookup.
                if claimed and not self.lookups:
                    await deliver(self, original)
                return await super().get_messages(entity, ids=ids)

            async def download_media(self, message, **kwargs):
                requests.append((message, bool(history.active_claims())))
                return await super().download_media(message, **kwargs)

        client = Client({})
        async with worker(tmp_path, monkeypatch, history, client, owner, coordinator(owner)) as ready:
            await eventually(lambda: PEER in ready)
            try:
                with fresh_admission(monkeypatch, ready, 5, enabled=not claimed):
                    if claimed:
                        queue_from_other_account(history)
                        ready.queued.set()
                    else:
                        await deliver(client, original)
                    await asyncio.wait_for(staged.wait(), 4)
                    await eventually(lambda: history.realtime_cursor(owner, PEER, "live") == 5)
                assert not requests and history.pending_count() == 1
                assert bool(history.active_claims()) is claimed
                if reconnected:
                    # Still well inside the window: generation alone must reject the old push.
                    reconnect(client)
                    await eventually(lambda: PEER in ready)
                    await deliver(client, replacement)
                else:
                    now += 31
            finally:
                release.set()
            expected_reads = [5] if claimed else []
            await eventually(lambda: history.contains(PEER, 5) or client.lookups != expected_reads)
            assert client.lookups == expected_reads, "An extra lookup loses the only readable copy"
            assert client.downloads == [5]
            (message, under_claim), = requests
            assert message is (replacement if reconnected else original)
            assert under_claim is (claimed or reconnected)
            assert not history.active_claims() and not history.pending_count()
            assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]

    with closing(DownloadHistory(tmp_path / "tgdl_download_history.sqlite3")) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("age", [30, 31])
def test_fast_path_still_checks_age_before_selection(monkeypatch, age):
    now = 100.0
    monkeypatch.setattr(realtime_runtime, "time", SimpleNamespace(monotonic=lambda: now))
    ready, slots = dispatch(5), coordinator(ACCOUNT)
    push = ready.fresh[PEER, 5]
    now += age
    started = realtime_runtime.start_fresh(ready, slots, ACCOUNT, 1, {})
    if age > 30:
        assert started is None
    else:
        assert started is not None
        assert started[2].message is push.message and started[2].received == push.received
        assert (PEER, 5) not in ready.fresh
        slots.release(started[1])


def test_push_expiring_while_reserving_a_borrowed_slot_returns_the_permit(monkeypatch):
    now = 100.0
    monkeypatch.setattr(realtime_runtime, "time", SimpleNamespace(monotonic=lambda: now))
    ready, slots, burst = dispatch(5), coordinator(ACCOUNT), RealtimeBurst()
    slots.configure(make_plan([(ACCOUNT, 2, [LIVE])], extras={ACCOUNT: 0}))
    busy = slots.acquire(ACCOUNT, 2, PEER, file_key=(PEER, 4), realtime_item=LIVE)
    assert busy is not None
    acquire = slots.acquire

    def delayed_acquire(*args, **kwargs):
        nonlocal now
        if kwargs.get("borrow"):
            now += 31
        return acquire(*args, **kwargs)

    monkeypatch.setattr(slots, "acquire", delayed_acquire)
    try:
        assert realtime_runtime.start_fresh(ready, slots, ACCOUNT, 2, {}, burst) is None
        assert now > 130 and not burst.borrowed
        assert slots.file_available((PEER, 5)) and slots.available(ACCOUNT, 2)
    finally:
        slots.release(busy)


@pytest.mark.parametrize("borrow", [False, True], ids=["base", "borrow"])
def test_failed_push_revalidation_returns_the_unassigned_slot(monkeypatch, borrow):
    ready, slots, burst = dispatch(5), coordinator(ACCOUNT), RealtimeBurst()
    workers = 2 if borrow else 1
    slots.configure(make_plan([(ACCOUNT, workers, [LIVE])], extras={ACCOUNT: 0}))
    busy = None
    if borrow:
        busy = slots.acquire(ACCOUNT, workers, PEER, file_key=(PEER, 4), realtime_item=LIVE)
        assert busy is not None
    key = PEER, 5
    original = ready.fresh[key]
    failure = RuntimeError("subscription check failed")

    def fail_after_reservation(*_):
        if not slots.file_available(key):
            raise failure
        return True

    try:
        with monkeypatch.context() as patch:
            patch.setattr(ready.service, "valid_push", fail_after_reservation)
            with pytest.raises(RuntimeError) as exc:
                realtime_runtime.start_fresh(ready, slots, ACCOUNT, workers, {}, burst)
            assert exc.value is failure
        assert not burst.borrowed and slots.file_available(key)
        assert slots.base_in_use(ACCOUNT) == int(borrow)
        assert ready.current_push(key) is original
        # The same unconsumed message must still be schedulable.
        started = realtime_runtime.start_fresh(ready, slots, ACCOUNT, workers, {}, burst)
        assert started is not None and started[0] == key
        slots.release(started[1])
    finally:
        slots.release(busy)
