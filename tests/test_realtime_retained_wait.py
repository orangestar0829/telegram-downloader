"""A cached GetFile wait is a transport gate, not loss of a queued media hint."""
import asyncio
import sqlite3
import time
from types import SimpleNamespace

import pytest
from telethon import types
from telethon.errors import FloodPremiumWaitError
from telethon.sessions import MemorySession
from telethon.tl.functions.messages import GetHistoryRequest
from telethon.tl.functions.upload import GetFileRequest

from tests.test_realtime_lifecycle import ACCOUNT, PEER, eventually, payload, published_photos
from tests.test_realtime_push_dispatch import LIVE, job
from tests.test_realtime_reconnect_dispatch import coordinator, listening
from tests.test_realtime_retained_push import (
    Transport, age, block_folder_preparation, failures, history, lookup_with_claim,
    media, queued, reference, waiting_worker,
)
from tgdl import realtime_runtime as runtime
from tgdl.client import DiagnosticTelegramClient
from tgdl.history import DownloadHistory
from tgdl.monitor_rpc import monitor_media_requests
from tgdl.realtime_burst import realtime_candidates
from tgdl.slots import SlotCoordinator, make_plan


GET_FILE = GetFileRequest.CONSTRUCTOR_ID
KEY = PEER, 5


@pytest.fixture
def tick(age, monkeypatch):
    # Advance the dispatcher's wall clock and monotonic push age together.
    # SQLite leases, worker/asyncio deadlines and Telethon use their own clocks.
    offset = time.time() - runtime.time.monotonic()
    monkeypatch.setattr(runtime.time, "time", lambda: offset + runtime.time.monotonic())
    return age


def waiting(client, seconds=3):
    client._flood_waited_requests[GET_FILE] = runtime.time.time() + seconds


def test_expired_getfile_entry_is_not_a_wait_for_a_retained_push(history, age):
    async def run():
        telegram = DiagnosticTelegramClient(MemorySession(), 1, "offline")
        requests = []

        def send(request, **kwargs):
            requests.append(request)
            future = asyncio.get_running_loop().create_future()
            if len(requests) == 1:
                future.set_exception(FloodPremiumWaitError(request=request, capture=1))
            else:
                future.set_result(types.upload.File(types.storage.FileJpeg(), 0, payload(1)))
            return future

        # Real Telethon retry logic; only the sender is synthetic. No connection.
        request = GetFileRequest(types.InputPhotoFileLocation(1, 2, b"test", "x"), 0, 4096)
        with monitor_media_requests(telegram, None):
            assert await telegram._call(SimpleNamespace(send=send), request)
        assert len(requests) == 2
        # Our own repeated send retires the entry it has fully waited out.
        assert GET_FILE not in telegram._flood_waited_requests
        # Telethon's own inline retry (any other client) can leave one behind.
        remaining = telegram._flood_waited_requests[GET_FILE] = time.time()
        await eventually(lambda: time.time() >= remaining)

        client = Transport()
        client._flood_waited_requests = telegram._flood_waited_requests
        async with listening(client, history) as ready:
            await queued(client, ready)
            age(31)
            token = history.try_claim(ACCOUNT, *KEY)
            assert token
            _, message = await lookup_with_claim(client, history, ready, token)
            assert not client.lookups and reference(message) == b"push"
            assert client._flood_waited_requests[GET_FILE] == remaining
            assert history.release_claim(ACCOUNT, *KEY, token=token)

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("phase", [
    "arrival", "still-waiting", "stale", "unrelated", "scheduled", "proof", "proof-busy", "staging", "after-lease",
])
def test_short_getfile_wait_never_turns_an_eligible_push_into_an_empty_lookup(
    tmp_path, monkeypatch, history, tick, owner, phase,
):
    async def run():
        client = Transport()
        injected = asyncio.Event()
        parked = asyncio.Event()
        wire = asyncio.Event()
        if phase == "staging":
            entered, resume = block_folder_preparation(monkeypatch, owner)
        if phase in {"proof", "proof-busy"}:
            read = runtime.read_ledger

            async def inject_after_read(operation, *args, **kwargs):
                value = await read(operation, *args, **kwargs)
                if operation is DownloadHistory.retained_realtime_claim and not injected.is_set():
                    assert value is True
                    waiting(client)
                    injected.set()
                    if phase == "proof-busy":
                        raise sqlite3.OperationalError("database is locked")
                return value

            monkeypatch.setattr(runtime, "read_ledger", inject_after_read)
        if phase == "after-lease":
            begin = DownloadHistory.begin_media_transfer

            def inject_after_lease(*args, **kwargs):
                allowed = begin(*args, **kwargs)
                if allowed and not injected.is_set():
                    waiting(client)
                    injected.set()
                return allowed

            monkeypatch.setattr(DownloadHistory, "begin_media_transfer", inject_after_lease)

        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, slots):
            if phase in {"arrival", "still-waiting"}:
                waiting(client, 34 if phase == "still-waiting" else 3)
            await queued(client, ready)
            received = ready.fresh[KEY].received
            tick(31)
            if phase == "arrival":
                # Cleared before selection, but present when first received.
                del client._flood_waited_requests[GET_FILE]
            elif phase == "stale":
                waiting(client, -1)
            elif phase == "unrelated":
                client._flood_waited_requests[GetHistoryRequest.CONSTRUCTOR_ID] = runtime.time.time() + 15
            elif phase in {"scheduled", "still-waiting"}:
                if phase == "scheduled":
                    waiting(client)
                injected.set()
            original_wait = ready.wait

            async def observe_idle(delay):
                if injected.is_set() and slots.file_available(KEY) and not history.active_claims():
                    parked.set()
                await original_wait(delay)

            monkeypatch.setattr(ready, "wait", observe_idle)
            client.on_wire = wire.set
            try:
                release()
                if phase == "staging":
                    await asyncio.wait_for(entered.wait(), 8)
                    waiting(client)
                    injected.set()
                    resume.set()
                if phase not in {"arrival", "stale", "unrelated"}:
                    await eventually(lambda: parked.is_set() or client.lookups or wire.is_set(), seconds=8)
                    assert injected.is_set() and parked.is_set()
                    assert not client.lookups and not wire.is_set()
                    assert ready.fresh[KEY].received == received
                    assert history.pending_count() == 1 and not history.active_claims()
                    assert slots.available(owner, 1, PEER, file_key=KEY)
                    assert failures(history, owner) == (None, None, None)
                    # The same item is not blocked for another eligible account.
                    token = history.try_claim("sibling", *KEY)
                    assert token and history.release_claim("sibling", *KEY, token=token)
                    tick(4)
                    ready.queued.set()

                await eventually(lambda: history.contains(*KEY) or client.lookups, seconds=8)
                assert not client.lookups and client.refs == [b"push"]
                assert failures(history, owner) == (None, None, None)
                assert not history.pending_count() and not history.active_claims()
                assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]
            finally:
                if phase == "staging":
                    resume.set()

    asyncio.run(run())


@pytest.mark.parametrize("borrow", [False, True])
def test_waiting_pushes_do_not_block_a_later_metadata_job_or_another_account(history, tick, borrow):
    async def run():
        client = Transport()
        async with listening(client, history) as ready:
            for mid in range(5, 25):  # More than one normal page of 16.
                await queued(client, ready, mid)
            tick(31)
            waiting(client)
            history.start_realtime("sibling", PEER, "live", 24)
            history.commit_realtime("sibling", PEER, "live", 25, [job(25)])
            slots = SlotCoordinator()
            slots.configure(make_plan([(ACCOUNT, 2, [LIVE])]))
            permit = slots.acquire(ACCOUNT, 2, PEER, file_key=(PEER, 99), realtime_item=LIVE) if borrow else None

            def candidates():
                return [j.message_id for _, j in realtime_candidates(
                    [LIVE], ready, slots, history, ACCOUNT, 2, {}, borrow=borrow,
                )]

            try:
                assert candidates() == [25]
                other = Transport()
                async with listening(other, history, "sibling") as sibling:
                    queued_ids = [j.message_id for _, j in realtime_candidates(
                        [LIVE], sibling, coordinator("sibling"), history, "sibling", 1, {},
                    )]
                    assert queued_ids[0] == 5
                tick(4)
                assert candidates()[0] == 5
            finally:
                slots.release(permit)

    asyncio.run(run())


@pytest.mark.parametrize("policy", ["past-unreadable", "alternate"])
@pytest.mark.parametrize("busy", [False, True])
def test_wait_does_not_hide_a_required_metadata_retry(history, tick, monkeypatch, policy, busy):
    async def run():
        client = Transport()
        async with listening(client, history) as ready:
            await queued(client, ready)
            tick(31)
            if policy == "past-unreadable":
                past = time.time() - 4000
                old = history.try_claim(ACCOUNT, *KEY, now=past)
                assert old and history.finish_unreadable_claim(
                    ACCOUNT, *KEY, token=old, now=past,
                ).misses == 1
            else:
                history.start_realtime("other", PEER, "live", 4)
                assert history.record_realtime_failure(
                    "other", *KEY, epoch="live", started=time.time(),
                ).alternate_window
            before = failures(history, ACCOUNT)
            waiting(client)
            read = runtime.read_ledger

            async def optional_proof(operation, *args, **kwargs):
                if busy and operation is DownloadHistory.retained_realtime_claim:
                    raise sqlite3.OperationalError("database is locked")
                return await read(operation, *args, **kwargs)

            monkeypatch.setattr(runtime, "read_ledger", optional_proof)
            assert [j.message_id for _, j in realtime_candidates(
                [LIVE], ready, coordinator(ACCOUNT), history, ACCOUNT, 1, {},
            )] == [5]
            client.server[5] = media(5, b"lookup")
            token = history.try_claim(ACCOUNT, *KEY)
            assert token
            _, message = await lookup_with_claim(client, history, ready, token)
            assert client.lookups == [5] and reference(message) == b"lookup"
            assert history.release_claim(ACCOUNT, *KEY, token=token)
            assert failures(history, ACCOUNT) == before

    asyncio.run(run())


@pytest.mark.parametrize("change", ["expired-age", "new-wire", "unknown-wait", "nan", "infinity"])
def test_wait_cannot_revive_an_ineligible_media_reference(history, tick, change):
    async def run():
        client = Transport()
        async with listening(client, history) as ready:
            await queued(client, ready)
            tick(290)
            waiting(client)
            assert not ready.candidates()
            tick(11 if change == "expired-age" else 4)
            if change == "new-wire":
                client._sender._recv_loop_handle = object()
            elif change == "unknown-wait":
                client._flood_waited_requests[GET_FILE] = None
            elif change in {"nan", "infinity"}:
                client._flood_waited_requests[GET_FILE] = float(change)
            client.server[5] = media(5, b"lookup")
            token = history.try_claim(ACCOUNT, *KEY)
            assert token
            _, message = await lookup_with_claim(client, history, ready, token)
            assert reference(message) == b"lookup" and client.lookups == [5]
            assert history.release_claim(ACCOUNT, *KEY, token=token)

    asyncio.run(run())


def test_cancelled_proof_does_not_consume_the_push_or_bypass_a_new_wait(history, tick, monkeypatch):
    async def run():
        client = Transport()
        async with listening(client, history) as ready:
            await queued(client, ready)
            tick(31)
            token = history.try_claim(ACCOUNT, *KEY)
            assert token
            entered = asyncio.Event()
            read = runtime.read_ledger

            async def hold_proof(operation, *args, **kwargs):
                value = await read(operation, *args, **kwargs)
                if operation is DownloadHistory.retained_realtime_claim:
                    entered.set()
                    await asyncio.Future()
                return value

            with monkeypatch.context() as scope:
                scope.setattr(runtime, "_QUEUED_PROOF_TIMEOUT", 10)
                scope.setattr(runtime, "read_ledger", hold_proof)
                task = asyncio.create_task(lookup_with_claim(client, history, ready, token))
                try:
                    await asyncio.wait_for(entered.wait(), 5)
                    waiting(client)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                assert task.cancelled()
            assert history.release_claim(ACCOUNT, *KEY, token=token)
            token = history.try_claim(ACCOUNT, *KEY)
            assert token
            with pytest.raises(runtime.RealtimeLookupInvalidated):
                await lookup_with_claim(client, history, ready, token)
            assert not client.lookups and failures(history, ACCOUNT) == (None, None, None)
            tick(4)
            _, message = await lookup_with_claim(client, history, ready, token)
            assert not client.lookups and reference(message) == b"push"
            assert history.release_claim(ACCOUNT, *KEY, token=token)

    asyncio.run(run())
