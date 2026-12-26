"""One extra metadata read for a recently observed, durable real-time push."""
import asyncio
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from telethon import errors, functions, types
from telethon.client import users
from telethon.errors import ChannelPrivateError, FloodWaitError
from telethon.sessions import MemorySession

from tests.test_realtime_lifecycle import ACCOUNT, GROUP, PEER, eventually, payload, published_photos
from tests.test_realtime_reconnect_dispatch import deliver, queue_from_other_account, reconnect
from tests.test_realtime_retained_push import (
    Transport, failures, history, media, queued, waiting_worker,
)
from tgdl import history as ledger, realtime, realtime_runtime as runtime
from tgdl.client import DiagnosticTelegramClient
from tgdl.monitor import MonitorUnreadableSummary


KEY = PEER, 5
GET_FILE = functions.upload.GetFileRequest.CONSTRUCTOR_ID
GET_MESSAGE = functions.channels.GetMessagesRequest.CONSTRUCTOR_ID


@pytest.fixture
def advance(monkeypatch):
    # Freeze only receipt age and the ledger's own timestamps, not asyncio timeouts.
    # A fractional origin can make (mono + 600) - mono slightly exceed
    # 600 exactly when the integer addition crosses a binary exponent.
    wall, mono = int(time.time()), int(time.monotonic())
    offset = 0
    clock = SimpleNamespace(time=lambda: wall + offset, monotonic=lambda: mono + offset)
    for module in (ledger, realtime, runtime):
        monkeypatch.setattr(module, "time", clock)

    def tick(seconds):
        nonlocal offset
        offset += seconds
        return clock.time()

    return tick


def unreadable(history, owner, mid=5):
    with history._lock:
        return history._connection.execute(
            "SELECT misses,retry_after FROM account_unreadable_media "
            "WHERE account_id=? AND peer_id=? AND message_id=?",
            (owner, PEER, mid),
        ).fetchone()


@pytest.fixture
def summaries(monkeypatch):
    lines = []
    drain = MonitorUnreadableSummary.drain

    def observe(*args, **kwargs):
        result = drain(*args, **kwargs)
        lines.extend(result)
        return result

    monkeypatch.setattr(MonitorUnreadableSummary, "drain", observe)
    return lines


async def settle(ready, history, owner, monkeypatch):
    """Wake a real scheduler, observing an idle pass rather than sleeping."""
    idle = asyncio.Event()
    wait = ready.wait

    async def observe(delay):
        if not any(row[2] == owner for row in history.active_claims()):
            idle.set()
        await wait(delay)

    with monkeypatch.context() as scope:
        scope.setattr(ready, "wait", observe)
        ready.queued.set()
        await asyncio.wait_for(idle.wait(), 5)


async def push(client, ready, mid=5):
    entry = media(mid)
    entry.media.photo.dc_id = 2  # force a real lookup after the fresh lane expires
    await queued(client, ready, mid, entry=entry)


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("age", [31, 301, 600])
def test_recent_push_can_become_readable_without_an_hour_of_delay(
    tmp_path, monkeypatch, history, advance, owner, age,
):
    async def run():
        client = Transport()
        leases = []
        client.on_wire = lambda: leases.append([row[:3] for row in history.active_claims()])
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, _):
            if age < 300:
                await push(client, ready)
            else:
                await queued(client, ready)  # receipt outlives retained file credentials
            receipt = ready.receipts[KEY]
            offered = asyncio.Event()
            offer = ready.offer_recheck

            def observe_offer(*args):
                accepted = offer(*args)
                if accepted:
                    offered.set()  # The miss committed and the actual probe was scheduled.
                return accepted

            monkeypatch.setattr(ready, "offer_recheck", observe_offer)
            start = advance(age)
            assert runtime.time.monotonic() - receipt.received == age
            release()
            await eventually(lambda: unreadable(history, owner))
            assert unreadable(history, owner) == (1, start + 3600)
            assert not history.active_claims() and not client.refs
            await asyncio.wait_for(offered.wait(), 5)
            assert ready.rechecks[KEY].due == runtime.time.monotonic() + 90
            client.server[5] = media(5, b"new")
            advance(89)
            await settle(ready, history, owner, monkeypatch)
            assert client.lookups == [5]
            # The due ID read, media transfer and durable publication are
            # distinct milestones. Slow successful disk probes must not spend
            # the entire fixture watchdog before the next milestone can run.
            looked_up, transferred, published = asyncio.Event(), asyncio.Event(), asyncio.Event()
            loop = asyncio.get_running_loop()
            lookup, transfer = client.get_messages, client.download_media
            commit = ledger.DownloadHistory.commit_published

            async def observe_lookup(entity, *, ids):
                result = await lookup(entity, ids=ids)
                if ids == KEY[1]:
                    looked_up.set()
                return result

            async def observe_transfer(message, **kwargs):
                result = await transfer(message, **kwargs)
                if message.id == KEY[1]:
                    transferred.set()
                return result

            def observe_commit(db, job, account, *args, **kwargs):
                result = commit(db, job, account, *args, **kwargs)
                if ((job.peer_id, job.message_id) == KEY and account == owner
                        and result[0] == "finished" and result[1] is not None and result[1][1]):
                    loop.call_soon_threadsafe(published.set)
                return result

            monkeypatch.setattr(client, "get_messages", observe_lookup)
            monkeypatch.setattr(client, "download_media", observe_transfer)
            monkeypatch.setattr(ledger.DownloadHistory, "commit_published", observe_commit)
            advance(1)
            assert history.try_claim(owner, *KEY) is None  # ordinary claim stays blocked
            ready.queued.set()
            await asyncio.wait_for(looked_up.wait(), 5)
            await asyncio.wait_for(transferred.wait(), 5)
            await asyncio.wait_for(published.wait(), 5)
            await settle(ready, history, owner, monkeypatch)
            assert client.lookups == [5, 5]
            assert leases == [[(*KEY, owner)]] and client.refs == [b"new"]
            assert history.contains(*KEY) and not history.pending_count() and not history.active_claims()
            assert failures(history, owner) == (None, None, None)
            assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
def test_empty_probe_consumes_one_chance_without_skipping_an_unreadable_rung(
    tmp_path, monkeypatch, history, advance, owner, summaries,
):
    async def run():
        client = Transport()
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, _):
            await push(client, ready)
            advance(31)
            release()
            await eventually(lambda: unreadable(history, owner))
            advance(80)
            await deliver(client, media(5))  # duplicate must not move the deadline
            now = advance(10)
            await settle(ready, history, owner, monkeypatch)
            assert client.lookups == [5, 5] and not client.refs
            assert unreadable(history, owner) == (1, now + 3600)
            advance(32)
            await deliver(client, media(5))
            advance(91)
            await settle(ready, history, owner, monkeypatch)
            assert client.lookups == [5, 5] and not history.active_claims()
        summary = "".join(summaries).replace(" ", "")
        assert "90秒" in summary and "1小时" in summary and "0小时" not in summary
        due = now + 3600
        for misses, delay in [(2, 21600), (3, 86400), (4, None)]:
            assert history.try_claim(owner, *KEY, now=due - 1) is None
            token = history.try_claim(owner, *KEY, now=due)
            assert token
            retry = history.finish_unreadable_claim(owner, *KEY, token=token, now=due)
            assert retry == ledger.UnreadableRetry(misses, delay)
            due += delay or 86400
        assert history.try_claim(owner, *KEY, now=due) is None

    asyncio.run(run())


@pytest.mark.parametrize("case", [
    "catchup", "sibling-push", "expired", "reconnect-before", "reconnect-after",
    "deleted", "past-miss", "timeout-alternate", "replaced-wire", "protected",
])
def test_only_a_first_none_from_a_current_direct_receipt_qualifies(
    tmp_path, monkeypatch, history, advance, case, summaries,
):
    async def run():
        client = Transport()
        if case == "catchup":
            client.server[5] = media(5)
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            if case == "catchup":
                assert history.realtime_cursor(ACCOUNT, PEER, "live") == 5
                del client.server[5]
            elif case == "sibling-push":
                queue_from_other_account(history)
            elif case == "protected":
                entry = media(5)
                entry.noforwards = True
                await queued(client, ready, entry=entry)
            else:
                await push(client, ready)
            if case == "expired":
                advance(560)
                await deliver(client, media(5))
                advance(10)  # duplicate cannot extend the original receipt
            if case == "replaced-wire":
                client._sender._connection = SimpleNamespace(_connected=True)
            if case == "reconnect-before":
                reconnect(client)
                await eventually(lambda: PEER in ready)
            if case == "deleted":
                client.server[5] = types.MessageEmpty(id=5, peer_id=types.PeerChannel(PEER))
            if case == "past-miss":
                past = ledger.time.time() - 4000
                token = history.try_claim(ACCOUNT, *KEY, now=past)
                assert token and history.finish_unreadable_claim(
                    ACCOUNT, *KEY, token=token, now=past,
                ).misses == 1
            initial = advance(31)
            if case == "timeout-alternate":
                history.start_realtime("other", PEER, "live", 4)
                assert history.record_realtime_failure(
                    "other", *KEY, epoch="live", started=initial,
                ).alternate_window
            release()
            await eventually(lambda: client.lookups and not history.active_claims())
            expected = (2, initial + 21600) if case == "past-miss" else (1, initial + 3600)
            assert unreadable(history, ACCOUNT) == expected
            if case == "reconnect-after":
                reconnect(client)
                await eventually(lambda: PEER in ready)
            advance(100)
            await settle(ready, history, ACCOUNT, monkeypatch)
            assert client.lookups == [5] and not client.refs
            assert unreadable(history, ACCOUNT) == expected
            if case == "timeout-alternate":
                assert failures(history, ACCOUNT)[2] == (1,)
        if case != "reconnect-after":  # permitted initially, then invalidated
            assert "90秒" not in "".join(summaries).replace(" ", "")

    asyncio.run(run())


@pytest.mark.parametrize("case", ["permission", "flood", "transport"])
def test_lookup_errors_keep_their_ordinary_cooldown(tmp_path, monkeypatch, history, advance, case):
    async def run():
        client = Transport()

        async def fail(_entity, *, ids):
            client.lookups.append(ids)
            if case == "permission":
                raise ChannelPrivateError(request=None)
            if case == "flood":
                raise FloodWaitError(request=None, capture=240)
            raise OSError("wire failure")

        client.get_messages = fail
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            await push(client, ready)
            start = advance(31)
            release()
            await eventually(lambda: client.lookups and not history.active_claims())
            assert unreadable(history, ACCOUNT) is None
            cooldown = failures(history, ACCOUNT)[1]
            assert cooldown and cooldown[0] >= start + (240 if case == "flood" else 60)
            advance(100 if case == "flood" else 59)
            await settle(ready, history, ACCOUNT, monkeypatch)
            assert client.lookups == [5] and not client.refs

    asyncio.run(run())


@pytest.mark.parametrize("case", ["restart", "sibling", "held"])
def test_early_retry_never_resurrects_a_claim(tmp_path, monkeypatch, history, advance, case):
    async def run():
        client = Transport()
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            await push(client, ready)
            start = advance(31)
            release()
            await eventually(lambda: unreadable(history, ACCOUNT))
            if case == "sibling":
                token = history.try_claim("other", *KEY)
                assert token
                advance(90)
                await settle(ready, history, ACCOUNT, monkeypatch)
                assert client.lookups == [5]
                assert history.mark_claim_saved("other", *KEY, "photo", tmp_path / "other.jpg", token=token)
                advance(60)
                await settle(ready, history, ACCOUNT, monkeypatch)
                assert history.contains(*KEY) and not history.pending_count()
            elif case == "held":
                history.hold_monitor_file(*KEY)
                advance(90)
                await settle(ready, history, ACCOUNT, monkeypatch)
                assert history.monitor_file_hold(*KEY)
            assert client.lookups == [5] and not client.refs
        if case == "restart":
            replacement = Transport()
            async with waiting_worker(tmp_path, monkeypatch, history, replacement, ACCOUNT) as (ready, release, _):
                advance(90)
                await deliver(replacement, media(5))
                release()
                await settle(ready, history, ACCOUNT, monkeypatch)
                assert not replacement.lookups and not replacement.refs
                assert unreadable(history, ACCOUNT) == (1, start + 3600)

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
def test_burst_is_bounded_per_account(tmp_path, monkeypatch, history, advance, owner):
    async def run():
        client = Transport()
        mids = list(range(5, 14))
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, _):
            for mid in mids:
                await push(client, ready, mid)
            advance(31)
            release()
            await eventually(lambda: all(unreadable(history, owner, mid) for mid in mids))
            assert sorted(client.lookups) == mids
            for index in range(8):
                advance(90 if index == 0 else 1)
                await settle(ready, history, owner, monkeypatch)
                assert len(client.lookups) == len(mids) + index + 1
                advance(59)
                await settle(ready, history, owner, monkeypatch)
                assert len(client.lookups) == len(mids) + index + 1
            advance(1)
            await settle(ready, history, owner, monkeypatch)
            assert len(client.lookups) == len(mids) + 8
            assert len(set(client.lookups[len(mids):])) == 8
            assert not history.active_claims() and not client.refs

    asyncio.run(run())


def probe_client(monkeypatch, *, reply="found", on_response=None):
    # Match the ledger clock for Telethon's own cached-wait preflight.
    monkeypatch.setattr(users, "time", runtime.time)
    wire = Transport()
    client = DiagnosticTelegramClient(MemorySession(), 1, "offline", request_retries=2)
    client.session.set_dc(1, "127.0.0.1", 1)
    monkeypatch.setattr(GROUP, "access_hash", 1)
    client._authorized = True
    client.handlers, client.reconnect_handlers = wire.handlers, client._tgdl_reconnect_callbacks
    client.add_event_handler = wire.add_event_handler
    client.remove_event_handler = wire.remove_event_handler
    client.get_entity = wire.get_entity
    client.server, client.push = wire.server, wire.push
    iterator = client.iter_messages
    calls = []

    def iterate(*args, **kwargs):
        return (iterator if "ids" in kwargs else wire.iter_messages)(*args, **kwargs)

    def send(request, ordered=False):
        future = asyncio.get_running_loop().create_future()
        calls.append(request)
        if on_response:
            on_response(len(calls))
        if len(calls) == 2 and reply == "server-error":
            future.set_exception(errors.ServerError(request, "busy"))
        elif len(calls) == 2 and reply in {"flood", "short-flood"}:
            future.set_exception(FloodWaitError(request=request, capture=240 if reply == "flood" else 1))
        else:
            rows = [] if len(calls) == 1 else [media(5, b"new")]
            future.set_result(types.messages.ChannelMessages(1, len(rows), rows, [], [], []))
        return future

    async def download(message, *, file, progress_callback):
        wire.refs.append(message.media.photo.file_reference)
        data = payload(message.id)
        assert await file.write(data) == len(data)
        await progress_callback(len(data), len(data))
        return str(file.path)

    client.download_media = download
    client.iter_messages = iterate
    client._sender = sender = wire._sender
    sender.is_connected, sender.disconnected, sender.send = lambda: True, wire.disconnected, send
    client._tgdl_observe_sender(sender)
    return client, wire, calls


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("reply", ["found", "server-error", "flood", "short-flood"])
def test_telethon_probe_sends_only_one_id_once(
    tmp_path, monkeypatch, history, advance, owner, reply,
):
    """Real Telethon ID iterator and _call loop. No socket or configured account."""
    async def run():
        client, wire, calls = probe_client(monkeypatch, reply=reply)
        sender = client._sender
        settings = client._request_retries, client.flood_sleep_threshold, sender.send
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, _):
            await push(client, ready)
            start = advance(31)
            release()
            await eventually(lambda: unreadable(history, owner))
            assert len(calls) == 1
            assert [m.id for m in calls[0].id] == [5]
            advance(90)
            await settle(ready, history, owner, monkeypatch)
            assert len(calls) == 2
            assert ready.next_recheck == runtime.time.monotonic() + 60
            for request in calls:
                assert isinstance(request, functions.channels.GetMessagesRequest)
                assert request.channel.channel_id == PEER and [m.id for m in request.id] == [5]
            assert settings == (client._request_retries, client.flood_sleep_threshold, sender.send)
            if reply == "found":
                assert history.contains(*KEY) and wire.refs == [b"new"]
            else:
                assert unreadable(history, owner) == (1, start + 3600) and not wire.refs
                if reply == "flood":
                    assert client._flood_waited_requests[calls[1].CONSTRUCTOR_ID] > runtime.time.time()
                # A real rejection (even one Telethon retries inline) spent the single attempt.
                advance(241)
                await settle(ready, history, owner, monkeypatch)
                assert len(calls) == 2 and KEY not in ready.rechecks

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize(("phase", "rpc"), [
    ("empty", GET_FILE), ("empty", GET_MESSAGE), ("due", GET_FILE),
    ("due", functions.messages.GetMessagesRequest.CONSTRUCTOR_ID),
    ("result", GET_FILE), ("result", GET_MESSAGE),
])
def test_only_a_pending_channel_lookup_wait_can_delay_an_unsent_probe(
    tmp_path, monkeypatch, history, advance, owner, phase, rpc,
):
    async def run():
        def on_response(number):
            if (number == 1 and phase == "empty") or (number == 2 and phase == "result"):
                client._flood_waited_requests[rpc] = runtime.time.time() + 5

        client, wire, calls = probe_client(monkeypatch, on_response=on_response)
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, _):
            await push(client, ready)
            start = advance(31)
            release()
            await eventually(lambda: unreadable(history, owner))
            assert KEY in ready.rechecks
            if phase == "due":
                client._flood_waited_requests[rpc] = start + 95
            advance(90)
            await settle(ready, history, owner, monkeypatch)
            assert len(calls) == 2 and wire.refs == [b"new"]
            assert history.contains(*KEY) and failures(history, owner) == (None, None, None)
            assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]
            # The fake download records the handoff. Actual media waits belong to GetFile.
            if phase != "empty":
                assert client._flood_waited_requests[rpc] == start + 95

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("phase", ["due", "proof", "send", "boundary", "expiry"])
def test_cached_channel_lookup_wait_defers_without_spending_a_probe(
    tmp_path, monkeypatch, history, advance, owner, phase,
):
    async def run():
        client, wire, calls = probe_client(monkeypatch)
        waits = client._flood_waited_requests
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, slots):
            await push(client, ready)
            start = advance(31)
            release()
            await eventually(lambda: unreadable(history, owner))
            pending = ready.rechecks[KEY]
            due = pending.due
            acquire = Mock(wraps=slots.acquire)
            monkeypatch.setattr(slots, "acquire", acquire)
            # The wait can end precisely at, or just after, the original ten-minute limit.
            delay = {"boundary": 595, "expiry": 596}.get(phase, 0)
            until = advance(90 + delay) + 5

            def block():
                if runtime.time.time() < until:
                    waits[GET_MESSAGE] = until

            if phase == "due":
                block()
            elif phase == "proof":
                read = runtime.read_ledger

                async def after_proof(operation, *args, **kwargs):
                    value = await read(operation, *args, **kwargs)
                    if operation is ledger.DownloadHistory.retained_realtime_claim:
                        block()
                    return value

                monkeypatch.setattr(runtime, "read_ledger", after_proof)
            else:
                send = realtime._TailHistory.send

                async def before_submit(*args, **kwargs):
                    block()
                    return await send(*args, **kwargs)

                monkeypatch.setattr(realtime._TailHistory, "send", before_submit)

            await settle(ready, history, owner, monkeypatch)
            assert waits[GET_MESSAGE] == until and len(calls) == 1
            assert acquire.call_count == (0 if phase == "due" else 1)
            assert not history.active_claims() and slots.available(owner, 1, PEER, file_key=KEY)
            assert unreadable(history, owner) == (1, start + 3600)
            assert failures(history, owner) == ((1,), None, None)
            deferred = ready.rechecks[KEY]
            assert deferred.receipt is pending.receipt and deferred.token is None
            assert deferred.due == due and deferred.deadline == start + 3600
            assert ready.recheck_reservation is None
            advance(5)
            await settle(ready, history, owner, monkeypatch)
            assert KEY not in ready.rechecks and not history.active_claims()
            if phase == "expiry":
                assert len(calls) == 1 and not wire.refs
                assert unreadable(history, owner) == (1, start + 3600)
            else:
                assert len(calls) == 2 and wire.refs == [b"new"]
                assert history.contains(*KEY) and failures(history, owner) == (None, None, None)

    asyncio.run(run())


@pytest.mark.parametrize("replacement", [False, True])
def test_invalid_unsent_probe_releases_only_its_own_reservation(
    tmp_path, monkeypatch, history, advance, replacement,
):
    async def run():
        client = Transport()
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            await push(client, ready)
            start = advance(31)
            release()
            await eventually(lambda: unreadable(history, ACCOUNT))
            read = runtime.read_ledger
            newer = "newer-token" if replacement else None

            async def invalidate(operation, *args, **kwargs):
                if operation is ledger.DownloadHistory.retained_realtime_claim:
                    if replacement:
                        # A slow local proof outlived its reservation. Even a late
                        # wait cannot release the replacement or revive the old read.
                        ready.recheck_reservation = newer
                        client._flood_waited_requests[GET_MESSAGE] = runtime.time.time() + 5
                    return replacement
                return await read(operation, *args, **kwargs)

            monkeypatch.setattr(runtime, "read_ledger", invalidate)
            advance(90)
            await settle(ready, history, ACCOUNT, monkeypatch)
            assert ready.recheck_reservation == newer and KEY not in ready.rechecks
            assert client.lookups == [5] and not history.active_claims()
            assert unreadable(history, ACCOUNT) == (1, start + 3600)
            assert failures(history, ACCOUNT) == ((1,), None, None)

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("invalidate", ["lease", "reconnect", "hold", "expired"])
def test_probe_result_still_needs_its_original_binding_after_a_wait(
    tmp_path, monkeypatch, history, advance, owner, invalidate,
):
    async def run():
        def on_response(number):
            if number != 2:
                return
            client._flood_waited_requests[GET_FILE] = runtime.time.time() + 5
            if invalidate == "lease":
                with history._lock:
                    token, = history._connection.execute(
                        "SELECT claim_token FROM download_claims WHERE peer_id=? AND message_id=?", KEY,
                    ).fetchone()
                history.release_claim(owner, *KEY, token=token)
            elif invalidate == "reconnect":
                reconnect(client)
            elif invalidate == "hold":
                history.hold_monitor_file(*KEY)
            else:
                advance(2)

        client, wire, calls = probe_client(monkeypatch, on_response=on_response)
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, _):
            await push(client, ready)
            start = advance(31)
            release()
            await eventually(lambda: unreadable(history, owner))
            advance(90 + (599 if invalidate == "expired" else 0))
            await settle(ready, history, owner, monkeypatch)
            assert len(calls) == 2 and not wire.refs
            assert failures(history, owner) == ((1,), None, None)
            assert not history.active_claims() and not published_photos(tmp_path)
            assert unreadable(history, owner) == (1, start + 3600)
            assert KEY not in ready.rechecks

    asyncio.run(run())


@pytest.mark.parametrize("change", ["hold", "reconnect", "wrong-peer", "other-id"])
def test_probe_result_is_checked_again_before_use(tmp_path, monkeypatch, history, advance, change):
    async def run():
        client = Transport()
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            await push(client, ready)
            initial = advance(31)
            release()
            await eventually(lambda: unreadable(history, ACCOUNT))

            async def reply(_entity, *, ids):
                client.lookups.append(ids)
                answer = media(6 if change == "other-id" else ids, b"new")
                if change == "hold":
                    history.hold_monitor_file(*KEY)
                elif change == "reconnect":
                    reconnect(client)
                elif change == "wrong-peer":
                    answer.peer_id = types.PeerChannel(PEER + 1)
                return answer

            client.get_messages = reply
            advance(90)
            await settle(ready, history, ACCOUNT, monkeypatch)
            assert client.lookups == [5, 5] and not client.refs
            assert unreadable(history, ACCOUNT) == (1, initial + 3600)
            assert not history.active_claims() and not published_photos(tmp_path)
            if change == "hold":
                assert history.monitor_file_hold(*KEY) == "cancelled"

    asyncio.run(run())
