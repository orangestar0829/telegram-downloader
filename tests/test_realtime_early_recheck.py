"""One extra metadata read for a recently observed, durable real-time push."""
import asyncio
import time
from types import SimpleNamespace

import pytest
from telethon import errors, functions, types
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


@pytest.fixture
def advance(monkeypatch):
    # Freeze only receipt age and the ledger's own timestamps, not asyncio timeouts.
    wall, mono = time.time(), time.monotonic()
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
            start = advance(age)
            release()
            await eventually(lambda: unreadable(history, owner))
            assert unreadable(history, owner) == (1, start + 3600)
            assert not history.active_claims() and not client.refs
            client.server[5] = media(5, b"new")
            advance(89)
            await settle(ready, history, owner, monkeypatch)
            assert client.lookups == [5]
            advance(1)
            assert history.try_claim(owner, *KEY) is None  # ordinary claim stays blocked
            await settle(ready, history, owner, monkeypatch)
            assert client.lookups == [5, 5]
            assert leases == [[(*KEY, owner)]] and client.refs == [b"new"]
            assert history.contains(*KEY) and not history.pending_count()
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


def test_burst_is_bounded_per_account(tmp_path, monkeypatch, history, advance):
    async def run():
        client = Transport()
        mids = list(range(5, 14))
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            for mid in mids:
                await push(client, ready, mid)
            advance(31)
            release()
            await eventually(lambda: all(unreadable(history, ACCOUNT, mid) for mid in mids))
            assert sorted(client.lookups) == mids
            for index in range(8):
                advance(90 if index == 0 else 1)
                await settle(ready, history, ACCOUNT, monkeypatch)
                assert len(client.lookups) == len(mids) + index + 1
                advance(59)
                await settle(ready, history, ACCOUNT, monkeypatch)
                assert len(client.lookups) == len(mids) + index + 1
            advance(1)
            await settle(ready, history, ACCOUNT, monkeypatch)
            assert len(client.lookups) == len(mids) + 8
            assert len(set(client.lookups[len(mids):])) == 8
            assert not history.active_claims() and not client.refs

    asyncio.run(run())


@pytest.mark.parametrize("reply", ["found", "server-error", "flood"])
def test_telethon_probe_sends_only_one_id_once(
    tmp_path, monkeypatch, history, advance, reply,
):
    """Real Telethon ID iterator and _call loop. No socket or configured account."""
    async def run():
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
            if len(calls) == 2 and reply == "server-error":
                future.set_exception(errors.ServerError(request, "busy"))
            elif len(calls) == 2 and reply == "flood":
                future.set_exception(FloodWaitError(request=request, capture=240))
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
        settings = client._request_retries, client.flood_sleep_threshold, sender.send
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            await push(client, ready)
            advance(31)
            release()
            await eventually(lambda: unreadable(history, ACCOUNT))
            assert len(calls) == 1
            assert [m.id for m in calls[0].id] == [5]
            advance(90)
            await settle(ready, history, ACCOUNT, monkeypatch)
            assert len(calls) == 2
            for request in calls:
                assert isinstance(request, functions.channels.GetMessagesRequest)
                assert request.channel.channel_id == PEER and [m.id for m in request.id] == [5]
            assert settings == (client._request_retries, client.flood_sleep_threshold, sender.send)
            if reply == "found":
                assert history.contains(*KEY) and wire.refs == [b"new"]
            else:
                assert unreadable(history, ACCOUNT)[0] == 1 and not wire.refs
                if reply == "flood":
                    assert client._flood_waited_requests[calls[1].CONSTRUCTOR_ID] > time.time()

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
