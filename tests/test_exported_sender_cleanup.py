"""Offline coverage for the gap between opening a media DC and caching its sender."""
import asyncio
from types import SimpleNamespace

import pytest
from telethon import functions, types
from telethon.network import ConnectionTcpFull, MTProtoSender
from telethon.sessions import MemorySession
from telethon.tl.alltlobjects import LAYER

from tgdl.client import DiagnosticTelegramClient
from tgdl.media_idle import MediaIdle
from tgdl.realtime_race import RealtimeRaces, RealtimeSiblingSaved


class _Wire(ConnectionTcpFull):
    # Retain Telethon's real connect/disconnect, tasks and queues, but no socket.
    async def _connect(self, timeout=None, ssl=None):
        pass

    async def _recv(self):
        await asyncio.Future()


def _client(monkeypatch, stage):
    started = asyncio.Event()
    connections = []

    class Offline(DiagnosticTelegramClient):
        async def _get_dc(self, dc_id, cdn=False):
            return SimpleNamespace(id=dc_id, ip_address="127.0.0.1", port=1)

        async def __call__(self, request, *args, **kwargs):
            assert isinstance(request, functions.auth.ExportAuthorizationRequest)
            if stage == "export":
                started.set()
                await asyncio.Future()
            return SimpleNamespace(id=42, bytes=b"offline")

    async def generate(sender, attempt):
        connections.append((sender, sender._connection))
        if stage == "auth":
            started.set()
            await asyncio.Future()
        sender.auth_key.key = bytes(256)
        return True

    def send(sender, request, ordered=False):
        assert isinstance(request, functions.InvokeWithLayerRequest)
        assert request.layer == LAYER
        assert isinstance(request.query.query, functions.auth.ImportAuthorizationRequest)
        assert request.query.query.id == 42 and request.query.query.bytes == b"offline"
        result = asyncio.get_running_loop().create_future()
        if stage == "import":
            started.set()
        elif stage == "error":
            result.set_exception(ValueError("offline failure"))
        else:
            result.set_result(None)
        return result

    monkeypatch.setattr(MTProtoSender, "_try_gen_auth_key", generate)
    monkeypatch.setattr(MTProtoSender, "send", send)
    return Offline(MemorySession(), 1, "offline", connection=_Wire), started, connections


def _assert_closed(sender, wire):
    assert not wire._connected
    assert wire._send_task.done() and wire._recv_task.done()
    assert not sender.is_connected()
    for task in (sender._send_loop_handle, sender._recv_loop_handle):
        assert task is None or task.done()


@pytest.mark.parametrize("stage", ["auth", "export", "import"])
def test_peer_win_closes_unregistered_media_connection(monkeypatch, stage):
    async def run():
        client, started, connections = _client(monkeypatch, stage)
        races = RealtimeRaces()

        async def transfer():
            with races.entry((1, 2), "loser") as ticket, ticket.transport():
                location = types.InputDocumentFileLocation(1, 2, b"ref", "")
                await MediaIdle(client).run(client.download_file(location, bytes, dc_id=4))

        worker = asyncio.create_task(transfer())
        await asyncio.wait_for(started.wait(), 2)
        with races.entry((1, 2), "winner") as winner:
            winner.committed()
        with pytest.raises(RealtimeSiblingSaved):
            await asyncio.wait_for(worker, 2)
        assert not client._borrowed_senders
        _assert_closed(*connections[0])
        await client.disconnect()

    asyncio.run(run())


def test_failed_import_closes_and_preserves_error(monkeypatch):
    async def run():
        client, _, connections = _client(monkeypatch, "error")
        with pytest.raises(ValueError, match="offline failure"):
            await client._borrow_exported_sender(4)
        assert not client._borrowed_senders
        _assert_closed(*connections[0])
        await client.disconnect()

    asyncio.run(run())


def test_repeated_cancel_drains_and_preserves_first_cancellation(monkeypatch):
    async def run():
        client, started, connections = _client(monkeypatch, "auth")
        closing, release = asyncio.Event(), asyncio.Event()
        original = _Wire.disconnect

        async def delayed(wire):
            closing.set()
            await release.wait()
            await original(wire)

        monkeypatch.setattr(_Wire, "disconnect", delayed)
        task = asyncio.create_task(client._borrow_exported_sender(4))
        await asyncio.wait_for(started.wait(), 2)
        task.cancel("stop")
        try:
            await asyncio.wait_for(closing.wait(), 2)
            task.cancel("shutdown")
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError, match="stop"):
            await task
        assert not client._borrowed_senders
        _assert_closed(*connections[0])
        await client.disconnect()

    asyncio.run(run())


def test_successful_borrow_is_still_cached_and_shared(monkeypatch):
    async def run():
        client, _, connections = _client(monkeypatch, "ok")
        first = await client._borrow_exported_sender(4)
        assert await client._borrow_exported_sender(4) is first
        assert len(connections) == 1 and first._tgdl_observed
        await client._return_exported_sender(first)
        assert first.is_connected()
        assert client._borrowed_senders[4][0]._n == 1

        # A cached sender reconnects in place. The private setup cleanup
        # must never touch a live share or change its borrow count.
        previous = first._connection._send_task
        first._start_reconnect(OSError("offline transport loss"))
        await asyncio.wait_for(first._reconnect_task, 2)
        assert first.is_connected() and first._connection._connected
        assert previous.done() and first._connection._send_task is not previous
        assert client._borrowed_senders[4][0]._n == 1
        assert client._borrowed_senders[4][1] is first
        await client._return_exported_sender(first)
        assert client._borrowed_senders[4][0]._n == 0
        await client.disconnect()
        _assert_closed(*connections[0])

    asyncio.run(run())


@pytest.mark.parametrize("stage", ["auth", "error"])
def test_cleanup_failure_does_not_replace_cancellation_or_import_error(monkeypatch, stage):
    async def run():
        client, started, connections = _client(monkeypatch, stage)
        original = MTProtoSender.disconnect

        async def failed_disconnect(sender):
            await original(sender)
            if sender is not client._sender:
                raise OSError("cleanup failure")

        monkeypatch.setattr(MTProtoSender, "disconnect", failed_disconnect)
        task = asyncio.create_task(client._borrow_exported_sender(4))
        if stage == "auth":
            await asyncio.wait_for(started.wait(), 2)
            task.cancel("user cancel")
            with pytest.raises(asyncio.CancelledError, match="user cancel"):
                await task
        else:
            with pytest.raises(ValueError, match="offline failure"):
                await task
        _assert_closed(*connections[0])
        assert not client._borrowed_senders
        await client.disconnect()

    asyncio.run(run())


def test_late_packet_and_eof_cannot_strand_receiver_on_full_queue(monkeypatch):
    async def run():
        client, started, connections = _client(monkeypatch, "auth")
        blocked = asyncio.Event()

        async def late_packet(wire):
            if wire._recv_queue.empty():
                return b"late packet"
            blocked.set()
            raise ConnectionError("offline EOF")

        monkeypatch.setattr(_Wire, "_recv", late_packet)
        task = asyncio.create_task(client._borrow_exported_sender(4))
        await asyncio.wait_for(started.wait(), 2)
        await asyncio.wait_for(blocked.wait(), 2)
        assert connections[0][1]._recv_queue.full()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        _assert_closed(*connections[0])
        await client.disconnect()

    asyncio.run(run())


def test_sequential_media_transfers_reuse_idle_sender_until_expiry(monkeypatch):
    """The next short file borrows from zero, not from an overlapping transfer."""
    from telethon.client import telegrambaseclient as base
    from unittest.mock import patch

    async def run():
        client, _, connections = _client(monkeypatch, "ok")
        first = await client._borrow_exported_sender(4)
        await client._return_exported_sender(first)
        # Exercise the actual cleanup logic around the pinned idle threshold,
        # without changing Telethon constants or opening a socket.
        state, _ = client._borrowed_senders[4]
        assert state._n == 0
        with patch.object(base, "time", SimpleNamespace(time=lambda: state._zero_ts + 30)):
            await client._clean_exported_senders()
            assert first.is_connected()
            assert await client._borrow_exported_sender(4) is first
            await client._return_exported_sender(first)
        assert len(connections) == 1
        with patch.object(base, "time", SimpleNamespace(time=lambda: state._zero_ts + 61)):
            await client._clean_exported_senders()
            assert not first.is_connected()
        await client.disconnect()

    asyncio.run(run())
