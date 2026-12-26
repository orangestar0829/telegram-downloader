"""One to eight real connections per DC under the real download engine, offline."""
import asyncio
import hashlib
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from telethon import TelegramClient, errors, functions, types

from tests.test_media_assist import PackedWire, config, endpoints, make_message, opened, warm
from tests.test_media_transport import eventually, request
from tests.test_parallel_native_cleanup import offline
from tgdl import downloader, media_assist, media_routes
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_assist import _AuthorizedMediaSender
from tgdl.media_transport import (
    MAX_DC_REQUESTS, MAX_REQUESTS, REQUEST_BYTES as B, media_transport_scope,
)
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter


class Links(PackedWire):
    """Any extra connection can turn slow, or be dropped by the server."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.slow = {}
        self.served = []

    def schedule(self, sender, state, raw, aux):
        if delay := self.slow.get(sender):
            self.callbacks.append(asyncio.get_running_loop().call_later(delay, super().schedule, sender, state, raw, aux))
        else:
            super().schedule(sender, state, raw, aux)

    async def reply(self, sender, state, raw, aux):
        if not state.future.done():
            self.served.append(raw.offset)
        await super().reply(sender, state, raw, aux)

    def drop(self, sender):
        # What the pinned receive loop does when the server closes the socket.
        sender._start_reconnect(ConnectionError("server closed the connection"))


class Env:
    def __init__(self, monkeypatch, size=0, *, cfg=None, connect=None, **options):
        self.client = offline(DiagnosticTelegramClient)
        self.data = (bytes(range(251)) * (size // 251 + 1))[:size] or b"x" * B
        self.wire = Links(self.client, {1: self.data}, cfg or config(endpoints()), **options)
        self.manager = self.client._tgdl_media_assist
        self.gate = self.client._tgdl_transport

        async def dial(sender, connection):
            if connect is not None:
                await connect(sender, connection)
            return await self.wire.aux_connect(sender, connection)
        monkeypatch.setattr(_AuthorizedMediaSender, "connect", dial)

    def extras(self):
        return [a.sender for a in self.manager.members if a.ready and not a.retiring]

    def download(self, path):
        return asyncio.create_task(downloader._download_one(
            self.client, make_message(len(self.data), 1), path, "pool", skip_existing=False,
            stats=downloader.DownloadStats(), chunk_concurrency=2))

    def same(self, path):
        return hashlib.sha256(path.read_bytes()).digest() == hashlib.sha256(self.data).digest()

    def settled(self):
        return self.gate._reserved == self.gate._bytes == self.gate._packed == self.gate._held == 0


def test_grows_to_eight_and_returns_to_the_original_connection_when_idle(tmp_path, monkeypatch):
    async def run():
        env = Env(monkeypatch, 160 * 1024 * 1024 + 5, rtt=.01)
        await env.wire.config_reply()
        most = 0

        async def watch():
            nonlocal most
            while True:
                most = max(most, 1 + len(env.extras()))
                await asyncio.sleep(.002)
        watching = asyncio.create_task(watch())
        try:
            assert env.same(await asyncio.wait_for(env.download(tmp_path), 30))
            assert most == 8 and env.wire.aux_connects == 7
            assert all(env.wire.counts[link] > 1 for link in env.wire.links)
            assert sorted(env.wire.served) == list(range(0, len(env.data), B))  # Each block once.
            assert env.settled()
            for a in tuple(env.manager.members):
                env.manager._idle_retire(a)
            await eventually(lambda: not env.manager.members)
            assert len(env.wire.closed_links) == 7 and env.client._sender.is_connected()
            assert list(env.manager._pools[1].routes.routes) == [env.client._sender]
        finally:
            watching.cancel()
            await env.wire.close()
    asyncio.run(run())


def test_dropped_connection_loses_no_block_and_disturbs_nobody_else(tmp_path, monkeypatch):
    async def run():
        dial_times = []

        async def observe_dial(sender, connection):
            # The actual synthetic connection is about to be opened by Env.
            routes = env.manager._pools[1].routes
            dial_times.append((env.gate._clock(), routes.retry_after))

        env = Env(monkeypatch, 96 * 1024 * 1024 + 7, rtt=.01, connect=observe_dial)
        await env.wire.config_reply()
        lost = 0
        lost_offsets = set()
        primary_bytes_at_first_drop = None
        primary_bytes_at_cooling = None
        held = None
        schedule = env.wire.schedule

        def unanswered(sender):
            # An accepted Future may not have reached the Packer yet.
            # Require the exact GetFile state actually present on this wire.
            result = []
            for msg_id, state in sender._pending_state.items():
                permit = sender._tgdl_native_media_futures.get(state.future)
                request = media_assist.unwrap_rpc(state.request)
                if (permit is not None and permit.gate is env.gate and permit.sender is sender
                        and permit.packed and permit.raw is state.future
                        and not state.future.done() and (sender, msg_id) in env.wire.active
                        and isinstance(request, functions.upload.GetFileRequest)):
                    result.append((request.offset, state.future))
            return result

        def hold_first_ready_reply(sender, state, raw, aux):
            nonlocal held
            if held is not None and sender is held[0] and state.future is held[1]:
                return
            # Let the actual trial succeed and the provider mark the link
            # ready. Withhold just one subsequent real reply until this link
            # is dropped, so its terminal outcome cannot be a late success.
            if (held is None and aux and sender in env.extras()
                    and (raw.offset, state.future) in unanswered(sender)):
                held = (sender, state.future, raw.offset)
                return
            schedule(sender, state, raw, aux)

        def retired_route_is_cooling():
            pool = env.manager._pools.get(1)
            return (lost >= 1 and not env.extras() and pool is not None
                    and any(pool.routes.retirements[1:])
                    and pool.routes.retry_after > env.gate._clock())

        async def wait_and_drop():
            while not task.done() and not retired_route_is_cooling():
                for sender in env.extras():
                    pending = unanswered(sender)
                    if lost == 0 and (held is None or sender is not held[0]
                                      or (held[2], held[1]) not in pending):
                        continue
                    if pending:
                        assert all(offset not in env.wire.served for offset, _ in pending)
                        primary_bytes = env.wire.verified_primary_bytes
                        # No await between observing outstanding native
                        # states and injecting the real receive-loop loss.
                        env.wire.drop(sender)
                        return sender, pending, primary_bytes
                await asyncio.sleep(0)
            return None

        env.wire.schedule = hold_first_ready_reply
        task = env.download(tmp_path)
        try:
            for _ in range(3):
                fault = await asyncio.wait_for(wait_and_drop(), 3)
                if fault is None:
                    # An actual retirement deliberately delays adding new
                    # routes, often for 16s. Continue the existing transfer
                    # below, rather than demanding another dial within 3s.
                    # If a full window of unsatisfied blocks remains with
                    # no extra links, prove that the primary makes progress.
                    missing = (len(env.data) + B - 1) // B - len(set(env.wire.served))
                    if (not task.done() and retired_route_is_cooling()
                            and not env.manager.members and missing >= MAX_REQUESTS):
                        primary_bytes_at_cooling = env.wire.verified_primary_bytes
                    break
                victim, pending, primary_bytes = fault
                if lost == 0:
                    primary_bytes_at_first_drop = primary_bytes
                lost += 1
                await eventually(lambda: all(a.sender is not victim for a in env.manager.members))
                assert not victim.is_connected() and not victim._tgdl_native_media_futures
                assert not any(sender is victim for sender, _ in env.wire.active)
                for offset, raw in pending:
                    assert raw.done()
                    if raw.cancelled() or raw.exception() is not None:
                        lost_offsets.add(offset)
                if lost == 1:
                    assert held[2] in lost_offsets and held[1].done()
                    assert held[1].cancelled() or held[1].exception() is not None
                    env.wire.schedule = schedule  # Only the first verified loss needed a held reply.
            assert lost >= 1 and lost_offsets
            assert env.same(await asyncio.wait_for(task, 30))
            assert sorted(env.wire.served) == list(range(0, len(env.data), B))
            assert all(env.wire.served.count(offset) == 1 for offset in lost_offsets)
            assert primary_bytes_at_first_drop is not None
            assert env.wire.verified_primary_bytes > primary_bytes_at_first_drop
            if primary_bytes_at_cooling is not None:
                assert env.wire.verified_primary_bytes > primary_bytes_at_cooling
            assert len(dial_times) == env.wire.aux_connects and dial_times
            assert all(when >= retry_after for when, retry_after in dial_times)
            assert env.client._sender.is_connected()
            assert env.client._sender not in env.wire.closed_links and env.settled()
            assert env.gate._windows[1].last_failure is None  # The original link did nothing wrong.
            assert env.manager._pools[1].routes.retirements[1] >= 1
        finally:
            env.wire.schedule = schedule
            await env.wire.close()
    asyncio.run(run())


def test_repeated_timeouts_remove_one_connection_and_move_its_requests(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(media_routes, "GOOD_RTT_SECONDS", .25)
        monkeypatch.setattr(media_assist, "TIMEOUT_DRAIN_SECONDS", .1)
        env = Env(monkeypatch, 96 * 1024 * 1024 + 9, rtt=.01)
        await env.wire.config_reply()
        task = env.download(tmp_path)
        try:
            await eventually(lambda: env.extras())
            victim = env.extras()[0]
            env.wire.slow[victim] = .3
            await eventually(lambda: victim in env.wire.closed_links or task.done())
            assert victim in env.wire.closed_links
            assert env.same(await asyncio.wait_for(task, 30))
            assert env.settled() and env.client._sender.is_connected()
        finally:
            await env.wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("when", ["connecting", "transferring"])
@pytest.mark.parametrize("how", ["cancel", "exit"])
def test_stop_leaves_no_connection_or_budget_behind(tmp_path, monkeypatch, when, how):
    async def run():
        dialing = asyncio.Event()

        async def connect(sender, connection):
            dialing.set()
            if when == "connecting":
                await asyncio.Event().wait()
        env = Env(monkeypatch, 160 * 1024 * 1024, rtt=.01, connect=connect)
        await env.wire.config_reply()
        task = env.download(tmp_path)
        try:
            await asyncio.wait_for(dialing.wait(), 5)
            if when == "transferring":
                await eventually(lambda: any(s._tgdl_native_media_futures for s in env.extras()))
            extras = [a.sender for a in env.manager.members if a.sender is not None]
            if how == "cancel":
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            await asyncio.wait_for(env.manager.close(), 5)
            assert not env.manager.members and not env.manager._pools and not env.gate._route_policies
            assert not any(sender.is_connected() for sender in extras)
            assert env.client._sender.is_connected()  # Not ours to close.
            if how == "exit":
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            await eventually(env.settled)
            assert not any("MediaAssist" in repr(t.get_coro()) for t in asyncio.all_tasks())
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_failed_dial_keeps_the_original_connection_and_waits_longer_each_time(monkeypatch):
    async def run():
        dials = []

        async def connect(sender, connection):
            dials.append(now[0])
            raise ConnectionError("offline")
        now = [100.0]
        env = Env(monkeypatch, connect=connect)
        env.gate._clock = lambda: now[0]
        await env.wire.config_reply()
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                while now[0] < 170:
                    warm(env.client)
                    assert (await env.client._call(env.client._sender, request(1))).bytes == b"x" * B
                    await eventually(lambda: not env.manager.members)
                    now[0] += 1
            assert dials == [100, 116, 140]  # 16, 24, 32 ... seconds apart.
            assert env.client._sender.is_connected() and env.settled()
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_flood_waiting_request_keeps_occupying_its_own_connection(monkeypatch):
    async def run():
        env = Env(monkeypatch, rtt=.002, flood_auxiliary=True)
        env.client.flood_sleep_threshold = 60
        await env.wire.config_reply()
        warm(env.client)
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                await env.client._call(env.client._sender, request(1))
                await eventually(lambda: opened(env.manager))
                extra = env.manager.members[0]
                waiting = asyncio.create_task(env.client._call(env.client._sender, request(1)))
                await eventually(lambda: env.gate._held == 1)
                assert env.gate.held_on(extra.sender) == (1, B)
                assert env.gate.held_on(env.client._sender) == (0, 0)
                assert env.manager._pools[1].routes.load(extra.sender) == (1, B)
                # A connection removed meanwhile gives the place back.
                env.manager._close(extra, "test")
                waiting.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await waiting
                await eventually(lambda: env.settled() and not env.manager.members)
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_each_dc_has_its_own_connections(monkeypatch):
    from weakref import ref
    from telethon.crypto import AuthKey
    from telethon.network import MTProtoSender

    async def run():
        options = endpoints() + [types.DcOption(2, "192.0.2.3", 443),
                                 types.DcOption(2, "192.0.2.4", 443, media_only=True)]
        env = Env(monkeypatch, cfg=config(options))
        dialed = []

        async def dial(sender, connection):
            dialed.append((connection._dc_id, connection._ip, sender.auth_key.key_id))
            env.wire.attach(sender, connection, aux=True)
            return True
        monkeypatch.setattr(_AuthorizedMediaSender, "connect", dial)
        await env.wire.config_reply()
        exported = MTProtoSender(AuthKey(bytes([2]) * 256), loggers=env.client._log)
        exported.dc_id = 2
        exported._tgdl_native_route_owner = ref(env.client)
        env.client._tgdl_observe_sender(exported)
        env.wire.attach(exported, env.client._connection("192.0.2.3", 443, 2, loggers=env.client._log), aux=False)
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                for primary, dc in ((env.client._sender, 1), (exported, 2)):
                    warm(env.client, primary, dc)
                    await env.client._call(primary, request(1))
                    await eventually(lambda: opened(env.manager))
                    await env.client._call(primary, request(1))
                assert dialed == [(1, "192.0.2.2", env.client._sender.auth_key.key_id),
                                  (2, "192.0.2.4", exported.auth_key.key_id)]
                first, second = env.manager._pools[1], env.manager._pools[2]
                assert len(first.routes.routes) == len(second.routes.routes) == 2
                # The end of one DC's connection leaves the other DC alone.
                exported._send_loop_handle.cancel()
                await eventually(lambda: len(env.manager.members) == 1)
                assert env.manager.members[0].pool is first and set(env.gate._route_policies) == {1}
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_ending_endpoint_list_is_asked_for_again_without_stopping(monkeypatch):
    async def run():
        soon = datetime.now(timezone.utc) + timedelta(seconds=media_assist.CONFIG_RENEW_SECONDS - 5)
        env = Env(monkeypatch, cfg=config(endpoints(), expires=soon))
        await env.wire.config_reply()
        warm(env.client)
        env.wire.cfg = config(endpoints(), date=env.wire.cfg.date + timedelta(seconds=1))
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                await env.client._call(env.client._sender, request(1))
                await eventually(lambda: opened(env.manager))
                for _ in range(4):
                    await env.client._call(env.client._sender, request(1))
                await eventually(lambda: env.wire.cfg_requests == 2)
                for _ in range(4):
                    await env.client._call(env.client._sender, request(1))
                assert env.wire.cfg_requests == 2 and not env.manager._config_ending()
                assert env.wire.aux_connects == 1 and env.manager.members[0].ready
        finally:
            await env.wire.close()
    asyncio.run(run())


async def reached(condition, timeout=10):
    """Like eventually(), without taking the CPU from a real transfer."""
    async def wait():
        while not condition():
            await asyncio.sleep(.002)
    await asyncio.wait_for(wait(), timeout)


async def pooled(env, extra=1):
    """Open extra connections one by one, each proven by one real reply."""
    for count in range(1, extra + 1):
        warm(env.client)
        await env.client._call(env.client._sender, request(1))
        await eventually(lambda: opened(env.manager))
        await env.client._call(env.client._sender, request(1))
        assert len(env.extras()) == count
    return env.manager._pools[1].routes


def test_only_a_failed_extra_connection_delays_the_next_one(monkeypatch):
    async def run():
        env = Env(monkeypatch, rtt=.002)
        env.gate._clock = lambda: 100.0
        primary = env.client._sender
        await env.wire.config_reply()

        async def reconnect_primary():
            primary._send_loop_handle.cancel()
            await eventually(lambda: not env.manager.members)
            env.wire.attach(primary, primary._connection, aux=False)
            await env.wire.config_reply()

        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                routes = await pooled(env, 2)
                for _ in range(3):
                    former = routes
                    await reconnect_primary()
                    routes = await pooled(env, 2)  # At once: nothing had failed.
                    assert routes is not former
                    assert not any(routes.retirements) and routes.retry_after == 0
                assert env.wire.aux_connects == 8
                # The server closing one of them is a failure, and stays one
                # when the original connection is replaced afterwards.
                dropped = env.extras()[-1]
                env.wire.drop(dropped)
                await eventually(lambda: not dropped.is_connected())
                await env.client._call(primary, request(1))
                await eventually(lambda: len(env.manager.members) == 1)
                assert routes.retirements[2] == 1 and routes.retry_after == 116
                await reconnect_primary()
                await env.client._call(primary, request(1))
                routes = env.manager._pools[1].routes
                assert routes.retirements == [0, 0, 1, 0, 0, 0, 0, 0] and routes.retry_after == 116
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_extra_connections_return_once_the_same_client_connects_again(monkeypatch):
    async def run():
        env = Env(monkeypatch, rtt=.002)
        primary = env.client._sender
        await env.wire.config_reply()

        async def connect(self):
            # Like the pinned client, which asks for the config in connect().
            env.wire.attach(primary, primary_wire, aux=False)
            await env.wire.config_reply()
        monkeypatch.setattr(TelegramClient, "connect", connect)
        primary_wire = primary._connection
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                await pooled(env, 2)
                extras = env.extras()
                await env.client._tgdl_close_media()
                assert not env.manager.members and not any(s.is_connected() for s in extras)
                # A transfer still running after the close opens no other one,
                # even if the official endpoints arrive once more meanwhile.
                await env.client(functions.help.GetConfigRequest())
                warm(env.client)
                assert (await env.client._call(primary, request(1))).bytes == b"x" * B
                assert env.wire.aux_connects == 2 and not env.manager.members
                await env.client.disconnect()
                assert not primary.is_connected()
                await env.client.connect()
                routes = await pooled(env, 2)
                assert env.wire.aux_connects == 4 and len(routes.routes) == 3
                assert not any(s in routes.routes for s in extras)
                assert not any(routes.retirements) and env.settled()
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_extra_connection_lost_just_before_the_original_one_still_counts(monkeypatch):
    async def run():
        env = Env(monkeypatch, rtt=.002)
        env.gate._clock = lambda: 100.0
        primary = env.client._sender
        await env.wire.config_reply()
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                routes = await pooled(env, 2)
                dropped = env.extras()[-1]
                env.wire.drop(dropped)
                await eventually(lambda: not dropped.is_connected())
                # No request came by to notice it before the original one ends.
                assert not any(routes.retirements)
                primary._send_loop_handle.cancel()
                await eventually(lambda: not env.manager.members)
                env.wire.attach(primary, primary._connection, aux=False)
                await env.wire.config_reply()
                for _ in range(3):
                    warm(env.client)
                    await env.client._call(primary, request(1))
                routes = env.manager._pools[1].routes
                assert routes.retirements == [0, 0, 1, 0, 0, 0, 0, 0] and routes.retry_after == 116
                assert env.wire.aux_connects == 2
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_extra_connection_lost_just_before_its_endpoint_is_withdrawn_still_counts(monkeypatch):
    async def run():
        start = datetime.now(timezone.utc)
        env = Env(monkeypatch, rtt=.002, cfg=config(endpoints(), date=start))
        env.gate._clock = lambda: 100.0
        primary = env.client._sender
        await env.wire.config_reply()

        async def official(options, seconds):
            env.wire.cfg = config(options, date=start + timedelta(seconds=seconds))
            await env.client(functions.help.GetConfigRequest())
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                routes = await pooled(env, 2)
                dropped = env.extras()[-1]
                env.wire.drop(dropped)
                await eventually(lambda: not dropped.is_connected())
                assert not any(routes.retirements)  # No request came by to notice it.
                await official(endpoints()[:1], 1)
                await eventually(lambda: not env.manager.members)
                await official(endpoints(), 2)
                for _ in range(3):
                    warm(env.client)
                    await env.client._call(primary, request(1))
                # Closing the healthy one was not its failure.
                assert routes.retirements == [0, 0, 1, 0, 0, 0, 0, 0] and routes.retry_after == 116
                assert env.wire.aux_connects == 2
        finally:
            await env.wire.close()
    asyncio.run(run())


def closing_slowly(senders, release):
    """Closing these sockets takes until `release`."""
    for sender in senders:
        def slow(close):
            async def disconnect():
                await release.wait()
                await close()
            return disconnect
        sender._connection.disconnect = slow(sender._connection.disconnect)


@pytest.mark.parametrize("extra", [6, 7])
def test_connections_still_closing_count_towards_the_eight(monkeypatch, extra):
    async def run():
        env = Env(monkeypatch, rtt=.002)
        primary = env.client._sender
        await env.wire.config_reply()
        release = asyncio.Event()
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                await pooled(env, extra)
                closing_slowly(env.extras(), release)
                primary._send_loop_handle.cancel()
                await eventually(lambda: all(a.close_task for a in env.manager.members))
                env.wire.attach(primary, primary._connection, aux=False)
                await env.wire.config_reply()
                for _ in range(6):
                    # The original connection goes on alone meanwhile.
                    warm(env.client)
                    assert (await env.client._call(primary, request(1))).bytes == b"x" * B
                assert len(env.manager.members) == 7 and len(env.extras()) == 7 - extra
                release.set()
                await eventually(lambda: len(env.manager.members) == 7 - extra)
                warm(env.client)
                await env.client._call(primary, request(1))
                await eventually(lambda: env.wire.aux_connects == 8)
        finally:
            release.set()
            await env.wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("moment", ["closing", "closing after a loss", "closed"])
def test_connect_during_a_disconnect_opens_no_extra_connection(monkeypatch, moment):
    async def run():
        env = Env(monkeypatch, rtt=.002)
        primary = env.client._sender
        await env.wire.config_reply()
        ignored = []

        async def connect(self):
            ignored.append(primary.is_connected())  # Then the pinned client returns at once.
        monkeypatch.setattr(TelegramClient, "connect", connect)
        release = asyncio.Event()
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                await pooled(env, 2)
                closing_slowly(env.extras(), release)
                if moment == "closing after a loss":
                    await primary.disconnect()
                if moment == "closed":
                    # The extra ones are gone, the original one is about to go.
                    release.set()
                    await env.client._tgdl_close_media()
                    stopping = None
                else:
                    stopping = asyncio.ensure_future(env.client.disconnect())
                    await eventually(lambda: env.manager.closed and all(a.close_task for a in env.manager.members))
                await env.client.connect()
                assert ignored == [moment != "closing after a loss"]
                assert env.manager.closed and env.client._tgdl_media_cdn.closed
                if ignored[0]:
                    await env.client(functions.help.GetConfigRequest())
                    warm(env.client)
                    assert (await env.client._call(primary, request(1))).bytes == b"x" * B
                release.set()
                await asyncio.wait_for(stopping or env.client.disconnect(), 5)
                assert env.wire.aux_connects == 2 and not env.manager.members
                assert not primary.is_connected()
                await env.client.connect()  # A real new connection allows them again.
                assert not env.manager.closed and not env.client._tgdl_media_cdn.closed
        finally:
            release.set()
            await env.wire.close()
    asyncio.run(run())


def test_limit_follows_the_usable_connections(monkeypatch):
    async def run():
        env = Env(monkeypatch, rtt=.002)
        await env.wire.config_reply()
        gate = env.gate
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024) as scope:
                assert gate.request_capacity() == scope.ceiling() == MAX_REQUESTS
                routes = await pooled(env, 7)
                # A new connection adds only its own cold window.
                assert gate.request_capacity() == scope.ceiling() == MAX_REQUESTS + 7 * 4
                assert gate._dc_limit(1) == 16 + 7 * 4
                for route in routes.routes.values():
                    route.limit = 16
                gate._sync_capacity()
                assert gate._dc_limit(1) == gate._hard == MAX_DC_REQUESTS == 128
                # Another DC gets nothing from these connections.
                assert gate._window(2).limit == gate._dc_limit(2) == 4
                for left in range(6, -1, -1):
                    env.manager._drain(env.manager.members[-1], "test")
                    gate._sync_capacity()
                    assert gate._dc_limit(1) == gate._hard == gate.request_capacity() == 16 + 16 * left
                    await eventually(lambda: len(env.manager.members) == left)
                assert scope.ceiling() == MAX_REQUESTS
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_removed_connection_lowers_the_limit_while_its_requests_settle(monkeypatch):
    async def run():
        env = Env(monkeypatch, rtt=.002)
        await env.wire.config_reply()
        gate = env.gate
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                routes = await pooled(env)
                for route in routes.routes.values():
                    route.limit = 16
                env.wire.rtt = .05
                tasks = [asyncio.create_task(env.client._call(env.client._sender, request(1))) for _ in range(60)]
                await eventually(lambda: len(env.wire.active) == 32)
                assert gate._reserved == 32 and sum(map(len, gate._queue.values())) == 28
                extra = env.manager.members[0]
                env.manager._drain(extra, "test")
                assert gate.request_capacity() == 16
                # Nothing more goes out before the total is below 16 again.
                started = sum(env.wire.counts.values())
                while gate._reserved > 16:
                    assert sum(env.wire.counts.values()) == started
                    await asyncio.sleep(0)
                await eventually(lambda: sum(env.wire.counts.values()) > started)
                assert all(result.bytes == b"x" * B for result in await asyncio.gather(*tasks))
                assert env.wire.counts[extra.sender] == 17 and not extra.sender.is_connected()
                assert env.settled()
        finally:
            await env.wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True])
def test_file_uses_the_added_capacity_and_survives_its_loss(tmp_path, monkeypatch, monitored):
    async def run():
        env = Env(monkeypatch, 160 * 1024 * 1024 + 3, rtt=.06)
        await env.wire.config_reply()
        limiter = SharedSpeedLimiter()
        governor = limiter.bind_auto_throttle(log=lambda _: None)
        governor.set_transport_ceiling(2, 1, env.client)
        governor.configure(0, True)
        flow = MonitorFlow(MonitorPause(), limiter, lambda: governor.effective_chunks) if monitored else None
        task = asyncio.create_task(downloader._download_one(
            env.client, make_message(len(env.data), 1), tmp_path, "pool", skip_existing=False,
            stats=downloader.DownloadStats(), monitor_flow=flow, chunk_concurrency=1))
        try:
            # Verify that the actual in-flight window exceeds single-line
            # capacity with several usable extras, then drop them while live.
            # Absolute peak >40 depends on CPU/disk pacing and can miss the
            # fault-injection point even when all eight connections work.
            def enough_active():
                active_senders = {sender for sender, _ in env.wire.active}
                return len(active_senders.intersection(env.extras())) >= 2 and len(env.wire.active) > MAX_REQUESTS
            await reached(lambda: enough_active() or task.done())
            assert not task.done(), (env.wire.peak, task)
            assert enough_active()
            for a in tuple(env.manager.members):
                env.wire.drop(a.sender)
            await eventually(lambda: not env.manager.members)
            assert env.gate.request_capacity() == MAX_REQUESTS
            await reached(lambda: len(env.wire.active) <= MAX_REQUESTS)
            assert env.same(await asyncio.wait_for(task, 30))
            assert sorted(env.wire.served) == list(range(0, len(env.data), B)) and env.settled()
        finally:
            await env.wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True])
def test_single_connection_keeps_its_old_limit(tmp_path, monkeypatch, monitored):
    async def run():
        env = Env(monkeypatch, 40 * 1024 * 1024 + 3, cfg=config(endpoints()[:1]), rtt=.02)
        await env.wire.config_reply()
        limiter = SharedSpeedLimiter()
        flow = MonitorFlow(MonitorPause(), limiter, lambda: 1) if monitored else None
        try:
            result = await asyncio.wait_for(downloader._download_one(
                env.client, make_message(len(env.data), 1), tmp_path, "one", skip_existing=False,
                stats=downloader.DownloadStats(), monitor_flow=flow, chunk_concurrency=1), 30)
            assert env.same(result) and env.wire.peak == MAX_REQUESTS and env.wire.aux_connects == 0
            assert sorted(env.wire.served) == list(range(0, len(env.data), B))
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_speed_limit_or_lowered_governor_adds_no_connection(monkeypatch):
    async def run():
        env = Env(monkeypatch, rtt=.002)
        await env.wire.config_reply()
        try:
            for controls in ({"rate": lambda: 1024 * 1024}, {"cap": lambda: 8}, {"remaining": lambda: 1024 * 1024}):
                controls = {"remaining": lambda: 32 * 1024 * 1024, **controls}
                with media_transport_scope(env.client, summary=True, **controls):
                    for _ in range(3):
                        warm(env.client)
                        await env.client._call(env.client._sender, request(1))
                    assert not env.manager.members
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                warm(env.client)
                await env.client._call(env.client._sender, request(1))
                assert env.manager.members
        finally:
            await env.wire.close()
    asyncio.run(run())


def test_private_short_flood_allows_siblings_but_not_new_connections(monkeypatch):
    from telethon.tl.core import RpcResult
    async def run():
        env = Env(monkeypatch, 1024 * 1024, rtt=.003)
        env.client.flood_sleep_threshold = 60
        await env.wire.config_reply()
        original = env.wire.reply
        flooded = False
        async def reply(sender, state, raw, aux):
            nonlocal flooded
            if not aux and not flooded:
                flooded = True
                await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(
                    state.msg_id, None, types.RpcError(420, "FLOOD_WAIT_15"))))
            else:
                await original(sender, state, raw, aux)
        env.wire.reply = reply
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                waiting = asyncio.create_task(env.client._call(env.client._sender, request(1)))
                await eventually(lambda: env.gate._held == 1)
                for i in range(1, 8):
                    result = await env.client._call(env.client._sender, request(1, i * B))
                    assert result.bytes == env.data[i * B:(i + 1) * B]
                assert not waiting.done() and env.gate._held == 1
                assert env.client._tgdl_media_waits.has_any_wait()
                assert not env.client._tgdl_media_waits.has_active_wait()
                assert env.wire.aux_connects == 0 and not env.manager.members
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)
        finally:
            await env.wire.close()
    asyncio.run(run())


@pytest.mark.parametrize("trial_already_packed", [False, True])
def test_dial_or_trial_before_private_wait_never_activates_route_until_wait_expires(monkeypatch, trial_already_packed):
    from telethon.tl.core import RpcResult
    async def run():
        env = Env(monkeypatch, 16 * B, rtt=.003)
        env.client.flood_sleep_threshold = 60
        await env.wire.config_reply()
        warm(env.client)
        original = env.wire.reply
        primary_entered, allow_flood = asyncio.Event(), asyncio.Event()
        trial_entered, allow_trial = asyncio.Event(), asyncio.Event()
        async def reply(sender, state, raw, aux):
            if not aux and not primary_entered.is_set():
                primary_entered.set()
                await allow_flood.wait()
                env.wire.active.pop((sender,state.msg_id), None)
                await sender._handle_rpc_result(SimpleNamespace(obj=RpcResult(
                    state.msg_id, None, types.RpcError(420, "FLOOD_WAIT_1"))))
            elif aux and not trial_entered.is_set():
                trial_entered.set()
                await allow_trial.wait()
                await original(sender,state,raw,aux)
            else:
                await original(sender,state,raw,aux)
        env.wire.reply = reply
        try:
            with media_transport_scope(env.client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                waiting = asyncio.create_task(env.client._call(env.client._sender, request(1)))
                await eventually(lambda: primary_entered.is_set() and opened(env.manager))
                a = env.manager.members[0]
                trial = None
                if trial_already_packed:
                    trial = asyncio.create_task(env.client._call(env.client._sender, request(1, B)))
                    await asyncio.wait_for(trial_entered.wait(), 1)
                allow_flood.set()
                await eventually(lambda: env.gate._held == 1)
                allow_trial.set()
                if trial is not None:
                    assert (await trial).bytes == env.data[B:2*B]
                for i in range(2,6):
                    assert (await env.client._call(env.client._sender, request(1, i*B))).bytes == env.data[i*B:(i+1)*B]
                assert not a.ready and env.gate._held == 1 and env.gate.request_capacity() == MAX_REQUESTS
                assert env.wire.counts.get(a.sender,0) == int(trial_already_packed)
                assert (await asyncio.wait_for(waiting, 3)).bytes == env.data[:B]
                assert not env.client._tgdl_media_waits.has_any_wait()
                # The connection becomes eligible again without resetting
                # its proof or remaining disabled forever.
                assert (await env.client._call(env.client._sender, request(1, 6*B))).bytes == env.data[6*B:7*B]
                await eventually(lambda: a.ready)
        finally:
            allow_trial.set();allow_flood.set()
            await env.wire.close()
    asyncio.run(run())


def test_eight_real_provider_routes_pack_128_requests_without_disk_pacing(monkeypatch):
    """Warm actual provider, then hold wire replies to exercise the full gate."""
    async def run():
        env=Env(monkeypatch,rtt=.002)
        await env.wire.config_reply()
        held=[]
        original=env.wire.schedule
        tasks=[]
        try:
            with media_transport_scope(env.client,summary=True,remaining=lambda:32*1024*1024) as scope:
                routes=await pooled(env,7)
                assert env.wire.aux_connects==7 and len(env.extras())==7
                for route in routes.routes.values():
                    route.limit=16
                env.gate._sync_capacity()
                assert scope.ceiling()==MAX_DC_REQUESTS==128
                env.wire.peak=env.wire.peak_bytes=0
                env.wire.schedule=lambda *args:held.append(args)
                tasks=[asyncio.create_task(env.client._call(env.client._sender,request(1)))
                       for _ in range(140)]
                await reached(lambda:len(env.wire.active)==128 and len(held)==128)
                assert env.gate._reserved==env.gate._packed==128
                assert env.gate._bytes==128*B==16*1024*1024
                assert all(sum(sender is link for sender,msgid in env.wire.active)==16
                           for link in env.wire.links)
                assert all(len([state for state in sender._pending_state.values()
                                if state.future in sender._tgdl_native_media_futures])==16
                           for sender in env.wire.links)
                assert sum(map(len,env.gate._queue.values()))==12
                assert env.wire.peak==128 and env.wire.peak_bytes==128*B
                env.wire.schedule=original
                for args in held:
                    original(*args)
                assert all(result.bytes==b"x"*B for result in await asyncio.wait_for(asyncio.gather(*tasks),5))
                assert env.settled() and not env.wire.active
        finally:
            env.wire.schedule=original
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            await env.wire.close()
    asyncio.run(run())
