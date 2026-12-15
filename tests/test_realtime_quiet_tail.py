"""Silent terminal misses: synthetic loop time, offline Telegram, actual SQLite."""
import asyncio
import threading
import time
from contextlib import asynccontextmanager, closing
from copy import copy
from types import SimpleNamespace

import pytest
from telethon import TelegramClient
from telethon.errors import (
    ChannelPrivateError, FloodPremiumWaitError, FloodWaitError, NetworkMigrateError, ServerError, UserMigrateError,
)
from telethon.sessions import MemorySession
from telethon.tl.functions.messages import GetHistoryRequest
from telethon.tl.types import Channel, ChatPhotoEmpty, InputPeerChannel
from telethon.tl.types.messages import ChannelMessages

from tests.test_realtime_cursor_replay import worker
from tests.test_realtime_ingest import OLD, PEER, FakeTelegram, item, pending, photo, wait_for
from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER as DOWNLOAD_PEER, OfflineTelegram, eventually, payload, post, published_photos,
)
from tests.test_realtime_push_dispatch import LIVE
from tests.test_realtime_reconnect_dispatch import coordinator
from tests.test_realtime_terminal_recovery import (
    OfflineAccount, check_one_registration, connect_ok, fake_wire, worker as recovery_worker,
)
from tgdl import client as client_module, realtime
from tgdl.client import DiagnosticTelegramClient
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.slots import SlotCoordinator, make_plan


@pytest.fixture
def ledger(tmp_path):
    with closing(DownloadHistory(tmp_path / "tgdl_download_history.sqlite3")) as history:
        yield history


def clock(monkeypatch):
    """Advance the scheduler, not SQLite leases, file timestamps or other loops."""
    loop = asyncio.get_running_loop()
    original, offset = loop.time, 0
    monkeypatch.setattr(loop, "time", lambda: original() + offset)

    async def advance(seconds):
        nonlocal offset
        offset += seconds
        # Let expired timers, their waiters and immediate fake RPCs run.
        for _ in range(16):
            await asyncio.sleep(0)
        await asyncio.sleep(0.001)

    return advance


def cursor(ledger, peer=PEER, account=ACCOUNT):
    return ledger.realtime_cursor(account, peer, "subscription")


@asynccontextmanager
async def watching(ledger, client, *, peers=(PEER,), account=ACCOUNT, **options):
    rows = [dict(item(), peer_id=p, target=f"@photos_{p}") for p in peers]
    for peer in peers:
        ledger.start_realtime(account, peer, "subscription", 50)
    slots = SlotCoordinator()
    slots.configure(make_plan([(account, len(rows), rows)]))
    service = realtime.RealtimeMonitor(
        client, ledger, account, log=lambda _: None, write_guard=slots.realtime_write_guard,
        on_push=lambda *_: None, **options,
    )
    service.update(rows)
    try:
        await wait_for(lambda: service.ready_peers == set(peers))
        client.calls.clear()
        yield service
    finally:
        await asyncio.wait_for(service.close(), 3)
        assert not client.handlers and not client.reconnects


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("state", ["readable", "gone-before-probe", "gone-before-download"])
def test_silent_terminal_miss_reaches_an_ordinary_worker_only_if_readable(
    tmp_path, monkeypatch, ledger, owner, state,
):
    async def run():
        advance = clock(monkeypatch)
        probes = []

        class Client(OfflineTelegram):
            async def iter_messages(self, entity, **kwargs):
                if kwargs.get("reverse") and kwargs.get("limit") == 1:
                    assert entity is GROUP
                    probes.append(kwargs)
                    if 5 in self.server:
                        message = self.server[5]
                        if state == "gone-before-download":
                            del self.server[5]
                        yield message
                    return
                async for message in super().iter_messages(entity, **kwargs):
                    yield message

        client = Client({})
        async with worker(tmp_path, monkeypatch, ledger, client, owner, coordinator(owner)) as ready:
            await eventually(lambda: DOWNLOAD_PEER in ready)
            client.server[5] = post(5)  # Intentionally no push, reconnect or later ID.
            await advance(280)
            assert not probes
            if state == "gone-before-probe":
                del client.server[5]
            await advance(30)
            assert probes == [dict(reverse=True, min_id=4, limit=1)]
            assert not ready.candidates() and DOWNLOAD_PEER in ready
            if state == "gone-before-probe":
                assert ledger.realtime_cursor(owner, DOWNLOAD_PEER, "live") == 4
                assert not ledger.pending_count() and not client.lookups
            else:
                await eventually(lambda: client.lookups and not ledger.active_claims())
                assert client.lookups == [5]  # Not a new speculative push.
                assert ledger.realtime_cursor(owner, DOWNLOAD_PEER, "live") == 5
            if state == "readable":
                assert client.downloads == [5] and ledger.contains(DOWNLOAD_PEER, 5)
                assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]
            else:
                assert not client.downloads and not ledger.contains(DOWNLOAD_PEER, 5)
                assert not published_photos(tmp_path)
                if state == "gone-before-download":
                    assert ledger.pending_count() == 1
                    assert not ledger.pending_for_peer(DOWNLOAD_PEER, account_id=owner)

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
def test_unverified_recovery_cannot_probe_and_verified_rehook_can(
    fake_wire, tmp_path, monkeypatch, owner,
):
    async def run(ledger):
        advance = clock(monkeypatch)
        monkeypatch.setattr(client_module, "_MONITOR_RECONNECT_TIMEOUT", 1200.0)
        verifying, release = asyncio.Event(), asyncio.Event()
        entity = copy(GROUP)
        entity.access_hash = 1
        probes = []

        class Account(OfflineAccount):
            def open_transport(self):
                receipt = super().open_transport()
                self._sender._send_loop_handle = asyncio.get_running_loop().create_future()
                self._sender._recv_loop_handle = asyncio.get_running_loop().create_future()
                return receipt

            async def get_entity(self, peer):
                assert await super().get_entity(peer) is GROUP
                return entity

            async def iter_messages(self, peer, **kwargs):
                assert peer is entity
                async for message in super().iter_messages(GROUP, **kwargs):
                    yield message

            async def get_messages(self, peer, *, ids):
                assert peer is entity
                return await super().get_messages(GROUP, ids=ids)

            def _send(self, request):
                if not isinstance(request, GetHistoryRequest):
                    return super()._send(request)
                assert self.is_connected() and request.peer.channel_id == DOWNLOAD_PEER
                probes.append((request.offset_id, request.limit))
                rows = [message for mid, message in sorted(self.transport.server.items())
                        if mid >= request.offset_id]
                outcome = asyncio.get_running_loop().create_future()
                outcome.set_result(ChannelMessages(1, len(rows), rows[:request.limit], [], [], []))
                return outcome

        async def identity_step():
            verifying.set()
            await release.wait()

        client = Account(owner)
        client.identity_step = identity_step
        client.connect_steps.append(connect_ok)
        # Match the persisted channel normalization on the attached-account path.
        rows = [dict(LIVE, realtime_backfill=False)]
        async with recovery_worker(tmp_path, ledger, monkeypatch, client, owner, rows=rows) as control:
            old_binding = control.ready.lookup_context(DOWNLOAD_PEER)
            assert old_binding is not None
            try:
                client.drop(ConnectionError("Offline terminal loss before quiet checking"))
                await asyncio.wait_for(verifying.wait(), 1.8)
                assert client.is_connected() and client.monitor_recovery_unverified()
                await advance(310)
                assert not probes and control.ready.lookup_context(DOWNLOAD_PEER) is None
                assert ledger.realtime_cursor(owner, DOWNLOAD_PEER, "live") == 4
            finally:
                release.set()

            await eventually(lambda: DOWNLOAD_PEER in control.ready)
            assert not client.monitor_recovery_unverified()
            assert control.ready.lookup_context(DOWNLOAD_PEER) is not old_binding
            check_one_registration(client)
            client.transport.server[5] = post(5)  # Missed push on the verified new connection.
            await advance(310)
            try:
                await eventually(lambda: ledger.contains(DOWNLOAD_PEER, 5))
            except asyncio.TimeoutError:
                pytest.fail(f"Recovered monitor did not save the tail: {probes}, {control.logs}, "
                            f"cursor={ledger.realtime_cursor(owner, DOWNLOAD_PEER, 'live')}, "
                            f"pending={ledger.pending_count()}, lookups={client.transport.lookups}")
            assert probes == [(5, 1)] and client.transport.lookups == [5]
            assert client.transport.downloads == [5]
            assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]

    with closing(DownloadHistory(fake_wire)) as ledger:
        asyncio.run(run(ledger))


def test_real_telethon_pager_is_limited_to_one_request_and_one_proven_id(ledger, monkeypatch):
    class Paged(FakeTelegram):
        # No Telegram client, credentials or socket: bind only the library iterator.
        iter_messages = TelegramClient.iter_messages
        _self_id, _mb_entity_cache = -1, {}

        async def get_input_entity(self, entity):
            return InputPeerChannel(entity.id, 1)

        async def __call__(self, request):
            assert isinstance(request, GetHistoryRequest)
            self.requests.append((request.peer.channel_id, request.offset_id, request.limit))
            # A short ChannelMessages page can make Telethon request another page
            # in the same iter_messages call when its limit exceeds one.
            rows = [self.posts[mid] for mid in sorted(self.posts) if mid >= request.offset_id]
            return ChannelMessages(1, len(rows), rows[:1], [], [], [])

    async def run():
        advance = clock(monkeypatch)
        client = Paged()
        async with watching(ledger, client):
            client.requests.clear()
            client.posts.update({mid: photo(mid) for mid in (51, 52, 500)})
            await advance(310)
            assert client.requests == [(PEER, 51, 1)]
            await wait_for(lambda: cursor(ledger) == 51)
            assert pending(ledger) == [51]
            await advance(310)
            await wait_for(lambda: cursor(ledger) == 52)
            assert client.requests == [(PEER, 51, 1), (PEER, 52, 1)]
            assert pending(ledger) == [51, 52]

    asyncio.run(run())


class Channels(FakeTelegram):
    async def get_entity(self, peer):
        return Channel(peer.channel_id, "Photos", ChatPhotoEmpty(), OLD, broadcast=True)

    async def iter_messages(self, entity, **kwargs):
        if kwargs.get("reverse"):
            self.requests.append(entity.id)
        async for message in super().iter_messages(entity, **kwargs):
            yield message


def test_account_budget_rotates_peers_and_backs_off_empty_reads(ledger, monkeypatch):
    async def run():
        advance = clock(monkeypatch)
        client, other = Channels(), Channels()
        peers = PEER, PEER + 1, PEER + 2
        async with watching(ledger, client, peers=peers), watching(ledger, other, account="other"):
            await advance(310)
            assert len(client.requests) == 1 and other.requests == [PEER]
            for count in (1, 2):
                await advance(40)
                assert len(client.requests) == count
                await advance(30)
                assert len(client.requests) == count + 1
            assert set(client.requests) == set(peers)
            assert len(client.calls) == 3  # No extra tail fetch for any channel.
            await advance(420)  # 560 s after the first empty response.
            assert len(client.requests) == 3 and len(other.requests) == 1
            await advance(60)
            assert client.requests[3:] == client.requests[:1]
            assert other.requests == [PEER, PEER]
            await advance(1150)
            assert len(other.requests) == 2
            await advance(60)
            assert len(other.requests) == 3
            await advance(1210)  # Exponential idle delay is capped at 4x.
            assert len(other.requests) == 4
            assert not ledger.pending_count() and cursor(ledger) == 50

    asyncio.run(run())


def test_traffic_and_witnessed_gap_take_precedence_over_quiet_probe(ledger, monkeypatch):
    async def run():
        advance = clock(monkeypatch)
        client = FakeTelegram()
        async with watching(ledger, client) as service:
            for mid in range(51, 54):
                await advance(270)
                await client.emit(photo(mid))
                await wait_for(lambda: service._peers[PEER].cursor == mid)
            assert not client.calls  # More than two nominal quiet intervals.
            await advance(270)
            client.posts[54] = photo(54)
            await client.emit(photo(55))
            await wait_for(lambda: 55 in pending(ledger) and not service._peers[PEER].pushes)
            await advance(0)
            await advance(40)  # Past the old quiet deadline, before the gap settles.
            assert not client.calls and cursor(ledger) == 53
            await advance(30)
            await wait_for(lambda: cursor(ledger) == 55)
            assert pending(ledger) == list(range(51, 56))
            assert client.calls == [dict(limit=1), dict(reverse=True, min_id=53, max_id=56)]

    asyncio.run(run())


@pytest.mark.parametrize("action", ["remove", "drain", "lost-ownership", "disconnect"])
def test_inactive_listener_has_no_probe(ledger, monkeypatch, action):
    async def run():
        advance = clock(monkeypatch)
        client, owns = FakeTelegram(), True
        async with watching(ledger, client, is_current=lambda _: owns) as service:
            client.posts[51] = photo(51)
            if action == "lost-ownership":
                owns = False
            elif action == "disconnect":
                client.connected = False
                client.disconnected.set_result(None)
                await wait_for(lambda: not service.ready_peers)
            elif action == "drain":
                service.drain()
            else:
                service.update([])
            await advance(3600)
            assert not client.calls and cursor(ledger) == 50 and not ledger.pending_count()

    asyncio.run(run())


@pytest.mark.parametrize("error", [FloodWaitError, FloodPremiumWaitError])
def test_flood_stops_other_quiet_probes_but_not_local_pushes(ledger, monkeypatch, error):
    async def run():
        advance = clock(monkeypatch)
        client, peers = Channels(), (PEER, PEER + 1)

        async def limited(_kwargs):
            raise error(request=None, capture=900)

        async with watching(ledger, client, peers=peers) as service:
            client.before_window = limited
            await advance(310)
            assert len(client.requests) == 1
            client.before_window = None
            await advance(800)
            assert len(client.requests) == 1 and service.ready_peers == set(peers)
            assert not ledger.pending_count() and cursor(ledger) == 50
            first = client.requests[0]
            await client.emit(photo(51, peer=first), remember=False)
            await wait_for(lambda: service._peers[first].cursor == 51 and not service._peers[first].pushes)
            await advance(115)
            assert len(client.requests) == 2 and set(client.requests) == set(peers)

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["denied", "network", "wrong-peer", "sqlite"])
def test_unverified_or_incomplete_read_cannot_checkpoint(ledger, monkeypatch, failure):
    async def run():
        advance = clock(monkeypatch)
        client = FakeTelegram()
        async with watching(ledger, client) as service:
            client.posts[51] = photo(51, peer=PEER + 1 if failure == "wrong-peer" else PEER)

            async def before_read(_kwargs):
                if failure == "denied":
                    raise ChannelPrivateError(request=None)
                if failure == "network":
                    raise OSError("lost response")

            client.before_window = before_read
            if failure == "sqlite":
                def interrupted(*args, **kwargs):
                    raise OSError("failed checkpoint")

                monkeypatch.setattr(ledger, "commit_realtime", interrupted)
            await advance(310)
            assert len(client.calls) == 1
            await advance(30)
            assert cursor(ledger) == 50 and not ledger.pending_count()
            if failure == "denied":
                assert not service.ready_peers
                await advance(240)
                assert len(client.calls) == 1  # No immediate permission retry.
            elif failure == "network":
                assert PEER in service.ready_peers
                await client.emit(photo(51))
                await wait_for(lambda: pending(ledger) == [51])

    asyncio.run(run())


@pytest.mark.parametrize("action", [
    "timeout", "remove", "reconnect", "lost-ownership", "transport", "socket-lost", "sender-lost",
    "unverified-recovery", "push",
])
def test_inflight_quiet_read_is_fenced_and_cancellable(ledger, monkeypatch, action):
    async def run():
        advance = clock(monkeypatch)
        client, owns = FakeTelegram(), True
        unverified = False
        client.monitor_recovery_unverified = lambda: unverified
        entered, released, cancelled = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def stall(_kwargs):
            entered.set()
            try:
                await released.wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise

        async with watching(ledger, client, is_current=lambda _: owns) as service:
            client._sender = SimpleNamespace(
                _connection=SimpleNamespace(_connected=True), _send_loop_handle=object(), _recv_loop_handle=object(),
            )
            client.before_window = stall
            client.posts[51] = photo(51)
            await advance(310)
            assert entered.is_set() and PEER in service.ready_peers
            if action == "timeout":
                await advance(20)
                assert cancelled.is_set() and PEER in service.ready_peers
            elif action == "remove":
                service.update([])
                await asyncio.wait_for(cancelled.wait(), 2)
            elif action == "reconnect":
                async def new_session(_kwargs):
                    client.posts.clear()  # Old data is not readable on the new binding.

                client.before_tail = new_session
                client.reconnect()
                assert not service.ready_peers
                released.set()
                await wait_for(lambda: PEER in service.ready_peers)
            elif action in {"transport", "socket-lost", "sender-lost"}:
                if action == "socket-lost":
                    client._sender._connection = None
                else:
                    client._sender._send_loop_handle = object() if action == "transport" else None
                released.set()
            elif action == "lost-ownership":
                owns = False
                released.set()
            elif action == "unverified-recovery":
                # is_connected and the same sender can still look healthy
                # while the account's replacement wire is being verified.
                unverified = True
                released.set()
            else:
                # A real push wins even while the optional history RPC is stalled.
                await client.emit(photo(51))
                await wait_for(lambda: pending(ledger) == [51])
                released.set()
            await advance(1)
            saved = action == "push"
            assert cursor(ledger) == (51 if saved else 50)
            assert pending(ledger) == ([51] if saved else [])

    asyncio.run(run())


@pytest.mark.parametrize("state", ["claimed", "saved", "cooldown"])
def test_tail_discovery_preserves_a_sibling_accounts_existing_work(
    tmp_path, ledger, monkeypatch, state,
):
    async def run():
        advance = clock(monkeypatch)
        client = FakeTelegram()
        async with watching(ledger, client):
            client.posts[51] = photo(51)
            sibling = "other"
            ledger.start_realtime(sibling, PEER, "other-epoch", 50)
            entry = PendingMedia(PEER, 51, "@photos", "Photos", "photo", "other")
            ledger.commit_realtime(sibling, PEER, "other-epoch", 51, [entry])
            if state == "saved":
                assert ledger.mark_saved(PEER, 51, "photo", tmp_path / "moved.jpg")
            elif state == "claimed":
                token = ledger.try_claim(sibling, PEER, 51)
                assert token is not None
            else:
                ledger.defer_realtime_push(ACCOUNT, PEER, 51, 3600)
            await advance(310)
            assert len(client.calls) == 1
            await wait_for(lambda: cursor(ledger) == 51)
            assert ledger.realtime_cursor(sibling, PEER, "other-epoch") == 51
            assert ledger.pending_count() == (0 if state == "saved" else 1)
            if state == "claimed":
                assert ledger.owns_claim(sibling, PEER, 51, token=token)
                assert ledger.release_claim(sibling, PEER, 51, token=token)
            elif state == "cooldown":
                assert not pending(ledger) and pending(ledger, account=sibling) == [51]
            else:
                assert ledger.contains(PEER, 51)

    asyncio.run(run())


def test_a_flood_in_regular_refresh_also_gates_other_quiet_reads(ledger, monkeypatch):
    async def run():
        advance = clock(monkeypatch)
        other = PEER + 1

        class Revalidating(Channels):
            blocked = False

            async def iter_messages(self, entity, **kwargs):
                if self.blocked and entity.id == PEER and not kwargs.get("reverse"):
                    raise FloodWaitError(request=None, capture=900)
                async for entry in super().iter_messages(entity, **kwargs):
                    yield entry

        client = Revalidating()
        async with watching(ledger, client, peers=(PEER, other)) as service:
            client.blocked = True
            client.reconnect()
            await wait_for(lambda: service.ready_peers == {other})
            await advance(500)
            assert not client.requests and cursor(ledger, other) == 50
            client.blocked = False
            await advance(410)
            await wait_for(lambda: PEER in service.ready_peers)
            # Revalidation can preempt a probe due on the same loop turn.
            if not client.requests:
                await advance(310)
            assert other in client.requests

    asyncio.run(run())


def test_reconnect_while_sqlite_write_is_queued_cannot_relabel_old_data(ledger, monkeypatch):
    async def run():
        advance = clock(monkeypatch)
        entered, resume = threading.Event(), threading.Event()
        client = FakeTelegram()
        commit = ledger.commit_realtime

        def blocked(*args, **kwargs):
            entered.set()
            assert resume.wait(4)
            return commit(*args, **kwargs)

        async with watching(ledger, client) as service:
            monkeypatch.setattr(ledger, "commit_realtime", blocked)
            client.posts[51] = photo(51)
            try:
                await advance(310)
                assert len(client.calls) == 1
                await wait_for(entered.is_set)
                client.posts.clear()
                client.reconnect()
                assert not service.ready_peers
            finally:
                resume.set()
            await wait_for(lambda: PEER in service.ready_peers)
            assert cursor(ledger) == 50 and not pending(ledger)
            await client.emit(photo(51))
            await wait_for(lambda: pending(ledger) == [51])

    asyncio.run(run())


@pytest.mark.parametrize("lane", ["quiet", "push"])
def test_terminal_then_remove_joins_realtime_writer_before_closing_ledger(ledger, monkeypatch, lane):
    async def run():
        advance = clock(monkeypatch)
        client = FakeTelegram()
        entered, release = threading.Event(), threading.Event()
        outcomes = []
        commit = ledger.commit_realtime

        def blocked_write(*args, **kwargs):
            entered.set()
            assert release.wait(5), "Test did not release the SQLite writer"
            outcomes.append(commit(*args, **kwargs))
            return outcomes[-1]

        async with watching(ledger, client) as service:
            monkeypatch.setattr(ledger, "commit_realtime", blocked_write)
            closer = None
            try:
                if lane == "quiet":
                    client.posts[51] = photo(51)
                    await advance(310)
                else:
                    await client.emit(photo(51))
                await wait_for(entered.is_set)

                # First the connection watcher cancels the owner; then
                # listener removal cancels it again while it joins the writer.
                client.connected = False
                client.disconnected.set_exception(ConnectionError("Offline terminal loss"))
                await wait_for(lambda: service._disconnected)
                await asyncio.sleep(0)
                service.update([])
                closer = asyncio.create_task(service.close())
                await asyncio.sleep(.025)
                assert not closer.done(), "Ledger owner exited while its SQLite writer was still running"
                assert not outcomes and cursor(ledger) == 50
            finally:
                release.set()
                if closer is not None:
                    await asyncio.wait_for(closer, 2)
                await wait_for(lambda: bool(outcomes))
            assert outcomes == [(0, None)]
            assert not pending(ledger) and cursor(ledger) == 50

    asyncio.run(run())


@pytest.mark.parametrize("blocked", [
    "transport", "retrying", "pending-reconnect", "closed-loop", "lost-socket", "no-socket", "no-sender",
    "flood", "unauthorized", "unverified-recovery", "left",
])
def test_cached_transport_and_membership_state_can_veto_a_probe(
    ledger, monkeypatch, blocked,
):
    async def run():
        advance = clock(monkeypatch)
        client = FakeTelegram()
        unverified = False
        client.monitor_recovery_unverified = lambda: unverified
        async with watching(ledger, client):
            client.posts[51] = photo(51)
            client.connected = blocked != "transport"
            client._sender = SimpleNamespace(
                _reconnecting=blocked == "retrying", _recv_loop_handle=object(),
                _send_loop_handle=None if blocked == "no-sender" else object(),
            )
            if blocked == "pending-reconnect":
                client._sender._reconnect_task = asyncio.get_running_loop().create_future()
            if blocked == "closed-loop":
                client._sender._recv_loop_handle = asyncio.get_running_loop().create_future()
                client._sender._recv_loop_handle.set_result(None)
            if blocked == "no-socket":
                client._sender._connection = None
            else:
                client._sender._connection = SimpleNamespace(_connected=blocked != "lost-socket")
            client._flood_waited_requests = {1: time.time() + 600} if blocked == "flood" else {}
            client._authorized = blocked != "unauthorized"
            unverified = blocked == "unverified-recovery"
            client.entity.left = blocked == "left"
            await advance(310)
            assert not client.calls and not client.requests and cursor(ledger) == 50
            client.connected = client._authorized = True
            unverified = False
            client._sender = SimpleNamespace(
                _connection=SimpleNamespace(_connected=True), _send_loop_handle=object(), _recv_loop_handle=object(),
            )
            client.entity.left = False
            client._flood_waited_requests.clear()
            await advance(310)
            assert len(client.calls) == 1
            await wait_for(lambda: pending(ledger) == [51])

    asyncio.run(run())


@pytest.mark.parametrize("error", [None, ServerError, NetworkMigrateError, UserMigrateError, FloodWaitError])
def test_quiet_probe_does_not_retry_or_migrate_the_shared_client(ledger, monkeypatch, error):
    """Run the real Telethon _call loop, but with only a local in-memory transport."""
    async def run():
        advance = clock(monkeypatch)
        client = DiagnosticTelegramClient(MemorySession(), 1, "offline", request_retries=2)
        entity = Channel(PEER, "Photos", ChatPhotoEmpty(), OLD, broadcast=True, access_hash=1)
        sends, switches, checks = [], [], []
        client.calls = []
        client.handlers, client.reconnects = client._event_builders, client._tgdl_reconnect_callbacks

        async def get_entity(_peer):
            return entity

        async def migrate(dc):
            switches.append(dc)

        async def verify():
            checks.append(True)
            return False

        def send(request, ordered=False):
            future = asyncio.get_running_loop().create_future()
            # Telethon mutates offset_id after consuming a result; record wire values now.
            sends.append((type(request), request.peer.channel_id, request.offset_id, request.limit))
            if request.offset_id and error and len(sends) == 1:
                exc = error(request, "busy") if error is ServerError else error(request, capture=2)
                future.set_exception(exc)
            else:
                rows = [photo(51)] if request.offset_id else []
                future.set_result(ChannelMessages(1, len(rows), rows, [], [], []))
            return future

        client.get_entity, client.is_user_authorized, client._switch_dc = get_entity, verify, migrate
        client._authorized = True
        client._sender = sender = SimpleNamespace(
            is_connected=lambda: True, disconnected=asyncio.get_running_loop().create_future(),
            send=send, _reconnecting=False, _send_loop_handle=object(), _recv_loop_handle=object(),
            _connection=SimpleNamespace(_connected=True),
        )
        client._tgdl_observe_sender(sender)
        settings = client._request_retries, client.flood_sleep_threshold, sender.send
        async with watching(ledger, client):
            sends.clear()  # Discard the ordinary startup query.
            await advance(310)
            await advance(3)  # Telethon retries server errors after two seconds.
            assert not switches and not checks and client._sender is sender
            assert settings == (client._request_retries, client.flood_sleep_threshold, sender.send)
            assert sends == [(GetHistoryRequest, PEER, 51, 1)]
            if error is None:
                await wait_for(lambda: cursor(ledger) == 51)
                assert pending(ledger) == [51]
            else:
                assert cursor(ledger) == 50 and not pending(ledger)

    asyncio.run(run())


@pytest.mark.parametrize("race", ["cancel-flood", "push-denied"])
def test_preemption_does_not_hide_server_limits_or_permission_loss(ledger, monkeypatch, race):
    async def run():
        advance = clock(monkeypatch)
        client, peers = Channels(), {PEER, PEER + 1}

        async def collide(_kwargs):
            if race == "push-denied":
                other, = peers - {client.requests[0]}
                await client.emit(photo(51, peer=other), remember=False)
                raise ChannelPrivateError(request=None)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise FloodWaitError(request=None, capture=900)

        async with watching(ledger, client, peers=sorted(peers)) as service:
            client.before_window = collide
            await advance(310)
            assert len(client.requests) == 1
            first = client.requests[0]
            await advance(20)  # A stalled probe is cancelled at 15 s.
            client.before_window = None
            assert cursor(ledger, first) == 50
            if race == "push-denied":
                assert service.ready_peers == peers - {first}
                other, = peers - {first}
                await wait_for(lambda: cursor(ledger, other) == 51)
            else:
                await advance(70)
                assert client.requests == [first] and service.ready_peers == peers

    asyncio.run(run())


@pytest.mark.parametrize("next_result", ["late-push", "empty", "same"])
def test_sparse_response_enqueues_only_the_known_id_until_confirmed(ledger, monkeypatch, next_result):
    async def run():
        advance = clock(monkeypatch)
        client = FakeTelegram()
        async with watching(ledger, client) as service:
            client.posts[52] = photo(52)
            probe = dict(reverse=True, min_id=50, limit=1)
            await advance(310)
            assert client.calls == [probe]
            await wait_for(lambda: pending(ledger) == [52] and service._quiet_read is None)
            assert cursor(ledger) == 50
            if next_result == "late-push":
                await client.emit(photo(51))
                await wait_for(lambda: set(pending(ledger)) == {51, 52})
            else:
                if next_result == "empty":
                    client.posts.clear()
                await advance(310)
                assert client.calls == [probe, probe]
                await wait_for(lambda: service._quiet_read is None)
                assert cursor(ledger) == (52 if next_result == "same" else 50)
                assert pending(ledger) == [52]

    asyncio.run(run())


def test_quarantined_peer_with_unflushed_push_does_not_block_healthy_peer(ledger, monkeypatch):
    async def run():
        advance = clock(monkeypatch)
        client, peers = Channels(), (PEER, PEER + 1)

        async def denied(_kwargs):
            raise ChannelPrivateError(request=None)

        async with watching(ledger, client, peers=peers) as service:
            client.before_window = denied
            await advance(310)
            assert len(client.requests) == 1
            first = client.requests[0]
            healthy, = set(peers) - {first}
            assert service.ready_peers == {healthy}
            client.before_window = None
            # The blocked subscription has no verified entity or active flusher.
            await client.emit(photo(51, peer=first), remember=False)
            client.posts[51] = photo(51, peer=healthy)
            await advance(70)
            assert client.requests == [first, healthy]
            await wait_for(lambda: cursor(ledger, healthy) == 51)
            assert cursor(ledger, first) == 50 and ledger.pending_count() == 1

    asyncio.run(run())


@pytest.mark.parametrize("reconnect", [False, True])
def test_quiet_denial_invalidates_only_its_own_generation(ledger, monkeypatch, reconnect):
    async def run():
        advance = clock(monkeypatch)
        client = FakeTelegram()

        async def denied(_kwargs):
            if reconnect:
                client.reconnect()
            raise ChannelPrivateError(request=None)

        async with watching(ledger, client) as service:
            generation, entity = service._peers[PEER].generation, client.entity
            assert service.valid_push(PEER, generation, entity)
            client.before_window = denied
            await advance(310)
            assert client.calls and not service.valid_push(PEER, generation, entity)
            if not reconnect:
                assert not service.ready_peers
                client.before_window = None
                await advance(310)
            await wait_for(lambda: PEER in service.ready_peers)
            # get_entity() deliberately returns the same cached Channel on revalidation.
            assert not service.valid_push(PEER, generation, entity)
            assert cursor(ledger) == 50 and not ledger.pending_count()

    asyncio.run(run())
