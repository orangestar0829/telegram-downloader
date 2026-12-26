"""Terminal transport recovery on real monitor lifecycles, using no Telegram sockets."""
import asyncio
from datetime import datetime, timezone
import threading
import time
from collections import deque
from contextlib import AsyncExitStack, asynccontextmanager, closing
from types import SimpleNamespace

import pytest
from telethon import TelegramClient, errors, functions, types
from telethon.crypto import AuthKey
from telethon.network import MTProtoSender
from telethon.network.requeststate import RequestState
from telethon.sessions import MemorySession
from telethon.tl.alltlobjects import LAYER

from tests.test_realtime_lifecycle import (
    ACCOUNT, PEER, OfflineTelegram, eventually, make_app, post, published_photos, payload,
)
from tests.test_realtime_push_dispatch import LIVE
from tgdl import client as client_module, gui, multi_runtime
from tgdl.account_identity import AccountIdentity
from tgdl.accounts import Account, AccountRegistry
from tgdl.client import DiagnosticTelegramClient
from tgdl.history import DownloadHistory
from tgdl.media_transport import current_file_transport
from tgdl.monitor import save_channels
from tgdl.slots import SlotCoordinator, make_plan
from tgdl.stream_writer import StreamWriter


SECONDARY = "secondary"
RETRY_DELAYS = (0.035, 0.065, 0.09)
SETTLE = 0.44
PRODUCTION_RECONNECT_TIMEOUT = client_module._MONITOR_RECONNECT_TIMEOUT


class OfflineAccount(DiagnosticTelegramClient):
    """Retain real event callbacks and the sender's rotating disconnected Future."""

    def __init__(self, name):
        saved = MemorySession()
        saved.auth_key = AuthKey(bytes(range(256)))
        super().__init__(saved, 1, "offline")
        self._loop = asyncio.get_running_loop()
        self._authorized = True
        self.name = name
        self.user_id = 22 if name == SECONDARY else 11
        self._mb_entity_cache.set_self_user(self.user_id, False, 9876543)
        self._message_box.set_state(types.updates.State(1, 0, datetime.now(timezone.utc), 1, 0))
        self.identity_step = None
        self.identity_calls = 0
        self.raw_requests = []
        self.after_handshake = None
        self.simulate_handshake = False
        self.transport = OfflineTelegram({4: post(4)})
        self.connect_calls = []
        self.disconnect_calls = []
        self.connect_steps = deque()
        self.connected_receipts = []
        self.cancelled_attempts = 0
        self.normal_reconnects = 0
        self.resolutions = 0
        self.resolve_step = None
        self.handler_peak = 0
        self.reconnect_handler_peak = 0
        self.logged_out = False
        self._sender.disconnect = self._close_transport
        self._sender._test_owner = self  # The base sender dispatches to the offline wire below.
        self.open_transport()

    async def _close_transport(self):
        if self.is_connected():
            self.drop(None)

    def _send(self, request):
        assert self.is_connected()
        self.raw_requests.append(request)
        if not isinstance(request, functions.users.GetUsersRequest):
            outcome = self._loop.create_future()
            outcome.set_result(True)
            return outcome
        assert len(request.id) == 1 and isinstance(request.id[0], types.InputUserSelf)
        self.identity_calls += 1

        async def verify():
            if self.identity_step is not None:
                await self.identity_step()
            return [types.User(id=self.user_id, is_self=True)] if self._authorized else []

        return self._loop.create_task(verify())

    def open_transport(self):
        self._sender._connection = SimpleNamespace(_connected=True, _writer=None)
        self._sender._user_connected = True
        outcome = self._loop.create_future()
        self._sender._MTProtoSender__disconnected = outcome
        self.connected_receipts.append(outcome)
        return outcome

    def drop(self, reason):
        outcome = self.connected_receipts[-1]
        assert self.is_connected() and not outcome.done()
        self._sender._user_connected = False
        self._sender._connection = None
        if reason is None:
            outcome.set_result(None)
        else:
            outcome.set_exception(reason)

    async def get_me(self, *args, **kwargs):
        assert self.is_connected(), "Authorization must be checked on a connected transport"
        if self.session is None or not self._authorized:
            return None
        return SimpleNamespace(id=self.user_id, first_name=self.name)

    async def is_user_authorized(self):
        return await self.get_me() is not None

    async def get_entity(self, peer):
        assert self.is_connected(), "Channel resolution must be gated by transport"
        self.resolutions += 1
        if self.resolve_step is not None:
            await self.resolve_step()
        return await self.transport.get_entity(peer)

    async def iter_messages(self, *args, **kwargs):
        assert self.is_connected(), "No history query before restoring transport"
        async for message in self.transport.iter_messages(*args, **kwargs):
            yield message

    async def get_messages(self, *args, **kwargs):
        assert self.is_connected()
        return await self.transport.get_messages(*args, **kwargs)

    async def download_media(self, message, *, file, progress_callback):
        assert self.is_connected()
        if not isinstance(file, StreamWriter):
            return await self.transport.download_media(message, file=file, progress_callback=progress_callback)
        self.transport.downloads.append(message.id)
        data = payload(message.id)
        assert await file.write(data) == len(data)
        await progress_callback(len(data), len(data))
        return str(file.path)

    def add_event_handler(self, callback, event=None):
        super().add_event_handler(callback, event)
        self.handler_peak = max(self.handler_peak, len(self.list_event_handlers()))

    def add_reconnect_callback(self, callback):
        super().add_reconnect_callback(callback)
        self.reconnect_handler_peak = max(self.reconnect_handler_peak,
                                          len(self._tgdl_reconnect_callbacks))

    async def push(self, mid):
        self.transport.server[mid] = post(mid)
        for callback, _ in self.list_event_handlers():
            await callback(SimpleNamespace(message=self.transport.server[mid]))

    async def __call__(self, request, *args, **kwargs):
        assert isinstance(request, functions.auth.LogOutRequest), f"Unexpected RPC: {type(request)}"
        self.logged_out = True
        return True


@pytest.fixture
def fake_wire(monkeypatch, tmp_path):
    # These are the only replaced Telegram pieces: neither supervisor, admission,
    # nor account start/stop is stubbed. Keep real async callbacks and ledger.
    async def connect(client):
        assert not client.is_connected() and client.session is not None
        client.connect_calls.append(client._loop.time())
        try:
            if not client.connect_steps:
                raise ConnectionError("Offline transport still broken")
            await client.connect_steps.popleft()()
        except asyncio.CancelledError:
            client.cancelled_attempts += 1
            raise
        client.open_transport()
        if client.simulate_handshake:
            client._init_request.query = functions.help.GetConfigRequest()
            handshake = functions.InvokeWithLayerRequest(LAYER, client._init_request)
            assert await client._sender.send(handshake)
            if client.after_handshake is not None:
                await client.after_handshake(handshake)

    def send(sender, request, ordered=False):
        return sender._test_owner._send(request)

    original_disconnect = TelegramClient.disconnect

    def disconnect(client):
        client.disconnect_calls.append(client._loop.time())
        return original_disconnect(client)

    async def successful_auto_reconnect(client):
        assert client.is_connected()
        client.normal_reconnects += 1

    # Let DiagnosticTelegramClient wrap this base method normally.
    monkeypatch.setattr(MTProtoSender, "send", send)
    monkeypatch.setattr(TelegramClient, "connect", connect)
    monkeypatch.setattr(TelegramClient, "disconnect", disconnect)
    monkeypatch.setattr(TelegramClient, "_handle_auto_reconnect", successful_auto_reconnect)
    # Accelerate application backoff, not the events or the checks it guards.
    monkeypatch.setattr(client_module, "_MONITOR_RECONNECT_DELAYS", RETRY_DELAYS, raising=False)
    monkeypatch.setattr(client_module, "_MONITOR_RECONNECT_TIMEOUT", 2.5, raising=False)
    db = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))
    monkeypatch.setattr(multi_runtime, "account_identity", AccountIdentity())
    return db


async def connect_ok():
    pass


def check_one_registration(account):
    assert len(account.list_event_handlers()) == account.handler_peak == 1
    assert len(account._tgdl_reconnect_callbacks) == account.reconnect_handler_peak == 1


@asynccontextmanager
async def worker(root, history, monkeypatch, client, owner, *, slots=None, rows=None, concurrency=1):
    registry = AccountRegistry(root)
    rows = [LIVE] if rows is None else rows
    if slots is None:
        slots = SlotCoordinator()
        slots.configure(make_plan([(owner, concurrency, rows)]))
    history.start_realtime(owner, PEER, LIVE["realtime_epoch"], 4)
    logs = []

    if owner == ACCOUNT:
        runtime = make_app(root, client, rows)
        runtime._monitor_refresh = lambda: None  # No Tk is needed.
        runtime._monitor_job = None
        runtime._slots = slots
        runtime._log = logs.append
        task = asyncio.create_task(runtime._monitor_download_worker(concurrency, 0, 1))

        def stop():
            runtime._stop_primary_monitor()

    else:
        settings = SimpleNamespace(
            download_dir=root / "files", temp_download_dir=None, media_speed_kib=0,
            media_concurrency=concurrency, media_retries=0, chunk_concurrency=1, phone=None,
        )
        save_channels(rows, registry.monitor_path(owner))
        registry.session_path(owner).with_suffix(".session").write_bytes(b"offline saved session")
        monkeypatch.setattr(multi_runtime, "build_client", lambda _settings: client)
        monkeypatch.setattr(multi_runtime, "load_settings", lambda **_: settings)
        monkeypatch.setattr(multi_runtime, "read_env_values", lambda _: vars(settings))
        runtime = multi_runtime.AccountMonitorRuntime(
            Account(owner, owner), registry, ask=None, slots=slots, restore_session_only=True,
            on_log=lambda _, message: logs.append(message), on_saved=lambda *_: None,
            on_progress=lambda *_: None,
        )
        assert runtime.start_monitoring()
        stop = runtime.stop_monitoring
        task = asyncio.create_task(runtime.run())

    ready = runtime._realtime_ready
    try:
        await eventually(lambda: PEER in ready or task.done())
        assert PEER in ready, logs
        check_one_registration(client)
        yield SimpleNamespace(ready=ready, runtime=runtime, stop=stop, task=task, logs=logs)
    finally:
        if owner == ACCOUNT:
            stop()
        else:
            runtime.stop(cancel=True)
        await asyncio.wait_for(task, 5)
        assert ready.service is None
        for receipt in client.connected_receipts:
            if receipt.done() and not receipt.cancelled():
                receipt.exception()  # Even failed test setup must not leak fake wire errors.
        assert not client.list_event_handlers() and not client._tgdl_reconnect_callbacks


class _MediaStage:
    """Timestamp the actual first completion, including off-loop disk work."""

    def __init__(self, label):
        self.label = label
        self.loop = asyncio.get_running_loop()
        self.done = asyncio.Event()
        self.when = None
        self.lock = threading.Lock()

    def reached(self):
        now = time.monotonic()
        with self.lock:
            if self.when is not None:
                return
            self.when = now
        self.loop.call_soon_threadsafe(self.done.set)

    async def after(self, previous):
        with self.lock:
            observed = self.when
        if observed is None:
            # A late observer must not accidentally give a stage another
            # four seconds. Preserve the deadline from its real predecessor.
            remaining = max(0, 4 - (time.monotonic() - previous))
            try:
                await asyncio.wait_for(self.done.wait(), remaining)
            except asyncio.TimeoutError:
                # A worker may have completed before its loop callback ran.
                # Use the physical timestamp, not the order of timer callbacks.
                pass
            with self.lock:
                observed = self.when
            if observed is None:
                pytest.fail(f"No progress in media stage: {self.label}")
        # An Event can become ready after synchronous work has blocked the
        # loop longer than wait_for's deadline. Check physical completion too.
        elapsed = observed - previous
        assert 0 <= elapsed <= 4, f"Media stage {self.label} took {elapsed:.3f}s"
        return observed


class _RecoveryMediaProgress:
    """Observe admitted pushes through actual writes and durable publication.

    The transfer and durable-ingestion branches may run in parallel. These
    recovery tests care about completed work, not a four-second sum of all
    independent metadata, transfer and publication operations.
    """

    def __init__(self, monkeypatch, client, history):
        self.client = client
        self.history = history
        self.pushes = {}
        download_media = OfflineAccount.download_media
        commit_realtime = DownloadHistory.commit_realtime
        commit_published = DownloadHistory.commit_published

        async def download(actual_client, message, *, file, progress_callback):
            tracked = self.pushes.get(message.id) if actual_client is client else None
            if tracked is not None:
                assert isinstance(file, StreamWriter)
                # Instance overrides opt out of native transport in the
                # downloader. This observer must leave the real path enabled.
                assert not ({"iter_download", "download_media"} & vars(actual_client).keys())
                assert current_file_transport(actual_client) is not None
                tracked.download_started.reached()
            result = await download_media(actual_client, message, file=file, progress_callback=progress_callback)
            # The fixture's real StreamWriter.write and progress callback have
            # both finished, not merely the arrival of the synthetic bytes.
            if tracked is not None:
                tracked.written.reached()
            return result

        def ingested(ledger, account, peer, epoch, completed, items, **kwargs):
            result = commit_realtime(ledger, account, peer, epoch, completed, items, **kwargs)
            if (ledger.path == history.path and account == client.name and peer == PEER
                    and epoch == LIVE["realtime_epoch"] and result[1] is not None):
                for item in items:
                    tracked = self.pushes.get(item.message_id)
                    if tracked is not None and item.peer_id == peer and item.message_id <= result[1]:
                        # The real transaction durably recorded this item and
                        # advanced its cursor, even if bytes arrive in parallel.
                        tracked.ingested.reached()
            return result

        def committed(ledger, job, account, *args, **kwargs):
            result = commit_published(ledger, job, account, *args, **kwargs)
            if (ledger.path == history.path and account == client.name and job.peer_id == PEER
                    and result[0] == "finished" and result[1] is not None and result[1][1]):
                tracked = self.pushes.get(job.message_id)
                if tracked is not None:
                    # Only the successful real SQLite commit for this account
                    # and file can finish this stage, after the actual publish.
                    tracked.published.reached()
            return result

        monkeypatch.setattr(OfflineAccount, "download_media", download)
        monkeypatch.setattr(DownloadHistory, "commit_realtime", ingested)
        monkeypatch.setattr(DownloadHistory, "commit_published", committed)

    async def push(self, mid):
        if mid not in self.pushes:
            self.pushes[mid] = SimpleNamespace(
                pushed=time.monotonic(),
                ingested=_MediaStage(f"{mid}: durable ingestion"),
                download_started=_MediaStage(f"{mid}: download start"),
                written=_MediaStage(f"{mid}: write and progress"),
                published=_MediaStage(f"{mid}: durable publication"),
            )
        # A repeated Telegram push must not reset any stage's deadline.
        # Bound the synthetic callback itself as well as later milestones.
        await asyncio.wait_for(self.client.push(mid), 4)

    async def wait_saved(self, mid):
        tracked = self.pushes[mid]

        async def transfer():
            started = await tracked.download_started.after(tracked.pushed)
            return await tracked.written.after(started)

        # Durable ingestion and the fresh push download can legitimately
        # overlap; each has its own original no-progress deadline. Final
        # publication needs both, so it starts from the later completion.
        tasks = (asyncio.create_task(tracked.ingested.after(tracked.pushed)),
                 asyncio.create_task(transfer()))
        try:
            ingested, written = await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        await tracked.published.after(max(ingested, written))
        assert self.history.contains(PEER, mid)


@pytest.mark.parametrize("owner", [ACCOUNT, SECONDARY])
def test_terminal_transport_recovery_revalidates_and_survives_a_second_drop(
    fake_wire, tmp_path, monkeypatch, owner,
):
    async def run(history):
        client = OfflineAccount(owner)
        progress = _RecoveryMediaProgress(monkeypatch, client, history)
        authorize = asyncio.Event()
        in_attempt = asyncio.Event()

        async def blocked_connect():
            in_attempt.set()
            await authorize.wait()

        async with worker(tmp_path, history, monkeypatch, client, owner) as control:
            ready = control.ready
            contexts = [ready.lookup_context(PEER)]
            original_session = client.session
            assert contexts[0] is not None
            for mid in (5, 6):
                authorize.clear()
                in_attempt.clear()
                client.connect_steps.append(blocked_connect)
                client.drop(ConnectionError("Sender reconnect attempts exhausted"))
                await eventually(lambda: PEER not in ready)
                try:
                    await asyncio.wait_for(in_attempt.wait(), 1.8)
                except asyncio.TimeoutError:
                    pytest.fail(f"No application recovery after the sender settled: {control.logs}")
                try:
                    assert ready.lookup_context(PEER) is None
                    assert not client.is_connected() and not history.active_claims()
                finally:
                    authorize.set()
                await eventually(lambda: PEER in ready)
                contexts.append(ready.lookup_context(PEER))
                assert all(contexts[-1] is not old for old in contexts[:-1])
                check_one_registration(client)
                assert len(client.connect_calls) == mid - 4
                assert len(client.connected_receipts) == mid - 3
                assert client.session is original_session
                await progress.push(mid)
                await progress.push(mid)  # Telegram can repeat the same update.
                await progress.wait_saved(mid)
                assert history.realtime_cursor(owner, PEER, LIVE["realtime_epoch"]) == mid
            assert client.transport.downloads == [5, 6]
            assert {p.read_bytes() for p in published_photos(tmp_path)} == {payload(5), payload(6)}
            assert not history.pending_count() and not history.active_claims()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("owner", [ACCOUNT, SECONDARY])
def test_native_auto_reconnect_does_not_open_a_second_transport(fake_wire, tmp_path, monkeypatch, owner):
    async def run(history):
        client = OfflineAccount(owner)
        progress = _RecoveryMediaProgress(monkeypatch, client, history)
        async with worker(tmp_path, history, monkeypatch, client, owner) as control:
            ready = control.ready
            before = ready.lookup_context(PEER)
            original_handler, = client.list_event_handlers()
            await client._handle_auto_reconnect()
            assert ready.lookup_context(PEER) is None
            await eventually(lambda: PEER in ready)
            assert ready.lookup_context(PEER) is not before
            assert client.normal_reconnects == 1 and not client.connect_calls
            assert client.list_event_handlers() == [original_handler]
            check_one_registration(client)
            await progress.push(5)
            await progress.wait_saved(5)
            assert client.transport.downloads == [5]
            assert history.realtime_cursor(owner, PEER, LIVE["realtime_epoch"]) == 5
            assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]
            assert not history.pending_count() and not history.active_claims()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_recovery_backoff_exhausts_without_reregistering(fake_wire, tmp_path, monkeypatch):
    async def run(history):
        client = OfflineAccount(ACCOUNT)
        async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
            resolution_count = client.resolutions
            client.drop(ConnectionError("Continue failing after native attempts"))
            await eventually(lambda: len(client.connect_calls) >= len(RETRY_DELAYS), seconds=1.8)
            await asyncio.sleep(SETTLE)
            assert len(client.connect_calls) == len(RETRY_DELAYS), control.logs
            assert all(second - first >= delay - 0.02 for first, second, delay in
                       zip(client.connect_calls, client.connect_calls[1:], RETRY_DELAYS[1:]))
            assert not client.is_connected() and PEER not in control.ready
            assert client.resolutions == resolution_count
            assert len(client.connected_receipts) == 1 and not client.list_event_handlers()
            assert not history.active_claims() and history.realtime_cursor(ACCOUNT, PEER, "live") == 4

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("loss", ["clean", "unknown", "auth", "flood", "logout", "stop-at-signal"])
def test_uncertain_or_intentional_disconnect_does_not_reconnect(fake_wire, tmp_path, monkeypatch, loss):
    async def run(history):
        client = OfflineAccount(ACCOUNT)
        client.connect_steps.append(connect_ok)
        async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
            if loss == "logout":
                assert await client.log_out()
                assert client.logged_out and client.session is None
            else:
                cause = {
                    "clean": None, "unknown": ValueError("Unknown transport outcome"),
                    "auth": errors.AuthKeyNotFound(),
                    "flood": errors.FloodWaitError(request=None, capture=120),
                    "stop-at-signal": ConnectionError("Network died just as the owner stopped"),
                }[loss]
                client.drop(cause)
                if loss == "stop-at-signal":
                    control.stop()
            await eventually(lambda: PEER not in control.ready)
            await asyncio.sleep(SETTLE)
            assert not client.connect_calls and not client.is_connected()
            assert not client.list_event_handlers() and not client._tgdl_reconnect_callbacks
            assert client.resolutions == 1 and not history.active_claims()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("action", [
    "pause", "account-stop", "replacement", "disconnect", "default-settings", "secondary-settings",
])
def test_user_lifecycle_cancels_an_opening_old_transport(fake_wire, tmp_path, monkeypatch, action):
    async def run(history):
        owner = SECONDARY if action in {"account-stop", "secondary-settings"} else ACCOUNT
        client = OfflineAccount(owner)
        started = asyncio.Event()

        async def connect_pending():
            started.set()
            await asyncio.Future()  # It may only finish by cancellation.

        client.connect_steps.append(connect_pending)
        async with worker(tmp_path, history, monkeypatch, client, owner) as control:
            before = control.ready.lookup_context(PEER)
            client.drop(ConnectionError("Expected terminal failure"))
            await asyncio.wait_for(started.wait(), 1.8)
            if action == "pause":
                control.stop()
            elif action == "account-stop":
                control.runtime.stop(cancel=True)
            elif action == "disconnect":
                await client.disconnect()
            elif action == "default-settings":
                control.runtime._default_settings_lock = threading.Lock()
                control.runtime._invalidate_monitor_transport(ACCOUNT, {"proxy_port": "3067"})
            elif action == "secondary-settings":
                control.runtime.invalidate_monitor_transport()
            else:
                replacement = OfflineAccount(owner)
                control.runtime.client = replacement
                await eventually(lambda: PEER in control.ready)
                assert control.ready.lookup_context(PEER) is not before
                check_one_registration(replacement)
                await replacement.push(5)
                await eventually(lambda: history.contains(PEER, 5))
                assert replacement.transport.downloads == [5] and not replacement.connect_calls
            await eventually(lambda: client.cancelled_attempts == 1, seconds=1.7)
            await asyncio.sleep(SETTLE)
            assert len(client.connect_calls) == 1 and not client.is_connected()
            assert not client.list_event_handlers() and not client._tgdl_reconnect_callbacks
            assert not history.active_claims()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_other_account_stays_live_while_first_account_recovers(fake_wire, tmp_path, monkeypatch):
    # This deliberately holds the first connector until the other account
    # finishes all three stages. The fixture's accelerated 2.5s timeout
    # would expire before otherwise valid local publication completes.
    monkeypatch.setattr(client_module, "_MONITOR_RECONNECT_TIMEOUT", PRODUCTION_RECONNECT_TIMEOUT)

    async def run(history):
        first, second = OfflineAccount(ACCOUNT), OfflineAccount(SECONDARY)
        original_session = first.session
        progress = _RecoveryMediaProgress(monkeypatch, second, history)
        slots = SlotCoordinator()
        slots.configure(make_plan([(owner, 1, [LIVE]) for owner in (ACCOUNT, SECONDARY)]))
        trying, release = asyncio.Event(), asyncio.Event()

        async def connect_later():
            trying.set()
            await release.wait()

        async with AsyncExitStack() as stack:
            front = await stack.enter_async_context(worker(tmp_path, history, monkeypatch, first,
                                                           ACCOUNT, slots=slots))
            other = await stack.enter_async_context(worker(tmp_path, history, monkeypatch, second,
                                                           SECONDARY, slots=slots))
            other_context = other.ready.lookup_context(PEER)
            same_hook, = second.list_event_handlers()
            first.connect_steps.append(connect_later)
            try:
                first.drop(ConnectionError("Only this account's route is broken"))
                await asyncio.wait_for(trying.wait(), 1.8)
                assert PEER not in front.ready and PEER in other.ready
                await progress.push(5)
                await progress.wait_saved(5)
                assert first.session is original_session and len(first.connect_calls) == 1
                assert first.cancelled_attempts == 0 and not first.is_connected() and PEER not in front.ready
                assert second.transport.downloads == [5] and not first.transport.downloads
                assert history.realtime_cursor(SECONDARY, PEER, LIVE["realtime_epoch"]) == 5
                assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]
                assert not history.pending_count() and not history.active_claims()
                assert other.ready.lookup_context(PEER) is other_context
                assert second.list_event_handlers() == [same_hook] and not second.connect_calls
                assert not second.disconnect_calls
            finally:
                release.set()
            await eventually(lambda: PEER in front.ready)
            check_one_registration(first)
            check_one_registration(second)
            assert first.is_connected() and second.is_connected() and not second.connect_calls
            assert first.session is original_session and len(first.connect_calls) == 1
            assert first.cancelled_attempts == 0

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("error_type", [errors.ChannelPrivateError, errors.FloodWaitError])
def test_reconnect_rechecks_channel_access_and_does_not_shorten_flood_wait(
    fake_wire, tmp_path, monkeypatch, error_type,
):
    async def run(history):
        client = OfflineAccount(SECONDARY)
        async with worker(tmp_path, history, monkeypatch, client, SECONDARY) as control:
            state = control.ready
            old_context = state.lookup_context(PEER)
            old_tails = client.transport.tail_reads
            client.transport.server[5] = post(5)
            failed = asyncio.Event()

            async def reject():
                failed.set()
                options = {"capture": 120} if error_type is errors.FloodWaitError else {}
                raise error_type(request=None, **options)

            client.resolve_step = reject
            client.connect_steps.append(connect_ok)
            client.drop(ConnectionError("Route failed"))
            await asyncio.wait_for(failed.wait(), 1.8)
            await client.push(5)
            await asyncio.sleep(SETTLE)
            assert client.is_connected() and len(client.connect_calls) == 1
            assert client.resolutions == 2 and client.transport.tail_reads == old_tails
            assert PEER not in state and state.lookup_context(PEER) is None and old_context is not None
            assert not client.transport.downloads and not client.transport.lookups
            assert history.realtime_cursor(SECONDARY, PEER, "live") == 4 and not history.pending_count()
            if error_type is errors.FloodWaitError:
                assert any("120" in line for line in control.logs), control.logs

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("outcome", ["authorized", "different", "revoked"])
def test_transport_is_not_ready_until_the_same_identity_is_verified(
    fake_wire, tmp_path, monkeypatch, outcome,
):
    async def run(history):
        client = OfflineAccount(ACCOUNT)
        async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
            verifying, authorize = asyncio.Event(), asyncio.Event()
            before = control.ready.lookup_context(PEER)
            before_count = client.resolutions

            async def pending():
                verifying.set()
                await authorize.wait()
                if outcome == "revoked":
                    raise errors.UnauthorizedError(request=None, message="Offline authorization revoked")
                if outcome == "different":
                    client.user_id += 1

            client.identity_step = pending
            client.connect_steps.append(connect_ok)
            client.drop(ConnectionError("Recover the same owner"))
            try:
                await asyncio.wait_for(verifying.wait(), 1.8)
                assert client.is_connected()
                await asyncio.sleep(SETTLE)
                assert control.ready.lookup_context(PEER) is None and PEER not in control.ready
                assert client.resolutions == before_count and not client.transport.downloads
            finally:
                authorize.set()
            if outcome == "authorized":
                await eventually(lambda: PEER in control.ready)
                assert control.ready.lookup_context(PEER) is not before
                check_one_registration(client)
            else:
                await asyncio.sleep(SETTLE)
                assert control.ready.lookup_context(PEER) is None and not client.list_event_handlers()
                assert client.resolutions == before_count and len(client.connect_calls) == 1
                assert not history.active_claims()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_recovery_times_out_one_hung_connection_before_trying_again(fake_wire, tmp_path, monkeypatch):
    monkeypatch.setattr(client_module, "_MONITOR_RECONNECT_TIMEOUT", 0.12, raising=False)

    async def run(history):
        client = OfflineAccount(ACCOUNT)

        async def hung_connect():
            await asyncio.Future()

        client.connect_steps.extend((hung_connect, connect_ok))
        async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
            client.drop(ConnectionError("Connection attempt cannot complete"))
            await eventually(lambda: client.cancelled_attempts == 1, seconds=1.7)
            await eventually(lambda: PEER in control.ready)
            check_one_registration(client)
            assert len(client.connect_calls) == 2
            assert client.connect_calls[1] - client.connect_calls[0] >= 0.10
            assert client.is_connected()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_recovery_joins_old_telethon_update_task_before_opening_a_socket(
    fake_wire, tmp_path, monkeypatch,
):
    async def run(history):
        client = OfflineAccount(ACCOUNT)
        old_running, old_stopping, release_old = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def old_update_loop():
            old_running.set()
            try:
                await asyncio.Future()
            finally:
                old_stopping.set()
                await release_old.wait()

        stale = asyncio.create_task(old_update_loop())
        client._updates_handle = stale
        try:
            await old_running.wait()

            async def new_connect():
                assert stale.done(), "Never overwrite Telethon's handle to an older update loop"

            client.connect_steps.append(new_connect)
            async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
                client.drop(ConnectionError("Terminal loss while Telethon still cleans up"))
                try:
                    await asyncio.wait_for(old_stopping.wait(), 1.8)
                    assert not stale.done() and not client.connect_calls
                    assert PEER not in control.ready
                finally:
                    release_old.set()
                await eventually(lambda: PEER in control.ready)
                assert stale.done() and len(client.connect_calls) == 1
                check_one_registration(client)
        finally:
            release_old.set()
            if not stale.done():
                stale.cancel()
            await asyncio.gather(stale, return_exceptions=True)

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_pausing_during_application_backoff_does_not_start_a_later_connection(
    fake_wire, tmp_path, monkeypatch,
):
    monkeypatch.setattr(client_module, "_MONITOR_RECONNECT_DELAYS", (0.7, 1.0), raising=False)

    async def run(history):
        client = OfflineAccount(SECONDARY)
        client.connect_steps.append(connect_ok)
        async with worker(tmp_path, history, monkeypatch, client, SECONDARY) as control:
            client.drop(ConnectionError("Retry must respect user pause"))
            await eventually(lambda: PEER not in control.ready)
            await asyncio.sleep(0.20)  # At least one local lifecycle tick, still before retry.
            control.stop()
            await eventually(lambda: control.ready.service is None)
            await asyncio.sleep(0.75)
            assert not client.connect_calls and not client.is_connected()
            assert not history.active_claims()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_explicit_reconnection_after_clean_stop_still_rebinds_the_same_client(
    fake_wire, tmp_path, monkeypatch,
):
    async def run(history):
        client = OfflineAccount(ACCOUNT)
        async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
            client.drop(None)
            await eventually(lambda: not client.list_event_handlers())
            assert not client.connect_calls
            client.connect_steps.append(connect_ok)
            await client.connect()  # Manual, not an application retry after the clean signal.
            await eventually(lambda: PEER in control.ready)
            check_one_registration(client)
            await client.push(5)
            await eventually(lambda: history.contains(PEER, 5))
            assert client.transport.downloads == [5] and len(client.connect_calls) == 1

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("existing_wait", [True, False], ids=["cached", "raw"])
def test_recovery_keeps_authorization_rpc_flood_wait(fake_wire, tmp_path, monkeypatch, existing_wait):
    async def run(history):
        client = OfflineAccount(SECONDARY)
        constructor = functions.users.GetUsersRequest.CONSTRUCTOR_ID
        delay = 120
        async with worker(tmp_path, history, monkeypatch, client, SECONDARY) as control:
            resolutions = client.resolutions
            expires = time.time() + delay

            async def wait_rejected():
                raise errors.FloodWaitError(request=None, capture=delay)

            if existing_wait:
                client._flood_waited_requests[constructor] = expires
            else:
                client.identity_step = wait_rejected
            client.connect_steps.append(connect_ok)
            client.drop(ConnectionError("Keep the same account's RPC wait"))
            await eventually(lambda: PEER not in control.ready)
            if not existing_wait:
                await eventually(lambda: client.identity_calls == 1, seconds=1.8)
            await asyncio.sleep(SETTLE)
            assert len(client.connect_calls) <= 1 and client.identity_calls == (0 if existing_wait else 1)
            assert client._flood_waited_requests.get(constructor, 0) >= expires - 1
            assert not client.is_connected() and not client.list_event_handlers()
            assert client.resolutions == resolutions and not history.active_claims()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_second_terminal_loss_between_recovery_and_supervisor_tick_is_observed(
    fake_wire, tmp_path, monkeypatch,
):
    async def run(history):
        client = OfflineAccount(ACCOUNT)
        first_opening, release, dropped_again = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def first_connect():
            first_opening.set()
            await release.wait()

        client.connect_steps.extend((first_connect, connect_ok))
        async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
            before = control.ready.lookup_context(PEER)
            client.drop(ConnectionError("First terminal loss"))
            try:
                await asyncio.wait_for(first_opening.wait(), 1.8)

                def lose_restored_transport(_recovery):
                    if client.is_connected():
                        client.drop(ConnectionError("Again, before the next local supervision tick"))
                        dropped_again.set()

                # The transport itself can settle as soon as its first
                # recovery task returns. No monitor poll, idle, or push in between.
                client._tgdl_monitor_recovery.add_done_callback(lose_restored_transport)
            finally:
                release.set()
            await asyncio.wait_for(dropped_again.wait(), 1.8)
            await eventually(lambda: len(client.connect_calls) == 2, seconds=1.8)
            await eventually(lambda: PEER in control.ready)
            assert client.is_connected() and len(client.connected_receipts) == 3
            assert control.ready.lookup_context(PEER) is not before
            check_one_registration(client)

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_recovery_never_replays_old_sender_queue_or_clears_a_media_dc(fake_wire, tmp_path, monkeypatch):
    async def run(history):
        client = OfflineAccount(ACCOUNT)
        async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
            abandoned, already_cancelled, media = [
                RequestState(functions.help.GetConfigRequest()) for _ in range(3)
            ]
            already_cancelled.future.cancel()
            main_queue = client._sender._send_queue
            main_queue.extend((abandoned, already_cancelled))
            media_sender = MTProtoSender(client.session.auth_key, loggers=client._log)
            media_sender._send_queue.append(media)
            client._borrowed_senders[5] = (SimpleNamespace(_connected=True), media_sender)
            inspected = asyncio.Event()

            async def inspect_before_connect():
                assert not main_queue._deque, "An old caller's RPC might be sent again after reconnect"
                assert abandoned.future.done() and already_cancelled.future.cancelled()
                assert not abandoned.future.cancelled()
                assert isinstance(abandoned.future.exception(), ConnectionError)
                assert list(media_sender._send_queue._deque) == [media] and not media.future.done()
                inspected.set()

            try:
                client.connect_steps.append(inspect_before_connect)
                client.drop(ConnectionError("Terminal failure after dispatch but before packing"))
                await eventually(lambda: inspected.is_set() or client.connect_calls, seconds=1.8)
                assert inspected.is_set(), control.logs
                await eventually(lambda: PEER in control.ready)
                assert len(client.connect_calls) == 1 and client._borrowed_senders[5][1] is media_sender
                assert list(media_sender._send_queue._deque) == [media] and not media.future.done()
            finally:
                if abandoned.future.done() and not abandoned.future.cancelled():
                    abandoned.future.exception()
                else:
                    abandoned.future.cancel()
                media.future.cancel()

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_only_recovery_task_can_send_its_control_rpcs_before_identity_verification(
    fake_wire, tmp_path, monkeypatch,
):
    async def run(history):
        client = OfflineAccount(ACCOUNT)
        checking, release = asyncio.Event(), asyncio.Event()

        async def blocked_identity():
            checking.set()
            await release.wait()

        async def cannot_send(request):
            with pytest.raises(ConnectionError):
                await asyncio.wait_for(client._sender.send(request), 0.25)

        async def checks_during_handshake(handshake):
            # An ordinary call from the same privileged task is not a control RPC.
            await cannot_send(functions.help.GetNearestDcRequest())
            # Telethon spawns its update tasks during connect. A new task must
            # not inherit the privilege even for the exact handshake object.
            await asyncio.create_task(cannot_send(handshake))

        client.simulate_handshake = True
        client.after_handshake = checks_during_handshake
        client.identity_step = blocked_identity
        client.connect_steps.append(connect_ok)
        async with worker(tmp_path, history, monkeypatch, client, ACCOUNT) as control:
            client.drop(ConnectionError("Fault before restoration"))
            try:
                await asyncio.wait_for(checking.wait(), 1.8)
                handshake = client.raw_requests[0]
                assert isinstance(handshake.query.query, functions.help.GetConfigRequest)
                assert isinstance(client.raw_requests[1], functions.users.GetUsersRequest)
                assert len(client.raw_requests) == 2 and client.is_connected()
                assert PEER not in control.ready
                await cannot_send(handshake)
                await cannot_send(functions.users.GetUsersRequest([types.InputUserSelf()]))
                await cannot_send(functions.help.GetNearestDcRequest())
                assert len(client.raw_requests) == 2
            finally:
                release.set()
            await eventually(lambda: PEER in control.ready)
            # The exceptional gate is gone, not imposed on normal use.
            assert await client._sender.send(functions.help.GetNearestDcRequest())
            assert len(client.raw_requests) == 3 and len(client.connect_calls) == 1

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_ordinary_secondary_scan_survives_failure_of_an_unsent_request(fake_wire, tmp_path, monkeypatch):
    async def run(history):
        client = OfflineAccount(SECONDARY)
        scheduled = dict(LIVE, mode="scheduled", peer_id=PEER + 76, target="@scheduled_offline",
                         minutes=5, batch_size=10, direction="newest")
        inside_scan = asyncio.Event()
        outcome = asyncio.get_running_loop().create_future()

        # The scan body only stands in for Telegram's blocked RPC. Its owner,
        # retry/error handling, scheduling and realtime listener are real.
        async def stalled_slice(account_client, *, target, **kwargs):
            assert account_client is client and target == scheduled["target"]
            state = RequestState(functions.messages.GetHistoryRequest(
                types.InputPeerChannel(scheduled["peer_id"], 1234), 0, None, 0, 1, 0, 0, 0,
            ))
            client._sender._send_queue.append(state)
            inside_scan.set()
            try:
                await state.future
            except BaseException as exc:
                if not outcome.done():
                    outcome.set_result(type(exc))
                raise

        monkeypatch.setattr(multi_runtime, "scan_monitor_slice", stalled_slice)
        client.connect_steps.append(connect_ok)
        async with worker(tmp_path, history, monkeypatch, client, SECONDARY,
                          rows=[LIVE, scheduled], concurrency=2) as control:
            await asyncio.wait_for(inside_scan.wait(), 1.8)
            client.drop(ConnectionError("Scheduled RPC not packed yet"))
            error_kind = await asyncio.wait_for(outcome, 1.8)
            assert issubclass(error_kind, ConnectionError), error_kind
            await eventually(lambda: PEER in control.ready)
            assert not control.task.done() and not control.runtime.stop_event.is_set()
            assert control.runtime.monitoring and control.runtime.client is client
            await client.push(5)
            await eventually(lambda: history.contains(PEER, 5))
            assert client.transport.downloads == [5] and len(client.connect_calls) == 1

    with closing(DownloadHistory(fake_wire)) as history:
        asyncio.run(run(history))


def test_native_dc_migration_can_reenter_connect_on_the_same_task(fake_wire, monkeypatch):
    async def run():
        client = OfflineAccount(ACCOUNT)
        client.drop(None)
        original_dc, new_dc = client.session.dc_id, 77
        opened, callers = [], []
        identity = functions.users.GetUsersRequest([types.InputUserSelf()])

        async def lookup_dc(dc_id):
            assert dc_id == new_dc
            return SimpleNamespace(id=dc_id, ip_address="192.0.2.1", port=443)

        def send_identity(req):
            assert isinstance(req, functions.users.GetUsersRequest)
            future = asyncio.get_running_loop().create_future()
            if len(opened) == 1:
                future.set_exception(errors.UserMigrateError(req, capture=new_dc))
            else:
                future.set_result([types.User(id=client.user_id, is_self=True)])
            return future

        async def connect_wire(owner):
            opened.append(owner.session.dc_id)
            callers.append(asyncio.current_task())
            owner.open_transport()
            if len(opened) == 1:
                # As in stock connect with an empty MessageBox, initialization
                # performs an RPC before returning from the original connect.
                # Use real Telethon RPC error handling and _switch_dc().
                checked, = await TelegramClient.__call__(owner, identity)
                assert checked.id == client.user_id

        monkeypatch.setattr(TelegramClient, "connect", connect_wire)
        monkeypatch.setattr(client, "_get_dc", lookup_dc)
        monkeypatch.setattr(client, "_send", send_identity)
        try:
            await asyncio.wait_for(client.connect(), 1.4)
            assert opened == [original_dc, new_dc] and callers[0] is callers[1]
            assert client.is_connected() and not client.connect_calls
        finally:
            await client.disconnect()

    asyncio.run(run())
