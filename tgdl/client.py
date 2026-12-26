from __future__ import annotations

from collections import deque
from contextlib import nullcontext
from contextvars import ContextVar
from copy import copy
from dataclasses import dataclass
from functools import partial
from math import ceil
from weakref import ref
import asyncio
import errno
import random
import socket
import time

from telethon import TelegramClient, functions, types
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.errors import FloodPremiumWaitError, FloodWaitError
from telethon import errors
from telethon.tl.functions.upload import GetCdnFileRequest, GetFileRequest
from telethon.utils import parse_phone

from tgdl.async_cleanup import join_cleanup
from tgdl.media_idle import current_media_idle, defer_server_wait
from tgdl.media_assist import MediaAssist, MediaAssistUnavailable, unwrap_rpc
from tgdl.media_cdn import MediaCdn
from tgdl.media_membership import MediaMembership, self_request
from tgdl.media_replies import reply_watch
from tgdl.media_transport import (
    HeldShare, MediaAuthorizationUnavailable, MediaTransport, actual_media_dc, current_file_transport, install_native_sender,
    media_transport_scope, require_native_sender_ready, wait_native_sender_ready,
)
from tgdl.monitor_rpc import (
    MediaFetchTimeout, MediaRequest, MediaSendDeferred, MediaTransferFailure, MediaWaitDeadlines, OwnWait,
    capture_request, exhausted_request, current_file_key, current_parallel_waits, mark_control_failure,
    in_monitor_media_transfer, media_requests,
)
from tgdl.config import SESSION_PATH, Settings
from tgdl.errors import TGDLInputError
from tgdl.stream_writer import StreamWriter


@dataclass
class _MediaCall:
    sender: object
    request: object
    client: object
    last_error: Exception | None = None

    def observe(self, future) -> None:
        self.last_error = None if future.cancelled() else future.exception()


@dataclass(eq=False)
class _InlineWaits:
    """How long one media request may stay parked before its caller decides.

    A server wait only postpones the affected request. Dropping the file for
    it would throw away every block already committed, so short waits are
    slept here, repeatedly. One long wait, or too many short ones without a
    single reply, goes back to the scheduler that can release the slot.
    """
    client: object
    request: object
    threshold: int
    budget: float
    spent: float = 0.0
    own: OwnWait | None = None
    share: HeldShare | None = None
    delayed: bool = False
    closed: bool = False

    def allows(self, seconds: float) -> bool:
        return ceil(seconds) <= self.threshold and self.spent + seconds <= self.budget

    def claim(self, permit, seconds: int, wait: OwnWait) -> bool:
        """Runs with the raw reply, before anyone else may send again."""
        if self.closed or self.own is not None or not permit.interested() or not self.allows(seconds):
            return False
        self.spent += seconds
        self.own = wait
        self.delayed = True
        permit.keep_share = self.keep
        return True

    def keep(self, share: HeldShare) -> None:
        if self.closed:
            share.release()
        else:
            self.share = share

    def take_share(self) -> HeldShare | None:
        share, self.share = self.share, None
        return share

    def drop_share(self) -> None:
        if (share := self.take_share()) is not None:
            share.release()

    def close(self, ledger: MediaWaitDeadlines) -> None:
        self.closed = True
        # First restore the unexpired wait for everybody, then free the place.
        if (own := self.own) is not None:
            self.own = None
            ledger.abandon(own)
        self.drop_share()


INLINE_WAIT_BUDGET = 300.0
MONITOR_INLINE_WAIT = 15
MONITOR_INLINE_WAIT_BUDGET = 60.0

_media_call: ContextVar[_MediaCall | None] = ContextVar("tgdl_media_call", default=None)
# The native media call that is running. Its raw waits belong to the deadline
# loop, not to Telethon's limited retry attempts.
_inline_waits: ContextVar[_InlineWaits | None] = ContextVar("tgdl_media_inline_waits", default=None)
_parallel_rpc_client: ContextVar[object | None] = ContextVar("tgdl_parallel_rpc_client", default=None)

_MONITOR_RECONNECT_DELAYS = (5.0, 15.0, 45.0)
_MONITOR_RECONNECT_TIMEOUT = 20.0
_MONITOR_RECONNECT_WINDOW = 300.0
_MONITOR_CONTROL_RPC_IDS = (functions.help.GetConfigRequest.CONSTRUCTOR_ID,
                            functions.users.GetUsersRequest.CONSTRUCTOR_ID)
_MONITOR_FLOOD_ERRORS = (FloodWaitError, FloodPremiumWaitError, errors.FloodTestPhoneWaitError,
                         errors.SlowModeWaitError)
_NETWORK_ERRNOS = frozenset((
    errno.EPIPE, errno.ENETDOWN, errno.ENETUNREACH, errno.ENETRESET,
    errno.EHOSTUNREACH, errno.ECONNABORTED, errno.ECONNRESET, errno.ECONNREFUSED,
    errno.ETIMEDOUT, errno.ENOTCONN,
))


def _network_loss(exc: BaseException) -> bool:
    # Do not turn auth, RPC/FloodWait, local filesystem or programming errors
    # into transport retries. Telethon's EOF is an IncompleteReadError.
    return (isinstance(exc, (ConnectionError, asyncio.TimeoutError,
                             asyncio.IncompleteReadError, socket.gaierror))
            or isinstance(exc, OSError) and exc.errno in _NETWORK_ERRNOS)


class _MonitorConnectionUnverified(Exception):
    pass


class _MonitorRecoveryDeferred(Exception):
    pass


class DiagnosticTelegramClient(TelegramClient):
    """Observe actual RPC exceptions before Telethon handles/retries them.

    Actual send results and errors are returned to Telethon unchanged.
    A separately observed server deadline may defer the next media send.
    Borrowed media DC senders are instrumented independently of the primary.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._tgdl_flood_counts = {"FLOOD_WAIT": [0, 0], "FLOOD_PREMIUM_WAIT": [0, 0]}
        self._tgdl_rpc_counts: dict[str, int] = {}
        self._tgdl_reconnect_callbacks = set()
        self._tgdl_monitor_retry_times = deque()
        self._tgdl_monitor_terminal = None
        self._tgdl_monitor_connect_lock = asyncio.Lock()
        self._tgdl_monitor_connect_task = None
        self._tgdl_monitor_connect_current = None
        self._tgdl_monitor_identity_request = None
        self._tgdl_normal_connect_task = None
        self._tgdl_closing_media = 0
        self._tgdl_monitor_recovery = None
        self._tgdl_monitor_recovery_disabled = False
        self._tgdl_monitor_recovery_due = 0.0
        self._tgdl_monitor_connection_unverified = False
        self._tgdl_media_waits = MediaWaitDeadlines(self._tgdl_mirror_media_wait)
        self._tgdl_media_membership = MediaMembership(self)
        self._tgdl_transport = MediaTransport(membership=self._tgdl_media_membership)
        self._tgdl_media_assist = MediaAssist(self)
        self._tgdl_media_cdn = MediaCdn(self)
        self._sender._tgdl_native_route_owner = ref(self)
        self._tgdl_observe_sender(self._sender)
        self._tgdl_monitor_main_send = self._sender.send

    async def connect(self):
        # Normal Telethon login may migrate DC and recursively connect in the
        # same task. Other tasks must not replace an app-owned recovery wire.
        task = asyncio.current_task()
        if task is self._tgdl_monitor_connect_task:
            raise _MonitorConnectionUnverified
        if task is self._tgdl_normal_connect_task:
            self._tgdl_reopen_media()
            return await super().connect()
        async with self._tgdl_monitor_connect_lock:
            self._tgdl_normal_connect_task = task
            try:
                self._tgdl_reopen_media()
                return await super().connect()
            finally:
                self._tgdl_normal_connect_task = None

    def _tgdl_reopen_media(self) -> None:
        # Before connecting: the official endpoints arrive within connect().
        # Telethon ignores connect() while still connected, and a disconnect
        # may just be closing the extra connections: those stay closed.
        if not self._tgdl_closing_media and not self.is_connected():
            self._tgdl_media_cdn.closed = self._tgdl_media_assist.closed = False

    def disable_monitor_recovery(self) -> None:
        # The Tk settings/save thread may invalidate this existing owner.
        # It must not cancel asyncio tasks directly from Tk.
        self._tgdl_monitor_recovery_disabled = True
        task = self._tgdl_monitor_recovery
        if task is not None and not task.done():
            try:
                task.get_loop().call_soon_threadsafe(task.cancel)
            except RuntimeError:
                pass  # The loop is already closed.

    def disconnect(self):
        # Public/explicit disconnect is not an invitation to reconnect. The
        # recovery's own cleanup uses the same-session _disconnect instead.
        self.disable_monitor_recovery()
        return super().disconnect()

    async def _join_monitor_recovery(self):
        if (task := self._tgdl_monitor_recovery) is not None:
            await asyncio.gather(task, return_exceptions=True)

    async def log_out(self):
        self.disable_monitor_recovery()
        await self._join_monitor_recovery()
        await self._tgdl_close_media()
        return await super().log_out()

    async def _tgdl_close_media(self):
        self._tgdl_closing_media += 1
        try:
            await self._tgdl_media_cdn.close()
        finally:
            try:
                await self._tgdl_media_assist.close()
            finally:
                self._tgdl_closing_media -= 1

    async def _disconnect_coro(self):
        await self._join_monitor_recovery()
        try:
            await self._tgdl_close_media()
        finally:
            await super()._disconnect_coro()

    def monitor_disconnect_signal(self):
        # Telethon already shields its shared sender Future from cancellation.
        return self.disconnected

    def monitor_recovery_unverified(self) -> bool:
        return self._tgdl_monitor_connection_unverified

    def _tgdl_monitor_control_call(self, request) -> bool:
        # Not a propagated ContextVar: cloned tasks, borrowed senders and
        # raw one-shot callers cannot inherit the exact handshake authority.
        try:
            task = asyncio.current_task()
        except RuntimeError:
            return False
        if task is not self._tgdl_monitor_connect_task or task is None:
            return False
        if isinstance(request, functions.InvokeWithLayerRequest):
            init = request.query
            if isinstance(init, functions.InvokeWithoutUpdatesRequest):
                init = init.query
            allowed = init is self._init_request and isinstance(init.query, functions.help.GetConfigRequest)
        else:
            allowed = request is self._tgdl_monitor_identity_request
        return allowed and self._tgdl_monitor_connect_current()

    def begin_monitor_recovery(self, failure, current, log, on_restored=lambda: None) -> asyncio.Task | None:
        # is_connected remains true during Telethon's own automatic retries.
        # Require the exceptional termination of this *main* connection, not
        # an RPC error, the generic log text or a dropped exported media DC.
        if (not _network_loss(failure) or not current() or self.is_connected()
                or self._tgdl_monitor_recovery_disabled
                or self._tgdl_monitor_connection_unverified
                or (self._tgdl_monitor_recovery is not None
                    and not self._tgdl_monitor_recovery.done())):
            return None
        sender, session = self._sender, self.session
        key, user_id = getattr(session, "auth_key", None), self._self_id
        if (not key or key is not sender.auth_key or not user_id or self._authorized is False
                or self._message_box.is_empty() or sender._connection is not None
                or sender.send is not self._tgdl_monitor_main_send):
            return None
        terminal = self.disconnected
        if not terminal.done():
            terminal.cancel()  # Only cancel Telethon's shield.
            return None
        if (terminal.cancelled() or terminal.exception() is not failure
                or (self._tgdl_monitor_terminal is not None and self._tgdl_monitor_terminal() is terminal)):
            return None
        self._tgdl_monitor_terminal = ref(terminal)
        self._tgdl_monitor_recovery = asyncio.create_task(self._recover_monitor_transport(
            sender, session, key, key.key_id, user_id, terminal, self._proxy,
            (session.dc_id, session.server_address, session.port), current, log, on_restored,
        ))
        return self._tgdl_monitor_recovery

    async def _recover_monitor_transport(
        self, sender, session, key, key_id, user_id, terminal, proxy, endpoint, current, log, on_restored,
    ):
        # Pin this owner's existing credentials, not settings re-read from a
        # different account or an auth flow. Keep only the key's identity and
        # key id; never log the session, key, proxy or user id.
        loop = asyncio.get_running_loop()

        def same_session():
            return self._sender is sender and self.session is session

        def permitted():
            return (current() and not self._tgdl_monitor_recovery_disabled and same_session()
                    and self._self_id == user_id and self._authorized is not False
                    and session.auth_key is key and sender.auth_key is key and key.key_id == key_id
                    and self._proxy is proxy and (session.dc_id, session.server_address, session.port) == endpoint
                    and sender.send is self._tgdl_monitor_main_send and not self._message_box.is_empty())

        def at_terminal(expected):
            if (self.is_connected() or sender._connection is not None
                    or (sender._reconnect_task is not None and not sender._reconnect_task.done())):
                return False
            signal = self.disconnected
            if signal is expected and signal.done() and not signal.cancelled():
                return True
            if not signal.done():
                signal.cancel()
            return False

        def available():
            now = loop.time()
            attempts = self._tgdl_monitor_retry_times
            while attempts and now - attempts[0] >= _MONITOR_RECONNECT_WINDOW:
                attempts.popleft()
            return len(attempts) < len(_MONITOR_RECONNECT_DELAYS)

        def check_server_wait():
            due = max(self._tgdl_monitor_recovery_due, *(
                self._flood_waited_requests.get(constructor_id, 0.0)
                for constructor_id in _MONITOR_CONTROL_RPC_IDS
            ))
            if due > time.time():
                raise _MonitorRecoveryDeferred

        async def cleanup(expected=None):
            if not same_session() or (expected is not None and not (permitted() and at_terminal(expected))):
                return
            wire = sender._connection
            # Telethon's Connection.disconnect is a no-op before _connected.
            # A cancelled connect may already have published a StreamWriter.
            if wire is not None and not wire._connected and wire._writer is not None:
                wire._writer.close()
            await self._disconnect()  # main transport, update/keepalive; preserve session/media DCs
            if not same_session() or (expected is not None and not (permitted() and at_terminal(expected))):
                return
            signal = self.disconnected
            if signal.done():
                if not signal.cancelled():
                    signal.exception()
            else:
                signal.cancel()  # A shield, never the sender's underlying Future.
            # Telethon 1.46 disconnects the loops and clears pending sent
            # RPCs, but does not clear unsent MessagePacker entries. Do not
            # transmit any old request (including manual actions) on a new
            # application recovery transport.
            queue = sender._send_queue._deque
            while queue:
                future = queue.popleft().future
                if not future.done():
                    future.set_exception(ConnectionError("Telegram 主连接已终止，请求尚未发出"))
                    future.exception()  # Fire-and-forget acknowledgements may have no waiter.
            sender._pending_ack.clear()
            sender._last_acks.clear()
            sender._ping = None
            sender._state.reset()

        async def cleanup_and_join(expected=None):
            closing = asyncio.create_task(cleanup(expected))
            interrupted = None
            while not closing.done():
                try:
                    await asyncio.shield(closing)
                except asyncio.CancelledError as exc:
                    interrupted = exc
            closing.result()  # Clean up before a replacement owner can proceed.
            self._tgdl_monitor_connection_unverified = False
            if interrupted is not None:
                raise interrupted

        def control_call_current():
            if not permitted():
                return False
            check_server_wait()
            return True

        async def connect():
            # The scheduling of wait_for itself yields. Check the owner once
            # more before opening a socket and again at each control send.
            if not permitted() or not at_terminal(terminal):
                return False
            self._tgdl_monitor_connect_task = asyncio.current_task()
            self._tgdl_monitor_connect_current = control_call_current
            try:
                # The supervisor already holds our connect lock. Do not call
                # our public wrapper and re-enter it.
                await super(DiagnosticTelegramClient, self).connect()
                if not permitted():
                    return False
                # The initial message box was already authorized. Check self
                # with one unslept request; get_me's built-in retries/sleep
                # could mask a server FloodWait as a connection timeout.
                check_server_wait()
                request = functions.users.GetUsersRequest([types.InputUserSelf()])
                self._tgdl_monitor_identity_request = request
                try:
                    users = await sender.send(request)
                except _MONITOR_FLOOD_ERRORS as exc:
                    if not isinstance(exc, errors.SlowModeWaitError):
                        due = time.time() + max(1, exc.seconds)
                        self._flood_waited_requests[request.CONSTRUCTOR_ID] = max(
                            self._flood_waited_requests.get(request.CONSTRUCTOR_ID, 0.0), due,
                        )
                    raise
                if not permitted():
                    return False
                if (len(users) != 1 or not isinstance(users[0], types.User)
                        or users[0].id != user_id):
                    raise _MonitorConnectionUnverified
                return True
            finally:
                self._tgdl_monitor_connect_task = None
                self._tgdl_monitor_connect_current = None
                self._tgdl_monitor_identity_request = None

        if not permitted():
            return
        try:
            check_server_wait()
        except _MonitorRecoveryDeferred:
            log("[实时监控] Telegram 要求继续等待，不自动恢复连接。")
            return
        if available():
            log("[实时监控] Telegram 自动重连已结束，尝试恢复此账号的现有连接。")
        for attempt, delay in enumerate(_MONITOR_RECONNECT_DELAYS, 1):
            if not available():
                break
            await asyncio.sleep(delay * random.uniform(1.0, 1.2))
            if self._tgdl_monitor_connect_lock.locked():
                return  # A separate explicit connection owns this transport.
            try:
                async with self._tgdl_monitor_connect_lock:
                    if not permitted() or not at_terminal(terminal) or not available():
                        return
                    check_server_wait()
                    # The sender's terminal Future can settle before the
                    # client's old update/keepalive tasks finish. Join before
                    # connect can replace their handles.
                    await cleanup_and_join(terminal)
                    if not permitted() or not at_terminal(terminal):
                        return
                    check_server_wait()
                    self._tgdl_monitor_retry_times.append(loop.time())
                    self._tgdl_monitor_connection_unverified = True
                    restored = False
                    try:
                        verified = await asyncio.wait_for(connect(), _MONITOR_RECONNECT_TIMEOUT)
                        if verified and not sender._transport_connected():
                            raise ConnectionError("Telegram transport ended during restoration")
                        restored = verified and permitted()
                    finally:
                        if not restored:
                            await cleanup_and_join()
                            terminal = self.disconnected
            except asyncio.CancelledError:
                raise
            except _MonitorRecoveryDeferred:
                if permitted():
                    log("[实时监控] Telegram 要求继续等待，不自动恢复连接。")
                return
            except _MONITOR_FLOOD_ERRORS as exc:
                self._tgdl_monitor_recovery_due = max(
                    self._tgdl_monitor_recovery_due, time.time() + max(1, exc.seconds),
                )
                if permitted():
                    log(f"[实时监控] Telegram 要求等待 {max(1, exc.seconds)} 秒，已停止连接恢复。")
                return
            except Exception as exc:
                if not permitted():
                    return
                if self._tgdl_monitor_connection_unverified or not _network_loss(exc):
                    log(f"[实时监控] 连接恢复已停止（{type(exc).__name__}），请检查网络或登录状态。")
                    return
                log(f"[实时监控] 第 {attempt} 次连接恢复失败（{type(exc).__name__}）。")
                continue
            if restored:
                self._tgdl_monitor_connection_unverified = False
                log("[实时监控] Telegram 连接已恢复，正在重新校验监听频道。")
                # Re-arm the terminal observer synchronously. A second loss
                # before the supervisor's next tick is still a real episode.
                on_restored()
            return
        if permitted():
            log("[实时监控] 连接恢复次数已用完，请检查网络后重新启动下载器。")

    def add_reconnect_callback(self, callback) -> None:
        """Subscribe to successful reconnects of the main Telegram transport."""
        self._tgdl_reconnect_callbacks.add(callback)

    def remove_reconnect_callback(self, callback) -> None:
        self._tgdl_reconnect_callbacks.discard(callback)

    async def _handle_auto_reconnect(self):
        # Telethon 1.46's public is_connected() remains true during automatic
        # reconnect; it has no public reconnect event. Hook the same callback
        # it registers with its main sender, preserving its normal handling.
        for callback in tuple(self._tgdl_reconnect_callbacks):
            try:
                callback()
            except Exception:
                self._log[__name__].exception("Telegram reconnect observer failed")
        await super()._handle_auto_reconnect()

    async def _preprocess_updates(self, updates, users, chats):
        self._tgdl_media_membership.natural_self_update(updates, users)
        return await super()._preprocess_updates(updates, users, chats)

    def flood_snapshot(self) -> dict[str, tuple[int, int]]:
        return {name: tuple(values) for name, values in self._tgdl_flood_counts.items()}

    def rpc_snapshot(self) -> dict[str, int]:
        return dict(self._tgdl_rpc_counts)

    @TelegramClient.flood_sleep_threshold.getter
    def flood_sleep_threshold(self):
        # Telethon 1.46 consults this property (not its _call argument) for
        # raw waits, and spends one of its few retry attempts on each. Let it
        # re-raise a media wait at once: _tgdl_call_with_media_deadline parks
        # the same request on the account's shared absolute deadline instead.
        waits = _inline_waits.get()
        return 0 if waits is not None and waits.client is self else super().flood_sleep_threshold

    def _tgdl_inline_waits(self, owner, request, flood_sleep_threshold) -> _InlineWaits:
        threshold = super().flood_sleep_threshold if flood_sleep_threshold is None else flood_sleep_threshold
        if isinstance(request, (GetFileRequest, GetCdnFileRequest)) and in_monitor_media_transfer(owner):
            return _InlineWaits(self, request, min(threshold, MONITOR_INLINE_WAIT), MONITOR_INLINE_WAIT_BUDGET)
        return _InlineWaits(self, request, threshold, INLINE_WAIT_BUDGET)

    async def _call(self, sender, request, ordered=False, flood_sleep_threshold=None):
        watch = reply_watch(sender)
        control = watch is not None and next(media_requests(request), None) is None
        with watch.control_call() if control else nullcontext():
            return await self._tgdl_call(sender, request, ordered, flood_sleep_threshold)

    async def _tgdl_call(self, sender, request, ordered, flood_sleep_threshold):
        owner = getattr(self, "_tgdl_cdn_parent", self)
        if owner is not self:
            self._tgdl_media_waits.share_authority(owner._tgdl_media_waits)
        waits = current_parallel_waits(owner)
        carries_media = next(media_requests(request), None) is not None
        if not carries_media and waits is None and _parallel_rpc_client.get() is None:
            return await self._call_with_diagnostics(sender, request, ordered, flood_sleep_threshold)
        # A CDN client may use a sender already observed by its parent. The
        # actual _call client, not the original sender wrapper's closure,
        # owns Telethon's method-specific flood cache.
        if carries_media:
            assist = owner._tgdl_media_assist
            assist.raise_pending_auth(assist.authorization_identity(sender, actual_media_dc(self, sender))
                                      if assist.enabled else None)
            self._tgdl_observe_sender(sender)
        # Even an unrelated nested call must not inherit another account's
        # actual-client token (it has no matching parallel file scope).
        token = _parallel_rpc_client.set(self)
        try:
            # Real transfer scopes cover every block of a file. A standalone
            # single media RPC (e.g. a preview) gets an anonymous token, so
            # it shares the account's budget without claiming a file slot.
            scope = media_transport_scope(owner) if carries_media and not isinstance(request, (list, tuple)) else nullcontext()
            with scope:
                send = partial(self._tgdl_send_routed, ordered=ordered, flood_sleep_threshold=flood_sleep_threshold)
                if self is owner and isinstance(request, GetFileRequest):
                    return await self._tgdl_media_cdn.get_file(sender, request, current_file_transport(owner), send)
                return await send(sender, request)
        finally:
            _parallel_rpc_client.reset(token)

    async def _tgdl_send_routed(self, sender, request, *, ordered, flood_sleep_threshold):
        """Send on this connection, or on one of the extra ones to the same DC."""
        owner = getattr(self, "_tgdl_cdn_parent", self)
        assist = owner._tgdl_media_assist
        media = next(media_requests(request), None) is not None
        amount = request.limit if isinstance(request, GetFileRequest) else 0
        while True:
            selected = assist.select(sender, request, current_file_transport(owner)) if self is owner else sender
            try:
                with assist.selected_call(selected, sender, media=media, amount=amount):
                    return await self._call_with_diagnostics(selected, request, ordered, flood_sleep_threshold)
            except Exception as exc:
                if selected is sender or not assist.moved(selected, exc):
                    raise
            await asyncio.sleep(0)  # Let that connection finish its own shutdown.

    async def _call_with_diagnostics(self, sender, request, ordered=False, flood_sleep_threshold=None):
        # Telethon 1.46 normally replaces the last RPC exception with a
        # generic ValueError. Keep its retries and all other calls unchanged.
        owner = getattr(self, "_tgdl_cdn_parent", self)
        idle = current_media_idle(owner)
        if idle is not None:
            # Telethon can sleep before sending due to a cached flood wait.
            waited = getattr(self, "_flood_waited_requests", {})
            for req in request if isinstance(request, (tuple, list)) else (request,):
                due = waited.get(getattr(req, "CONSTRUCTOR_ID", None), 0)
                idle.server_wait(max(0, round(due - time.time())))
            self._tgdl_observe_sender(sender)
        if not isinstance(request, (GetFileRequest, GetCdnFileRequest)):
            try:
                return await self._tgdl_call_with_media_deadline(sender, request, ordered, flood_sleep_threshold)
            except ValueError as exc:
                if exhausted_request(exc):
                    mark_control_failure(exc)
                raise
        if not in_monitor_media_transfer(owner):
            return await self._tgdl_call_with_media_deadline(sender, request, ordered, flood_sleep_threshold)
        self._tgdl_observe_sender(sender)
        call = _MediaCall(sender, request, self)
        token = _media_call.set(call)
        try:
            return await self._tgdl_call_with_media_deadline(sender, request, ordered, flood_sleep_threshold)
        except ValueError as exc:
            if not exhausted_request(exc):
                raise
            last = call.last_error
            if isinstance(last, (errors.TimedOutError, errors.TimeoutError)):
                raise MediaFetchTimeout("Telegram 取文件请求超时") from exc
            cause = type(last).__name__ if last is not None else "底层原因未知"
            raise MediaTransferFailure(f"{type(request).__name__} 重试耗尽（{cause}）") from exc
        finally:
            _media_call.reset(token)

    async def _tgdl_call_with_media_deadline(self, sender, request, ordered, flood_sleep_threshold):
        if next(media_requests(request), None) is None:
            # A nested ordinary RPC keeps Telethon's own flood handling.
            token = _inline_waits.set(None)
            try:
                return await super()._call(sender, request, ordered, flood_sleep_threshold)
            finally:
                _inline_waits.reset(token)
        waits = self._tgdl_inline_waits(getattr(self, "_tgdl_cdn_parent", self), request, flood_sleep_threshold)
        try:
            return await self._tgdl_call_through_waits(sender, request, ordered, waits)
        finally:
            waits.close(self._tgdl_media_waits)

    async def _tgdl_call_through_waits(self, sender, request, ordered, waits: _InlineWaits):
        ledger = self._tgdl_media_waits
        owner = getattr(self, "_tgdl_cdn_parent", self)
        scope = current_parallel_waits(owner)
        while True:
            if waits.own is not None:
                # This request alone was told to wait. It keeps its place in
                # the window; everything else goes on.
                remaining = ledger.own_remaining(waits.own)
                if remaining > 0:
                    idle = current_media_idle(owner)
                    if idle is not None:
                        idle.server_wait(remaining)
                    await asyncio.sleep(remaining)
                    continue
                waits.own = None
            blocked = ledger.blocked(request)
            if blocked is not None:
                waits.drop_share()
                transport = current_file_transport(owner)
                if transport is not None:
                    transport.waited = True
                remaining = ledger.remaining(blocked)
                if not waits.allows(remaining):
                    raise ledger.as_error(blocked, scope)
                # Never hold a network permit while sleeping. Another reply
                # can extend the due time meanwhile: check it again.
                waits.spent += remaining
                idle = current_media_idle(owner)
                if idle is not None:
                    idle.server_wait(remaining)
                await asyncio.sleep(remaining)
                continue
            await wait_native_sender_ready(sender, owner)
            if isinstance(request, (GetFileRequest, GetCdnFileRequest)):
                # Telethon itself sleeps a cached wait (>3s) of a source other
                # than our ledger before sending. It counts just the same.
                cached = ledger.cached_wait(request, self._flood_waited_requests)
                if 3 < cached <= waits.threshold:
                    waits.spent += cached
            token = _inline_waits.set(waits)
            try:
                return await super()._call(sender, request, ordered, waits.threshold)
            except MediaAuthorizationUnavailable:
                # A raw never-sent or retained old local queue state was
                # rejected, not an invented RPC error. Give its consumer a
                # still-unreported actual auth error once if one exists.
                owner._tgdl_media_assist.raise_pending_auth()
                raise
            except MediaSendDeferred:
                # A sibling's reply set or extended the deadline between our
                # check and the real send. This request was never sent and got
                # no response of its own: wait like any other blocked one.
                continue
            except (FloodWaitError, FloodPremiumWaitError) as raw:
                if isinstance(request, (GetFileRequest, GetCdnFileRequest)) and not self._no_updates:
                    # Pinned Telethon writes a direct media method's cache and
                    # immediately re-raises a raw wait without suspension.
                    # That write can be delayed relative to the raw receipt.
                    # Correct only this provably same response, not an
                    # unrelated native wait/cache entry.
                    ledger.reconcile_raised_cache(request, raw, self._flood_waited_requests)
                if waits.own is not None:
                    continue
                if not waits.allows(max(1, raw.seconds)):
                    raise
                if ledger.blocked(request) is None:
                    # The whole wait elapsed before this task ran again.
                    waits.spent += max(1, raw.seconds)
            finally:
                _inline_waits.reset(token)

    def _tgdl_observe_sender(self, sender) -> None:
        # Main and CDN clients are constructed before connect. Exported
        # senders are also preinstalled at their existing factory below.
        install_native_sender(sender)
        if getattr(sender, "_tgdl_observed", False):
            return
        send_original = sender.send

        def observing_send(request, ordered=False):
            actual = _parallel_rpc_client.get() or self
            owner = getattr(actual, "_tgdl_cdn_parent", actual)
            if owner is not actual:
                actual._tgdl_media_waits.share_authority(owner._tgdl_media_waits)
            scope = current_file_transport(owner)
            own = _inline_waits.get()
            if own is not None and (own.client is not actual or own.request is not unwrap_rpc(request)):
                own = None

            def perform_send(permit=None):
                if (getattr(self, "_tgdl_monitor_connection_unverified", False)
                        and sender is getattr(self, "_sender", None)
                        and not self._tgdl_monitor_control_call(request)):
                    # A main connection waiting for verification is not an
                    # authorization failure of the separate exported sender.
                    raise ConnectionError("Telegram 主连接尚未确认")
                if permit is not None and scope.before_send is not None:
                    scope.before_send()
                authorization = None
                if next(media_requests(request), None) is not None:
                    assist = owner._tgdl_media_assist
                    if assist.enabled:
                        authorization = assist.authorization_identity(sender, actual_media_dc(actual, sender))
                    assist.raise_pending_auth(authorization)
                blocked = actual._tgdl_media_waits.blocked(request)
                if blocked is not None:
                    if scope is not None:
                        scope.waited = True
                    raise blocked
                # Nothing may suspend between the final absolute server
                # deadline check and the true Telethon sender enqueue.
                if permit is not None:
                    require_native_sender_ready(sender)
                    if getattr(sender, "_tgdl_cdn", False):
                        def cdn_rejection():
                            return owner._tgdl_media_cdn.send_rejection(sender)
                        if (rejected := cdn_rejection()) is not None:
                            raise rejected
                        permit.first_pack_rejection = cdn_rejection
                    if not owner._tgdl_media_assist.can_send(sender,scope):
                        raise MediaAssistUnavailable("辅助媒体线已停止分派，按原调度重试")
                    if owner._tgdl_media_assist.owns(sender):
                        permit.first_pack_rejection = lambda: owner._tgdl_media_assist.trial_rejection(sender)
                    # Telethon's actual MessagePacker may select this same
                    # state after another request has reported a longer wait,
                    # including a library-internal requeue on reconnect.
                    def wait_remaining():
                        deferred = actual._tgdl_media_waits.blocked(request)
                        return actual._tgdl_media_waits.remaining(deferred) if deferred is not None else 0.0
                    permit.wait_remaining = wait_remaining
                    permit.flood_delayed = own is not None and own.delayed
                    if owner._tgdl_media_assist.enabled:
                        permit.authorization_rejection = lambda: owner._tgdl_media_assist.authorization_rejection(authorization, sender)
                    permit.sending(sender)
                result = send_original(request, ordered=ordered)
                requests = list(request) if isinstance(request, (tuple, list)) else [request]
                futures = result if isinstance(result, list) else [result]
                idle = current_media_idle(owner)
                waits = current_parallel_waits(owner)
                for req, future in zip(requests, futures):
                    raw = unwrap_rpc(req)
                    if (isinstance(raw, functions.help.GetConfigRequest) and actual is owner
                            and sender is actual._sender and owner._tgdl_media_assist.enabled):
                        owner._tgdl_media_assist.observe_config(sender, future)
                    if actual is owner and sender is owner._sender and self_request(raw):
                        owner._tgdl_media_membership.watch(sender, raw, future)
                    if not isinstance(raw, (GetFileRequest, GetCdnFileRequest)):
                        if (watch := reply_watch(sender)) is not None:
                            watch.watch_control(future, req)
                    if isinstance(raw, (GetFileRequest, GetCdnFileRequest)):
                        if actual is owner and sender is owner._sender:
                            owner._tgdl_media_membership.watch_primary_media(sender, future)
                        # What a CDN answers is no statement about the account.
                        if (permit is not None and owner._tgdl_media_assist.enabled
                                and not getattr(sender, "_tgdl_cdn", False)):
                            owner._tgdl_media_assist.observe_native_authorization(sender, future, authorization)
                        actual._tgdl_media_waits.watch(
                            raw, future, waits, partial(own.claim, permit) if own is not None and permit is not None else None)
                    if idle is not None:
                        future.add_done_callback(partial(defer_server_wait, idle))
                    call = _media_call.get()
                    if call is not None and call.sender is sender and raw is call.request:
                        if future.done():
                            call.observe(future)
                        else:
                            future.add_done_callback(call.observe)
                    if isinstance(raw, GetFileRequest):
                        future.add_done_callback(partial(
                            actual._tgdl_record_getfile_result, captured=capture_request(owner, sender),
                            file_key=current_file_key(owner),
                            accept_success=permit.healthy_consumer if permit is not None else None,
                        ))
                    elif isinstance(raw, GetCdnFileRequest):
                        captured = capture_request(owner, sender)
                        if captured is not None:
                            future.add_done_callback(partial(actual._tgdl_record_cdn_bytes, captured,
                                                            accept_success=permit.healthy_consumer if permit is not None else None))
                return result

            raw = unwrap_rpc(request)
            if scope is not None and isinstance(raw, (GetFileRequest, GetCdnFileRequest)):
                return owner._tgdl_transport.send(scope, actual_media_dc(actual, sender), raw.limit, perform_send,
                                                  share=own.take_share() if own is not None else None)
            # Low-level batch send/ordered dependencies and all non-media
            # RPCs retain the original Telethon contract. TGD's actual native
            # download iterators issue individual media requests.
            return perform_send()

        sender.send = observing_send
        sender._tgdl_observed = True

    def _tgdl_mirror_media_wait(self, constructor_id: int, deadline) -> None:
        # Retain compatibility with Telethon's existing cached checks, but its
        # shorter writes and early pop never waive our monotonic deadline.
        # No synthetic response or extra diagnostic is created.
        self._flood_waited_requests[constructor_id] = max(
            self._flood_waited_requests.get(constructor_id, 0.0), deadline.wall_until,
        )

    @staticmethod
    def _tgdl_record_cdn_bytes(captured: MediaRequest, future, *, accept_success=None) -> None:
        if not future.cancelled() and future.exception() is None and (accept_success is None or accept_success()):
            DiagnosticTelegramClient._tgdl_record_media_bytes(captured, future)

    @staticmethod
    def _tgdl_record_media_bytes(captured: MediaRequest, future) -> None:
        governor = captured.current_governor()
        if governor is not None and captured.uninterrupted():
            payload = getattr(future.result(), "bytes", None)
            if isinstance(payload, bytes) and payload:
                governor.on_success(captured.sent_at, len(payload))

    def _tgdl_record_getfile_result(
        self, future, *, captured: MediaRequest | None = None,
        file_key: tuple[int, int] | None = None, accept_success=None,
    ) -> None:
        if future.cancelled():
            return
        exc = future.exception()
        if exc is None:
            if captured is not None and (accept_success is None or accept_success()):
                self._tgdl_record_media_bytes(captured, future)
            return
        detail = f"｜频道ID={file_key[0]} 消息ID={file_key[1]}" if file_key else ""
        if isinstance(exc, (
            errors.ServerError, errors.RpcCallFailError,
            errors.RpcMcgetFailError, errors.InterdcCallErrorError,
            errors.TimedOutError, errors.InterdcCallRichErrorError,
        )):
            kind = type(exc).__name__
            count = self._tgdl_rpc_counts.get(kind, 0) + 1
            self._tgdl_rpc_counts[kind] = count
            print(
                f"[网络诊断] GetFileRequest RPC异常 {kind}，累计{count}次；"
                f"Telethon 将按原策略等待约2s后重试（非实际阻塞计时）{detail}"
            )
            return
        if not isinstance(exc, (FloodWaitError, FloodPremiumWaitError)):
            return
        kind = "FLOOD_PREMIUM_WAIT" if isinstance(exc, FloodPremiumWaitError) else "FLOOD_WAIT"
        count, seconds = self._tgdl_flood_counts[kind]
        self._tgdl_flood_counts[kind] = [count + 1, seconds + max(0, exc.seconds)]
        print(f"[网络诊断] 服务端原始响应 {kind} {exc.seconds}s (GetFileRequest) | "
              f"累计{count + 1}次，要求等待累计{seconds + max(0, exc.seconds)}s{detail}")

        if captured is not None and (governor := captured.current_governor()) is not None:
            governor.on_wait(captured.sent_at, exc.seconds, kind=kind)

    async def _download_file(self, input_location, file=None, **kwargs):
        # Telethon 1.46 restarts at byte zero on a CDN redirect. With a path
        # it recursively opens "wb"; it instead reuses caller-owned streams.
        if isinstance(file, StreamWriter) and kwargs.get("cdn_redirect") is not None:
            await file.restart()
        return await super()._download_file(input_location, file, **kwargs)

    async def _get_cdn_client(self, cdn_redirect):
        client = await super()._get_cdn_client(cdn_redirect)
        # Telethon may delegate the file to a child with a separate sender.
        # Only its successful CDN bytes may belong to this account's scope.
        owner = getattr(self, "_tgdl_cdn_parent", self)
        client._tgdl_cdn_parent = owner
        client._tgdl_media_waits.share_authority(owner._tgdl_media_waits)
        return client

    async def _create_exported_sender(self, dc_id):
        """Own the new media sender until Telethon can publish it in its cache."""
        # Telethon 1.46 opens two transport tasks *before* generating the key.
        # Its _borrow_exported_sender only registers the sender once this
        # method returns. A realtime sibling win can cancel us in that gap.
        dc = await self._get_dc(dc_id)
        wire = self._connection(
            dc.ip_address, dc.port, dc.id, loggers=self._log,
            proxy=self._proxy, local_addr=self._local_addr,
        )
        sender = MTProtoSender(None, loggers=self._log)
        sender._tgdl_native_route_owner = ref(self)
        install_native_sender(sender)
        try:
            await sender.connect(wire)
            auth = await self(functions.auth.ExportAuthorizationRequest(dc_id))
            init = copy(self._init_request)
            init.query = functions.auth.ImportAuthorizationRequest(id=auth.id, bytes=auth.bytes)
            await sender.send(functions.InvokeWithLayerRequest(LAYER, init))
            return sender
        except (Exception, asyncio.CancelledError) as failure:
            # Only this uncached sender belongs to us. Join its disconnect
            # before releasing the borrow lock, including on repeated stop.
            closing = asyncio.gather(sender.disconnect(), return_exceptions=True)
            interrupted = None
            while not closing.done():
                try:
                    await asyncio.shield(closing)
                except asyncio.CancelledError as exc:
                    interrupted = exc
            issue, = closing.result()
            if isinstance(issue, BaseException):
                self._log[__name__].warning("Media DC cleanup failed: %s", type(issue).__name__)
            if interrupted is not None and not isinstance(failure, asyncio.CancelledError):
                raise interrupted
            raise

    async def _borrow_exported_sender(self, dc_id):
        sender = await super()._borrow_exported_sender(dc_id)
        self._tgdl_observe_sender(sender)
        return sender

    async def _return_exported_sender(self, sender):
        # Telethon's iterator clears its sender reference in finally, even
        # when canceled awaiting the shared borrow lock. Finish this *one*
        # real return before honoring cancellation, including an implicit
        # close after reading the last short block.
        await join_cleanup(super()._return_exported_sender(sender))


def build_client(settings: Settings) -> TelegramClient:
    # Telethon 1.x accepts a SOCKS5 proxy tuple. Use python-socks for async sockets.
    proxy = None
    if settings.proxy_host:
        proxy = (
            "socks5",
            settings.proxy_host,
            settings.proxy_port or 1080,
            True,
            settings.proxy_username,
            settings.proxy_password,
        )
    return DiagnosticTelegramClient(
        str(settings.session_path or SESSION_PATH),
        settings.api_id,
        settings.api_hash,
        proxy=proxy,
        device_model="TG Media Downloader",
        app_version="1.0.0",
        system_version="Windows",
    )


def validate_login_phone(raw: str) -> str:
    """Validate before Telethon retries an invalid callable phone forever."""
    digits = parse_phone(raw)
    if not digits or not digits.isascii() or not digits.isdigit():
        raise TGDLInputError("手机号格式无效，请输入加号、国家或地区代码和手机号。")
    return "+" + digits


async def ensure_login(client: TelegramClient, phone: str | None) -> None:
    if phone:
        await client.start(phone=validate_login_phone(phone))
    else:
        await client.start()  # Keep Telethon's interactive default phone prompt.
    me = await client.get_me()
    if me is None:
        raise TGDLInputError("Login failed.")
    name = " ".join(part for part in (me.first_name, me.last_name) if part)
    username = f"@{me.username}" if me.username else ""
    print(f"Logged in as {name} {username} (id={me.id})".strip())
