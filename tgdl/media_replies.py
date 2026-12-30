"""Notice Telegram media replies that will never arrive, and restart their connection.

Pinned Telethon keeps a sent request pending until a reply or a disconnect. It
has neither a receive timeout nor a state query for one lost message, so a lost
reply would hold its lane and its share of the request budget indefinitely.
Telethon's own reconnect opens a new MTProto session and sends every pending
request again; only the decision to start it is made here.
"""
from __future__ import annotations

import asyncio
import math
import time
from contextlib import contextmanager
from dataclasses import dataclass
from weakref import WeakKeyDictionary, WeakSet

from telethon import errors, functions
from telethon.extensions import BinaryReader
from telethon.tl.core import RpcResult
from telethon.tl.tlobject import TLRequest
from telethon.tl.types import MsgsAck

from tgdl.media_observability import lost_reply_suffix
from tgdl.monitor_rpc import media_requests

LOST_REPLY_SECONDS = 30.0
MAX_LOST_REPLY_SECONDS = 120.0
# A slow but healthy link answers roughly in order. A reply to something sent
# this much later means that the earlier answer is not merely still queued.
OVERTAKEN_SECONDS = 10.0
RECHECK_SECONDS = 5.0
_MAX_CONTROL_EVIDENCE = 128
_CONTROL_TERMINAL = (errors.AuthKeyDuplicatedError, errors.AuthKeyInvalidError,
                     errors.AuthKeyUnregisteredError, errors.SessionRevokedError,
                     errors.SessionExpiredError, errors.UserDeactivatedError,
                     errors.UserDeactivatedBanError)
_MEDIA_IDS = (functions.upload.GetFileRequest.CONSTRUCTOR_ID,
              functions.upload.GetCdnFileRequest.CONSTRUCTOR_ID)


@dataclass
class _Control:
    token: int
    source: tuple
    request_id: int
    state_id: int | None = None
    msg_id: int | None = None
    received: bool = False
    earlier: tuple[int, ...] = ()  # Unanswered copies of this same request on older wires.


class MediaRecoveryVeto(RuntimeError):
    """Local watchdog recovery stopped at the terminal authorization boundary."""


class ReplyWatch:
    """Reply progress of the media requests actually on one sender's wire."""

    def __init__(self, sender, permits: dict) -> None:
        self.sender = sender
        self._permits = permits
        self._timer: asyncio.TimerHandle | None = None
        self.timeout = LOST_REPLY_SECONDS
        self._last_reply = -math.inf
        self._newest_answered = -math.inf
        self._restarted = -math.inf
        self._control_pending = WeakKeyDictionary()
        self._control_calls = 0
        self._control_sequence = 0
        self._control_waits = {}
        self._control_terminal = set()
        self._control_unknown = {}
        self._control_unavailable = False
        self._local_controls = WeakSet()
        self._local_task = None
        self._local_source = None
        self._local_terminal = None
        self._local_owner = None
        self._local_epoch = None
        self._local_lost = ()
        connect = sender._connect
        # The actual Telethon dispatch table captures a bound handler at
        # construction, so wrap both entry points of this instance only.
        # Preserve subclasses' original handler (in particular CDN checks).
        original_rpc = sender._handle_rpc_result
        dispatched_rpc = sender._handlers[RpcResult.CONSTRUCTOR_ID]

        def observe_handler(native):
            async def observed(message):
                try:
                    self._observe_control_result(message)
                except Exception:
                    # A lost local proof must not alter native processing.
                    self._control_unavailable = True
                return await native(message)
            return observed

        sender._handle_rpc_result = observe_handler(original_rpc)
        sender._handlers[RpcResult.CONSTRUCTOR_ID] = observe_handler(dispatched_rpc)

        async def checked_connect(*args, **kwargs):
            # Only our exact watchdog task is intercepted. Telethon's normal
            # transport-loss reconnect, initial connect and other callers
            # keep their original path.
            if asyncio.current_task() is self._local_task:
                rejection = self._dial_rejection()
                if rejection is not None:
                    # The old wire was already closed. Let the actual
                    # terminal hook settle its remaining MediaRequestStates;
                    # never start a new dial after a real auth failure.
                    await sender._disconnect(error=rejection)
                    raise rejection
            return await connect(*args, **kwargs)

        sender._connect = checked_connect

    def _source(self):
        wire = self.sender._connection
        return (wire, self.sender._send_loop_handle,
                getattr(self.sender.auth_key, "key_id", None),
                getattr(self.sender, "dc_id", getattr(wire, "_dc_id", None)))

    @staticmethod
    def _credential(source):
        return source[2], source[3]

    @contextmanager
    def control_call(self):
        # A control call may be resolving or sleeping between raw requests.
        # Retain its ordinary Telethon lifecycle; only veto local recovery.
        self._control_calls += 1
        try:
            yield
        finally:
            self._control_calls -= 1

    def _new_control(self, future, request_id, source) -> _Control | None:
        if len(self._control_pending) >= _MAX_CONTROL_EVIDENCE and future not in self._control_pending:
            self._control_unavailable = True
            return None
        self._control_sequence += 1
        observed = _Control(self._control_sequence, source, request_id)
        self._control_pending[future] = observed
        return observed

    def watch_control(self, future, request) -> None:
        """Observe actual native controls, never their caller/queue semantics."""
        if self._local_source is not None and self._source() == self._local_source:
            # Even when the bounded evidence observer overflows, retain
            # the exact weak identities of controls newly queued during
            # our local close, so terminal veto can settle them all.
            self._local_controls.add(future)
        if future not in self._control_pending:
            if self._new_control(future, id(request), self._source()) is None:
                return
            if future.done():
                self._finish_control(future)
            else:
                future.add_done_callback(self._finish_control)

    def control_packed(self, state) -> None:
        # An original RequestState can be packed on a later native loop
        # with a different msg_id, without a new sender.send call.
        if not isinstance(state.request, TLRequest) or next(media_requests(state.request), None) is not None:
            return
        future = state.future
        source = self._source()
        observed = self._control_pending.get(future)
        if observed is None:
            self.watch_control(future, state.request)
            observed = self._control_pending.get(future)
        if observed is None:
            return
        if observed.request_id != id(state.request):
            self._control_unavailable = True
            return
        if observed.source != source:
            earlier = ()
            if future.cancelled() and observed.msg_id is not None and not observed.received:
                self._unknown_control(observed)
                earlier = tuple(token for token in (*observed.earlier, observed.token)
                                if token in self._control_unknown)
            observed = self._new_control(future, id(state.request), source)
            if observed is None:
                return
            observed.earlier = earlier
        observed.state_id = id(state)
        observed.msg_id = state.msg_id
        observed.received = False
        if future.cancelled():
            self._unknown_control(observed)

    def _unknown_control(self, observed) -> None:
        if observed.token not in self._control_unknown and len(self._control_unknown) >= _MAX_CONTROL_EVIDENCE:
            self._control_unavailable = True
        else:
            self._control_unknown[observed.token] = observed.source

    def _note_control_error(self, observed, error) -> None:
        credential = self._credential(observed.source)
        if isinstance(error, _CONTROL_TERMINAL):
            if credential not in self._control_terminal and len(self._control_terminal) >= _MAX_CONTROL_EVIDENCE:
                self._control_unavailable = True
            else:
                self._control_terminal.add(credential)
        elif isinstance(error, errors.FloodError) and isinstance(getattr(error, "seconds", None), int):
            now = time.monotonic()
            for old, due in tuple(self._control_waits.items()):
                if due <= now:
                    del self._control_waits[old]
            if credential not in self._control_waits and len(self._control_waits) >= _MAX_CONTROL_EVIDENCE:
                self._control_unavailable = True
            else:
                self._control_waits[credential] = max(
                    self._control_waits.get(credential, -math.inf), now + max(1, error.seconds))
        elif (isinstance(error, (errors.UnauthorizedError, errors.AuthKeyNotFound))
              or type(error) in (errors.AuthKeyError, errors.FloodError)):
            # Nonterminal/unknown authorization is only uncertain, and so is
            # a wait that does not say how long. Known non-auth 406 and other
            # 420 subclasses keep their ordinary meanings.
            self._unknown_control(observed)

    def _observe_control_result(self, message) -> None:
        # Look up precisely the state the native handler is about to pop.
        # A canceled original Future loses the RPC error inside Telethon;
        # the actual decoded server response is still here.
        if not self._control_pending:
            return
        raw = message.obj
        state = self.sender._pending_state.get(raw.req_msg_id)
        if state is None:
            return
        future = state.future
        observed = self._control_pending.get(future)
        if observed is None:
            return
        if ((observed.state_id, observed.request_id, observed.msg_id, observed.source)
                != (id(state), id(state.request), state.msg_id, self._source())
                or state.msg_id != raw.req_msg_id or observed.received):
            return
        # A canceled return with no error is only proven successful if
        # its actual result parses, exactly as the pinned native handler
        # does. No result is published by this passive check.
        if future.cancelled() and raw.error is None:
            try:
                with BinaryReader(raw.body) as reader:
                    state.request.read_result(reader)
            except Exception:
                self._unknown_control(observed)
                return
        observed.received = True
        self._control_unknown.pop(observed.token, None)
        if raw.error is None or 0 < raw.error.error_code < 500:
            # The server has now judged this same request. Whatever the lost
            # answers to its earlier copies said about this authorization or
            # a wait, this one says too. An internal error judges nothing.
            credential = self._credential(observed.source)
            for token in observed.earlier:
                old = self._control_unknown.get(token)
                if old is not None and self._credential(old) == credential:
                    del self._control_unknown[token]
        if raw.error is not None:
            self._note_control_error(observed, errors.rpc_message_to_error(raw.error, state.request))
        if future.cancelled():
            self._control_pending.pop(future, None)

    def _finish_control(self, future) -> None:
        observed = self._control_pending.get(future)
        if observed is None:
            return
        if future.cancelled():
            if observed.received:
                self._control_pending.pop(future, None)
                return
            if observed.msg_id is None and any(
                    state is not None and state.future is future and state.msg_id is None
                    for state in self.sender._send_queue._deque):
                # A never-packed state may still be sent by native code.
                # Its first real pack, if any, records the uncertainty.
                return
            self._unknown_control(observed)
            return
        self._control_pending.pop(future, None)
        error = future.exception()
        if not observed.received and error is not None and observed.msg_id is not None:
            # Some native terminal/control paths use a non-RpcResult. Do not
            # claim a server wait from such a result; only a loss of proof.
            if isinstance(error, (errors.UnauthorizedError, errors.AuthKeyError, errors.AuthKeyNotFound)):
                self._unknown_control(observed)

    def _verified_new_source(self, source) -> bool:
        # This is existing, passive standard self proof, not another RPC.
        # A media-only/export/CDN wire cannot confer root identity.
        owner_ref = getattr(self.sender, "_tgdl_native_route_owner", None)
        owner = owner_ref() if owner_ref is not None else None
        membership = getattr(owner, "_tgdl_media_membership", None)
        return (owner is not None and owner._sender is self.sender and not getattr(self.sender, "_tgdl_cdn", False)
                and membership is not None and membership.verified_current_identity()
                and self._source() == source)

    def _control_facts_blocking(self) -> bool:
        # A raw can already be done while its callback is scheduled. The
        # real RPC handler recorded actual evidence before completing it.
        for future in tuple(self._control_pending):
            if future.done():
                self._finish_control(future)
        source = self._source()
        credential = self._credential(source)
        if self._control_unknown and self._verified_new_source(source):
            # Only independently verified current root identity clears
            # older-generation uncertainty, not same-generation checks.
            cleared = {token for token, old in self._control_unknown.items()
                       if self._credential(old) == credential and old != source}
            for token in cleared:
                del self._control_unknown[token]
            # The old canceled Future may still be referenced by its
            # consumer. Do not recreate uncertainty at the next poll.
            # Any actual subsequent native pack registers its new source.
            for future, observed in tuple(self._control_pending.items()):
                if future.cancelled() and observed.token in cleared:
                    self._control_pending.pop(future, None)
        return (self._control_unavailable or credential in self._control_terminal
                or self._control_waits.get(credential, -math.inf) > time.monotonic()
                or any(self._credential(old) == credential for old in self._control_unknown.values()))

    def _control_blocking(self) -> bool:
        return self._control_facts_blocking() or self._control_calls > 0

    def local_old_loop(self) -> bool:
        # A local restart is already committed but the old native loop may
        # be parked inside MessagePacker.get. Wake it empty, so controls
        # accepted during the asynchronous close are never sent on it.
        return (self._local_epoch is not None and self._local_source is not None
                and asyncio.current_task() is self._local_source[1])

    def _dial_rejection(self) -> Exception | None:
        # Late ordinary-control results can become visible while the old
        # asynchronous socket close is still pending.
        if self._local_source != self._source() or self._control_facts_blocking():
            return MediaRecoveryVeto("媒体响应恢复期间原连接授权或服务器等待状态已无法确认")
        owners = {permit.scope.owner for permit in self._local_lost}
        if any(any(method not in _MEDIA_IDS and due > time.time()
                   for method, due in owner._flood_waited_requests.items()) for owner in owners):
            return MediaRecoveryVeto("媒体响应恢复期间 Telegram 要求等待控制请求")
        for permit in self._local_lost:
            if permit.authorization_rejection is not None:
                rejection = permit.authorization_rejection()
                if rejection is not None:
                    return rejection
        return None

    def local_terminal_candidate(self):
        # Native reconnect keeps the original shared terminal Future until
        # the actual connection ends. Snapshot the exact local election
        # before the native disconnect awaits I/O, including user stop after
        # it canceled the local reconnect task.
        sender = self.sender
        terminal = self._local_terminal
        if (self._local_epoch is not None and self._local_source == self._source()
                and self._local_owner is getattr(sender, "_tgdl_native_route_owner", None)
                and terminal is not None and sender._disconnected is terminal and not terminal.done()):
            return self._local_epoch
        return None

    def settle_local_terminal(self, candidate, terminal_error) -> None:
        sender = self.sender
        terminal = self._local_terminal
        if (candidate is None or candidate is not self._local_epoch
                or self._local_owner is not getattr(sender, "_tgdl_native_route_owner", None)
                or sender._connection is not None or sender._user_connected
                or terminal is None or sender._disconnected is not terminal
                or not terminal.done() or terminal.cancelled()
                or terminal.exception() is not terminal_error):
            return
        # Native terminal intentionally leaves the send queue intact.
        # Withdraw only exact new controls accepted during this local
        # close and provably never packed, not any unrelated control/ACK.
        rejection = terminal_error if terminal_error is not None else ConnectionError(
            "Telegram 主连接在媒体恢复期间已关闭，控制请求尚未发出")
        queue = sender._send_queue._deque
        for state in tuple(queue):
            if (state is not None and state.future in self._local_controls and state.msg_id is None):
                queue.remove(state)
                observed = self._control_pending.pop(state.future, None)
                if observed is not None and observed.msg_id is None:
                    self._control_unknown.pop(observed.token, None)
                if not state.future.done():
                    state.future.set_exception(rejection)
        sender._send_queue._ready.set()
        self._clear_local_epoch()

    def _clear_local_epoch(self) -> None:
        self._local_source = None
        self._local_terminal = None
        self._local_owner = None
        self._local_epoch = None
        self._local_controls.clear()

    def _local_finished(self, task) -> None:
        if task is self._local_task:
            self._local_task = None
            self._local_lost = ()
            if self._local_epoch is None:
                return  # Actual terminal already settled the exact states.
            sender = self.sender
            # A successful native replacement starts a genuine new send
            # loop. Its controls now belong to ordinary native dispatch.
            # A merely canceled recovery task proves no terminal at all:
            # preserve the weak identities and exact old-loop fence.
            if (sender._user_connected and sender._connection is not None
                    and sender._disconnected is self._local_terminal
                    and not self._local_terminal.done() and sender._send_loop_handle is not None
                    and sender._send_loop_handle is not self._local_source[1]
                    and not sender._send_loop_handle.done()):
                self._clear_local_epoch()

    def restarting(self) -> bool:
        # Telethon clears _reconnecting before it has connected again.
        task = self.sender._reconnect_task
        return self.sender._reconnecting or (task is not None and not task.done())

    def packed(self, permit) -> None:
        if self._timer is None:
            self._arm(self.timeout)

    def answered(self, permit) -> None:
        now = self._last_reply = permit.gate._clock()
        self._newest_answered = max(self._newest_answered, permit.packed_at)
        if self.timeout > LOST_REPLY_SECONDS and now - self._restarted > 2 * self.timeout:
            self.timeout = LOST_REPLY_SECONDS

    def _arm(self, delay: float) -> None:
        self._timer = asyncio.get_running_loop().call_later(delay + 0.000001, self._check)

    def _check(self) -> None:
        self._timer = None
        # A request held back in the send queue (a server wait, a reconnect)
        # is not on the wire and cannot have lost its reply.
        flying = {state.future for state in self.sender._pending_state.values()}
        waiting = [permit for raw, permit in self._permits.items()
                   if permit.packed and raw in flying and not raw.done() and permit.interested()]
        if not waiting or self.restarting():
            return  # The next real pack arms the watch again.
        now = waiting[0].gate._clock()
        overdue = [permit for permit in waiting if now - permit.packed_at >= self.timeout]
        silent = now - self._last_reply >= self.timeout
        lost = [permit for permit in overdue
                if silent or self._newest_answered - permit.packed_at >= OVERTAKEN_SECONDS]
        if lost and self.restart(lost):
            return
        oldest = min(permit.packed_at for permit in waiting)
        self._arm(RECHECK_SECONDS if overdue else self.timeout - (now - oldest))

    def restart(self, lost: list, *, blocked_orphans: bool = False) -> bool:
        """Recover only actual media loss, without replaying unrelated RPCs.

        An abandoned request is not itself a reason to restart; only the
        gate can prove that expired orphans block current work.
        """
        if self.restarting():
            return True
        if self._local_epoch is not None and self._source() == self._local_source:
            return False  # A canceled local attempt still awaits its real terminal.
        if not self.sender._user_connected:
            return False
        sender = self.sender
        flying = {state.future for state in sender._pending_state.values()}
        lost = [p for p in lost if p.raw in flying and not p.raw.done()
                and (p.interested() or blocked_orphans)]
        if not lost:
            return False
        # Telethon _reconnect() requeues *every* pending RPC, not just media.
        # Do not force that on unrelated control/Bot calls or on an active
        # server wait/auth failure. ACKs are protocol bookkeeping.
        queued = tuple(sender._send_queue._deque)
        if self._control_blocking() or any(raw not in self._permits for raw in flying):
            return False
        if any(state.future not in self._permits
               and not isinstance(state.request, MsgsAck) for state in queued if state is not None):
            return False
        owners = {p.scope.owner for p in lost}
        if any(owner._tgdl_media_waits.has_any_wait()
               or any(due > time.time() for due in owner._flood_waited_requests.values())
               or getattr(owner, "_tgdl_monitor_connection_unverified", False)
               for owner in owners):
            return False
        if any(p.authorization_rejection is not None and p.authorization_rejection() is not None
               for p in lost):
            return False
        for gate in {permit.gate for permit in lost}:
            gate.replies_lost([permit for permit in lost if permit.gate is gate])
        try:
            print(f"[网络诊断] {len(lost)} 个媒体请求超过 {self.timeout:g} 秒没有收到响应，重建该连接并重发未完成的请求"
                  + lost_reply_suffix(sender, lost, blocked_orphans=blocked_orphans))
        except Exception:
            pass  # A read-only diagnostic cannot veto an already-decided restart.
        self._restarted = lost[0].gate._clock()
        # Repeated losses restart less and less often, as every restart also
        # interrupts the healthy requests of the same connection.
        self.timeout = min(MAX_LOST_REPLY_SECONDS, self.timeout * 2)
        self._clear_local_epoch()
        self._local_source = self._source()
        self._local_terminal = self.sender._disconnected
        self._local_owner = getattr(self.sender, "_tgdl_native_route_owner", None)
        self._local_epoch = object()
        self._local_lost = tuple(lost)
        self.sender._start_reconnect(ConnectionError("Telegram 媒体响应丢失"))
        task = self.sender._reconnect_task
        if task is not None and not task.done():
            self._local_task = task
            task.add_done_callback(self._local_finished)
        else:
            self._clear_local_epoch()
            self._local_lost = ()
        return self.restarting()


def reply_watch(sender) -> ReplyWatch | None:
    return getattr(sender, "_tgdl_reply_watch", None)
