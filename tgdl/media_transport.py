"""Shared native media request admission; no task allocation or file I/O policy."""
from __future__ import annotations

import asyncio
import math
import time
from collections import OrderedDict, deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass

from telethon import errors
from telethon.network.mtprotosender import MTProtoSender

from tgdl.media_idle import current_media_idle
from tgdl.media_routes import PackedRoute, SenderPoolPolicy, BLOCK_BYTES
from tgdl.monitor_rpc import MEDIA_WAIT_ERRORS, MediaTransferFailure

REQUEST_BYTES = 128 * 1024
COLD_REQUESTS = 4
MAX_REQUESTS = 16
PREMIUM_MAX_REQUESTS = 32
MAX_LOGICAL_RANGES = MAX_REQUESTS  # Ordinary/unknown per-file default.
MAX_REQUEST_BYTES = MAX_REQUESTS * REQUEST_BYTES
PREMIUM_MAX_REQUEST_BYTES = PREMIUM_MAX_REQUESTS * REQUEST_BYTES
RECOVERY_BYTES = 2 * 1024 * 1024
RECOVERY_SECONDS = 8.0
IDLE_WINDOW_SECONDS = 300.0
ORPHAN_GRACE_SECONDS = 30.0
SENDER_HANDOFF_SECONDS = 5.0
ASSIST_HEALTHY_BYTES = 16 * 1024 * 1024
ASSIST_REMAINING_BYTES = 8 * 1024 * 1024


class MediaAuthorizationUnavailable(RuntimeError):
    """A local admission stop after confirmed shared authorization loss."""

    def __init__(self) -> None:
        super().__init__("当前原生媒体授权已失效，请重新确认账号登录状态")


class MediaAuthorizationCapacityUnavailable(MediaAuthorizationUnavailable):
    """The bounded local protection record cannot safely admit new media."""

    def __init__(self) -> None:
        RuntimeError.__init__(self, "本实例媒体授权身份保护记录已满，已停止原生媒体请求；请正常重建已核实的客户端")


class MediaTransportBusy(MediaTransferFailure):
    """The original sender still owns abandoned on-wire requests."""


def _remove_queued_request(sender, future, *, only_unsent: bool) -> bool:
    """Pinned Telethon 1.46: remove only this exact RequestState identity.

    MessagePacker.get has no suspension between deque removal, packing, and
    handing the state to the sender. A None msg_id still in the deque is
    provably not packed/sent; a retransmitted state retains its original ID.
    Never cancel a packed request just because its consumer stopped waiting.
    """
    if not isinstance(sender, MTProtoSender):
        return False
    queue = sender._send_queue._deque
    states = [state for state in queue if state.future is future]
    if not states:
        return False
    if only_unsent and (any(state.msg_id is not None for state in states)
                        or any(state.future is future for state in sender._pending_state.values())):
        return False
    for state in states:
        queue.remove(state)
    sender._send_queue._ready.set()
    return True


def install_native_sender(sender) -> asyncio.Event | None:
    """Install an instance's queue/terminal hooks before accepting media.

    Pinned MTProtoSender internally requeues an existing RequestState without
    invoking send() again. A different raw request may have reported a server
    wait meanwhile. Filter eligibility immediately before the library's own
    packer selects requests; never replace its packing/ordering/crypto logic,
    or claim that an already delivered encrypted packet can be recalled.
    """
    if not isinstance(sender, MTProtoSender):
        return None
    if not hasattr(sender, "_tgdl_native_media_futures"):
        tracked = sender._tgdl_native_media_futures = {}
        ready = sender._tgdl_native_ready = asyncio.Event()
        old_loop = sender._send_loop_handle
        if old_loop is None or old_loop.done():
            ready.set()  # Installed before a real sending loop can start.
        disconnect = sender._disconnect
        packer = sender._send_queue
        pack = packer.get
        process_message = sender._process_message
        waiting_for_media = False

        async def process_and_wake(message):
            try:
                return await process_message(message)
            finally:
                # A normal RPC result records its ACK in _pending_ack but
                # need not append an item to MessagePacker. If blocked media
                # is the only queued work, let the real send loop wake and
                # construct its own ACK; never alter contents/order ourselves.
                if waiting_for_media and sender._pending_ack:
                    packer._ready.set()

        async def pack_now():
            batch, wire = await pack()
            for state in batch or ():
                if (permit := tracked.get(state.future)) is not None:
                    permit.mark_packed()
            return batch, wire

        async def get_eligible():
            nonlocal waiting_for_media
            if asyncio.current_task() is sender._send_loop_handle:
                ready.set()
            while True:
                queue = packer._deque
                if not queue:
                    packer._ready.clear()
                    await packer._ready.wait()
                    if not queue:
                        # Preserve the native packer's empty wake contract;
                        # its send loop may have ACK/exit work at the top.
                        return None, None
                if not tracked:
                    return await pack()
                blocked = []
                plans = {}
                until = math.inf
                for state in tuple(queue):
                    accepted = tracked.get(state.future)
                    if accepted is None:
                        continue
                    if state.future.done():
                        # Its raw callback may be waiting for one scheduling
                        # turn. Never repack a completed tracked request.
                        if state in queue:
                            queue.remove(state)
                        continue
                    if (not accepted.packed and (accepted.consumer.cancelled() or not accepted.scope.active)
                            and _remove_queued_request(sender,state.future,only_unsent=True)):
                        state.future.cancel()
                        continue
                    rejection = accepted.authorization_rejection() if accepted.authorization_rejection is not None else None
                    if rejection is not None:
                        if not accepted.packed and _remove_queued_request(sender, state.future, only_unsent=True):
                            # This exact state has never been packed. Local
                            # rejection is not an RPC response or a raw wait.
                            state.future.set_exception(rejection)
                        else:
                            # A previously submitted/requeued state may
                            # still have an actual response. Block replay,
                            # release only the consumer, retain raw future
                            # and permit until response or proven terminal.
                            accepted.authorization_deferred = True
                            if not accepted.consumer.done():
                                accepted.consumer.set_exception(rejection)
                            blocked.append(state)
                        continue
                    delay = accepted.packer_wait()
                    if delay > 0:
                        blocked.append(state)
                        until = min(until, delay)
                        continue
                    if not accepted.packed:
                        plan = plans.get(accepted.gate)
                        if plan is None:
                            accepted.gate._sync_capacity()
                            plan = plans[accepted.gate] = _PackingPlan(accepted.gate)
                        if not plan.admit(accepted):
                            first_defer = not accepted.capacity_deferred
                            accepted.defer_capacity()
                            blocked.append(state)
                            if first_defer and plan.route(accepted) is not None:
                                # A route-only obstruction can outlive the
                                # account-level orphan timer. Recheck after
                                # this synchronous packer selection, never
                                # mutate its blocked list during iteration.
                                asyncio.get_running_loop().call_soon(accepted.gate._fail_blocked_orphans)
                if not queue:
                    return None, None
                if not blocked:
                    return await pack_now()
                if len(blocked) < len(queue):
                    # The pinned packer does not suspend when its deque is
                    # nonempty. Let it pack only the eligible states; then
                    # restore the excluded identities before yielding to any
                    # other task. These tracked requests are single media
                    # calls, never members of an ordered dependency list.
                    for state in blocked:
                        queue.remove(state)
                    try:
                        return await pack_now()
                    finally:
                        queue.extendleft(reversed(blocked))
                # Every state is currently deferred. New ACK/control or
                # eligible media for another method wakes the normal sender
                # promptly; a very early timer wake simply rechecks the
                # authoritative absolute deadline.
                if sender._pending_ack:
                    return None, None
                packer._ready.clear()
                waiting_for_media = True
                try:
                    if math.isinf(until):
                        await packer._ready.wait()
                    else:
                        await asyncio.wait_for(packer._ready.wait(), timeout=until)
                except asyncio.TimeoutError:
                    pass
                finally:
                    waiting_for_media = False
                if not queue or sender._pending_ack:
                    return None, None

        async def disconnect_and_retire(*args, **kwargs):
            terminal_error = kwargs.get("error",args[0] if args else None)
            try:
                return await disconnect(*args, **kwargs)
            finally:
                # The native terminal disconnect clears _pending_state but
                # leaves its packer deque. Once fully stopped, remove only
                # our tracked states so a later connection cannot replay a
                # request whose accounting permit has already been released.
                if sender._connection is None and not sender._user_connected:
                    # All previous sender loops are gone; a subsequent
                    # connect can only enter the installed packer hook.
                    ready.set()
                    for raw in tuple(tracked):
                        _remove_queued_request(sender, raw, only_unsent=False)
                        if not raw.done():
                            if terminal_error is not None:
                                raw.set_exception(terminal_error)
                            else:
                                raw.cancel()

        packer.get = get_eligible
        sender._process_message = process_and_wake
        sender._disconnect = disconnect_and_retire
        if not ready.is_set() and not packer._deque:
            # A legacy get may already be asleep inside the real send loop.
            # Wake its empty queue using the original event; no media can
            # enter until that actual loop enters the installed getter.
            packer._ready.set()
    return sender._tgdl_native_ready


async def wait_native_sender_ready(sender, owner) -> None:
    event = install_native_sender(sender)
    if event is None or event.is_set():
        return
    idle = current_media_idle(owner)
    with idle.local_wait(progress=False) if idle is not None else nullcontext():
        try:
            await asyncio.wait_for(event.wait(), timeout=SENDER_HANDOFF_SECONDS)
        except asyncio.TimeoutError as exc:
            raise MediaTransportBusy("原生媒体发送队列尚未就绪，稍后重试") from exc


def require_native_sender_ready(sender) -> None:
    if isinstance(sender, MTProtoSender):
        event = getattr(sender, "_tgdl_native_ready", None)
        if event is None or not event.is_set():
            raise MediaTransportBusy("原生媒体发送队列尚未就绪，稍后重试")


def _track_native_sender(sender, future, permit) -> None:
    if isinstance(sender, MTProtoSender):
        # The synchronous final-send guard already proved installation and
        # handoff. Never install after enqueuing the first media state.
        sender._tgdl_native_media_futures[future] = permit


@dataclass(eq=False)
class FileTransport:
    """An opaque admitted transfer, with only its technical control callbacks."""

    owner: object
    before_send: Callable[[], None] | None = None
    pause: object | None = None
    cap: Callable[[], int] = lambda: MAX_REQUESTS
    rate: Callable[[], float] = lambda: 0.0
    remaining: Callable[[], int] = lambda: 0
    summary: bool = False
    diagnostic_label: str = ""
    active: bool = True
    requests: int = 0
    wire: int = 0
    packed: int = 0
    peak_packed: int = 0
    peak: int = 0
    peak_window: int = 0
    waited: bool = False
    logical_cap: int = MAX_LOGICAL_RANGES

    def ready(self) -> bool:
        return self.active and not (self.pause is not None and self.pause.requested)

    def ceiling(self) -> int:
        return max(1, min(self.logical_cap, int(self.cap())))


_file_transport: ContextVar[FileTransport | None] = ContextVar("tgdl_native_file_transport", default=None)


def current_file_transport(owner: object) -> FileTransport | None:
    scope = _file_transport.get()
    return scope if scope is not None and scope.active and scope.owner is owner else None


@contextmanager
def media_transport_scope(owner: object, **controls) -> Iterator[FileTransport]:
    existing = current_file_transport(owner)
    if existing is not None:
        yield existing
        return
    transport = getattr(owner, "_tgdl_transport", None)
    if transport is not None:
        capacity = transport.native_capacity()
        controls["logical_cap"] = max(1, min(capacity, controls.get("logical_cap", capacity)))
        controls.setdefault("cap", transport.native_capacity)
    scope = FileTransport(owner, **controls)
    token = _file_transport.set(scope)
    try:
        yield scope
    finally:
        scope.active = False
        _file_transport.reset(token)
        if scope.summary and scope.requests:
            print(f"[网络诊断] 原生请求窗口｜sender已接纳请求{scope.requests}｜本文件峰值已接纳在途{scope.peak}｜"
                  f"峰值已首次打包尚未结算{scope.peak_packed}｜观测窗口上限{scope.peak_window}｜服务端等待{'有' if scope.waited else '无'}"
                  f"{scope.diagnostic_label}")


@dataclass
class _Window:
    limit: int = COLD_REQUESTS
    reserved: int = 0
    wire: int = 0
    packed: int = 0
    epoch: int = 0
    loss_generation: int = 0
    initial: bool = True
    saturated: bool = False
    healthy: int = 0
    healthy_bytes: int = 0
    changed: float = -math.inf
    last_failure: float | None = None
    failure_healthy_bytes: int = 0
    slow_count: int = 0
    slow_windows: int = 0
    slow_saturated: bool = False
    last_used: float = 0.0
    assist_bytes: int = 0
    assist_credit: int = 0
    assist_sender: object = None
    assist_transport: object = None
    assist_full_at: float | None = None
    assist_gap: float = 1.0
    def reset_assist(self) -> None:
        self.assist_bytes = 0
        self.assist_credit = 0
        self.assist_sender = self.assist_transport = None
        self.assist_full_at = None

    def reset_evidence(self) -> None:
        self.healthy = self.healthy_bytes = 0
        self.saturated = False

    def reset_slow(self) -> None:
        self.slow_count = self.slow_windows = 0
        self.slow_saturated = False

    def reduce(self, now: float) -> None:
        self.limit = max(1, self.limit // 2)
        self.epoch += 1
        self.loss_generation += 1
        self.initial = False
        self.changed = now
        self.last_failure = None
        self.failure_healthy_bytes = 0
        self.reset_evidence()
        self.reset_slow()
        self.reset_assist()

    def failure(self, now: float) -> None:
        self.reset_evidence()
        self.reset_slow()
        self.reset_assist()
        if self.last_failure is not None and now - self.last_failure <= 120:
            self.reduce(now)
        else:
            self.last_failure = now
            self.failure_healthy_bytes = 0

    def success(self, now: float, amount: int, needs_more: bool, ceiling: int = MAX_REQUESTS) -> None:
        if self.last_failure is not None:
            self.failure_healthy_bytes = min(RECOVERY_BYTES, self.failure_healthy_bytes + amount)
            if (now - self.last_failure > 120 or
                    (self.failure_healthy_bytes >= RECOVERY_BYTES and now - self.last_failure >= RECOVERY_SECONDS)):
                self.last_failure = None
                self.failure_healthy_bytes = 0
        if not self.saturated or self.limit >= ceiling:
            return
        self.healthy = min(self.limit, self.healthy + 1)
        self.healthy_bytes = min(RECOVERY_BYTES, self.healthy_bytes + amount)
        # A burst of replies can drain the eligible queue temporarily while
        # the same lanes commit their bytes. Keep the real responses from
        # that saturated window, not local time, but only grow on a real
        # successful reply while there is still qualifying demand.
        if not needs_more:
            return
        if self.initial:
            if self.healthy < self.limit:
                return
            increase = min(4, max(1, self.limit // 2))
        else:
            if self.healthy_bytes < RECOVERY_BYTES or now - self.changed < RECOVERY_SECONDS:
                return
            increase = 1
        # Paid capacity must first complete the ordinary 16-request
        # window before any further widening.
        self.limit = min(ceiling, MAX_REQUESTS if self.limit < MAX_REQUESTS else ceiling, self.limit + increase)
        self.changed = now
        self.epoch += 1
        self.reset_evidence()
        self.reset_slow()

    def slow(self, now: float, *, saturated: bool, demand: bool) -> None:
        """Two full, independently saturated windows of very slow raw data."""
        self.reset_evidence()
        if self.limit <= 1:
            self.reset_slow()
            return
        if saturated and demand:
            self.slow_saturated = True
        if not self.slow_saturated:
            return
        self.slow_count = min(self.limit, self.slow_count + 1)
        if self.slow_count < self.limit or not demand:
            return
        self.slow_count = 0
        self.slow_saturated = False  # A second real full window must be observed.
        self.slow_windows += 1
        if self.slow_windows >= 2 and self.limit > 1:
            self.reduce(now)


@dataclass(eq=False)
class _Waiter:
    scope: FileTransport
    dc: int
    amount: int
    future: asyncio.Future


@dataclass(eq=False)
class _Permit:
    gate: MediaTransport
    scope: FileTransport
    dc: int
    amount: int
    window: _Window
    sent_at: float | None = None
    sender: object = None
    transport: object = None
    reconnecting: bool = False
    epoch: int = -1
    loss_generation: int = -1
    idle: object = None
    on_wire: bool = False
    done: bool = False
    consumer: asyncio.Future | None = None
    raw: asyncio.Future | None = None
    abandoned_at: float | None = None
    orphan_wake: asyncio.TimerHandle | None = None
    failure_observed: bool = False
    wait_remaining: Callable[[], float] | None = None
    server_deferred: bool = False
    authorization_rejection: Callable[[], MediaAuthorizationUnavailable | None] | None = None
    authorization_deferred: bool = False
    packed: bool = False
    capacity_deferred: bool = False
    capacity_wait: object = None
    route_evidence: PackedRoute | None = None

    def defer_capacity(self) -> None:
        self.capacity_deferred = True
        if self.capacity_wait is None and self.idle is not None and self.idle.active:
            self.capacity_wait = self.idle.local_wait(progress=False)
            self.capacity_wait.__enter__()

    def finish_capacity_wait(self) -> None:
        if self.capacity_wait is not None:
            waiting, self.capacity_wait = self.capacity_wait, None
            waiting.__exit__(None, None, None)

    def mark_packed(self) -> None:
        if self.packed:
            if self.route_evidence is not None:
                self.route_evidence.replayed = True
            return  # A native protocol replay is still the same raw permit.
        self.finish_capacity_wait()
        self.packed = True
        self.gate._packed += 1
        self.gate._packed_bytes += self.amount
        self.window.packed += 1
        self.scope.packed += 1
        self.scope.peak_packed = max(self.scope.peak_packed, self.scope.packed)
        if (pool := self.gate._route_policy) is not None:
            self.route_evidence = pool.packed(self)

    def packer_wait(self) -> float:
        if self.wait_remaining is None:
            return 0.0
        remaining = self.wait_remaining()
        if remaining > 0:
            self.server_deferred = True
            self.scope.waited = True
            if self.idle is not None:
                self.idle.server_wait(remaining)
        return remaining

    def interested(self) -> bool:
        return (self.scope.active and not self.authorization_deferred
                and (self.consumer is None or not self.consumer.cancelled()))

    def healthy_consumer(self) -> bool:
        return self.interested() and not self.server_deferred and not self.capacity_deferred

    def sending(self, sender) -> None:
        """Called immediately before the real, synchronous sender.send."""
        self.sender = sender
        self.transport = getattr(sender, "_send_loop_handle", None)
        self.reconnecting = getattr(sender, "_reconnecting", False)
        self.sent_at = self.gate._clock()
        self.epoch = self.window.epoch
        self.loss_generation = self.window.loss_generation
        self.idle = current_media_idle(self.scope.owner)

    def sent(self) -> None:
        self.on_wire = True
        self.window.wire += 1
        self.scope.wire += 1
        self.scope.requests += 1
        self.scope.peak = max(self.scope.peak, self.scope.wire)
        self.scope.peak_window = max(self.scope.peak_window, self.window.limit)

    def uninterrupted(self) -> bool:
        return (not self.reconnecting and not getattr(self.sender, "_reconnecting", False)
                and self.transport is getattr(self.sender, "_send_loop_handle", None))


class _PackingPlan:
    """A single synchronous native packer selection, shared owner totals."""

    def __init__(self, gate) -> None:
        self.gate = gate
        self.count = self.amount = 0
        self.dc = {}
        self.files = {}
        self.file_limits = {}
        self.routes = {}
        self.route_plans = {}

    def route(self, permit):
        pool = self.gate._route_policy
        if pool is None:
            return None
        key = permit.sender, permit.dc
        if key not in self.routes:
            self.routes[key] = pool.route_for(permit.sender, permit.dc)
        return self.routes[key]

    def admit(self, permit: _Permit) -> bool:
        gate, scope, state = self.gate, permit.scope, permit.window
        by_dc = self.dc.get(permit.dc, 0)
        by_file = self.files.get(scope, 0)
        if scope not in self.file_limits:
            self.file_limits[scope] = scope.ceiling()
        if (gate._packed + self.count >= gate._hard
                or gate._packed_bytes + self.amount + permit.amount > gate._hard * REQUEST_BYTES
                or state.packed + by_dc >= state.limit
                or scope.packed + by_file >= self.file_limits[scope]):
            return False
        route = self.route(permit)
        if route is not None:
            if route not in self.route_plans:
                self.route_plans[route] = gate._route_policy.load(route.sender, packed_only=True)
            count, size = self.route_plans[route]
            if count >= route.limit or size + permit.amount > route.limit * BLOCK_BYTES:
                return False
            self.route_plans[route] = count + 1, size + permit.amount
        self.count += 1
        self.amount += permit.amount
        self.dc[permit.dc] = by_dc + 1
        self.files[scope] = by_file + 1
        return True


class MediaTransport:
    """One transport arbiter per runtime account, across its actual media DCs.

    Reserved permits count toward the hard bound, but only actual wire
    responses count toward healthy-window growth. No disk/pause/rate wait
    holds a permit. Queues are round-robin by unique file attempt, without
    reading any business priority, source type, history, or output path.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic, *, membership=None) -> None:
        self._clock = clock
        self._membership = membership
        self._hard = MAX_REQUESTS
        self._capacity_identity = None
        self._capacity_stamp = None
        self._windows: OrderedDict[int, _Window] = OrderedDict()
        self._queue: OrderedDict[FileTransport, deque[_Waiter]] = OrderedDict()
        self._file_reserved: dict[FileTransport, int] = {}
        # Strong references are intentional and bounded by the same real
        # request budget: consumers can vanish while MTProto still owns a
        # RequestState and might receive its late reply or retransmit it.
        self._accepted: dict[asyncio.Future, _Permit] = {}
        self._reserved = 0
        self._bytes = 0
        self._packed = 0
        self._packed_bytes = 0
        self._route_policy: SenderPoolPolicy | None = None

    def set_route_policy(self, policy: SenderPoolPolicy) -> None:
        if policy.gate is not self or (self._route_policy is not None and self._route_policy is not policy):
            raise ValueError("Native route policy owner mismatch")
        self._route_policy = policy
        self._wake_capacity_packers()

    def clear_route_policy(self, policy: SenderPoolPolicy) -> None:
        if self._route_policy is policy:
            policy.closed = True
            self._route_policy = None
            self._wake_capacity_packers()

    def native_capacity(self) -> int:
        return PREMIUM_MAX_REQUESTS if self._membership is not None and self._membership.premium() else MAX_REQUESTS

    def _sync_capacity(self) -> None:
        paid, identity, stamp = self._membership.capacity_snapshot() if self._membership is not None else (False, None, None)
        hard = PREMIUM_MAX_REQUESTS if paid else MAX_REQUESTS
        changed_identity = self._capacity_identity is not None and identity != self._capacity_identity
        changed_stamp = self._capacity_stamp is not None and stamp != self._capacity_stamp
        intervening_downgrade = changed_stamp and stamp[1] != self._capacity_stamp[1]
        self._capacity_identity = identity
        self._capacity_stamp = stamp
        if hard == self._hard and not changed_identity and not changed_stamp:
            return
        if hard != self._hard:
            print(f"[网络诊断] 原生请求窗口身份额度｜{self._hard} → {hard}｜"
                  f"{'Telegram 已核实会员' if hard == PREMIUM_MAX_REQUESTS else '普通或未知身份'}")
        self._hard = hard
        for state in self._windows.values():
            # Preserve every actual raw/reservation and existing loss
            # reduction. Retire only healthy-window evidence belonging to
            # the old capacity or transport generation.
            ceiling = COLD_REQUESTS if changed_identity else (MAX_REQUESTS if intervening_downgrade else hard)
            state.limit = min(state.limit, ceiling, hard)
            state.epoch += 1
            state.failure_healthy_bytes = 0
            state.reset_evidence()
            state.reset_slow()
            state.reset_assist()
        self._wake_capacity_packers()

    def _wake_capacity_packers(self) -> None:
        for permit in self._accepted.values():
            if permit.capacity_deferred and not permit.packed and isinstance(permit.sender, MTProtoSender):
                permit.sender._send_queue._ready.set()

    def _window(self, dc: int) -> _Window:
        now = self._clock()
        pending = {w.dc for q in self._queue.values() for w in q}
        for old_dc, state in tuple(self._windows.items()):
            if (not state.reserved and old_dc not in pending
                    and (now - state.last_used > IDLE_WINDOW_SECONDS or len(self._windows) > 32)):
                del self._windows[old_dc]
        state = self._windows.setdefault(dc, _Window(last_used=now))
        state.last_used = now
        self._windows.move_to_end(dc)
        return state

    def authorization_invalidated(self, rejection=MediaAuthorizationUnavailable) -> None:
        # No new grants need to wait for a blocked/retired raw to settle.
        # Wake every already accepted native sender so its real packer
        # cannot submit a queued or requeued media request after revocation.
        for queue in self._queue.values():
            for waiter in queue:
                if not waiter.future.done():
                    waiter.future.set_exception(rejection())
        self._queue.clear()
        self.authorization_identity_changed()

    def authorization_identity_changed(self) -> None:
        # Identity-specific revocation must wake exact real packer checks
        # without failing unrelated account/DC admission waiters.
        for permit in self._accepted.values():
            if isinstance(permit.sender, MTProtoSender):
                permit.sender._send_queue._ready.set()

    def _file_available(self, scope: FileTransport) -> bool:
        return scope.ready() and self._file_reserved.get(scope, 0) < scope.ceiling()

    def _eligible(self, scope: FileTransport, dc: int) -> bool:
        return (self._file_available(scope) and self._reserved < self._hard
                and self._windows[dc].reserved < self._windows[dc].limit)

    def _available(self, scope: FileTransport, dc: int, amount: int) -> bool:
        return self._eligible(scope, dc) and self._bytes + amount <= self._hard * REQUEST_BYTES

    def _grant_valid(self, permit: _Permit) -> bool:
        # A real wait or a live governor setting can shrink a window while
        # the task owning a just-granted permit has not resumed yet.
        self._sync_capacity()
        return (permit.scope.ready() and self._file_reserved[permit.scope] <= permit.scope.ceiling()
                and permit.window.reserved <= permit.window.limit
                and self._reserved <= self._hard and self._bytes <= self._hard * REQUEST_BYTES)

    def _reserve(self, scope: FileTransport, dc: int, amount: int) -> _Permit:
        state = self._windows[dc]
        state.reserved += 1
        self._reserved += 1
        self._bytes += amount
        self._file_reserved[scope] = self._file_reserved.get(scope, 0) + 1
        return _Permit(self, scope, dc, amount, state)

    def _release(self, permit: _Permit) -> None:
        if permit.done:
            return
        permit.done = True
        permit.finish_capacity_wait()
        if permit.packed:
            self._packed -= 1
            self._packed_bytes -= permit.amount
            permit.window.packed -= 1
            permit.scope.packed -= 1
        self._reserved -= 1
        self._bytes -= permit.amount
        permit.window.reserved -= 1
        if permit.on_wire:
            permit.window.wire -= 1
            permit.scope.wire -= 1
        count = self._file_reserved[permit.scope] - 1
        if count:
            self._file_reserved[permit.scope] = count
        else:
            del self._file_reserved[permit.scope]
        permit.window.last_used = self._clock()
        self._pump()
        self._wake_capacity_packers()
        if not permit.window.reserved and not any(
            w.dc == permit.dc for queue in self._queue.values() for w in queue
        ):
            permit.window.reset_evidence()
            permit.window.reset_slow()

    def _fail_blocked_orphans(self) -> None:
        now = self._clock()
        expired = [permit for permit in self._accepted.values()
                   if permit.abandoned_at is not None and not permit.raw.done()
                   and now - permit.abandoned_at >= ORPHAN_GRACE_SECONDS]
        if not expired:
            return
        # Report a retryable local transport condition only if abandoned
        # requests alone make a new permit impossible. A healthy in-flight
        # request may free the budget soon; ordinary contention is not loss.
        total = len(expired)
        amount = sum(permit.amount for permit in expired)
        for permit in tuple(self._accepted.values()):
            if (permit.packed or not permit.capacity_deferred or permit.raw.done()
                    or not permit.scope.active):
                continue
            same_dc = sum(old.dc == permit.dc for old in expired)
            same_file = sum(old.scope is permit.scope for old in expired)
            if (total >= self._hard or amount + permit.amount > self._hard * REQUEST_BYTES
                    or same_dc >= permit.window.limit or same_file >= permit.scope.ceiling()
                    or self._route_policy is not None and self._route_policy.blocked_by_orphans(permit, expired)):
                if _remove_queued_request(permit.sender, permit.raw, only_unsent=True):
                    permit.raw.set_exception(MediaTransportBusy("此前媒体请求仍等待原连接结算，稍后重试"))
        for scope, queue in tuple(self._queue.items()):
            if not scope.ready():
                continue
            for waiter in tuple(queue):
                if waiter.future.done():
                    continue
                same_dc = sum(permit.dc == waiter.dc for permit in expired)
                same_file = sum(permit.scope is scope for permit in expired)
                if (total >= self._hard or amount + waiter.amount > self._hard * REQUEST_BYTES
                        or same_dc >= self._windows[waiter.dc].limit or same_file >= scope.ceiling()):
                    queue.remove(waiter)
                    waiter.future.set_exception(MediaTransportBusy("此前媒体请求仍等待原连接结算，稍后重试"))
            if not queue:
                self._queue.pop(scope, None)

    def _pump(self) -> None:
        self._sync_capacity()
        self._fail_blocked_orphans()
        while self._queue and self._reserved < self._hard:
            progress = False
            for scope, queue in tuple(self._queue.items()):
                for waiter in tuple(queue):
                    if waiter.future.cancelled() or not scope.active:
                        queue.remove(waiter)
                        waiter.future.cancel()
                if not queue:
                    self._queue.pop(scope, None)
                    continue
                waiter = next((w for w in queue if self._eligible(scope, w.dc)), None)
                if waiter is None:
                    continue
                if self._bytes + waiter.amount > self._hard * REQUEST_BYTES:
                    # This file is next in the technical round-robin and
                    # only lacks bytes. Preserve the upcoming released bytes
                    # for it, rather than allowing small blocks to keep
                    # filling the account indefinitely ahead of it.
                    return
                queue.remove(waiter)
                if queue:
                    self._queue.move_to_end(scope)
                else:
                    del self._queue[scope]
                waiter.future.set_result(self._reserve(scope, waiter.dc, waiter.amount))
                progress = True
                break
            if not progress:
                return

    def _enqueue(self, scope: FileTransport, dc: int, amount: int) -> _Waiter:
        waiter = _Waiter(scope, dc, amount, asyncio.get_running_loop().create_future())
        self._queue.setdefault(scope, deque()).append(waiter)
        self._pump()
        return waiter

    def _withdraw(self, waiter: _Waiter) -> None:
        if waiter.future.done() and not waiter.future.cancelled():
            if waiter.future.exception() is None:
                self._release(waiter.future.result())
            return
        queue = self._queue.get(waiter.scope)
        if queue is not None and waiter in queue:
            queue.remove(waiter)
            if not queue:
                del self._queue[waiter.scope]
        waiter.future.cancel()
        self._pump()

    async def _acquire(self, scope: FileTransport, dc: int, amount: int) -> _Permit:
        while scope.active:
            if scope.pause is not None and scope.pause.requested:
                await scope.pause.checkpoint()
            self._window(dc)
            waiter = self._enqueue(scope, dc, amount)
            permit = None
            pause_task = None
            try:
                if scope.pause is None or waiter.future.done():
                    obtained = await waiter.future
                else:
                    pause_task = asyncio.create_task(scope.pause.wait_requested())
                    await asyncio.wait((waiter.future, pause_task), return_when=asyncio.FIRST_COMPLETED)
                    if not waiter.future.done():
                        continue
                    obtained = waiter.future.result()
                if not self._grant_valid(obtained):
                    continue
                permit = obtained
                return permit
            finally:
                if pause_task is not None:
                    pause_task.cancel()
                if permit is None:
                    self._withdraw(waiter)
        raise asyncio.CancelledError

    def _needs_more(self, dc: int, window: _Window, rtt: float) -> bool:
        # The transfer may have plentiful local lane tasks but a low deliberate
        # receive cap; backlog alone is not evidence that the link needs more.
        if self._bytes >= self._hard * REQUEST_BYTES:
            return False
        for scope, queue in self._queue.items():
            if not self._file_available(scope) or not any(w.dc == dc and not w.future.done() for w in queue):
                continue
            rate = max(0.0, float(scope.rate()))
            if rate == 0 or math.ceil(rate * rtt / REQUEST_BYTES) > window.limit:
                return True
        return False

    def _slow_demand(self, permit: _Permit) -> bool:
        for scope, queue in self._queue.items():
            # The response under consideration is about to release one
            # file permit; include demand that can then claim that slot.
            occupied = self._file_reserved.get(scope, 0) - int(scope is permit.scope)
            if (scope.ready() and occupied < scope.ceiling() and not scope.rate()
                    and any(w.dc == permit.dc and not w.future.done() for w in queue)):
                return True
        return False

    def _assist_unlimited(self, scope: FileTransport) -> bool:
        return bool(scope.summary and scope.ready() and scope.rate() == 0 and scope.ceiling() == self._hard
                    and not any(s.active and (s.rate() or s.ceiling() < self._hard)
                                for s in self._file_reserved))

    def _assist_demand(self, scope: FileTransport, dc: int) -> bool:
        return bool(scope.remaining() >= ASSIST_REMAINING_BYTES or any(
            other.summary and other.ready() and other.rate() == 0 and any(w.dc == dc and not w.future.done() for w in queue)
            for other, queue in self._queue.items()))

    def _assist_response(self, permit: _Permit, amount: int, now: float, rtt: float) -> None:
        state = permit.window
        if (state.limit != self._hard or not state.initial or state.last_failure is not None
                or not self._assist_unlimited(permit.scope) or not self._assist_demand(permit.scope, permit.dc)):
            state.reset_assist()
            return
        # New trial evidence belongs to one healthy primary transport
        # generation. A prior connection or an already-trialled auxiliary
        # line cannot certify a new one.
        if getattr(permit.sender,"_tgdl_media_assist_owner",None) is not None:
            return
        if (state.assist_full_at is not None and (now-state.assist_full_at > state.assist_gap
                or state.assist_sender is not permit.sender or state.assist_transport is not permit.transport)):
            state.reset_assist()
        if state.wire >= self._hard:
            state.assist_full_at = now
            state.assist_gap = 2*rtt+1
            state.assist_sender = permit.sender
            state.assist_transport = permit.transport
            state.assist_credit = self._hard
        # A single full burst certifies at most its own 16 replies. More
        # credited healthy bytes require more actual full replenishments;
        # a subsequent long disk gap cannot trigger an extra socket.
        if state.assist_credit > 0:
            state.assist_credit -= 1
            state.assist_bytes = min(ASSIST_HEALTHY_BYTES, state.assist_bytes + amount)

    def reset_assist_evidence(self, dc: int) -> None:
        if state := self._windows.get(dc):
            state.reset_assist()

    def assist_safe(self, dc: int, scope: FileTransport) -> bool:
        self._sync_capacity()
        state = self._windows.get(dc)
        return bool(state and state.limit == self._hard and state.initial and state.last_failure is None
                    and self._assist_unlimited(scope))

    def may_use_assist(self, dc: int, scope: FileTransport) -> bool:
        return self.assist_safe(dc, scope) and self._assist_demand(scope, dc)

    def wants_assist(self, dc: int, scope: FileTransport, primary) -> bool:
        state = self._windows.get(dc)
        return bool(self.may_use_assist(dc, scope) and state.assist_full_at is not None
                    and state.assist_sender is primary and state.assist_transport is getattr(primary,"_send_loop_handle",None)
                    and state.assist_bytes >= ASSIST_HEALTHY_BYTES
                    and self._clock() - state.assist_full_at <= state.assist_gap)

    def _observe(self, permit: _Permit, error, payload=None, cancelled=False) -> None:
        self._sync_capacity()
        state = permit.window
        now = self._clock()
        if permit.sent_at is None:
            return
        route = permit.route_evidence
        if route is not None and route.pool is not self._route_policy:
            route = None  # Old/retired physical generation cannot certify its successor.
        if isinstance(error, MEDIA_WAIT_ERRORS):
            if self._route_policy is not None:
                self._route_policy.reset_health()
            if permit.loss_generation == state.loss_generation:
                state.reduce(now)
            return
        timed_out = (cancelled or not permit.interested()) and permit.idle is not None and (
            permit.idle.expired.done() and not permit.idle.expired.cancelled()
        )
        if timed_out or isinstance(error, (ConnectionError, TimeoutError, errors.TimedOutError, errors.TimeoutError)):
            if (route is not None and not permit.server_deferred and permit.uninterrupted()
                    and (timed_out or isinstance(error, (TimeoutError, errors.TimedOutError, errors.TimeoutError)))):
                route.pool.timeout(route, now)
            if permit.capacity_deferred and not permit.packed:
                return  # Local capacity wait, never a network timeout.
            if not permit.failure_observed and permit.loss_generation == state.loss_generation:
                permit.failure_observed = True
                state.failure(now)
            return
        if permit.epoch != state.epoch:
            return
        if (route is not None and error is None and not cancelled and permit.interested()
                and not permit.server_deferred and permit.uninterrupted() and permit.scope.ready()
                and not permit.scope.rate() and isinstance(payload, bytes) and len(payload) == permit.amount
                and not permit.scope.owner._tgdl_media_waits.has_active_wait()):
            # Route evidence starts at the actual first pack, not at the
            # accepted queue or intent. A prior local capacity deferral is
            # excluded from this RTT; it is never itself a slow response.
            demand = permit.scope.remaining() >= REQUEST_BYTES or self._slow_demand(permit)
            route.pool.success(route, demand=demand, amount=len(payload), now=now)
        if error is not None or cancelled or not permit.healthy_consumer() or not permit.uninterrupted():
            state.reset_evidence()
            state.reset_slow()
            state.reset_assist()
            return
        if not isinstance(payload, bytes) or len(payload) != permit.amount:
            # An EOF probe, short tail, or redirection does not prove one
            # complete healthy response at this window's requested size.
            return
        rtt = max(0.0, now - permit.sent_at)
        if rtt >= RECOVERY_SECONDS:
            state.reset_assist()
            if not permit.scope.rate():
                state.slow(now, saturated=state.wire >= state.limit, demand=self._slow_demand(permit))
            else:
                state.reset_evidence()
                state.reset_slow()
            return
        state.reset_slow()
        if getattr(getattr(permit.scope.owner, "_tgdl_media_assist", None), "enabled", False):
            self._assist_response(permit, len(payload), now, rtt)
        needed = self._needs_more(permit.dc, state, rtt)
        if state.wire >= state.limit and needed:
            state.saturated = True
        state.success(now, len(payload), needed, self._hard)

    def _abandon(self, permit: _Permit, consumer) -> None:
        if permit.done or not consumer.cancelled() or permit.raw.done():
            return
        if not permit.packed and _remove_queued_request(permit.sender, permit.raw, only_unsent=True):
            # It cannot go out on the wire or be requeued by the real sender.
            permit.raw.cancel()
            return
        permit.abandoned_at = self._clock()
        self._observe(permit, None, cancelled=True)
        # Cancellation is immediate for the user. A still-owned raw request
        # remains charged. Bounded waiters can fail/retry without fake release
        # or disconnecting the user's shared main connection.
        loop = asyncio.get_running_loop()
        def wake():
            if permit.done:
                return
            remaining = ORPHAN_GRACE_SECONDS - (self._clock() - permit.abandoned_at)
            if remaining > 0:
                # Event-loop timers can fire fractionally early. Do not
                # strand a waiter until an unrelated later pump happens.
                permit.orphan_wake = loop.call_later(remaining + 0.000001, wake)
                return
            self._pump()
        permit.orphan_wake = loop.call_later(ORPHAN_GRACE_SECONDS, wake)
        self._pump()

    def _settle(self, permit: _Permit, future) -> None:
        if permit.done:
            return
        try:
            cancelled = future.cancelled()
            error = None if cancelled else future.exception()
            if isinstance(error, MEDIA_WAIT_ERRORS):
                permit.scope.waited = True
            result = None if cancelled or error is not None else future.result()
            try:
                self._observe(permit, error, getattr(result, "bytes", None), cancelled)
            finally:
                # An auxiliary diagnostic must not swallow a real response
                # that the consumer was waiting for. Retire this completed
                # raw state from any packer queue before reopening the slot.
                _remove_queued_request(permit.sender, future, only_unsent=False)
                if not permit.consumer.done():
                    if cancelled:
                        permit.consumer.cancel()
                    elif error is not None:
                        permit.consumer.set_exception(error)
                    else:
                        permit.consumer.set_result(result)
        finally:
            if permit.orphan_wake is not None:
                permit.orphan_wake.cancel()
            self._accepted.pop(future, None)
            tracked = getattr(permit.sender, "_tgdl_native_media_futures", None)
            if tracked is not None:
                tracked.pop(future, None)
            self._release(permit)

    def _dispatch(self, permit: _Permit, send):
        permit.consumer = asyncio.get_running_loop().create_future()
        try:
            future = send(permit)
        except BaseException as error:
            try:
                self._observe(permit, error)
            finally:
                self._release(permit)
            raise
        permit.sent()
        permit.raw = future
        self._accepted[future] = permit
        _track_native_sender(permit.sender, future, permit)
        if (pool := self._route_policy) is not None:
            pool.accepted(permit.sender, permit.amount)
        # No cancellation propagation from this consumer-visible Future to
        # the raw Future owned by MTProtoSender. The latter alone authorizes
        # release and captures late real FLOOD even after the file retires.
        permit.consumer.add_done_callback(lambda done: self._abandon(permit, done))
        if future.done():
            self._settle(permit, future)
        else:
            future.add_done_callback(lambda ready: self._settle(permit, ready))
        return permit.consumer

    def send(self, scope: FileTransport, dc: int, amount: int, send):
        if not 0 < amount <= MAX_REQUEST_BYTES:
            raise ValueError("Native media request exceeds the bounded request budget")
        self._sync_capacity()
        self._window(dc)
        if not self._queue and self._available(scope, dc, amount):
            return self._dispatch(self._reserve(scope, dc, amount), send)

        async def queued():
            # Only the local wait is excluded. The real send starts the
            # pre-existing network idle clock, without any disk/pacing hold.
            idle = current_media_idle(scope.owner)
            with idle.local_wait(progress=False) if idle is not None else nullcontext():
                permit = await self._acquire(scope, dc, amount)
            # There is no await from the final ready check to the real send.
            return await self._dispatch(permit, send)

        return asyncio.create_task(queued())


def actual_media_dc(actual, sender) -> int:
    dc = (getattr(sender, "dc_id", None)
          or getattr(getattr(sender, "_connection", None), "_dc_id", None)
          or getattr(getattr(actual, "session", None), "dc_id", None))
    return dc if isinstance(dc, int) and dc > 0 else 0
