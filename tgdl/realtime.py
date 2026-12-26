"""Receive new messages from joined Telegram channels on an existing session."""
from __future__ import annotations

import asyncio
import sqlite3
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from itertools import islice

from telethon import TelegramClient, events, utils
from telethon.errors import (
    AuthKeyError, AuthKeyNotFound, ChannelInvalidError, ChannelPrivateError,
    FloodPremiumWaitError, FloodWaitError, ForbiddenError, InviteHashExpiredError,
    InviteHashInvalidError, RPCError, UnauthorizedError, UsernameInvalidError,
    UsernameNotOccupiedError,
)
from telethon.tl.functions.messages import CheckChatInviteRequest
from telethon.tl.types import Channel, ChatInviteAlready, Message, MessageService, PeerChannel

from tgdl.downloader import INVITE_RE, monitor_media
from tgdl.errors import ChannelAccessError
from tgdl.history import DownloadHistory, PendingMedia

_CATCH_UP_BATCH = 32
_GAP_SETTLE_SECONDS = 60
_QUIET_TAIL_SECONDS = 300.0  # Per subscription; double on empty up to 20 minutes.
_QUIET_TAIL_INTERVAL = 60.0  # Per account, not per channel.
_QUIET_TAIL_TIMEOUT = 15.0
_MAX_PUSH_BUFFER = 256
_PUSH_BATCH_SIZE = 32
MAX_FRESH_PUSHES = 64
FRESH_PUSH_SECONDS = 30
_UNAVAILABLE = (
    ChannelInvalidError, ChannelPrivateError, InviteHashExpiredError,
    InviteHashInvalidError, UsernameInvalidError, UsernameNotOccupiedError,
)
_RESOLVE_ERRORS = _UNAVAILABLE + (ValueError, KeyError)
_AUTH_ERRORS = _UNAVAILABLE + (ChannelAccessError,)
_SESSION_ERRORS = (UnauthorizedError, AuthKeyError, AuthKeyNotFound)
_TAIL_DENIED = _AUTH_ERRORS + _SESSION_ERRORS + (ForbiddenError,)


class _StopTailRetry(Exception):
    """Preserve a raw error across Telethon's retry/migrate machinery."""


class _TailHistory:
    """One local iterator/sender adapter. Never change shared client options."""

    iter_messages = TelegramClient.iter_messages

    def __init__(self, client, current):
        self.client, self.current = client, current
        self._self_id, self._mb_entity_cache = client._self_id, client._mb_entity_cache
        self.submitted = False

    async def get_input_entity(self, entity):
        return utils.get_input_peer(entity)  # No fallback to a network resolution.

    async def __call__(self, request):
        try:
            return await self.client._call(self, request)
        except _StopTailRetry as exc:
            raise exc.__cause__ from None

    async def send(self, request, ordered=False):
        if self.submitted or not self.current():
            # A short cached wait can finish inside _call. This cancels
            # only the one-shot probe task, never the account's listener.
            raise asyncio.CancelledError
        self.submitted = True
        try:
            return await self.client._sender.send(request, ordered=ordered)
        except (FloodWaitError, FloodPremiumWaitError):
            raise  # Keep Telethon's shared flood cache, but never submit twice.
        except RPCError as exc:
            # Telethon 1.46 can retry server errors or switch the account's
            # DC on migration *inside* _call. Neither belongs to this probe.
            raise _StopTailRetry from exc


def _require_joined(entity) -> Channel:
    if not isinstance(entity, Channel) or entity.left or entity.min:
        raise ChannelAccessError("实时监控仅支持本账号已加入的频道或超级群。")
    # Match scheduled monitoring. Channel metadata alone does not establish
    # access for this account; the ordinary Telegram history/media requests do.
    return entity


async def resolve_realtime_peer(client, target: str, *, expected_peer_id: int | None = None) -> Channel:
    """Resolve a joined channel without ever invoking Telegram's join APIs."""
    try:
        # Once configured, the canonical peer is the identity. Resolving it
        # by ID also works after a username change or an invite link expires.
        if expected_peer_id is not None:
            try:
                entity = await client.get_entity(PeerChannel(expected_peer_id))
            except (ValueError, KeyError):
                pass  # Not yet in this session's entity cache: try its alias.
            else:
                if int(getattr(entity, "id", 0)) != expected_peer_id:
                    raise ChannelAccessError("实时监控频道与原频道不一致。")
                return _require_joined(entity)

        target = target.strip()
        parsed, invite = utils.parse_username(target)
        explicit_invite = INVITE_RE.search(target)
        if explicit_invite or invite:
            result = await client(CheckChatInviteRequest(
                explicit_invite.group(1) if explicit_invite else parsed
            ))
            if not isinstance(result, ChatInviteAlready):
                raise ChannelAccessError("请先用该账号加入频道，再启用实时监控。")
            entity = result.chat
        elif target.lstrip("-").isdigit():
            number = int(target)
            entity = await client.get_entity(PeerChannel(number) if number > 0 else number)
        else:
            entity = await client.get_entity(target)
        entity = _require_joined(entity)
        if expected_peer_id is not None and entity.id != expected_peer_id:
            raise ChannelAccessError("实时监控频道与原频道不一致。")
        return entity
    except ChannelAccessError:
        raise
    except _RESOLVE_ERRORS as exc:
        raise ChannelAccessError("无法读取频道，请确认该账号仍在频道内。") from exc


@dataclass(frozen=True)
class _Config:
    peer: int
    target: str
    types: frozenset[str]
    epoch: str
    backfill: bool
    since: int


@dataclass(frozen=True)
class PushReceipt:
    """Each delivery has its own arrival time but can share an outstanding write."""
    received: float
    committed: asyncio.Event | None  # None: only an existing durable claim may consume this.
    first_ready_push: bool = False


@dataclass(eq=False)
class _Subscription:
    config: _Config
    item: dict
    ready: bool = False
    generation: int = 0
    highest_event: int = 0
    cursor: int | None = None
    title: str = ""
    entity: Channel | None = None
    subscribed_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc).replace(microsecond=0)
    )
    # Store only the ID, eligible media kind and generated filename base.
    # Non-media/disabled types use None but still count as handled IDs.
    pushes: dict[int, tuple[str, str] | None] = field(default_factory=dict)
    # Only while awaiting a verified channel and the enrollment boundary.
    deferred: dict[int, tuple[object, float]] = field(default_factory=dict)
    push_committed: dict[int, asyncio.Event] = field(default_factory=dict)
    # No raw messages here. A cursor proves ingestion, not successful download.
    offered: dict[int, int] = field(default_factory=dict)
    # The channel object may be reused after a reconnect or re-enrollment.
    validation: object = field(default_factory=object)
    flush_task: asyncio.Task | None = None
    change: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task | None = None
    quiet_due: float = float("inf")
    quiet_misses: int = 0
    quiet_sparse: tuple[int, int] | None = None

    def arm_tail(self, *, empty: bool = False) -> None:
        self.quiet_sparse = None
        self.quiet_misses = min(2, self.quiet_misses + 1) if empty else 0
        self.quiet_due = (asyncio.get_running_loop().time()
                          + _QUIET_TAIL_SECONDS * 2**self.quiet_misses)

    def redelivered(self, mid: int) -> bool:
        return mid in self.offered and self.offered[mid] != self.generation

    def invalidate(self) -> None:
        self.ready = False
        self.entity = None
        self.quiet_sparse = None
        self.deferred.clear()
        self.generation += 1
        self.change.set()


class RealtimeMonitor:
    """An account's push listener and bounded, cursor-backed catch-up.

    update() is called on the client's asyncio loop with the admitted channel
    settings; it doesn't access Telegram synchronously. Everything is torn
    down by close() before the owning worker closes its SQLite connection.
    """

    def __init__(self, client, history: DownloadHistory, account_id: str, *,
                 log: Callable[[str], None],
                 is_active: Callable[[], bool] | None = None,
                 is_current: Callable[[dict], bool] | None = None,
                 on_queued: Callable[[], None] | None = None,
                 on_push: Callable | None = None,
                 write_guard=None, accepting: Callable[[], bool] | None = None,
                 on_terminal_disconnect: Callable[[Exception], bool] | None = None) -> None:
        self.client = client
        self.history = history
        self.account_id = account_id
        self.log = log
        self.is_active = is_active or (lambda: True)
        self.on_queued = on_queued
        self.on_push = on_push
        self.on_terminal_disconnect = on_terminal_disconnect
        self.write_guard = write_guard
        self.accepting = accepting or (lambda: True)
        self.is_current = is_current or (lambda item: True)
        self._peers: dict[int, _Subscription] = {}
        self._tasks: set[asyncio.Task] = set()
        self._registered = False
        self._closed = False
        self._draining = False
        self._disconnected = False
        self._loss_task: asyncio.Task | None = None
        self._disconnect_signal = None
        self._refreshing = 0
        self._quiet_after = 0.0
        self._quiet_read: asyncio.Task | None = None
        self._quiet_preempted = False
        self._handler = self._on_message
        self._reconnect_handler = self._on_reconnect

    @property
    def ready_peers(self) -> frozenset[int]:
        return frozenset(
            peer for peer, sub in self._peers.items() if sub.ready and self._current(sub)
        )

    def _register(self) -> None:
        if self._registered:
            return
        self.client.add_event_handler(self._handler, events.NewMessage())
        reconnect = getattr(self.client, "add_reconnect_callback", None)
        if reconnect is not None:
            reconnect(self._reconnect_handler)
        self._registered = True
        owned_signal = getattr(self.client, "monitor_disconnect_signal", None)
        if owned_signal is not None:
            self._disconnect_signal = owned_signal()
        elif (disconnected := getattr(self.client, "disconnected", None)) is not None:
            self._disconnect_signal = asyncio.shield(disconnected)
        if self._disconnect_signal is not None:
            self._loss_task = self._track(self._watch_disconnect(self._disconnect_signal))

    def _track(self, coro) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _watch_disconnect(self, disconnected) -> None:
        failure = None
        try:
            await disconnected
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failure = exc
        if self._registered and self.is_active():
            self._disconnected = True
            for sub in self._peers.values():
                sub.invalidate()
                if sub.task is not None:
                    sub.task.cancel()
                if sub.flush_task is not None:
                    sub.flush_task.cancel()
            # Only the current account owner, not a channel or transfer,
            # may start a same-session recovery after Telethon is finished.
            if (failure is not None and self.on_terminal_disconnect is not None
                    and self.on_terminal_disconnect(failure)):
                return
            self.log("[实时监控] Telegram 连接已断开，请重新启动下载器，并启动该账号监控。")

    def _unregister(self) -> None:
        if not self._registered:
            return
        self.client.remove_event_handler(self._handler)
        reconnect = getattr(self.client, "remove_reconnect_callback", None)
        if reconnect is not None:
            reconnect(self._reconnect_handler)
        self._registered = False
        if self._loss_task is not None:
            self._loss_task.cancel()
            self._loss_task = None
        signal, self._disconnect_signal = self._disconnect_signal, None
        if signal is not None and not signal.cancelled():
            if signal.done():
                signal.exception()  # Retrieve an error even if the watcher did not run.
            else:
                signal.cancel()  # The sender's shared original is shielded.

    def update(self, items: Iterable[dict]) -> None:
        if self._closed:
            return
        wanted: dict[int, tuple[_Config, dict]] = {}
        unverified = getattr(self.client, "monitor_recovery_unverified", lambda: False)()
        if self._disconnected and not unverified and self.client.is_connected():
            # A shared owner has explicitly reconnected the same client.
            # Re-subscribe against the current transport and durable cursor.
            self._unregister()
            self._disconnected = False
        if self.is_active() and not self._disconnected and not unverified:
            for item in items:
                peer = item.get("peer_id")
                if (not isinstance(peer, int) or peer <= 0 or not item.get("enabled", True)
                        or item.get("mode") != "realtime"):
                    continue
                kinds = frozenset(
                    x.strip() for x in item.get("types", "photo,video").split(",") if x.strip()
                )
                wanted.setdefault(peer, (_Config(
                    peer, item["target"], kinds, str(item.get("realtime_epoch") or ""),
                    bool(item.get("realtime_backfill", False)),
                    item["realtime_since"] if type(item.get("realtime_since")) is int else 0,
                ), dict(item)))
        for peer, sub in list(self._peers.items()):
            if peer not in wanted or wanted[peer][0] != sub.config:
                del self._peers[peer]
                if sub.task is not None:
                    sub.task.cancel()
                if sub.flush_task is not None:
                    sub.flush_task.cancel()
            else:
                sub.item = wanted[peer][1]
                if sub.task is None or sub.task.done():
                    sub.task = self._track(self._run(sub))
        if wanted:
            self._register()  # Install before the initial history fetch.
        else:
            self._unregister()
        for peer, (config, item) in wanted.items():
            if peer not in self._peers:
                sub = self._peers[peer] = _Subscription(config, item)
                sub.task = self._track(self._run(sub))

    def drain(self) -> None:
        """Stop listening/catch-up, but let buffered pushes finish their SQLite writes."""
        if self._draining:
            return
        self._draining = True
        self._unregister()
        for sub in self._peers.values():
            if sub.task is not None:
                sub.task.cancel()
            self._ensure_flusher(sub)

    async def close(self) -> None:
        self.update([])
        self._closed = True
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

    def _current(self, sub: _Subscription) -> bool:
        return (self._peers.get(sub.config.peer) is sub and self.is_active()
                and not self._disconnected and self.is_current(sub.item))

    def _on_reconnect(self) -> None:
        self._preempt_tail()
        for sub in self._peers.values():
            sub.invalidate()  # Recheck membership and restrictions.

    def _message_media(self, sub: _Subscription, message) -> tuple[str, str] | None:
        peer = getattr(message, "peer_id", None)
        if not isinstance(peer, PeerChannel) or peer.channel_id != sub.config.peer:
            return None
        return monitor_media(message, sub.config.types)

    @staticmethod
    def _pending(sub: _Subscription, message_id: int, media: tuple[str, str]) -> PendingMedia:
        kind, base = media
        return PendingMedia(sub.config.peer, message_id, sub.config.target, sub.title, kind, base)

    def lookup_context(self, peer: int) -> object | None:
        """One verified channel binding, independent of the durable cursor."""
        sub = self._peers.get(peer)
        if sub is not None and sub.entity is not None and self._current(sub):
            return sub.validation
        return None

    def valid_push(self, peer: int, generation: int, entity) -> bool:
        sub = self._peers.get(peer)
        return bool(sub is not None and self._current(sub) and sub.generation == generation
                    and sub.entity is entity)

    async def _commit(self, sub: _Subscription, completed: int, items: list[PendingMedia], *,
                      observed: set[int] | None = None, still_valid=None) -> bool:
        if not self._current(sub):
            return False
        cfg, generation = sub.config, sub.generation
        args = self.account_id, cfg.peer, cfg.epoch, completed, items
        options = {}
        if still_valid is not None:
            options = {"guard": self.write_guard, "current": still_valid}
        elif self.on_push is not None and self.write_guard is not None:
            options = {
                "guard": self.write_guard,
                "current": lambda: self._current(sub) and sub.generation == generation,
            }
        if self.on_push is None:
            count, cursor = self.history.commit_realtime(*args, observed=observed, **options)
        else:
            writer = asyncio.create_task(asyncio.to_thread(
                self.history.commit_realtime, *args, observed=observed, **options,
            ))
            try:
                count, cursor = await asyncio.shield(writer)
            except asyncio.CancelledError:
                # A terminal loss and then listener removal can both cancel
                # us. Cancelling to_thread cannot stop its SQLite operation.
                # Join it despite repeated cancels before the owner closes
                # the connection, then propagate the original cancellation.
                joined = asyncio.gather(writer, return_exceptions=True)
                while not joined.done():
                    try:
                        await asyncio.shield(joined)
                    except asyncio.CancelledError:
                        continue
                raise
        if not self._current(sub) or sub.generation != generation or cursor is None:
            return False
        sub.cursor = max(cursor, sub.cursor or 0)
        if count and self.on_queued is not None:
            self.on_queued()
        return True

    @staticmethod
    def _sqlite_busy(exc: Exception) -> bool:
        if not isinstance(exc, sqlite3.OperationalError):
            return False
        code = getattr(exc, "sqlite_errorcode", None)
        return ((code is not None and code & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED))
                or "locked" in str(exc).lower())

    def _ensure_flusher(self, sub: _Subscription) -> None:
        if (sub.entity is not None and sub.cursor is not None and sub.pushes
                and sub.flush_task is None):
            # create_task runs at the earliest next loop turn and batches
            # messages already buffered by other Telethon dispatch tasks.
            sub.flush_task = self._track(self._drain_pushes(sub))

    async def _drain_pushes(self, sub: _Subscription) -> None:
        retry = 0.05
        try:
            while (self._current(sub) and sub.entity is not None
                   and sub.cursor is not None and sub.pushes):
                mids = tuple(islice(sub.pushes, _PUSH_BATCH_SIZE))
                # Each event passed the cursor check when buffered. A catch-up
                # commit racing this flush is not proof the event's media was
                # visible in history. Still persist its exact observed ID.
                observed = set(mids)
                try:
                    items = [
                        self._pending(sub, mid, media) for mid in sorted(observed)
                        if (media := sub.pushes[mid]) is not None
                    ]
                    generation = sub.generation
                    if not await self._commit(sub, max(observed), items, observed=observed):
                        if generation != sub.generation:
                            # A completed refresh may have seen this flusher
                            # still running. Check the new binding at the loop
                            # head; never spin on a same-generation refusal.
                            continue
                        return
                except Exception as exc:
                    if self._sqlite_busy(exc):
                        await asyncio.sleep(retry)
                        retry = min(1.0, retry * 2)
                        continue  # No progress/eviction while DB is locked.
                    # Telegram considers these updates delivered. Retry
                    # from the durable cursor instead of advancing it.
                    sub.invalidate()
                    self.log(f"[实时入队异常] {sub.title or sub.config.peer}：{type(exc).__name__}")
                    return
                for mid in mids:
                    del sub.pushes[mid]
                    event = sub.push_committed.pop(mid, None)
                    if event is not None:
                        event.set()
                retry = 0.05
                if sub.pushes:
                    await asyncio.sleep(0)  # Yield between transactional batches.
        finally:
            sub.flush_task = None
            if sub.cursor is None or sub.highest_event > sub.cursor:
                sub.change.set()

    def _offer_push(self, sub, mid, media, message, received, *, live_event=False):
        first_ready = (live_event and sub.ready and mid > sub.cursor
                       and mid not in sub.offered and mid not in sub.push_committed)
        if mid <= sub.cursor:
            # Never recreate old work or cross the original enrollment boundary.
            # Only a successful ledger claim may use this replacement message.
            if not sub.redelivered(mid):
                return
            committed = None
        else:
            # Never strand a previous generation waiting on this exact write.
            committed = sub.push_committed.get(mid)
            if committed is None:
                committed = sub.push_committed[mid] = asyncio.Event()
        sub.offered[mid] = sub.generation
        if len(sub.offered) > _MAX_PUSH_BUFFER:
            sub.offered.pop(next(iter(sub.offered)))
        receipt = PushReceipt(received, committed, first_ready)
        self.on_push(sub.item, self._pending(sub, mid, media), message,
                     sub.entity, sub.generation, receipt)

    async def _on_message(self, event) -> None:
        if not self.accepting():
            return
        message = event.message
        peer = getattr(message, "peer_id", None)
        if not isinstance(peer, PeerChannel):
            return
        sub = self._peers.get(peer.channel_id)
        if sub is None:
            return
        if not self._current(sub):
            # A pause/resume can fit entirely between supervisor ticks. Never
            # keep this message, but catch up from the cursor on reactivation.
            sub.invalidate()
            return
        message_id = int(message.id)
        past_cursor = sub.cursor is not None and message_id <= sub.cursor
        if past_cursor and not sub.redelivered(message_id):
            return
        self._preempt_tail()
        sub.arm_tail()
        already_gap = sub.cursor is not None and sub.highest_event > sub.cursor
        sub.highest_event = max(sub.highest_event, message_id)
        # If a burst outruns the buffer, keep the highest observed ID and
        # recover the portion beyond the durable cursor via bounded catch-up.
        if past_cursor or len(sub.pushes) < _MAX_PUSH_BUFFER:
            try:
                media = self._message_media(sub, message)
                if not past_cursor:
                    sub.pushes[message_id] = media
                if media is None:
                    sub.deferred.pop(message_id, None)
                elif self.on_push is not None:
                    received = time.monotonic()
                    if sub.entity is None:
                        sub.deferred.setdefault(message_id, (message, received))
                        if len(sub.deferred) > MAX_FRESH_PUSHES:
                            sub.deferred.pop(next(iter(sub.deferred)))
                    else:
                        self._offer_push(sub, message_id, media, message, received, live_event=True)
            except Exception as exc:
                # Do not mark a post as handled if classification failed.
                # It is still recoverable from the last durable cursor.
                sub.invalidate()
                self.log(f"[实时入队异常] {sub.title or sub.config.peer}：{type(exc).__name__}")
                return
        if past_cursor:
            return
        self._ensure_flusher(sub)
        if not already_gap:
            sub.change.set()

    async def _tail(self, entity: Channel, *, before: datetime | None = None) -> int:
        kwargs = {"offset_date": before} if before is not None else {}
        async for latest in self.client.iter_messages(entity, limit=1, **kwargs):
            return int(latest.id)
        return 0

    async def _read_window(self, sub: _Subscription, entity: Channel, upper: int,
                           generation: int) -> None:
        lower = sub.cursor
        if lower is None or upper <= lower:
            return
        batch: list[PendingMedia] = []
        scanned = 0
        last = lower

        checkpointed = lower

        async def checkpoint(end: int) -> bool:
            nonlocal checkpointed
            # The ordered history scan has proven this interval. Merge in
            # admitted pushes that disappeared from that history, but commit
            # only a bounded *prefix* and its cursor together. Take a fresh
            # snapshot after each await: ingress and the flusher can both run.
            while checkpointed < end:
                if not self._current(sub) or generation != sub.generation:
                    return False
                media_by_id = {entry.message_id: entry for entry in batch
                               if entry.message_id > checkpointed}
                for mid, media in sub.pushes.items():
                    if media is not None and checkpointed < mid <= end and mid not in media_by_id:
                        media_by_id[mid] = self._pending(sub, mid, media)
                ids = sorted(media_by_id)
                prefix = ids[:_CATCH_UP_BATCH]
                boundary = prefix[-1] if len(ids) > len(prefix) else end
                if not await self._commit(sub, boundary, [media_by_id[mid] for mid in prefix]):
                    return False
                checkpointed = boundary
            return True

        async for message in self.client.iter_messages(
            entity, reverse=True, min_id=lower, max_id=upper + 1,
        ):
            if not self._current(sub) or generation != sub.generation:
                return
            if not last < message.id <= upper:
                raise RuntimeError("Telegram catch-up history was out of range")
            last = message.id
            media = self._message_media(sub, message)
            if media is not None:
                batch.append(self._pending(sub, last, media))
            scanned += 1
            if scanned == _CATCH_UP_BATCH:
                if not await checkpoint(last):
                    return
                batch = []
                scanned = 0
                await asyncio.sleep(0)
        if self._current(sub) and generation == sub.generation:
            # The authoritative, exhausted range proves gaps (deleted or
            # otherwise unavailable posts) without treating event arrival
            # order as a guarantee.
            await checkpoint(upper)

    async def _refresh(self, sub: _Subscription, generation: int, *, repair_through: int = 0) -> None:
        self._preempt_tail()
        self._refreshing += 1
        try:
            await self._catch_up(sub, generation, repair_through)
        finally:
            self._refreshing -= 1

    async def _catch_up(self, sub: _Subscription, generation: int, repair_through: int) -> None:
        cfg = sub.config
        entity = await resolve_realtime_peer(self.client, cfg.target, expected_peer_id=cfg.peer)
        if not self._current(sub) or generation != sub.generation:
            return
        sub.title = str(entity.title or cfg.peer)
        initializing_cursor = sub.cursor is None
        sub.cursor = self.history.realtime_cursor(self.account_id, cfg.peer, cfg.epoch)
        baseline = sub.cursor
        if baseline is None:
            takeover = self.history.previous_realtime_boundary(self.account_id, cfg.peer)
            if cfg.backfill:
                completed, _, _, _ = self.history.scan_state(cfg.peer, account_id=self.account_id)
                previous = self.history.scan_media_types(cfg.peer, account_id=self.account_id)
                previous_kinds = {kind.strip() for kind in previous.split(",") if kind.strip()}
                # Only the completed boundary is safe in either scan direction;
                # a descending scan's in-progress cursor skips lower holes.
                # Unknown or expanded filter coverage requires a safe replay
                # to discover entries the previous scheduled scan may have skipped.
                baseline = completed if previous_kinds and cfg.types <= previous_kinds else 0
                if takeover is not None:
                    baseline = min(baseline, takeover)
            elif takeover is not None:
                # A standby taking over without its own cursor can recover
                # the handover gap without inheriting another account's access.
                baseline = takeover
            else:
                # Telegram timestamps are whole seconds and offset_date is
                # exclusive. The newest post strictly before enrollment is
                # the baseline, not a later tail that could contain a new post
                # whose push has not been dispatched yet.
                deadline = sub.subscribed_at
                if 0 < cfg.since <= int(deadline.timestamp()):
                    deadline = datetime.fromtimestamp(cfg.since, timezone.utc)
                baseline = await self._tail(entity, before=deadline)
                if not self._current(sub) or generation != sub.generation:
                    return
        upper = await self._tail(entity)
        if not self._current(sub) or generation != sub.generation:
            return
        if sub.cursor is None:
            sub.cursor = self.history.start_realtime(
                self.account_id, cfg.peer, cfg.epoch, baseline,
                promote_before=upper if cfg.backfill else None, kinds=cfg.types,
            )
        if initializing_cursor:
            # Before the first cursor is known, push ingress cannot reject
            # pre-enrollment IDs. Unlike races with a later repair, these
            # buffered entries have never passed an authoritative boundary.
            for mid in tuple(sub.pushes):
                if mid <= sub.cursor:
                    del sub.pushes[mid]
        if sub.entity is not entity:
            sub.validation = object()
        sub.entity = entity
        # Release only accepted pushes from this subscription. Older/evicted
        # messages still follow the normal metadata and cursor transaction.
        if self.on_push is not None and self.accepting():
            now = time.monotonic()
            for mid, (message, received) in sub.deferred.items():
                if now - received > FRESH_PUSH_SECONDS:
                    continue
                # The old writer may already have advanced the database cursor
                # while its asyncio completion is still pending.
                media = self._message_media(sub, message) if mid <= sub.cursor else sub.pushes.get(mid)
                if media is not None:
                    self._offer_push(sub, mid, media, message, received)
        sub.deferred.clear()
        self._ensure_flusher(sub)
        # A witnessed high ID may since have been deleted. Only an exhausted
        # query through that snapshot (not a stale visible tail alone) closes
        # the hole. Later pushes above the snapshot get a separate window.
        await self._read_window(sub, entity, max(upper, repair_through), generation)
        if self._current(sub) and generation == sub.generation:
            sub.arm_tail()
            sub.ready = True
            if self.on_queued is not None:
                self.on_queued()  # Catch-up commits may have woken a not-yet-ready worker.

    def _preempt_tail(self) -> None:
        # Cancel only our optional read, never the subscriber or a SQLite writer.
        if self._quiet_read is not None and not self._quiet_preempted:
            self._quiet_preempted = True
            self._quiet_read.cancel()

    def _quiet_connected(self) -> bool:
        # Telethon 1.46 may report connected during automatic reconnect. Check
        # cached state only; do not probe auth, dial, or change client retries.
        sender = getattr(self.client, "_sender", None)
        reconnect = getattr(sender, "_reconnect_task", None)
        connection = getattr(sender, "_connection", None)
        loops = (getattr(sender, name) for name in ("_send_loop_handle", "_recv_loop_handle")
                 if hasattr(sender, name))
        return (self._registered and not self._draining and not self._closed
                and self.accepting() and not self._disconnected
                # Telethon may publish the replacement transport before the
                # account owner has completed its identity check and rehook.
                and not getattr(self.client, "monitor_recovery_unverified", lambda: False)()
                and (self._disconnect_signal is None or not self._disconnect_signal.done())
                and getattr(self.client, "is_connected", lambda: True)()
                and not getattr(sender, "_reconnecting", False)
                and (reconnect is None or reconnect.done())
                and (connection is not None or not hasattr(sender, "_connection"))
                and getattr(connection, "_connected", True)
                and not any(task is None or (hasattr(task, "done") and task.done()) for task in loops))

    def retained_transport(self):
        # The old generation may still look valid until Telethon's callback.
        # Also pin the verified wire and both transport loop identities.
        if not self._quiet_connected() or getattr(self.client, "_authorized", None) is False:
            return None
        session = getattr(self.client, "session", None)
        sender = getattr(self.client, "_sender", None)
        wire = tuple(getattr(sender, name, None) for name in (
            "_connection", "_send_loop_handle", "_recv_loop_handle",
        ))
        if session is None or sender is None or any(handle is None for handle in wire):
            return None
        return self.client, session, sender, *wire

    def _quiet_blocked(self) -> bool:
        waits = getattr(self.client, "_flood_waited_requests", {})
        return (getattr(self.client, "_authorized", None) is False
                or max(waits.values(), default=0) > time.time())

    def _quiet_ready(self, sub: _Subscription) -> bool:
        return bool(sub.ready and sub.cursor is not None and 0 <= sub.cursor < 2**31 - 1
                    and sub.config.types
                    and sub.entity is not None and sub.entity.id == sub.config.peer
                    and not sub.entity.min and not sub.entity.left
                    and (not isinstance(self.client, TelegramClient) or sub.entity.access_hash is not None)
                    and not sub.pushes and sub.flush_task is None
                    and sub.highest_event <= sub.cursor and self._current(sub))

    def _quiet_turn(self, sub: _Subscription) -> bool:
        if (self._quiet_read is not None or self._refreshing
                or not self._quiet_connected() or self._quiet_blocked()):
            return False
        # A parked buffer awaiting permission has no active work and must
        # not starve other joined channels indefinitely.
        if any(s.flush_task is not None or (s.ready and self._current(s)
               and (s.pushes or (s.cursor is not None and s.highest_event > s.cursor)))
               for s in self._peers.values()):
            return False
        # Oldest deadline first, independent of config order or timer jitter.
        return sub is min((s for s in self._peers.values() if self._quiet_ready(s)),
                          key=lambda s: s.quiet_due, default=None)

    async def _probe_tail(self, sub: _Subscription, generation: int) -> None:
        loop = asyncio.get_running_loop()
        entity, lower, validation = sub.entity, sub.cursor, sub.validation
        account, client = self.account_id, self.client
        sender = getattr(self.client, "_sender", None)
        transport = getattr(sender, "_send_loop_handle", None)
        receiver = getattr(sender, "_recv_loop_handle", None)
        connection = getattr(sender, "_connection", None)
        deadline = loop.time() + _QUIET_TAIL_TIMEOUT
        self._quiet_preempted = False
        self._quiet_after = loop.time() + _QUIET_TAIL_INTERVAL
        sub.quiet_due = loop.time() + _QUIET_TAIL_SECONDS

        def same_binding() -> bool:
            # A racing push invalidates a speculative result, NOT a server
            # wait or permission denial received for this same binding.
            return (self.account_id == account and self.client is client
                    and sub.generation == generation and sub.validation is validation
                    and sub.entity is entity and self._current(sub) and self._quiet_connected()
                    and getattr(self.client, "_sender", None) is sender
                    and getattr(sender, "_connection", None) is connection
                    and getattr(sender, "_recv_loop_handle", None) is receiver
                    and getattr(sender, "_send_loop_handle", None) is transport)

        def current() -> bool:
            # Also checked under the transaction guard after any disk/slot wait.
            return (not self._quiet_preempted and sub.cursor == lower and same_binding()
                    and not self._quiet_blocked() and self._quiet_ready(sub))

        async def first_unseen():
            if current() and loop.time() < deadline:
                # Ascending from the verified cursor, NOT the newest ID. A
                # larger limit could silently issue more pages in Telethon.
                reader = _TailHistory(client, current) if isinstance(client, TelegramClient) else client
                self._quiet_after = loop.time() + _QUIET_TAIL_INTERVAL
                async for message in reader.iter_messages(entity, reverse=True, min_id=lower, limit=1):
                    return message
            return None

        task = self._quiet_read = self._track(first_unseen())
        try:
            done, _ = await asyncio.wait((task,), timeout=_QUIET_TAIL_TIMEOUT)
            if not done:
                task.cancel()
                # A cancellation handler can still surface a server wait.
                await asyncio.gather(task, return_exceptions=True)
            if task.cancelled():
                return
            message = task.result()
            if not done or loop.time() >= deadline or not current():
                return
            if message is None:
                sub.arm_tail(empty=True)
                return
            peer = getattr(message, "peer_id", None)
            if (not isinstance(message, (Message, MessageService)) or message.date is None
                    or not isinstance(peer, PeerChannel) or peer.channel_id != sub.config.peer
                    or type(message.id) is not int or not 0 < message.id < 2**31):
                return
            if message.id <= lower:
                sub.arm_tail(empty=True)
                return
            # A sparse response may briefly hide a delayed lower push. Enqueue
            # this exact observation immediately but prove the gap only if an
            # independent later probe finds the same first ID from the same
            # cursor. No synthetic push, unbounded scan or saved message body.
            sparse = (lower, message.id)
            tentative = message.id > lower + 1 and sub.quiet_sparse != sparse
            sub.arm_tail()
            media = self._message_media(sub, message)
            items = [self._pending(sub, message.id, media)] if media is not None else []
            committed = await self._commit(
                sub, message.id, items, observed={message.id} if tentative else None,
                still_valid=lambda: self._quiet_read is task and current(),
            )
            if committed and tentative and current():
                sub.quiet_sparse = sparse
        except (FloodWaitError, FloodPremiumWaitError) as exc:
            if same_binding():
                self._quiet_after = max(self._quiet_after, loop.time() + exc.seconds)
                self.log(f"[实时补查] {type(exc).__name__}，本账号暂停补查 {exc.seconds} 秒")
        except _TAIL_DENIED as exc:
            if same_binding():
                if isinstance(exc, _SESSION_ERRORS):
                    self._quiet_after = max(self._quiet_after, loop.time() + 300)
                sub.invalidate()
                raise ChannelAccessError("实时补查访问被拒绝，需重新检查权限。") from exc
        except Exception as exc:
            # A best-effort probe cannot demote a working listener, create a
            # retry storm, or mark a message as unreadable.
            self.log(f"[实时补查] {sub.config.peer}：{type(exc).__name__}")
        finally:
            try:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                elif not task.cancelled():
                    task.exception()  # Owner cancelled on the same turn.
            finally:
                self._quiet_read = None

    async def _run(self, sub: _Subscription) -> None:
        applied_generation = -1
        retry = 5.0
        gap_deadline: float | None = None
        loop = asyncio.get_running_loop()
        while self._current(sub):
            try:
                generation = sub.generation
                if applied_generation != generation:
                    await self._refresh(sub, generation)
                    applied_generation = generation
                    retry = 5.0
                    gap_deadline = None
                    if sub.ready:
                        self.log(f"[实时监控] {sub.title} 已就绪")
                    continue
                sub.change.clear()
                if sub.cursor is not None and sub.highest_event > sub.cursor:
                    # Rare ID holes may represent service messages/deletes or
                    # an out-of-order push. Witnessed holes take precedence
                    # over an optional check for a missed terminal event.
                    if gap_deadline is None:
                        gap_deadline = loop.time() + _GAP_SETTLE_SECONDS
                    try:
                        await asyncio.wait_for(sub.change.wait(), max(0, gap_deadline - loop.time()))
                    except asyncio.TimeoutError:
                        gap_deadline = None
                        if (self._current(sub) and generation == sub.generation
                                and sub.cursor is not None and sub.highest_event > sub.cursor):
                            await self._refresh(sub, generation, repair_through=sub.highest_event)
                    continue
                gap_deadline = None
                due = max(sub.quiet_due, self._quiet_after)
                if due <= loop.time():
                    if self._quiet_turn(sub):
                        await self._probe_tail(sub, generation)
                        continue
                    due = loop.time() + _QUIET_TAIL_INTERVAL
                wake = loop.call_at(due, sub.change.set)
                try:
                    await sub.change.wait()
                finally:
                    wake.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                sub.ready = False
                sub.entity = None
                applied_generation = -1
                if isinstance(exc, _SESSION_ERRORS):
                    self._quiet_after = max(self._quiet_after, loop.time() + 300)
                if isinstance(exc, (FloodWaitError, FloodPremiumWaitError)):
                    delay = max(retry, float(exc.seconds))
                    self._quiet_after = max(self._quiet_after, loop.time() + delay)
                elif isinstance(exc, _AUTH_ERRORS):
                    delay = max(retry, 300.0)
                elif self._sqlite_busy(exc):
                    delay = min(1.0, retry / 20)
                else:
                    delay = retry
                detail = str(exc) if isinstance(exc, ChannelAccessError) else type(exc).__name__
                self.log(f"[实时监控] {sub.title or sub.config.peer}：{detail}，{delay:g}秒后重试")
                retry = min(300.0, retry * 2)
                await asyncio.sleep(delay)
