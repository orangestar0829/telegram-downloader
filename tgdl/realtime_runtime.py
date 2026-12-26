"""Bind push ingestion to the existing GUI account/monitor lifecycle."""
from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, asynccontextmanager, nullcontext
from collections.abc import Callable
from copy import copy
from weakref import WeakValueDictionary
from pathlib import Path
from dataclasses import dataclass, field, replace

from tgdl import preview_policy
from tgdl.download_ledger import completion_source
from tgdl.disk_probe import _volume as disk_volume_key
from tgdl.disk_probe import (
    disk_volume_view, finish_file_write, ledger_step, prime_disk_volume, read_disk, read_ledger, read_owner_marker,
    read_recovery_disk, read_ssd,
)
from tgdl.history import (
    MARKER_OPEN_DELAYS, PUSH_RECHECK_SECONDS, DownloadHistory, MarkerOpenDeferred, PendingMedia, PushRecheck,
)
from tgdl.realtime import FRESH_PUSH_SECONDS, MAX_FRESH_PUSHES, PushReceipt


QUEUED_PUSH_SECONDS = 300.0  # From the original first live receipt, not from claim.
_QUEUED_PROOF_TIMEOUT = 0.15


def _retained_dc(client):
    dc = getattr(getattr(client, "session", None), "dc_id", None)
    return dc if type(dc) is int and dc > 0 else None


def _getfile_delay(client):
    """Read Telethon's wall-clock deadline without clearing or shortening it."""
    from telethon.tl.functions.upload import GetFileRequest

    waits = getattr(client, "_flood_waited_requests", None)
    if not isinstance(waits, dict):
        return float("inf")
    due = waits.get(GetFileRequest.CONSTRUCTOR_ID, 0)
    if type(due) not in (int, float) or not 0 <= due < float("inf"):
        return float("inf")
    if not due:
        return 0
    now = time.time()
    return max(0, due - now) if due <= now + QUEUED_PUSH_SECONDS else float("inf")


def _can_retain(client, received):
    # Unknown waits and waits outlasting the original hint stay on the
    # ordinary metadata path. A temporary wait is NOT a change of binding.
    remaining = max(0, QUEUED_PUSH_SECONDS - (time.monotonic() - received))
    return _getfile_delay(client) <= remaining


def _queued_media(message, dc):
    """Copy only full remote media metadata, without caption, entities or thumbnails."""
    from telethon.tl.types import (
        Document, DocumentAttributeAudio, Message, MessageMediaDocument, MessageMediaPhoto, Photo,
        PhotoSize, PhotoSizeProgressive, VideoSize,
    )

    from tgdl.downloader import _media_variant, _selected_photo_size

    if (not isinstance(message, Message) or getattr(message, "noforwards", False)
            or getattr(message, "ttl_period", None) is not None):
        return None
    media = message.media
    if getattr(media, "ttl_seconds", None) is not None:
        return None
    raw = getattr(media, "document", None) or getattr(media, "photo", None)
    # In 1.46 iter_download(Document) resolves Document.dc_id; the direct
    # Input*Location uses the main sender. Accept only a matching known DC.
    # This excludes an await for an exported sender before the first request.
    if getattr(raw, "dc_id", None) != dc:
        return None
    if isinstance(media, MessageMediaDocument) and isinstance(media.document, Document):
        if getattr(media, "alt_documents", None) or getattr(media, "video_cover", None):
            return None
        document = copy(media.document)
        document.thumbs = document.video_thumbs = None
        document.attributes = []
        for attr in raw.attributes:
            if isinstance(attr, DocumentAttributeAudio) and attr.waveform is not None:
                attr = copy(attr)
                attr.waveform = None
            document.attributes.append(attr)
        media = MessageMediaDocument(document=document)
    elif isinstance(media, MessageMediaPhoto) and isinstance(media.photo, Photo):
        try:
            original = _selected_photo_size(media.photo)
            if not isinstance(original, (PhotoSize, PhotoSizeProgressive, VideoSize)):
                return None  # Inline media is not retained after the fast window.
            photo = copy(media.photo)
            photo.sizes = [size for size in photo.sizes if isinstance(size, (PhotoSize, PhotoSizeProgressive))]
            photo.video_sizes = [size for size in photo.video_sizes or () if isinstance(size, VideoSize)]
            if _selected_photo_size(photo) is not original:
                return None
        except (AttributeError, TypeError, ValueError):
            return None  # An unknown variant doesn't alter existing push handling.
        media = MessageMediaPhoto(photo=photo)
    else:
        return None
    compact = Message(id=message.id, peer_id=message.peer_id, date=message.date, message="", media=media)
    # The native direct path must use StreamWriter, not open a path before GetFile.
    size, suffix = _media_variant(compact)
    return compact if size is not None and suffix is not None else None


@dataclass(frozen=True)
class FreshPush:
    item: dict
    job: PendingMedia
    message: object
    entity: object
    generation: int
    received: float
    durable: asyncio.Event | None  # None means a claimed-only redelivery.
    service: object | None = None
    context: object | None = None
    selected: bool = False
    retained_message: object | None = None
    retained_wire: tuple[object, ...] | None = field(default=None, repr=False)
    retained_dc: int | None = None

    def for_transfer(self, *, retained=False):
        # Only this task-local copy can outlive the selection window. Keep
        # the receipt time and channel binding; neither is renewed by staging.
        return replace(self, selected=True, retained_message=None,
                       message=self.retained_message if retained else self.message)


class RealtimeLookupInvalidated(Exception):
    """Release the claim without counting an unverified read as a miss."""


_RECEIPT_SECONDS = 600  # Identity only; never extends the media cache.
_MAX_RECHECKS = 8
_RECHECK_INTERVAL = 60


@dataclass(frozen=True)
class _LiveReceipt:
    account: str
    path: Path
    context: object
    generation: int
    entity: object
    received: float
    committed: asyncio.Event
    dc: int
    wire: tuple = field(repr=False)

    def current(self, ready, peer, account, path):
        service = ready.service
        if (service is None or ready.lookup_context(peer) is not self.context
                or not self.committed.is_set() or self.account != account or self.path != path
                or service.account_id != account or service.history.path != path
                or not service.valid_push(peer, self.generation, self.entity)
                or any(getattr(self.entity, flag, False) for flag in ("left", "min", "noforwards"))
                or _retained_dc(service.client) != self.dc):
            return False
        wire = service.retained_transport()
        return (wire is not None and len(wire) == len(self.wire)
                and all(a is b for a, b in zip(wire, self.wire)))


@dataclass
class _PendingRecheck:
    receipt: _LiveReceipt
    due: float
    deadline: float
    token: str | None = field(default=None, repr=False)


def _can_observe(message, key):
    from telethon.tl.types import Message, MessageMediaDocument, MessageMediaPhoto, PeerChannel

    return (isinstance(message, Message) and message.date is not None
            and type(message.id) is int and 0 < message.id < 2**31
            and isinstance(message.peer_id, PeerChannel) and (message.peer_id.channel_id, message.id) == key
            and isinstance(message.media, (MessageMediaPhoto, MessageMediaDocument))
            and not message.noforwards and message.ttl_period is None and message.media.ttl_seconds is None)


def _probe_blocked(client):
    # The ID iterator for a joined channel uses this exact RPC. GetFile
    # and other methods keep their own waits, enforced on their own paths.
    from telethon.tl.functions.channels import GetMessagesRequest

    waits = getattr(client, "_flood_waited_requests", None)
    if not isinstance(waits, dict):
        return True
    due = waits.get(GetMessagesRequest.CONSTRUCTOR_ID, 0)
    return type(due) not in (int, float) or not 0 <= due <= time.time()


class RealtimeDispatch:
    """Loop-local readiness and wake-up signal, not a copy of readiness.

    A reconnect, permission failure or mode edit must gate the very next claim,
    even before the supervisor next checks its local configuration snapshot.
    """
    def __init__(self):
        self.service = None
        self.queued = asyncio.Event()
        self.fresh: dict[tuple[int, int], FreshPush] = {}
        self.recent: dict[tuple[int, int], tuple[object, int, float]] = {}
        # Bounded, volatile permissions. No messages, captions, file references
        # or credentials are copied into the ledger.
        self.receipts: dict[tuple[int, int], _LiveReceipt] = {}
        self.rechecks: dict[tuple[int, int], _PendingRecheck] = {}
        self.next_recheck = 0.0  # Only actual submissions spend this interval.
        self.recheck_reservation = None
        self.recheck_reserved_until = 0.0
        # At most one claimed lookup per file on this account's event loop.
        self.lookups: dict[tuple[int, int], asyncio.Future] = {}

    def lookup_context(self, peer):
        lookup = getattr(self.service, "lookup_context", None)
        return lookup(peer) if lookup is not None else self.service

    def push(self, item, job, message, entity, generation, durable):
        key = job.peer_id, job.message_id
        first_ready = False
        if isinstance(durable, PushReceipt):
            first_ready = durable.first_ready_push
            received, durable = durable.received, durable.committed
        else:
            received = time.monotonic()
        context = self.lookup_context(job.peer_id)
        previous = self.recent.get(key)
        if context is None or (previous is not None and previous[0] is context
                               and previous[1] == generation and received - previous[2] <= FRESH_PUSH_SECONDS):
            return
        self.recent.pop(key, None)
        self.recent[key] = context, generation, received
        while len(self.recent) > 256:
            self.recent.pop(next(iter(self.recent)))
        wire = dc = None
        if first_ready and durable is not None and previous is None and key not in self.fresh:
            transport = getattr(self.service, "retained_transport", None)
            dc = _retained_dc(getattr(self.service, "client", None))
            if transport is not None and dc is not None and _can_retain(self.service.client, received):
                wire = transport()
                if (wire is not None and key not in self.receipts and key not in self.rechecks
                        and getattr(self.service, "account_id", None)
                        and getattr(getattr(self.service, "history", None), "path", None)
                        and _can_observe(message, key)):
                    self.receipts[key] = _LiveReceipt(
                        self.service.account_id, self.service.history.path,
                        context, generation, entity, received, durable, dc, wire,
                    )
                    while len(self.receipts) > 256:
                        self.receipts.pop(next(iter(self.receipts)))
        try:
            retained = _queued_media(message, dc) if wire is not None else None
        except (AttributeError, IndexError, TypeError, ValueError):
            retained = None  # The optional hint must not change fast-path admission.
        self.fresh[key] = FreshPush(item.copy(), job, message, entity, generation,
                                    received, durable, self.service, context,
                                    retained_message=retained, retained_wire=wire if retained is not None else None,
                                    retained_dc=dc if retained is not None else None)
        while len(self.fresh) > MAX_FRESH_PUSHES:
            self.fresh.pop(next(iter(self.fresh)))
        waiter = self.lookups.get(key)
        if waiter is not None and not waiter.done():
            waiter.set_result(None)
        self.queued.set()

    def valid(self, push):
        return (self.service is not None and self.service is push.service
                and (push.selected or time.monotonic() - push.received <= FRESH_PUSH_SECONDS)
                and self.lookup_context(push.job.peer_id) is push.context
                and self.service.valid_push(push.job.peer_id, push.generation, push.entity))

    def retained_binding(self, push):
        if (push.retained_wire is None or push.retained_dc is None or self.service is not push.service
                or self.lookup_context(push.job.peer_id) is not push.context
                or any(getattr(push.entity, flag, False) for flag in ("left", "min", "noforwards"))
                or _retained_dc(self.service.client) != push.retained_dc
                or not _can_retain(self.service.client, push.received)
                or not self.service.valid_push(push.job.peer_id, push.generation, push.entity)):
            return False
        wire = self.service.retained_transport()
        return wire is not None and all(a is b for a, b in zip(wire, push.retained_wire))

    def current_push(self, key):
        push = self.fresh.get(key)
        if push is not None and not self.valid(push):
            if (push.retained_message is None or time.monotonic() - push.received > QUEUED_PUSH_SECONDS
                    or not self.retained_binding(push)):
                del self.fresh[key]
            elif push.message is not push.retained_message:
                # Same 64 slots. Drop the raw message as it leaves the fast lane.
                self.fresh[key] = replace(push, message=push.retained_message)
            return None
        return push

    def retained_push(self, key):
        push = self.fresh.get(key)
        if (push is not None and push.retained_message is not None and push.durable.is_set()
                and FRESH_PUSH_SECONDS < time.monotonic() - push.received <= QUEUED_PUSH_SECONDS
                and self.retained_binding(push)):
            return push
        return None

    def _prune_rechecks(self):
        for key, pending in tuple(self.rechecks.items()):
            if (time.monotonic() > pending.due + _RECEIPT_SECONDS or time.time() >= pending.deadline
                    or self.lookup_context(key[0]) is not pending.receipt.context):
                del self.rechecks[key]

    def offer_recheck(self, key, account, path, receipt, deadline):
        self._prune_rechecks()
        now = time.monotonic()
        if (key in self.rechecks or len(self.rechecks) >= _MAX_RECHECKS
                or not 0 <= now - receipt.received <= _RECEIPT_SECONDS
                or not receipt.current(self, key[0], account, path)):
            return False
        self.rechecks[key] = _PendingRecheck(receipt, now + PUSH_RECHECK_SECONDS, deadline)
        return True

    def due_rechecks(self, account, peer, path):
        if not self.rechecks:
            return {}
        self._prune_rechecks()
        now = time.monotonic()
        if (not self.rechecks or now < self.next_recheck
                or (self.recheck_reservation is not None and now < self.recheck_reserved_until)
                or _probe_blocked(self.service.client)):
            return {}
        return {key[1]: pending.deadline for key, pending in self.rechecks.items()
                if key[0] == peer and pending.token is None and now >= pending.due
                and pending.receipt.current(self, peer, account, path)}

    def waiting_retained(self, account, peer, path):
        """Hide only this account's reusable aged hints from this dispatch turn."""
        if (not self.fresh or getattr(self.service, "account_id", None) != account
                or getattr(getattr(self.service, "history", None), "path", None) != path
                or not 0 < _getfile_delay(getattr(self.service, "client", None)) <= QUEUED_PUSH_SECONDS):
            return {}
        return {key[1]: push for key in self.fresh
                if key[0] == peer and (push := self.retained_push(key)) is not None}

    def candidates(self):
        while self.receipts:
            oldest = next(iter(self.receipts))
            if time.monotonic() - self.receipts[oldest].received <= _RECEIPT_SECONDS:
                break
            del self.receipts[oldest]
        self._prune_rechecks()
        waiting = [push for key in tuple(self.fresh)
                   if (push := self.current_push(key)) is not None and push.durable is not None]
        return sorted(waiting, key=lambda p: (p.job.kind != "photo", p.received))

    def __contains__(self, peer):
        return self.service is not None and peer in self.service.ready_peers

    def task_done(self, _task):
        self.queued.set()

    async def wait(self, delay):
        try:
            await asyncio.wait_for(self.queued.wait(), delay)
        except asyncio.TimeoutError:
            pass
        finally:
            self.queued.clear()


def _free_path(folder, base, suffix):
    from os.path import lexists

    for number in range(10_000):
        stem = f"{base}_{number}" if number else base
        path = folder / f"{stem}{suffix}"
        if not lexists(path):
            return path
    raise OSError(f"Cannot find a free media filename in {folder} for {base}")


_PUBLICATION_LOCKS = WeakValueDictionary()
_OWNER_IO = ThreadPoolExecutor(max_workers=4, thread_name_prefix="tgdl-publication-owner")
# A failed drive may hold every open worker indefinitely. Releasing an
# already-acquired marker must never wait for those new operations.
_OWNER_RELEASE = ThreadPoolExecutor(max_workers=2, thread_name_prefix="tgdl-publication-release")
_LOG = logging.getLogger(__name__)


def _publication_lock(path, peer, mid):
    # All account runtimes share one loop; other messages never share this lock.
    key = id(asyncio.get_running_loop()), os.path.normcase(os.path.abspath(path)), peer, mid
    lock = _PUBLICATION_LOCKS.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _PUBLICATION_LOCKS[key] = lock
    return lock


async def publication_is_active(ledger, intent):
    for delay in (*MARKER_OPEN_DELAYS, None):
        try:
            return await read_owner_marker(
                lambda: ledger.publication_active(intent, reap=False, defer_open_retry=True),
                path=ledger.path, dedupe=("publication-owner", ledger.path, intent),
            )
        except MarkerOpenDeferred as exc:
            if delay is None:
                raise exc.error from None
        # Back off outside the event loop's worker pools and outside SQLite.
        await asyncio.sleep(delay)


@asynccontextmanager
async def _owned_publication(ledger, token):
    """Hold the same open marker and OS lock across publication, off-loop."""
    stack = ExitStack()
    entered = False

    def enter():
        nonlocal entered
        stack.enter_context(ledger.publication_owner(token, defer_remove=True))
        entered = True

    try:
        await finish_file_write(enter, executor=_OWNER_IO)
        yield
    finally:
        # Admission can be canceled before it runs. If it ran, finish_file_write
        # drains it before we get here, so the handle is closed even after a
        # second cancellation. The OS lock is tied to the file, not the thread.
        if entered:
            try:
                await finish_file_write(stack.close, executor=_OWNER_RELEASE, must_run=True)
            except OSError:
                # Closing the handle releases the lock even if explicit
                # unlock failed. Deletion is deferred outside this task.
                _LOG.warning("Could not clean up the publication owner marker", exc_info=True)


async def publish_staged(ledger, job, account, kind, source, size, folder, suffix, *,
                         current, epoch=None, claim_token=None, on_commit=None, on_outcome=None,
                         ssd_source=False, hold_revision=None, manual_link=False, claim_finalize=None,
                         completion=None):
    """Serialize same-message finalization, never Telegram transfers or other DB writers."""
    from tgdl.downloader import DownloadLeaseLost, _publish_noclobber

    def report(outcome):
        phase, result = outcome
        if phase == "finished" and result is not None and on_outcome is not None:
            on_outcome(result)
        return outcome

    source = source.absolute()
    identity = await (read_ssd if ssd_source else read_disk)(ledger.publication_source_identity, source, size)
    async with _publication_lock(ledger.path, job.peer_id, job.message_id):
        token = uuid.uuid4().hex
        pending = None
        async with _owned_publication(ledger, token):
            while True:
                if not await ledger_step(manual_link, current):
                    raise DownloadLeaseLost("Publication owner changed")
                snapshot = await ledger_step(manual_link, ledger.realtime_publication_state,
                                             job.peer_id, job.message_id)
                intent, completed = snapshot
                inactive_intent = None
                if intent is not None and intent[0] != token:
                    if await publication_is_active(ledger, intent):
                        # A different loop/process owns this exact intent.
                        await asyncio.sleep(0.1)
                        continue
                    inactive_intent = intent
                recovered = (await read_disk(ledger._verify_local_intent, intent, path=intent[1],
                                             dedupe=("intent", intent))
                             if intent is not None and intent[0] != token else None)
                existing = (await read_disk(ledger._completed_path, completed[0], size)
                            if completed is not None and recovered is None else None)
                candidate = None
                if pending is None and recovered is None and existing is None:
                    candidate = (await read_disk(_free_path, folder, job.base, suffix)).absolute()

                def publish_current(staged, target):
                    # SQLite may have waited for its transaction in the worker.
                    # Check before issuing the no-clobber operation, not after it.
                    if not current():
                        raise DownloadLeaseLost("Publication owner changed")
                    _publish_noclobber(staged, target)

                def step():
                    if not current():
                        return "finished", None
                    return ledger.finish_realtime_publication_step(
                        job, account, epoch, kind, token, source, identity, snapshot,
                        pending_path=pending, candidate=candidate, recovered=recovered,
                        existing=existing, publish=publish_current, claim_token=claim_token,
                        defer_commit=True, inactive_intent=inactive_intent, hold_revision=hold_revision,
                        completion=completion,
                    )

                # If a manual heartbeat sees a lost lease, it waits only for this
                # fenced step to report whether our own commit consumed it.
                async with claim_finalize or nullcontext():
                    if pending is None:
                        # Only local ledger metadata, no media-volume lookup or write.
                        phase, result = await ledger_step(manual_link, step)
                    else:
                        # Only an issued link/rename needs draining: never delete its
                        # TemporaryDirectory early, even when stopping the monitor.
                        def commit_record(outcome):
                            if outcome[0] == "linked":
                                outcome = ledger.commit_published(job, account, epoch, kind, snapshot,
                                                                  pending, claim_token, hold_revision=hold_revision)
                            return outcome

                        def notify(outcome):
                            if outcome[0] == "finished" and outcome[1] is not None and on_commit:
                                on_commit()
                            return report(outcome)

                        try:
                            if manual_link:
                                # A cancellation after a link was issued must drain its ledger commit too.
                                phase, result = await finish_file_write(lambda: commit_record(step()), on_result=notify)
                            else:
                                phase, result = await finish_file_write(
                                    step, on_result=lambda v: notify(commit_record(v)) if v[0] == "linked" else report(v),
                                )
                        except FileExistsError:
                            # Someone took the candidate after the probe. No overwrite;
                            # the next iteration selects a new path and updates the intent.
                            pending = None
                            continue
                    if phase == "finished":
                        if result is None:
                            raise DownloadLeaseLost("Publication owner changed")
                        if pending is None:
                            if on_commit:
                                on_commit()
                            report((phase, result))
                        return result
                if phase == "busy":
                    # Different loop/process owns the final write. Recheck on
                    # release, cancel immediately if no longer wanted.
                    await asyncio.sleep(0.1)
                pending = candidate if phase == "prepared" else None


async def _await_push_durable(push, slots, watch, account, path):
    """Drain an already-started push even when a configuration edit stops its flusher."""
    from tgdl.downloader import DownloadLeaseLost

    def persist_one():
        ledger = DownloadHistory(path, busy_timeout_ms=25)
        try:
            return ledger.commit_realtime(
                account, push.job.peer_id, str(push.item.get("realtime_epoch") or ""),
                push.job.message_id, [push.job], observed={push.job.message_id},
                current=watch.current, guard=slots.realtime_write_guard,
            )[1]
        finally:
            ledger.close()

    deadline = time.monotonic() + 20
    while not push.durable.is_set():
        if not watch.current():
            raise DownloadLeaseLost("Real-time subscription changed")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Real-time push could not be persisted")
        if watch.draining.is_set():
            try:
                cursor = await finish_file_write(persist_one)
            except sqlite3.OperationalError as exc:
                code = getattr(exc, "sqlite_errorcode", None)
                if not ((code is not None and code & 0xff in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED))
                        or "locked" in str(exc).lower()):
                    raise
            else:
                if cursor is None:
                    raise DownloadLeaseLost("Real-time subscription changed")
                push.durable.set()
                return
        try:
            await asyncio.wait_for(push.durable.wait(), min(0.1, remaining))
        except asyncio.TimeoutError:
            pass


async def transfer_push(push, *, ready, slots, client, account, path, root, flow,
                        on_saved, on_progress, log):
    """Use the shared transport, validation and timeouts, deferring publication."""
    from telethon.errors import (
        FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError,
        FloodWaitError, FloodPremiumWaitError,
    )

    from tgdl.disk_probe import ensure_directory
    from tgdl.downloader import (
        DownloadLeaseLost, DownloadStats, _download_with_retry, _media_variant, _publish_on_destination,
        download_target, monitor_download_folder,
    )

    job = push.job
    kind_dir = "photos" if job.kind == "photo" else "videos"
    if push.durable is None or preview_policy.skips(push.message) or not ready.valid(push):
        return
    watch = slots.watch_push(account, push.item)
    if watch is None:
        return

    ticket = slots.realtime_races.entry((job.peer_id, job.message_id), account)

    async def publish(source, size, suffix, *, on_outcome, completion=None):
        await _await_push_durable(push, slots, watch, account, path)

        def require_current():
            if not watch.current():
                raise DownloadLeaseLost("Real-time subscription changed")

        require_current()
        folder = (await monitor_download_folder(root, job.title, push.entity, account_id=account)) / kind_dir
        await ensure_directory(folder)
        ledger = DownloadHistory(path, busy_timeout_ms=1000)
        completed = False

        def finish(result):
            nonlocal completed
            completed = True
            ticket.committed()
            on_outcome(result)

        async def publish_ready(staged):
            return await publish_staged(
                ledger, job, account, kind_dir, staged, size, folder, suffix,
                current=watch.current,
                epoch=str(push.item.get("realtime_epoch") or ""), on_outcome=finish,
                hold_revision=hold_revision, completion=completion,
            )

        try:
            # Fresh pushes stage in the global root before the channel binding
            # is available. Use the bound media folder, not its drive letter.
            return await _publish_on_destination(
                source, folder, size, suffix, publish_ready,
                require_current=require_current, committed=lambda: completed, fresh_root=root,
            )
        finally:
            ledger.close()

    first_byte = None
    # Fresh transfers start in a shared staging directory before channel
    # folder binding. Its physical path must never be shown as the source.
    progress_label = f"{job.title} / {job.base}"

    def saved(detail):
        elapsed = time.monotonic() - push.received
        first = f"｜推送至首字节 {first_byte:.2f}秒" if first_byte is not None else ""
        on_saved(f"[实时下载] [{job.title}] {detail}{first}｜推送至成品 {elapsed:.2f}秒")

    def progress(key, _staging_label, done, total, state):
        nonlocal first_byte
        if done and first_byte is None:
            first_byte = time.monotonic() - push.received
        on_progress(key, progress_label, done, total, state)

    try:
        started = time.time()
        expected_size, _ = _media_variant(download_target(push.message))
        try:
            eligible, saved_path, hold_revision = await read_ledger(
                DownloadHistory.realtime_push_admission, path, account, job.peer_id, job.message_id,
            )
            if eligible and saved_path:
                eligible = not await read_disk(DownloadHistory._completed_path, saved_path, expected_size)
        except (OSError, sqlite3.Error):
            # Don't start network work if the persisted cooldown cannot be read.
            return
        if (not eligible or not watch.current() or watch.draining.is_set()
                or not ready.valid(push) or not slots.matches(account, push.item)):
            return
        def begin_transport():
            # Cache preparation can await after admission. Check the local
            # manual gate at first dispatch without blocking the event loop on disk.
            key = job.peer_id, job.message_id
            return ready.valid(push) and slots.file_tasks.permits(key) and slots.begin_push_transport(watch)

        stats = DownloadStats()
        await _download_with_retry(
            client, push.message, Path(root) / kind_dir, job.base, stats,
            skip_existing=False, retries=0, peer_id=job.peer_id, monitor_flow=flow,
            on_saved=saved, on_progress=progress, realtime_publish=publish, realtime_account=account,
            realtime_begin=begin_transport, realtime_ticket=ticket,
            completion_context=completion_source(account, "realtime", job.peer_id, job.title),
        )
        if stats.media_retry_reason:
            if watch.current():
                await finish_push_timeout(
                    push, slots, client, account, path, started, log, current=watch.current,
                    reason=stats.media_retry_reason,
                    wait_durable=lambda: _await_push_durable(push, slots, watch, account, path),
                    hold_revision=hold_revision,
                )
        elif stats.failed and watch.current():
            await record_push_backoff(path, account, job, 60, current=watch.current,
                                      hold_revision=hold_revision)
    except preview_policy.PreviewFiltered:
        # A previously buffered push can still enqueue metadata. The durable
        # worker will retire it under its own lease, without failure accounting.
        return
    except (FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError):
        # Durable queue owns the retry; it refreshes the message/file reference.
        ready.queued.set()
    except (FloodWaitError, FloodPremiumWaitError) as exc:
        await record_push_backoff(path, account, job, max(60, int(exc.seconds)), current=watch.current)
        log(f"[账号限流] {job.peer_id}/{job.message_id}；等待 {exc.seconds} 秒")
    except DownloadLeaseLost:
        return
    finally:
        ticket.close()
        slots.finish_push(watch)


async def finish_push_timeout(push, slots, client, account, path, started, log, *,
                              current=lambda: True, wait_durable=None, hold_revision=None, reason="下载超时"):
    """Use the durable retry rules only after a speculative transfer stalls."""
    from telethon.errors import FloodPremiumWaitError, FloodWaitError
    from tgdl.downloader import recheck_missing_media

    job = push.job
    key = job.peer_id, job.message_id
    if wait_durable is None:
        wait_durable = lambda: asyncio.wait_for(push.durable.wait(), 20)
        eligible = lambda: slots.matches(account, push.item)
    else:
        eligible = current  # An admitted transfer may finish accounting while paused.
    try:
        await wait_durable()
    except (TimeoutError, asyncio.TimeoutError):
        return  # No confirmed queue entry to retry.
    if not eligible():
        return
    if hold_revision is not None:
        try:
            if not await read_ledger(DownloadHistory.realtime_push_current, path, *key, hold_revision):
                return
        except (OSError, sqlite3.Error):
            return

    def write():
        ledger = DownloadHistory(path, busy_timeout_ms=1000)
        try:
            if not eligible():
                return None
            return ledger.record_realtime_failure(
                account, *key, epoch=str(push.item.get("realtime_epoch") or ""),
                started=started, missing=missing, cooldown=wait, hold_revision=hold_revision,
            )
        finally:
            ledger.close()

    missing = False
    wait = 0
    try:
        # Pausing blocks new RPCs. The transport timeout already happened,
        # so record it without an optional metadata reread while disabled.
        if slots.matches(account, push.item):
            missing = await recheck_missing_media(client, push.entity, job.message_id, log=log)
    except (FloodWaitError, FloodPremiumWaitError) as exc:
        wait = max(60, int(exc.seconds))
        log(f"[账号限流] {job.peer_id}/{job.message_id}；等待 {wait} 秒")
    finally:
        if eligible():
            commit = asyncio.create_task(asyncio.to_thread(write))
            try:
                retry = await asyncio.shield(commit)
            except asyncio.CancelledError:
                await asyncio.gather(commit, return_exceptions=True)
                raise
            if retry is not None:
                if missing:
                    suffix = ("不再自动重试" if retry.delay_seconds is None
                              else f"{retry.delay_seconds // 3600} 小时后可重试")
                    log(f"[实时下载·消息不可读取] {job.title}/{job.message_id}｜第{retry.misses}次｜{suffix}")
                else:
                    log(f"[{reason}] {job.title}/{job.message_id}｜第{retry.rounds}轮｜{retry.text()}")


async def record_push_backoff(path, account, job, cooldown, *, current=lambda: True, hold_revision=None):
    def write():
        ledger = DownloadHistory(path, busy_timeout_ms=1000)
        try:
            if current():
                ledger.defer_realtime_push(account, job.peer_id, job.message_id, cooldown,
                                           hold_revision=hold_revision)
        finally:
            ledger.close()
    await asyncio.to_thread(write)


RACE_WAITING = object()


def start_fresh(ready, slots, account, workers, active, burst=None, defer_race=False):
    """Cover distinct files first; spare live lanes can still race a sibling."""
    if not isinstance(ready, RealtimeDispatch):
        return None
    waiting = ready.candidates()
    if not waiting:
        return None
    can_borrow = burst is not None and not burst.ordinary_turn and slots.available(account, workers)
    borrow_peers = ready.service.ready_peers if can_borrow else ()
    # Account loops run on different threads. Rank and reserve under the same
    # short coordinator lock, without an await or a ledger read in between.
    with slots.realtime_write_guard():
        uncovered, racing = [], []
        for push in waiting:
            key = push.job.peer_id, push.job.message_id
            if key not in active:
                group = uncovered if slots.file_available(key) else racing
                group.append((key, push))
        # Only idle ordinary permits may cover a new file. Keep preemption
        # and the mandatory return turn in the existing burst policy.
        for group, lane in (
            (uncovered, "base"), (uncovered, "extra"), (uncovered, "borrow"),
            (racing, "base"), (racing, "extra"),
        ):
            for key, push in group:
                if lane == "borrow" and key[0] not in borrow_peers:
                    continue
                if group is racing and defer_race:
                    # Do not reserve or consume a duplicate while the caller
                    # looks for distinct work outside the coordinator lock.
                    if (slots.matches(account, push.item)
                            and slots.available(account, workers, key[0], file_key=key,
                                                extra=lane == "extra")):
                        return RACE_WAITING
                    continue
                slot = slots.acquire(account, workers, key[0], file_key=key, realtime_item=push.item,
                                     extra=lane == "extra", borrow=lane == "borrow")
                if slot is None:
                    continue
                handed_off = False
                try:
                    # Slot reservation can block after the candidate snapshot.
                    if ready.current_push(key) is not push:
                        continue
                    transfer = key, slot, push.for_transfer()
                    if lane == "borrow":
                        burst.borrowed.add(key)
                    del ready.fresh[key]
                    ready.receipts.pop(key, None)
                    handed_off = True
                    return transfer
                finally:
                    if not handed_off:
                        slots.release(slot)
                        if lane == "borrow":
                            burst.borrowed.discard(key)
    return None


@dataclass(frozen=True)
class _QueuedClaim:
    path: Path
    account: str
    key: tuple[int, int]
    token: str = field(repr=False)


@dataclass
class ClaimedPushAdmission:
    """A locally substituted message must survive staging until the first RPC."""
    ready: RealtimeDispatch
    push: FreshPush | None = None
    claim: _QueuedClaim | None = field(default=None, repr=False)
    _retained_current: Callable[[], bool] | None = field(default=None, repr=False)
    _deferred: bool = False
    empty_receipt: _LiveReceipt | None = field(default=None, repr=False)
    empty_recheck: float | None = None

    @classmethod
    def for_claim(cls, ready, path, account, key, token):
        return cls(ready, claim=_QueuedClaim(path, account, key, token))

    @property
    def used_retained(self):
        return self._retained_current is not None

    def current(self) -> bool:
        if self.push is None:
            return True
        if self._retained_current is not None:
            if self._deferred:
                raise RealtimeLookupInvalidated  # Other chunk lanes must also stop.
            push = self.push
            if (time.monotonic() - push.received > QUEUED_PUSH_SECONDS
                    or not self._retained_current() or not self.ready.retained_binding(push)):
                return False
            if _getfile_delay(push.service.client):
                # A wait appeared while staging. Return the compact hint only
                # if it has not been superseded; never evict a newer receipt.
                self._deferred = True
                key = push.job.peer_id, push.job.message_id
                if (len(self.ready.fresh) < MAX_FRESH_PUSHES and key not in self.ready.fresh
                        and self.ready.recent.get(key) == (push.context, push.generation, push.received)):
                    self.ready.fresh[key] = replace(push, selected=False, retained_message=push.message)
                raise RealtimeLookupInvalidated
            return True
        return self.ready.valid(self.push)

    def __call__(self) -> bool:
        if not self.current():
            return False
        self.push = None  # An already-started file can drain normally.
        return True


def claim_monitor_job(history, ready, account, job, *, before_race):
    key = job.peer_id, job.message_id
    if not isinstance(job, PushRecheck):
        return history.try_claim(account, *key, before_race=before_race)
    if (not isinstance(ready, RealtimeDispatch)
            or ready.due_rechecks(account, job.peer_id, history.path).get(job.message_id) != job.first_deadline):
        return None
    token = history.try_claim(account, *key, before_race=before_race, recheck_after=job.first_deadline)
    if token is not None:
        ready.rechecks[key].token = ready.recheck_reservation = token
        ready.recheck_reserved_until = time.monotonic() + _RECHECK_INTERVAL
    return token


def finish_monitor_miss(history, account, job, token, admission):
    key = job.peer_id, job.message_id
    if admission is None:
        return history.finish_unreadable_claim(account, *key, token=token)
    receipt = admission.empty_receipt

    def offer(deadline):
        return admission.ready.offer_recheck(key, account, history.path, receipt, deadline)

    return history.finish_unreadable_claim(
        account, *key, token=token, offer_recheck=offer if receipt else None,
        recheck_after=admission.empty_recheck,
    )


async def _read_recheck(client, job, ready, slots, account, admission, current):
    from telethon import TelegramClient
    from telethon.tl.types import Document, Photo
    from tgdl.realtime import _TailHistory

    key = job.peer_id, job.message_id
    claim = admission.claim if admission is not None else None
    pending = ready.rechecks.get(key)
    if (pending is None or pending.deadline != job.first_deadline or claim is None
            or admission.ready is not ready or not claim.token or claim.token != pending.token
            or claim.account != account or claim.key != key):
        raise RealtimeLookupInvalidated
    receipt = pending.receipt

    def eligible():
        return (current() and slots.file_tasks.permits(key) and ready.service.client is client
                and receipt.current(ready, job.peer_id, account, claim.path)
                and time.time() < pending.deadline
                and pending.due <= time.monotonic() <= pending.due + _RECEIPT_SECONDS)

    async def validate():
        try:
            allowed = await asyncio.wait_for(read_ledger(
                DownloadHistory.retained_realtime_claim, claim.path, account, *key, claim.token, pending.deadline,
            ), _QUEUED_PROOF_TIMEOUT)
        except (OSError, sqlite3.Error, asyncio.TimeoutError):
            raise RealtimeLookupInvalidated from None
        if not allowed or not eligible():
            raise RealtimeLookupInvalidated

    def preflight():
        # Recovery or proof can outlive a reservation. Never release a
        # replacement, or reinsert a receipt pruned while we were waiting.
        if (ready.rechecks.get(key) is not pending or pending.token != claim.token
                or ready.recheck_reservation != claim.token or not eligible()):
            raise RealtimeLookupInvalidated
        if _probe_blocked(client):
            # Both workers release this exact lease and slot without backoff.
            # Keep the original due time and expiry; nothing was sent yet.
            pending.token = None
            raise RealtimeLookupInvalidated

    def begin():
        preflight()
        del ready.rechecks[key]  # Even a server FloodWait spends the one read.
        ready.recheck_reservation = None
        ready.next_recheck = time.monotonic() + _RECHECK_INTERVAL
        return True

    async def read():
        # Neither a duplicate push nor the five-minute hint may stand in for
        # this ID read. Do not re-resolve a username, retry, or change client settings.
        if isinstance(client, TelegramClient):
            reader = _TailHistory(client, begin)
            preflight()  # Telethon can sleep or pop a short wait before sender.send.
            return await TelegramClient.get_messages(reader, receipt.entity, ids=job.message_id)
        begin()
        return await client.get_messages(receipt.entity, ids=job.message_id)

    try:
        await validate()
        message = await asyncio.wait_for(read(), timeout=15)
    finally:
        # Cancellation or an inconclusive proof leaves the ordinary hour
        # intact. Only an unsent, deferred read gave back its exact token.
        if ready.recheck_reservation == claim.token:
            ready.recheck_reservation = None
        if ready.rechecks.get(key) is pending and pending.token == claim.token:
            del ready.rechecks[key]
    await validate()
    if message is None:
        admission.empty_recheck = pending.deadline
    elif (not _can_observe(message, key)
          or not (isinstance(message.photo, Photo) or isinstance(message.document, Document))):
        # An edit can replace the media or mark it as protected/ephemeral.
        # Keep the ordinary hour rather than authorizing a transfer from it.
        raise RealtimeLookupInvalidated
    elif isinstance(client, TelegramClient):
        message._client = client  # _IDsIter bound this fresh result to the one-shot reader.
    return receipt.entity, message


async def resolve_realtime_message(client, item, job, ready, slots, account, *, admission=None):
    """A claimed file can receive its own push while looking up a sibling's job."""
    from tgdl.realtime import resolve_realtime_peer

    key = job.peer_id, job.message_id

    async def lookup():
        entity = await resolve_realtime_peer(client, item["target"], expected_peer_id=job.peer_id)
        return entity, await client.get_messages(entity, ids=job.message_id)

    # Standalone, unbound transfers have no listener to validate against.
    # A configured peer whose service went away must instead release its claim.
    if not isinstance(ready, RealtimeDispatch) or (ready.service is None and "peer_id" not in item):
        if isinstance(job, PushRecheck):
            raise RealtimeLookupInvalidated
        return await lookup()

    service = ready.service
    context = ready.lookup_context(job.peer_id)

    def current():
        return (context is not None and ready.service is service
                and ready.lookup_context(job.peer_id) is context and slots.matches(account, item))

    def use_push(push):
        if admission is not None:
            admission.push = push.for_transfer()
        del ready.fresh[key]
        return push.entity, push.message

    if not current():
        raise RealtimeLookupInvalidated
    receipt = ready.receipts.pop(key, None)
    if isinstance(job, PushRecheck):
        return await _read_recheck(client, job, ready, slots, account, admission, current)
    if receipt is not None and not receipt.committed.is_set():
        receipt = None  # This account has not independently committed its observation.
    push = ready.current_push(key)
    if push is not None:
        return use_push(push)

    claim = admission.claim if isinstance(admission, ClaimedPushAdmission) else None
    if (claim is not None and claim.token and claim.account == account and claim.key == key
            and admission.ready is ready and getattr(service, "account_id", None) == account
            and getattr(service, "client", None) is client
            and getattr(getattr(service, "history", None), "path", None) == claim.path
            and (aged := ready.retained_push(key)) is not None):
        def eligible():
            return current() and slots.file_tasks.permits(key)

        try:
            allowed = await asyncio.wait_for(read_ledger(
                DownloadHistory.retained_realtime_claim, claim.path, account, *key, claim.token,
            ), _QUEUED_PROOF_TIMEOUT)
        except (OSError, sqlite3.Error, asyncio.TimeoutError):
            # A wait can race even a failed proof. Keep the hint for a
            # fresh claim instead of converting uncertainty into a miss.
            if _getfile_delay(client) and ready.retained_push(key) is aged:
                raise RealtimeLookupInvalidated from None
            allowed = False  # No wait: preserve the normal lookup fallback.
        if not eligible() or allowed is None or not ready.retained_binding(aged):
            raise RealtimeLookupInvalidated
        if allowed and ready.retained_push(key) is aged:
            if _getfile_delay(client):
                # A wait can start after selection, including during SQLite
                # proof. Release this claim without consuming the receipt.
                raise RealtimeLookupInvalidated
            admission._retained_current = eligible
            admission.push = aged.for_transfer(retained=True)
            del ready.fresh[key]
            return aged.entity, admission.push.message
        push = ready.current_push(key)
        if push is not None:
            return use_push(push)

    arrived = ready.lookups[key] = asyncio.get_running_loop().create_future()
    request = asyncio.create_task(lookup())
    try:
        await asyncio.wait((request, arrived), return_when=asyncio.FIRST_COMPLETED)
        if not request.done() and current() and ready.current_push(key) is None:
            # The signal alone isn't a usable push (e.g. eviction).
            await request
    finally:
        del ready.lookups[key]
        cancelled_here = not request.done()
        if cancelled_here:
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)
        elif not request.cancelled():
            # The owner may itself have been cancelled as the RPC failed.
            request.exception()

    # Completed RPC errors win, including one raised during cancellation.
    result = None if cancelled_here and request.cancelled() else request.result()
    # Cancellation cleanup can yield to a reconnect. Do not consume a newer
    # generation's push, or penalize a deferred one for the old empty read.
    if not current():
        raise RealtimeLookupInvalidated
    push = ready.current_push(key)
    if result is not None and (push is None or getattr(result[1], "date", None) is not None):
        ready.fresh.pop(key, None)
        # Telethon can collapse inaccessible/deleted IDs to None. Never
        # infer a deletion from absence or retry an explicit invalid reply.
        if (result[1] is None and receipt is not None and not getattr(result[0], "noforwards", False)
                and claim is not None and claim.account == account
                and claim.key == key and admission.ready is ready and service.client is client
                and receipt.current(ready, job.peer_id, account, claim.path)):
            admission.empty_receipt = receipt
        return result  # A dated reread can reflect an edit newer than the push.
    if push is None:
        raise RealtimeLookupInvalidated
    return use_push(push)


@dataclass
class _RecoveryVolume:
    pending: deque = field(default_factory=deque)
    active: set = field(default_factory=set)
    workers: set[asyncio.Task] = field(default_factory=set)


class LocalPublicationRecovery:
    """Refresh the recovery snapshot independently of slow per-volume workers."""
    _WORKERS_PER_VOLUME = 2

    def __init__(self):
        self._next_check = 0.0
        self._task = None
        self._volumes: dict[object, _RecoveryVolume] = {}
        self._stopped = False

    def kick(self, history, log):
        now = time.monotonic()
        if (self._stopped or now < self._next_check
                or (self._task is not None and not self._task.done())):
            return
        self._next_check = now + 15
        self._task = asyncio.create_task(self._check(history, log))

    async def _check(self, history, log):
        try:
            rows = history.publication_intents()
        except (OSError, sqlite3.Error) as exc:
            log(f"[实时下载] 本地成品恢复暂未完成：{exc}")
            return

        if rows:
            await prime_disk_volume(history.path)
        in_flight = set()
        for state in self._volumes.values():
            state.pending.clear()
            in_flight.update(state.active)
        with disk_volume_view(history.path):
            for peer, mid, *fields in rows:
                intent = tuple(fields)
                entry = peer, mid, intent
                # A refreshed mount map can reclassify this path while the
                # previous recovery is still running. Do not start it twice.
                if entry in in_flight:
                    continue
                try:
                    volume = disk_volume_key(intent[1])
                except (ValueError, TypeError) as exc:
                    log(f"[实时下载] 本地成品 {peer}/{mid} 恢复暂未完成：{exc}")
                    continue
                state = self._volumes.setdefault(volume, _RecoveryVolume())
                state.pending.append(entry)
        for volume, state in tuple(self._volumes.items()):
            state.workers.difference_update(task for task in tuple(state.workers) if task.done())
            available = min(len(state.pending), self._WORKERS_PER_VOLUME - len(state.workers))
            for _ in range(available):
                state.workers.add(asyncio.create_task(self._recover_volume(history, state, log)))
            if not state.workers:
                del self._volumes[volume]

    async def _recover_volume(self, history, state, log):
        while not self._stopped and state.pending:
            entry = state.pending.popleft()
            peer, mid, intent = entry
            state.active.add(entry)
            try:
                verified = await _probe_recoverable(history, intent)
                if (not self._stopped and verified is not None
                        and history._commit_inactive_verified_intent(peer, mid, intent, verified)):
                    log(f"[实时下载] 已补记 {peer}/{mid} 的已落盘成品，无需重新下载。")
            except (OSError, sqlite3.Error, ValueError, TypeError, RuntimeError) as exc:
                # An unavailable volume or a transient item-specific failure
                # is not evidence to discard its intent, nor to skip others.
                log(f"[实时下载] 本地成品 {peer}/{mid} 恢复暂未完成：{exc}")
            finally:
                state.active.remove(entry)

    def stop(self):
        self._stopped = True
        if self._task is not None:
            self._task.cancel()
        for state in self._volumes.values():
            state.pending.clear()
            for task in state.workers:
                task.cancel()
        self._volumes.clear()


async def _probe_recoverable(history, intent, *, claimed=False):
    return await read_recovery_disk(history._probe_inactive_publication, intent, path=intent[1],
                                    dedupe=("inactive-intent", history.path, intent), claimed=claimed)


async def recover_claimed(history, account, peer, mid, *, token):
    intent = history.publication_intent(peer, mid)
    if intent is None:
        return None
    # This check holds a live download slot. Share only identical in-flight
    # verification, not the global sweep's admission quota.
    verified = await _probe_recoverable(history, intent, claimed=True)
    if verified is not None and history._commit_inactive_verified_intent(
        peer, mid, intent, verified, claim=(account, token),
    ):
        return verified
    return None


async def supervise(*, account_id, slots, ready, get_client, active, finished,
                    path, log, generation=lambda: None, draining=lambda: False,
                    recovery_allowed=lambda: True):
    # This interval checks only local lifecycle/config; no Telegram polling.
    from tgdl.realtime import RealtimeMonitor

    service = history = client = previous_generation = recovery = None

    async def stop_recovery():
        nonlocal recovery
        if recovery is not None:
            if not recovery.done():
                recovery.cancel()
            await asyncio.gather(recovery, return_exceptions=True)
            recovery = None

    async def close():
        nonlocal service, history
        await stop_recovery()
        ready.service = None
        ready.fresh.clear()
        ready.recent.clear()
        ready.receipts.clear()
        ready.rechecks.clear()
        ready.recheck_reservation = None
        try:
            if service is not None:
                await service.close()
        finally:
            service = None
            if history is not None:
                history.close()
                history = None

    try:
        while not finished():
            try:
                current_generation = generation()
                current_client = get_client()
                rows = slots.streams(account_id) if active() else ()
                keep_draining = not active() and draining()
                if (service is not None and ((not rows and not keep_draining) or current_client is not client
                                             or current_generation is not previous_generation)):
                    await close()
                if recovery is not None and (
                    recovery.done() or not rows or not recovery_allowed()
                ):
                    await stop_recovery()
                if service is not None and keep_draining:
                    service.drain()
                if rows and current_client is not None:
                    if service is None:
                        history = DownloadHistory(path, busy_timeout_ms=25)
                        client, previous_generation = current_client, current_generation

                        def current(item, owner_generation=current_generation, owner_client=client):
                            return ((active() or draining()) and generation() is owner_generation and
                                    get_client() is owner_client and slots.matches(account_id, item))

                        def terminal(failure, owner_generation=current_generation, owner_client=client):
                            nonlocal recovery
                            owner_service = service

                            def owns_recovery():
                                return (not finished() and active() and recovery_allowed()
                                        and service is owner_service and generation() is owner_generation
                                        and get_client() is owner_client and bool(slots.streams(account_id)))

                            def rehook():
                                if owns_recovery():
                                    owner_service.update(slots.streams(account_id))

                            if recovery is not None and recovery.done():
                                if not recovery.cancelled():
                                    recovery.exception()
                                recovery = None
                            begin = getattr(owner_client, "begin_monitor_recovery", None)
                            if begin is not None and recovery is None:
                                recovery = begin(failure, owns_recovery, log, rehook)
                            return recovery is not None

                        service = RealtimeMonitor(client, history, account_id, log=log,
                                                  is_current=current, on_queued=ready.queued.set,
                                                  on_push=ready.push, accepting=active,
                                                  on_terminal_disconnect=terminal,
                                                  write_guard=slots.realtime_write_guard)
                        ready.service = service
                    service.update(rows)  # idempotent; also detects manual reconnect of this client
                await asyncio.sleep(0.2)
            except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
                await close()
                log(f"[实时监控] 监听暂不可用：{type(exc).__name__}；5 秒后重试")
                await asyncio.sleep(5)
    finally:
        await close()
