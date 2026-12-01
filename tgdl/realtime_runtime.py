"""Bind push ingestion to the existing GUI account/monitor lifecycle."""
from __future__ import annotations

import asyncio
import os
import sqlite3
import time
import uuid
from weakref import WeakValueDictionary
from pathlib import Path
from dataclasses import dataclass

from tgdl.disk_probe import read_disk
from tgdl.history import DownloadHistory, PendingMedia


@dataclass(frozen=True)
class FreshPush:
    item: dict
    job: PendingMedia
    message: object
    entity: object
    generation: int
    received: float
    durable: asyncio.Event
    service: object | None = None


class RealtimeDispatch:
    """Loop-local readiness and wake-up signal, not a copy of readiness.

    A reconnect, permission failure or mode edit must gate the very next claim,
    even before the supervisor next checks its local configuration snapshot.
    """
    def __init__(self):
        self.service = None
        self.queued = asyncio.Event()
        self.fresh: dict[tuple[int, int], FreshPush] = {}
        self.recent: dict[tuple[int, int], float] = {}

    def push(self, item, job, message, entity, generation, durable):
        key = job.peer_id, job.message_id
        now = time.monotonic()
        if now - self.recent.get(key, -float("inf")) <= 30:
            return
        self.recent.pop(key, None)
        self.recent[key] = now
        while len(self.recent) > 256:
            self.recent.pop(next(iter(self.recent)))
        self.fresh[key] = FreshPush(item.copy(), job, message, entity, generation, now, durable, self.service)
        while len(self.fresh) > 64:
            self.fresh.pop(next(iter(self.fresh)))
        self.queued.set()

    def valid(self, push):
        return (self.service is not None and self.service is push.service
                and self.service.valid_push(push.job.peer_id, push.generation, push.entity))

    def candidates(self):
        now = time.monotonic()
        for key, push in tuple(self.fresh.items()):
            if now - push.received > 30 or not self.valid(push):
                self.fresh.pop(key, None)
        return sorted(self.fresh.values(), key=lambda p: (p.job.kind != "photo", p.received))

    def __contains__(self, peer):
        return self.service is not None and peer in self.service.ready_peers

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


def _publication_lock(path, peer, mid):
    # All account runtimes share one loop; other messages never share this lock.
    key = id(asyncio.get_running_loop()), os.path.normcase(os.path.abspath(path)), peer, mid
    lock = _PUBLICATION_LOCKS.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _PUBLICATION_LOCKS[key] = lock
    return lock


async def transfer_push(push, *, ready, slots, client, account, path, root, flow,
                        on_saved, on_progress, log):
    """Use the shared transport, validation and timeouts, deferring publication."""
    from telethon.errors import (
        FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError,
        FloodWaitError, FloodPremiumWaitError,
    )

    from tgdl.downloader import (
        DownloadLeaseLost, DownloadStats, _download_with_retry, _media_variant,
        _publish_noclobber, download_target, peer_download_folder,
    )

    job = push.job
    kind_dir = "photos" if job.kind == "photo" else "videos"

    async def publish(source, size, suffix):
        await asyncio.wait_for(push.durable.wait(), 20)
        if not slots.matches(account, push.item):
            raise DownloadLeaseLost("Real-time subscription changed")
        def find_bound_folder():
            return peer_download_folder(root, job.title, push.entity, account_id=account,
                                        create=False, bound_only=True)

        folder = await read_disk(find_bound_folder, path=root)
        if folder is None:
            # A new folder's index assignment is independent of publishing
            # the staged media. If canceled, it cannot publish any bytes.
            folder = await asyncio.to_thread(
                peer_download_folder, root, job.title, push.entity, account_id=account,
            )
        folder /= kind_dir
        if not await read_disk(folder.is_dir, path=folder):
            # This setup may leave an empty folder on cancellation but does
            # not own the staged media or write download history.
            await asyncio.to_thread(folder.mkdir, parents=True, exist_ok=True)
        ledger = DownloadHistory(path, busy_timeout_ms=1000)
        try:
            source = source.absolute()
            identity = await read_disk(ledger.publication_source_identity, source, size)
            # Serialize only same-message finalization, not Telegram transfers.
            # Otherwise a losing attempt could replace a valid in-flight intent
            # and then be canceled before either staged file becomes visible.
            async with _publication_lock(path, job.peer_id, job.message_id):
                token = uuid.uuid4().hex
                pending = None
                while True:
                    snapshot = ledger.realtime_publication_state(job.peer_id, job.message_id)
                    intent, completed = snapshot
                    recovered = (await read_disk(ledger._verify_local_intent, intent, path=intent[1],
                                                 dedupe=("intent", intent))
                                 if intent is not None and intent[0] != token else None)
                    existing = (await read_disk(ledger._completed_path, completed[0], size)
                                if completed is not None and recovered is None else None)
                    candidate = None
                    if pending is None and recovered is None and existing is None:
                        candidate = await read_disk(_free_path, folder, job.base, suffix)
                    if not slots.matches(account, push.item):
                        raise DownloadLeaseLost("Real-time subscription changed")

                    def write():
                        if not slots.matches(account, push.item):
                            return "finished", None
                        return ledger.finish_realtime_publication_step(
                            job, account, str(push.item.get("realtime_epoch") or ""), kind_dir,
                            token, source, identity, snapshot, pending_path=pending,
                            candidate=candidate, recovered=recovered, existing=existing,
                            publish=_publish_noclobber,
                        )

                    task = asyncio.create_task(asyncio.to_thread(write))
                    try:
                        phase, result = await asyncio.shield(task)
                    except asyncio.CancelledError:
                        # Once a fenced write starts, don't remove its source cache.
                        await asyncio.gather(task, return_exceptions=True)
                        raise
                    if phase == "finished":
                        if result is None:
                            raise DownloadLeaseLost("Real-time subscription changed")
                        return result
                    if phase == "prepared":
                        pending = candidate
        finally:
            ledger.close()

    first_byte = None

    def saved(detail):
        elapsed = time.monotonic() - push.received
        first = f"｜推送至首字节 {first_byte:.2f}秒" if first_byte is not None else ""
        on_saved(f"[实时下载] [{job.title}] {detail}{first}｜推送至成品 {elapsed:.2f}秒")

    def progress(key, label, done, total, state):
        nonlocal first_byte
        if done and first_byte is None:
            first_byte = time.monotonic() - push.received
        on_progress(key, label, done, total, state)

    try:
        if not ready.valid(push):
            return
        started = time.time()
        expected_size, _ = _media_variant(download_target(push.message))
        try:
            eligible, saved_path = await read_disk(
                DownloadHistory.realtime_push_status, path, account, job.peer_id, job.message_id,
            )
            if eligible and saved_path:
                eligible = not await read_disk(DownloadHistory._completed_path, saved_path, expected_size)
        except (OSError, sqlite3.Error):
            # Don't start network work if the persisted cooldown cannot be read.
            return
        if not eligible or not ready.valid(push):
            return
        stats = DownloadStats()
        await _download_with_retry(
            client, push.message, Path(root) / kind_dir, job.base, stats,
            skip_existing=False, retries=0, peer_id=job.peer_id, monitor_flow=flow,
            on_saved=saved, on_progress=progress, realtime_publish=publish, realtime_account=account,
        )
        if stats.media_timeout:
            await finish_push_timeout(push, slots, client, account, path, started, log)
        elif stats.failed:
            await record_push_backoff(path, account, job, 60)
    except (FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError):
        # Durable queue owns the retry; it refreshes the message/file reference.
        ready.queued.set()
    except (FloodWaitError, FloodPremiumWaitError) as exc:
        await record_push_backoff(path, account, job, max(60, int(exc.seconds)))
        log(f"[账号限流] {job.peer_id}/{job.message_id}；等待 {exc.seconds} 秒")
    except DownloadLeaseLost:
        return


async def finish_push_timeout(push, slots, client, account, path, started, log):
    """Use the durable retry rules only after a speculative transfer stalls."""
    from telethon.errors import FloodPremiumWaitError, FloodWaitError
    from tgdl.downloader import recheck_missing_media

    job = push.job
    key = job.peer_id, job.message_id
    try:
        await asyncio.wait_for(push.durable.wait(), 20)
    except TimeoutError:
        return  # No confirmed queue entry to retry.
    if not slots.matches(account, push.item):
        return

    def write():
        ledger = DownloadHistory(path, busy_timeout_ms=1000)
        try:
            return ledger.record_realtime_failure(
                account, *key, epoch=str(push.item.get("realtime_epoch") or ""),
                started=started, missing=missing, cooldown=wait,
            )
        finally:
            ledger.close()

    missing = False
    wait = 0
    try:
        missing = await recheck_missing_media(client, push.entity, job.message_id, log=log)
    except (FloodWaitError, FloodPremiumWaitError) as exc:
        wait = max(60, int(exc.seconds))
        log(f"[账号限流] {job.peer_id}/{job.message_id}；等待 {wait} 秒")
    finally:
        if slots.matches(account, push.item):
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
                    log(f"[下载超时] {job.title}/{job.message_id}｜第{retry.rounds}轮｜{retry.text()}")


async def record_push_backoff(path, account, job, cooldown):
    def write():
        ledger = DownloadHistory(path, busy_timeout_ms=1000)
        try:
            ledger.defer_realtime_push(account, job.peer_id, job.message_id, cooldown)
        finally:
            ledger.close()
    await asyncio.to_thread(write)


def start_fresh(ready, slots, account, workers, active):
    """Reserve an existing base lane first, then a configured realtime-only lane."""
    if not isinstance(ready, RealtimeDispatch):
        return None
    waiting = ready.candidates()
    for extra in (False, True):
        for push in waiting:
            key = push.job.peer_id, push.job.message_id
            if key in active:
                continue
            slot = slots.acquire(account, workers, key[0], file_key=key,
                                 realtime_item=push.item, extra=extra)
            if slot is not None:
                ready.fresh.pop(key, None)
                return key, slot, push
    return None


class LocalPublicationRecovery:
    """A single background sweep per dispatch loop, never on its critical path."""
    def __init__(self):
        self._next_check = 0.0
        self._task = None

    def kick(self, history, log):
        now = time.monotonic()
        if now < self._next_check or (self._task is not None and not self._task.done()):
            return
        self._next_check = now + 15
        self._task = asyncio.create_task(self._check(history, log))

    @staticmethod
    async def _check(history, log):
        recovered = 0
        try:
            for peer, mid, *fields in history.publication_intents():
                intent = tuple(fields)
                verified = await read_disk(history._verify_local_intent, intent, path=intent[1],
                                           dedupe=("intent", intent))
                if verified is not None and history._commit_verified_intent(peer, mid, intent, verified):
                    recovered += 1
        except (OSError, sqlite3.Error) as exc:
            log(f"[实时下载] 本地成品恢复暂未完成：{exc}")
        if recovered:
            log(f"[实时下载] 已补记 {recovered} 个已落盘成品，无需重新下载。")

    def stop(self):
        if self._task is not None:
            self._task.cancel()


async def recover_claimed(history, account, peer, mid, *, token):
    intent = history.publication_intent(peer, mid)
    if intent is None:
        return None
    verified = await read_disk(history._verify_local_intent, intent, path=intent[1],
                                           dedupe=("intent", intent))
    if verified is not None and history._commit_verified_intent(
        peer, mid, intent, verified, claim=(account, token),
    ):
        return verified
    return None


async def supervise(*, account_id, slots, ready, get_client, active, finished,
                    path, log, generation=lambda: None, draining=lambda: False):
    # This interval checks only local lifecycle/config; no Telegram polling.
    from tgdl.realtime import RealtimeMonitor

    service = history = client = previous_generation = None

    async def close():
        nonlocal service, history
        ready.service = None
        ready.fresh.clear()
        ready.recent.clear()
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
                if service is not None and keep_draining:
                    service.drain()
                if rows and current_client is not None:
                    if service is None:
                        history = DownloadHistory(path, busy_timeout_ms=25)
                        client, previous_generation = current_client, current_generation

                        def current(item, owner_generation=current_generation, owner_client=client):
                            return ((active() or draining()) and generation() is owner_generation and
                                    get_client() is owner_client and slots.matches(account_id, item))

                        service = RealtimeMonitor(client, history, account_id, log=log,
                                                  is_current=current, on_queued=ready.queued.set,
                                                  on_push=ready.push, accepting=active,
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
