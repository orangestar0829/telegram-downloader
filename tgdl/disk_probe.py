"""Bound filesystem probes and independent directory setup off the download loop."""

from __future__ import annotations

import asyncio
from concurrent.futures import Future
from pathlib import PurePath
from threading import Lock, Thread

from tgdl import mount_lanes
from tgdl.mount_lanes import disk_volume_view

_LOCK = Lock()
# Keep the original process-wide worker cap. Each class can borrow unused
# common capacity, but never the seats reserved for another class. Sweeping
# old publications must not consume the last seat for a real download claim.
_MEDIA, _RECOVERY, _OWNER, _LEDGER = ({}, 2), ({}, 2), ({}, 2), ({}, 2)
# A slow configured cache must not take both target seats, even when a
# Windows folder mount and the cache have the same lexical drive key.
_SSD = {}, 1
_CLAIM_RECOVERY = {}, 1
_PROGRESS = {}, 0
_POOLS = (_MEDIA, _SSD, _RECOVERY, _OWNER, _LEDGER, _CLAIM_RECOVERY, _PROGRESS)
_PER_VOLUME = 2
_TOTAL = 16


def _volume(path):
    path = path if isinstance(path, PurePath) else PurePath(path)
    if path.drive:
        return mount_lanes.lane_key(path)
    parts = path.parts
    # Use lexical mount roots rather than probing the possibly stalled drive.
    if parts[:2] == ("/", "mnt"):
        return parts[:3]
    if parts[:2] == ("/", "media"):
        return parts[:4]
    if parts[:3] == ("/", "run", "media"):
        return parts[:5]
    return path.anchor


async def prime_disk_volume(path):
    """Give a cold Windows mount map a bounded head start; no target-path I/O."""
    if mount_lanes.is_local(path):
        await mount_lanes._cache.prime()


def _probe(pool, key, future, read, args):
    try:
        value, error = read(*args), None
    except BaseException as exc:
        value, error = None, exc
    with _LOCK:
        pool.pop(key, None)
    if error is None:
        future.set_result(value)
    else:
        future.set_exception(error)


def _observe_result(future):
    if not future.cancelled():
        future.exception()


def _pending(group, key, volume):
    # Prefer the exact spelling even if the mount map just changed. Callers
    # may also supply the same operation identity through two aliases.
    return group.get(key) or next((future for k, future in group.items()
                                    if k[1:] == key[1:] and _volume(k[0]) == volume), None)


async def _run_disk(read, *args, path=None, dedupe=None, pool=_MEDIA, share=None, cap=None):
    path = args[0] if path is None else path
    await prime_disk_volume(path)
    # The operation's identity cannot change when a snapshot refreshes while
    # it is in flight. A restarted/cancelled waiter must join that same read.
    key = (path, read, args) if dedupe is None else (path, dedupe)
    active, reserve = pool
    while True:
        with disk_volume_view(path), _LOCK:
            volume = _volume(path)
            future = _pending(active, key, volume)
            if future is None and share is not None:
                future = _pending(share[0], key, volume)
            if future is not None:
                break
            capacity = (len(active) < reserve
                        or sum(max(len(group), seats) for group, seats in _POOLS) < _TOTAL)
            # Reclassify bounded active paths too: a stalled read admitted on
            # the cold fallback still occupies a seat on its discovered GUID.
            if (capacity and (cap is None or len(active) < cap)
                    and sum(_volume(k[0]) == volume for k in active) < _PER_VOLUME):
                future = Future()
                active[key] = future
                try:
                    Thread(
                        target=_probe,
                        args=(active, key, future, read, args),
                        name="tgdl-disk-probe",
                        daemon=True,
                    ).start()
                except BaseException:
                    del active[key]
                    raise
                break
        await asyncio.sleep(0.05)
    wrapped = asyncio.wrap_future(future)
    try:
        # One waiter's cancellation must not cancel another waiter's probe.
        return await asyncio.shield(wrapped)
    except asyncio.CancelledError:
        wrapped.add_done_callback(_observe_result)
        raise


async def read_disk(read, *args, path=None, dedupe=None):
    """Share duplicate read-only probes and discard canceled results."""
    return await _run_disk(read, *args, path=path, dedupe=dedupe)


async def read_ssd(read, *args, path=None, dedupe=None):
    """Probe a configured SSD cache without borrowing the seats reserved for destinations."""
    return await _run_disk(read, *args, path=path, dedupe=dedupe, pool=_SSD)


async def read_recovery_disk(read, *args, path, dedupe, claimed=False):
    """Share the same intent probe, but reserve capacity for foreground claims."""
    pool, share = (_CLAIM_RECOVERY, _RECOVERY) if claimed else (_RECOVERY, _CLAIM_RECOVERY)
    return await _run_disk(read, *args, path=path, dedupe=dedupe, pool=pool, share=share)


async def read_owner_marker(read, *, path, dedupe):
    """Foreground ownership checks use neither media nor recovery seats."""
    return await _run_disk(read, path=path, dedupe=dedupe, pool=_OWNER)


async def read_ledger(read, *args):
    """Only short local SQLite metadata reads, never media or marker probes."""
    return await _run_disk(read, *args, pool=_LEDGER)


async def ledger_step(offload, operation, *args, **kwargs):
    """A manual request shares the GUI loop: drain its SQLite call even on cancel."""
    if offload:
        return await finish_file_write(operation, *args, **kwargs)
    return operation(*args, **kwargs)


async def read_tdln_progress(read, *args, path, dedupe):
    """Best effort only; at most two slow reads and no reserved media seats."""
    return await _run_disk(read, *args, path=path, dedupe=dedupe, pool=_PROGRESS, cap=2)


async def setup_disk_folder(setup, *, root, key, ssd=False):
    """A canceled waiter may leave an empty folder/binding, never media or download history."""
    return await (read_ssd if ssd else read_disk)(setup, path=root, dedupe=("folder-setup", root, key))


async def ensure_directory(path, *, ssd=False):
    await setup_disk_folder(lambda: path.mkdir(parents=True, exist_ok=True), root=path, key="mkdir", ssd=ssd)


class _WriteWaiter(asyncio.Future):
    """Fence a queued worker synchronously when Task.cancel() cancels its waiter."""

    def __init__(self, admission):
        super().__init__()
        self.admission = admission

    def cancel(self, msg=None):
        if not self.done() and self.admission is not None:
            self.admission.cancel()
        return super().cancel(msg)

    def wake(self, _pending):
        if not self.done():
            self.set_result(None)


async def finish_file_write(write, *args, on_cancel=None, on_result=None, must_run=False, executor=None, **kwargs):
    """Cancel queued media work; drain an active mutation before releasing its stage.

    Set must_run only for cleanup of resources already owned. Such operations
    must finish even if cancellation arrives while they are still queued.
    """
    # run_in_executor exposes an asyncio Future: cancel() on that wrapper
    # doesn't tell us whether the underlying worker already started. Arbitrate
    # worker admission against cancellation using a concurrent Future instead.
    admission = Future()

    def run():
        if admission.set_running_or_notify_cancel():
            return write(*args, **kwargs)

    pending = asyncio.get_running_loop().run_in_executor(executor, run)
    waiter = _WriteWaiter(None if must_run else admission)
    pending.add_done_callback(waiter.wake)
    interrupted = None
    try:
        while not pending.done():
            try:
                if interrupted is None:
                    await waiter
                else:
                    await asyncio.shield(pending)
            except asyncio.CancelledError as exc:
                if interrupted is None:
                    interrupted = exc
                    skipped = admission.cancelled()
                    if skipped:
                        pending.cancel()  # The gate guarantees run() cannot touch the stage.
                    if on_cancel:
                        on_cancel()
                    if skipped:
                        raise
        result = pending.result()
        return on_result(result) if on_result else result
    finally:
        if interrupted is not None:
            raise interrupted
