"""Bound filesystem probes and independent directory setup off the download loop."""

from __future__ import annotations

import asyncio
from concurrent.futures import Future
from pathlib import PurePath
from threading import Lock, Thread

_LOCK = Lock()
_ACTIVE = {}
_PER_VOLUME = 2
_TOTAL = 16


def _volume(path):
    path = path if isinstance(path, PurePath) else PurePath(path)
    if path.drive:
        return path.drive.casefold()  # Includes UNC shares.
    parts = path.parts
    # Use lexical mount roots rather than probing the possibly stalled drive.
    if parts[:2] == ("/", "mnt"):
        return parts[:3]
    if parts[:2] == ("/", "media"):
        return parts[:4]
    if parts[:3] == ("/", "run", "media"):
        return parts[:5]
    return path.anchor


def _probe(key, future, read, args):
    try:
        value, error = read(*args), None
    except BaseException as exc:
        value, error = None, exc
    with _LOCK:
        _ACTIVE.pop(key, None)
    if error is None:
        future.set_result(value)
    else:
        future.set_exception(error)


def _observe_result(future):
    if not future.cancelled():
        future.exception()


async def _run_disk(read, *args, path=None, dedupe=None):
    volume = _volume(args[0] if path is None else path)
    key = (volume, read, args) if dedupe is None else (volume, dedupe)
    while True:
        with _LOCK:
            if future := _ACTIVE.get(key):
                break
            if (
                len(_ACTIVE) < _TOTAL
                and sum(k[0] == volume for k in _ACTIVE) < _PER_VOLUME
            ):
                future = Future()
                _ACTIVE[key] = future
                try:
                    Thread(
                        target=_probe,
                        args=(key, future, read, args),
                        name="tgdl-disk-probe",
                        daemon=True,
                    ).start()
                except BaseException:
                    del _ACTIVE[key]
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


async def setup_disk_folder(setup, *, root, key):
    """A canceled waiter may leave an empty folder/binding, never media or download history."""
    return await _run_disk(setup, path=root, dedupe=("folder-setup", root, key))


async def ensure_directory(path):
    await setup_disk_folder(lambda: path.mkdir(parents=True, exist_ok=True), root=path, key="mkdir")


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
