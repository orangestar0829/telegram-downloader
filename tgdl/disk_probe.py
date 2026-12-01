"""Bound filesystem probes and independent directory setup off the download loop."""

from __future__ import annotations

import asyncio
from concurrent.futures import Future
from functools import partial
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


async def finish_file_write(write, *args, on_cancel=None, on_result=None, **kwargs):
    """Drain an issued working-file mutation before its ownership context can unwind.

    An executor Future (unlike a helper Task) isn't canceled by loop shutdown.
    Repeated cancellation may notify the worker once, but never releases its
    staging directory early. Final bookkeeping runs on the event loop.
    """
    pending = asyncio.get_running_loop().run_in_executor(None, partial(write, *args, **kwargs))
    interrupted = None
    try:
        while not pending.done():
            try:
                await asyncio.shield(pending)
            except asyncio.CancelledError as exc:
                if interrupted is None:
                    interrupted = exc
                    if on_cancel:
                        on_cancel()
        result = pending.result()
        return on_result(result) if on_result else result
    finally:
        if interrupted is not None:
            raise interrupted
