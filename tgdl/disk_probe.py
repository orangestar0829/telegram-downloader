"""Isolate cancelable, read-only filesystem checks from the download loop."""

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


async def read_disk(read, *args, path=None, dedupe=None):
    """Share duplicate probes, bound stuck reads per volume, and discard canceled results."""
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
