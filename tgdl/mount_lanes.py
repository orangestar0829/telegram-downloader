"""Cached Windows mount-manager hints for scheduling, never for filesystem safety."""
from __future__ import annotations

import asyncio
import ntpath
import os
import time
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import PureWindowsPath
from threading import Lock, Thread

from tgdl.windows_volume import windows_volume_aliases


def _normal(path):
    value = ntpath.normcase(ntpath.normpath(str(path)))
    if value.startswith(("\\\\?\\unc\\", "\\\\.\\unc\\")):
        return "\\\\" + value[8:]
    if value.startswith(("\\\\?\\", "\\\\.\\")) and value[5:6] == ":":
        return value[4:]
    if value.startswith("\\\\.\\volume{"):
        return "\\\\?\\" + value[4:]
    return value


class MountLaneCache:
    """One process-wide daemon, stale-while-refresh; never one lookup per path."""

    def __init__(self, enumerate_aliases, *, refresh_seconds=30., cold_wait=.15):
        self._enumerate = enumerate_aliases
        self._interval = refresh_seconds
        self._cold_wait = cold_wait
        self._aliases = None
        self._due = 0.
        self._running = False
        self._cold_until = 0.
        self._lock = Lock()

    def _finish(self, aliases, unavailable=()):
        with self._lock:
            if aliases is not None:
                # Preserve only aliases of a GUID still enumerated but temporarily
                # unreadable. Confirmed removals vanish; fresh assignments win.
                if unavailable:
                    for root, guid in (self._aliases or {}).items():
                        if guid in unavailable:
                            aliases.setdefault(root, guid)
                self._aliases = aliases
            elif self._aliases is None:
                self._aliases = {}  # Cold failure: fall back; do not wait again.
            self._running = False
            self._cold_until = 0.
            self._due = time.monotonic() + (self._interval if aliases is not None and not unavailable else 5.)

    def _refresh(self):
        aliases, unavailable = None, set()
        try:
            found = {}
            for root, guid in self._enumerate():
                key = str(guid).lower().rstrip("\\")
                if root is None:
                    unavailable.add(key)
                else:
                    found[_normal(root).rstrip("\\")] = key
            aliases = found
        except OSError:
            pass  # Retain the last good map if mount-manager enumeration fails.
        finally:
            self._finish(aliases, unavailable)

    def snapshot(self, *, refresh=True):
        now = time.monotonic()
        with self._lock:
            start = refresh and not self._running and now >= self._due
            if start:
                self._running = True
                if self._aliases is None:
                    self._cold_until = now + self._cold_wait
            aliases = self._aliases
        if start:
            try:
                Thread(target=self._refresh, name="tgdl-mount-map", daemon=True).start()
            except RuntimeError:
                self._finish(None)
        return aliases or {}

    async def prime(self):
        self.snapshot()
        # A single process-wide cold deadline. No executor waiter or future
        # callback is retained if the native provider never comes back.
        while self._cold_until > (now := time.monotonic()):
            await asyncio.sleep(min(.01, self._cold_until - now))


_cache = MountLaneCache(windows_volume_aliases)
_view = ContextVar("tgdl_mount_lane_view", default=None)


def _local_drive(drive):
    return len(drive) == 2 and drive[1] == ":"


def is_local(path):
    if not isinstance(path, PureWindowsPath):
        if os.name != "nt" or not isinstance(path, (str, os.PathLike)):
            return False
        path = PureWindowsPath(path)
    drive = path.drive
    if drive.startswith(("\\\\?\\", "\\\\.\\")):
        drive = drive[4:]
    return bool(path.root and _local_drive(drive))


@contextmanager
def disk_volume_view(path):
    """Use one immutable map for a whole admission decision across aliases."""
    token = _view.set(_cache.snapshot(refresh=is_local(path)))
    try:
        yield
    finally:
        _view.reset(token)


def lane_key(path: PureWindowsPath):
    """Longest registered local mount path; no per-path stat/resolve/Win32 I/O."""
    name = _normal(path)
    drive, tail = ntpath.splitdrive(name)
    if _local_drive(drive) and tail.startswith("\\"):
        aliases = _view.get()
        if aliases is None:
            aliases = _cache.snapshot()
        candidate = name.rstrip("\\")
        while candidate:
            if candidate in aliases:
                return aliases[candidate]
            candidate = candidate.rpartition("\\")[0]
    return drive  # Unregistered drives, UNC shares and direct GUID/device paths.
