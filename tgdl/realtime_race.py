"""Best-effort, process-local wakeup; SQLite remains the publication authority."""
from __future__ import annotations

import asyncio
import threading
from contextlib import contextmanager


class RealtimeSiblingSaved(Exception):
    """Another account durably saved the same realtime file."""


class RealtimeRaces:
    def __init__(self):
        self._lock = threading.Lock()
        self._entries = {}

    def entry(self, key, account):
        # Register before admission: a commit either wakes this attempt or is
        # already visible to its normal ledger check. No completed-key cache.
        entry = _Entry(self, key, account)
        with self._lock:
            self._entries.setdefault(key, set()).add(entry)
        return entry

    def _committed(self, winner):
        with self._lock:
            group = self._entries.get(winner.key, ())
            if winner not in group:
                return
            siblings = [entry for entry in group if entry.account != winner.account]
        for sibling in siblings:
            try:
                sibling.loop.call_soon_threadsafe(sibling.peer_saved)
            except RuntimeError:
                pass  # Sibling event loop already shut down.

    def _remove(self, entry):
        with self._lock:
            group = self._entries.get(entry.key)
            if group is not None:
                group.discard(entry)
                if not group:
                    del self._entries[entry.key]


class _Entry:
    def __init__(self, registry, key, account):
        self.registry, self.key, self.account = registry, key, account
        self.loop = asyncio.get_running_loop()
        self.task = None
        self.lost = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        self.registry._remove(self)

    def committed(self):
        self.registry._committed(self)

    def peer_saved(self):
        # All phase/cancel decisions run on the loser's owning loop. A wake
        # posted during transport may arrive after publication has begun.
        if not self.lost:
            self.lost = True
            if self.task is not None and not getattr(self.task, "cancelling", lambda: 0)():
                self.task.cancel(self)

    @contextmanager
    def transport(self):
        if self.lost:
            raise RealtimeSiblingSaved
        task = self.task = asyncio.current_task()
        try:
            yield
        except asyncio.CancelledError as exc:
            # Never convert a user stop or shutdown to a successful dedup.
            if exc.args != (self,) or getattr(task, "cancelling", lambda: 1)() > 1:
                raise
            if hasattr(task, "uncancel"):
                task.uncancel()
            raise RealtimeSiblingSaved from None
        finally:
            self.task = None
