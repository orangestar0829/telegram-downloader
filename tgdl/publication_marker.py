"""Best-effort removal of released, single-use publication markers."""

import heapq
import itertools
import logging
from threading import Condition, Thread
from time import monotonic

_LOG = logging.getLogger(__name__)
# A short Windows reader can deny delete sharing even after our owner closes.
# Other permission errors aren't fixed by retrying; neither are permanent locks.
_SHARING_ERRORS = (32, 33)  # ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION
_RETRY_DELAYS = (0.05, 0.15, 0.4, 1.0, 2.0, 4.0)


def marker_identity(stat):
    return (stat.st_dev, stat.st_ino) if stat.st_ino else None


def _remove_released_marker(path, identity):
    try:
        # Tokens are single-use and exclusive-create guards against accidental
        # reuse while a marker exists. Check identity on *every* attempt, not
        # only before the first unlink or before scheduling a later retry.
        if identity is not None and marker_identity(path.lstat()) == identity:
            path.unlink()
    except FileNotFoundError:
        pass


class _MarkerCleanup:
    def __init__(self, *, capacity=64, workers=2):
        self._capacity = capacity
        self._pending = []
        self._order = itertools.count()
        self._ready = Condition()
        self._worker_count = workers
        self._started = 0
        self._overflow = False

    def _queue_locked(self, path, identity, attempt, delay):
        heapq.heappush(self._pending, (monotonic() + delay, next(self._order), path, identity, attempt))
        self._ready.notify()

    def submit(self, path, identity):
        if identity is None:
            return
        with self._ready:
            if len(self._pending) < self._capacity:
                self._queue_locked(path, identity, 0, 0)
            else:
                self._overflow = True
            while self._started < self._worker_count:
                try:
                    Thread(target=self._drain, name="tgdl-marker-cleanup", daemon=True).start()
                except RuntimeError:
                    # Never replace the publication result with a housekeeping
                    # failure. A later submission can try to start workers again.
                    break
                self._started += 1

    def _next(self):
        with self._ready:
            while True:
                if self._pending:
                    delay = self._pending[0][0] - monotonic()
                    if delay <= 0:
                        return heapq.heappop(self._pending)[2:]
                else:
                    delay = None
                # New arrivals wake a worker immediately, including if every
                # existing marker is backing off. No worker sleeps on one file.
                self._ready.wait(delay)

    def _drain(self):
        while True:
            path, identity, attempt = self._next()
            try:
                _remove_released_marker(path, identity)
            except OSError as exc:
                if getattr(exc, "winerror", None) in _SHARING_ERRORS and attempt < len(_RETRY_DELAYS):
                    with self._ready:
                        # Move this already-admitted entry back to the heap.
                        # Pending plus running cannot exceed capacity + workers.
                        self._queue_locked(path, identity, attempt + 1, _RETRY_DELAYS[attempt])
                else:
                    _LOG.warning("Could not clean up the publication owner marker", exc_info=True)
            with self._ready:
                overflow, self._overflow = self._overflow, False
            if overflow:
                _LOG.warning("Publication marker cleanup is full; some unlocked markers were left behind")


defer_marker_removal = _MarkerCleanup().submit
