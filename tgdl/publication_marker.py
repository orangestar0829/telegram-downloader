"""Best-effort removal of released, single-use publication markers."""

import logging
from queue import Full, Queue
from threading import Event, Lock, Thread

_LOG = logging.getLogger(__name__)


def marker_identity(stat):
    return (stat.st_dev, stat.st_ino) if stat.st_ino else None


def _remove_released_marker(path, identity):
    try:
        # Tokens are single-use and exclusive-create guards against accidental
        # reuse while a marker exists. This also skips a file already replaced
        # outside the protocol. Never unlink when the identity is unknown.
        if identity is not None and marker_identity(path.lstat()) == identity:
            path.unlink()
    except FileNotFoundError:
        pass
    except OSError:
        _LOG.warning("Could not clean up the publication owner marker", exc_info=True)


class _MarkerCleanup:
    def __init__(self, *, capacity=64, workers=2):
        self._pending = Queue(capacity)
        self._worker_count = workers
        self._start_lock = Lock()
        self._started = 0
        self._overflow = Event()

    def submit(self, path, identity):
        if identity is None:
            return
        try:
            self._pending.put_nowait((path, identity))
        except Full:
            # Leave an unlocked, small marker rather than delay publication
            # or grow the queue indefinitely on an inaccessible filesystem.
            self._overflow.set()
            return
        with self._start_lock:
            while self._started < self._worker_count:
                try:
                    Thread(target=self._drain, name="tgdl-marker-cleanup", daemon=True).start()
                except RuntimeError:
                    # Never replace the publication result if the process
                    # cannot allocate a housekeeping thread.
                    break
                self._started += 1

    def _drain(self):
        while True:
            marker = self._pending.get()
            try:
                _remove_released_marker(*marker)
            finally:
                self._pending.task_done()
            if self._overflow.is_set():
                self._overflow.clear()
                _LOG.warning("Publication marker cleanup is full; some unlocked markers were left behind")


defer_marker_removal = _MarkerCleanup().submit
