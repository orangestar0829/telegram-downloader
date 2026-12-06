"""Thread-safe task handles for the desktop monitor's durable file controls."""
from __future__ import annotations

import asyncio
import threading


class MonitorFileTasks:
    def __init__(self):
        self._lock = threading.Lock()
        self._tasks = {}
        self._blocked = set()
        self._stopping = set()

    def track(self, key, owner, task, *, unqueued_job=None):
        """Register before yielding to the new task."""
        with self._lock:
            self._tasks.setdefault(key, {})[task] = (owner, unqueued_job)
            blocked = key in self._blocked
        task.add_done_callback(lambda done: self._forget(key, done))
        if blocked:
            self._request_stop(task)

    def _forget(self, key, task):
        with self._lock:
            registered = self._tasks.get(key)
            if registered is not None:
                registered.pop(task, None)
                if not registered:
                    self._tasks.pop(key, None)
            self._stopping.discard(task)

    def _request_stop(self, task):
        with self._lock:
            if task.done() or task in self._stopping:
                return
            self._stopping.add(task)
        try:
            def stop():
                if not task.done() and not getattr(task, "cancelling", lambda: 0)():
                    task.cancel()
            loop = task.get_loop()
            try:
                here = asyncio.get_running_loop()
            except RuntimeError:
                here = None
            if here is loop:
                stop()
            else:
                loop.call_soon_threadsafe(stop)
        except RuntimeError:
            # The loop has already stopped during shutdown.
            pass

    def hold(self, key):
        with self._lock:
            # Late registration of an already-claimed file is still stopped.
            self._blocked.add(key)
            tasks = tuple(self._tasks.get(key, ()))
        for task in tasks:
            self._request_stop(task)

    def permits(self, key) -> bool:
        """Cheap dispatch fence for active push attempts (no filesystem I/O)."""
        with self._lock:
            return key not in self._blocked

    def running(self, key, owner=None) -> bool:
        with self._lock:
            return any(not task.done() and (owner is None or owner == account)
                       for task, (account, _job) in self._tasks.get(key, {}).items())

    def unqueued_job(self, key, owner):
        with self._lock:
            return next((job for task, (account, job) in self._tasks.get(key, {}).items()
                         if account == owner and job is not None and not task.done()), None)

    def allow_resume(self, key) -> bool:
        """Clear the in-process gate only after old child processes drain."""
        with self._lock:
            if any(not task.done() for task in self._tasks.get(key, ())):
                return False
            self._blocked.discard(key)
            return True
