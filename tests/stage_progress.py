"""Test-only physical no-progress bounds for actual completion milestones."""
import asyncio
import threading
import time

import pytest


class Stage:
    """Timestamp the actual first completion, including off-loop disk work."""

    def __init__(self, label, *, seconds=4):
        self.label = label
        self.seconds = seconds
        self.loop = asyncio.get_running_loop()
        self.done = asyncio.Event()
        self.when = None
        self.lock = threading.Lock()

    def reached(self):
        now = time.monotonic()
        with self.lock:
            if self.when is not None:
                return
            self.when = now
        self.loop.call_soon_threadsafe(self.done.set)

    async def after(self, previous):
        with self.lock:
            observed = self.when
        if observed is None:
            # A late observer must not accidentally give a stage another
            # full stage interval. Preserve the deadline from its real predecessor.
            remaining = max(0, self.seconds - (time.monotonic() - previous))
            try:
                await asyncio.wait_for(self.done.wait(), remaining)
            except asyncio.TimeoutError:
                # A worker may have completed before its loop callback ran.
                # Use the physical timestamp, not the order of timer callbacks.
                pass
            with self.lock:
                observed = self.when
            if observed is None:
                pytest.fail(f"No progress in stage: {self.label}")
        # An Event can become ready after synchronous work has blocked the
        # loop longer than wait_for's deadline. Check physical completion too.
        elapsed = observed - previous
        assert 0 <= elapsed <= self.seconds, f"Stage {self.label} took {elapsed:.3f}s (limit {self.seconds}s)"
        return observed
