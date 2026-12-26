"""Small, client-local feedback window for monitored document downloads.

This controls admission of lanes *per file*, not file slots or connections.
Telethon owns the connections and Telegram owns any server waiting periods.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import time
from collections.abc import Callable
from weakref import ReferenceType, ref

RECOVERY_BYTES = 2 * 1024 * 1024  # Four original 512 KiB network blocks.


@dataclass
class LaneWindow:
    # None leaves the existing flow ceiling alone: no cold-start penalty.
    limit: int | None = None
    healthy_bytes: int = 0
    last_failure: float | None = None
    changed: float = float("-inf")
    epoch: int = 0

    def effective(self, ceiling: int) -> int:
        return ceiling if self.limit is None else min(ceiling, self.limit)

    def success(self, epoch: int, ceiling: int, duration: float, end: float, amount: int) -> bool:
        if self.epoch != epoch or self.limit is None or self.limit >= ceiling or duration >= 8:
            return False
        # Only use new evidence, never simultaneous completions from a previous
        # window. After loss, keep the lower pressure for at least 8 seconds.
        self.healthy_bytes = min(RECOVERY_BYTES, self.healthy_bytes + amount)
        if self.healthy_bytes < RECOVERY_BYTES or end < self.changed + 8:
            return False
        self.limit += 1
        self.healthy_bytes = 0
        self.last_failure = None
        self.epoch += 1
        return True

    def stall(self, epoch: int, ceiling: int, end: float) -> bool:
        if self.epoch != epoch:
            return False
        self.healthy_bytes = 0
        if self.last_failure is None or end - self.last_failure > 120:
            self.last_failure = end
            return False
        self.last_failure = None
        self.changed = end
        self.epoch += 1
        old = self.effective(ceiling)
        # No additional reduction is available at a user/governor ceiling of
        # one. Keep any earlier history without imposing a new one-lane cap.
        if old <= 1:
            return False
        self.limit = max(1, old // 2)
        return True


class DownloadWindows:
    """One instance per account dispatcher; bound retained client/DC entries.

    A changed client/transport owner or governor generation must not inherit
    feedback. Weak identities cannot keep clients/sessions alive; the LRU
    bounds the number of endpoints even after many account reconnects.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._recent: OrderedDict[
            tuple[int, int], tuple[ReferenceType, int, float, LaneWindow]
        ] = OrderedDict()
        self._clock = clock

    def get(self, client: object, dc_id: int, generation: int) -> LaneWindow | None:
        key = (id(client), dc_id)
        now = self._clock()
        item = self._recent.pop(key, None)
        # A long idle gap is not a failure, but old link measurements should
        # not select a new connection's initial concurrency.
        if (item is None or item[0]() is not client or item[1] != generation
                or now - item[2] > 5 * 60):
            try:
                identity = ref(client)
            except TypeError:
                return None  # Non-Telethon client without weak references.
            window = LaneWindow()
        else:
            identity, _, _, window = item
        self._recent[key] = (identity, generation, now, window)
        if len(self._recent) > 8:
            self._recent.popitem(last=False)
        return window
