"""Notice Telegram media replies that will never arrive, and restart their connection.

Pinned Telethon keeps a sent request pending until a reply or a disconnect. It
has neither a receive timeout nor a state query for one lost message, so a lost
reply would hold its lane and its share of the request budget indefinitely.
Telethon's own reconnect opens a new MTProto session and sends every pending
request again; only the decision to start it is made here.
"""
from __future__ import annotations

import asyncio
import math

LOST_REPLY_SECONDS = 30.0
MAX_LOST_REPLY_SECONDS = 120.0
# A slow but healthy link answers roughly in order. A reply to something sent
# this much later means that the earlier answer is not merely still queued.
OVERTAKEN_SECONDS = 10.0
RECHECK_SECONDS = 5.0


class ReplyWatch:
    """Reply progress of the media requests actually on one sender's wire."""

    def __init__(self, sender, permits: dict) -> None:
        self.sender = sender
        self._permits = permits
        self._timer: asyncio.TimerHandle | None = None
        self.timeout = LOST_REPLY_SECONDS
        self._last_reply = -math.inf
        self._newest_answered = -math.inf
        self._restarted = -math.inf

    def restarting(self) -> bool:
        # Telethon clears _reconnecting before it has connected again.
        task = self.sender._reconnect_task
        return self.sender._reconnecting or (task is not None and not task.done())

    def packed(self, permit) -> None:
        if self._timer is None:
            self._arm(self.timeout)

    def answered(self, permit) -> None:
        now = self._last_reply = permit.gate._clock()
        self._newest_answered = max(self._newest_answered, permit.packed_at)
        if self.timeout > LOST_REPLY_SECONDS and now - self._restarted > 2 * self.timeout:
            self.timeout = LOST_REPLY_SECONDS

    def _arm(self, delay: float) -> None:
        self._timer = asyncio.get_running_loop().call_later(delay + 0.000001, self._check)

    def _check(self) -> None:
        self._timer = None
        # A request held back in the send queue (a server wait, a reconnect)
        # is not on the wire and cannot have lost its reply.
        flying = {state.future for state in self.sender._pending_state.values()}
        waiting = [permit for raw, permit in self._permits.items()
                   if permit.packed and raw in flying and not raw.done()]
        if not waiting or self.restarting():
            return  # The next real pack arms the watch again.
        now = waiting[0].gate._clock()
        overdue = [permit for permit in waiting if now - permit.packed_at >= self.timeout]
        silent = now - self._last_reply >= self.timeout
        lost = [permit for permit in overdue
                if silent or self._newest_answered - permit.packed_at >= OVERTAKEN_SECONDS]
        if lost and self.restart(lost):
            return
        oldest = min(permit.packed_at for permit in waiting)
        self._arm(RECHECK_SECONDS if overdue else self.timeout - (now - oldest))

    def restart(self, lost: list) -> bool:
        """Start Telethon's own reconnect once; False if this wire cannot."""
        if self.restarting():
            return True
        if not self.sender._user_connected:
            return False
        for gate in {permit.gate for permit in lost}:
            gate.replies_lost([permit for permit in lost if permit.gate is gate])
        print(f"[网络诊断] {len(lost)} 个媒体请求超过 {self.timeout:g} 秒没有收到响应，重建该连接并重发未完成的请求")
        self._restarted = lost[0].gate._clock()
        # Repeated losses restart less and less often, as every restart also
        # interrupts the healthy requests of the same connection.
        self.timeout = min(MAX_LOST_REPLY_SECONDS, self.timeout * 2)
        self.sender._start_reconnect(ConnectionError("Telegram 媒体响应丢失"))
        return self.restarting()


def reply_watch(sender) -> ReplyWatch | None:
    return getattr(sender, "_tgdl_reply_watch", None)
