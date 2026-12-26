"""Shared runtime policy for opportunistic realtime overflow, not durable work."""
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from enum import Enum, auto

from tgdl.history import DownloadHistory, PendingMedia, PushRecheck, RealtimeSelectionUnavailable
from tgdl.monitor_flow import MonitorPause
from tgdl.slots import SlotCoordinator

FileKey = tuple[int, int]
_MAX_BURST_COMPLETIONS = 3
_ORDINARY_PROTECTION_SECONDS = 5.0


class RealtimeTurn(Enum):
    DISTINCT = auto()  # Normal durable selection.
    PROBE = auto()     # A duplicate is available; only try immediately claimable work.
    RACE = auto()      # All compatible distinct candidates have had their turn.


def _distinct_candidates(
    channels: Iterable[dict], ready, slots: SlotCoordinator, history: DownloadHistory,
    account: str, workers: int, active: Mapping, competing, *, borrow: bool,
    after_peer: int | None, before_race: bool = False,
) -> Iterator[tuple[dict, PendingMedia, RealtimeTurn]]:
    if after_peer is not None:
        rows = list(channels)
        for index, row in enumerate(rows):
            if row.get("peer_id") == after_peer and row.get("mode") == "realtime":
                rows = rows[index + 1:] + rows[:index + 1]
                break
        channels = rows
    for item in channels:
        peer = item.get("peer_id")
        if (item.get("mode") != "realtime" or not item.get("enabled", True)
                or peer not in ready or not slots.matches(account, item)):
            continue
        if borrow:
            if not slots.can_borrow_realtime(account, workers, peer):
                continue
        elif not slots.available(account, workers, peer):
            continue
        kinds = {kind.strip() for kind in item.get("types", "photo,video").split(",")
                 if kind.strip()}
        probe = before_race or bool(competing)
        limit = 16 + slots.covered_files(account, peer) if not borrow or probe else 16
        waiting = getattr(ready, "waiting_retained", None)
        deferred = waiting(account, peer, history.path) if waiting is not None else {}
        pending = history.pending_for_peer(
            peer, account_id=account, limit=limit, kinds=kinds, realtime=True,
            before_race=probe, defer_retained=tuple(deferred),
        )
        # Optional probes never borrow, preempt or race a sibling.
        due = getattr(ready, "due_rechecks", None)
        if not borrow and not probe and due and (deadlines := due(account, peer, history.path)):
            pending.extend(history.pending_for_peer(
                peer, account_id=account, kinds=kinds, realtime=True, rechecks=deadlines,
            ))
        for job in pending:
            key = (job.peer_id, job.message_id)
            if job.message_id in deferred and ready.fresh.get(key) is deferred[job.message_id]:
                # SQL returned a deferred ID only for an unreadable/timeout
                # retry. Its stale hint must not requeue it on a busy proof.
                del ready.fresh[key]
            if key in active:
                continue
            if slots.file_available(key):
                # A fallback may have appeared earlier in this very page.
                yield item, job, RealtimeTurn.PROBE if probe or competing else RealtimeTurn.DISTINCT
            # A sibling can win between the snapshot and the atomic permit
            # check. Keep that fallback behind every other eligible file.
            if (not isinstance(job, PushRecheck) and not before_race and not borrow and not slots.file_available(key)
                    and slots.available(account, workers, peer, file_key=key)):
                competing.append((item, job))


def realtime_candidates(
    channels: Iterable[dict], ready, slots: SlotCoordinator, history: DownloadHistory,
    account: str, workers: int, active: Mapping, *, borrow: bool = False,
    after_peer: int | None = None,
) -> Iterator[tuple[dict, PendingMedia]]:
    """Inspect the ranked queue without starting work (e.g. for preemption)."""
    competing = []
    try:
        for item, job, _ in _distinct_candidates(
            channels, ready, slots, history, account, workers, active, competing,
            borrow=borrow, after_peer=after_peer,
        ):
            yield item, job
    except RealtimeSelectionUnavailable:
        pass  # Optional lookahead stopped; a compatible fallback was found.
    yield from competing


def launch_realtime(channels, ready, slots, history, account, workers, active, burst,
                    launch, *, after_peer=None, before_race=False):
    """Prefer uncovered work, preserving peer rotation and FIFO within each class.

    Extras are push-only. Never preempt ordinary work or skip its return turn
    here. The existing launcher still owns both the permit and SQLite claim.
    """
    if before_race and slots.base_in_use(account) >= min(workers, slots.account_limit(account, workers)):
        return False
    competing = []
    try:
        for borrow in ((False, True) if before_race else (False,)):
            if borrow and (burst.ordinary_turn or not slots.available(account, workers)):
                break
            for item, job, turn in _distinct_candidates(
                channels, ready, slots, history, account, workers, active, competing,
                borrow=borrow, after_peer=after_peer, before_race=before_race,
            ):
                if (job.peer_id in ready and slots.file_tasks.permits((job.peer_id, job.message_id))
                        and launch(item, job, borrow, turn)):
                    return True
    except RealtimeSelectionUnavailable:
        pass  # Only a speculative query/claim can fail fast, never cleanup.
    # A fresh duplicate gets its own revalidation pass in start_fresh.
    return any(launch(item, job, False, RealtimeTurn.RACE) for item, job in competing
               if job.peer_id in ready and slots.file_tasks.permits((job.peer_id, job.message_id)))


def pause_excess_scheduled(
    running: Iterable[FileKey], capacity: int, pauses: Mapping[FileKey, MonitorPause],
    burst_preempted: set[FileKey], *, excluded: set[FileKey],
) -> Iterator[FileKey]:
    """Yield low-priority transfers asked to free capacity for fixed live lanes."""
    ordered = list(running)
    excess = len(ordered) - capacity
    for key in ordered:
        if excess <= 0:
            break
        # Metadata/finalization cannot acknowledge a byte checkpoint. An SSD
        # staged job may hold space needed by the live transfer; let it drain.
        if key in excluded or not pauses[key].in_transfer:
            continue
        burst_preempted.discard(key)  # idle live queue must not withdraw this pause
        pauses[key].pause()
        excess -= 1
        yield key


class RealtimeBurst:
    """A short live burst wins; sustained overflow periodically yields a turn.

    Eligibility/permits/leases belong to the caller. These are only scheduler
    hints and never allow an unfinished ordinary transfer to lose its claim.
    """
    def __init__(self):
        self.borrowed: set[FileKey] = set()
        self.preempted: set[FileKey] = set()
        self.protected: dict[FileKey, float] = {}
        self.completed = 0

    @property
    def ordinary_turn(self) -> bool:
        return self.completed >= _MAX_BURST_COMPLETIONS

    def finished(self, key: FileKey) -> None:
        if key in self.borrowed:
            self.borrowed.remove(key)
            self.completed += 1
        self.preempted.discard(key)
        self.protected.pop(key, None)

    def ordinary_started(self, key: FileKey, now: float) -> None:
        self.preempted.discard(key)
        if self.ordinary_turn:
            self.completed = 0
            self.protected[key] = now + _ORDINARY_PROTECTION_SECONDS

    def no_ordinary_demand(self) -> None:
        self.completed = 0

    def withdraw(self, pauses: Mapping[FileKey, MonitorPause], permits: Mapping, retiring) -> None:
        # If overflow is no longer eligible, don't let an in-flight ordinary
        # request park itself. An already yielded permit must be reacquired.
        for key in self.preempted.copy():
            if key in permits and key not in retiring:
                pauses[key].resume()
                self.preempted.discard(key)

    def request(
        self, pauses: Mapping[FileKey, MonitorPause], victims: Iterable[FileKey], now: float,
    ) -> FileKey | None:
        if any(not pauses[key].safely_suspended for key in self.preempted):
            return None
        for key in victims:  # Lowest scheduled priority first.
            pause = pauses[key]
            if (not pause.requested and pause.in_transfer
                    and now >= self.protected.get(key, 0)):
                self.preempted.add(key)
                pause.pause()
                return key
        return None
