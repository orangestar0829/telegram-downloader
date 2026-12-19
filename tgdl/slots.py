"""Fixed GUI file slots. Network connections, scan coroutines and chunks are not slots."""
from __future__ import annotations

import os
import threading
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Callable, Iterable, Mapping

from tgdl.file_controls import MonitorFileTasks
from tgdl.realtime_race import RealtimeRaces


def ssd_publish_handoff_enabled() -> bool:
    """Opt in until a packaged Windows build is verified across physical volumes."""
    return os.environ.get("TGDL_PREVIEW_SSD_PUBLISH_HANDOFF") == "1"


@dataclass(frozen=True)
class SlotPlan:
    # Only read these mappings; publish a fresh plan on each configuration edit.
    owners: dict[int, str]
    limits: dict[str, int]
    streams: dict[str, tuple[dict, ...]]
    extras: dict[str, int]
    paused: dict[str, tuple[dict, ...]] = field(default_factory=dict)
    # No admission rights: only identify mode changes for already-running media.
    scheduled: frozenset[tuple] = frozenset()


def _media_key(account, item):
    kinds = frozenset(k.strip() for k in item.get("types", "photo,video").split(",") if k.strip())
    return account, item.get("peer_id"), item.get("target"), kinds


def make_plan(accounts: Iterable[tuple[str, int, Iterable[Mapping]]], *,
              extras: Mapping[str, int] | None = None,
              validate_all: bool = True, validate_account: str | None = None) -> SlotPlan:
    """Each configured account reserves its own live lanes."""
    if any(not 0 <= value <= 8 for value in (extras or {}).values()):
        raise ValueError("实时额外名额必须在 0–8 范围内。")
    owners: dict[int, str] = {}
    limits: dict[str, int] = {}
    streams: dict[str, tuple[dict, ...]] = {}
    paused: dict[str, tuple[dict, ...]] = {}
    scheduled = set()
    for account, limit, rows in accounts:
        limits[account] = limit
        realtime = []
        for row in rows:
            if row.get("mode") == "realtime":
                realtime.append(dict(row))
            elif row.get("mode") == "scheduled" and type(row.get("peer_id")) is int:
                scheduled.add(_media_key(account, row))
        streams[account] = tuple(row for row in realtime if row.get("enabled", True))
        paused[account] = tuple(row for row in realtime if not row.get("enabled", True))
        seen = set()
        for row in streams[account]:
            peer = row.get("peer_id")
            if type(peer) is not int or peer <= 0:
                raise ValueError("实时监控需要从已加入的频道或超级群列表选择目标")
            if peer in seen:
                raise ValueError("此账号已为同一频道设置了实时监听，请修改原有记录。")
            seen.add(peer)
            owners.setdefault(peer, account)
    for account, limit in limits.items():
        reserved = len(streams[account])
        # Old installations may have admitted extra standby channels on a
        # different account. Load those listeners without breaking startup;
        # new edits to that account still validate its reserved budget.
        if reserved > limit and (validate_all or account == validate_account):
            raise ValueError(f"实时频道需要 {reserved} 个固定名额，但账号 {account} 的文件并发是 {limit}。"
                             "请先减少实时频道或手动调高该账号并发；未保存更改。")
    return SlotPlan(owners, limits, streams, dict(extras or {}), paused, frozenset(scheduled))


def _subscription_key(item):
    # Display-only edits do not change the subscription.
    fields = ("peer_id", "target", "realtime_epoch", "types", "realtime_backfill", "realtime_since")
    return tuple(item.get(k) for k in fields)


@dataclass(eq=False)
class _SubscriptionWatch:
    account: str
    key: tuple
    media_key: tuple
    started: bool = False  # Mutated only under the coordinator lock.
    switched: bool = False
    draining: threading.Event = field(default_factory=threading.Event)
    revoked: threading.Event = field(default_factory=threading.Event)

    def current(self):
        return not self.revoked.is_set()


@dataclass(frozen=True)
class _Permit:
    account: str
    lane: int | None
    key: tuple[int, int] | None
    scheduled: bool
    borrowed_peer: int | None
    extra: bool = False
    tdln_session: tuple[object | None, str] | None = None
    tdln_group: object | None = None
    scheduled_comment: bool = False


class SlotCoordinator:
    """Small process-wide admission gate shared by all GUI account runtimes.

    SQLite still owns durable jobs and lease fencing. This gate only governs
    which running file can occupy a configured lane. Reconfiguration never
    resurrects a consumed permit or preempts a file already writing bytes.
    """
    def __init__(self):
        self._lock = threading.RLock()
        self._plan = SlotPlan({}, {}, {}, {})
        self._configured = False
        self.file_tasks = MonitorFileTasks()
        self.realtime_races = RealtimeRaces()
        self._manual_waiters: dict[str, int] = {}
        self._active: dict[object, _Permit] = {}
        # At most one file can return its network permit before publishing.
        # Its file fence is retained until the owning coroutine has drained.
        self._publishing: tuple[object, _Permit, Callable[[], None] | None] | None = None
        # Suspended scheduled work still holds its database claim and bytes.
        # A fresh push does not use that claim, so keep a file fence even
        # after the worker gives up its base permit to another download.
        self._suspended: dict[tuple[int, int], _Permit] = {}
        # Why the current plan last lost its final ordinary lane. Keep this
        # under the configuration lock, so even edits between worker polls count.
        self._parked_by_resize: dict[str, int] = {}
        self._pushes: set[_SubscriptionWatch] = set()

    def configure(self, plan: SlotPlan):
        with self._lock:
            previous, self._plan = self._plan, plan
            self._configured = True
            parked = {}
            for account, ceiling in plan.limits.items():
                reserved = len(plan.streams.get(account, ()))
                if ceiling > reserved:
                    continue
                # At positive -> zero, use the budget immediately before the cut;
                # at zero -> zero, retain its reason across unrelated plan edits.
                old = previous.limits.get(account, 0)
                if old <= len(previous.streams.get(account, ())):
                    old = self._parked_by_resize.get(account, 0)
                if reserved < old:
                    parked[account] = old  # reservations alone did not remove the lane
            self._parked_by_resize = parked
            for watch in self._pushes:
                if not watch.current():
                    continue
                if watch.switched:
                    # A change back to live is a new enrollment, not the old epoch.
                    if watch.media_key in plan.scheduled:
                        continue
                elif any(_subscription_key(r) == watch.key for r in plan.streams.get(watch.account, ())):
                    continue
                elif any(_subscription_key(r) == watch.key for r in plan.paused.get(watch.account, ())):
                    watch.draining.set()
                    continue
                elif (watch.started and watch.media_key in plan.scheduled
                      and watch.media_key not in previous.scheduled):
                    # The same row changed mode. A pre-existing scheduled duplicate
                    # cannot authorize the removal of a separate live subscription.
                    watch.switched = True
                    watch.draining.set()
                    continue
                watch.revoked.set()

    def watch_push(self, account_id, item):
        with self._lock:
            if not self.matches(account_id, item):
                return None
            watch = _SubscriptionWatch(account_id, _subscription_key(item), _media_key(account_id, item))
            self._pushes.add(watch)
            return watch

    def begin_push_transport(self, watch) -> bool:
        # Cache preparation can outlive a config edit. Linearize the first
        # media request with that edit, not merely admission to a file slot.
        with self._lock:
            if not watch.current() or watch.draining.is_set():
                return False
            watch.started = True
            return True

    def finish_push(self, watch):
        with self._lock:
            watch.revoked.set()
            self._pushes.discard(watch)

    @contextmanager
    def realtime_write_guard(self):
        """Serialize configuration publication with the short SQLite commit."""
        with self._lock:
            yield

    def base_in_use(self, account_id: str) -> int:
        with self._lock:
            return sum(slot.account == account_id and not slot.extra
                       for slot in self._active.values())

    def streams(self, account_id: str) -> tuple[dict, ...]:
        """Read-only snapshot of this account’s independent listeners."""
        with self._lock:
            return self._plan.streams.get(account_id, ())

    def matches(self, account_id: str, item) -> bool:
        key = _subscription_key(item)
        return any(_subscription_key(row) == key for row in self.streams(account_id))

    def owner(self, peer_id: int) -> str | None:
        with self._lock:
            return self._plan.owners.get(peer_id)

    def owns(self, account_id: str, peer_id: int) -> bool:
        return any(row["peer_id"] == peer_id for row in self.streams(account_id))

    def reserved_peers(self) -> frozenset[int]:
        with self._lock:
            return frozenset(self._plan.owners)

    def account_limit(self, account_id: str, fallback: int) -> int:
        with self._lock:
            return self._plan.limits.get(account_id, fallback)

    def ordinary_capacity(self, account_id: str, workers: int) -> int:
        with self._lock:
            limit = min(workers, self._plan.limits.get(account_id, workers))
            return max(0, limit - len(self._plan.streams.get(account_id, ())))

    def begin_manual_transport(self, token: object, account_id: str, workers: int, *,
                               file_key: tuple[int, int]) -> bool:
        """Linearize a new ordinary transfer against plan edits during staging.

        The permit already counts towards both ceilings. Check it in place;
        releasing and reacquiring would briefly drop the global file fence.
        Existing in-flight chunks are not new transfer attempts.
        """
        with self._lock:
            held = self._active.get(token)
            if (held is None or held.account != account_id or held.key != file_key
                    or held.scheduled or held.lane is not None or held.extra
                    or held.borrowed_peer is not None or held.tdln_session is not None
                    or held.tdln_group is not None or file_key in self._suspended
                    or (self._configured and account_id not in self._plan.limits)):
                return False
            limit = min(workers, self._plan.limits.get(account_id, workers))
            # Include borrowed ordinary lanes, and also enforce the base cap
            # when a retired dedicated lane is still draining.
            ordinary = sum(s.account == account_id and s.lane is None for s in self._active.values())
            return (self.base_in_use(account_id) <= limit
                    and ordinary <= self.ordinary_capacity(account_id, limit)
                    and not any(t is not token and s.key == file_key for t, s in self._active.items()))

    def can_borrow_realtime(self, account_id: str, workers: int, peer_id: int) -> bool:
        """A running and still-owned dedicated lane may use ordinary capacity."""
        with self._lock:
            return (
                self.ordinary_capacity(account_id, workers) > 0
                and self.owns(account_id, peer_id)
                and any(slot.account == account_id and slot.lane == peer_id
                        for slot in self._active.values())
            )

    def wait_manual(self, account_id: str, waiting: bool):
        # A link request and several manual files can all await the same account.
        with self._lock:
            count = self._manual_waiters.get(account_id, 0) + (1 if waiting else -1)
            if count > 0:
                self._manual_waiters[account_id] = count
            else:
                self._manual_waiters.pop(account_id, None)

    def file_available(self, file_key: tuple[int, int], *, resuming: str | None = None) -> bool:
        with self._lock:
            suspended = self._suspended.get(file_key)
            return (not (self._publishing and self._publishing[1].key == file_key)
                    and (suspended is None or suspended.account == resuming)
                    and not any(slot.key == file_key for slot in self._active.values()))

    def covered_files(self, account_id: str, peer_id: int) -> int:
        """Allowance for live pushes occupying the head of a durable page."""
        with self._lock:
            return sum(s.account != account_id and s.key is not None and s.key[0] == peer_id
                       and (s.lane is not None or s.borrowed_peer is not None)
                       for s in self._active.values())

    def available(self, account_id: str, workers: int, peer_id: int | None = None, *,
                  file_key: tuple[int, int] | None = None, borrow: bool = False,
                  extra: bool = False, resuming: bool = False) -> bool:
        with self._lock:
            if file_key is not None and self._publishing and self._publishing[1].key == file_key:
                return False
            active = self._active.values()
            suspended = self._suspended.get(file_key)
            if suspended is not None and not (resuming and suspended.account == account_id):
                return False
            if file_key is not None and any(
                slot.key == file_key and (
                    peer_id is None or slot.account == account_id or slot.scheduled
                    or (slot.lane is None and slot.borrowed_peer is None)
                ) for slot in active
            ):
                return False
            limit = min(workers, self._plan.limits.get(account_id, workers))
            if extra:
                count = sum(slot.account == account_id and slot.extra for slot in active)
                return (not borrow and limit > 0 and peer_id is not None
                        and file_key is not None and file_key[0] == peer_id
                        and self.owns(account_id, peer_id)
                        and (sum(slot.account == account_id and not slot.extra for slot in active) >= limit
                             or any(slot.account == account_id and not slot.extra
                                    and slot.lane == peer_id for slot in active))
                        and count < self._plan.extras.get(account_id, 3))
            if sum(slot.account == account_id and not slot.extra for slot in active) >= limit:
                return False
            if borrow:
                if (peer_id is None or file_key is None or file_key[0] != peer_id
                        or not self.can_borrow_realtime(account_id, workers, peer_id)):
                    return False
            if peer_id is None or borrow:
                return (sum(slot.account == account_id and slot.lane is None for slot in active)
                        < self.ordinary_capacity(account_id, workers))
            return self.owns(account_id, peer_id) and not any(
                slot.account == account_id and not slot.extra and slot.lane == peer_id for slot in active
            )

    def tdln_group_keys(self, group):
        with self._lock:
            return {slot.key for slot in self._active.values()
                    if slot.tdln_group is group and slot.key is not None}

    def suspended_tdln_session(self, key):
        with self._lock:
            parked = self._suspended.get(key)
            return parked.tdln_session if parked is not None else None

    def tdln_available(self, session: tuple[object | None, str] | None, *,
                       group=None, peer: int | None = None) -> bool:
        with self._lock:
            if session is None:
                return True
            store, namespace = session
            matching = []
            for slot in self._active.values():
                if slot.tdln_session is None:
                    continue
                other_store, other_namespace = slot.tdln_session
                if other_namespace == namespace and (store is None or other_store is None or store == other_store):
                    matching.append(slot)
            if not matching:
                return True
            # A runtime-local coordinator serializes its own subprocesses.
            # Two independent coordinators sharing a login still cannot overlap.
            from tgdl.tdln_batch import BATCH_SIZE
            return group is not None and peer is not None and len(matching) < BATCH_SIZE and all(
                slot.tdln_group is group and slot.key is not None and slot.key[0] == peer
                for slot in matching
            )

    def acquire(self, account_id: str, workers: int, peer_id: int | None = None, *,
                file_key: tuple[int, int] | None = None, scheduled_monitor: bool = False,
                borrow: bool = False, realtime_item: Mapping | None = None,
                extra: bool = False, tdln_session: tuple[object | None, str] | None = None,
                tdln_group: object | None = None, scheduled_comment: bool = False,
                uncovered_only: bool = False) -> object | None:
        with self._lock:
            # A sibling may have covered a durable candidate since the query.
            if uncovered_only and (file_key is None or not self.file_available(file_key)):
                return None
            if scheduled_monitor and account_id in self._manual_waiters and file_key not in self._suspended:
                return None
            held = self._suspended.get(file_key) if scheduled_monitor else None
            if held is not None:
                # Resuming a parked file keeps its originally authorized route.
                tdln_session, tdln_group = held.tdln_session, held.tdln_group
                scheduled_comment = held.scheduled_comment
            # A verified post route is an ordinary native transfer. It cannot
            # claim realtime capacity or lend its reservation exception to tdln.
            if scheduled_comment and (not scheduled_monitor or file_key is None or peer_id is not None
                                      or realtime_item is not None or borrow or extra
                                      or tdln_session is not None or tdln_group is not None):
                return None
            if (scheduled_monitor and not scheduled_comment and file_key is not None
                    and file_key[0] in self._plan.owners):
                return None
            if realtime_item is not None and (
                realtime_item.get("peer_id") != peer_id or not self.matches(account_id, realtime_item)
            ):
                return None
            if not self.available(account_id, workers, peer_id, file_key=file_key, borrow=borrow,
                                  extra=extra, resuming=scheduled_monitor):
                return None
            if not self.tdln_available(tdln_session, group=tdln_group,
                                       peer=file_key[0] if file_key else None):
                return None
            if scheduled_monitor:
                self._suspended.pop(file_key, None)
            token = object()
            self._active[token] = _Permit(
                account_id, None if borrow else peer_id, file_key, scheduled_monitor,
                peer_id if borrow else None, extra, tdln_session, tdln_group, scheduled_comment,
            )
            return token

    def handoff_scheduled_publication(
        self, token: object, *, release_turn: Callable[[], None] | None = None,
    ) -> bool:
        """Convert one scheduled network slot to a local-only publication fence."""
        with self._lock:
            permit = self._active.get(token)
            if (self._publishing is not None or permit is None or not permit.scheduled
                    or permit.key is None or permit.extra or permit.lane is not None
                    or permit.borrowed_peer is not None or permit.tdln_session is not None):
                return False
            self._publishing = token, self._active.pop(token), release_turn
            return True

    def suspend_scheduled(self, token: object) -> bool:
        """Yield capacity, unless a live reservation already took over this peer."""
        with self._lock:
            slot = self._active.get(token)
            if (slot is None or not slot.scheduled or slot.key is None
                    or (not slot.scheduled_comment and slot.key[0] in self._plan.owners)):
                return False
            self._suspended[slot.key] = slot
            self._active.pop(token)
            return True

    def scheduled_lane_removed(self, account_id: str, workers: int) -> bool:
        """A smaller file budget parks a transfer; new reservations can remove its lane."""
        with self._lock:
            return (account_id not in self._parked_by_resize
                    and len(self._plan.streams.get(account_id, ())) >= self._plan.limits.get(account_id, workers))

    def resume_for_stop(self, account_id: str, workers: int, key: tuple[int, int]) -> object | None:
        """Drain an already-started file, never admit a new one after Stop."""
        with self._lock:
            held = self._suspended.get(key)
            if (held is None or held.account != account_id
                    or (not held.scheduled_comment and key[0] in self._plan.owners)):
                return None
            token = self.acquire(account_id, workers, file_key=key, scheduled_monitor=True)
            if token is not None:
                return token
            # At a zero ordinary budget the stopped listener no longer needs
            # its idle reservation. Respect actual total occupancy (including
            # other ongoing base files), the exact file fence and any real
            # lane removal. Do not bypass ordinary scheduling otherwise.
            if (self.ordinary_capacity(account_id, workers)
                    or self.scheduled_lane_removed(account_id, workers)
                    or self.base_in_use(account_id) >= min(workers, self.account_limit(account_id, workers))
                    or not self.file_available(key, resuming=account_id)
                    or not self.tdln_available(held.tdln_session, group=held.tdln_group, peer=key[0])):
                return None
            token = object()
            self._active[token] = self._suspended.pop(key)
            return token

    def finish_suspended(self, account_id: str, file_key: tuple[int, int]) -> None:
        with self._lock:
            held = self._suspended.get(file_key)
            if held is not None and held.account == account_id:
                self._suspended.pop(file_key)

    def release(self, token: object | None) -> None:
        release_turn = None
        with self._lock:
            if self._publishing is not None and self._publishing[0] is token:
                _, _, release_turn = self._publishing
                self._publishing = None
            else:
                self._active.pop(token, None)
        if release_turn is not None:
            release_turn()
