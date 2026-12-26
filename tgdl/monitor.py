"""Persistent per-channel scan settings (no Telegram credentials stored)."""
from __future__ import annotations

import json
import stat
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

from tgdl.history import PendingMedia, UnreadableRetry
from tgdl.paths import monitor_migration_error, prepare_data_dir


SCHEDULED = "scheduled"
REALTIME = "realtime"
MONITOR_MODE_LABELS = {SCHEDULED: "定时扫描", REALTIME: "实时监听"}


class MonitorDispatchSummary:
    """Coalesce adjacent successful pause/resume events into readable lines.

    Only actual suspended checkpoints should be recorded as pause events;
    requests that have not yet reached a checkpoint are intentionally silent.
    The caller periodically drains the buffer and forces a drain on shutdown.
    """

    def __init__(self, *, quiet_seconds: float = 0.9, max_seconds: float = 2.5):
        self.quiet_seconds = quiet_seconds
        self.max_seconds = max_seconds
        self._events: dict[tuple[str, str], int] = {}
        self._first_at = 0.0
        self._last_at = 0.0

    def add(self, kind: str, channel_name: str, *, now: float | None = None) -> None:
        if kind not in ("paused", "resumed"):
            raise ValueError("Unknown monitor dispatch event")
        now = time.monotonic() if now is None else now
        if not self._events:
            self._first_at = now
        self._last_at = now
        key = (kind, channel_name)
        self._events[key] = self._events.get(key, 0) + 1

    def drain(self, *, now: float | None = None, force: bool = False) -> list[str]:
        if not self._events:
            return []
        now = time.monotonic() if now is None else now
        if not force and (now - self._last_at < self.quiet_seconds
                          and now - self._first_at < self.max_seconds):
            return []
        lines = []
        for (kind, name), count in self._events.items():
            if kind == "paused":
                lines.append(
                    f"[调度] 高优先级任务优先｜已暂停 {name} 的{count}个下载任务"
                )
            else:
                lines.append(
                    f"[调度] {name}：恢复{count}个下载任务｜从原进度继续"
                )
        self._events.clear()
        return lines


@dataclass
class _UnreadableWindow:
    title: str
    first_at: float
    last_at: float
    counts: dict[UnreadableRetry, int] = field(default_factory=dict)


class MonitorUnreadableSummary:
    """Coalesce replies per canonical channel, flushing even during a burst."""

    def __init__(self, *, quiet_seconds: float = 5.0, max_seconds: float = 30.0):
        self.quiet_seconds = quiet_seconds
        self.max_seconds = max_seconds
        self._events: dict[int, _UnreadableWindow] = {}

    def add(self, job: PendingMedia, retry: UnreadableRetry, *, now: float | None = None) -> None:
        now = time.monotonic() if now is None else now
        window = self._events.get(job.peer_id)
        if window is None:
            title = " ".join(job.title.splitlines()).strip() or str(job.peer_id)
            window = self._events[job.peer_id] = _UnreadableWindow(title, now, now)
        window.last_at = now
        window.counts[retry] = window.counts.get(retry, 0) + 1

    def drain(self, *, now: float | None = None, force: bool = False) -> list[str]:
        if not self._events:
            return []
        now = time.monotonic() if now is None else now
        lines = []
        for peer, window in list(self._events.items()):
            if not force and (now - window.last_at < self.quiet_seconds
                              and now - window.first_at < self.max_seconds):
                continue
            details = []
            for retry, count in sorted(window.counts.items(), key=lambda entry: entry[0].misses):
                if retry.delay_seconds is None:
                    details.append(f"连续{retry.misses}次 {count}项，已移出本账号自动队列")
                elif retry.misses == 0:
                    details.append(f"实时推送 {count}项，最早{retry.delay_seconds}秒后复查一次，条件不符按1小时重试")
                else:
                    details.append(f"第{retry.misses}次 {count}项，{retry.delay_seconds // 3600}小时后可重试")
            lines.append(f"[监控·消息不可读取] {window.title}：{'；'.join(details)}")
            del self._events[peer]
        return lines


def monitor_path() -> Path:
    return prepare_data_dir() / "accounts" / "default" / "monitored_channels.json"


def next_due_channel(
    items: list[dict], next_at: dict[str, float], now: float, turn: int,
) -> dict | None:
    """Higher numeric priority starts first; slices rotate to avoid starvation."""
    ready = sorted(
        (
            item for item in items
            if item.get("enabled", True) and item.get("mode") != REALTIME
            and next_at.get(item["target"], 0) <= now
        ),
        key=lambda item: -int(item.get("priority", 0)),
    )
    return ready[turn % len(ready)] if ready else None


class ScheduledScanGate:
    """Hold only scheduled scans and resume interrupted batches before new ones."""

    def __init__(self):
        self._lock = threading.Lock()
        self._epoch = 0
        self._blocked = False
        self._inflight: str | None = None
        self._continuing: set[str] = set()
        self._resume: set[str] = set()

    def publish(self, blocked: bool) -> None:
        with self._lock:
            if blocked and not self._blocked:
                self._epoch += 1
                self._resume.update(self._continuing)
                if self._inflight is not None:
                    self._resume.add(self._inflight)
            self._blocked = blocked

    def interrupted(self, epoch: int) -> bool:
        with self._lock:
            return self._blocked or epoch != self._epoch

    def select(self, items, next_at, now, turn, *, ordinary_capacity: int):
        with self._lock:
            if self._blocked or not ordinary_capacity or self._inflight is not None:
                return None, self._epoch
            eligible = {
                item["target"] for item in items
                if item.get("enabled", True) and item.get("mode") != REALTIME
            }
            self._continuing.intersection_update(eligible)
            self._resume.intersection_update(eligible)
            if self._resume:
                items = [item for item in items if item["target"] in self._resume]
            item = next_due_channel(items, next_at, now, turn)
            if item is not None:
                self._inflight = item["target"]
            return item, self._epoch

    def finish(self, target: str, *, continuing: bool) -> None:
        with self._lock:
            self._inflight = None
            if continuing:
                self._continuing.add(target)
                if self._blocked:
                    self._resume.add(target)
            else:
                self._continuing.discard(target)
                self._resume.discard(target)


def choose_monitor_download(
    candidates: list[tuple[dict, object]],
    active_counts: dict[str, int],
    occupied_seconds: dict[str, float],
) -> tuple[dict, object] | None:
    """Fairly assign the next *monitor* download slot.

    First prefer a channel with queued work and no active transfer, then
    consider borrowed capacity. Within the same active-slot count, balance
    completed/in-progress slot occupancy time instead of file counts.
    Numeric priority breaks ties and supplies a bounded 1..4 weight; no
    channel can starve simply because its priority is lower.
    """
    if not candidates:
        return None
    priorities = sorted({int(item.get("priority", 0)) for item, _ in candidates})
    weights = {priority: 1 + min(rank, 3) for rank, priority in enumerate(priorities)}

    def key(pair: tuple[dict, object]):
        item, _job = pair
        target = item["target"]
        priority = int(item.get("priority", 0))
        slots = active_counts.get(target, 0)
        return (
            slots,
            occupied_seconds.get(target, 0.0) / weights[priority],
            -priority,
        )

    return min(candidates, key=key)



@dataclass
class _NextMonitorFolder:
    item: dict
    job: PendingMedia
    root: Path
    generation: object
    verified: object | None = None


@dataclass(frozen=True)
class MonitorFolderPreparation:
    previous: object | None
    next: _NextMonitorFolder | None


class MonitorFolderLookahead:
    """One candidate from an already-read scheduled row, never a permit."""

    def __init__(self):
        self._next: _NextMonitorFolder | None = None

    def prepare(self, item, job, root, generation, channel_jobs, active):
        previous, self._next = self._next, None
        root = Path(root)
        verified = (previous.verified if previous and previous.root == root and previous.job == job
                    and previous.item == item and previous.generation is generation else None)
        jobs = next((jobs for row, jobs in channel_jobs if row is item), ())
        following = next((candidate for candidate in jobs
                          if candidate.peer_id == job.peer_id and candidate.message_id != job.message_id
                          and (candidate.peer_id, candidate.message_id) not in active), None)
        if following is not None:
            self._next = _NextMonitorFolder(dict(item), following, root, generation)
        if verified is not None or self._next is not None:
            return MonitorFolderPreparation(verified, self._next)
        return None


def configure_monitor_mode(row: dict, old: dict | None, mode: str, dialogs) -> None:
    """Prepare a mode edit without mutating the existing saved row."""
    row["mode"] = mode
    if mode != REALTIME:
        row.pop("realtime_epoch", None)
        row.pop("realtime_backfill", None)
        row.pop("realtime_since", None)
        return
    from tgdl.account_view import joined_channel_peer

    previous = old or {}
    peer = previous.get("peer_id")
    if not isinstance(peer, int) or isinstance(peer, bool) or peer <= 0:
        peer = joined_channel_peer(dialogs, row["target"])
    row["peer_id"] = peer
    previous_epoch = previous.get("realtime_epoch") if previous.get("mode") == REALTIME else None
    row["realtime_epoch"] = previous_epoch or uuid4().hex
    if not previous_epoch:
        row["realtime_since"] = int(time.time())
    elif "realtime_since" in previous:
        row["realtime_since"] = previous["realtime_since"]
    row["realtime_backfill"] = (
        bool(previous.get("realtime_backfill", False)) if previous_epoch
        else old is not None and previous.get("mode") != REALTIME
    )


def _channel_data(path: Path) -> list | None:
    # Path.exists() suppresses even access errors on Python 3.14. Only an
    # absent directory entry permits starting a new file, not a broken link
    # or an existing file that disappeared while being read.
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        if path.parent.name == "default" and path.parent.parent.name == "accounts":
            if error := monitor_migration_error(path.parent.parent.parent):
                raise ValueError(f"旧监控配置未迁移，请修复后重启：{error}") from None
        return None
    if stat.S_ISLNK(mode):
        mode = path.stat().st_mode
    if not stat.S_ISREG(mode):
        raise OSError(f"监控配置不是普通文件：{path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError("Invalid channel monitor configuration")
    return data


def load_channels(path: Path | None = None) -> list[dict]:
    return normalize_channels(_channel_data(path or monitor_path()) or [])


def normalize_channels(data: list) -> list[dict]:
    result = []
    for item in data:
        if not isinstance(item, dict):
            continue
        target = str(item.get("target", "")).strip()
        try:
            minutes = int(item.get("minutes", 30))
        except (TypeError, ValueError):
            continue
        try:
            priority = int(item.get("priority", 0))
        except (TypeError, ValueError):
            priority = 0
        try:
            batch_size = int(item.get("batch_size", 100))
        except (TypeError, ValueError):
            batch_size = 100
        if not 1 <= batch_size <= 100_000:
            batch_size = 100
        if target and 1 <= minutes <= 1440:
            result.append({
                "target": target,
                "minutes": minutes,
                "priority": priority,
                "batch_size": batch_size,
                "types": str(item.get("types", "photo,video")),
                "enabled": bool(item.get("enabled", True)),
                "direction": item.get("direction", "newest") if item.get("direction") in ("newest", "oldest") else "newest",
                "name": str(item.get("name", "")).strip(),
                "mode": REALTIME if item.get("mode") == REALTIME else SCHEDULED,
            })
            try:
                raw_peer_id = item.get("peer_id")
                peer_id = 0 if isinstance(raw_peer_id, bool) else int(raw_peer_id or 0)
            except (TypeError, ValueError):
                peer_id = 0
            if peer_id:
                result[-1]["peer_id"] = peer_id
            if item.get("include_comments") is True:
                result[-1]["include_comments"] = True
                epoch = item.get("comments_epoch")
                if isinstance(epoch, str) and epoch:
                    result[-1]["comments_epoch"] = epoch
                since = item.get("comments_since")
                if type(since) is int and 0 < since < 2**32:
                    result[-1]["comments_since"] = since
            if result[-1]["mode"] == REALTIME:
                epoch = item.get("realtime_epoch")
                if isinstance(epoch, str) and epoch.strip():
                    result[-1]["realtime_epoch"] = epoch.strip()
                result[-1]["realtime_backfill"] = item.get("realtime_backfill") is True
                since = item.get("realtime_since")
                if type(since) is int and 0 < since < 2**32:
                    result[-1]["realtime_since"] = since
    return result


@dataclass
class MonitorEdit:
    """One account's fresh, editable snapshot; never write a filtered list."""

    path: Path
    original: list | None
    rows: list[dict]

    @classmethod
    def read(cls, path: Path) -> MonitorEdit:
        data = _channel_data(path)
        rows = normalize_channels(data or [])
        if len({row["target"] for row in rows}) != len(data or []):
            raise ValueError("监控列表含无效或重复频道，未覆盖原配置。")
        return cls(path, data, rows)

    def save(self, rows: list[dict]) -> None:
        # Keep untouched rows verbatim, including fields from newer versions.
        previous = {row["target"]: (row, raw) for row, raw in zip(self.rows, self.original or [])}
        output = []
        for row in rows:
            if row["target"] not in previous:
                output.append(row)
                continue
            old, raw = previous[row["target"]]
            saved = {key: value for key, value in raw.items() if key not in old or key in row}
            saved.update({key: value for key, value in row.items() if old.get(key) != value})
            output.append(saved)
        if _channel_data(self.path) != self.original:
            raise ValueError("监控配置已变更，请重新选择。")
        save_channels(output, self.path)


def save_channels(items: list[dict], path: Path | None = None) -> None:
    path = path or monitor_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(items, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(path)
