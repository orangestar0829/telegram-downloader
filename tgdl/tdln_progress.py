"""Read-only progress for tdln v0.1.6. Never controls or confirms a transfer."""
from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import dataclass
import ntpath
import os
from pathlib import Path
import sqlite3
import time

from tgdl.disk_probe import read_tdln_progress

_SCHEMA = 3
_INTERVAL = 0.75
_MAX_GAP = 3


@dataclass(frozen=True)
class Sample:
    task: str
    written: int
    total: int
    waiting: bool


def _key(path: str, *, windows: bool):
    # Normalize only normal Windows DOS and UNC aliases emitted by Rust.
    if windows:
        lower = path.lower()
        if lower.startswith("\\\\?\\unc\\"):
            path = "\\\\" + path[8:]
        elif lower.startswith("\\\\?\\") and len(path) > 6 and path[5:7] == ":\\":
            path = path[4:]
        if not ntpath.isabs(path):
            return None
        return ntpath.normcase(ntpath.normpath(path))
    return os.path.normpath(path) if os.path.isabs(path) else None


def read_sample(database: Path, destination: Path, namespace: str,
                since_ms: int, expected_size: int | None, media_matches=None) -> Sample | None:
    windows = os.name == "nt"
    if not database.is_file() or database.is_symlink():
        return None
    allowed = {_key(str(destination), windows=windows)}
    if windows:
        try:
            allowed.add(_key(str(destination.parent.resolve() / destination.name), windows=True))
        except (OSError, RuntimeError):
            pass
    allowed.discard(None)

    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=.08)) as db:
        if db.execute("PRAGMA user_version").fetchone() != (_SCHEMA,):
            return None
        # Filter by this attempt's start. A stale Running row can survive a
        # kill, but tdln updates the task when it actually attaches/resumes it.
        states = "('running','waiting_rate_limit','failed')" if media_matches else "('running','waiting_rate_limit')"
        variant = "t.media_json" if media_matches else "NULL"
        rows = db.execute(f"""
            SELECT t.id, t.destination, t.total_size, b.total_size, b.completed_bytes, t.state, {variant}
            FROM tasks t JOIN chunk_bitmaps b ON b.task_id = t.id
            WHERE t.namespace=? AND t.kind='download'
              AND t.state IN {states}
              AND t.updated_at_ms>=?
            ORDER BY t.updated_at_ms DESC LIMIT 128
        """, (namespace, since_ms))
        matches = []
        for task, target, total, bitmap_total, written, state, raw_media in rows:
            if (not isinstance(task, str) or not isinstance(target, str)
                    or _key(target, windows=windows) not in allowed
                    or type(total) is not int or type(written) is not int
                    or not 0 <= written <= total or total <= 0 or bitmap_total != total
                    or expected_size is not None and total != expected_size
                    or media_matches is not None and not media_matches(raw_media)):
                continue
            matches.append(Sample(task, written, total, state == "waiting_rate_limit"))
            if len(matches) > 1:
                return None  # Never attribute progress from an ambiguous owner.
    return matches[0] if matches else None


class SampleRate:
    def __init__(self):
        self.previous: tuple[Sample, float] | None = None

    def reset(self):
        self.previous = None

    def push(self, sample: Sample, now: float) -> float | None:
        previous, self.previous = self.previous, (sample, now)
        if previous is None or sample.waiting:
            return None
        baseline, before = previous
        delta = now - before
        if (baseline.waiting or baseline.task != sample.task or baseline.total != sample.total
                or baseline.written > sample.written or not 0 < delta <= _MAX_GAP):
            return None
        return (sample.written - baseline.written) / delta


async def watch_transfer(database: Path, destination: Path, namespace: str, since_ms: int,
                         expected_size: int | None, progress, *, interval=_INTERVAL):
    rate = SampleRate()
    dedupe = ("tdln-progress", namespace, destination, since_ms)
    while True:
        try:
            sample = await read_tdln_progress(
                read_sample, database, destination, namespace, since_ms, expected_size,
                path=database, dedupe=dedupe,
            )
        except (OSError, sqlite3.Error):
            sample = None
        if sample is None:
            # A transient database error must not invent progress or stop the
            # download. Clear the rate baseline; the GUI expires stale speed.
            rate.reset()
        else:
            progress(sample.written, sample.total, sample.waiting, rate.push(sample, time.monotonic()))
        await asyncio.sleep(interval)
