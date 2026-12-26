"""Application-owned, durable manual download batches.

Sources hand in immutable JSON descriptors and perform their own lookup. The
store deliberately does not know about Telegram entities or source modules.
Reading pending work at startup never schedules a transfer.
"""
from __future__ import annotations

import asyncio
from collections import defaultdict
from contextlib import asynccontextmanager, closing, contextmanager, nullcontext
from dataclasses import dataclass
import json
from pathlib import Path
import re
import shutil
import sqlite3
from uuid import uuid4

from tgdl.cache_budget import CacheProbeBusy, MIN_FREE_BYTES, _volume_key
from tgdl.disk_probe import finish_file_write, read_disk
from tgdl.errors import TGDLInputError
from tgdl.temp_cleanup import is_link_or_reparse_point

_STABLE_KEY = re.compile(r"[0-9a-f]{64}")
_BASENAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
_TRANSIENT_ADMISSION_WAIT = 15.0


@dataclass(frozen=True)
class JobBatch:
    key: str
    source: str
    account: str
    display: str
    payload: dict
    count: int


class ManualQueue:
    """Persist consent and recovery cursor independently of source success logs."""

    def __init__(self, path: Path):
        self.path = Path(path)

    @contextmanager
    def _db(self, *, write=False):
        try:
            if write:
                self.path.parent.mkdir(parents=True, exist_ok=True)
            if is_link_or_reparse_point(self.path.parent) or is_link_or_reparse_point(self.path):
                raise OSError("unsafe queue path")
            if not self.path.is_file() and not write:
                yield None
                return
            with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
                db.execute("PRAGMA foreign_keys=ON")
                if not write and not db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch'").fetchone():
                    yield None
                    return
                if write:
                    db.execute("BEGIN IMMEDIATE")
                    db.execute("""CREATE TABLE IF NOT EXISTS batch (
                        id TEXT PRIMARY KEY, source TEXT NOT NULL, account TEXT NOT NULL,
                        display TEXT NOT NULL, payload TEXT NOT NULL, total INTEGER NOT NULL,
                        cancelled INTEGER NOT NULL DEFAULT 0)""")
                    db.execute("""CREATE TABLE IF NOT EXISTS item (
                        batch_id TEXT NOT NULL REFERENCES batch(id), position INTEGER NOT NULL,
                        done INTEGER NOT NULL DEFAULT 0, basename TEXT, stable_key TEXT,
                        PRIMARY KEY(batch_id, position))""")
                    db.execute("""CREATE TABLE IF NOT EXISTS source_identity (
                        account TEXT NOT NULL, source TEXT NOT NULL, stable_key TEXT NOT NULL,
                        first_batch TEXT NOT NULL, first_position INTEGER NOT NULL, basename TEXT,
                        PRIMARY KEY(account,source,stable_key))""")
                    db.execute("CREATE INDEX IF NOT EXISTS batch_owner ON batch(account,cancelled)")
                yield db
        except (OSError, sqlite3.Error) as exc:
            raise TGDLInputError("下载队列不可用，请检查本地数据目录。") from exc

    def accept(self, source, account, display, payload, count, hints=None) -> JobBatch:
        if not (re.fullmatch(r"[a-z][a-z0-9_]{0,31}", source)
                and account and type(count) is int and count > 0):
            raise TGDLInputError("下载清单范围无效。")
        if hints is None:
            hints = ((None, None),) * count
        if (len(hints) != count or any(
                (identity is not None and (not isinstance(identity, str) or not _STABLE_KEY.fullmatch(identity)))
                or (base is not None and (not isinstance(base, str) or not _BASENAME.fullmatch(base)))
                for identity, base in hints)):
            raise TGDLInputError("下载文件标识无效。")
        key = uuid4().hex
        display = " ".join(str(display).replace("[", "").replace("]", "").split())[:80] or source
        encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        with self._db(write=True) as db:
            db.execute("INSERT INTO batch(id,source,account,display,payload,total) VALUES(?,?,?,?,?,?)",
                       (key, source, account, display, encoded, count))
            db.executemany("INSERT INTO item(batch_id,position,stable_key) VALUES(?,?,?)",
                           ((key, i, identity) for i, (identity, _base) in enumerate(hints)))
            db.executemany("INSERT OR IGNORE INTO source_identity VALUES(?,?,?,?,?,?)",
                           ((account, source, identity, key, i, base)
                            for i, (identity, base) in enumerate(hints) if identity is not None))
        return JobBatch(key, source, account, display, payload, count)

    def get(self, key, account) -> JobBatch | None:
        with self._db() as db:
            row = None if db is None else db.execute(
                "SELECT id,source,account,display,payload,total FROM batch "
                "WHERE id=? AND account=? AND cancelled=0", (key, account)
            ).fetchone()
        if row:
            try:
                data = json.loads(row[4])
                if not isinstance(data, dict):
                    raise ValueError
                return JobBatch(*row[:4], data, row[5])
            except (ValueError, TypeError) as exc:
                raise TGDLInputError("下载待办已损坏，请重新生成清单。") from exc
        return None

    def pending(self, account):
        with self._db() as db:
            return () if db is None else tuple(db.execute("""
                SELECT b.id,b.display,b.total,COUNT(i.position) FROM batch b
                JOIN item i ON i.batch_id=b.id AND i.done=0
                WHERE b.account=? AND b.cancelled=0 GROUP BY b.id ORDER BY b.rowid
            """, (account,)))

    def open_batches(self, account, sources):
        """(source, payload, unfinished positions) of every live batch; read only.

        Lets a source show what is still waiting, including after a restart,
        without keeping its own copy of the queue.
        """
        sources = tuple(sources)
        with self._db() as db:
            if db is None or not sources:
                return ()
            rows = db.execute(f"""
                SELECT b.source, b.payload, group_concat(i.position) FROM batch b
                JOIN item i ON i.batch_id=b.id AND i.done=0
                WHERE b.account=? AND b.cancelled=0 AND b.source IN ({",".join("?" * len(sources))})
                GROUP BY b.id ORDER BY b.rowid
            """, (account, *sources)).fetchall()
        result = []
        for source, payload, positions in rows:
            try:
                data = json.loads(payload)
            except ValueError:
                continue  # A damaged batch is reported by its own source when run.
            if isinstance(data, dict):
                result.append((source, data, tuple(int(p) for p in str(positions).split(","))))
        return tuple(result)

    def remaining(self, batch):
        with self._db() as db:
            return () if db is None else tuple(row[0] for row in db.execute("""
                SELECT i.position FROM item i JOIN batch b ON b.id=i.batch_id
                WHERE b.id=? AND b.account=? AND b.cancelled=0 AND i.done=0
                ORDER BY i.position
            """, (batch.key, batch.account)))

    def freeze_name(self, batch, position, proposed):
        if not isinstance(proposed, str) or not _BASENAME.fullmatch(proposed):
            raise TGDLInputError("下载保存名无效。")
        with self._db(write=True) as db:
            row = db.execute("""SELECT i.basename,i.stable_key FROM item i JOIN batch b ON b.id=i.batch_id
                WHERE b.id=? AND b.account=? AND b.source=? AND b.cancelled=0 AND i.position=?""",
                (batch.key, batch.account, batch.source, position)).fetchone()
            if row is None:
                raise TGDLInputError("下载待办已变更，请重新确认。")
            base, stable_key = row
            if stable_key:
                scope = batch.account, batch.source, stable_key
                owner = db.execute("""SELECT x.first_batch,x.first_position,x.basename,b.cancelled,i.done
                    FROM source_identity x JOIN batch b ON b.id=x.first_batch
                    JOIN item i ON i.batch_id=x.first_batch AND i.position=x.first_position
                    WHERE x.account=? AND x.source=? AND x.stable_key=?""", scope).fetchone()
                if owner is None:
                    raise TGDLInputError("下载待办的命名记录不可用。")
                first, first_position, registered, cancelled, done = owner
                if registered is None:
                    if (first, first_position) != (batch.key, position) and not (cancelled or done):
                        raise OrdinaryPaused("此媒体的旧待办还没有可验证的日期，请先继续原待办。")
                    db.execute("""UPDATE source_identity SET basename=?
                        WHERE account=? AND source=? AND stable_key=?""", (proposed, *scope))
                base = registered or proposed
            base = base or proposed
            if not isinstance(base, str) or not _BASENAME.fullmatch(base):
                raise TGDLInputError("下载待办的保存名无效。")
            db.execute("UPDATE item SET basename=? WHERE batch_id=? AND position=?", (base, batch.key, position))
            return base

    def completed(self, batch, position):
        with self._db(write=True) as db:
            db.execute("""UPDATE item SET done=1 WHERE batch_id=? AND position=?
                AND EXISTS(SELECT 1 FROM batch WHERE id=? AND account=?)""",
                (batch.key, position, batch.key, batch.account))

    def cancel(self, key, account):
        with self._db(write=True) as db:
            db.execute("UPDATE batch SET cancelled=1 WHERE id=? AND account=?", (key, account))


async def run_ordinary_items(items, transfer, *, concurrency, stopped=None, on_result=None, drain_errors=False):
    """Run a bounded stream of jobs, with source-neutral stop and cleanup."""
    if type(concurrency) is not int or concurrency < 1:
        raise ValueError("download concurrency must be positive")
    tasks = set()
    failed = None

    async def collect():
        nonlocal tasks, failed
        ready, tasks = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        outcomes = await asyncio.gather(*ready, return_exceptions=True)
        if on_result is not None:
            for outcome in outcomes:
                if not isinstance(outcome, BaseException):
                    on_result(outcome)
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                if not drain_errors:
                    raise outcome
                if failed is None:
                    failed = outcome

    try:
        async for item in items:
            while len(tasks) >= concurrency:
                await collect()
            if failed is not None or (stopped is not None and stopped()):
                break
            tasks.add(asyncio.create_task(transfer(item)))
        while tasks:
            await collect()
        if failed is not None:
            raise failed
    finally:
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


class OrdinaryPaused(TGDLInputError):
    """Keep ownership and unfinished rows without attempting a transfer."""


class _OrdinaryRace(OrdinaryPaused):
    """Another file occupied the lane between preflight and admission."""


class OrdinaryAdmission:
    """Source-neutral slot/volume permit and first-byte fence for one item."""

    def __init__(self, slots, account, fallback, file_key, check, *, volumes=None, progress=None):
        self.slots, self.account, self.fallback, self.file_key = slots, account, fallback, file_key
        self.check, self.volumes, self.progress = check, volumes, progress
        self.token = None
        self.started = self.attempt_started = False

    def workers(self):
        limit = self.slots.account_limit(self.account, self.fallback)
        if not self.slots.ordinary_capacity(self.account, limit):
            raise OrdinaryPaused("没有可用的普通下载名额，已保留清单，未占用实时名额。")
        return limit

    async def wait(self):
        def available():
            return self.slots.available(self.account, self.workers(), file_key=self.file_key)
        if not available() and self.progress:
            self.progress("正在等待普通下载名额，不占用实时名额。")
        while not available():
            self.check()
            await asyncio.sleep(0.2)

    def begin(self):
        self.check(self.started)
        if not self.attempt_started:
            if not self.slots.begin_manual_transport(self.token, self.account, self.workers(),
                                                     file_key=self.file_key):
                raise OrdinaryPaused("普通下载名额已变化，已暂停，请稍后重新确认。")
            self.started = self.attempt_started = True

    @asynccontextmanager
    async def hold(self, directory, size, cache, *, recheck):
        await recheck()
        budget = self.volumes.reserve(directory, size, cache=cache) if self.volumes else nullcontext()
        async with budget:
            self.check(self.started)
            self.token = self.slots.acquire(self.account, self.workers(), file_key=self.file_key)
            if self.token is None:
                error = _OrdinaryRace if self.volumes else OrdinaryPaused
                raise error("普通名额已被占用，未开始新文件，已保留待办。")
            try:
                yield recheck
            finally:
                self.slots.release(self.token)
                self.token = None

    async def watch(self, work):
        task = asyncio.create_task(work)
        try:
            while not task.done():
                await asyncio.wait({task}, timeout=0.2)
                if not task.done():
                    self.check(self.started)
            return task.result()
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)


@dataclass
class OrdinaryBatch:
    """The application claims positions and owns retry/space/ordering, not the source adapter."""

    positions: tuple[int, ...]
    downloaded: int = 0
    skipped: int = 0

    @property
    def remaining(self):
        return len(self.positions) - self.downloaded - self.skipped

    @classmethod
    async def load(cls, count, queue, batch):
        positions = await finish_file_write(queue.remaining, batch) if queue else tuple(range(count))
        if any(type(i) is not int or not 0 <= i < count for i in positions):
            raise TGDLInputError("下载待办已损坏，请重新生成清单。")
        return cls(positions)

    async def run(self, download, *, check, stopped, slots, account, fallback, queue=None, batch=None,
                  progress=None):
        async def items():
            for position in self.positions:
                yield position

        async def take(position):
            async def freeze(base):
                return await finish_file_write(queue.freeze_name, batch, position, base)

            if progress:
                progress(f"按清单下载，已保存 {self.downloaded}，已跳过 {self.skipped}，待处理 {self.remaining}")
            wait_until = None
            while True:
                check()
                try:
                    saved = await download(position, freeze if queue else None)
                    break
                except (_OrdinaryRace, CacheProbeBusy):
                    # No lane or cache reservation is retained after a failed
                    # attempt. Let real measurements finish without treating
                    # a briefly busy gate as a full SSD. Preserve the old
                    # explicit action behavior and real low-space failures.
                    if queue is None:
                        raise
                    now = asyncio.get_running_loop().time()
                    if wait_until is None:
                        wait_until = now + _TRANSIENT_ADMISSION_WAIT
                    if now >= wait_until:
                        raise
                    await asyncio.sleep(min(0.1, wait_until - now))
            if queue:
                await finish_file_write(queue.completed, batch, position)
            if saved:
                self.downloaded += 1
            else:
                self.skipped += 1

        configured = slots.account_limit(account, fallback)
        concurrency = max(1, slots.ordinary_capacity(account, configured)) if queue else 1
        await run_ordinary_items(items(), take, concurrency=max(1, min(8, concurrency)),
                                 stopped=stopped, drain_errors=bool(queue))


class DestinationSpaceBusy(TGDLInputError):
    """A file must stay pending rather than start beyond the volume budget."""


def _volume_free(directory):
    canonical = directory.resolve(strict=True)
    return _volume_key(canonical), shutil.disk_usage(canonical).free


class DestinationBudget:
    """Reserve destination bytes by actual volume, not drive spelling.

    The existing native SSD staging budget still owns the SSD reservation.
    If staging is on the destination volume, reserve both copies here until
    the native publication finishes (conservative when it can hard-link).
    """

    def __init__(self):
        self._held = defaultdict(int)
        self._locks = defaultdict(asyncio.Lock)

    @asynccontextmanager
    async def reserve(self, directory, size, *, cache=None):
        volume, _ = await read_disk(_volume_free, directory)
        cache_volume = (await read_disk(_volume_free, cache.root))[0] if cache is not None else None
        allowance = size * (2 if cache_volume == volume else 1)
        async with self._locks[volume]:
            current, free = await read_disk(_volume_free, directory)
            if current != volume:
                raise DestinationSpaceBusy("下载目录所在卷已变更，请重新确认。")
            if free < MIN_FREE_BYTES + self._held[volume] + allowance:
                raise DestinationSpaceBusy(f"下载盘空间不足，已保留待办。至少保留 {MIN_FREE_BYTES // 2**30} GiB。")
            self._held[volume] += allowance
        try:
            yield
        finally:
            # No I/O or await: releasing even a cancelled holder is immediate.
            self._held[volume] -= allowance
            if not self._held[volume]:
                self._held.pop(volume, None)
