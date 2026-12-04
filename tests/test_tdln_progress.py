"""tdln checkpoints are a read-only hint, not a completion signal."""
import asyncio
from contextlib import closing
from pathlib import Path
import sqlite3
import threading

import pytest

from tgdl import tdln_progress as pg
from tgdl import disk_probe


def initialize(path, version=3):
    with closing(sqlite3.connect(path)) as db:
        db.execute(f"PRAGMA user_version = {version}")
        db.execute("""
            CREATE TABLE tasks(
                id TEXT PRIMARY KEY, namespace TEXT, kind TEXT, state TEXT,
                total_size INTEGER, destination TEXT, updated_at_ms INTEGER
            )
        """)
        db.execute("CREATE TABLE chunk_bitmaps(task_id TEXT PRIMARY KEY, total_size INTEGER, completed_bytes INTEGER)")
        db.commit()


def add(path, task, namespace, dest, *, total=100, written=10, updated=50, state="running"):
    with closing(sqlite3.connect(path)) as db:
        db.execute("INSERT INTO tasks VALUES(?,?,?,?,?,?,?)",
                   (task, namespace, "download", state, total, str(dest), updated))
        db.execute("INSERT INTO chunk_bitmaps VALUES(?,?,?)", (task, total, written))
        db.commit()


def test_read_only_exact_scope_and_waiting_state(tmp_path):
    db = tmp_path / "tdln.sqlite"
    target = tmp_path / "ours" / "payload.mp4"
    initialize(db)
    add(db, "old-attempt", "a", target, written=90, updated=5)
    add(db, "other-account", "b", target, written=70)
    add(db, "same-name-other-file", "a", tmp_path / "other" / target.name, written=80)
    add(db, "finished", "a", target, written=100, state="completed")
    add(db, "expected", "a", target, written=45, state="waiting_rate_limit")
    original = db.read_bytes()
    assert pg.read_sample(db, target, "a", 20, 100) == pg.Sample("expected", 45, 100, True)
    assert pg.read_sample(db, target, "b", 20, 100) == pg.Sample("other-account", 70, 100, False)
    assert pg.read_sample(db, target, "a", 20, 99) is None
    assert db.read_bytes() == original


def test_ambiguous_invalid_or_unsupported_record_is_not_reported(tmp_path):
    db = tmp_path / "tdln.sqlite"
    target = tmp_path / "payload.mp4"
    initialize(db)
    add(db, "good", "a", target)
    add(db, "duplicate", "a", target)
    add(db, "invalid", "a", target, written=150)
    assert pg.read_sample(db, target, "a", 20, None) is None
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("DELETE FROM tasks WHERE id='duplicate'")
        conn.commit()
    assert pg.read_sample(db, target, "a", 20, None).task == "good"
    other = tmp_path / "newer.sqlite"
    initialize(other, version=4)
    add(other, "good", "a", target)
    assert pg.read_sample(other, target, "a", 20, None) is None
    assert pg.read_sample(tmp_path / "absent", target, "a", 0, 100) is None
    assert not (tmp_path / "absent").exists()


def test_windows_path_aliases_without_opening_reported_paths():
    assert pg._key(r"\\?\C:\MEDIA\track\payload.mp4", windows=True) == pg._key(
        r"c:\media\track\payload.mp4", windows=True)
    assert pg._key(r"\\?\UNC\machine\share\track\payload.mp4", windows=True) == pg._key(
        r"\\machine\share\track\payload.mp4", windows=True)
    assert pg._key(r"track\payload.mp4", windows=True) is None


def test_speed_ignores_saved_bytes_resets_owner_wait_and_long_gap():
    rate = pg.SampleRate()
    def sample(task, written, waiting=False):
        return pg.Sample(task, written, 1000, waiting)

    assert rate.push(sample("resume", 600), 10) is None
    assert rate.push(sample("resume", 800), 11) == 200
    assert rate.push(sample("resume", 800, True), 12) is None
    assert rate.push(sample("resume", 810), 13) is None
    assert rate.push(sample("resume", 810), 14) == 0
    assert rate.push(sample("resume", 850), 20) is None
    assert rate.push(sample("resume", 5), 21) is None
    assert rate.push(sample("another", 30), 22) is None
    rate.reset()
    assert rate.push(sample("another", 60), 23) is None


def test_watch_handles_locked_database_and_does_not_turn_saved_bytes_into_speed(monkeypatch, tmp_path):
    attempts = iter([sqlite3.OperationalError("locked"), pg.Sample("saved", 60, 100, False),
                     pg.Sample("saved", 80, 100, False)])
    samples = []

    async def probe(*args, **kwargs):
        next_value = next(attempts)
        if isinstance(next_value, Exception):
            raise next_value
        return next_value

    async def scenario():
        observed = asyncio.Event()
        def report(*args):
            samples.append(args)
            if len(samples) == 2:
                observed.set()
        task = asyncio.create_task(pg.watch_transfer(tmp_path / "db", tmp_path / "file", "a", 0, 100,
                                                     report, interval=.02))
        try:
            await asyncio.wait_for(observed.wait(), 2)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(pg, "read_tdln_progress", probe)
    asyncio.run(scenario())
    assert samples[0] == (60, 100, False, None)
    assert samples[1][:3] == (80, 100, False) and samples[1][3] > 0


def test_slow_progress_disk_does_not_occupy_foreground_media_slots(tmp_path):
    unblock = threading.Event()
    starts = [threading.Event(), threading.Event()]

    def slow(index):
        starts[index].set()
        unblock.wait(5)

    async def scenario():
        tasks = [asyncio.create_task(disk_probe.read_tdln_progress(slow, i, path=tmp_path, dedupe=("test", i)))
                 for i in range(2)]
        try:
            async def entered():
                while not all(event.is_set() for event in starts):
                    await asyncio.sleep(.01)
            await asyncio.wait_for(entered(), 3)
            assert await asyncio.wait_for(disk_probe.read_disk(lambda: "healthy", path=tmp_path), 1) == "healthy"
        finally:
            unblock.set()
            await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(scenario())


def test_tdln_transfer_reports_checkpoint_speed_and_still_needs_receipt(monkeypatch, tmp_path):
    import time
    from tgdl import tdln_backend as backend
    from tests.test_tdln_backend import DATA, USER, Client, fixture

    settings, flow, msg, job = fixture(tmp_path)
    state_db = job.state / "tdln.sqlite"
    initialize(state_db)
    notice = None
    events = []
    async def watch(*args):
        await pg.watch_transfer(*args, interval=.04)

    async def run_child(exe, args, env, **kwargs):
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER}]
        add(state_db, "this-transfer", "default", job.payload, total=len(DATA),
            written=10, updated=time.time_ns() // 1_000_000)
        await asyncio.wait_for(notice.wait(), 2)
        notice.clear()
        with closing(sqlite3.connect(state_db)) as db:
            db.execute("UPDATE chunk_bitmaps SET completed_bytes=20")
            db.commit()
        while len(events) < 2 or events[-1][0] != 20:
            await asyncio.wait_for(notice.wait(), 2)
            notice.clear()
        # Progress alone must never satisfy the final download check.
        return True, {"skipped_deleted": 1}

    async def scenario():
        nonlocal notice
        notice = asyncio.Event()
        def report(*args):
            events.append(args)
            notice.set()
        async with job.staging(lambda: False):
            with pytest.raises(backend.TdlnError):
                await job.download(Client(msg), msg, flow, lambda: None, lambda *_: None, live_progress=report)
        count = len(events)
        await asyncio.sleep(.09)
        assert len(events) == count and not job.receipt.exists()

    monkeypatch.setattr(backend, "watch_transfer", watch)
    monkeypatch.setattr(backend, "_run", run_child)
    asyncio.run(scenario())
    assert events[0] == (10, len(DATA), False, None)
    assert events[-1][:3] == (20, len(DATA), False) and events[-1][3] > 0
