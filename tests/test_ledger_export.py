"""Read the real ledger, without changing source databases or legacy log accounting."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import uuid
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgdl import download_ledger as ledger, downloader, ledger_export as report
from tgdl.history import DownloadHistory
from tests.test_download_ledger import Publication

MAIN = "tgdl_download_history.sqlite3"
RUN_A = "a" * 32
RUN_B = "b" * 32
START = report.parse_utc_ms("2026-12-26T23:00:00+08:00")
MIDNIGHT = report.parse_utc_ms("2026-12-27T00:00:00+08:00")
END = report.parse_utc_ms("2026-12-27T01:00:00+08:00")


def _rows(result, type_):
    return [row for row in result.rows if row["type"] == type_]


def _read_file(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _journal(root, *, area="main", index=1):
    if area == "main":
        path = root / MAIN
    else:
        folder = root / "bots" / "history" if area == "current" else root / "miaomiao"
        path = folder / f"downloads-{index:064x}.sqlite3"
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(DownloadHistory(path)):
        pass
    return path


def _receipt(*, token=None, run=RUN_A, occurred=START, recorded=None, account="main",
             size=117_801, peer=77, mid=1, source_kind="realtime", source_id=99,
             engine="native_direct", resumed=None, label="合成频道"):
    # Synthetic receipt data for conflict/overflow scenarios impractical to
    # produce on disk. Physical publication is separately exercised below.
    token = token or uuid.uuid4().hex
    return (token, run, account, "测试账号", source_kind, source_id, label,
            peer, mid, None, engine, size, resumed, occurred,
            START if recorded is None else recorded, run)


def _insert(path, rows):
    with closing(sqlite3.connect(path)) as db, db:
        db.executemany("INSERT INTO download_completion_events VALUES (" + ",".join("?" for _ in report._EVENT) + ")", rows)


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class _FakePayload:
    def __init__(self, size):
        self.payload = b"x" * size
        self.calls = 0

    async def download_media(self, target, *, file, progress_callback):
        self.calls += 1
        Path(file).write_bytes(self.payload)
        return Path(file)


def test_actual_publications_old_log_rounding_midnight_and_recovery(tmp_path, monkeypatch):
    root = tmp_path / "data"
    root.mkdir()
    dest = tmp_path / "media"
    dest.mkdir()
    original = []
    sizes = [117_801, 1_049_677, 11_342, 32]
    with closing(DownloadHistory(root / MAIN)) as h:
        for i, (size, timestamp) in enumerate(zip(sizes, (START, MIDNIGHT - 1, MIDNIGHT, END)), 1):
            run, account = (RUN_A, "main") if i < 3 else (RUN_B, "other")
            monkeypatch.setattr(ledger, "_RUN_ID", run)
            monkeypatch.setattr(ledger, "_now_ms", lambda t=timestamp: t)
            client = _FakePayload(size)
            claim = h.try_claim(account, 77, i, manual_link=True)
            msg = SimpleNamespace(id=i, media=SimpleNamespace(
                document=SimpleNamespace(size=size, mime_type="video/mp4")))
            stats = downloader.DownloadStats()
            path = asyncio.run(downloader._download_one(
                client, msg, dest, f"media-{i}", skip_existing=True, stats=stats,
                history=h, peer_id=77, account_id=account, claim_token=claim,
                on_saved=original.append,
                completion_context=ledger.completion_source(account, "realtime", 99, "频道快照")))
            assert path.read_bytes() == client.payload and client.calls == stats.saved == 1
            assert h.contains(77, i)
    # Original event remains unknown-time after real verified crash recovery
    # under a different simulated producer process.
    stage = tmp_path / "recovery"
    stage.mkdir()
    p = Publication(stage)
    p.db = root / MAIN
    monkeypatch.setattr(ledger, "_RUN_ID", RUN_A)
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            assert p.step(h, claim)[0] == "prepared"
            assert p.step(h, claim, link=True, defer_commit=True)[0] == "linked"
        h.release_claim("main", 42, 1, token=claim)
    monkeypatch.setattr(ledger, "_RUN_ID", RUN_B)
    with closing(DownloadHistory(p.db)) as h:
        assert h.recover_local_realtime_publications() == [(42, 1)]

    (root / "logs").mkdir()
    oldlog = root / "logs" / "runtime-2026-12-26.log"
    oldlog.write_text("\n".join(original), encoding="utf-8")
    assert len(original) == 4
    # Actual on_saved strings use one decimal, so the old observed sum differs
    # from exact bytes. Check each individual rendered value, not invented logs.
    rendered = []
    for line, size in zip(original, sizes):
        match = re.search(r"\[下载完成\].*? \| ([\d.]+) (B|KiB|MiB) \|", line)
        assert match and f" | {downloader.format_transfer_size(size)} | " in line
        rendered.append(Decimal(match[1]) * {"B": 1, "KiB": 1024, "MiB": 1024**2}[match[2]])
    assert sum(rendered[:3]) != sum(sizes[:3])
    source_hash, log_hash = _sha(p.db), _sha(oldlog)
    output = report.export_report(root, START, END)
    header, *events = _read_file(output)
    assert header["coverage"] == "partial" and header["window"]["observed_count"] == 3
    assert header["window"]["saved_bytes"] == sum(sizes[:3])
    assert [x["saved_bytes"] for x in events if x["type"] == "event"] == sizes[:3]
    assert [g["saved_bytes"] for g in header["window"]["by_utc_hour"]] == [sum(sizes[:2]), sizes[2]]
    assert [(g["account_id"], g["saved_bytes"]) for g in header["window"]["by_account"]] == [
        ("main", sum(sizes[:2])), ("other", sizes[2])]
    assert header["observed_producer_runs"] == [RUN_A, RUN_B]
    [unknown] = [x for x in events if x["type"] == "unknown_time_event"]
    assert unknown["occurred_ms"] is None and unknown["run_id"] == RUN_A
    assert unknown["recorded_run_id"] == RUN_B and unknown["saved_bytes"] == p.size
    assert header["unknown_time"]["saved_bytes"] == p.size
    selected = report.read_report(root, START, MIDNIGHT, run_id=RUN_A)
    assert selected.header["window"]["saved_bytes"] == sum(sizes[:2])
    assert len(_rows(selected, "unknown_time_event")) == 1
    other = report.read_report(root, START, END, run_id=RUN_B)
    assert other.header["window"]["saved_bytes"] == sizes[2] and not _rows(other, "unknown_time_event")
    assert report.export_report(root, START, END) != output
    assert _sha(p.db) == source_hash and _sha(oldlog) == log_hash
    assert "media-1" not in output.read_text(encoding="utf-8")
    assert str(tmp_path) not in output.read_text(encoding="utf-8")


def test_real_active_wal_snapshot_and_independent_ro_checks(tmp_path):
    path = _journal(tmp_path)
    with closing(sqlite3.connect(path)) as writer:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        writer.execute("PRAGMA wal_autocheckpoint=0")
        before = _sha(path)
        first, second = _receipt(), _receipt(mid=2, size=9)
        writer.execute("INSERT INTO download_completion_events VALUES (" + ",".join("?" for _ in first) + ")", first)
        writer.commit()
        wal = path.with_name(path.name + "-wal")
        assert wal.stat().st_size > 0 and _sha(path) == before
        wal_hash = _sha(wal)
        writer.execute("INSERT INTO download_completion_events VALUES (" + ",".join("?" for _ in second) + ")", second)
        with report._snapshot(path) as (reader, _, _):
            assert reader.execute("PRAGMA query_only").fetchone() == (1,)
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                reader.execute("DELETE FROM download_completion_events")
            assert reader.execute("SELECT count(*) FROM download_completion_events").fetchone() == (1,)
            # Writer commits while a real reader snapshot is active.
            writer.commit()
            assert reader.execute("SELECT count(*) FROM download_completion_events").fetchone() == (1,)
        result = report.read_report(tmp_path, START, END)
        assert result.header["window"]["saved_bytes"] == first[11] + second[11]
        assert _sha(path) == before and _sha(wal) != wal_hash
        stable = _sha(wal)
        report.export_report(tmp_path, START, END)
        assert _sha(path) == before and _sha(wal) == stable


def test_bot_whitelist_duplicate_and_conflict_outside_requested_window_or_run(tmp_path):
    main = _journal(tmp_path)
    current = _journal(tmp_path, area="current")
    legacy = _journal(tmp_path, area="legacy")
    duplicate = _receipt(source_kind="bot", account="bot_account", engine="tdln", resumed=17)
    conflict = _receipt(size=11)
    same_logical_other_token = _receipt(size=13)
    outwindow = list(conflict)
    outwindow[13] = END
    outwindow[1] = RUN_B
    _insert(main, [conflict, same_logical_other_token])
    _insert(current, [duplicate])
    _insert(legacy, [duplicate, tuple(outwindow)])
    # Unrelated session/DB-shaped filenames MUST NOT be opened.
    irrelevant = current.parent / "downloads-not-a-scope.sqlite3"
    irrelevant.write_text("not sqlite", encoding="utf-8")
    result = report.read_report(tmp_path, START, END, run_id=RUN_A)
    assert result.header["readable_journals"] == 3
    assert result.header["duplicate_event_observations"] == 1
    assert result.header["conflicted_publication_ids"] == 1
    [ambiguous] = _rows(result, "conflict")
    assert ambiguous["publication_id"] == conflict[0]
    assert {x["publication_id"] for x in _rows(result, "event")} == {duplicate[0], same_logical_other_token[0]}
    assert result.header["window"]["saved_bytes"] == duplicate[11] + 13
    [bot] = [x for x in _rows(result, "event") if x["source_kind"] == "bot"]
    assert bot["resumed_payload_bytes"] == 17 and bot["saved_bytes"] == duplicate[11]
    assert len(bot["journals"]) == 2
    assert all(j["token_check"] == "ok" for j in result.header["journals"])
    assert "network_bytes" not in bot
    assert "downloads-" not in "".join(result.json_lines())


def test_distinct_real_tokens_and_exact_sum_beyond_sqlite_integer(tmp_path):
    path = _journal(tmp_path)
    top = 2**63 - 1
    rows = [_receipt(size=top), _receipt(size=top)]  # exact same logical message
    _insert(path, rows)
    with closing(sqlite3.connect(path)) as db:
        with pytest.raises(sqlite3.OperationalError, match="integer overflow"):
            db.execute("SELECT SUM(saved_bytes) FROM download_completion_events").fetchone()
    result = report.read_report(tmp_path, START, END)
    assert result.header["window"]["observed_count"] == 2
    assert result.header["window"]["saved_bytes"] == 2 * top
    output = report.export_report(tmp_path, START, END)
    assert _read_file(output)[0]["window"]["saved_bytes"] == 18_446_744_073_709_551_614


def test_missing_bad_legacy_and_future_schema_are_not_proven_zero(tmp_path):
    empty = report.read_report(tmp_path, START, END)
    assert empty.header["coverage_state"] == "no_readable_journal"
    assert empty.header["window"] is None
    assert empty.header["journals"][0]["status"] == "missing"
    assert all(row["status"] == "missing" for row in empty.header["bot_locations"])
    main = tmp_path / MAIN
    main.write_bytes(b"malformed sqlite")
    old = _journal(tmp_path, area="legacy")
    preview = _journal(tmp_path, area="current")
    future = _journal(tmp_path, area="current", index=2)
    with closing(sqlite3.connect(old)) as db, db:
        db.execute("DROP TABLE download_ledger_schema")
    with closing(sqlite3.connect(preview)) as db, db:
        db.execute("ALTER TABLE download_event_intent DROP COLUMN invalid")
    with closing(sqlite3.connect(future)) as db, db:
        db.execute("UPDATE download_ledger_schema SET version=99")
    result = report.read_report(tmp_path, START, END)
    assert {j["status"] for j in result.header["journals"]} == {
        "unreadable", "schema_missing", "schema_incompatible", "schema_unsupported"}
    assert result.header["window"] is None
    main.unlink()
    _journal(tmp_path)
    result = report.read_report(tmp_path, START, END)
    assert result.header["coverage_state"] == "observed_partial"
    assert result.header["window"]["observed_count"] == 0
    assert result.header["coverage"] == "partial"


def test_real_orphan_pending_invalid_and_legacy_evidence_not_completions(tmp_path, monkeypatch):
    root = tmp_path / "data"
    root.mkdir()
    monkeypatch.setattr(ledger, "_RUN_ID", RUN_A)
    p = Publication(tmp_path)
    p.db = root / MAIN
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            assert p.step(h, claim)[0] == "prepared"
            pending = report.read_report(root, START, END)
            [state] = _rows(pending, "unconfirmed_intent")
            assert state["relation"] == "pending" and not state["invalid"]
            assert pending.header["window"]["observed_count"] == 0
            with h._connection:
                for table in ("download_completion_events", "download_completion_gaps"):
                    h._connection.execute(f"CREATE TRIGGER deny_{table} BEFORE INSERT ON {table} "
                                          "BEGIN SELECT RAISE(ABORT, 'test'); END")
            assert p.step(h, claim, link=True)[0] == "finished"
        assert h.contains(42, 1)
        [orphan] = _rows(report.read_report(root, START, END), "unconfirmed_intent")
        assert orphan["relation"] == "orphan" and orphan["publication_id"] == p.token
        with h._connection as db:
            db.execute("UPDATE download_event_intent SET invalid=1")
            token = uuid.uuid4().hex
            db.execute("INSERT INTO realtime_publication VALUES (?,?,?,?,?,?,?)",
                       (33, 9, token, "main", "video", "/synthetic/private/path", "x"))
            db.execute("DROP TRIGGER deny_download_completion_gaps")
            ledger.record_gap(db, "missing_publication_metadata", None, 33, 9, "main")
    result = report.read_report(root, START, END, run_id=RUN_A)
    assert result.header["window"]["observed_count"] == 0
    states = {row["relation"]: row for row in _rows(result, "unconfirmed_intent")}
    assert states["orphan"]["invalid"]
    assert states["native_without_metadata"]["run_id"] is None
    assert states["native_without_metadata"]["publication_id"] == token
    [gap] = _rows(result, "gap")
    assert gap["run_id"] is None and gap["reason"] == "missing_publication_metadata"
    assert "/synthetic/private/path" not in "".join(result.json_lines())
    selected = report.read_report(root, START, END, run_id=RUN_B)
    assert {x["relation"] for x in _rows(selected, "unconfirmed_intent")} == {"native_without_metadata"}
    assert len(_rows(selected, "gap")) == 1


def _symlink(link, target, *, directory=False):
    try:
        link.symlink_to(target, target_is_directory=directory)
    except (OSError, NotImplementedError):
        pytest.skip("Creating links requires OS privilege")


@pytest.mark.parametrize("which", ["main", "wal", "bot_dir", "bot_file", "root", "logs"])
def test_link_paths_are_not_followed(tmp_path, which):
    outside = tmp_path / "outside"
    outside.mkdir()
    actual = _journal(outside)
    _insert(actual, [_receipt()])
    root = tmp_path / "data"
    if which == "root":
        _symlink(root, outside, directory=True)
    else:
        root.mkdir()
        if which == "main":
            _symlink(root / MAIN, actual)
        elif which == "wal":
            path = _journal(root)
            _symlink(path.with_name(path.name + "-wal"), actual)
        elif which == "bot_dir":
            (root / "bots").mkdir()
            _symlink(root / "bots" / "history", outside, directory=True)
        elif which == "bot_file":
            folder = root / "miaomiao"
            folder.mkdir()
            _symlink(folder / f"downloads-{1:064x}.sqlite3", actual)
        elif which == "logs":
            _symlink(root / "logs", outside, directory=True)
    before = _sha(actual)
    result = report.read_report(root, START, END)
    assert not _rows(result, "event")
    if which != "logs":
        statuses = result.header["journals"] + result.header["bot_locations"]
        assert any(x["status"] == "unsafe_path" for x in statuses)
    if which in {"root", "logs"}:
        with pytest.raises(ValueError, match="safely write"):
            report.export_report(root, START, END)
    assert _sha(actual) == before and not list(outside.glob("*.jsonl"))


def test_atomic_output_failure_preserves_legacy_files_and_earlier_report(tmp_path, monkeypatch):
    _journal(tmp_path)
    first = report.export_report(tmp_path, START, END)
    before = _sha(first)
    oldlog = first.parent / "runtime-2026-12-26.log"
    oldlog.write_bytes(b"actual old log")
    def failed(*_):
        raise OSError("synthetic disk failure")
    monkeypatch.setattr(report.os, "replace", failed)
    with pytest.raises(ValueError, match="complete download ledger"):
        report.export_report(tmp_path, START, END)
    assert _sha(first) == before and oldlog.read_bytes() == b"actual old log"
    assert set(first.parent.iterdir()) == {first, oldlog}


@pytest.mark.parametrize("entry", ["cli", "gui_main"])
def test_cli_in_fresh_process_never_initializes_or_migrates_profile(tmp_path, entry):
    # Import-time config.DATA_DIR would invoke prepare_data_dir before dispatch.
    # Real CLI entry, with a portable legacy profile waiting to be imported.
    exe = tmp_path / "application"
    exe.mkdir()
    (exe / "portable.flag").touch()
    (exe / ".env").write_text("TELEGRAM_API_HASH=synthetic-only", encoding="utf-8")
    legacy = exe / "_internal"
    legacy.mkdir()
    old = _journal(legacy)
    _insert(old, [_receipt()])
    data = exe / "data"
    data.mkdir()
    old_hash = _sha(old)
    source = """
import sys
from pathlib import Path
import tgdl.paths as paths
root = Path(sys.argv[1])
entry = sys.argv[2]
if entry == 'gui_main':
    sys.frozen = True
    sys.executable = str(root / 'TelegramDownloader.exe')
else:
    paths.executable_dir = lambda: root
def forbidden():
    raise AssertionError('profile migration invoked')
paths.prepare_data_dir = forbidden
sys.argv = ['tgdl', 'ledger-export', '--start', '2026-12-26T23:00+08:00',
            '--end', '2026-12-27T01:00+08:00']
if entry == 'gui_main':
    import runpy
    sys.stdout = None  # PyInstaller's windowed entry point has no console.
    runpy.run_path('packaging/gui_main.py', run_name='__main__')
else:
    from tgdl.cli import main
    main()
assert not any(x in sys.modules for x in ('tgdl.config', 'tgdl.client', 'tgdl.downloader', 'tgdl.history', 'tgdl.gui'))
"""
    result = subprocess.run([sys.executable, "-c", source, str(exe), entry], check=False,
                            capture_output=True, text=True, timeout=15,
                            env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
    assert result.returncode == 0, result.stderr
    if entry == "cli":
        assert "partial coverage" in result.stdout
    [output] = list((data / "logs").glob("*.jsonl"))
    assert _read_file(output)[0]["window"] is None
    assert list(data.iterdir()) == [data / "logs"]
    assert _sha(old) == old_hash and not (data / MAIN).exists()


@pytest.mark.parametrize("value", ["2026-12-26", "2026-12-26T12:00", "2026-12-26T12:00:00.0001Z",
                                  "2026-02-30T00:00Z", "1970-01-01T00:00+08:00",
                                  "2026-12-27T00:00+08:60", "2026-12-27T00:00+08:99",
                                  "2026-12-27T00:00+00:60", "2026-12-27T00:00-00:60",
                                  "2026-12-27T00:00+23:60", "2026-12-27T00:00+24:00",
                                  "2026-12-27T00:00-24:00", "2026-12-27T24:00Z",
                                  "2026-12-27T00:00:60Z", "9999-12-31T23:59:59.999-00:01"])
def test_timestamp_validation(value):
    with pytest.raises(ValueError):
        report.parse_utc_ms(value)


def test_exact_millisecond_conversion_and_invalid_interval(tmp_path):
    assert MIDNIGHT - START == END - MIDNIGHT == 3_600_000
    assert report.parse_utc_ms("2026-12-26T23:59:59.999+08:00") == MIDNIGHT - 1
    assert report.parse_utc_ms("2026-12-26T16:00:00.000Z") == MIDNIGHT
    assert report.parse_utc_ms("2026-12-26T16:00Z") == MIDNIGHT
    assert report.parse_utc_ms("2026-12-26T16:00:00.1Z") == MIDNIGHT + 100
    assert report.parse_utc_ms("2026-12-26T16:00:00.01Z") == MIDNIGHT + 10
    assert report.parse_utc_ms("2026-12-27T00:00:00.1+08:00") == MIDNIGHT + 100
    assert report.parse_utc_ms("2026-12-26T15:00:00.01-01:00") == MIDNIGHT + 10
    assert report.parse_utc_ms("1970-01-01T23:59+23:59") == 0
    assert report.parse_utc_ms("9999-12-31T23:59:59.999Z") == report._MAX_DATETIME_MS
    for start, end in ((END, START), (START, START), (False, START), (0, 2**63-1)):
        with pytest.raises(ValueError):
            report.read_report(tmp_path, start, end)
    with pytest.raises(ValueError):
        report.read_report(tmp_path, START, END, run_id="latest")


def test_real_bot_journal_read_export_and_exact_backup_dedup(tmp_path, monkeypatch):
    from tests.test_bot_queue import Session, _msg, queue

    root = tmp_path / "state"
    monkeypatch.setattr(queue, "data_dir", lambda: root)
    monkeypatch.setattr(queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 4))
    monkeypatch.setattr(ledger, "_RUN_ID", RUN_A)
    monkeypatch.setattr(ledger, "_now_ms", lambda: START)
    session = Session(tmp_path)
    ticket = session.ticket(_msg(9, 400))
    assert session.run(ticket) == queue.DownloadReport(1, 0, 0, 0)
    [live] = (root / "bots" / "history").glob("downloads-*.sqlite3")
    legacy = root / "miaomiao" / live.name
    legacy.parent.mkdir()
    with closing(sqlite3.connect(live.as_uri() + "?mode=ro", uri=True)) as src, closing(sqlite3.connect(legacy)) as dst:
        src.backup(dst)
    result = report.read_report(root, START, END, run_id=RUN_A)
    [event] = _rows(result, "event")
    assert event["source_kind"] == "bot" and event["source_id"] == 777
    assert event["peer_id"] == 777 and event["message_id"] == 9 and event["bot_media_id"] == 400
    assert event["saved_bytes"] == 4 and event["run_id"] == RUN_A
    assert result.header["duplicate_event_observations"] == 1 and result.header["window"]["observed_count"] == 1
    assert not (root / MAIN).exists()
    output = "".join(result.json_lines())
    assert "private-caption" not in output and "private-reference" not in output
    assert live.name not in output


def test_malformed_selected_row_is_not_a_counted_receipt(tmp_path):
    path = _journal(tmp_path)
    bad = list(_receipt())
    bad[11] = 5.25
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA ignore_check_constraints=ON")
        db.execute("INSERT INTO download_completion_events VALUES (" + ",".join("?" for _ in bad) + ")", bad)
    result = report.read_report(tmp_path, START, END)
    assert result.header["window"]["observed_count"] == 0
    assert result.header["journals"][0]["invalid_rows"] == 1
    [conflict] = _rows(result, "conflict")
    assert conflict["publication_id"] == bad[0] and conflict["reasons"] == ["invalid_event"]


def test_real_later_snapshot_change_is_excluded_not_a_new_window_event(tmp_path, monkeypatch):
    from contextlib import contextmanager

    main = _journal(tmp_path)
    _journal(tmp_path, area="current")
    row = _receipt()
    _insert(main, [row])
    old_snapshot = report._snapshot
    visits = 0

    @contextmanager
    def snapshots(path):
        nonlocal visits
        if path == main:
            visits += 1
            if visits == 2:
                # An actual DB commit between independent snapshot passes.
                with closing(sqlite3.connect(main)) as db, db:
                    db.execute("UPDATE download_completion_events SET occurred_ms=? WHERE publication_id=?",
                               (END, row[0]))
        with old_snapshot(path) as snap:
            yield snap

    monkeypatch.setattr(report, "_snapshot", snapshots)
    result = report.read_report(tmp_path, START, END)
    assert visits == 2
    assert not _rows(result, "event")
    [conflict] = _rows(result, "conflict")
    assert conflict["publication_id"] == row[0] and "snapshot_changed" in conflict["reasons"]


def test_frozen_default_gui_and_build_probe_still_dispatch_original_functions(monkeypatch):
    import runpy

    calls = []
    monkeypatch.setitem(sys.modules, "tgdl.gui", SimpleNamespace(run_gui=lambda: calls.append("gui")))
    monkeypatch.setitem(sys.modules, "tgdl.build_runtime", SimpleNamespace(
        run_build_probe=lambda: calls.append("probe") or 17))
    monkeypatch.setattr(sys, "argv", ["TelegramDownloader.exe"])
    runpy.run_path("packaging/gui_main.py", run_name="__main__")
    assert calls == ["gui"]
    monkeypatch.setattr(sys, "argv", ["TelegramDownloader.exe", "--build-runtime-report"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_path("packaging/gui_main.py", run_name="__main__")
    assert exc.value.code == 17 and calls == ["gui", "probe"]
    monkeypatch.setattr(sys, "argv", ["TelegramDownloader.exe", "--build-runtime-report", "extra"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_path("packaging/gui_main.py", run_name="__main__")
    assert exc.value.code == 1 and calls == ["gui", "probe"]
