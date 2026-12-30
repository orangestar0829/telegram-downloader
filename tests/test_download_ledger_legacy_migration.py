"""Actual SQLite migration of the original, pre-versioned preview schema."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import os
import sqlite3
import threading
import uuid

import pytest

from tests.test_download_ledger import Publication
from tgdl import download_ledger as ledger, ledger_export
from tgdl.history import DownloadHistory, PendingMedia

# From pre-versioned preview faebe221, not the migration implementation's DDL.
OLD_SQL = """
CREATE TABLE IF NOT EXISTS download_event_intent (
    peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
    publication_id TEXT NOT NULL, run_id TEXT NOT NULL,
    source_kind TEXT NOT NULL, saved_bytes INTEGER NOT NULL CHECK(saved_bytes>0),
    PRIMARY KEY (peer_id, message_id)
);
CREATE TABLE IF NOT EXISTS download_completion_events (
    publication_id TEXT PRIMARY KEY NOT NULL,
    occurred_ms INTEGER,
    run_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    source_kind TEXT NOT NULL,
    peer_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    saved_bytes INTEGER NOT NULL CHECK(saved_bytes>0)
);
CREATE INDEX IF NOT EXISTS download_events_occurred_idx
    ON download_completion_events(occurred_ms);
CREATE INDEX IF NOT EXISTS download_events_run_idx
    ON download_completion_events(run_id, occurred_ms);
CREATE TRIGGER IF NOT EXISTS download_event_retire_intent
AFTER DELETE ON realtime_publication
BEGIN
    DELETE FROM download_event_intent
    WHERE peer_id=OLD.peer_id AND message_id=OLD.message_id;
END;
"""
INTENT = "download_event_intent"
EVENT = "download_completion_events"
GAP = "download_completion_gaps"
MARKER = "download_ledger_schema"
OLD_TRIGGER = "download_event_retire_intent"
NOW = 1_798_035_200_001


def rows(db, table):
    return db.execute(f'SELECT * FROM "{table}" ORDER BY 1,2').fetchall()


def catalog(db):
    return db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name").fetchall()


def make_old(root, *, polluted=True):
    """Construct real legacy tables over the unchanged original business journal."""
    p = Publication(root)
    p.db = root / "tgdl_download_history.sqlite3"
    old_source = root / "old_staged"
    old_source.write_bytes(b"old pending publication")
    old_target = root / "old_published.mp4"
    old_job = PendingMedia(77, 9, "", "", "video", "old")
    old_token = uuid.uuid4().hex
    # Real business journal prepares and links a file before a simulated crash.
    with closing(DownloadHistory(p.db)) as h:
        claim = h.try_claim("main", 77, 9, manual_link=True)
        identity = h.publication_source_identity(old_source, old_source.stat().st_size)
        with h.publication_owner(old_token):
            def step(link):
                return h.finish_realtime_publication_step(
                    old_job, "main", None, "video", old_token, old_source, identity,
                    h.realtime_publication_state(77, 9),
                    pending_path=old_target if link else None, candidate=None if link else old_target,
                    recovered=None, existing=None, publish=os.link, claim_token=claim, defer_commit=True,
                )
            assert step(False)[0] == "prepared"
            assert step(True)[0] == "linked"
        h.release_claim("main", 77, 9, token=claim)
    with closing(sqlite3.connect(p.db)) as db, db:
        db.execute(f"DROP TABLE {INTENT}")
        db.execute(f"DROP TABLE {EVENT}")
        if not polluted:
            db.execute(f"DROP TABLE {GAP}")
            db.execute(f"DROP TABLE {MARKER}")
        else:
            db.execute(f"UPDATE {MARKER} SET initialized_ms=123")
            # Model 26 publications' paired prepare/completion gaps. Keep all
            # original values, not merely counts.
            for i in range(26):
                token = uuid.uuid4().hex
                for reason in ("prepare_write_failed", "completion_write_failed"):
                    assert ledger.record_gap(db, reason, token, 100, i+1, "main", current=True)
        db.executescript(OLD_SQL)
        db.executemany(f"INSERT INTO {EVENT} VALUES (?,?,?,?,?,?,?,?)", [
            (uuid.uuid4().hex, NOW - i if i % 2 else None, "b"*32, "main", "realtime",
             100, i+1, 512+i) for i in range(41)
        ])
        db.execute(f"INSERT INTO {INTENT} VALUES (?,?,?,?,?,?)",
                   (77, 9, old_token, "b"*32, "realtime", old_target.stat().st_size))
        old_events, old_intents = rows(db, EVENT), rows(db, INTENT)
        old_gaps = rows(db, GAP) if polluted else []
    return p, (old_events, old_intents, old_gaps), old_target


def actual_publish(p, h):
    claim = p.claim(h)
    with h.publication_owner(p.token):
        assert p.step(h, claim)[0] == "prepared"
        assert p.step(h, claim, link=True) == ("finished", (p.target, True))
    assert h.contains(42, 1) and not h.active_claims()
    assert p.target.read_bytes() == p.source.read_bytes()


@pytest.mark.parametrize("polluted", [False, True])
def test_exact_old_layout_preserves_every_value_and_real_new_publication(tmp_path, monkeypatch, caplog, polluted):
    p, (old_events, old_intents, old_gaps), old_target = make_old(tmp_path, polluted=polluted)
    monkeypatch.setattr(ledger, "_now_ms", lambda: NOW)
    with closing(DownloadHistory(p.db)) as h:
        assert h._completion_accounting
        db = h._connection
        assert rows(db, EVENT + "_legacy_v0") == old_events
        assert rows(db, INTENT + "_legacy_v0") == old_intents
        assert rows(db, GAP) == old_gaps
        assert rows(db, MARKER) == [(1, 1, NOW)]
        assert db.execute("SELECT tbl_name FROM sqlite_master WHERE name=?", (OLD_TRIGGER,)).fetchone() is None
        assert db.execute("SELECT tbl_name FROM sqlite_master WHERE name LIKE 'download_events_%_idx'").fetchall() == [(EVENT,), (EVENT,)]
        assert tuple(r[1] for r in db.execute(f"PRAGMA table_info({INTENT})") if r[5]) == ("publication_id",)
        actual_publish(p, h)
        [event] = p.rows()
        assert event["publication_id"] == p.token and event["saved_bytes"] == p.size and event["occurred_ms"] == NOW
        # Recovery consumes the real OLD native publication, not the archive
        # row. Legacy metadata is insufficient for a new v1 success event.
        assert h.recover_local_realtime_publications() == [(77, 9)]
        assert h.contains(77, 9) and old_target.is_file()
        assert len(p.rows()) == 1
        assert rows(db, INTENT + "_legacy_v0") == old_intents
        assert rows(db, EVENT + "_legacy_v0") == old_events
        assert len(rows(db, GAP)) == len(old_gaps) + 1
        assert db.execute(f"SELECT reason FROM {GAP} WHERE publication_id=?", (old_intents[0][2],)).fetchone() == ("missing_publication_metadata",)
        snapshot = rows(db, MARKER)
    for _ in range(2):
        with closing(DownloadHistory(p.db)) as h:
            assert h._completion_accounting and rows(h._connection, MARKER) == snapshot
            assert rows(h._connection, EVENT + "_legacy_v0") == old_events
    assert not any("统计记录未写入" in r.message for r in caplog.records)

    result = ledger_export.read_report(tmp_path, NOW-1, NOW+1)
    assert result.header["coverage"] == "partial"
    assert result.header["window"]["observed_count"] == 1
    assert result.header["window"]["saved_bytes"] == p.size
    archive = result.header["journals"][0]["legacy_archive"]
    assert archive == {"status": "archived_v0", "intent_count": 1, "event_count": 41,
                       "scope": "all archived rows, excluded from v1 totals"}
    # Metadata is whole-journal, not a selected-run or requested-hour total.
    selected = ledger_export.read_report(tmp_path, NOW+1, NOW+2, run_id="c"*32)
    assert selected.header["window"]["saved_bytes"] == 0
    assert selected.header["journals"][0]["legacy_archive"] == archive


def test_concurrent_initialization_serializes_one_migration(tmp_path):
    p, (old_events, old_intents, old_gaps), _ = make_old(tmp_path)
    barrier = threading.Barrier(2)
    def open_and_read():
        barrier.wait(timeout=5)
        with closing(DownloadHistory(p.db)) as h:
            assert h._completion_accounting
            return rows(h._connection, MARKER), rows(h._connection, EVENT + "_legacy_v0")
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = [pool.submit(open_and_read) for _ in range(2)]
        first, second = [f.result(timeout=10) for f in results]
    assert first == second and first[1] == old_events
    with closing(DownloadHistory(p.db)) as h:
        assert rows(h._connection, GAP) == old_gaps
        assert rows(h._connection, INTENT + "_legacy_v0") == old_intents


@pytest.mark.parametrize("mutation", [
    f"ALTER TABLE {INTENT} ADD COLUMN unexpected TEXT",
    f"UPDATE {MARKER} SET version=99",
    f"CREATE TABLE {EVENT}_legacy_v0 (already_here INTEGER)",
    "DROP INDEX download_events_run_idx",
    "CREATE TRIGGER unknown_marker_mutation AFTER UPDATE ON download_ledger_schema "
    "BEGIN DELETE FROM downloaded_media; END",
    "CREATE TRIGGER unknown_gap_mutation AFTER INSERT ON download_completion_gaps "
    "BEGIN DELETE FROM downloaded_media; END",
    "CREATE INDEX unknown_gap_index ON download_completion_gaps(reason)",
    "CREATE VIEW unknown_gap_dependency AS SELECT * FROM download_completion_gaps",
    "CREATE VIEW unknown_dependency AS SELECT * FROM download_event_intent",
    f"DROP TRIGGER {OLD_TRIGGER}",
])
def test_unknown_or_collision_fails_closed_without_altering_original_schema(tmp_path, caplog, mutation):
    p, (old_events, old_intents, old_gaps), _ = make_old(tmp_path)
    with closing(sqlite3.connect(p.db)) as db, db:
        # Unrelated already saved media must not be erased by a later
        # gap-insert trigger when the old native intent is recovered.
        db.execute("INSERT INTO downloaded_media(peer_id,message_id,kind,original_path,saved_at,account_id) "
                   "VALUES (?,?,?,?,?,?)", (101, 9, "video", str(p.source), "2026-12-30", "main"))
        original_saved = rows(db, "downloaded_media")
        db.execute(mutation)
        before = catalog(db)
        retained = rows(db, INTENT)
    with closing(DownloadHistory(p.db)) as h:
        assert not h._completion_accounting
        assert catalog(h._connection) == before
        actual_publish(p, h)  # distinct new message; existing old trigger unchanged
        assert all(row in rows(h._connection, "downloaded_media") for row in original_saved)
        assert rows(h._connection, EVENT) == old_events
        assert rows(h._connection, INTENT) == retained
        assert rows(h._connection, GAP) == old_gaps
        if "unknown_gap_mutation" in mutation:
            assert h.recover_local_realtime_publications() == [(77, 9)]
            assert h.contains(101, 9) and h.contains(42, 1) and h.contains(77, 9)
            assert all(row in rows(h._connection, "downloaded_media") for row in original_saved)
            assert rows(h._connection, GAP) == old_gaps
            assert catalog(h._connection) == before
    assert sum("phase=schema_init" in r.message for r in caplog.records) == 1
    assert not any("phase=prepare" in r.message or "phase=completion" in r.message for r in caplog.records)


@pytest.mark.parametrize("denied_at", ["second_rename", "marker_update"])
def test_actual_sql_authorizer_mid_migration_rolls_back_all_ddl_and_keeps_business(tmp_path, monkeypatch, caplog, denied_at):
    p, originals, _ = make_old(tmp_path)
    actual_connect = sqlite3.connect
    with closing(actual_connect(p.db)) as db:
        before = catalog(db)
    seen = []
    def connect(*args, **kwargs):
        db = actual_connect(*args, **kwargs)
        def authorize(action, arg1, arg2, dbname, source):
            if action == sqlite3.SQLITE_ALTER_TABLE:
                seen.append(arg2)
                if denied_at == "second_rename" and arg2 == EVENT:
                    return sqlite3.SQLITE_DENY
            if action == sqlite3.SQLITE_UPDATE and arg1 == MARKER and denied_at == "marker_update":
                seen.append("marker_update")
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        db.set_authorizer(authorize)
        return db
    with monkeypatch.context() as m:
        m.setattr(sqlite3, "connect", connect)
        with closing(DownloadHistory(p.db)) as h:
            assert seen == ([INTENT, EVENT] if denied_at == "second_rename" else [INTENT, EVENT, "marker_update"])
            assert not h._completion_accounting
            db = h._connection
            db.set_authorizer(None)
            assert catalog(db) == before
            assert (rows(db, EVENT), rows(db, INTENT), rows(db, GAP)) == originals
            actual_publish(p, h)
            assert (rows(db, EVENT), rows(db, INTENT), rows(db, GAP)) == originals
    assert any("phase=schema_init" in r.message and "SQLITE_AUTH" in r.message for r in caplog.records)
    # Fresh open without fault can migrate; the business history survived.
    with closing(DownloadHistory(p.db)) as h:
        assert h._completion_accounting and h.contains(42, 1)
        assert rows(h._connection, EVENT + "_legacy_v0") == originals[0]


@pytest.mark.parametrize("before_finish", [False, True])
def test_live_same_version_bad_ddl_stops_before_next_accounting_write(tmp_path, caplog, before_finish):
    p = Publication(tmp_path)
    with closing(DownloadHistory(p.db)) as h, closing(sqlite3.connect(p.db)) as other:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            if before_finish:
                p.step(h, claim)
                assert p.rows("download_event_intent")
            else:
                # Cache valid actual cookie before the external DDL.
                cookie = ledger.accounting_schema_current(h._connection, None)
                assert cookie is not None
                h._completion_schema_cookie = cookie
            with other:
                other.execute(f"ALTER TABLE {EVENT} DROP COLUMN recorded_run_id")
            if not before_finish:
                assert p.step(h, claim)[0] == "prepared"
            assert p.step(h, claim, link=True) == ("finished", (p.target, True))
        assert not h._completion_accounting and h.contains(42, 1)
        assert not p.rows() and not p.rows(GAP)
        assert bool(p.rows(INTENT)) is before_finish
    assert sum("phase=schema_check" in r.message for r in caplog.records) == 1
    assert not any("phase=completion" in r.message for r in caplog.records)
