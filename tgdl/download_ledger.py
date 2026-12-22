"""Exact-byte completion accounting, independent of download de-duplication."""
from __future__ import annotations

import logging
import os
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

_SQL_INT_MAX = 2**63 - 1
_LOG = logging.getLogger(__name__)


def _validate_integer(value: int, field: str, *, minimum: int = 0) -> None:
    if type(value) is not int or not minimum <= value <= _SQL_INT_MAX:
        raise ValueError(f"{field} is outside the accepted SQLite integer range")


@dataclass(frozen=True)
class CompletionTotals:
    account_id: str
    source_kind: str
    source_id: str
    files: int
    saved_bytes: int
    last_completed_ms: int


class DownloadLedger:
    """Read-only accounting for one existing TGD history or Bot journal.

    Missing journals/schema raise, rather than reporting zero. Only the
    staged publication paths produce events; callers must disclose coverage.
    """

    def __init__(self, path: Path) -> None:
        self.path = path.resolve()

    def summarize(
        self, start_ms: int, end_ms: int, *, run_id: str | None = None,
    ) -> list[CompletionTotals]:
        _validate_integer(start_ms, "start_ms")
        _validate_integer(end_ms, "end_ms")
        if end_ms <= start_ms:
            raise ValueError("a non-empty half-open reporting interval is required")
        where = "occurred_ms>=? AND occurred_ms<?"
        args: tuple[int | str, ...] = (start_ms, end_ms)
        if run_id is not None:
            where += " AND run_id=?"
            args += (run_id,)
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=1.0)) as conn:
            rows = conn.execute(
                f"""SELECT account_id, source_kind, CAST(peer_id AS TEXT),
                           COUNT(*), SUM(saved_bytes), MAX(occurred_ms)
                    FROM download_completion_events WHERE {where}
                    GROUP BY account_id, source_kind, peer_id
                    ORDER BY account_id, source_kind, peer_id""",
                args,
            )
            return [CompletionTotals(*row) for row in rows]


# Each app process is one reporting run. A forked worker must not inherit
# the parent run identifier if it opens its own download journals.
_RUN_ID = uuid.uuid4().hex


def _reset_run_after_fork() -> None:
    global _RUN_ID
    _RUN_ID = uuid.uuid4().hex


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_run_after_fork)


def initialize_publication_events(db: sqlite3.Connection) -> None:
    """Install fields in the existing journal's schema transaction."""
    db.execute("""
        CREATE TABLE IF NOT EXISTS download_event_intent (
            peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
            publication_id TEXT NOT NULL, run_id TEXT NOT NULL,
            source_kind TEXT NOT NULL, saved_bytes INTEGER NOT NULL CHECK(saved_bytes>0),
            PRIMARY KEY (peer_id, message_id)
        )""")
    db.execute("""
        CREATE TABLE IF NOT EXISTS download_completion_events (
            publication_id TEXT PRIMARY KEY NOT NULL,
            occurred_ms INTEGER,
            run_id TEXT NOT NULL,
            account_id TEXT NOT NULL,
            source_kind TEXT NOT NULL,
            peer_id INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            saved_bytes INTEGER NOT NULL CHECK(saved_bytes>0)
        )""")
    db.execute("""
        CREATE INDEX IF NOT EXISTS download_events_occurred_idx
        ON download_completion_events(occurred_ms)
        """)
    db.execute("""
        CREATE INDEX IF NOT EXISTS download_events_run_idx
        ON download_completion_events(run_id, occurred_ms)
        """)
    db.execute("""
        CREATE TRIGGER IF NOT EXISTS download_event_retire_intent
        AFTER DELETE ON realtime_publication
        BEGIN
            DELETE FROM download_event_intent
            WHERE peer_id=OLD.peer_id AND message_id=OLD.message_id;
        END
        """)


def prepare_publication_event(db: sqlite3.Connection, peer: int, mid: int,
                              token: str, source_kind: str, size: int) -> None:
    _validate_integer(size, "saved_bytes", minimum=1)
    db.execute(
        "INSERT OR REPLACE INTO download_event_intent "
        "(peer_id, message_id, publication_id, run_id, source_kind, saved_bytes) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (peer, mid, token, _RUN_ID, source_kind, size),
    )


def finish_publication_event(db: sqlite3.Connection, peer: int, mid: int,
                             token: str, account: str, *, recovered: bool) -> None:
    # A staged intent predates the link; recovery cannot infer a completion
    # timestamp from the intent or from the downloaded file's modification time.
    occurred_ms = None if recovered else time.time_ns() // 1_000_000
    db.execute("""
        INSERT INTO download_completion_events
            (publication_id, occurred_ms, run_id, account_id, source_kind,
             peer_id, message_id, saved_bytes)
        SELECT publication_id, ?, run_id, ?, source_kind, peer_id, message_id, saved_bytes
        FROM download_event_intent
        WHERE peer_id=? AND message_id=? AND publication_id=?
        ON CONFLICT(publication_id) DO NOTHING
        """, (occurred_ms, account, peer, mid, token))


@contextmanager
def accounting_write(db: sqlite3.Connection):
    """Isolate statistics-only errors without committing the caller's work."""
    db.execute("SAVEPOINT download_accounting")
    try:
        yield
    except sqlite3.Error:
        # SQLite can roll back the whole transaction for a fatal I/O error.
        # In that case let the existing publisher/recovery handle the failure.
        if not db.in_transaction:
            raise
        db.execute("ROLLBACK TO download_accounting")
        _LOG.warning("[下载流水] 记录未写入；相关统计时段可能不完整", exc_info=True)
    db.execute("RELEASE download_accounting")
